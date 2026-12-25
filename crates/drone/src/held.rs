//! The locks the drone holds, so that a stop (SIGTERM, SIGINT) can give
//! them back before the process ends.
//!
//! The kernel counts a lock that expires on an object taken through a
//! filter on a processing type as a failed attempt ("the lock expired before
//! the work was done"); a lock released is not counted. Every lock the drone
//! takes goes through [`HeldExt`] and is noted here; it leaves when it is
//! released, on a module operation that releases it, on a refresh the core refuses, and at the
//! latest when its time has passed. On a stop [`Held::stop`] releases what is left,
//! in parallel and within a deadline; a lock that was already gone is
//! refused by the core and does no harm.

use i3cm_core_client::{Error, Granted, Reply};
use i3cm_token::Client;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// How long a stop waits for the releases at most.
pub const STOP_GRACE: Duration = Duration::from_secs(5);
/// Releases running at once on a stop.
const PARALLEL: usize = 8;

struct Entry {
    client: Client,
    until: Instant,
}

/// A registry of held locks.
#[derive(Default)]
pub struct Held {
    locks: Mutex<HashMap<String, Entry>>,
    stopping: AtomicBool,
}

/// What a stop did: locks released, refused (already gone) or not
/// answered in time.
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub struct Released {
    pub released: usize,
    pub refused: usize,
    pub unanswered: usize,
}

impl Held {
    /// Notes granted locks for `ttl` seconds. Once a stop has begun, they are
    /// released at once instead.
    pub fn add(&self, client: &Client, grants: &[Granted], ttl: u32) {
        if grants.is_empty() {
            return;
        }
        if self.stopping.load(Ordering::SeqCst) {
            for g in grants {
                let _ = client.release_lock(&g.lock);
            }
            return;
        }
        let now = Instant::now();
        let until = now + Duration::from_secs(ttl as u64);
        let mut m = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        m.retain(|_, e| e.until > now);
        for g in grants {
            m.insert(g.lock.clone(), Entry { client: client.clone(), until });
        }
    }

    /// A refresh the core took: the lock lasts `ttl` seconds from now.
    pub fn refreshed(&self, lock: &str, ttl: u32) {
        if let Some(e) = self.locks.lock().unwrap_or_else(|e| e.into_inner()).get_mut(lock) {
            e.until = Instant::now() + Duration::from_secs(ttl as u64);
        }
    }

    /// The lock is no longer the drone's.
    pub fn gone(&self, lock: &str) {
        self.locks.lock().unwrap_or_else(|e| e.into_inner()).remove(lock);
    }

    /// The locks held now (whose time has not passed).
    #[cfg(test)]
    pub fn locks(&self) -> Vec<String> {
        let now = Instant::now();
        let mut v: Vec<String> = self.locks.lock().unwrap_or_else(|e| e.into_inner()).iter().filter(|(_, e)| e.until > now).map(|(l, _)| l.clone()).collect();
        v.sort();
        v
    }

    /// Releases every lock held, at most until `deadline`; locks granted
    /// after this call are released as they come.
    pub fn stop(&self, deadline: Instant) -> Released {
        self.stopping.store(true, Ordering::SeqCst);
        let now = Instant::now();
        let todo: Vec<(String, Client)> = self.locks.lock().unwrap_or_else(|e| e.into_inner()).drain().filter(|(_, e)| e.until > now).map(|(l, e)| (l, e.client)).collect();
        let total = todo.len();
        if total == 0 {
            return Released::default();
        }
        let todo = Arc::new(Mutex::new(todo));
        let (released, refused) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (tx, rx) = mpsc::channel::<()>();
        for _ in 0..PARALLEL.min(total) {
            let (todo, released, refused, tx) = (todo.clone(), released.clone(), refused.clone(), tx.clone());
            std::thread::spawn(move || loop {
                let Some((lock, mut client)) = todo.lock().unwrap_or_else(|e| e.into_inner()).pop() else { return };
                // No pauses between retries: the stop has a deadline.
                client.backoff = Duration::ZERO;
                match client.release_lock(&lock) {
                    Ok(()) => released.fetch_add(1, Ordering::SeqCst),
                    Err(_) => refused.fetch_add(1, Ordering::SeqCst),
                };
                let _ = tx.send(());
            });
        }
        drop(tx);
        let mut done = 0;
        while done < total {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() || rx.recv_timeout(left).is_err() {
                break;
            }
            done += 1;
        }
        let (released, refused) = (released.load(Ordering::SeqCst), refused.load(Ordering::SeqCst));
        Released { released, refused, unanswered: total.saturating_sub(released + refused) }
    }
}

/// The drone's registry.
pub fn global() -> &'static Held {
    static HELD: OnceLock<Held> = OnceLock::new();
    HELD.get_or_init(Held::default)
}

/// The calls of [`Client`] that take, keep or give back a lock, noting
/// them in the drone's registry.
pub trait HeldExt {
    /// [`Client::lock_object`], noting what was granted.
    fn lock_object_held(&self, object: &str, ttl: u32) -> Result<Vec<Granted>, Error>;
    /// [`Client::lock_by_filter`], noting what was granted.
    fn lock_by_filter_held(&self, filter: &str, limit: u32, ttl: u32) -> Result<Vec<Granted>, Error>;
    /// [`Client::refresh_lock`]; a refusal means the lock is no longer the
    /// drone's.
    fn refresh_lock_held(&self, lock: &str, ttl: u32) -> Result<(), Error>;
    /// [`Client::release_lock`]; after a network error the lock stays noted,
    /// so that a stop tries once more.
    fn release_lock_held(&self, lock: &str) -> Result<(), Error>;
    /// [`Client::module_op`]; a successful operation that releases the lock
    /// takes it off the registry.
    fn module_op_held(&self, module: &str, op: &str, body: &Value, key: &str, lock: Option<(&str, bool)>) -> Result<Reply, Error>;
}

impl HeldExt for Client {
    fn lock_object_held(&self, object: &str, ttl: u32) -> Result<Vec<Granted>, Error> {
        let r = self.lock_object(object, ttl);
        if let Ok(g) = &r {
            global().add(self, g, ttl);
        }
        r
    }

    fn lock_by_filter_held(&self, filter: &str, limit: u32, ttl: u32) -> Result<Vec<Granted>, Error> {
        let r = self.lock_by_filter(filter, limit, ttl);
        if let Ok(g) = &r {
            global().add(self, g, ttl);
        }
        r
    }

    fn refresh_lock_held(&self, lock: &str, ttl: u32) -> Result<(), Error> {
        let r = self.refresh_lock(lock, ttl);
        match &r {
            Ok(()) => global().refreshed(lock, ttl),
            Err(Error::Infra(_)) => {}
            Err(_) => global().gone(lock),
        }
        r
    }

    fn release_lock_held(&self, lock: &str) -> Result<(), Error> {
        let r = self.release_lock(lock);
        if !matches!(r, Err(Error::Infra(_))) {
            global().gone(lock);
        }
        r
    }

    fn module_op_held(&self, module: &str, op: &str, body: &Value, key: &str, lock: Option<(&str, bool)>) -> Result<Reply, Error> {
        let r = self.module_op(module, op, body, key, lock);
        if let (Ok(_), Some((l, true))) = (&r, lock) {
            global().gone(l);
        }
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use serde_json::json;

    fn client(m: &Mock) -> Client {
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        c
    }

    fn grant(object: &str, lock: &str) -> Granted {
        Granted { object: object.into(), lock: lock.into(), expires_at: String::new() }
    }

    fn deletes(m: &Mock) -> Vec<String> {
        let mut v: Vec<String> = m.log().into_iter().filter(|l| l.starts_with("DELETE /v1/locks/")).map(|l| l.split_whitespace().nth(1).unwrap_or("").trim_start_matches("/v1/locks/").to_string()).collect();
        v.sort();
        v
    }

    #[test]
    fn notes_releases_and_forgets() {
        let m = crate::job::test_mock();
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "La"), grant("o2", "Lb")], 600);
        assert_eq!(h.locks(), ["La", "Lb"]);
        h.gone("La");
        h.refreshed("Lb", 600);
        assert_eq!(h.locks(), ["Lb"]);
        // a lock whose time has passed is no longer held
        h.add(&c, &[grant("o3", "Lc")], 0);
        assert_eq!(h.locks(), ["Lb"]);
        h.gone("Lb");
        assert!(h.locks().is_empty());
        assert!(deletes(&m).is_empty(), "noting calls nothing");
    }

    #[test]
    fn stop_releases_every_lock_held() {
        let m = crate::job::test_mock();
        for l in ["S1", "S2", "S3"] {
            m.answer(&format!("DELETE /v1/locks/{l}"), 200, "{}", false);
        }
        m.answer("DELETE /v1/locks/S4", 404, r#"{"error_id": "lock.unknown"}"#, false);
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "S1"), grant("o2", "S2")], 600);
        h.add(&c, &[grant("o3", "S3"), grant("o4", "S4")], 600);
        // released before: not again
        h.add(&c, &[grant("o5", "S5")], 600);
        h.gone("S5");
        let r = h.stop(Instant::now() + STOP_GRACE);
        assert_eq!(r, Released { released: 3, refused: 1, unanswered: 0 });
        assert_eq!(deletes(&m), ["S1", "S2", "S3", "S4"]);
        assert!(h.locks().is_empty());
    }

    #[test]
    fn a_lock_granted_while_stopping_goes_at_once() {
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/T1", 200, "{}", false);
        let c = client(&m);
        let h = Held::default();
        assert_eq!(h.stop(Instant::now() + STOP_GRACE), Released::default());
        h.add(&c, &[grant("o1", "T1")], 600);
        assert!(h.locks().is_empty());
        assert_eq!(deletes(&m), ["T1"]);
    }

    #[test]
    fn stop_keeps_to_its_deadline() {
        let m = crate::job::test_mock();
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "U1")], 600);
        let t0 = Instant::now();
        let r = h.stop(t0);
        assert!(t0.elapsed() < Duration::from_secs(2));
        assert_eq!(r.released + r.refused + r.unanswered, 1);
    }

    #[test]
    fn wrappers_note_and_forget() {
        let m = crate::job::test_mock();
        let c = client(&m);
        let grant = |lock: &str| json!({"lock": lock, "mode": "write", "objects": ["w1"], "expires": "t"}).to_string();
        m.queue("POST /v1/locks", 200, &grant("W1"));
        m.queue("POST /v1/locks", 200, &grant("W2"));
        m.queue("POST /v1/locks", 200, &grant("W3"));
        m.answer("DELETE /v1/locks/W1", 200, "{}", false);
        m.answer("POST /v1/locks/W2/refresh", 409, r#"{"error_id": "lock.expired"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/done", 200, "{}", false);
        let g1 = c.lock_object_held("w1", 600).unwrap();
        let g2 = c.lock_by_filter_held("@tpl:open", 1, 600).unwrap();
        let g3 = c.lock_object_held("w1", 600).unwrap();
        let (l1, l2, l3) = (g1[0].lock.clone(), g2[0].lock.clone(), g3[0].lock.clone());
        assert_eq!((l1.as_str(), l2.as_str(), l3.as_str()), ("W1", "W2", "W3"));
        assert!([&l1, &l2, &l3].iter().all(|l| global().locks().contains(l)));
        c.release_lock_held(&l1).unwrap();
        assert!(c.refresh_lock_held(&l2, 600).is_err());
        c.module_op_held("tpl", "done", &json!({"id": "w1"}), "k", Some((&l3, true))).unwrap();
        let now = global().locks();
        assert!([&l1, &l2, &l3].iter().all(|l| !now.contains(l)), "{now:?}");
    }
}
