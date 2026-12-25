//! The locks the drone holds, so that a stop (SIGTERM, SIGINT) can give
//! them back before the process ends.
//!
//! The kernel counts a lock that expires on an object taken through a
//! filter on a processing type as a failed attempt ("the lock expired before
//! the work was done"); a lock released before it expires is not counted.
//! Every lock the drone takes goes through [`HeldExt`] and is noted here; it
//! leaves when it is released, on a module operation that releases it, on a
//! refresh the core refuses, when an effect outside the kernel begins under
//! it ([`Held::begin_effect`]), and at the latest when its time has passed.
//!
//! A stop sets the stopping mark first ([`Held::begin_stop`]); from then on
//! no lock is taken (a grant that still arrives is released), no module
//! operation and no failure report goes out except under a lock whose
//! effect has begun, and no new effect begins. Then [`Held::stop`] releases
//! what is noted, in parallel and within a deadline; a lock that was already
//! gone is refused by the core and does no harm.
//!
//! Open explicit transactions of the kernel (the unpacker's, D-11) are
//! noted here too ([`Held::add_tx`]): a stop rolls them back within the
//! same deadline, beside the releases, so their pending parts never become
//! valid and their locks end at once instead of at their deadline. A
//! rollback that does not come through in time leaves the transaction to
//! the kernel, which aborts it at its deadline.

use i3cm_core_client::{Error, Granted, Reply};
use i3cm_token::Client;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

/// How long a stop waits for the releases at most.
pub const STOP_GRACE: Duration = Duration::from_secs(5);
/// Releases running at once on a stop.
const PARALLEL: usize = 8;
/// What a call refused while stopping says.
pub const STOPS: &str = "the drone stops";
/// Locks with a begun effect are forgotten after this at the latest.
const EFFECT_MAX: Duration = Duration::from_secs(24 * 3600);

struct Entry {
    client: Client,
    until: Instant,
}

#[derive(Default)]
struct Inner {
    locks: HashMap<String, Entry>,
    /// Locks under which an effect outside the kernel began (an SMTP
    /// dialogue): never released by a stop, their reports still go out.
    effects: HashMap<String, Instant>,
    /// Open explicit transactions by id: rolled back on a stop.
    /// Open transactions: the client, and the directory of the notes
    /// of open ones (`work/tx-open`), whose note goes once rolled back.
    txs: HashMap<String, (Client, Option<std::path::PathBuf>)>,
    stopping: bool,
}

/// A registry of held locks.
#[derive(Default)]
pub struct Held {
    inner: Mutex<Inner>,
}

/// What a stop did: locks released, refused by the core (already gone),
/// not answered in time or not reached (a network error), and left to
/// expire under a begun effect (a send whose dialogue runs); transactions
/// rolled back (or found ended without becoming valid), and those found
/// committed or still ending (not rolled back). A transaction whose
/// rollback is not answered counts as unanswered.
#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub struct Released {
    pub released: usize,
    pub refused: usize,
    pub unanswered: usize,
    pub left_to_expire: usize,
    pub rolled_back: usize,
    pub tx_not_rolled_back: usize,
}

/// One thing a stop gives back.
enum Give {
    Lock(String, Client),
    Tx(String, Client, Option<std::path::PathBuf>),
}

#[cfg(test)]
thread_local! {
    /// Tests: the drone counts as stopping in this thread.
    static STOPPING_HERE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Tests: let this thread see the drone as stopping.
#[cfg(test)]
pub fn stopping_in_this_thread(on: bool) {
    STOPPING_HERE.with(|s| s.set(on));
}

impl Held {
    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn is_stopping(i: &Inner) -> bool {
        #[cfg(test)]
        if STOPPING_HERE.with(|s| s.get()) {
            return true;
        }
        i.stopping
    }

    /// The stop has begun: nothing new from here on.
    pub fn begin_stop(&self) {
        self.inner().stopping = true;
    }

    /// True once a stop has begun.
    pub fn stopping(&self) -> bool {
        Self::is_stopping(&self.inner())
    }

    /// True when a call under `lock` must not go out: the drone stops and
    /// no effect began under that lock.
    pub fn stops_for(&self, lock: Option<&str>) -> bool {
        let i = self.inner();
        Self::is_stopping(&i) && !lock.is_some_and(|l| i.effects.contains_key(l))
    }

    /// Notes granted locks for `ttl` seconds; false once a stop has begun,
    /// and then the grants are released at once.
    pub fn add(&self, client: &Client, grants: &[Granted], ttl: u32) -> bool {
        if grants.is_empty() {
            return !self.stopping();
        }
        let now = Instant::now();
        {
            let mut i = self.inner();
            if !Self::is_stopping(&i) {
                let until = now + Duration::from_secs(ttl as u64);
                i.locks.retain(|_, e| e.until > now);
                for g in grants {
                    i.locks.insert(g.lock.clone(), Entry { client: client.clone(), until });
                }
                return true;
            }
        }
        for g in grants {
            let _ = client.release_lock(&g.lock);
        }
        false
    }

    /// A refresh the core took: the lock lasts `ttl` seconds from now.
    pub fn refreshed(&self, lock: &str, ttl: u32) {
        if let Some(e) = self.inner().locks.get_mut(lock) {
            e.until = Instant::now() + Duration::from_secs(ttl as u64);
        }
    }

    /// The lock is no longer the drone's.
    pub fn gone(&self, lock: &str) {
        let mut i = self.inner();
        i.locks.remove(lock);
        i.effects.remove(lock);
    }

    /// An effect outside the kernel begins under `lock` (an SMTP dialogue):
    /// false once a stop has begun, and then nothing may begin. Otherwise the
    /// lock leaves the registry, so a stop does not release it while the
    /// effect runs: if the drone ends before its report, the lock expires
    /// and the kernel counts that attempt, as it should.
    pub fn begin_effect(&self, lock: &str) -> bool {
        let mut i = self.inner();
        if Self::is_stopping(&i) {
            return false;
        }
        i.locks.remove(lock);
        let now = Instant::now();
        i.effects.retain(|_, t| now.duration_since(*t) < EFFECT_MAX);
        i.effects.insert(lock.to_string(), now);
        true
    }

    /// The effect under `lock` did not begin after all (no dialogue ran):
    /// the lock is noted again for `ttl` seconds, so a stop releases it;
    /// once a stop has begun it is released at once.
    pub fn end_effect(&self, client: &Client, lock: &str, ttl: u32) {
        {
            let mut i = self.inner();
            if i.effects.remove(lock).is_none() {
                return;
            }
            if !Self::is_stopping(&i) {
                i.locks.insert(lock.to_string(), Entry { client: client.clone(), until: Instant::now() + Duration::from_secs(ttl as u64) });
                return;
            }
        }
        let _ = client.release_lock(lock);
    }

    /// Notes an open explicit transaction, so that a stop rolls it back
    /// (and then drops its note in `memo`, the directory of the notes of
    /// open transactions); false once a stop has begun (the caller rolls it
    /// back itself).
    pub fn add_tx(&self, client: &Client, tx: &str, memo: Option<&std::path::Path>) -> bool {
        let mut i = self.inner();
        if Self::is_stopping(&i) {
            return false;
        }
        i.txs.insert(tx.to_string(), (client.clone(), memo.map(std::path::Path::to_path_buf)));
        true
    }

    /// The transaction ended (committed, rolled back or aborted).
    pub fn tx_ended(&self, tx: &str) {
        self.inner().txs.remove(tx);
    }

    /// Whether transaction `tx` is noted as open by this drone.
    pub fn has_tx(&self, tx: &str) -> bool {
        self.inner().txs.contains_key(tx)
    }

    /// The open transactions noted now.
    #[cfg(test)]
    pub fn txs(&self) -> Vec<String> {
        let mut v: Vec<String> = self.inner().txs.keys().cloned().collect();
        v.sort();
        v
    }

    /// True when a stop has begun or begins within `wait`: a child ended by
    /// SIGTERM or SIGINT was stopped with the drone's group only then (the
    /// stop thread may wake a little after the child died).
    pub fn stopping_within(&self, wait: Duration) -> bool {
        let until = Instant::now() + wait;
        loop {
            if self.stopping() {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The locks held now (whose time has not passed).
    #[cfg(test)]
    pub fn locks(&self) -> Vec<String> {
        let now = Instant::now();
        let mut v: Vec<String> = self.inner().locks.iter().filter(|(_, e)| e.until > now).map(|(l, _)| l.clone()).collect();
        v.sort();
        v
    }

    /// Releases every lock held and rolls back every open transaction noted,
    /// at most until `deadline`; locks granted after this call are released
    /// as they come.
    pub fn stop(&self, deadline: Instant) -> Released {
        let now = Instant::now();
        let (todo, left_to_expire): (Vec<Give>, usize) = {
            let mut i = self.inner();
            i.stopping = true;
            let effects = i.effects.values().filter(|t| now.duration_since(**t) < EFFECT_MAX).count();
            // the rollbacks first: they end the transactions' locks too
            let mut todo: Vec<Give> = i.locks.drain().filter(|(_, e)| e.until > now).map(|(l, e)| Give::Lock(l, e.client)).collect();
            todo.extend(i.txs.drain().map(|(t, (c, memo))| Give::Tx(t, c, memo)));
            (todo, effects)
        };
        let total = todo.len();
        if total == 0 {
            return Released { left_to_expire, ..Released::default() };
        }
        let todo = Arc::new(Mutex::new(todo));
        let (released, refused, rolled, kept) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (tx, rx) = mpsc::channel::<()>();
        for _ in 0..PARALLEL.min(total) {
            let (todo, released, refused, rolled, kept, tx) = (todo.clone(), released.clone(), refused.clone(), rolled.clone(), kept.clone(), tx.clone());
            std::thread::spawn(move || loop {
                let Some(give) = todo.lock().unwrap_or_else(|e| e.into_inner()).pop() else { return };
                match give {
                    Give::Lock(lock, mut client) => {
                        // No pauses between retries: the stop has a deadline.
                        client.backoff = Duration::ZERO;
                        match client.release_lock(&lock) {
                            Ok(()) => {
                                released.fetch_add(1, Ordering::SeqCst);
                            }
                            // not reached: counted as unanswered
                            Err(Error::Infra(_)) => {}
                            Err(_) => {
                                refused.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                    }
                    Give::Tx(t, mut client, memo) => {
                        client.backoff = Duration::ZERO;
                        // by the state the kernel names: an aborted one is as
                        // good, a committed or ending one is not rolled back
                        match crate::unpack_tx::rollback(&client, &t) {
                            crate::unpack_tx::Rolled::Back => {
                                // nothing of it is valid: its note goes
                                if let Some(dir) = &memo {
                                    crate::unpack_tx::forget(dir, &t);
                                }
                                rolled.fetch_add(1, Ordering::SeqCst);
                            }
                            crate::unpack_tx::Rolled::Committed | crate::unpack_tx::Rolled::Ending(_) => {
                                kept.fetch_add(1, Ordering::SeqCst);
                            }
                            crate::unpack_tx::Rolled::Unreached(_) => {}
                        }
                    }
                }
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
        let (released, refused, rolled_back, tx_not_rolled_back) = (released.load(Ordering::SeqCst), refused.load(Ordering::SeqCst), rolled.load(Ordering::SeqCst), kept.load(Ordering::SeqCst));
        Released { released, refused, unanswered: total.saturating_sub(released + refused + rolled_back + tx_not_rolled_back), left_to_expire, rolled_back, tx_not_rolled_back }
    }

    fn lock_object(&self, client: &Client, object: &str, ttl: u32) -> Result<Vec<Granted>, Error> {
        if self.stopping() {
            return Ok(Vec::new());
        }
        let g = client.lock_object(object, ttl)?;
        Ok(if self.add(client, &g, ttl) { g } else { Vec::new() })
    }

    fn lock_by_filter(&self, client: &Client, filter: &str, limit: u32, ttl: u32) -> Result<Vec<Granted>, Error> {
        if self.stopping() {
            return Ok(Vec::new());
        }
        let g = client.lock_by_filter(filter, limit, ttl)?;
        Ok(if self.add(client, &g, ttl) { g } else { Vec::new() })
    }

    fn refresh_lock(&self, client: &Client, lock: &str, ttl: u32) -> Result<(), Error> {
        let r = client.refresh_lock(lock, ttl);
        match &r {
            Ok(()) => self.refreshed(lock, ttl),
            Err(Error::Infra(_)) => {}
            Err(_) => self.gone(lock),
        }
        r
    }

    fn release_lock(&self, client: &Client, lock: &str) -> Result<(), Error> {
        let r = client.release_lock(lock);
        if !matches!(r, Err(Error::Infra(_))) {
            self.gone(lock);
        }
        r
    }

    fn module_op(&self, client: &Client, module: &str, op: &str, body: &Value, key: &str, lock: Option<(&str, bool)>) -> Result<Reply, Error> {
        if self.stops_for(lock.map(|(l, _)| l)) {
            return Err(Error::Infra(format!("{module}:{op}: {STOPS}")));
        }
        let r = client.module_op(module, op, body, key, lock);
        if let (Ok(_), Some((l, true))) = (&r, lock) {
            self.gone(l);
        }
        r
    }
}

/// How long a child's SIGTERM or SIGINT waits for the drone's own stop.
pub const STOP_SEEN: Duration = Duration::from_millis(300);

/// A child that ended on `signal` was stopped with the drone (SIGTERM or
/// SIGINT while the drone stops): the machine's matter, never the input's.
/// The same signal without a stop of the drone (an operator, a userspace
/// OOM killer) stays a crash, so a poison input is still counted.
pub fn stopped_with_the_drone(signal: Option<i32>) -> bool {
    matches!(signal, Some(2 | 15)) && global().stopping_within(STOP_SEEN)
}

/// The drone's registry.
pub fn global() -> &'static Held {
    static HELD: OnceLock<Held> = OnceLock::new();
    HELD.get_or_init(Held::default)
}

/// The calls of [`Client`] that take, keep or give back a lock, noting
/// them in the drone's registry.
pub trait HeldExt {
    /// [`Client::lock_object`], noting what was granted; nothing while
    /// stopping (a grant that arrives then is released).
    fn lock_object_held(&self, object: &str, ttl: u32) -> Result<Vec<Granted>, Error>;
    /// [`Client::lock_by_filter`], as [`HeldExt::lock_object_held`].
    fn lock_by_filter_held(&self, filter: &str, limit: u32, ttl: u32) -> Result<Vec<Granted>, Error>;
    /// [`Client::refresh_lock`]; a refusal means the lock is no longer the
    /// drone's.
    fn refresh_lock_held(&self, lock: &str, ttl: u32) -> Result<(), Error>;
    /// [`Client::release_lock`]; after a network error the lock stays noted,
    /// so that a stop tries once more.
    fn release_lock_held(&self, lock: &str) -> Result<(), Error>;
    /// [`Client::module_op`]; a successful operation that releases the lock
    /// takes it off the registry. While stopping it is not sent (an
    /// infrastructure error), unless an effect began under its lock.
    fn module_op_held(&self, module: &str, op: &str, body: &Value, key: &str, lock: Option<(&str, bool)>) -> Result<Reply, Error>;
}

impl HeldExt for Client {
    fn lock_object_held(&self, object: &str, ttl: u32) -> Result<Vec<Granted>, Error> {
        global().lock_object(self, object, ttl)
    }

    fn lock_by_filter_held(&self, filter: &str, limit: u32, ttl: u32) -> Result<Vec<Granted>, Error> {
        global().lock_by_filter(self, filter, limit, ttl)
    }

    fn refresh_lock_held(&self, lock: &str, ttl: u32) -> Result<(), Error> {
        global().refresh_lock(self, lock, ttl)
    }

    fn release_lock_held(&self, lock: &str) -> Result<(), Error> {
        global().release_lock(self, lock)
    }

    fn module_op_held(&self, module: &str, op: &str, body: &Value, key: &str, lock: Option<(&str, bool)>) -> Result<Reply, Error> {
        global().module_op(self, module, op, body, key, lock)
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
        assert_eq!(r, Released { released: 3, refused: 1, unanswered: 0, left_to_expire: 0, rolled_back: 0, tx_not_rolled_back: 0 });
        assert_eq!(deletes(&m), ["S1", "S2", "S3", "S4"]);
        assert!(h.locks().is_empty());
    }

    #[test]
    fn stop_rolls_back_open_transactions_beside_the_releases() {
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/R1", 200, "{}", false);
        m.answer("POST /v1/transactions/tx1/rollback", 200, r#"{"id": "tx1", "state": "rolledBack"}"#, false);
        m.answer("POST /v1/transactions/tx2/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "aborted"}}"#, false);
        m.answer("POST /v1/transactions/tx4/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "committed"}}"#, false);
        m.answer("POST /v1/transactions/tx5/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "ending"}}"#, false);
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "R1")], 600);
        assert!(h.add_tx(&c, "tx1", None));
        assert!(h.add_tx(&c, "tx2", None));
        assert!(h.add_tx(&c, "tx3", None));
        assert!(h.add_tx(&c, "tx4", None));
        assert!(h.add_tx(&c, "tx5", None));
        h.tx_ended("tx3");
        assert!(h.has_tx("tx1") && !h.has_tx("tx3"));
        assert_eq!(h.txs(), ["tx1", "tx2", "tx4", "tx5"]);
        let r = h.stop(Instant::now() + STOP_GRACE);
        // an aborted one counts as rolled back; a committed or ending one does not
        assert_eq!(r, Released { released: 1, refused: 0, unanswered: 0, left_to_expire: 0, rolled_back: 2, tx_not_rolled_back: 2 });
        let log = m.log();
        assert!(log.iter().any(|l| l.starts_with("POST /v1/transactions/tx1/rollback")));
        assert!(!log.iter().any(|l| l.contains("/tx3/")), "an ended one is not touched");
        assert!(h.txs().is_empty());
        // once stopping, no transaction is noted: the caller rolls it back
        assert!(!h.add_tx(&c, "tx4", None));
        assert!(h.txs().is_empty());
    }

    #[test]
    fn a_stop_drops_the_note_of_a_transaction_it_rolled_back() {
        let m = crate::job::test_mock();
        m.answer("POST /v1/transactions/abcd-0001/rollback", 200, r#"{"id": "abcd-0001", "state": "rolledBack"}"#, false);
        m.answer("POST /v1/transactions/abcd-0002/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "committed"}}"#, false);
        let dir = std::env::temp_dir().join(format!("held-memo-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        crate::unpack_tx::remember(&dir, "abcd-0001", "arc1");
        crate::unpack_tx::remember(&dir, "abcd-0002", "arc2");
        let c = client(&m);
        let h = Held::default();
        assert!(h.add_tx(&c, "abcd-0001", Some(&dir)));
        assert!(h.add_tx(&c, "abcd-0002", Some(&dir)));
        let r = h.stop(Instant::now() + STOP_GRACE);
        assert_eq!((r.rolled_back, r.tx_not_rolled_back), (1, 1));
        // the rolled back one is forgotten; the other's note stays for the next start
        assert_eq!(crate::unpack_tx::noted(&dir), [("abcd-0002".to_string(), "arc2".to_string())]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_lock_granted_while_stopping_goes_at_once() {
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/T1", 200, "{}", false);
        let c = client(&m);
        let h = Held::default();
        assert_eq!(h.stop(Instant::now() + STOP_GRACE), Released::default());
        assert!(!h.add(&c, &[grant("o1", "T1")], 600));
        assert!(h.locks().is_empty());
        assert_eq!(deletes(&m), ["T1"]);
    }

    #[test]
    fn while_stopping_no_lock_is_taken_and_a_late_grant_is_released() {
        let m = crate::job::test_mock();
        let c = client(&m);
        let h = Arc::new(Held::default());
        let body = json!({"lock": "G1", "mode": "write", "objects": ["g1"], "expires": "t"}).to_string();
        m.answer("POST /v1/locks", 200, &body, false);
        m.answer("DELETE /v1/locks/G1", 200, "{}", false);
        // the stop begins while the lock is asked for: the grant arrives late
        let h2 = h.clone();
        m.before("POST /v1/locks", move || h2.begin_stop());
        assert!(h.lock_by_filter(&c, "@tpl:open", 1, 600).unwrap().is_empty());
        assert_eq!(deletes(&m), ["G1"], "the late grant is released");
        assert!(h.locks().is_empty());
        // once stopping, the core is not even asked
        let asked = m.log().iter().filter(|l| l.starts_with("POST /v1/locks")).count();
        assert!(h.lock_object(&c, "g1", 600).unwrap().is_empty());
        assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /v1/locks")).count(), asked);
    }

    #[test]
    fn while_stopping_module_ops_go_out_only_under_a_begun_effect() {
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/done", 200, "{}", false);
        m.answer("DELETE /v1/locks/E2", 200, "{}", false);
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "E1"), grant("o2", "E2")], 600);
        assert!(h.begin_effect("E1"), "not stopping: the effect may begin");
        assert_eq!(h.locks(), ["E2"], "a lock under an effect is not released by a stop");
        let r = h.stop(Instant::now() + STOP_GRACE);
        assert_eq!(r, Released { released: 1, refused: 0, unanswered: 0, left_to_expire: 1, rolled_back: 0, tx_not_rolled_back: 0 });
        assert_eq!(deletes(&m), ["E2"], "E1 is left to expire");
        assert!(!h.begin_effect("E2"), "no new effect while stopping");
        assert!(h.stops_for(Some("E2")) && h.stops_for(None) && !h.stops_for(Some("E1")));
        let e = h.module_op(&c, "tpl", "done", &json!({"id": "o2"}), "k2", Some(("E2", true))).unwrap_err();
        assert!(matches!(&e, Error::Infra(m) if m.contains(STOPS)), "{e:?}");
        assert!(m.bodies("POST /v1/modules/tpl/ops/done").is_empty(), "not sent");
        // the report of the begun effect still goes out
        h.module_op(&c, "tpl", "done", &json!({"id": "o1"}), "k1", Some(("E1", true))).unwrap();
        assert_eq!(m.bodies("POST /v1/modules/tpl/ops/done").len(), 1);
    }

    #[test]
    fn an_effect_that_did_not_begin_is_noted_again() {
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/F1", 200, "{}", false);
        m.answer("DELETE /v1/locks/F2", 200, "{}", false);
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "F1"), grant("o2", "F2")], 600);
        assert!(h.begin_effect("F1") && h.begin_effect("F2"));
        assert!(h.locks().is_empty());
        // a stale attempt: no dialogue ran
        h.end_effect(&c, "F1", 600);
        assert_eq!(h.locks(), ["F1"]);
        // a lock without an effect is left alone
        h.end_effect(&c, "F9", 600);
        assert_eq!(h.locks(), ["F1"]);
        assert_eq!(h.stop(Instant::now() + STOP_GRACE), Released { released: 1, refused: 0, unanswered: 0, left_to_expire: 1, rolled_back: 0, tx_not_rolled_back: 0 });
        assert_eq!(deletes(&m), ["F1"], "F2's send runs: left to expire");
        // after the stop an ended effect is released at once
        h.end_effect(&c, "F2", 600);
        assert_eq!(deletes(&m), ["F1", "F2"]);
        assert!(h.locks().is_empty());
    }

    #[test]
    fn a_child_signal_counts_as_the_stop_only_with_a_stop() {
        let h = Arc::new(Held::default());
        let t0 = Instant::now();
        assert!(!h.stopping_within(Duration::from_millis(100)), "no stop");
        assert!(t0.elapsed() >= Duration::from_millis(100));
        // the stop thread wakes a little after the child died
        let h2 = h.clone();
        let t = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            h2.begin_stop();
        });
        assert!(h.stopping_within(STOP_SEEN));
        t.join().unwrap();
        // the drone's own: only SIGTERM and SIGINT, only while it stops
        assert!(!stopped_with_the_drone(Some(15)) && !stopped_with_the_drone(Some(9)) && !stopped_with_the_drone(None));
        stopping_in_this_thread(true);
        let seen = (stopped_with_the_drone(Some(15)), stopped_with_the_drone(Some(2)), stopped_with_the_drone(Some(9)));
        stopping_in_this_thread(false);
        assert_eq!(seen, (true, true, false));
    }

    #[test]
    fn a_stop_with_only_a_begun_send_counts_it_as_left_to_expire() {
        let m = crate::job::test_mock();
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "B1")], 600);
        assert!(h.begin_effect("B1"));
        let r = h.stop(Instant::now() + STOP_GRACE);
        assert_eq!(r, Released { released: 0, refused: 0, unanswered: 0, left_to_expire: 1, rolled_back: 0, tx_not_rolled_back: 0 });
        assert!(r != Released::default(), "the stop has something to say");
        assert!(deletes(&m).is_empty());
    }

    #[test]
    fn stop_keeps_to_its_deadline() {
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/U1", 200, "{}", false);
        // the core does not answer the release in time
        m.before("DELETE /v1/locks/U1", || std::thread::sleep(Duration::from_secs(10)));
        let c = client(&m);
        let h = Held::default();
        h.add(&c, &[grant("o1", "U1")], 600);
        let t0 = Instant::now();
        let r = h.stop(t0 + Duration::from_millis(300));
        assert!(t0.elapsed() >= Duration::from_millis(250) && t0.elapsed() < Duration::from_secs(3), "{:?}", t0.elapsed());
        assert_eq!(r, Released { released: 0, refused: 0, unanswered: 1, left_to_expire: 0, rolled_back: 0, tx_not_rolled_back: 0 });
    }

    #[test]
    fn a_release_that_does_not_reach_the_core_is_unanswered_not_gone() {
        // a port that was bound and closed again: nothing listens there
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let mut c = Client::new(&format!("http://127.0.0.1:{port}"), "t");
        c.backoff = Duration::ZERO;
        let h = Held::default();
        h.add(&c, &[grant("o1", "V1")], 600);
        let r = h.stop(Instant::now() + STOP_GRACE);
        assert_eq!(r, Released { released: 0, refused: 0, unanswered: 1, left_to_expire: 0, rolled_back: 0, tx_not_rolled_back: 0 });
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
