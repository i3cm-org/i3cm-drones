//! The drone's configuration (`base:DroneConfig`, `GET /v1/drones/me`) read
//! again while the drone runs, not only at start.
//!
//! * Every `--config-minutes` (default 5) the entry is read again.
//! * A lock by filter that finds nothing reads it again at once (at most once
//!   a minute): the kernel answers a paused drone (`paused: true`) with an
//!   empty lock, so that is how a pause shows first.
//! * While the entry says `paused`, the drone takes no new work: it logs
//!   "paused" once, locks nothing and waits for events neither (a paused
//!   drone's events go on), and reads the entry again every minute; when the
//!   pause is lifted it logs "resumed" and goes on. Locks it holds stay its
//!   own until it releases them.
//! * Settings that are safe to change while running take effect at once:
//!   `paused`, and in the job mode `retryIds` and `closedIds` (unless a flag
//!   gave them, and only when the entry was applied at start: a drone
//!   started from flags alone keeps them). Any other change (filters, worker, mode, operations) is
//!   logged once and takes effect at the next start.
//!
//! A failed read keeps what was read before; a refusal is logged once.

use i3cm_token::Client;
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Minutes between two reads by default.
pub const DEFAULT_MINUTES: u64 = 5;
/// After an empty lock the entry is read again at most this often.
const EMPTY_REREAD: Duration = Duration::from_secs(60);
/// While paused, the entry is read again this often.
const PAUSE_WAIT: Duration = Duration::from_secs(60);
/// Keys whose change takes effect while running.
const LIVE: &[&str] = &["paused", "retryIds", "closedIds"];
/// Live only for a drone whose path applies it ([`Watch::failed_ids_live`]).
const FAILED_IDS: &str = "failedIds";

/// The process's watch, when the drone runs against a core and read its entry.
static WATCH: OnceLock<Watch> = OnceLock::new();

/// Sets the process's watch (once).
pub fn set(w: Watch) {
    let _ = WATCH.set(w);
}

/// The process's watch, if any.
pub fn get() -> Option<&'static Watch> {
    #[cfg(test)]
    if let Some(w) = TEST.with(|t| *t.borrow()) {
        return Some(w);
    }
    WATCH.get()
}

#[cfg(test)]
thread_local! {
    /// A watch for this test thread only.
    static TEST: std::cell::RefCell<Option<&'static Watch>> = const { std::cell::RefCell::new(None) };
}

/// Uses `w` as the watch of this test thread.
#[cfg(test)]
pub fn set_for_test(w: Watch) {
    let w: &'static Watch = Box::leak(Box::new(w));
    TEST.with(|t| *t.borrow_mut() = Some(w));
}

/// Waits while the process's watch says paused; true when it waited (the
/// caller asks for work again afterwards). Without a watch: false.
pub fn hold_while_paused(stop: &AtomicBool, deadline: Instant) -> bool {
    get().is_some_and(|w| w.hold_while_paused(stop, deadline))
}

/// Whether the process's watch says paused (without a watch: no).
pub fn paused() -> bool {
    get().is_some_and(|w| w.paused())
}

/// A lock by filter found nothing: the entry is read again (at most once a
/// minute); true when the drone is paused now.
pub fn noticed_empty() -> bool {
    get().is_some_and(|w| w.noticed_empty())
}

/// What the job mode may take over while running.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Live {
    pub retry_ids: Option<Vec<String>>,
    pub closed_ids: Option<Vec<String>>,
    /// `failedIds`: only for a drone whose path takes it over while running.
    pub failed_ids: Option<Vec<String>>,
}

pub struct Watch {
    client: Client,
    /// `None`: read again only to notice a pause.
    every: Option<Duration>,
    /// Keys a flag set: the entry does not change them.
    flagged: BTreeSet<String>,
    /// `failedIds` takes effect while running (the job frame on the
    /// kernel's failure path); otherwise its change waits for a restart.
    failed_live: bool,
    st: Mutex<St>,
}

impl std::fmt::Debug for Watch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Watch").field("every", &self.every).finish_non_exhaustive()
    }
}

struct St {
    /// The entry's `config` as read at start, for the changes that wait for a restart.
    first: Value,
    config: Value,
    /// `None`: never read (or due at once).
    read_at: Option<Instant>,
    paused: bool,
    /// `first` holds a successful read.
    have_first: bool,
    /// The last set of changes logged as waiting for a restart.
    said: BTreeSet<String>,
    /// A refusal of the read was logged.
    refused: bool,
}

/// `config` of an entry, its settings text parsed.
fn config_of(me: &Value) -> Value {
    let mut cfg = me["config"].clone();
    if let Some(t) = cfg["settings"].as_str() {
        cfg["settings"] = serde_json::from_str(t).unwrap_or(Value::Null);
    }
    cfg
}

/// A setting: under `settings` first, else at the top of `config`.
fn setting<'a>(cfg: &'a Value, k: &str) -> &'a Value {
    match cfg["settings"].get(k) {
        Some(v) if !v.is_null() => v,
        _ => &cfg[k],
    }
}

fn paused_of(cfg: &Value) -> bool {
    cfg["paused"].as_bool().or_else(|| setting(cfg, "paused").as_bool()).unwrap_or(false)
}

/// Keys of `config` and its settings whose values differ.
fn changed(a: &Value, b: &Value) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    let mut walk = |x: &Value, y: &Value, prefix: &str| {
        let names: BTreeSet<&String> = x.as_object().into_iter().flat_map(|o| o.keys()).chain(y.as_object().into_iter().flat_map(|o| o.keys())).collect();
        for k in names {
            if k == "settings" && prefix.is_empty() {
                continue;
            }
            if x.get(k) != y.get(k) {
                keys.insert(k.to_string());
            }
        }
    };
    walk(a, b, "");
    walk(&a["settings"], &b["settings"], "settings");
    keys
}

fn list(v: &Value) -> Option<Vec<String>> {
    v.as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
}

impl Watch {
    /// A watch from the entry read at start (`None`: not read; the first
    /// read comes at once). `minutes` 0: read again only to notice a pause.
    pub fn new(client: Client, me: Option<&Value>, minutes: u64, flagged: &[&str]) -> Watch {
        let config = me.map(config_of).unwrap_or(Value::Null);
        if paused_of(&config) {
            eprintln!("i3cm-drone: paused by the drone's configuration (paused: true); no new work until the pause is lifted");
        }
        Watch {
            client,
            every: (minutes > 0).then(|| Duration::from_secs(minutes.saturating_mul(60))),
            flagged: flagged.iter().map(|s| s.to_string()).collect(),
            failed_live: false,
            st: Mutex::new(St {
                paused: paused_of(&config),
                first: config.clone(),
                have_first: me.is_some(),
                config,
                read_at: me.map(|_| Instant::now()),
                said: BTreeSet::new(),
                refused: false,
            }),
        }
    }

    /// Whether a change of `failedIds` takes effect while running.
    pub fn failed_ids_live(mut self, on: bool) -> Watch {
        self.failed_live = on;
        self
    }

    fn is_live(&self, key: &str) -> bool {
        LIVE.contains(&key) || (self.failed_live && key == FAILED_IDS)
    }

    /// Reads the entry now.
    fn read(&self) {
        let r = self.client.drone_me();
        let mut st = self.st.lock().unwrap();
        st.read_at = Some(Instant::now());
        let me = match r {
            Ok(me) => me,
            Err(e) => {
                if !matches!(e, i3cm_core_client::Error::Infra(_)) && !st.refused {
                    st.refused = true;
                    eprintln!("i3cm-drone: GET /v1/drones/me: {}; going on with what was read before", i3cm_tickets::redact(&e.to_string()));
                }
                return;
            }
        };
        st.refused = false;
        let config = config_of(&me);
        if !st.have_first {
            st.first = config.clone();
            st.have_first = true;
        }
        let paused = paused_of(&config);
        if paused != st.paused {
            eprintln!("{}", if paused { "i3cm-drone: paused by the drone's configuration (paused: true); no new work until the pause is lifted" } else { "i3cm-drone: resumed: the drone's configuration is no longer paused" });
            st.paused = paused;
        }
        let waiting: BTreeSet<String> = changed(&st.first, &config).into_iter().filter(|k| !self.is_live(k)).collect();
        if !waiting.is_empty() && waiting != st.said {
            eprintln!("i3cm-drone: the drone's configuration changed ({}); that takes effect at the next start", waiting.iter().cloned().collect::<Vec<_>>().join(", "));
        }
        st.said = waiting;
        st.config = config;
    }

    /// Reads the entry again when it is due.
    pub fn tick(&self) {
        let Some(every) = self.every else { return };
        if self.due(every) {
            self.read();
        }
    }

    fn due(&self, after: Duration) -> bool {
        self.st.lock().unwrap().read_at.is_none_or(|t| t.elapsed() >= after)
    }

    pub fn paused(&self) -> bool {
        self.st.lock().unwrap().paused
    }

    /// See [`noticed_empty`].
    pub fn noticed_empty(&self) -> bool {
        if self.due(EMPTY_REREAD) {
            self.read();
        }
        self.paused()
    }

    /// See [`hold_while_paused`]: one wait of at most a minute (less at
    /// the deadline or a stop), then the entry is read again.
    pub fn hold_while_paused(&self, stop: &AtomicBool, deadline: Instant) -> bool {
        self.tick();
        if !self.paused() {
            return false;
        }
        let end = (Instant::now() + if cfg!(test) { Duration::from_millis(20) } else { PAUSE_WAIT }).min(deadline);
        while Instant::now() < end && !stop.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 500 }).min(end.saturating_duration_since(Instant::now())));
        }
        if !stop.load(Ordering::Relaxed) && Instant::now() < deadline {
            self.read();
        }
        true
    }

    /// The settings the job mode takes over while running, as read last
    /// (`None`: not in the entry, or set by a flag).
    pub fn live(&self) -> Live {
        let st = self.st.lock().unwrap();
        let take = |k: &str| if self.flagged.contains(k) { None } else { list(setting(&st.config, k)) };
        Live { retry_ids: take("retryIds"), closed_ids: take("closedIds"), failed_ids: if self.failed_live { take(FAILED_IDS) } else { None } }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use serde_json::json;

    const ME: &str = "GET /v1/drones/me";

    fn me(paused: bool, filter: &str, retry: &[&str]) -> String {
        json!({"name": "d1", "config": {"filters": [filter], "worker": "templates", "paused": paused, "settings": {"mode": "job", "retryIds": retry}}}).to_string()
    }

    fn watch(m: &Mock, minutes: u64, flagged: &[&str]) -> Watch {
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let start: Value = serde_json::from_str(&me(false, "tpl:toRender", &["a.x"])).unwrap();
        Watch::new(c, Some(&start), minutes, flagged)
    }

    fn reads(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with(ME)).count()
    }

    #[test]
    fn an_empty_lock_reads_the_entry_again_and_a_pause_holds_the_drone() {
        let m = crate::job::test_mock();
        m.answer(ME, 200, &me(true, "tpl:toRender", &["a.x"]), false);
        let w = watch(&m, 5, &[]);
        assert!(!w.paused());
        // just read at start: an empty lock reads nothing within the minute
        assert!(!w.noticed_empty());
        assert_eq!(reads(&m), 0);
        w.st.lock().unwrap().read_at = None;
        assert!(w.noticed_empty(), "the entry now says paused");
        assert_eq!(reads(&m), 1);
        // paused: each hold waits, then reads once; no lock, no busy loop
        let stop = AtomicBool::new(false);
        let far = Instant::now() + Duration::from_secs(60);
        assert!(w.hold_while_paused(&stop, far));
        assert_eq!(reads(&m), 2);
        assert!(m.log().iter().all(|l| l.starts_with(ME)), "nothing else: {:?}", m.log());
        // lifted: the next hold goes on at once
        m.answer(ME, 200, &me(false, "tpl:toRender", &["a.x"]), false);
        assert!(w.hold_while_paused(&stop, far), "the wait that sees the lift still counts");
        assert!(!w.paused());
        assert!(!w.hold_while_paused(&stop, far));
        // a stop ends the wait without a read
        m.answer(ME, 200, &me(true, "tpl:toRender", &["a.x"]), false);
        w.st.lock().unwrap().read_at = None;
        assert!(w.noticed_empty());
        let n = reads(&m);
        stop.store(true, Ordering::Relaxed);
        assert!(w.hold_while_paused(&stop, far));
        assert_eq!(reads(&m), n);
    }

    #[test]
    fn the_entry_is_read_again_every_n_minutes_and_safe_settings_go_live() {
        let m = crate::job::test_mock();
        m.answer(ME, 200, &me(false, "tpl:toRenderOffice", &["b.y"]), false);
        let w = watch(&m, 5, &[]);
        w.tick();
        assert_eq!(reads(&m), 0, "not due yet");
        assert_eq!(w.live().retry_ids, Some(vec!["a.x".to_string()]));
        w.st.lock().unwrap().read_at = None;
        w.tick();
        assert_eq!(reads(&m), 1);
        assert_eq!(w.live(), Live { retry_ids: Some(vec!["b.y".into()]), closed_ids: None, failed_ids: None }, "retryIds live");
        // the filter changed: waits for a restart, logged once
        assert_eq!(w.st.lock().unwrap().said, BTreeSet::from(["filters".to_string()]));
        // a flag wins over the entry
        let w = watch(&m, 5, &["retryIds"]);
        w.st.lock().unwrap().read_at = None;
        w.tick();
        assert_eq!(w.live().retry_ids, None);
        assert_eq!(w.st.lock().unwrap().said, BTreeSet::from(["filters".to_string()]), "a flagged live key is not reported");
        // not read at start: the first read is the base, nothing changed
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let w = Watch::new(c, None, 5, &[]);
        w.tick();
        assert!(w.st.lock().unwrap().said.is_empty());
        assert_eq!(w.st.lock().unwrap().first["filters"], json!(["tpl:toRenderOffice"]));
        // 0 minutes: read again only to notice a pause
        let w = watch(&m, 0, &[]);
        w.st.lock().unwrap().read_at = None;
        let n = reads(&m);
        w.tick();
        assert_eq!(reads(&m), n);
    }

    #[test]
    fn failed_ids_go_live_only_where_the_path_applies_them() {
        let m = crate::job::test_mock();
        let entry = |failed: &[&str]| json!({"name": "d1", "config": {"filters": ["tpl:toRender"], "worker": "templates", "settings": {"mode": "job", "failedIds": failed}}}).to_string();
        let start: Value = serde_json::from_str(&entry(&["a.f"])).unwrap();
        m.answer(ME, 200, &entry(&["b.f"]), false);
        let new = |live: bool| {
            let mut c = Client::new(&m.base(), "t");
            c.backoff = Duration::ZERO;
            Watch::new(c, Some(&start), 5, &[]).failed_ids_live(live)
        };
        // the job frame on the kernel's path: taken over, nothing logged
        let w = new(true);
        w.st.lock().unwrap().read_at = None;
        w.tick();
        assert_eq!(w.live().failed_ids, Some(vec!["b.f".to_string()]));
        assert!(w.st.lock().unwrap().said.is_empty());
        // any other path: the change waits for the next start, and says so
        let w = new(false);
        w.st.lock().unwrap().read_at = None;
        w.tick();
        assert_eq!(w.live().failed_ids, None);
        assert_eq!(w.st.lock().unwrap().said, BTreeSet::from(["failedIds".to_string()]));
        // flagged: neither taken over nor reported
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let w = Watch::new(c, Some(&start), 5, &["failedIds"]).failed_ids_live(true);
        w.st.lock().unwrap().read_at = None;
        w.tick();
        assert_eq!(w.live().failed_ids, None);
        assert!(w.st.lock().unwrap().said.is_empty());
    }

    #[test]
    fn a_failed_read_keeps_what_was_read() {
        let m = crate::job::test_mock();
        m.answer(ME, 404, r#"{"error_id": "drone.not_a_drone"}"#, false);
        let w = watch(&m, 5, &[]);
        w.st.lock().unwrap().read_at = None;
        assert!(!w.noticed_empty());
        assert_eq!(w.live().retry_ids, Some(vec!["a.x".to_string()]));
        m.answer(ME, 503, r#"{"error_id": "server.busy"}"#, false);
        w.st.lock().unwrap().read_at = None;
        assert!(!w.noticed_empty());
    }

    #[test]
    fn paused_comes_from_the_entry_or_its_settings() {
        assert!(paused_of(&json!({"paused": true})));
        assert!(paused_of(&json!({"settings": {"paused": true}})));
        assert!(!paused_of(&json!({"paused": false, "settings": {"paused": true}})));
        assert!(!paused_of(&Value::Null));
        assert_eq!(changed(&json!({"a": 1, "settings": {"b": 2}}), &json!({"a": 1, "settings": {"b": 3}, "c": 0})), BTreeSet::from(["b".to_string(), "c".to_string()]));
    }
}
