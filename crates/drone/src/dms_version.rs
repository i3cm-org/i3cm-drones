//! The version of dms the kernel names (`GET /v1/modules`), and its order
//! (semantic versions: a release after its pre-releases).

use serde_json::Value;
use std::cmp::Ordering;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The first dms whose `finishUnpack` takes archives of many parts within
/// the kernel's `module.timeout` (D-27); older ones get at most
/// [`OLD_DMS_MAX_PARTS`] parts per archive.
pub const MANY_PARTS_DMS: &str = "0.7.0-alpha.11";
/// The parts per archive dms asks for before [`MANY_PARTS_DMS`].
pub const OLD_DMS_MAX_PARTS: usize = 1000;
/// The parts per archive dms 0.7.0-alpha.11 to alpha.13 takes at most (the
/// hard limit of its contract then, section 9.4).
pub const NEW_DMS_MAX_PARTS: usize = 25_000;
/// The first dms whose contract (section 9.4) takes at most
/// [`CONTRACT_MAX_PARTS`] parts per archive, with or without a transaction.
pub const SMALL_CONTRACT_DMS: &str = "0.7.0-alpha.14";
/// The parts per archive dms's contract takes from [`SMALL_CONTRACT_DMS`]
/// on, and the default of the unpacker from [`MANY_PARTS_DMS`] on (25,000
/// files ran into `module.timeout` in `dms:checkArchives` on a filled
/// tenant).
pub const CONTRACT_MAX_PARTS: usize = 10_000;
/// The first dms with event lists for the renderers (`<list>Events` on
/// the rendering records, `contentPendingEvents` on the documents); its
/// work lists answer `filter.not_bindable` for events.
pub const EVENT_LISTS_DMS: &str = "0.7.0-alpha.20";
/// The first dms whose rendering work lists reach the document's mark of
/// new content, so the kernel carries no events for them.
pub const UNBINDABLE_LISTS_DMS: &str = "0.6.0-alpha.5";

type Version = ((u64, u64, u64), Vec<String>);

/// A version text as `major.minor.patch` and its pre-release identifiers
/// (`v` and a build suffix ignored).
pub fn parse(v: &str) -> Option<Version> {
    let v = v.trim().trim_start_matches('v').split('+').next()?;
    let (core, pre) = match v.split_once('-') {
        Some((c, p)) => (c, p.split('.').map(String::from).collect()),
        None => (v, Vec::new()),
    };
    let mut it = core.split('.').map(|p| p.parse::<u64>().ok());
    Some(((it.next()??, it.next().flatten().unwrap_or(0), it.next().flatten().unwrap_or(0)), pre))
}

/// Semantic-version order: a release after its pre-releases, numeric
/// identifiers by number and before alphanumeric ones.
pub fn cmp(a: &Version, b: &Version) -> Ordering {
    a.0.cmp(&b.0).then_with(|| match (a.1.is_empty(), b.1.is_empty()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            for (x, y) in a.1.iter().zip(&b.1) {
                let o = match (x.parse::<u64>(), y.parse::<u64>()) {
                    (Ok(m), Ok(n)) => m.cmp(&n),
                    (Ok(_), Err(_)) => Ordering::Less,
                    (Err(_), Ok(_)) => Ordering::Greater,
                    (Err(_), Err(_)) => x.cmp(y),
                };
                if o != Ordering::Equal {
                    return o;
                }
            }
            a.1.len().cmp(&b.1.len())
        }
    })
}

/// Whether version text `v` is `min` or later (false for no version).
pub fn at_least(v: &str, min: &str) -> bool {
    match (parse(v), parse(min)) {
        (Some(a), Some(b)) => cmp(&a, &b).is_ge(),
        _ => false,
    }
}

/// The version dms names in `GET /v1/modules` (a list, or one under
/// `modules` or `items`); `Err` with why there is none.
pub fn of_dms(modules: &Value) -> Result<String, String> {
    let list = modules.as_array().or_else(|| modules["modules"].as_array()).or_else(|| modules["items"].as_array());
    let Some(dms) = list.into_iter().flatten().find(|m| m["name"].as_str() == Some("dms")) else {
        return Err("dms is not listed".into());
    };
    match dms["version"].as_str() {
        Some(v) if parse(v).is_some() => Ok(v.to_string()),
        v => Err(format!("dms names no version ({v:?})")),
    }
}

/// The parts per archive the unpacker takes when nothing is set: dms older
/// than [`MANY_PARTS_DMS`] (or not known) [`OLD_DMS_MAX_PARTS`], else
/// dms's contract, [`CONTRACT_MAX_PARTS`].
pub fn default_max_parts(dms: Option<&str>) -> Option<usize> {
    match dms {
        Some(v) if at_least(v, MANY_PARTS_DMS) => Some(CONTRACT_MAX_PARTS),
        _ => Some(OLD_DMS_MAX_PARTS),
    }
}

/// The parts per archive past which dms cannot take an archive at all (a
/// `module.timeout` on the last finish is then final): [`CONTRACT_MAX_PARTS`]
/// from [`SMALL_CONTRACT_DMS`] on, else (also not known) [`NEW_DMS_MAX_PARTS`].
pub fn hard_max_parts(dms: Option<&str>) -> usize {
    match dms {
        Some(v) if at_least(v, SMALL_CONTRACT_DMS) => CONTRACT_MAX_PARTS,
        _ => NEW_DMS_MAX_PARTS,
    }
}

/// What reading the version of dms gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reading {
    /// dms names this version.
    Version(String),
    /// The modules list dms, but without a version (taken as older).
    NoVersion(String),
    /// `GET /v1/modules` was not answered (a time-out, a busy core, a
    /// refusal) or does not list dms: the version is not known for now.
    Unanswered(String),
}

impl Reading {
    /// A line for the log.
    pub fn line(&self) -> String {
        match self {
            Reading::Version(v) => format!("dms {v}"),
            Reading::NoVersion(why) => format!("dms listed without a version ({})", i3cm_tickets::redact(why)),
            Reading::Unanswered(why) => format!("dms version not read ({})", i3cm_tickets::redact(why)),
        }
    }

    /// The version, when known.
    pub fn version(&self) -> Option<&str> {
        match self {
            Reading::Version(v) => Some(v),
            _ => None,
        }
    }
}

/// What the modules the kernel lists say of dms: one not listed is as
/// good as not answered (a kernel starting up, a module not yet loaded).
pub fn of_modules(modules: &Value) -> Reading {
    let list = modules.as_array().or_else(|| modules["modules"].as_array()).or_else(|| modules["items"].as_array());
    if !list.into_iter().flatten().any(|m| m["name"].as_str() == Some("dms")) {
        return Reading::Unanswered("dms is not listed".into());
    }
    match of_dms(modules) {
        Ok(v) => Reading::Version(v),
        Err(why) => Reading::NoVersion(why),
    }
}

/// Reads the version of dms once (`GET /v1/modules`).
pub fn read(client: &i3cm_token::Client) -> Reading {
    match client.get("/v1/modules") {
        Ok(r) => of_modules(&r.body),
        Err(e) => Reading::Unanswered(e.to_string()),
    }
}

/// Reads the version of dms at start: one not read is asked again up to
/// `tries` times in all, pausing `pause`, twice as long each time.
pub fn read_at_start(client: &i3cm_token::Client, tries: u32, pause: Duration) -> Reading {
    let mut r = read(client);
    for n in 1..tries {
        if !matches!(r, Reading::Unanswered(_)) {
            break;
        }
        std::thread::sleep(pause * 2u32.pow(n - 1));
        r = read(client);
    }
    r
}

/// How often the version is read again during a run, so that an update of
/// dms is noticed.
pub const REFRESH: Duration = Duration::from_secs(600);

/// The version of dms during a run: read at start, again every
/// [`REFRESH`], and at once before a limit that depends on it is applied
/// while it is not read.
#[derive(Debug)]
pub struct Watch {
    state: Mutex<(Reading, Instant)>,
    every: Duration,
}

/// The parts per archive the default allows: none, or at most `max`, and
/// whether that rests on a version read (`sure`); a limit from a version
/// not read never leads to a final failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
    pub max: usize,
    pub sure: bool,
}

impl Watch {
    pub fn new(r: Reading) -> Self {
        Watch { state: Mutex::new((r, Instant::now())), every: REFRESH }
    }

    /// Tests: how often it is read again.
    #[cfg(test)]
    pub fn every(mut self, d: Duration) -> Self {
        self.every = d;
        self
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, (Reading, Instant)> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// What was read last.
    pub fn last(&self) -> Reading {
        self.lock().0.clone()
    }

    /// The version, read again when the last reading is older than the
    /// refresh time (a reading not answered keeps the one before, unless
    /// that was not read either).
    pub fn now(&self, client: &i3cm_token::Client) -> Reading {
        let stale = self.lock().1.elapsed() >= self.every;
        if stale {
            self.reread(client)
        } else {
            self.last()
        }
    }

    /// Reads the version again at once.
    pub fn reread(&self, client: &i3cm_token::Client) -> Reading {
        let r = read(client);
        let mut st = self.lock();
        let before = st.0.clone();
        st.1 = Instant::now();
        // not answered (or dms not listed): what was known stays
        if matches!(r, Reading::Unanswered(_)) && !matches!(before, Reading::Unanswered(_)) {
            return before;
        }
        if r != before {
            eprintln!("i3cm-drone: {} (before: {})", r.line(), before.line());
        }
        st.0 = r.clone();
        r
    }

    /// The default limit of parts for `files` files: read again at once
    /// when the version is not read and the limit would refuse them.
    pub fn limit(&self, client: &i3cm_token::Client, files: usize) -> Option<Limit> {
        let mut r = self.now(client);
        if matches!(r, Reading::Unanswered(_)) && default_max_parts(None).is_some_and(|m| files > m) {
            r = self.reread(client);
        }
        default_max_parts(r.version()).map(|max| Limit { max, sure: !matches!(r, Reading::Unanswered(_)) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn versions_in_order_and_the_default_limit_of_parts() {
        for (a, b) in [("0.7.0-alpha.9", "0.7.0-alpha.10"), ("0.7.0-alpha", "0.7.0-alpha.1"), ("0.7.0-alpha.11", "0.7.0-beta.1"), ("0.7.0-beta.1", "0.7.0"), ("0.7.0", "v0.7.1"), ("0.6.99", "0.7.0-alpha.1")] {
            assert!(cmp(&parse(a).unwrap(), &parse(b).unwrap()).is_lt(), "{a} < {b}");
        }
        assert!(at_least("0.8.1+build.3", "0.7.0-alpha.11") && !at_least("x", "0.7.0"));
        assert_eq!(of_dms(&json!([{"name": "dms", "version": "0.7.0-alpha.10"}])), Ok("0.7.0-alpha.10".into()));
        assert_eq!(of_dms(&json!({"modules": [{"name": "base"}, {"name": "dms", "version": "0.8.1"}]})), Ok("0.8.1".into()));
        assert!(of_dms(&json!([{"name": "mail", "version": "0.16.0"}])).is_err() && of_dms(&json!([{"name": "dms"}])).is_err());
        assert_eq!(default_max_parts(Some("0.7.0-alpha.10")), Some(OLD_DMS_MAX_PARTS));
        assert_eq!(default_max_parts(None), Some(OLD_DMS_MAX_PARTS));
        assert_eq!(default_max_parts(Some("0.7.0-alpha.11")), Some(CONTRACT_MAX_PARTS));
        assert_eq!(default_max_parts(Some("0.7.0")), Some(10_000));
        // past it nothing goes: 25,000 for alpha.11 to alpha.13 (and not known), 10,000 later
        assert_eq!((hard_max_parts(Some("0.7.0-alpha.11")), hard_max_parts(Some("0.7.0-alpha.13")), hard_max_parts(None)), (25_000, 25_000, 25_000));
        assert_eq!((hard_max_parts(Some("0.7.0-alpha.14")), hard_max_parts(Some("0.7.0"))), (10_000, 10_000));
    }

    #[test]
    fn a_version_not_read_is_asked_again_and_never_sure() {
        let m = crate::job::test_mock();
        let mut c = i3cm_token::Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        // not read at start: asked again; then answered
        for _ in 0..i3cm_core_client::RETRIES {
            m.queue("GET /v1/modules", 502, "bad gateway");
        }
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms", "version": "0.7.0-alpha.10"}]"#, false);
        assert_eq!(read_at_start(&c, 3, Duration::ZERO), Reading::Version("0.7.0-alpha.10".into()));
        // not listed: as not answered
        m.answer("GET /v1/modules", 200, r#"[{"name": "base", "version": "0.13.0"}]"#, false);
        assert!(matches!(read(&c), Reading::Unanswered(_)));
        let w = Watch::new(Reading::Version("0.7.0-alpha.11".into())).every(Duration::ZERO);
        assert_eq!(w.now(&c), Reading::Version("0.7.0-alpha.11".into()), "a known version stays");
        assert_eq!(w.limit(&c, 5000), Some(Limit { max: CONTRACT_MAX_PARTS, sure: true }));
        let w = Watch::new(read(&c));
        assert_eq!(w.limit(&c, 5000), Some(Limit { max: OLD_DMS_MAX_PARTS, sure: false }));
        // listed without a version: read, the default limit is sure
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms"}]"#, false);
        assert!(matches!(read(&c), Reading::NoVersion(_)));
        let w = Watch::new(read(&c));
        assert_eq!(w.limit(&c, 5000), Some(Limit { max: OLD_DMS_MAX_PARTS, sure: true }));
        // not read: below the limit nothing is asked; above it, asked again at once
        let m = crate::job::test_mock();
        let mut c = i3cm_token::Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        m.answer("GET /v1/modules", 503, r#"{"error_id": "server.busy"}"#, false);
        let w = Watch::new(read_at_start(&c, 2, Duration::ZERO));
        assert!(matches!(w.last(), Reading::Unanswered(_)));
        let n = m.log().len();
        assert_eq!(w.limit(&c, 10), Some(Limit { max: OLD_DMS_MAX_PARTS, sure: false }));
        assert_eq!(m.log().len(), n, "nothing asked below the limit");
        assert_eq!(w.limit(&c, 5000), Some(Limit { max: OLD_DMS_MAX_PARTS, sure: false }), "never sure while not read");
        assert!(m.log().len() > n);
        // dms answers again, updated: its own limit
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms", "version": "0.7.0-alpha.11"}]"#, false);
        assert_eq!(w.limit(&c, 5000), Some(Limit { max: CONTRACT_MAX_PARTS, sure: true }));
        // a refresh after its time notices an update; one not answered keeps the version before
        let w = Watch::new(Reading::Version("0.7.0-alpha.10".into())).every(Duration::ZERO);
        assert_eq!(w.limit(&c, 5000), Some(Limit { max: CONTRACT_MAX_PARTS, sure: true }));
        m.answer("GET /v1/modules", 503, r#"{"error_id": "server.busy"}"#, false);
        assert_eq!(w.now(&c), Reading::Version("0.7.0-alpha.11".into()));
    }
}
