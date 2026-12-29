//! The version of dms during a run, and what the drone takes from it. The
//! reading and the order of versions are those of `i3cm-dms-version`.

pub use i3cm_dms_version::{at_least, read_at_start, Reading, Watch};
#[cfg(test)]
pub use i3cm_dms_version::{of_modules, read};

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

/// The parts per archive the default allows: none, or at most `max`, and
/// whether that rests on a version read (`sure`); a limit from a version
/// not read never leads to a final failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
    pub max: usize,
    pub sure: bool,
}

/// The default limit of parts, taken from the [`Watch`].
pub trait LimitOf {
    /// The watch itself.
    fn watch(&self) -> &Watch;

    /// The default limit of parts for `files` files: read again at once
    /// when the version is not read and the limit would refuse them.
    fn limit(&self, client: &i3cm_token::Client, files: usize) -> Option<Limit> {
        let mut r = self.watch().now(client);
        if matches!(r, Reading::Unanswered(_)) && default_max_parts(None).is_some_and(|m| files > m) {
            r = self.watch().reread(client);
        }
        default_max_parts(r.version()).map(|max| Limit { max, sure: !matches!(r, Reading::Unanswered(_)) })
    }
}

impl LimitOf for Watch {
    fn watch(&self) -> &Watch {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn the_default_limit_of_parts() {
        assert!(at_least("0.8.1+build.3", "0.7.0-alpha.11"));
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
