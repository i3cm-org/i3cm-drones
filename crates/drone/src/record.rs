//! Records of the module's work lists: since dms 0.5 the filters hand out
//! records (`dms:RenderRecord`, `dms:UnpackRecord`), objects of their own
//! that name their document in `documentId`. A drone locks the record and
//! sends its operations for the document. Shared helpers for the modes that
//! work on records.

use i3cm_core_client::{Error, Reply};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// An attribute of a type at an object, as `GET /v1/objects/{id}` gives
/// them (under `parts[].attributes`).
pub(crate) fn attr<'v>(o: &'v Value, name: &str) -> Option<&'v Value> {
    o["parts"].as_array().into_iter().flatten().map(|t| &t["attributes"][name]).find(|v| !v.is_null())
}

/// The document a record names (`documentId`), if it is an object id.
/// The string is what counts, not the reference end: it stays when the
/// document is deleted.
pub(crate) fn document_id(record: &Value) -> Option<String> {
    attr(record, "documentId").and_then(Value::as_str).filter(|d| crate::unpack::is_id(d)).map(String::from)
}

/// The first object at a reference end of an object in an answer of
/// `POST /v1/objects/batch` with `references: true` (a list of ids or of
/// objects with `id`, or one of them).
pub(crate) fn first_ref(o: &Value, end: &str) -> Option<String> {
    let v = &o["references"][end];
    let one = match v.as_array() {
        Some(a) => a.first()?,
        None => v,
    };
    one.as_str().or_else(|| one["id"].as_str()).filter(|s| !s.is_empty()).map(String::from)
}

/// The mark of a success that stored nothing because the matter is settled
/// (`done`, any value): the field counts, not its value.
pub(crate) fn done_mark(r: &Result<Reply, Error>) -> Option<String> {
    let d = r.as_ref().ok()?.body.get("done").filter(|d| !d.is_null())?;
    Some(d.as_str().map(String::from).unwrap_or_else(|| d.to_string()))
}

/// Counts in a row per record, in memory (a restart starts them again).
#[derive(Default)]
pub(crate) struct Streak(Mutex<HashMap<String, (u32, Instant)>>);

/// Most keys a per-record map holds; the oldest go first.
const MAX_KEYS: usize = 10_000;

impl Streak {
    /// One more for `id`; gives the count.
    pub(crate) fn bump(&self, id: &str) -> u32 {
        let mut m = self.0.lock().unwrap();
        // Records seen once and never again would stay for the process's
        // life: past the bound the one touched longest ago goes.
        if m.len() >= MAX_KEYS && !m.contains_key(id) {
            if let Some(old) = m.iter().min_by_key(|(_, (_, at))| *at).map(|(k, _)| k.clone()) {
                m.remove(&old);
            }
        }
        let e = m.entry(id.to_string()).or_insert((0, Instant::now()));
        e.0 += 1;
        e.1 = Instant::now();
        e.0
    }

    /// The job on `id` ended otherwise: the count starts again.
    pub(crate) fn clear(&self, id: &str) {
        self.0.lock().unwrap().remove(id);
    }
}

/// Downloads whose content did not match the hash read before, per record.
pub(crate) static HASH_MISMATCH: std::sync::LazyLock<Streak> = std::sync::LazyLock::new(Default::default);

/// Mismatches in a row after which a record is listed.
pub(crate) const MISMATCHES: u32 = 3;

/// Keys whose last try failed, so the next one waits a while.
#[derive(Default)]
pub(crate) struct Pace(Mutex<HashMap<String, Instant>>);

impl Pace {
    /// True when `key` may be tried now: never failed, or failed `every` ago.
    pub(crate) fn due(&self, key: &str, every: Duration) -> bool {
        self.0.lock().unwrap().get(key).is_none_or(|at| at.elapsed() >= every)
    }

    /// The try of `key` did not get through.
    pub(crate) fn failed(&self, key: &str) {
        let mut m = self.0.lock().unwrap();
        if m.len() >= MAX_KEYS {
            m.clear();
        }
        m.insert(key.to_string(), Instant::now());
    }

    /// `key` is settled.
    pub(crate) fn clear(&self, key: &str) {
        self.0.lock().unwrap().remove(key);
    }
}

/// At most one log line per key in a while.
#[derive(Default)]
pub(crate) struct Quiet(Mutex<HashMap<String, (Instant, u32)>>);

impl Quiet {
    /// True when a line for `key` may be written now: the first time, and
    /// again once `every` has passed since the last line.
    pub(crate) fn may_say(&self, key: &str, every: Duration) -> bool {
        let mut m = self.0.lock().unwrap();
        if m.len() >= MAX_KEYS {
            m.clear();
        }
        let (at, n) = m.entry(key.to_string()).or_insert((Instant::now(), 0));
        if *n > 0 && at.elapsed() < every {
            return false;
        }
        *at = Instant::now();
        *n += 1;
        true
    }

    /// Lines written for `key` so far.
    #[cfg(test)]
    pub(crate) fn said(&self, key: &str) -> u32 {
        self.0.lock().unwrap().get(key).map(|(_, n)| *n).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn records_name_their_document_and_references_read_both_ways() {
        let r = json!({"id": "u1", "parts": [{"type": "dms:UnpackRecord", "attributes": {"documentId": "a1", "unpackParts": 3}}]});
        assert_eq!(document_id(&r).as_deref(), Some("a1"));
        assert_eq!(attr(&r, "unpackParts").and_then(Value::as_u64), Some(3));
        assert_eq!(document_id(&json!({"id": "x"})), None);
        assert_eq!(document_id(&json!({"parts": [{"attributes": {"documentId": "a/../b"}}]})), None);
        assert_eq!(first_ref(&json!({"references": {"container": ["p1"]}}), "container").as_deref(), Some("p1"));
        assert_eq!(first_ref(&json!({"references": {"container": [{"id": "p2"}]}}), "container").as_deref(), Some("p2"));
        assert_eq!(first_ref(&json!({"references": {"containerOf": "p3"}}), "containerOf").as_deref(), Some("p3"));
        assert_eq!(first_ref(&json!({"references": {"container": []}}), "container"), None);
        assert_eq!(first_ref(&json!({"references": {}}), "container"), None);
    }

    #[test]
    fn streaks_and_quiet_lines() {
        let s = Streak::default();
        assert_eq!((s.bump("a"), s.bump("a"), s.bump("b")), (1, 2, 1));
        s.clear("a");
        assert_eq!(s.bump("a"), 1);
        let q = Quiet::default();
        assert!(q.may_say("k", Duration::from_secs(600)));
        assert!(!q.may_say("k", Duration::from_secs(600)));
        assert!(q.may_say("k", Duration::ZERO));
        assert_eq!(q.said("k"), 2);
        let p = Pace::default();
        assert!(p.due("r", Duration::from_secs(60)));
        p.failed("r");
        assert!(!p.due("r", Duration::from_secs(60)) && p.due("r", Duration::ZERO));
        p.clear("r");
        assert!(p.due("r", Duration::from_secs(60)));
    }
}
