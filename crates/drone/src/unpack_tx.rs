//! The unpacking in one explicit transaction of the kernel (kernel
//! 0.13.0-alpha.2 and later, feature `module-transactions`): the calls of
//! dms's unpack contract (section 9) join the transaction by route
//! (`POST /v1/modules/{name}/ops/{op}?transaction=<id>`), so the parts of
//! an archive become valid at once with `POST /v1/transactions/{id}/end`,
//! or not at all.
//!
//! The lifecycle, per archive and lock by filter
//! ([`crate::unpack_part`]): the pre-check runs first, outside any
//! transaction (download, hash, the whole package read in the child); then
//! `begin` (with the archive's version as expected version), the id noted
//! in the drone's registry ([`crate::held`]) and in a file of the work
//! directory, write locks for the transaction on the archive and its rooms,
//! the groups of parts and `finishUnpack` inside it, and `end`. Every other
//! way out rolls the transaction back before anything is reported to the
//! kernel, so a failed attempt leaves nothing behind. A crash leaves the
//! file: the next start rolls back what it names; otherwise the kernel
//! aborts the transaction at its deadline.

use i3cm_core_client::{Error, Reply};
use i3cm_token::Client;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The kernel's feature for module operations inside a transaction.
pub const FEATURE: &str = "module-transactions";
/// The deadline asked for by default, in seconds (the tenant's default
/// limit; a tenant with a lower one answers `tx.bad_ttl` with its `max`).
pub const TTL: u32 = 3600;
/// The oldest dms whose unpack calls may run in a transaction (drone
/// contract 9.2: "without a change of these calls"); its pre-releases count.
pub const MIN_DMS: (u64, u64, u64) = (0, 7, 0);
/// Tries of `end` at most (a lock it ran into, a lost answer).
const END_TRIES: u32 = 10;

/// Whether the unpacker works in transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mode {
    /// Never: each call of dms is an order of its own (as before 0.4).
    #[default]
    Off,
    /// Always; a kernel without [`FEATURE`] stops the drone at its start.
    On,
    /// When the kernel lists [`FEATURE`] and dms is [`MIN_DMS`] or later.
    Auto,
}

impl Mode {
    pub fn parse(s: &str) -> Option<Mode> {
        match s {
            "off" => Some(Mode::Off),
            "on" => Some(Mode::On),
            "auto" => Some(Mode::Auto),
            _ => None,
        }
    }
}

/// The transaction settings of the unpacker.
#[derive(Debug, Clone)]
pub struct TxConfig {
    /// The deadline asked for at `begin`, in seconds.
    pub ttl: u32,
    /// Write locks for the transaction on the archive's rooms as well (the
    /// archive itself is always locked).
    pub lock_rooms: bool,
    /// Where open transactions are noted (one file per id), for a start
    /// after a crash.
    pub memo: PathBuf,
    /// The kernel refused a lock of a transaction on rooms (other than
    /// `lock.held`): rooms are no longer locked in this run.
    pub rooms_refused: Arc<AtomicBool>,
}

impl TxConfig {
    pub fn new(work: &Path) -> TxConfig {
        TxConfig { ttl: TTL, lock_rooms: true, memo: work.join("tx-open"), rooms_refused: Arc::default() }
    }
}

/// Whether `GET /v1/version` lists [`FEATURE`].
pub fn kernel_has(version: &Value) -> bool {
    version["features"].as_array().is_some_and(|f| f.iter().any(|x| x.as_str() == Some(FEATURE)))
}

/// `major.minor.patch` of a version text (`v` and a pre-release or build
/// suffix ignored).
fn triple(v: &str) -> Option<(u64, u64, u64)> {
    let core = v.trim().trim_start_matches('v').split(['-', '+']).next()?;
    let mut it = core.split('.').map(|p| p.parse::<u64>().ok());
    Some((it.next()??, it.next().flatten().unwrap_or(0), it.next().flatten().unwrap_or(0)))
}

/// The version of dms from `GET /v1/modules` (a list, or one under
/// `modules` or `items`), when it is [`MIN_DMS`] or later; `Err` with why
/// not.
pub fn dms_fits(modules: &Value) -> Result<String, String> {
    let list = modules.as_array().or_else(|| modules["modules"].as_array()).or_else(|| modules["items"].as_array());
    let Some(dms) = list.into_iter().flatten().find(|m| m["name"].as_str() == Some("dms")) else {
        return Err("dms is not listed".into());
    };
    let v = dms["version"].as_str().unwrap_or("");
    match triple(v) {
        Some(t) if t >= MIN_DMS => Ok(v.to_string()),
        Some(_) => Err(format!("dms {v} is older than {}.{}.{}", MIN_DMS.0, MIN_DMS.1, MIN_DMS.2)),
        None => Err(format!("dms names no version ({v:?})")),
    }
}

/// The name of an op called inside transaction `tx` (`dms:addParts` →
/// `dms:addParts?transaction=<id>`): the client puts the op into the path.
pub fn op_in(op: &str, tx: &str) -> String {
    format!("{op}?transaction={tx}")
}

/// A transaction id the drone takes: hex digits and hyphens (a uuid), so it
/// is safe in a path and a file name.
pub fn is_tx_id(s: &str) -> bool {
    (8..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
}

/// Opens a transaction with deadline `ttl` seconds and the expected
/// versions `expect`; a tenant whose limit is lower (`tx.bad_ttl`) gets its
/// `max`. Answers the transaction.
pub fn begin(client: &Client, ttl: u32, expect: &[(&str, u64)]) -> Result<Value, Error> {
    let mut body = json!({"ttl": ttl});
    if !expect.is_empty() {
        body["expect"] = Value::Object(expect.iter().map(|(id, v)| (id.to_string(), json!(v))).collect());
    }
    let r = match client.post("/v1/transactions", &body, None) {
        Err(Error::Refused { error_id, params, .. }) if error_id == "tx.bad_ttl" && params["max"].as_u64().is_some_and(|m| m >= 1 && m < u64::from(ttl)) => {
            let max = params["max"].as_u64().unwrap_or(1);
            eprintln!("unpack: the tenant's transactions last at most {max} s (asked {ttl} s); taking {max} s");
            body["ttl"] = json!(max);
            client.post("/v1/transactions", &body, None)
        }
        r => r,
    }?;
    match r.body["id"].as_str() {
        Some(id) if is_tx_id(id) => Ok(r.body),
        _ => Err(Error::Infra(format!("POST /v1/transactions answered no transaction id ({})", r.body.as_object().map(|o| o.keys().cloned().collect::<Vec<_>>().join(", ")).unwrap_or_default()))),
    }
}

/// Write locks of transaction `tx` on `objects`.
pub fn lock(client: &Client, tx: &str, objects: &[String]) -> Result<Reply, Error> {
    client.post(&format!("/v1/transactions/{tx}/locks"), &json!({"objects": objects, "mode": "write"}), None)
}

/// Whether the transaction is still open (`resume` changes nothing).
pub fn still_open(client: &Client, tx: &str) -> bool {
    client.post(&format!("/v1/transactions/{tx}/resume"), &json!({}), None).is_ok_and(|r| r.body["state"].as_str().is_none_or(|s| s == "open"))
}

/// Rolls transaction `tx` back; one that is no longer open (aborted,
/// rolled back, committed) or unknown is fine as it is.
pub fn rollback(client: &Client, tx: &str) -> Result<(), Error> {
    match client.post(&format!("/v1/transactions/{tx}/rollback"), &json!({}), None) {
        Ok(_) => Ok(()),
        Err(Error::Refused { error_id, .. }) if error_id == "tx.not_open" || error_id == "tx.not_found" => Ok(()),
        Err(e) => Err(e),
    }
}

/// The refusal that stands for a transaction that ended without the drone
/// (`aborted`, `rolledBack`), with its state, cause and error as params.
fn ended(state: &Value) -> Error {
    let s = state["state"].as_str().unwrap_or("?");
    let cause = state["cause"].as_str().unwrap_or("");
    let inner = state["error"]["error_id"].as_str().unwrap_or("");
    // the deadline and the limit of objects keep their own ids
    let id = match (cause, inner) {
        ("expired", _) => "tx.expired",
        (_, "tx.too_large") => "tx.too_large",
        _ => "tx.not_open",
    };
    Error::Refused {
        status: 409,
        error_id: id.into(),
        description: format!("the transaction is {s}{}{}", if cause.is_empty() { String::new() } else { format!(" ({cause})") }, if inner.is_empty() { String::new() } else { format!(": {inner}") }),
        params: json!({"state": s, "cause": cause, "error": inner}),
        hint: String::new(),
    }
}

/// Ends transaction `tx`: its parts become valid. A lock the end ran into
/// (`order.retry`, the transaction stays open) and a lost answer are
/// settled by reading the transaction: `committed` is done, `open` repeats
/// the end, `ending` waits; any other state is the refusal of [`ended`].
/// A refusal of the end itself aborted the transaction and is answered.
pub fn end(client: &Client, tx: &str, deadline: Instant) -> Result<Value, Error> {
    let path = format!("/v1/transactions/{tx}/end");
    let pause = |n: u32| std::thread::sleep(Duration::from_millis(if cfg!(test) { 2 } else { 1000 } * u64::from(n.min(5))).min(deadline.saturating_duration_since(Instant::now())));
    let mut last = Error::Infra("the end was not sent".into());
    for n in 1..=END_TRIES {
        match client.post(&path, &json!({}), None) {
            Ok(r) => return Ok(r.body),
            // a repeat after a lost answer meets the ended transaction
            Err(e) if matches!(e, Error::Infra(_)) || e.error_id() == "tx.not_open" => {
                last = e;
                match client.get(&format!("/v1/transactions/{tx}")) {
                    Ok(st) => match st.body["state"].as_str() {
                        Some("committed") => return Ok(st.body),
                        Some("open" | "ending") => {
                            eprintln!("unpack: transaction {tx}: end not through yet ({}); again", i3cm_tickets::redact(&last.to_string()));
                        }
                        _ => return Err(ended(&st.body)),
                    },
                    Err(Error::Infra(_)) => {}
                    Err(e) => return Err(e),
                }
                if Instant::now() >= deadline {
                    break;
                }
                pause(n);
            }
            Err(e) => return Err(e),
        }
    }
    Err(Error::Infra(format!("the end of transaction {tx} did not come through ({})", i3cm_tickets::redact(&last.to_string()))))
}

/// The state of a transaction that went away under the drone, for a log.
pub fn state_line(client: &Client, tx: &str) -> String {
    match client.get(&format!("/v1/transactions/{tx}")) {
        Ok(st) => format!("state {}{}", st.body["state"].as_str().unwrap_or("?"), st.body["cause"].as_str().map(|c| format!(", cause {c}")).unwrap_or_default()),
        Err(e) => format!("state not read: {}", i3cm_tickets::redact(&e.to_string())),
    }
}

/// Notes the open transaction `tx` (on `archive`) in `dir`.
pub fn remember(dir: &Path, tx: &str, archive: &str) {
    if !is_tx_id(tx) {
        return;
    }
    if let Err(e) = std::fs::create_dir_all(dir).and_then(|_| std::fs::write(dir.join(tx), archive)) {
        eprintln!("unpack: WARNING: transaction {tx} not noted in {}: {e}; after a crash only its deadline ends it", dir.display());
    }
}

/// The transaction `tx` is no longer open.
pub fn forget(dir: &Path, tx: &str) {
    if is_tx_id(tx) {
        let _ = std::fs::remove_file(dir.join(tx));
    }
}

/// Rolls back the transactions an earlier run of this drone left open (a
/// crash, a kill): those noted in `dir`. Answers how many were rolled back
/// or found ended; one the kernel did not answer stays noted.
pub fn roll_back_left(client: &Client, dir: &Path) -> usize {
    let mut n = 0;
    for f in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = f.file_name().to_string_lossy().to_string();
        if !is_tx_id(&name) {
            continue;
        }
        let archive = std::fs::read_to_string(f.path()).unwrap_or_default();
        match rollback(client, &name) {
            Ok(()) => {
                n += 1;
                forget(dir, &name);
                eprintln!("unpack: transaction {name} of an earlier run (archive {}) rolled back", archive.trim().chars().take(64).collect::<String>());
            }
            Err(e) => eprintln!("unpack: transaction {name} of an earlier run not rolled back: {}; its deadline ends it", i3cm_tickets::redact(&e.to_string())),
        }
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(m: &i3cm_core_client::mock::Mock) -> Client {
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        c
    }

    #[test]
    fn modes_features_and_the_version_of_dms() {
        assert_eq!((Mode::parse("off"), Mode::parse("on"), Mode::parse("auto"), Mode::parse("yes")), (Some(Mode::Off), Some(Mode::On), Some(Mode::Auto), None));
        assert!(kernel_has(&json!({"features": ["failures", "module-transactions"]})));
        assert!(!kernel_has(&json!({"features": ["failures"]})));
        assert!(!kernel_has(&json!({"version": "0.13.0-alpha.1"})));
        assert_eq!(dms_fits(&json!([{"name": "dms", "version": "0.7.0-alpha.8"}])), Ok("0.7.0-alpha.8".into()));
        assert_eq!(dms_fits(&json!({"modules": [{"name": "base"}, {"name": "dms", "version": "0.8.1"}]})), Ok("0.8.1".into()));
        assert!(dms_fits(&json!([{"name": "dms", "version": "0.6.9"}])).unwrap_err().contains("older"));
        assert!(dms_fits(&json!([{"name": "mail", "version": "0.16.0"}])).is_err());
        assert!(dms_fits(&json!([{"name": "dms", "version": null}])).is_err());
        assert_eq!(op_in("dms:addParts", "0f1e"), "dms:addParts?transaction=0f1e");
        assert!(is_tx_id("6f1c2d3e-0000-4000-8000-0123456789ab"));
        assert!(!is_tx_id("../etc") && !is_tx_id("ab"));
    }

    #[test]
    fn begin_takes_the_tenants_deadline_when_lower() {
        let m = crate::job::test_mock();
        let c = client(&m);
        m.queue("POST /v1/transactions", 400, r#"{"error_id": "tx.bad_ttl", "params": {"min": 1, "max": 900}}"#);
        m.queue("POST /v1/transactions", 200, r#"{"id": "aaaa-bbbb-cccc", "state": "open"}"#);
        let t = begin(&c, 3600, &[("arc", 7)]).unwrap();
        assert_eq!(t["id"], "aaaa-bbbb-cccc");
        let b: Vec<Value> = m.bodies("POST /v1/transactions").iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert_eq!(b, [json!({"ttl": 3600, "expect": {"arc": 7}}), json!({"ttl": 900, "expect": {"arc": 7}})]);
        // an answer without an id is no transaction
        m.answer("POST /v1/transactions", 200, r#"{"state": "open"}"#, false);
        assert!(matches!(begin(&c, 60, &[]), Err(Error::Infra(_))));
    }

    #[test]
    fn end_settles_a_retry_and_a_lost_answer_by_the_state() {
        let m = crate::job::test_mock();
        let c = client(&m);
        let far = Instant::now() + Duration::from_secs(60);
        // committed at once
        m.queue("POST /v1/transactions/t1/end", 200, r#"{"txn": 9}"#);
        assert_eq!(end(&c, "t1", far).unwrap()["txn"], 9);
        // a lock the end ran into: open again, repeated, then committed
        m.answer("POST /v1/transactions/t2/end", 409, r#"{"error_id": "order.retry"}"#, false);
        m.queue("GET /v1/transactions/t2", 200, r#"{"state": "open"}"#);
        m.queue("GET /v1/transactions/t2", 200, r#"{"state": "committed", "txn": 10}"#);
        assert_eq!(end(&c, "t2", far).unwrap()["state"], "committed");
        // a repeat after a lost answer meets the committed transaction
        m.answer("POST /v1/transactions/t3/end", 409, r#"{"error_id": "tx.not_open", "params": {"state": "committed"}}"#, false);
        m.answer("GET /v1/transactions/t3", 200, r#"{"state": "committed"}"#, false);
        assert!(end(&c, "t3", far).is_ok());
        // aborted meanwhile at its deadline
        m.answer("POST /v1/transactions/t4/end", 409, r#"{"error_id": "tx.not_open"}"#, false);
        m.answer("GET /v1/transactions/t4", 200, r#"{"state": "aborted", "cause": "expired"}"#, false);
        assert_eq!(end(&c, "t4", far).unwrap_err().error_id(), "tx.expired");
        // a refusal of the end (a hook) is answered as it is
        m.answer("POST /v1/transactions/t5/end", 409, r#"{"error_id": "dms.archive_earlier_parts"}"#, false);
        assert_eq!(end(&c, "t5", far).unwrap_err().error_id(), "dms.archive_earlier_parts");
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/transactions/t5")));
    }

    #[test]
    fn rollback_takes_an_ended_transaction_as_it_is_and_a_start_rolls_back_what_a_crash_left() {
        let m = crate::job::test_mock();
        let c = client(&m);
        m.answer("POST /v1/transactions/aaaa1111/rollback", 200, r#"{"state": "rolledBack"}"#, false);
        m.answer("POST /v1/transactions/bbbb2222/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "aborted"}}"#, false);
        m.answer("POST /v1/transactions/cccc3333/rollback", 404, r#"{"error_id": "tx.not_found"}"#, false);
        m.answer("POST /v1/transactions/dddd4444/rollback", 503, r#"{"error_id": "server.busy"}"#, false);
        assert!(rollback(&c, "aaaa1111").is_ok() && rollback(&c, "bbbb2222").is_ok() && rollback(&c, "cccc3333").is_ok());
        assert!(rollback(&c, "dddd4444").is_err());
        let dir = std::env::temp_dir().join(format!("i3cm-tx-memo-{}-{}", std::process::id(), m.base().rsplit(':').next().unwrap()));
        let _ = std::fs::remove_dir_all(&dir);
        for t in ["aaaa1111", "bbbb2222", "cccc3333", "dddd4444"] {
            remember(&dir, t, "arc");
        }
        remember(&dir, "../x", "arc");
        std::fs::write(dir.join("README"), "not a transaction").unwrap();
        assert_eq!(roll_back_left(&c, &dir), 3);
        let mut left: Vec<String> = std::fs::read_dir(&dir).unwrap().flatten().map(|f| f.file_name().to_string_lossy().to_string()).collect();
        left.sort();
        assert_eq!(left, ["README", "dddd4444"], "the one not answered stays noted");
        forget(&dir, "dddd4444");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
