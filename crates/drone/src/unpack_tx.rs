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
//! directory, the groups of parts and `finishUnpack` inside it, and `end`.
//! The transaction takes no locks of its own: the archive stays under the
//! drone's lock by filter, which every call presents. Every other way out
//! rolls the transaction back before anything is reported to the kernel,
//! so a failed attempt leaves nothing behind; one whose outcome stays
//! unknown (an end still running, a rollback not answered) is not reported
//! at all. A crash leaves the file: the next start rolls back what it
//! names; otherwise the kernel aborts the transaction at its deadline.
//!
//! `begin` takes no `Idempotency-Key` in this kernel: it is sent once, and
//! after a lost answer the account's open transactions are read and the
//! one this begin opened (by its time and its deadline) is rolled back.

use crate::job::{FailRoute, Sent};
use i3cm_core_client::Error;
use i3cm_token::Client;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

/// The kernel's feature for module operations inside a transaction.
pub const FEATURE: &str = "module-transactions";
/// The deadline asked for by default, in seconds (the tenant's default
/// limit; a tenant with a lower one answers `tx.bad_ttl` with its `max`).
pub const TTL: u32 = 3600;
/// The oldest dms whose unpack calls run in a transaction as the drone
/// needs them (every error of dms aborts it, a ticket used in it belongs
/// to it): 0.7.0-alpha.9.
pub const MIN_DMS: &str = "0.7.0-alpha.9";
/// Tries of `end` at most (a lock it ran into, a lost answer).
const END_TRIES: u32 = 10;
/// The wait for the answer of `begin`.
const BEGIN_READ: Duration = Duration::from_secs(60);
/// Tries of a rollback at most, with growing pauses (1, 2, 4 s).
const ROLLBACK_TRIES: u32 = 4;
/// A lost `begin` matches an open transaction created this long before
/// its send or after its answer (the clocks of drone and kernel differ).
const BEGIN_SKEW: i64 = 120;

/// The oldest dms that keeps a referenced part on the path without a
/// transaction (and names it in `referenced`): an `object.referenced` at
/// the end falls back only with it.
pub const MIN_DMS_REFERENCED: &str = "0.7.0-alpha.25";

/// The parts of an archive one transaction takes at most (dms contract
/// 9.4, 0.7.0-alpha.11: the work at the end grows with the parts; at about
/// two objects per part also well within the tenant's default of 100,000
/// objects per transaction). A larger archive is unpacked without a
/// transaction.
pub const MAX_PARTS: usize = 10_000;

/// One `begin` at a time in this process, until its transaction is in the
/// registry: a search for the transaction of a lost answer meets no begin
/// of another thread halfway.
static BEGINS: Mutex<()> = Mutex::new(());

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
    /// Where open transactions are noted (one file per id), for a start
    /// after a crash.
    pub memo: PathBuf,
    /// Where the paths dms keeps with other bytes are noted per archive,
    /// for the next round and the next attempt.
    pub kept: PathBuf,
    /// `begin` and `end` sent once each, with a bounded wait: the kernel's
    /// route of the drone (`None`: through the client, tests only).
    pub route: Option<std::sync::Arc<FailRoute>>,
    /// The files of an archive one transaction takes at most.
    pub max_parts: usize,
}

impl TxConfig {
    pub fn new(work: &Path) -> TxConfig {
        TxConfig { ttl: TTL, memo: work.join("tx-open"), kept: work.join("tx-kept"), route: None, max_parts: MAX_PARTS }
    }
}

/// Whether `GET /v1/version` lists [`FEATURE`].
pub fn kernel_has(version: &Value) -> bool {
    version["features"].as_array().is_some_and(|f| f.iter().any(|x| x.as_str() == Some(FEATURE)))
}

/// The version of dms from `GET /v1/modules` (a list, or one under
/// `modules` or `items`), when it is [`MIN_DMS`] or later; `Err` with why
/// not.
pub fn dms_fits(dms: &crate::dms_version::Reading) -> Result<String, String> {
    use crate::dms_version::Reading;
    match dms {
        Reading::Version(v) if crate::dms_version::at_least(v, MIN_DMS) => Ok(v.clone()),
        Reading::Version(v) => Err(format!("dms {v} is older than {MIN_DMS}")),
        Reading::NoVersion(why) | Reading::Unanswered(why) => Err(why.clone()),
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

/// One `POST`, never repeated after it may have reached the kernel: through
/// the drone's route with a bounded wait, else through the client.
fn post_once(client: &Client, route: Option<&FailRoute>, path: &str, body: &Value, read: Duration) -> Sent {
    if let Some(r) = route {
        return r.post_once(path, body, None, read);
    }
    match client.post(path, body, None) {
        Ok(r) => Sent::Answer(r.body),
        Err(Error::Infra(m)) => Sent::Unknown(m),
        Err(e) => Sent::Refused(e),
    }
}

/// What came of `begin`.
#[derive(Debug)]
pub enum Begun {
    /// Open and in the registry: the transaction as answered, and the
    /// deadline in seconds the kernel took (the one asked, or the tenant's
    /// `max` after `tx.bad_ttl`).
    Open(Value, u32),
    /// A stop began meanwhile: rolled back again.
    Stopping,
}

/// Opens a transaction with deadline `ttl` seconds and the expected
/// versions `expect`; a tenant whose limit is lower (`tx.bad_ttl`) gets its
/// `max`. `register` notes it (false: a stop has begun). A lost answer is
/// an infrastructure error, after the transaction it may have opened is
/// rolled back ([`roll_back_lost`]).
pub fn begin(client: &Client, route: Option<&FailRoute>, ttl: u32, expect: &[(&str, u64)], register: &dyn Fn(&str) -> bool) -> Result<Begun, Error> {
    let _one = BEGINS.lock().unwrap_or_else(|e| e.into_inner());
    let mut body = json!({"ttl": ttl});
    if !expect.is_empty() {
        body["expect"] = Value::Object(expect.iter().map(|(id, v)| (id.to_string(), json!(v))).collect());
    }
    let mut asked = ttl;
    let mut tries = 0;
    let t = loop {
        tries += 1;
        let sent = SystemTime::now();
        match post_once(client, route, "/v1/transactions", &body, BEGIN_READ) {
            Sent::Answer(v) => break v,
            Sent::Refused(Error::Refused { error_id, params, .. }) if error_id == "tx.bad_ttl" && tries == 1 && params["max"].as_u64().is_some_and(|m| m >= 1 && m < u64::from(ttl)) => {
                let max = params["max"].as_u64().unwrap_or(1);
                eprintln!("unpack: the tenant's transactions last at most {max} s (asked {ttl} s); taking {max} s");
                asked = max as u32;
                body["ttl"] = json!(max);
            }
            Sent::Refused(e) => return Err(e),
            Sent::Unsent(m) => return Err(Error::Infra(format!("begin not sent: {m}"))),
            Sent::Unknown(m) => {
                let n = roll_back_lost(client, sent, SystemTime::now(), asked);
                return Err(Error::Infra(format!("the answer of begin was lost ({}); {n}", i3cm_tickets::redact(&m))));
            }
        }
    };
    let Some(id) = t["id"].as_str().filter(|id| is_tx_id(id)) else {
        return Err(Error::Infra(format!("POST /v1/transactions answered no transaction id ({})", t.as_object().map(|o| o.keys().cloned().collect::<Vec<_>>().join(", ")).unwrap_or_default())));
    };
    if !register(id) {
        let _ = rollback(client, id);
        return Ok(Begun::Stopping);
    }
    Ok(Begun::Open(t, asked))
}

/// Seconds since the epoch of an RFC 3339 time.
fn epoch(v: &Value) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(v.as_str()?).ok().map(|t| t.timestamp())
}

fn secs(t: SystemTime) -> i64 {
    t.duration_since(SystemTime::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// After a lost answer of `begin` (sent at `sent`, given up at `back`, for
/// `ttl` seconds): the account's open transactions that no part of this
/// drone holds, created within [`BEGIN_SKEW`] of that time with that
/// deadline and not by module code. Exactly one is the lost one and is
/// rolled back; more than one may be another drone's on the same account
/// and are left to their deadlines. Answers a line for the log.
pub fn roll_back_lost(client: &Client, sent: SystemTime, back: SystemTime, ttl: u32) -> String {
    let list = match client.get("/v1/transactions?state=open") {
        Ok(r) => r.body,
        Err(e) => return format!("the open transactions not read ({}); the one it may have opened ends at its deadline", i3cm_tickets::redact(&e.to_string())),
    };
    let (from, to) = (secs(sent) - BEGIN_SKEW, secs(back) + BEGIN_SKEW);
    let found: Vec<String> = list["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["state"].as_str().is_none_or(|s| s == "open"))
        .filter(|t| t["module"].as_str().is_none_or(str::is_empty))
        .filter_map(|t| {
            let id = t["id"].as_str().filter(|id| is_tx_id(id))?;
            let created = epoch(&t["created"])?;
            let lasts = epoch(&t["deadline"])? - created;
            ((from..=to).contains(&created) && (lasts - i64::from(ttl)).abs() <= 5 && !crate::held::global().has_tx(id)).then(|| id.to_string())
        })
        .collect();
    match found.as_slice() {
        [] => "no transaction of it found open".into(),
        [one] => match rollback(client, one) {
            Rolled::Back => format!("transaction {one} it opened rolled back"),
            r => format!("transaction {one} it opened not rolled back ({r:?}); it ends at its deadline"),
        },
        more => format!("{} open transactions match it (another drone on the same account?); left to their deadlines", more.len()),
    }
}

/// What a rollback came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rolled {
    /// Rolled back, or ended without becoming valid (`rolledBack`,
    /// `aborted`), or unknown to the kernel: nothing of it is valid, its
    /// tickets are valid again.
    Back,
    /// It was committed (an end whose answer was lost went through).
    Committed,
    /// Its end runs (`ending`), or another state: not decided yet.
    Ending(String),
    /// Not answered, or refused for another reason: not known.
    Unreached(String),
}

/// The outcome of a transaction by its state.
fn by_state(state: Option<&str>) -> Rolled {
    match state {
        None | Some("rolledBack" | "aborted") => Rolled::Back,
        Some("committed") => Rolled::Committed,
        Some(s) => Rolled::Ending(s.to_string()),
    }
}

/// Rolls transaction `tx` back, once. One that is no longer open counts by
/// the state the kernel names: only none, `rolledBack` and `aborted` are
/// rolled back.
pub fn rollback(client: &Client, tx: &str) -> Rolled {
    match client.post(&format!("/v1/transactions/{tx}/rollback"), &json!({}), None) {
        Ok(r) => by_state(r.body["state"].as_str()),
        Err(Error::Refused { error_id, .. }) if error_id == "tx.not_found" => Rolled::Back,
        Err(Error::Refused { error_id, params, .. }) if error_id == "tx.not_open" => by_state(params["state"].as_str()),
        Err(e) => Rolled::Unreached(i3cm_tickets::redact(&e.to_string())),
    }
}

/// [`rollback`] up to [`ROLLBACK_TRIES`] times while it is not decided,
/// with pauses of 1, 2 and 4 s.
pub fn settle(client: &Client, tx: &str) -> Rolled {
    let mut r = rollback(client, tx);
    for n in 1..ROLLBACK_TRIES {
        if matches!(r, Rolled::Back | Rolled::Committed) {
            break;
        }
        std::thread::sleep(Duration::from_millis(if cfg!(test) { 1 } else { 1000 << (n - 1) }));
        r = rollback(client, tx);
    }
    r
}

/// The refusal that stands for a transaction that ended without the drone
/// (`aborted`, `rolledBack`), with its state, cause and error as params.
fn ended(state: &Value) -> Error {
    let s = state["state"].as_str().unwrap_or("?");
    let cause = state["cause"].as_str().unwrap_or("");
    let inner = state["error"]["error_id"].as_str().or(state["error"].as_str()).unwrap_or("");
    // the deadline, the limit of objects and a reference keep their own ids
    let id = match (cause, inner) {
        ("expired", _) => "tx.expired",
        (_, "tx.too_large") => "tx.too_large",
        (_, "object.referenced") => "object.referenced",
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

/// Ends transaction `tx`: its parts become valid. Each `end` is sent once
/// and waits for its answer until `deadline` (the caller's: the
/// transaction's own deadline and a margin; the kernel checks each object
/// at the end, which takes minutes for thousands of them, and aborts the end
/// when the connection is dropped). A lock the
/// end ran into (`order.retry`, the transaction stays open) is sent again;
/// a lost answer is settled by reading the transaction: `committed` is
/// done, `open` and `ending` go on, `rolledBack` and `aborted` are the
/// refusal of [`ended`]. A refusal of the end itself is answered as it
/// is. Any `Err` leaves the outcome to the caller's [`settle`]: only that
/// says whether the transaction is rolled back, committed or undecided.
pub fn end(client: &Client, route: Option<&FailRoute>, tx: &str, deadline: Instant) -> Result<Value, Error> {
    let path = format!("/v1/transactions/{tx}/end");
    let pause = |n: u32| std::thread::sleep(Duration::from_millis(if cfg!(test) { 2 } else { 1000 } * u64::from(n.min(5))).min(deadline.saturating_duration_since(Instant::now())));
    let mut last = String::from("the end was not sent");
    for n in 1..=END_TRIES {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        let lost = match post_once(client, route, &path, &json!({}), left.max(Duration::from_secs(1))) {
            Sent::Answer(v) => return Ok(v),
            // the core did not take it (busy, a lock it ran into): again
            Sent::Refused(Error::Infra(m)) | Sent::Unsent(m) => {
                last = m;
                false
            }
            // a repeat after a lost answer meets the ended transaction
            Sent::Refused(e) if e.error_id() == "tx.not_open" => {
                last = e.to_string();
                true
            }
            Sent::Refused(e) => return Err(e),
            Sent::Unknown(m) => {
                last = m;
                true
            }
        };
        if lost {
            match client.get(&format!("/v1/transactions/{tx}")) {
                Ok(st) => match st.body["state"].as_str() {
                    Some("committed") => return Ok(st.body),
                    // the end is running (dms's work at the end: about 68 s
                    // at 5,000 parts): its state is read, the end not sent
                    // again
                    Some("ending") => {
                        await_ending(client, tx, deadline, &|| crate::held::global().stopping());
                        match client.get(&format!("/v1/transactions/{tx}")) {
                            Ok(st) if st.body["state"].as_str() == Some("committed") => return Ok(st.body),
                            Ok(st) if st.body["state"].as_str() == Some("open") => eprintln!("unpack: transaction {tx}: open again after ending; the end again"),
                            Ok(st) if st.body["state"].as_str() == Some("ending") => return Err(Error::Infra(format!("transaction {tx} still ending at the drone's deadline"))),
                            Ok(st) => return Err(ended(&st.body)),
                            Err(e) => last = format!("{last}; the state not read: {e}"),
                        }
                    }
                    Some("open") => eprintln!("unpack: transaction {tx}: end not through yet ({}); again", i3cm_tickets::redact(&last)),
                    _ => return Err(ended(&st.body)),
                },
                Err(Error::Infra(m)) => last = format!("{last}; the state not read: {m}"),
                Err(e) => return Err(e),
            }
        }
        pause(n);
    }
    Err(Error::Infra(format!("the end of transaction {tx} did not come through ({})", i3cm_tickets::redact(&last))))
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

/// The file of the tickets an undecided transaction `tx` may hold.
fn tickets_file(dir: &Path, tx: &str) -> PathBuf {
    dir.join(format!("{tx}.tickets"))
}

/// Notes the tickets (`ticket`, bytes) an undecided transaction `tx` may
/// hold, next to its note: valid again once it is rolled back or aborted,
/// they are released then.
pub fn note_tickets(dir: &Path, tx: &str, tickets: &[(String, u64)]) {
    if !is_tx_id(tx) || tickets.is_empty() {
        return;
    }
    let v: Vec<Value> = tickets.iter().map(|(t, n)| json!({"ticket": t, "size": n})).collect();
    if let Err(e) = std::fs::create_dir_all(dir).and_then(|_| i3cm_core_client::write_private(&tickets_file(dir, tx), Value::Array(v).to_string().as_bytes())) {
        eprintln!("unpack: WARNING: the tickets of transaction {tx} not noted in {}: {e}; they expire", dir.display());
    }
}

/// Releases the tickets noted for `tx` (it is rolled back or aborted) and
/// deletes the note; `release` false only deletes it (committed: used).
fn settle_tickets(client: &Client, dir: &Path, tx: &str, release: bool) {
    let f = tickets_file(dir, tx);
    let Ok(t) = std::fs::read_to_string(&f) else { return };
    if release {
        let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
        let (mut n, mut bytes, mut other) = (0u64, 0u64, 0u64);
        for e in v.as_array().into_iter().flatten() {
            let Some(ticket) = e["ticket"].as_str() else { continue };
            match client.release_ticket(ticket) {
                Ok(true) => {
                    n += 1;
                    bytes += e["size"].as_u64().unwrap_or(0);
                }
                _ => other += 1,
            }
        }
        eprintln!("unpack: transaction {tx}: {n} tickets ({bytes} bytes) it held released{}", if other > 0 { format!(", {other} gone already or not reached (they expire)") } else { String::new() });
    }
    let _ = std::fs::remove_file(f);
}

/// The note of `tx` goes by the outcome `rolled`, with its tickets (valid
/// again after a rollback) and, after a commit, the paths noted for its
/// archive in `kept`. True when it is settled.
pub fn settle_noted(client: &Client, dir: &Path, kept: &Path, tx: &str, archive: &str, rolled: &Rolled) -> bool {
    match rolled {
        Rolled::Back => settle_tickets(client, dir, tx, true),
        Rolled::Committed => {
            settle_tickets(client, dir, tx, false);
            if !archive.is_empty() {
                drop_kept(kept, archive);
            }
        }
        Rolled::Ending(_) | Rolled::Unreached(_) => return false,
    }
    forget(dir, tx);
    true
}

/// The transactions noted in `dir` (by an earlier run, or one whose
/// outcome was not known), with their archives.
pub fn noted(dir: &Path) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|f| {
            let name = f.file_name().to_string_lossy().to_string();
            is_tx_id(&name).then(|| (name, std::fs::read_to_string(f.path()).unwrap_or_default().trim().chars().take(64).collect()))
        })
        .collect();
    v.sort();
    v
}

/// Rolls back the transactions an earlier run of this drone left open (a
/// crash, a kill, an outcome not known): those noted in `dir`. Answers
/// how many were rolled back or found ended; one not decided stays noted.
pub fn roll_back_left(client: &Client, dir: &Path, kept: &Path) -> usize {
    let mut n = 0;
    for (name, archive) in noted(dir) {
        let r = rollback(client, &name);
        if settle_noted(client, dir, kept, &name, &archive, &r) {
            n += 1;
        }
        match r {
            Rolled::Back => eprintln!("unpack: transaction {name} of an earlier run (archive {archive}) rolled back"),
            Rolled::Committed => eprintln!("unpack: transaction {name} of an earlier run (archive {archive}) was committed"),
            Rolled::Ending(s) => eprintln!("unpack: transaction {name} of an earlier run (archive {archive}) is {s}; noted for the next start"),
            Rolled::Unreached(e) => eprintln!("unpack: transaction {name} of an earlier run not rolled back: {e}; noted for the next start, else its deadline ends it"),
        }
    }
    n
}

/// After an end that did not come through: while the transaction reads
/// `ending`, its state is read again every few seconds, until `until`
/// (its deadline) or `stopping`. Answers the last state read, if any.
pub fn await_ending(client: &Client, tx: &str, until: Instant, stopping: &dyn Fn() -> bool) -> Option<String> {
    let mut last = None;
    let mut said = false;
    loop {
        last = match client.get(&format!("/v1/transactions/{tx}")) {
            Ok(st) => st.body["state"].as_str().map(String::from),
            Err(_) => last,
        };
        if last.as_deref() != Some("ending") || Instant::now() >= until || stopping() {
            return last;
        }
        if !said {
            eprintln!("unpack: transaction {tx} is ending; its state is read until it settles (at most until its deadline)");
            said = true;
        }
        std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 5000 }).min(until.saturating_duration_since(Instant::now())));
    }
}

/// Seconds from now until an RFC 3339 `deadline`, if it is one.
pub fn secs_until(deadline: &Value) -> Option<u64> {
    epoch(deadline).map(|t| (t - secs(SystemTime::now())).max(0) as u64)
}

/// The file of the paths dms keeps with other bytes for `archive`.
fn kept_file(dir: &Path, archive: &str) -> PathBuf {
    dir.join(i3cm_core_client::idempotency_key(&["tx-kept", archive]))
}

/// The paths (with the ids of the parts) dms keeps with other bytes for
/// `archive` at content `hash`, as learnt by earlier rounds and attempts.
pub fn load_kept(dir: &Path, archive: &str, hash: &str) -> BTreeMap<String, String> {
    let Ok(t) = std::fs::read_to_string(kept_file(dir, archive)) else { return BTreeMap::new() };
    let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
    if v["archive"].as_str() != Some(archive) || v["hash"].as_str() != Some(hash) {
        return BTreeMap::new();
    }
    v["kept"].as_object().map(|o| o.iter().filter_map(|(p, id)| Some((p.clone(), id.as_str()?.to_string()))).collect()).unwrap_or_default()
}

/// Notes the paths dms keeps with other bytes for `archive` at `hash`.
pub fn save_kept(dir: &Path, archive: &str, hash: &str, kept: &BTreeMap<String, String>) {
    let v = json!({"archive": archive, "hash": hash, "kept": kept});
    if let Err(e) = std::fs::create_dir_all(dir).and_then(|_| std::fs::write(kept_file(dir, archive), v.to_string())) {
        eprintln!("unpack: WARNING: the paths dms keeps for {archive} not noted in {}: {e}", dir.display());
    }
}

/// The archive is through (or its content changed): its note goes.
pub fn drop_kept(dir: &Path, archive: &str) {
    let _ = std::fs::remove_file(kept_file(dir, archive));
}

/// The file noting that a transaction on `archive` was discarded and the
/// archive went on without one.
fn without_file(dir: &Path, archive: &str) -> PathBuf {
    dir.join(i3cm_core_client::idempotency_key(&["tx-none", archive]))
}

/// How long a fallback after a `module.timeout` holds: then a transaction
/// is tried again (the host may be faster, the load lower).
pub const TIMEOUT_NOTE: Duration = Duration::from_secs(24 * 3600);

/// Notes that the kernel discarded a transaction on `archive` at content
/// `hash` for `reason`: later attempts on that content go without a
/// transaction at once, for `lasts` (none: as long as the content stays).
pub fn note_without_tx(dir: &Path, archive: &str, hash: &str, reason: &str, lasts: Option<Duration>) {
    let mut v = json!({"archive": archive, "hash": hash, "reason": reason});
    if let Some(d) = lasts {
        v["until"] = json!(secs(SystemTime::now() + d));
    }
    if let Err(e) = std::fs::create_dir_all(dir).and_then(|_| std::fs::write(without_file(dir, archive), v.to_string())) {
        eprintln!("unpack: WARNING: the fallback for {archive} not noted in {}: {e}; the next attempt tries a transaction again", dir.display());
    }
}

/// A note of [`note_without_tx`] that has run out.
fn ran_out(v: &Value) -> bool {
    v["until"].as_i64().is_some_and(|t| t <= secs(SystemTime::now()))
}

/// The reason [`note_without_tx`] noted for `archive` at content `hash`,
/// while it holds.
pub fn without_tx_noted(dir: &Path, archive: &str, hash: &str) -> Option<String> {
    let t = std::fs::read_to_string(without_file(dir, archive)).ok()?;
    let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
    (v["archive"].as_str() == Some(archive) && v["hash"].as_str() == Some(hash) && !ran_out(&v)).then(|| v["reason"].as_str().unwrap_or("?").to_string())
}

/// A note of [`note_without_tx`] without a time limit (after
/// `object.referenced`) is deleted at a start once it is this old: its
/// archive may be gone without the drone seeing it again.
pub const OLD_NOTE: Duration = Duration::from_secs(90 * 24 * 3600);

/// Deletes the notes of [`note_without_tx`] in `dir` that have run out, or
/// without a limit are older than [`OLD_NOTE`] (at a start). Answers how
/// many.
pub fn prune_without_tx(dir: &Path) -> usize {
    let mut n = 0;
    for f in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let Ok(t) = std::fs::read_to_string(f.path()) else { continue };
        let v: Value = serde_json::from_str(&t).unwrap_or(Value::Null);
        let old = || v.get("until").is_none() && f.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|age| age > OLD_NOTE);
        if v.get("reason").is_some() && (ran_out(&v) || old()) && std::fs::remove_file(f.path()).is_ok() {
            n += 1;
        }
    }
    n
}

/// The archive is through: the note of its fallback goes.
pub fn drop_without_tx(dir: &Path, archive: &str) {
    let _ = std::fs::remove_file(without_file(dir, archive));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::FailToken;

    fn client(m: &i3cm_core_client::mock::Mock) -> Client {
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        c
    }

    fn route(m: &i3cm_core_client::mock::Mock) -> FailRoute {
        FailRoute { base: m.base(), token: FailToken::Fixed("tok".into()), idempotent: false }
    }

    fn at(t: SystemTime) -> String {
        chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339()
    }

    #[test]
    fn modes_features_and_the_version_of_dms() {
        assert_eq!((Mode::parse("off"), Mode::parse("on"), Mode::parse("auto"), Mode::parse("yes")), (Some(Mode::Off), Some(Mode::On), Some(Mode::Auto), None));
        assert!(kernel_has(&json!({"features": ["failures", "module-transactions"]})));
        assert!(!kernel_has(&json!({"features": ["failures"]})));
        assert!(!kernel_has(&json!({"version": "0.13.0-alpha.1"})));
        for ok in ["0.7.0-alpha.9", "0.7.0-alpha.10", "0.7.0-beta.1", "0.7.0", "v0.7.1", "0.8.1+build.3"] {
            assert_eq!(dms_fits(&crate::dms_version::of_modules(&json!([{"name": "dms", "version": ok}]))), Ok(ok.into()), "{ok}");
        }
        for old in ["0.7.0-alpha.8", "0.7.0-alpha", "0.6.9", "0.6.99"] {
            assert!(dms_fits(&crate::dms_version::of_modules(&json!([{"name": "dms", "version": old}]))).unwrap_err().contains("older"), "{old}");
        }
        assert_eq!(dms_fits(&crate::dms_version::of_modules(&json!({"modules": [{"name": "base"}, {"name": "dms", "version": "0.8.1"}]}))), Ok("0.8.1".into()));
        assert!(dms_fits(&crate::dms_version::of_modules(&json!([{"name": "mail", "version": "0.16.0"}]))).is_err());
        assert!(dms_fits(&crate::dms_version::of_modules(&json!([{"name": "dms", "version": null}]))).is_err());
        assert_eq!(op_in("dms:addParts", "0f1e"), "dms:addParts?transaction=0f1e");
        assert!(is_tx_id("6f1c2d3e-0000-4000-8000-0123456789ab"));
        assert!(!is_tx_id("../etc") && !is_tx_id("ab"));
    }

    #[test]
    fn begin_takes_the_tenants_deadline_when_lower_and_registers() {
        let m = crate::job::test_mock();
        let c = client(&m);
        m.queue("POST /v1/transactions", 400, r#"{"error_id": "tx.bad_ttl", "params": {"min": 1, "max": 900}}"#);
        m.queue("POST /v1/transactions", 200, r#"{"id": "aaaa-bbbb-cccc", "state": "open"}"#);
        let r = route(&m);
        let noted = std::cell::RefCell::new(Vec::new());
        let t = begin(&c, Some(&r), 3600, &[("arc", 7)], &|id| {
            noted.borrow_mut().push(id.to_string());
            true
        })
        .unwrap();
        assert!(matches!(t, Begun::Open(ref t, 900) if t["id"] == "aaaa-bbbb-cccc"), "the tenant's deadline taken");
        assert_eq!(*noted.borrow(), ["aaaa-bbbb-cccc"]);
        let b: Vec<Value> = m.bodies("POST /v1/transactions").iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert_eq!(b, [json!({"ttl": 3600, "expect": {"arc": 7}}), json!({"ttl": 900, "expect": {"arc": 7}})]);
        assert!(m.log().iter().filter(|l| l.starts_with("POST /v1/transactions ")).all(|l| l.contains(" idem= ")), "begin carries no key: {:?}", m.log());
        // an answer without an id is no transaction
        m.answer("POST /v1/transactions", 200, r#"{"state": "open"}"#, false);
        assert!(matches!(begin(&c, Some(&r), 60, &[], &|_| true), Err(Error::Infra(_))));
        // a stop meanwhile: rolled back at once
        let m = crate::job::test_mock();
        m.answer("POST /v1/transactions", 200, r#"{"id": "eeee-0001", "state": "open"}"#, false);
        m.answer("POST /v1/transactions/eeee-0001/rollback", 200, r#"{"state": "rolledBack"}"#, false);
        assert!(matches!(begin(&client(&m), Some(&route(&m)), 60, &[], &|_| false), Ok(Begun::Stopping)));
        assert!(m.log().iter().any(|l| l.starts_with("POST /v1/transactions/eeee-0001/rollback")));
    }

    #[test]
    fn a_lost_begin_rolls_back_the_one_transaction_it_opened() {
        let now = SystemTime::now();
        let open = |id: &str, created: SystemTime, ttl: u64| json!({"id": id, "state": "open", "owner": "acc", "created": at(created), "deadline": at(created + Duration::from_secs(ttl))});
        let m = crate::job::test_mock();
        m.answer("POST /v1/transactions", 502, "bad gateway", false);
        m.answer(
            "GET /v1/transactions",
            200,
            &json!({"items": [
                open("ffff-0001", now, 3600),
                // older, another deadline, by module code, held by this drone: not it
                open("ffff-0002", now - Duration::from_secs(3000), 3600),
                open("ffff-0003", now, 600),
                {"id": "ffff-0004", "state": "open", "module": "dms", "created": at(now), "deadline": at(now + Duration::from_secs(3600))},
                open("ffff-0005", now, 3600),
            ]})
            .to_string(),
            false,
        );
        m.answer("POST /v1/transactions/ffff-0001/rollback", 200, r#"{"state": "rolledBack"}"#, false);
        let c = client(&m);
        assert!(crate::held::global().add_tx(&c, "ffff-0005", None));
        let e = begin(&c, Some(&route(&m)), 3600, &[("arc", 7)], &|_| true).unwrap_err();
        crate::held::global().tx_ended("ffff-0005");
        assert!(matches!(e, Error::Infra(ref s) if s.contains("ffff-0001 it opened rolled back")), "{e:?}");
        assert_eq!(m.bodies("POST /v1/transactions").len(), 1, "begin is sent once");
        let log = m.log();
        assert_eq!(log.iter().filter(|l| l.contains("/rollback")).count(), 1, "{log:?}");
        assert!(log.iter().any(|l| l.starts_with("GET /v1/transactions?state=open")), "{log:?}");
        // two that match: another drone on the account, none rolled back
        let m = crate::job::test_mock();
        m.answer("GET /v1/transactions", 200, &json!({"items": [open("ffff-0011", now, 900), open("ffff-0012", now, 900)]}).to_string(), false);
        assert!(roll_back_lost(&client(&m), now, now, 900).contains("2 open transactions match"));
        assert!(!m.log().iter().any(|l| l.contains("/rollback")));
    }

    #[test]
    fn end_settles_a_retry_and_a_lost_answer_by_the_state() {
        let m = crate::job::test_mock();
        let c = client(&m);
        let r = route(&m);
        let far = Instant::now() + Duration::from_secs(60);
        // committed at once
        m.queue("POST /v1/transactions/t1/end", 200, r#"{"txn": 9}"#);
        assert_eq!(end(&c, Some(&r), "t1", far).unwrap()["txn"], 9);
        // a lock the end ran into: the core did not take it, again
        m.queue("POST /v1/transactions/t2/end", 409, r#"{"error_id": "order.retry"}"#);
        m.queue("POST /v1/transactions/t2/end", 200, r#"{"txn": 10}"#);
        assert_eq!(end(&c, Some(&r), "t2", far).unwrap()["txn"], 10);
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/transactions/t2")));
        // a lost answer: the state says committed
        m.queue("POST /v1/transactions/t3/end", 502, "bad gateway");
        m.answer("GET /v1/transactions/t3", 200, r#"{"state": "committed"}"#, false);
        assert!(end(&c, Some(&r), "t3", far).is_ok());
        assert_eq!(m.bodies("POST /v1/transactions/t3/end").len(), 1);
        // aborted meanwhile at its deadline
        m.answer("POST /v1/transactions/t4/end", 409, r#"{"error_id": "tx.not_open"}"#, false);
        m.answer("GET /v1/transactions/t4", 200, r#"{"state": "aborted", "cause": "expired"}"#, false);
        assert_eq!(end(&c, Some(&r), "t4", far).unwrap_err().error_id(), "tx.expired");
        // aborted by a reference (the answer of the end lost): its own id
        m.answer("POST /v1/transactions/t12/end", 409, r#"{"error_id": "tx.not_open"}"#, false);
        m.answer("GET /v1/transactions/t12", 200, r#"{"state": "aborted", "cause": "rejected", "error": {"error_id": "object.referenced"}}"#, false);
        assert_eq!(end(&c, Some(&r), "t12", far).unwrap_err().error_id(), "object.referenced");
        // a refusal of the end (a hook) is answered as it is
        m.answer("POST /v1/transactions/t5/end", 409, r#"{"error_id": "dms.archive_earlier_parts"}"#, false);
        assert_eq!(end(&c, Some(&r), "t5", far).unwrap_err().error_id(), "dms.archive_earlier_parts");
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/transactions/t5")));
        // lost every time, the transaction still open: it gives up after END_TRIES
        m.answer("POST /v1/transactions/t6/end", 502, "bad gateway", false);
        m.answer("GET /v1/transactions/t6", 200, r#"{"state": "open"}"#, false);
        assert!(matches!(end(&c, Some(&r), "t6", far), Err(Error::Infra(ref s)) if s.contains("did not come through")));
        assert_eq!(m.bodies("POST /v1/transactions/t6/end").len(), END_TRIES as usize);
        // a long end (dms's work at the end): its answer lost, the state
        // `ending` is read until committed; the end is not sent again
        m.queue("POST /v1/transactions/t10/end", 502, "bad gateway");
        for _ in 0..3 {
            m.queue("GET /v1/transactions/t10", 200, r#"{"state": "ending"}"#);
        }
        m.answer("GET /v1/transactions/t10", 200, r#"{"state": "committed"}"#, false);
        assert_eq!(end(&c, Some(&r), "t10", far).unwrap()["state"], "committed");
        assert_eq!(m.bodies("POST /v1/transactions/t10/end").len(), 1);
        // still ending at the drone's deadline: not known (the caller reads on)
        m.queue("POST /v1/transactions/t11/end", 502, "bad gateway");
        m.answer("GET /v1/transactions/t11", 200, r#"{"state": "ending"}"#, false);
        assert!(matches!(end(&c, Some(&r), "t11", Instant::now() + Duration::from_millis(100)), Err(Error::Infra(ref s)) if s.contains("still ending")));
        assert_eq!(m.bodies("POST /v1/transactions/t11/end").len(), 1);
        // a long end is answered, not cut: one send waits up to the deadline
        // (no cap of its own below that)
        m.before("POST /v1/transactions/t13/end", || std::thread::sleep(Duration::from_millis(1500)));
        m.answer("POST /v1/transactions/t13/end", 200, r#"{"txn": 14}"#, false);
        assert_eq!(end(&c, Some(&r), "t13", Instant::now() + Duration::from_secs(4)).unwrap()["txn"], 14);
        assert_eq!(m.bodies("POST /v1/transactions/t13/end").len(), 1, "sent once");
        // one end that hangs is cut at the deadline
        m.before("POST /v1/transactions/t7/end", || std::thread::sleep(Duration::from_secs(4)));
        m.answer("POST /v1/transactions/t7/end", 200, r#"{"txn": 11}"#, false);
        m.answer("GET /v1/transactions/t7", 200, r#"{"state": "open"}"#, false);
        let t = Instant::now();
        assert!(end(&c, Some(&r), "t7", Instant::now() + Duration::from_millis(1500)).is_err());
        assert!(t.elapsed() < Duration::from_millis(3500), "{:?}", t.elapsed());
        // an ending one is read until it settles, bounded by its deadline and a stop
        m.queue("GET /v1/transactions/t8", 200, r#"{"state": "ending"}"#);
        m.queue("GET /v1/transactions/t8", 200, r#"{"state": "ending"}"#);
        m.answer("GET /v1/transactions/t8", 200, r#"{"state": "committed"}"#, false);
        assert_eq!(await_ending(&c, "t8", far, &|| false).as_deref(), Some("committed"));
        m.answer("GET /v1/transactions/t9", 200, r#"{"state": "ending"}"#, false);
        let t = Instant::now();
        assert_eq!(await_ending(&c, "t9", Instant::now() + Duration::from_millis(200), &|| false).as_deref(), Some("ending"));
        assert!(t.elapsed() < Duration::from_secs(2));
        assert_eq!(await_ending(&c, "t9", far, &|| true).as_deref(), Some("ending"), "a stop ends the wait");
        assert_eq!(secs_until(&json!("1999-01-01T00:00:00Z")), Some(0));
        assert!(secs_until(&json!(null)).is_none());
    }

    #[test]
    fn rollback_counts_by_the_state_and_a_start_rolls_back_what_a_crash_left() {
        let m = crate::job::test_mock();
        let c = client(&m);
        m.answer("POST /v1/transactions/aaaa1111/rollback", 200, r#"{"state": "rolledBack"}"#, false);
        m.answer("POST /v1/transactions/bbbb2222/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "aborted"}}"#, false);
        m.answer("POST /v1/transactions/cccc3333/rollback", 404, r#"{"error_id": "tx.not_found"}"#, false);
        m.answer("POST /v1/transactions/dddd4444/rollback", 503, r#"{"error_id": "server.busy"}"#, false);
        m.answer("POST /v1/transactions/eeee5555/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "committed"}}"#, false);
        m.answer("POST /v1/transactions/ffff6666/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "ending"}}"#, false);
        m.answer("POST /v1/transactions/abab7777/rollback", 409, r#"{"error_id": "tx.not_open"}"#, false);
        for t in ["aaaa1111", "bbbb2222", "cccc3333", "abab7777"] {
            assert_eq!(rollback(&c, t), Rolled::Back, "{t}");
        }
        assert!(matches!(rollback(&c, "dddd4444"), Rolled::Unreached(_)));
        assert_eq!(rollback(&c, "eeee5555"), Rolled::Committed);
        assert_eq!(rollback(&c, "ffff6666"), Rolled::Ending("ending".into()));
        // settle tries again while it is undecided
        m.queue("POST /v1/transactions/cdcd8888/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "ending"}}"#);
        m.queue("POST /v1/transactions/cdcd8888/rollback", 503, r#"{"error_id": "server.busy"}"#);
        m.answer("POST /v1/transactions/cdcd8888/rollback", 409, r#"{"error_id": "tx.not_open", "params": {"state": "committed"}}"#, false);
        assert_eq!(settle(&c, "cdcd8888"), Rolled::Committed);
        assert!(matches!(settle(&c, "dddd4444"), Rolled::Unreached(_)));
        let dir = std::env::temp_dir().join(format!("i3cm-tx-memo-{}-{}", std::process::id(), m.base().rsplit(':').next().unwrap()));
        let _ = std::fs::remove_dir_all(&dir);
        for t in ["aaaa1111", "bbbb2222", "cccc3333", "dddd4444", "eeee5555", "ffff6666"] {
            remember(&dir, t, "arc");
        }
        remember(&dir, "../x", "arc");
        std::fs::write(dir.join("README"), "not a transaction").unwrap();
        // the committed one's kept paths go with it; tickets noted for an aborted one are released
        let kept = dir.join("kept");
        save_kept(&kept, "arc", "sha256:aa", &[("a.txt".to_string(), "p1".to_string())].into());
        note_tickets(&dir, "bbbb2222", &[("tk-1".to_string(), 3)]);
        note_tickets(&dir, "eeee5555", &[("tk-2".to_string(), 4)]);
        m.answer("POST /v1/tickets/release", 200, r#"{"released": true}"#, false);
        assert_eq!(roll_back_left(&c, &dir, &kept), 4);
        assert!(load_kept(&kept, "arc", "sha256:aa").is_empty(), "the committed archive's paths are dropped");
        let rel = m.bodies("POST /v1/tickets/release");
        assert_eq!(rel.len(), 1, "only the aborted one's tickets");
        assert!(String::from_utf8_lossy(&rel[0]).contains("tk-1"));
        std::fs::remove_dir_all(&kept).unwrap();
        let mut left: Vec<String> = std::fs::read_dir(&dir).unwrap().flatten().map(|f| f.file_name().to_string_lossy().to_string()).collect();
        left.sort();
        assert_eq!(left, ["README", "dddd4444", "ffff6666"], "the undecided ones stay noted");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_paths_dms_keeps_are_noted_per_archive_and_content() {
        let dir = std::env::temp_dir().join(format!("i3cm-tx-kept-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        assert!(load_kept(&dir, "arc", "sha256:aa").is_empty());
        let kept: BTreeMap<String, String> = [("a.txt".to_string(), "p1".to_string())].into();
        save_kept(&dir, "arc", "sha256:aa", &kept);
        assert_eq!(load_kept(&dir, "arc", "sha256:aa"), kept);
        assert!(load_kept(&dir, "arc", "sha256:bb").is_empty(), "other content");
        assert!(load_kept(&dir, "arc2", "sha256:aa").is_empty(), "another archive");
        drop_kept(&dir, "arc");
        assert!(load_kept(&dir, "arc", "sha256:aa").is_empty());
        // the fallback without a transaction, per archive and content
        assert!(without_tx_noted(&dir, "arc", "sha256:aa").is_none());
        note_without_tx(&dir, "arc", "sha256:aa", "object.referenced", None);
        assert_eq!(without_tx_noted(&dir, "arc", "sha256:aa").as_deref(), Some("object.referenced"));
        assert!(without_tx_noted(&dir, "arc", "sha256:bb").is_none(), "other content");
        assert!(without_tx_noted(&dir, "arc2", "sha256:aa").is_none(), "another archive");
        // a note after a timeout runs out: a transaction is tried again, the start prunes it
        note_without_tx(&dir, "arc3", "sha256:aa", "module.timeout", Some(Duration::ZERO));
        assert!(without_tx_noted(&dir, "arc3", "sha256:aa").is_none());
        note_without_tx(&dir, "arc4", "sha256:aa", "module.timeout", Some(TIMEOUT_NOTE));
        assert!(without_tx_noted(&dir, "arc4", "sha256:aa").is_some());
        assert_eq!(prune_without_tx(&dir), 1);
        // a note without a limit goes once it is older than OLD_NOTE
        note_without_tx(&dir, "arc5", "sha256:aa", "object.referenced", None);
        assert_eq!(prune_without_tx(&dir), 0);
        let f = std::fs::File::options().write(true).open(without_file(&dir, "arc5")).unwrap();
        f.set_modified(SystemTime::now() - OLD_NOTE - Duration::from_secs(60)).unwrap();
        assert_eq!(prune_without_tx(&dir), 1);
        assert!(without_tx_noted(&dir, "arc5", "sha256:aa").is_none());
        assert!(without_tx_noted(&dir, "arc4", "sha256:aa").is_some() && without_tx_noted(&dir, "arc", "sha256:aa").is_some());
        save_kept(&dir, "arc", "sha256:aa", &kept);
        assert_eq!(load_kept(&dir, "arc", "sha256:aa"), kept, "a note of its own beside the kept paths");
        drop_without_tx(&dir, "arc");
        assert!(without_tx_noted(&dir, "arc", "sha256:aa").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
