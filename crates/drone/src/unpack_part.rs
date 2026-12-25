//! The unpack mode on the archive itself (`--unpack-contract part`, dms
//! 0.7.0 and later with kernel 0.13.0 and later): archives of the named
//! filter `@dms:unpack` carry the work type `dms:UnpackPending {sha256}`;
//! the drone locks the archive itself (no record), unpacks the content of
//! that hash and stores its files as parts.
//!
//! All or nothing, per archive and lock:
//! * read the archive: the `sha256` of its `dms:UnpackPending` (it equals
//!   `content.sha256`) is the `contentHash` of every call;
//! * the pre-check, before anything is sent to dms: the content is
//!   downloaded into the work directory (checked against the hash) and read
//!   whole in a child process ([`crate::container`]) within the operator's
//!   limits per package ([`PackageLimits`]). Every business error of the
//!   package goes to the kernel as `POST /v1/objects/{id}/fail {type:
//!   "dms:UnpackPending", final: true}` (the kernel failure path of the job
//!   mode, sent once), and nothing is stored. The message carries fixed
//!   texts and counts only; names and the reader's notes go to the log;
//! * parts in groups (at most 50 files and a budget of bytes, so the
//!   account's staging space is never filled): first a query (entries
//!   without a ticket, with `sha256`), then uploads of the files answered
//!   `needsUpload` only, then the parts op with their tickets
//!   (`dms:addParts`); a part kept from an earlier attempt is never
//!   uploaded again. Tickets no op took are released;
//! * the done op `dms:finishUnpack {outcome: ok | empty, tool, toolVersion,
//!   total, md?, notes?}`; `partsMore` on either op repeats the same body
//!   under a new key.
//!
//! After the first call to dms only passing failures can come; they go to
//! the kernel without `final`, which counts them and offers the archive
//! again after its waiting time. The next attempt queries first and uploads
//! only what is missing, so no redo marker is kept on disk. Someone else's
//! lock (`lock.held`) and a full staging space are not counted: the lock
//! goes back and the archive rests.
//!
//! With a transaction ([`PartConfig::tx`], kernel feature
//! `module-transactions`, see [`crate::unpack_tx`]) the parts op and the
//! done op run inside one explicit transaction of the kernel, opened after
//! the pre-check: nothing of an attempt becomes valid before its `end`, and
//! every other way out rolls the transaction back before the kernel hears
//! of the failure. A refusal inside the transaction aborts it there; the
//! one refusal a new round avoids (`dms.duplicate_part`, a kept part with
//! other bytes) starts the transaction once more without those paths.

use crate::container::{Extractor, TOOL, TOOL_VERSION};
use crate::job::{fail, infra_or_fail, is_stop, Executor, Fail, FailWith, JobConfig, Keeper, Outcome, Step, Up, LOCK_LOST};
use crate::record::{done_mark, Streak, MISMATCHES};
use crate::skip::{Reason, SkipList, TICKETS};
use crate::unpack::{existing, is_id, op_more, Capped, CONTENT_CHANGED, RESTING};
use crate::unpack_tx::{self, TxConfig};
use i3cm_core_client::{idempotency_key, Error, Granted, Reply};
use i3cm_tickets::redact;
use crate::held::HeldExt;
use i3cm_token::Client;
use i3cm_unpack::{EntryStatus, Kind, Limits, Report};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The named filter of this contract.
pub const FILTER: &str = "@dms:unpack";
/// The work type, the processing type of the kernel's `fail`.
pub const PENDING: &str = "dms:UnpackPending";
/// The core's largest upload (`upload.too_large` above).
pub const UPLOAD_LIMIT: u64 = 16 << 30;
/// Notes of `finishUnpack` at most (dms keeps 100).
pub const MAX_NOTES: usize = 100;
/// The rest after a full staging space (`upload.staging_full`).
pub const STAGING_REST: u64 = 1800;
/// The first rest after the machine's own trouble; it doubles each time in
/// a row, up to 16 times.
pub const MACHINE_REST: u64 = 600;

/// The operator's limits for one package.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackageLimits {
    /// Bytes in the work directory at most: the archive and what it unpacks to.
    pub disk: u64,
    /// Files in one package at most.
    pub files: u64,
    /// One file at most (below the account's staging space of the core).
    pub max_entry: u64,
    /// Bytes uploaded per group at most (a single larger file goes alone).
    pub group_bytes: u64,
    /// Address space of the reading child.
    pub memory: u64,
    /// CPU time of the reading child.
    pub cpu: Duration,
}

impl Default for PackageLimits {
    fn default() -> PackageLimits {
        PackageLimits { disk: 50 << 30, files: 100_000, max_entry: 8 << 30, group_bytes: 2 << 30, memory: 4 << 30, cpu: Duration::from_secs(3600) }
    }
}

impl PackageLimits {
    /// The limits of the reading for an archive of `size` bytes: what is
    /// left of the disk after the archive itself, one file at most
    /// `max_entry` (and the upload limit), headers (directories, links)
    /// four per file; documents in ZIP form are unpacked (dms's filter
    /// decides what is an archive).
    pub fn extraction(&self, size: u64) -> Limits {
        let total = self.disk.saturating_sub(size);
        Limits {
            max_entries: self.files,
            max_headers: self.files.saturating_mul(4).max(10_000),
            max_total: total,
            max_entry: self.max_entry.min(UPLOAD_LIMIT).min(total),
            documents_as_archives: true,
        }
    }

    /// The reading child with these limits.
    pub fn extractor(&self) -> Extractor {
        Extractor::Child { cpu: self.cpu, memory: self.memory, precise: true }
    }

    /// One line for the start, and for a message about a limit.
    pub fn line(&self) -> String {
        format!(
            "disk {} MiB, {} files, one file {} MiB, memory {} MiB, CPU {} s per package; groups up to {} MiB",
            self.disk >> 20,
            self.files,
            self.max_entry >> 20,
            self.memory >> 20,
            self.cpu.as_secs(),
            self.group_bytes >> 20
        )
    }
}

#[derive(Debug, Clone)]
pub struct PartConfig {
    pub filter: String,
    pub events_filter: String,
    pub parts_op: String,
    pub done_op: String,
    pub ttl: u32,
    /// Parts per call of the parts op.
    pub batch: usize,
    pub limits: PackageLimits,
    pub extractor: Extractor,
    /// Archives passed over or resting.
    pub skip: Arc<SkipList>,
    /// The kernel's failure path (type `dms:UnpackPending`, its route):
    /// the job mode's, reused.
    pub fail: JobConfig,
    /// Each archive in one explicit transaction of the kernel; `None`: each
    /// call of dms is an order of its own.
    pub tx: Option<TxConfig>,
}

impl PartConfig {
    pub fn new(filter: &str) -> PartConfig {
        let skip: Arc<SkipList> = Default::default();
        let limits = PackageLimits::default();
        PartConfig {
            filter: filter.into(),
            events_filter: String::new(),
            parts_op: "dms:addParts".into(),
            done_op: "dms:finishUnpack".into(),
            ttl: 600,
            batch: 50,
            limits,
            extractor: limits.extractor(),
            skip: skip.clone(),
            fail: fail_config(skip),
            tx: None,
        }
    }

    /// The skip list, shared with the failure path.
    pub fn set_skip(&mut self, skip: Arc<SkipList>) {
        self.fail.skip = skip.clone();
        self.skip = skip;
    }
}

/// The failure path's settings: only the kernel's fields count.
fn fail_config(skip: Arc<SkipList>) -> JobConfig {
    JobConfig {
        filter: FILTER.into(),
        events_filter: String::new(),
        worker: "unpack".into(),
        input_op: String::new(),
        done_op: String::new(),
        fail_op: String::new(),
        done_status: String::new(),
        ttl: 600,
        budget: Duration::from_secs(600),
        attempts_attr: String::new(),
        max_attempts: 0,
        echo_sha256: false,
        retry_ids: vec![],
        closed_ids: vec![],
        skip,
        work_on_frozen: false,
        fail_with: FailWith::Kernel,
        fail_type: PENDING.into(),
        fail_route: None,
        failed_ids: vec![],
    }
}

/// The unpacker as the job mode's executor, for the kernel's failure
/// report only: its name and its tool.
struct Unpacker;

impl Executor for Unpacker {
    fn name(&self) -> String {
        "unpack".into()
    }
    fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, Step> {
        Err(Step::Infra("the unpacker runs no jobs".into()))
    }
    fn tool(&self) -> (String, String) {
        (TOOL.into(), TOOL_VERSION.into())
    }
}

/// How the work on an archive ended before (or instead of) a success.
enum End {
    /// Nothing more to do (gone, closed, a failure open): the outcome, a
    /// log line, and the rest on the skip list, if any.
    Settled(Outcome, String, Option<Reason>),
    /// Not counted: the lock goes back, nothing is reported, the archive
    /// rests this long (someone else's lock).
    Rest(Reason, u64, String),
    /// The account's staging space is full: as [`End::Rest`], but the
    /// third time in a row it is reported (without `final`).
    StagingFull(String),
    /// The package cannot be unpacked: a final failure to the kernel.
    Package(Fail),
    /// A failure without `final` to the kernel, before or after a call to
    /// dms (another hash downloaded, a refused read, the child killed).
    Passing(Fail),
    /// Trouble: before the first call to dms the lock goes back; after it,
    /// a failure without `final` to the kernel. A stop stops the drone.
    Step(Step),
    /// The machine's own trouble before any call to dms: the lock goes
    /// back, the archive rests longer each time.
    Machine(String),
    /// A refusal that holds for every archive after parts were sent
    /// (`dms.bad_params`, …): a failure without `final` for this one, then
    /// the drone stops.
    Halt(String, String),
    /// The drone's lock is gone (expired, refused on a refresh): nothing
    /// is reported, the kernel counted the expiry.
    Lost(String),
    /// The drone stops between groups: the lock goes back.
    Interrupted,
    /// New content: the lock goes back, nothing is reported.
    ContentChanged(String),
    /// Inside a transaction: a refusal aborted it that a new round of the
    /// transaction avoids (`dms.duplicate_part`).
    Redo(String),
}

impl From<Step> for End {
    fn from(s: Step) -> End {
        End::Step(s)
    }
}

/// `dms.content_changed` in a row per archive; the third lists it.
static CONTENT_CHANGES: std::sync::LazyLock<Streak> = std::sync::LazyLock::new(Default::default);

/// A full staging space in a row per archive: the third is reported.
static STAGING: std::sync::LazyLock<Streak> = std::sync::LazyLock::new(Default::default);
/// Full staging spaces in a row after which the archive is reported.
pub const STAGING_REPORT: u32 = 3;

/// The machine's trouble in a row per archive: the rest grows.
static MACHINE: std::sync::LazyLock<Streak> = std::sync::LazyLock::new(Default::default);

/// The archive as read under the lock.
struct Archive {
    id: String,
    /// `sha256:<hex>` of the work type's content.
    hash: String,
    /// Its version, the expected version of a transaction.
    version: Option<u64>,
    /// The rooms it lies in (those the drone reads), locked with it in a
    /// transaction.
    rooms: Vec<String>,
}

/// The rest after `tx.too_many` (the account's open transactions).
const TX_BUSY_REST: u64 = 300;

/// Rounds of one transaction at most (`dms.duplicate_part` starts a new
/// one without the paths it named).
const TX_ROUNDS: usize = 3;


/// A read of the archive or its content refused: gone (404 of the
/// archive) is settled; any other refusal is a failure without `final`.
fn read_refused(e: Error, what: &str, gone_ok: bool) -> End {
    match e {
        Error::Refused { status: 404, .. } if gone_ok => End::Settled(Outcome::Skipped(format!("{what} gone or not readable")), String::new(), Some(Reason::Gone)),
        e => match infra_or_fail(e, what) {
            Step::Fail(f) => End::Passing(Fail { hint: Some(format!("{}: {}", f.error_id, f.description)), ..fail("unpack.read_refused", format!("reading the {what} was refused ({})", f.error_id)) }),
            s => End::Step(s),
        },
    }
}

/// `sha256` of the archive's `dms:UnpackPending`, if it carries one.
fn pending_sha(o: &Value) -> Option<&str> {
    o["parts"].as_array()?.iter().find(|p| p["type"].as_str() == Some(PENDING))?["attributes"]["sha256"].as_str().filter(|s| !s.is_empty())
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// A final failure of the package: fixed text and counts in the message,
/// names and notes in the log (the hint).
fn package(code: &str, summary: impl Into<String>, entries: &[String], detail: &[String]) -> End {
    let mut hint = Vec::new();
    if !entries.is_empty() {
        hint.push(format!("entries: {}", entries.join(", ")));
    }
    if !detail.is_empty() {
        hint.push(format!("notes: {}", detail.join("; ")));
    }
    let hint = (!hint.is_empty()).then(|| hint.join("; "));
    End::Package(Fail { error_id: code.into(), description: summary.into(), hint, retry: false, refusal_final: Some(true) })
}

/// Seconds until `params.expires` (RFC 3339) of a `lock.held`, between a
/// minute and an hour; ten minutes without one.
fn until_expires(params: &Value) -> u64 {
    let at = params["expires"].as_str().or(params["expiresAt"].as_str()).and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok());
    match at {
        Some(t) => (t.timestamp() - unix_now()).clamp(60, 3600) as u64,
        None => crate::skip::REST,
    }
}

fn unix_now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// How an answer of the parts or the done op ends the work, if it does.
fn refusal(id: &str, op: &str, res: Result<Reply, Error>) -> Result<Reply, End> {
    if let Some(mark) = done_mark(&res) {
        let mark = redact(&mark).chars().take(80).collect::<String>();
        let rest = (mark != "document_gone").then_some(Reason::Gone);
        return Err(End::Settled(Outcome::Done, format!("{op}: done: {mark}"), rest));
    }
    let e = match res {
        Ok(r) => return Ok(r),
        Err(e) => e,
    };
    let eid = e.error_id().to_string();
    Err(match eid.as_str() {
        CONTENT_CHANGED => End::ContentChanged(format!("{CONTENT_CHANGED}: {op}")),
        "dms.unpack_closed" | "dms.failure_open" => End::Settled(Outcome::Done, format!("{op}: {eid}"), Some(Reason::Closed)),
        "dms.not_an_archive" => End::Settled(Outcome::Skipped(eid.clone()), format!("{op}: {eid}"), Some(Reason::Unreadable)),
        "dms.too_deep" => package(&eid, "the archive lies deeper than the kernel nests parts", &[], &[]),
        "dms.container_chain" => package(&eid, "the chain of archives above runs in a circle", &[], &[]),
        "dms.nesting_limit" => package(&eid, "32 or more archives lie above, or parts to replace lie deeper than 32 levels (a technical limit of dms)", &[], &[]),
        // Someone else holds a whole above (an outer archive being written):
        // not counted, the archive waits until that lock expires.
        "lock.held" => {
            let params = match &e {
                Error::Refused { params, .. } => params.clone(),
                _ => Value::Null,
            };
            End::Rest(Reason::LockHeld, until_expires(&params), format!("{op}: lock.held"))
        }
        l if LOCK_LOST.contains(&l) => End::Lost(format!("{op}: {eid}")),
        // Inside a transaction (kernel 0.13.0-alpha.2): it is aborted.
        "tx.expired" => End::Passing(Fail { hint: Some(format!("{op}: {eid}")), ..fail("unpack.timeout", "the transaction ran past its deadline (the tenant's limit)") }),
        "tx.too_large" => End::Passing(Fail { hint: Some(format!("{op}: {eid}: {}", redact(&e.to_string()))), ..fail("archive.too_large", "the archive needs more objects than one transaction of the tenant takes") }),
        "tx.not_open" | "tx.not_found" => End::Passing(Fail { hint: Some(format!("{op}: {}", redact(&e.to_string()))), ..fail("unpack.interrupted", "the transaction ended under the drone") }),
        // What dms writes cannot be written in a transaction: so for every archive.
        "tx.unsupported" => End::Halt("unpack.interrupted".into(), format!("{op}: tx.unsupported ({}): the unpacking cannot run in a transaction of this kernel; set unpackTransaction off", redact(&e.to_string()))),
        "dms.bad_params" | "dms.unpack_outcome" | "dms.unpack_payload" | "dms.md_inline_image" => End::Halt(eid.clone(), format!("{op}: {eid}: {}", redact(&e.to_string()))),
        _ if i3cm_core_client::is_denied(&e) && !matches!(e, Error::Infra(_)) => End::Step(Step::Stop(format!("{op} refused ({eid}): the account lacks write on {PENDING} or derive on the archive (profile dms:unpacker)"))),
        _ if is_stop(&e) => End::Step(Step::Stop(format!("{op}: {}", redact(&e.to_string())))),
        _ if i3cm_core_client::is_ticket_invalid(&e) => {
            let t = TICKETS.invalid(id);
            if t.stop {
                End::Step(Step::Stop(format!("ticket.invalid on {} archives in a row", i3cm_core_client::MAX_DENIED_IN_A_ROW)))
            } else {
                End::Step(Step::Infra(format!("{op}: ticket.invalid")))
            }
        }
        _ => End::Step(infra_or_fail(e, op)),
    })
}

/// Where the work on an archive stands.
struct Job<'a> {
    grant: &'a Granted,
    keeper: &'a Keeper,
    stop: &'a AtomicBool,
    hash: String,
    /// A call that may write went to dms: from then on, trouble is reported
    /// to the kernel without `final`.
    sent: bool,
    /// Notes for the done op: parts dms keeps with other bytes than read
    /// (`dms.duplicate_part`).
    kept_other: Vec<Value>,
    /// The open transaction the calls go into, if any.
    tx: Option<String>,
    /// Tickets the transaction holds (attached by a parts op inside it): a
    /// rollback gives them back, so they are released then.
    held: Vec<Up>,
    /// Paths a query answered with `dms.duplicate_part` inside a
    /// transaction (which that aborted), with the part dms keeps: left out
    /// of the next round.
    kept_ids: BTreeMap<String, String>,
}

impl Job<'_> {
    fn key(&self, what: &[&str]) -> String {
        let mut k = vec!["unpack-part", self.grant.object.as_str(), self.grant.lock.as_str()];
        if let Some(t) = &self.tx {
            k.push(t);
        }
        k.extend_from_slice(what);
        idempotency_key(&k)
    }

    /// The name of `op` for this call: inside the transaction, if one is open.
    fn op(&self, op: &str) -> String {
        match &self.tx {
            Some(t) => unpack_tx::op_in(op, t),
            None => op.to_string(),
        }
    }

    fn body(&self, parts: Vec<Value>) -> Value {
        json!({"id": self.grant.object, "contentHash": self.hash, "tool": TOOL, "toolVersion": TOOL_VERSION, "parts": parts})
    }

    /// Before a call to dms: the lock must still be held, the drone not
    /// stopping.
    fn go_on(&self) -> Result<(), End> {
        if self.keeper.lost() {
            return Err(End::Lost("the lock was lost on a refresh".into()));
        }
        if self.stop.load(Ordering::Relaxed) || crate::held::global().stopping() {
            return Err(End::Interrupted);
        }
        Ok(())
    }
}

/// The parameters of a `dms.duplicate_part` refusal, if it is one.
fn duplicate(res: &Result<Reply, Error>) -> Option<Value> {
    match res {
        Err(Error::Refused { status: 409, error_id, params, .. }) if error_id == "dms.duplicate_part" => Some(params.clone()),
        _ => None,
    }
}

/// The paths `dms.duplicate_part` names (dms refused the whole call): their
/// ids into `ids`; on a query (a part with other bytes kept, such as a
/// frozen one) a note each for the done op. An error when it names none of
/// `paths` (not a state to repeat).
fn duplicates(job: &mut Job, params: &Value, ids: &mut BTreeMap<String, String>, paths: &[&str], op: &str, query: bool) -> Result<std::collections::BTreeSet<String>, End> {
    let known = existing(params, ids);
    if !paths.iter().any(|p| known.contains(*p)) {
        return Err(End::Step(Step::Fail(fail("dms.duplicate_part", format!("{op} names duplicates outside this group")))));
    }
    for p in paths.iter().filter(|p| known.contains(**p)) {
        if !query {
            eprintln!("unpack: WARNING: {}: {op}: dms has the part at {p} already (an earlier upload of this run); taken as stored", job.grant.object);
            continue;
        }
        eprintln!("unpack: WARNING: {}: {op}: dms keeps a part with other bytes at {p}; noted as part.kept_other_bytes", job.grant.object);
        job.kept_other.push(json!({"code": "part.kept_other_bytes", "path": p, "id": ids.get(*p)}));
    }
    Ok(known)
}

/// Gives tickets no op took back to the core, so they stop counting
/// against the account's staging space.
fn release_tickets<'u>(client: &Client, why: &str, ups: impl Iterator<Item = &'u Up>) {
    let (mut n, mut bytes, mut failed) = (0u64, 0u64, 0u64);
    for u in ups {
        match client.release_ticket(u.ticket.as_str()) {
            Ok(_) => {
                n += 1;
                bytes += u.size;
            }
            Err(_) => {
                failed += 1;
                i3cm_tickets::forgotten("unpack", why, u.size);
            }
        }
    }
    if n > 0 || failed > 0 {
        eprintln!("unpack: {n} tickets ({bytes} bytes) released ({why}){}", if failed > 0 { format!(", {failed} not released (they expire)") } else { String::new() });
    }
}

/// Uploads the files of `which`; on an error the tickets got so far are
/// released. A file the core refuses as too large is a final failure; a
/// full staging space is not counted (the archive rests).
fn upload(client: &Client, r: &Report, dir: &Path, which: &[usize]) -> Result<Vec<(usize, Up)>, End> {
    let mut done: Vec<(usize, Up)> = Vec::new();
    for &i in which {
        let e = &r.entries[i];
        let (Some(f), Some(sha)) = (e.file.as_deref(), e.sha256.as_deref()) else { continue };
        match client.upload(&dir.join(f), sha, Some(&e.media_type), Some(&crate::job::upload_name(&e.name)), None, &mut |_| {}) {
            Ok(u) => done.push((i, u.into())),
            Err(err) => {
                if let Error::Infra(m) = &err {
                    i3cm_tickets::interrupted("unpack", m, e.size);
                }
                release_tickets(client, "another upload of the group failed", done.iter().map(|(_, u)| u));
                if i3cm_core_client::is_lasting(&err) {
                    return Err(End::StagingFull(format!("upload: the account's staging space is full ({})", if err.to_string().contains("ticket.too_many") { "ticket.too_many" } else { "upload.staging_full" })));
                }
                if err.error_id() == "upload.too_large" {
                    return Err(package("archive.too_large", "too large for this unpacker: a file is larger than the core takes", std::slice::from_ref(&e.name), &[]));
                }
                return Err(infra_or_fail(err, "upload").into());
            }
        }
    }
    Ok(done)
}

/// The groups: at most `batch` files and `budget` bytes each (a larger
/// file goes alone), in the report's order.
fn groups(r: &Report, files: &[usize], batch: usize, budget: u64) -> Vec<Vec<usize>> {
    let mut out: Vec<Vec<usize>> = Vec::new();
    let mut cur: Vec<usize> = Vec::new();
    let mut bytes = 0u64;
    for &i in files {
        let size = r.entries[i].size;
        if !cur.is_empty() && (cur.len() >= batch.clamp(1, 50) || bytes.saturating_add(size) > budget) {
            out.push(std::mem::take(&mut cur));
            bytes = 0;
        }
        cur.push(i);
        bytes = bytes.saturating_add(size);
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// One group: the query, the uploads of what is missing, the parts op.
/// Fills `ids` with the parts there.
#[allow(clippy::too_many_arguments)]
fn send_group(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, out: &Path, group: &[usize], n: usize, ids: &mut BTreeMap<String, String>) -> Result<(), End> {
    let id = job.grant.object.clone();
    let lock = job.grant.lock.clone();
    // The query: which of these files does the archive have already?
    let mut asking: Vec<usize> = group.to_vec();
    let mut to_upload: Vec<usize> = Vec::new();
    for round in 0..3 {
        if asking.is_empty() {
            break;
        }
        job.go_on()?;
        let parts = asking.iter().map(|&i| {
            let e = &r.entries[i];
            json!({"path": e.name, "sha256": e.sha256.as_deref().unwrap_or("").to_ascii_lowercase(), "size": e.size, "mediaType": e.media_type})
        });
        let body = job.body(parts.collect());
        job.sent = true;
        let res = op_more(client, &job.op(&cfg.parts_op), &body, &job.key(&["ask", &n.to_string(), &round.to_string()]), &lock, false, &id);
        if let Some(params) = duplicate(&res) {
            let names: Vec<&str> = asking.iter().map(|&i| r.entries[i].name.as_str()).collect();
            let known = duplicates(job, &params, ids, &names, &cfg.parts_op, true)?;
            if job.tx.is_some() {
                // the refusal aborted the transaction: a new one without these paths
                for p in known.iter().filter(|p| names.contains(&p.as_str())) {
                    job.kept_ids.insert(p.clone(), ids.get(p).cloned().unwrap_or_default());
                }
                return Err(End::Redo(format!("{}: dms.duplicate_part on a query", cfg.parts_op)));
            }
            asking.retain(|&i| !known.contains(&r.entries[i].name));
            continue;
        }
        let reply = refusal(&id, &cfg.parts_op, res)?;
        let mut there = std::collections::BTreeSet::new();
        for p in reply.body["parts"].as_array().into_iter().flatten() {
            let (Some(path), Some(pid)) = (p["path"].as_str(), p["id"].as_str()) else { continue };
            if p["needsUpload"].as_bool() != Some(true) && asking.iter().any(|&i| r.entries[i].name == path) {
                ids.insert(path.into(), pid.into());
                there.insert(path.to_string());
            }
        }
        // needsUpload, and (defensively) any file the answer left out
        to_upload.extend(asking.iter().filter(|&&i| !there.contains(&r.entries[i].name)));
        if !there.is_empty() {
            eprintln!("unpack: {id}: group {n}: {} parts there already, {} to upload", there.len(), to_upload.len());
        }
        asking.clear();
    }
    if !asking.is_empty() {
        return Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))).into());
    }
    if to_upload.is_empty() {
        return Ok(());
    }
    let mut ups = upload(client, r, out, &to_upload)?;
    for round in 0..3 {
        if ups.is_empty() {
            return Ok(());
        }
        if let Err(e) = job.go_on() {
            release_tickets(client, "the work stopped before the parts op", ups.iter().map(|(_, u)| u));
            return Err(e);
        }
        let parts = ups.iter().map(|(i, u)| {
            let e = &r.entries[*i];
            json!({"ticket": u.ticket.as_str(), "mediaType": e.media_type, "path": e.name, "size": e.size, "sha256": e.sha256.as_deref().unwrap_or("").to_ascii_lowercase()})
        });
        let body = job.body(parts.collect());
        let res = op_more(client, &job.op(&cfg.parts_op), &body, &job.key(&["parts", &n.to_string(), &round.to_string()]), &lock, false, &id);
        // A refusal took no ticket (a busy answer neither, nor a `done`).
        let refused = matches!(&res, Err(e @ (Error::Refused { .. } | Error::Auth { .. })) if e.error_id() != "idempotency.in_progress") || matches!(&res, Err(e) if crate::unpack::not_run(e)) || done_mark(&res).is_some();
        if let Some(params) = duplicate(&res) {
            // dms refused the whole call: the named paths are left out, the rest goes again
            let names: Vec<&str> = ups.iter().map(|(i, _)| r.entries[*i].name.as_str()).collect();
            let known = match duplicates(job, &params, ids, &names, &cfg.parts_op, false) {
                Ok(k) => k,
                Err(e) => {
                    release_tickets(client, "dms.duplicate_part outside the group", ups.iter().map(|(_, u)| u));
                    return Err(e);
                }
            };
            if job.tx.is_some() {
                // the refusal aborted the transaction, and with it what this
                // run stored: the next round stores all of it again
                release_tickets(client, "dms.duplicate_part aborted the transaction", ups.iter().map(|(_, u)| u));
                return Err(End::Redo(format!("{}: dms.duplicate_part on an upload", cfg.parts_op)));
            }
            let (dup, rest): (Vec<_>, Vec<_>) = ups.into_iter().partition(|(i, _)| known.contains(&r.entries[*i].name));
            release_tickets(client, "dms.duplicate_part", dup.iter().map(|(_, u)| u));
            ups = rest;
            continue;
        }
        match refusal(&id, &cfg.parts_op, res) {
            Ok(reply) => {
                let mut kept = std::collections::BTreeSet::new();
                for p in reply.body["parts"].as_array().into_iter().flatten() {
                    if let (Some(path), Some(pid)) = (p["path"].as_str(), p["id"].as_str()) {
                        ids.insert(path.into(), pid.into());
                        if p["kept"].as_bool() == Some(true) {
                            kept.insert(path.to_string());
                        }
                    }
                }
                release_tickets(client, "the parts op kept the part of earlier content", ups.iter().filter(|(i, _)| kept.contains(&r.entries[*i].name)).map(|(_, u)| u));
                if job.tx.is_some() {
                    // held by the transaction until its end
                    job.held.extend(ups.iter().filter(|(i, _)| !kept.contains(&r.entries[*i].name)).map(|(_, u)| u.clone()));
                }
                if let Some(n) = reply.body["replaced"].as_u64().filter(|n| *n > 0) {
                    eprintln!("unpack: {id}: {n} parts of earlier content replaced");
                }
                return Ok(());
            }
            Err(e) => {
                if refused {
                    release_tickets(client, "the parts op refused", ups.iter().map(|(_, u)| u));
                } else if job.tx.is_some() {
                    // taken or not: the rollback gives them back, then they go
                    job.held.extend(ups.into_iter().map(|(_, u)| u));
                }
                return Err(e);
            }
        }
    }
    release_tickets(client, "repeated duplicates", ups.iter().map(|(_, u)| u));
    Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))).into())
}

/// The notes of the done op: parts kept with other bytes, then links and
/// other non-files left out (more than fit: one note with their count).
fn notes(job: &Job, r: &Report) -> Vec<Value> {
    let mut v: Vec<Value> = Vec::new();
    // zero blocks only: read as an empty tar (dms keeps the code)
    if r.notes.iter().any(|n| n == i3cm_unpack::ZERO_BLOCKS) {
        v.push(json!({"code": "archive.zero_blocks"}));
    }
    v.extend(job.kept_other.iter().take(MAX_NOTES - 1 - v.len()).cloned());
    let left: Vec<&str> = r.entries.iter().filter(|e| e.status == EntryStatus::NotAFile).map(|e| e.name.as_str()).collect();
    let room = MAX_NOTES - v.len();
    if left.len() <= room {
        v.extend(left.iter().map(|p| json!({"code": "link.skipped", "path": p})));
    } else {
        v.extend(left.iter().take(room - 1).map(|p| json!({"code": "link.skipped", "path": p})));
        v.push(json!({"code": "link.skipped.more", "count": left.len() - (room - 1)}));
    }
    v
}

/// The done op's body.
fn done_body(job: &Job, r: &Report, ids: &BTreeMap<String, String>, files: usize) -> Value {
    let outcome = if files == 0 { "empty" } else { "ok" };
    let mut b = json!({"id": job.grant.object, "contentHash": job.hash, "outcome": outcome, "tool": TOOL, "toolVersion": TOOL_VERSION, "total": r.entries.len()});
    let n = notes(job, r);
    if !n.is_empty() {
        b["notes"] = Value::Array(n);
    }
    if outcome == "ok" {
        b["md"] = json!(crate::container::toc(r, &|name| ids.get(name).cloned()));
    }
    b
}

/// The pre-check: the archive downloaded and read whole within the limits.
/// Gives the report, or why the package is not to be stored at all.
fn precheck(client: &Client, cfg: &PartConfig, a: &Archive, dir: &Path) -> Result<Report, End> {
    let lim = &cfg.limits;
    let out = dir.join("out");
    std::fs::create_dir_all(&out).map_err(|e| End::Machine(format!("work dir: {e}")))?;
    let input = dir.join("archive");
    let size = {
        let f = std::fs::File::create(&input).map_err(|e| End::Machine(format!("work file: {e}")))?;
        let mut w = Capped { inner: f, left: lim.disk, over: false, hash: <sha2::Sha256 as sha2::Digest>::new(), size: 0 };
        let res = client.download(&a.id, &mut w);
        if w.over {
            return Err(package("archive.too_large", format!("too large for this unpacker: the archive is larger than the disk limit of {} MiB", lim.disk >> 20), &[], &[]));
        }
        res.map_err(|e| read_refused(e, "content", false))?;
        let got = format!("sha256:{}", i3cm_unpack::hex(&sha2::Digest::finalize(w.hash)));
        if a.hash != got {
            // nothing stored yet: counted, the archive comes again
            return Err(End::Passing(Fail { hint: Some(format!("{} bytes downloaded", w.size)), ..fail("archive.hash_mismatch", "the content downloaded has another hash than the work names") }));
        }
        w.size
    };
    let r = cfg.extractor.run(Kind::Archive, &input, &out, lim.extraction(size));
    let _ = std::fs::remove_file(&input);
    let detail = || {
        let mut d = r.notes.clone();
        d.truncate(20);
        d
    };
    match r.reason.as_deref() {
        // The machine's trouble, not the package's: the lock goes back.
        Some("unpack.start" | "unpack.read" | "unpack.write") => return Err(End::Machine(crate::container::note(&r))),
        // Killed from outside, or past its wall time: not the package's for sure.
        Some(code @ ("unpack.killed" | "unpack.timeout")) => {
            let what = if code == "unpack.killed" { "the reading was killed (signal 9)" } else { "the reading ran past its wall time" };
            return Err(End::Passing(Fail { hint: Some(detail().join("; ")), ..fail(code, what) }));
        }
        _ => {}
    }
    if let Some(pf) = r.package_failure() {
        let summary = match pf.code.as_str() {
            "archive.too_large" if pf.detail.iter().any(|n| n.contains("of memory")) => format!("too large for this unpacker: the reading needs more than {} MiB of memory", lim.memory >> 20),
            "archive.too_large" if pf.detail.iter().any(|n| n.contains("CPU time")) => format!("too large for this unpacker: the reading needs more than {} s of CPU time", lim.cpu.as_secs()),
            "archive.too_large" => exceeded(&r, &pf, lim, size),
            "unpack.crashed" => "the reading ended abnormally (a parser fault)".to_string(),
            _ => pf.summary.clone(),
        };
        return Err(package(&pf.code, summary, &pf.entries, &pf.detail));
    }
    Ok(r)
}

/// The one operator limit a package exceeded, for the message: fixed text
/// and numbers only, read from the report's entries and notes.
fn exceeded(r: &Report, pf: &i3cm_unpack::PackageFailure, lim: &PackageLimits, size: u64) -> String {
    let ex = lim.extraction(size);
    let has = |s: &str| pf.detail.iter().any(|n| n.contains(s));
    let bytes = |b: u64| if b < 1 << 20 { format!("{b} bytes") } else { format!("{} MiB", b >> 20) };
    let n_of = |n: u64, one: &str, many: &str| format!("{n} {}", if n == 1 { one } else { many });
    let what = if r.entries.iter().any(|e| e.status == EntryStatus::TooLarge) || has("packed file is too large") || has("file size limit") {
        format!("a file is larger than {} (one file at most)", bytes(ex.max_entry))
    } else if has("too many files") {
        format!("more than {}", n_of(ex.max_entries, "file", "files"))
    } else if has("too many entries") {
        format!("more than {} (files, folders and links)", n_of(ex.max_headers, "entry", "entries"))
    } else if has("too many bytes") {
        format!("more than {} unpacked (the disk limit of {} less the archive)", bytes(ex.max_total), bytes(lim.disk))
    } else if has("ran out of time") || has("CPU time") {
        format!("the reading needs more than {} s of CPU time", lim.cpu.as_secs())
    } else {
        "a limit of the package was reached".to_string()
    };
    format!("too large for this unpacker: {what}")
}

/// Works on one locked archive.
fn attempt(client: &Client, cfg: &PartConfig, job: &mut Job, dir: &Path) -> Result<Reply, End> {
    let id = job.grant.object.clone();
    let o = client.get(&format!("/v1/objects/{id}")).map_err(|e| read_refused(e, "archive", true))?.body;
    let Some(want) = pending_sha(&o).map(String::from) else {
        // Unpacked meanwhile, or a filter that lags behind.
        return Err(End::Settled(Outcome::Done, format!("no {PENDING}: not up for unpacking"), Some(Reason::Closed)));
    };
    if !is_hex64(&want) {
        return Err(End::Passing(fail("unpack.bad_work", format!("{PENDING} names no valid hash"))));
    }
    job.hash = format!("sha256:{}", want.to_ascii_lowercase());
    if o["content"].is_null() || o["content"]["sha256"].is_null() {
        // The work type without content: one finish, dms answers
        // `done: "no_content"` and detaches the work type itself.
        job.go_on()?;
        job.sent = true;
        let body = json!({"id": id, "contentHash": job.hash, "outcome": "empty", "tool": TOOL, "toolVersion": TOOL_VERSION});
        let lock = job.grant.lock.clone();
        let res = op_more(client, &cfg.done_op, &body, &job.key(&["no-content"]), &lock, false, &id);
        let mark = done_mark(&res);
        return match refusal(&id, &cfg.done_op, res) {
            // dms answers `no_content` only while no failure is open; any
            // other end (a failure open, closed) is a rest, not the close
            Err(End::Settled(Outcome::Done, why, _)) if mark.as_deref() != Some("no_content") && mark.as_deref() != Some("document_gone") => {
                eprintln!("unpack: {id}: {} on an archive without content: {}; it rests", cfg.done_op, redact(&why));
                Err(End::Settled(Outcome::Skipped(format!("no content: {why}")), String::new(), Some(Reason::FailureRefused)))
            }
            Ok(r) => {
                let keys: Vec<&String> = r.body.as_object().map(|o| o.keys().collect()).unwrap_or_default();
                eprintln!("unpack: WARNING: {id}: {} on an archive without content answered without done \"no_content\" (keys {keys:?}); unexpected, left alone for a while", cfg.done_op);
                Err(End::Settled(Outcome::Skipped("no content: unexpected answer".into()), String::new(), Some(Reason::Unreadable)))
            }
            Err(e) => Err(e),
        };
    }
    let Some(have) = o["content"]["sha256"].as_str().filter(|h| is_hex64(h)) else {
        return Err(End::Passing(fail("unpack.bad_work", "the archive's content names no valid hash")));
    };
    if !want.eq_ignore_ascii_case(have) {
        // The work type is not yet on the new content.
        return Err(End::ContentChanged(format!("{CONTENT_CHANGED}: {PENDING} names other content than the archive has")));
    }
    let rooms = o["rooms"].as_array().map(|r| r.iter().filter_map(Value::as_str).filter(|r| is_id(r)).map(String::from).collect()).unwrap_or_default();
    let a = Archive { id: id.clone(), hash: job.hash.clone(), version: o["_version"].as_u64(), rooms };
    let r = precheck(client, cfg, &a, dir)?;
    if !r.notes.is_empty() {
        let n: Vec<String> = r.notes.iter().take(20).map(|x| redact(x)).collect();
        eprintln!("unpack: {id}: read with notes: {}", n.join("; "));
    }
    let out = dir.join("out");
    let files: Vec<usize> = (0..r.entries.len()).filter(|&i| r.entries[i].file.is_some()).collect();
    if let Some(txc) = &cfg.tx {
        return in_transaction(client, cfg, txc, job, &a, &r, &out, &files);
    }
    let mut ids = BTreeMap::new();
    store(client, cfg, job, &r, &out, &files, &mut ids, true)?;
    finish(client, cfg, job, &r, &ids, files.len(), true)
}

/// The groups of parts: every file of `files` gets its part (ids into
/// `ids`), or the attempt is not through. With `drop_files` a group's files
/// leave the disk once sent.
#[allow(clippy::too_many_arguments)]
fn store(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, out: &Path, files: &[usize], ids: &mut BTreeMap<String, String>, drop_files: bool) -> Result<(), End> {
    let id = job.grant.object.clone();
    let todo: Vec<usize> = files.iter().copied().filter(|&i| !ids.contains_key(&r.entries[i].name)).collect();
    for (n, group) in groups(r, &todo, cfg.batch, cfg.limits.group_bytes).iter().enumerate() {
        send_group(client, cfg, job, r, out, group, n, ids)?;
        eprintln!("unpack: {id} parts {}/{}", ids.len(), files.len());
        if drop_files {
            for &i in group {
                if let Some(f) = &r.entries[i].file {
                    let _ = std::fs::remove_file(out.join(f));
                }
            }
        }
    }
    let missing = files.iter().filter(|&&i| !ids.contains_key(&r.entries[i].name)).count();
    if missing > 0 {
        return Err(Step::Infra(format!("{missing} of {} files have no part after the parts op", files.len())).into());
    }
    Ok(())
}

/// The done op (once more without the table of contents, should dms refuse
/// it); with `release` the lock goes with its last answer.
fn finish(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, ids: &BTreeMap<String, String>, files: usize, release: bool) -> Result<Reply, End> {
    let id = job.grant.object.clone();
    job.go_on()?;
    let mut body = done_body(job, r, ids, files);
    let lock = job.grant.lock.clone();
    let op = job.op(&cfg.done_op);
    job.sent = true;
    let res = op_more(client, &op, &body, &job.key(&["finish", "1"]), &lock, release, &id);
    match refusal(&id, &cfg.done_op, res) {
        // The table of contents refused: once more without it (outside a
        // transaction only: inside, the refusal aborted it).
        Err(End::Halt(code, m)) if body.get("md").is_some() && code == "dms.unpack_payload" && job.tx.is_none() => {
            eprintln!("unpack: {id}: {} refused with the table of contents ({}); once more without it", cfg.done_op, redact(&m));
            if let Some(o) = body.as_object_mut() {
                o.remove("md");
            }
            let res = op_more(client, &op, &body, &job.key(&["finish", "2"]), &lock, release, &id);
            refusal(&id, &cfg.done_op, res)
        }
        r => r,
    }
}

/// How a refused lock of the transaction ends the attempt (nothing was
/// written yet): someone else's lock rests the archive until it expires,
/// a refusal of rights stops the drone, anything else lets the lock go
/// back; nothing is counted.
fn tx_lock_refused(e: Error, what: &str) -> End {
    match e {
        Error::Refused { ref error_id, ref params, .. } if error_id == "lock.held" => {
            let holder = params["holder"].as_str().unwrap_or("?").chars().take(64).collect::<String>();
            End::Rest(Reason::LockHeld, until_expires(params), format!("transaction lock on the {what}: lock.held (holder {holder}, mode {})", params["mode"].as_str().unwrap_or("?")))
        }
        Error::Infra(m) => End::Step(Step::Infra(format!("transaction lock on the {what}: {m}"))),
        e if i3cm_core_client::is_denied(&e) => End::Step(Step::Stop(format!("transaction lock on the {what} refused: {}", redact(&e.to_string())))),
        e => End::Step(Step::Infra(format!("transaction lock on the {what} refused: {}", redact(&e.to_string())))),
    }
}

/// The transaction is over for the drone: rolled back (`roll`), or ended
/// by the kernel. A rollback not answered keeps the note in the work
/// directory, so the next start tries it again (else its deadline ends it).
fn close_tx(client: &Client, txc: &TxConfig, tx: &str, roll: bool) {
    if roll {
        if let Err(e) = unpack_tx::rollback(client, tx) {
            eprintln!("unpack: transaction {tx} not rolled back: {}; the kernel aborts it at its deadline", redact(&e.to_string()));
            crate::held::global().tx_ended(tx);
            return;
        }
    }
    crate::held::global().tx_ended(tx);
    unpack_tx::forget(&txc.memo, tx);
}

/// Opens the transaction of one round: `begin` with the archive's version
/// expected, noted for a stop and a crash, then the write locks of the
/// transaction on the archive and its rooms.
fn open_tx(client: &Client, txc: &TxConfig, a: &Archive) -> Result<String, End> {
    let expect: Vec<(&str, u64)> = a.version.map(|v| vec![(a.id.as_str(), v)]).unwrap_or_default();
    let t = match unpack_tx::begin(client, txc.ttl, &expect) {
        Ok(t) => t,
        Err(e) if e.error_id() == "tx.too_many" => return Err(End::Rest(Reason::Unavailable, TX_BUSY_REST, format!("begin: tx.too_many: the account has {} transactions open", e_param(&e, "max")))),
        Err(e) if i3cm_core_client::is_denied(&e) && !matches!(e, Error::Infra(_)) => return Err(End::Step(Step::Stop(format!("begin of a transaction refused: {}", redact(&e.to_string()))))),
        Err(e) => return Err(End::Step(Step::Infra(format!("begin of a transaction: {}", redact(&e.to_string()))))),
    };
    let tx = t["id"].as_str().unwrap_or_default().to_string();
    if !crate::held::global().add_tx(client, &tx) {
        let _ = unpack_tx::rollback(client, &tx);
        return Err(End::Interrupted);
    }
    unpack_tx::remember(&txc.memo, &tx, &a.id);
    eprintln!("unpack: {}: transaction {tx} open until {}", a.id, t["deadline"].as_str().unwrap_or("?"));
    if let Err(e) = unpack_tx::lock(client, &tx, std::slice::from_ref(&a.id)) {
        close_tx(client, txc, &tx, true);
        return Err(tx_lock_refused(e, "archive"));
    }
    if txc.lock_rooms && !a.rooms.is_empty() && !txc.rooms_refused.load(Ordering::Relaxed) {
        match unpack_tx::lock(client, &tx, &a.rooms) {
            Ok(_) => {}
            Err(e) if e.error_id() == "lock.held" || matches!(e, Error::Infra(_)) => {
                close_tx(client, txc, &tx, true);
                return Err(tx_lock_refused(e, "rooms"));
            }
            Err(e) if unpack_tx::still_open(client, &tx) => {
                txc.rooms_refused.store(true, Ordering::Relaxed);
                eprintln!("unpack: WARNING: the kernel refuses locks of a transaction on rooms ({}); rooms are not locked in this run, the archive is", redact(&e.to_string()));
            }
            Err(e) => {
                close_tx(client, txc, &tx, true);
                txc.rooms_refused.store(true, Ordering::Relaxed);
                return Err(End::Step(Step::Infra(format!("transaction lock on the rooms refused and the transaction closed: {}", redact(&e.to_string())))));
            }
        }
    }
    Ok(tx)
}

/// A parameter of a refusal, for a log.
fn e_param(e: &Error, k: &str) -> String {
    match e {
        Error::Refused { params, .. } => params[k].to_string(),
        _ => "?".into(),
    }
}

/// The parts and the done op inside one transaction, then its end; a
/// refusal that a new round avoids (`dms.duplicate_part`) starts another
/// transaction, up to [`TX_ROUNDS`]. Every way out other than a committed
/// end rolls the transaction back (and releases the tickets it held)
/// before the caller reports anything.
#[allow(clippy::too_many_arguments)]
fn in_transaction(client: &Client, cfg: &PartConfig, txc: &TxConfig, job: &mut Job, a: &Archive, r: &Report, out: &Path, files: &[usize]) -> Result<Reply, End> {
    for round in 1..=TX_ROUNDS {
        job.go_on()?;
        let tx = open_tx(client, txc, a)?;
        job.tx = Some(tx.clone());
        let res = (|| -> Result<Reply, End> {
            let mut ids = job.kept_ids.clone();
            store(client, cfg, job, r, out, files, &mut ids, false)?;
            let reply = finish(client, cfg, job, r, &ids, files.len(), false)?;
            // a stop before the end: rolled back, nothing becomes valid
            job.go_on()?;
            match unpack_tx::end(client, &tx, Instant::now() + Duration::from_secs(120)) {
                Ok(_) => Ok(reply),
                Err(e) => refusal(&a.id, "end", Err(e)).map(|_| reply),
            }
        })();
        job.tx = None;
        match res {
            Ok(reply) => {
                close_tx(client, txc, &tx, false);
                job.held.clear();
                eprintln!("unpack: {}: transaction {tx} committed", a.id);
                // the done op detached the work type; the lock goes back
                if let Err(e) = client.release_lock_held(&job.grant.lock) {
                    eprintln!("unpack: {}: lock not released after the end: {}", a.id, redact(&e.to_string()));
                }
                return Ok(reply);
            }
            Err(e) => {
                eprintln!("unpack: {}: transaction {tx} rolled back ({})", a.id, unpack_tx::state_line(client, &tx));
                close_tx(client, txc, &tx, true);
                release_tickets(client, "the transaction was rolled back", job.held.iter());
                job.held.clear();
                match e {
                    End::Redo(why) if round < TX_ROUNDS => eprintln!("unpack: {}: {why}; a new transaction without the {} paths dms keeps with other bytes (round {})", a.id, job.kept_ids.len(), round + 1),
                    End::Redo(why) => return Err(Step::Fail(fail("dms.duplicate_part", format!("{why} in {TX_ROUNDS} transactions"))).into()),
                    e => return Err(e),
                }
            }
        }
    }
    Err(Step::Fail(fail("dms.duplicate_part", format!("duplicates in {TX_ROUNDS} transactions"))).into())
}

/// Clears what earlier runs left in the work directory.
pub fn clear_work(work: &Path) {
    for f in std::fs::read_dir(work).into_iter().flatten().flatten() {
        if f.file_name().to_str().is_some_and(|n| n.starts_with("unpack-")) && f.path().is_dir() {
            let _ = std::fs::remove_dir_all(f.path());
        }
    }
}

/// Works on one locked archive (`grant.object`): unpacks it, or reports the
/// failure to the kernel. Every way out releases the lock.
pub fn run_one(client: &Client, cfg: &PartConfig, work: &Path, grant: &Granted, stop: &AtomicBool) -> Outcome {
    let id = grant.object.as_str();
    let release = || {
        if let Err(e) = client.release_lock_held(&grant.lock) {
            eprintln!("unpack: {id}: lock not released: {e}", e = redact(&e.to_string()));
        }
    };
    if !is_id(id) {
        release();
        return Outcome::Infra(format!("not an object id: {:?}", id.chars().take(80).collect::<String>()));
    }
    let keeper = Keeper::start(client.clone(), grant.lock.clone(), cfg.ttl);
    let dir = work.join(format!("unpack-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    let mut job = Job { grant, keeper: &keeper, stop, hash: String::new(), sent: false, kept_other: Vec::new(), tx: None, held: Vec::new(), kept_ids: BTreeMap::new() };
    let r = attempt(client, cfg, &mut job, &dir);
    let sent = job.sent;
    drop(job);
    drop(keeper);
    let _ = std::fs::remove_dir_all(&dir);
    if !matches!(r, Err(End::ContentChanged(_))) {
        CONTENT_CHANGES.clear(id);
    }
    if !matches!(r, Err(End::Machine(_))) {
        MACHINE.clear(id);
    }
    if !matches!(r, Err(End::StagingFull(_))) {
        STAGING.clear(id);
    }
    let kernel = |f: &Fail, fin: bool| crate::job::report_to_kernel(client, &cfg.fail, &Unpacker, grant, f, fin);
    let passing = |f: Fail| kernel(&Fail { retry: true, refusal_final: Some(false), ..f }, false);
    match r {
        Ok(reply) => {
            // op_more released the lock after the last answer.
            let b = &reply.body;
            eprintln!("unpack: {id}: unpacked, {} parts, {} bytes{}", b["parts"], b["bytes"], b["partsDeleted"].as_u64().filter(|n| *n > 0).map(|n| format!(", {n} parts of earlier content deleted")).unwrap_or_default());
            TICKETS.ok(id);
            Outcome::Done
        }
        Err(End::Settled(o, why, rest)) => {
            release();
            if let Some(reason) = rest {
                cfg.skip.add(id, reason);
            }
            if !why.is_empty() {
                eprintln!("unpack: {id}: settled ({}); nothing more sent", redact(&why));
            }
            o
        }
        Err(End::Rest(reason, secs, why)) => {
            release();
            cfg.skip.add_exactly(id, reason, secs);
            eprintln!("unpack: {id}: {why}; not counted, it rests {secs} s");
            Outcome::Infra(format!("{RESTING}{why}"))
        }
        Err(End::StagingFull(why)) => {
            let n = STAGING.bump(id);
            if n >= STAGING_REPORT {
                STAGING.clear(id);
                eprintln!("unpack: {id}: {why}, {n} times in a row; reported without final");
                return passing(Fail { hint: Some(why), ..fail("upload.staging_full", "the account's staging space in the core stayed full") });
            }
            release();
            cfg.skip.add_for(id, Reason::Unavailable, STAGING_REST);
            eprintln!("unpack: {id}: {why} ({n} in a row); not counted, it rests {STAGING_REST} s");
            Outcome::Infra(format!("{RESTING}{why}"))
        }
        Err(End::Package(f)) => {
            eprintln!("unpack: {id}: not unpacked: {}: {}", f.error_id, redact(&f.description));
            kernel(&f, true)
        }
        Err(End::Passing(f)) => passing(f),
        Err(End::Machine(m)) => {
            release();
            let n = MACHINE.bump(id);
            let secs = MACHINE_REST << (n.saturating_sub(1).min(4));
            cfg.skip.add_for(id, Reason::Unavailable, secs);
            eprintln!("unpack: {id}: the machine's trouble ({}), {n} in a row; it rests {secs} s", redact(&m));
            Outcome::Infra(format!("{RESTING}{m}"))
        }
        Err(End::Halt(code, m)) => {
            if sent {
                // counted for this archive, so it ends after the last attempt
                let _ = passing(fail(&code, "refused by dms; the drone stops"));
            } else {
                release();
            }
            Outcome::Stop(m)
        }
        Err(End::Lost(m)) => {
            release();
            eprintln!("unpack: {id}: {m}; nothing reported (the kernel counts an expired lock)");
            Outcome::Infra(m)
        }
        Err(End::Interrupted) => {
            release();
            Outcome::Infra("stopping between groups; the lock went back".into())
        }
        Err(End::ContentChanged(m)) => {
            release();
            if CONTENT_CHANGES.bump(id) >= MISMATCHES {
                CONTENT_CHANGES.clear(id);
                eprintln!("unpack: {id}: the archive's content changed {MISMATCHES} times in a row; left out for a while");
                cfg.skip.add(id, Reason::ContentChanging);
            }
            Outcome::Infra(m)
        }
        Err(End::Step(Step::Stop(m))) => {
            release();
            Outcome::Stop(m)
        }
        // converted inside the transaction's rounds; kept for completeness
        Err(End::Redo(m)) => {
            release();
            Outcome::Infra(m)
        }
        // Passing trouble after a call to dms: the kernel counts the
        // attempt and offers the archive again after its waiting time.
        Err(End::Step(Step::Infra(m))) if sent => passing(Fail { hint: Some(redact(&m)), ..fail("unpack.interrupted", "the work was interrupted after parts were sent") }),
        Err(End::Step(Step::Fail(f))) if sent => passing(Fail { hint: Some(redact(&f.description)), description: "refused after parts were sent".into(), ..f }),
        Err(End::Step(Step::Infra(m))) => {
            release();
            Outcome::Infra(m)
        }
        Err(End::Step(Step::Fail(f))) => {
            release();
            Outcome::Infra(format!("{}: {}", f.error_id, redact(&f.description)))
        }
    }
}

/// Works on archives until the deadline or `stop`. Answers (done, failed,
/// infrastructure errors).
pub fn run(client: &Client, cfg: &PartConfig, work: &Path, deadline: Instant, stop: &AtomicBool) -> (usize, usize, usize) {
    let (mut done, mut failed, mut infra) = (0, 0, 0);
    let denials = i3cm_core_client::Denials::default();
    let mut cursor: Option<String> = None;
    // What an earlier run left (a crash, a kill) takes no disk from this one,
    // and its open transactions no locks.
    clear_work(work);
    let memo = cfg.tx.as_ref().map(|t| t.memo.clone()).unwrap_or_else(|| TxConfig::new(work).memo);
    unpack_tx::roll_back_left(client, &memo);
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        // Paused by the drone's configuration (while dms:upgradeStock runs):
        // no lock, no wait for events.
        if crate::dconfig::hold_while_paused(stop, deadline) {
            continue;
        }
        let job = match client.lock_by_filter_held(&cfg.filter, cfg.skip.limit(1, 0), cfg.ttl) {
            Ok(g) if g.is_empty() && crate::dconfig::noticed_empty() => continue,
            Ok(g) if g.is_empty() => None,
            Ok(g) => match crate::job::pass_listed("unpack", client, &cfg.skip, g, stop, deadline) {
                Some(j) => Some(j),
                None => continue,
            },
            Err(e @ Error::Auth { .. }) => {
                eprintln!("unpack: lock {}: {e}; stopping", cfg.filter, e = redact(&e.to_string()));
                stop.store(true, Ordering::Relaxed);
                break;
            }
            Err(e) => {
                eprintln!("unpack: lock {}: {e}", cfg.filter, e = redact(&e.to_string()));
                infra += 1;
                std::thread::sleep(Duration::from_secs(10).min(deadline.saturating_duration_since(Instant::now())));
                continue;
            }
        };
        let Some(job) = job else {
            let ev = if cfg.events_filter.is_empty() { &cfg.filter } else { &cfg.events_filter };
            match client.wait_events(ev, cursor.as_deref(), 55) {
                Ok(e) => cursor = e.next.or(cursor),
                Err(e) if e.error_id() == "events.gone" => cursor = None,
                Err(e @ Error::Auth { .. }) => {
                    eprintln!("unpack: events {ev}: {e}; stopping", e = redact(&e.to_string()));
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                Err(_) => std::thread::sleep(Duration::from_secs(10).min(deadline.saturating_duration_since(Instant::now()))),
            }
            continue;
        };
        let t = Instant::now();
        match run_one(client, cfg, work, &job, stop) {
            Outcome::Done => {
                done += 1;
                denials.ok();
                eprintln!("unpack: {} done {:.1}s", job.object, t.elapsed().as_secs_f64());
            }
            Outcome::Skipped(why) => eprintln!("unpack: {} left alone: {why}", job.object),
            Outcome::Failed(id) | Outcome::Retry(id) => {
                failed += 1;
                denials.ok();
                eprintln!("unpack: {} failed: {id}", job.object);
            }
            Outcome::Stop(m) => {
                eprintln!("unpack: {} stopping: {m}", job.object, m = redact(&m));
                stop.store(true, Ordering::Relaxed);
            }
            Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED) => {
                eprintln!("unpack: {} released: {m}; it comes again with the new content", job.object, m = redact(&m));
            }
            Outcome::Infra(m) if m.starts_with(RESTING) => {
                infra += 1;
                eprintln!("unpack: {} {m}", job.object, m = redact(&m));
            }
            Outcome::Infra(m) => {
                infra += 1;
                eprintln!("unpack: {} infra: {m}", job.object, m = redact(&m));
                if m.starts_with(crate::job::DENIED) && denials.denied(&job.object) {
                    eprintln!("unpack: rights refused on {} archives since the last success; stopping", i3cm_core_client::MAX_DENIED_IN_A_ROW);
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                let lasting = i3cm_core_client::is_lasting(&Error::Infra(m));
                std::thread::sleep(Duration::from_secs(if lasting { 60 } else { 10 }).min(deadline.saturating_duration_since(Instant::now())));
            }
        }
    }
    (done, failed, infra)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::{FailRoute, FailToken};
    use i3cm_core_client::mock::Mock;
    use std::io::Write;

    const ADD: &str = "POST /v1/modules/dms/ops/addParts";
    const FIN: &str = "POST /v1/modules/dms/ops/finishUnpack";
    const KFAIL: &str = "POST /v1/objects/arc/fail";
    const CONTENT: &str = "GET /v1/objects/arc/content";

    fn zip_of(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (n, d) in files {
            w.start_file(*n, zip::write::SimpleFileOptions::default()).unwrap();
            w.write_all(d).unwrap();
        }
        w.finish().unwrap().into_inner()
    }

    /// Sets bits or bytes of an entry's local and central header: `local`
    /// and `central` are offsets into each, `f` changes the byte there.
    fn patch(mut z: Vec<u8>, name: &str, local: usize, central: usize, f: impl Fn(&mut u8)) -> Vec<u8> {
        let n = name.as_bytes();
        for i in 0..z.len().saturating_sub(46) {
            if z[i..].starts_with(b"PK\x03\x04") && z[i + 30..].starts_with(n) {
                f(&mut z[i + local]);
            }
            if z[i..].starts_with(b"PK\x01\x02") && z[i + 46..].starts_with(n) {
                f(&mut z[i + central]);
            }
        }
        z
    }

    fn sha_hex(b: &[u8]) -> String {
        i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(b))
    }

    fn archive_body(content: &[u8], media_type: &str) -> String {
        let h = sha_hex(content);
        format!(r#"{{"id":"arc","content":{{"size":{},"mediaType":"{media_type}","sha256":"{h}"}},"types":[{{"type":"dms:Document"}},{{"type":"{PENDING}"}}],"parts":[{{"type":"dms:Document","attributes":{{}}}},{{"type":"{PENDING}","attributes":{{"sha256":"{h}"}}}}]}}"#, content.len())
    }

    fn setup(content: &[u8]) -> (Mock, Client, PartConfig, std::path::PathBuf) {
        let m = crate::job::test_mock();
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        let mut cfg = PartConfig::new(FILTER);
        cfg.extractor = Extractor::InProcess;
        cfg.batch = 2;
        cfg.fail.fail_route = Some(Arc::new(FailRoute { base: m.base(), token: FailToken::Fixed("t".into()), idempotent: false }));
        m.answer("GET /v1/objects/arc", 200, &archive_body(content, "application/zip"), false);
        m.answer_bytes(CONTENT, 200, content);
        m.answer(FIN, 200, r#"{"id":"arc","parts":3,"bytes":3}"#, false);
        m.answer(KFAIL, 200, &kernel_answer(true), false);
        m.answer("DELETE /v1/locks/lk", 200, "{}", false);
        let work = std::env::temp_dir().join(format!("i3cm-unpack-part-{}-{}", std::process::id(), m.base().rsplit(':').next().unwrap()));
        std::fs::create_dir_all(&work).unwrap();
        (m, c, cfg, work)
    }

    fn kernel_answer(failed: bool) -> String {
        json!({"attempts": 1, "retries": 3, "failed": failed, "counted": true}).to_string()
    }

    fn go(c: &Client, cfg: &PartConfig, work: &Path) -> Outcome {
        run_one(c, cfg, work, &grant(), &AtomicBool::new(false))
    }

    fn grant() -> Granted {
        Granted { object: "arc".into(), lock: "lk".into(), expires_at: String::new() }
    }

    /// The kernel's message carries fixed texts and counts only.
    fn no_names(k: &Value) {
        let msg = k["message"].as_str().unwrap();
        for n in [".txt", "secret", ".zip", "mimetype", "Content_Types"] {
            assert!(!msg.contains(n), "{n} in {msg}");
        }
    }

    fn json_bodies(m: &Mock, route: &str) -> Vec<Value> {
        m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    fn uploads(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("POST /upload/")).count()
    }

    fn released(m: &Mock) -> bool {
        m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk "))
    }

    fn is_query(p: &Value) -> bool {
        p.get("ticket").is_none()
    }

    /// Answers of the parts op in order: a query whose files are all
    /// missing, an upload that stores them.
    fn missing_then_stored(m: &Mock, names: &[&str], first_id: usize) {
        let q: Vec<Value> = names.iter().map(|n| json!({"path": n, "needsUpload": true})).collect();
        let u: Vec<Value> = names.iter().enumerate().map(|(i, n)| json!({"path": n, "id": format!("p{}", first_id + i)})).collect();
        m.queue(ADD, 200, &json!({ "parts": q }).to_string());
        m.queue(ADD, 200, &json!({ "parts": u }).to_string());
    }

    #[test]
    fn ok_queries_first_uploads_what_is_missing_then_finishes() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        missing_then_stored(&m, &["c.txt"], 3);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds.len(), 4);
        let hash = format!("sha256:{}", sha_hex(&z));
        for (i, b) in adds.iter().enumerate() {
            assert_eq!(b["contentHash"], hash.as_str());
            assert_eq!(b["id"], "arc");
            let parts = b["parts"].as_array().unwrap();
            // query, upload, query, upload
            assert_eq!(parts.iter().all(is_query), i % 2 == 0, "{b}");
            assert!(parts.iter().all(|p| p["sha256"].as_str().is_some_and(|h| h.len() == 64)));
        }
        assert_eq!(uploads(&m), 3);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 1);
        assert_eq!((fin[0]["outcome"].as_str(), fin[0]["contentHash"].as_str(), fin[0]["total"].as_u64()), (Some("ok"), Some(hash.as_str()), Some(3)));
        let md = fin[0]["md"].as_str().unwrap();
        assert!(md.contains("`p1`") && md.contains("`p3`"), "{md}");
        assert!(fin[0].get("note").is_none() && fin[0].get("notes").is_none());
        assert!(!String::from_utf8_lossy(&m.bodies(FIN)[0]).contains("tk_"));
        assert!(m.bodies(KFAIL).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_archive_without_files_finishes_empty_with_its_links_as_notes() {
        let z = zip_of(&[]);
        let (m, c, cfg, work) = setup(&z);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(ADD).is_empty());
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin[0]["outcome"], "empty");
        assert!(fin[0].get("md").is_none());
        let _ = std::fs::remove_dir_all(&work);
        // a tar of a link only
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(tar::EntryType::Symlink);
        h.set_size(0);
        h.set_path("l").unwrap();
        h.set_link_name("/etc/passwd").unwrap();
        h.set_cksum();
        b.append(&h, &[][..]).unwrap();
        let t = b.into_inner().unwrap();
        let (m, c, cfg, work) = setup(&t);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(ADD).is_empty());
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin[0]["outcome"], "empty");
        assert_eq!(fin[0]["notes"], json!([{"code": "link.skipped", "path": "l"}]));
        let _ = std::fs::remove_dir_all(&work);
    }

    /// A package that cannot be unpacked: a final failure to the kernel,
    /// before any call to dms, and nothing uploaded.
    fn fails_final(z: &[u8], code: &str, cfg_of: impl Fn(&mut PartConfig)) -> Value {
        let (m, c, mut cfg, work) = setup(z);
        cfg_of(&mut cfg);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed(code.into()));
        assert!(m.bodies(ADD).is_empty(), "{code}: nothing stored");
        assert!(m.bodies(FIN).is_empty());
        assert_eq!(uploads(&m), 0);
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k.len(), 1);
        assert_eq!((k[0]["type"].as_str(), k[0]["final"].as_bool(), k[0]["tool"].as_str()), (Some(PENDING), Some(true), Some(TOOL)));
        assert!(k[0]["message"].as_str().unwrap().starts_with(&format!("{code}: ")), "{}", k[0]);
        no_names(&k[0]);
        let log = m.log();
        let at = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap_or_else(|| panic!("{p}: {log:?}"));
        assert!(at(KFAIL) < at("DELETE /v1/locks/lk "), "reported under the lock");
        let _ = std::fs::remove_dir_all(&work);
        k[0].clone()
    }

    #[test]
    fn encrypted_unknown_method_damaged_or_too_large_fail_final_without_parts() {
        let two = || zip_of(&[("secret-name.txt", b"secret"), ("open.txt", b"open data here")]);
        // one entry encrypted: the whole package fails; the name only in the log
        let k = fails_final(&patch(two(), "secret-name.txt", 6, 8, |b| *b |= 1), "archive.encrypted", |_| {});
        assert!(!k["message"].as_str().unwrap().contains("secret-name"), "{k}");
        assert!(k["log"].as_str().unwrap().contains("secret-name.txt"), "{k}");
        // a compression method this unpacker does not read (12: bzip2)
        fails_final(&patch(two(), "secret-name.txt", 8, 10, |b| *b = 12), "archive.unknown_method", |_| {});
        // a damaged entry (its checksum does not match)
        fails_final(&patch(two(), "open.txt", 14, 16, |b| *b ^= 0xff), "archive.damaged", |_| {});
        // a damaged archive
        let z = two();
        fails_final(&z[..z.len() / 2], "archive.damaged", |_| {});
        // a format not read, and a document in archive form
        fails_final(b"Rar!\x1a\x07\x01\0", "archive.unsupported", |_| {});
        // more files than the operator allows
        let k = fails_final(&two(), "archive.too_large", |c| c.limits.files = 1);
        let msg = k["message"].as_str().unwrap();
        assert_eq!(msg, "archive.too_large: too large for this unpacker: more than 1 file");
    }

    #[test]
    fn the_operators_disk_limit_counts_the_bytes_downloaded_not_the_size_named() {
        let z = zip_of(&[("a.txt", b"a")]);
        let k = fails_final(&z, "archive.too_large", |c| c.limits.disk = 10);
        assert!(k["message"].as_str().unwrap().contains("too large for this unpacker"));
        // the size the object names is smaller than what comes: the download stops at the limit
        let (m, c, mut cfg, work) = setup(&z);
        cfg.limits.disk = 10;
        m.answer("GET /v1/objects/arc", 200, &archive_body(&z, "application/zip").replacen(&format!("\"size\":{}", z.len()), "\"size\":1", 1), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("archive.too_large".into()));
        let _ = std::fs::remove_dir_all(&work);
        // the size named is far larger than what comes: unpacked
        let (m, c, mut cfg, work) = setup(&z);
        cfg.limits.disk = 1 << 20;
        m.answer("GET /v1/objects/arc", 200, &archive_body(&z, "application/zip").replacen(&format!("\"size\":{}", z.len()), "\"size\":1099511627776", 1), false);
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let _ = std::fs::remove_dir_all(&work);
        // unpacked larger than the disk allows after the archive
        let big = zip_of(&[("a.txt", &[b'x'; 4096])]);
        fails_final(&big, "archive.too_large", |c| c.limits.disk = big.len() as u64 + 100);
        // one file larger than the operator allows
        let k = fails_final(&big, "archive.too_large", |c| c.limits.max_entry = 1000);
        assert_eq!(k["message"], "archive.too_large: too large for this unpacker: a file is larger than 1000 bytes (one file at most)");
    }

    #[test]
    fn the_limits_per_package_reach_the_reading() {
        let l = PackageLimits { disk: 50 << 30, files: 7, max_entry: 20 << 30, group_bytes: 1 << 30, memory: 1 << 30, cpu: Duration::from_secs(90) };
        let e = l.extraction(10 << 30);
        assert_eq!((e.max_entries, e.max_total, e.max_entry, e.max_headers, e.documents_as_archives), (7, 40 << 30, UPLOAD_LIMIT, 10_000, true));
        assert_eq!(PackageLimits { disk: 1 << 30, ..l }.extraction(1 << 20).max_entry, (1 << 30) - (1 << 20));
        assert_eq!(PackageLimits { max_entry: 8 << 30, ..l }.extraction(0).max_entry, 8 << 30);
        assert!(matches!(l.extractor(), Extractor::Child { cpu, memory, precise: true } if cpu == Duration::from_secs(90) && memory == 1 << 30));
        let d = PackageLimits::default();
        assert_eq!((d.disk, d.files, d.max_entry, d.group_bytes), (50 << 30, 100_000, 8 << 30, 2 << 30));
        assert!(crate::container::report_cap(&d.extraction(0)) > 64 << 20);
        // the child's abort on its address space, as Rust prints it
        assert!(crate::container::out_of_memory("memory allocation of 4294967296 bytes failed\n"));
        assert!(!crate::container::out_of_memory("thread 'main' panicked"));
    }

    #[test]
    fn the_message_names_only_the_limit_exceeded() {
        let lim = PackageLimits { disk: 10 << 30, files: 3000, ..PackageLimits::default() };
        let msg = |note: &str| {
            let r = Report::skipped("zip", "archive.limit", note);
            exceeded(&r, &r.package_failure().unwrap(), &lim, 1 << 30)
        };
        assert_eq!(msg("too many files; 3000 files taken out"), "too large for this unpacker: more than 3000 files");
        assert_eq!(msg("too many entries; 10 files taken out"), "too large for this unpacker: more than 12000 entries (files, folders and links)");
        assert_eq!(msg("too many bytes; 2 files taken out"), "too large for this unpacker: more than 9216 MiB unpacked (the disk limit of 10240 MiB less the archive)");
        assert_eq!(msg("the extraction ran out of CPU time"), format!("too large for this unpacker: the reading needs more than {} s of CPU time", lim.cpu.as_secs()));
        assert_eq!(msg("an entry exceeded the file size limit"), "too large for this unpacker: a file is larger than 8192 MiB (one file at most)");
        assert_eq!(msg("something else"), "too large for this unpacker: a limit of the package was reached");
    }

    #[test]
    fn too_deep_from_the_parts_op_is_final() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 422, r#"{"error_id":"dms.too_deep","description":"deeper than four levels"}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("dms.too_deep".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], true);
        assert!(m.bodies(FIN).is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_passing_error_after_the_first_parts_op_fails_without_final() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        m.answer(ADD, 503, r#"{"error_id":"core.unavailable"}"#, false);
        let o = go(&c, &cfg, &work);
        assert_eq!(o, Outcome::Retry("unpack.interrupted".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k.len(), k[0]["final"].as_bool()), (1, Some(false)));
        assert!(m.bodies(FIN).is_empty(), "no finish");
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
        // before any call to dms (the download breaks): the lock goes back, nothing reported
        let (m, c, cfg, work) = setup(&z);
        m.answer_bytes(CONTENT, 503, b"{\"error_id\":\"core.unavailable\"}");
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(_)));
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(ADD).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_retry_uploads_only_what_the_query_misses_and_never_a_kept_part() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        // the earlier attempt stored a.txt and b.txt
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","id":"p1","kept":true},{"path":"b.txt","id":"p2","kept":true}]}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"c.txt","needsUpload":true}]}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"c.txt","id":"p3"}]}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(uploads(&m), 1, "only c.txt");
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds.len(), 3);
        let uploaded: Vec<&str> = adds.iter().flat_map(|b| b["parts"].as_array().unwrap().iter()).filter(|p| !is_query(p)).filter_map(|p| p["path"].as_str()).collect();
        assert_eq!(uploaded, ["c.txt"], "a kept part is never uploaded again (no dms.duplicate_part)");
        let md = json_bodies(&m, FIN)[0]["md"].as_str().unwrap().to_string();
        assert!(md.contains("`p1`") && md.contains("`p2`") && md.contains("`p3`"), "{md}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_inner_archive_is_a_part_like_any_file() {
        let inner = zip_of(&[("deep.txt", b"deep")]);
        let z = zip_of(&[("inner.zip", &inner), ("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["inner.zip", "a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        let up: Vec<&Value> = adds[1]["parts"].as_array().unwrap().iter().collect();
        let inner_part = up.iter().find(|p| p["path"] == "inner.zip").unwrap();
        assert_eq!(inner_part["mediaType"], "application/zip");
        assert_eq!(inner_part["sha256"], sha_hex(&inner).as_str());
        assert!(!adds.iter().any(|b| b.to_string().contains("deep.txt")), "its files are its own unpacking");
        assert_eq!(uploads(&m), 2);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn new_content_releases_without_a_report() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 409, r#"{"error_id":"dms.content_changed"}"#, false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(CONTENT_CHANGED)), "{o:?}");
        assert!(m.bodies(KFAIL).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
        // the work type still on the earlier content: no download either
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/arc", 200, &archive_body(&z, "application/zip").replacen(&sha_hex(&z), &"0".repeat(64), 1), false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(CONTENT_CHANGED)), "{o:?}");
        assert!(!m.log().iter().any(|l| l.starts_with(CONTENT)));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn closed_gone_or_without_work_ends_at_once() {
        let z = zip_of(&[("a.txt", b"a")]);
        // no work type: nothing sent
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{{"size":1,"sha256":"{}"}},"parts":[]}}"#, sha_hex(&z)), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(ADD).is_empty() && m.bodies(KFAIL).is_empty());
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Closed));
        let _ = std::fs::remove_dir_all(&work);
        for answer in [r#"{"id":"arc","done":"document_gone"}"#, r#"{"id":"arc","done":"no_content"}"#] {
            let (m, c, cfg, work) = setup(&z);
            m.answer(ADD, 200, answer, false);
            assert_eq!(go(&c, &cfg, &work), Outcome::Done);
            assert!(m.bodies(FIN).is_empty() && m.bodies(KFAIL).is_empty());
            assert!(released(&m));
            let _ = std::fs::remove_dir_all(&work);
        }
        for id in ["dms.unpack_closed", "dms.failure_open"] {
            let (m, c, cfg, work) = setup(&z);
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(FIN, 409, &format!(r#"{{"error_id":"{id}"}}"#), false);
            assert_eq!(go(&c, &cfg, &work), Outcome::Done, "{id}");
            assert!(m.bodies(KFAIL).is_empty());
            assert!(released(&m));
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn parts_more_repeats_the_finish_and_a_refused_table_of_contents_goes_once_more_without() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","partsDeleted":50,"partsMore":true}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(m.bodies(FIN).len(), 2);
        let _ = std::fs::remove_dir_all(&work);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 422, r#"{"error_id":"dms.unpack_payload","description":"md too long"}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 2);
        assert!(fin[0].get("md").is_some() && fin[1].get("md").is_none());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn rights_refused_on_the_parts_op_stop_the_drone() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 403, r#"{"error_id":"rights.denied"}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Stop(_)));
        assert!(m.bodies(KFAIL).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn documents_in_zip_form_are_unpacked_like_any_zip() {
        let z = zip_of(&[("[Content_Types].xml", b"<T/>"), ("_rels/.rels", b"<R/>")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["[Content_Types].xml", "_rels/.rels"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(uploads(&m), 2);
        let _ = std::fs::remove_dir_all(&work);
        let jar = zip_of(&[("META-INF/MANIFEST.MF", b"Manifest-Version: 1.0"), ("a.class", b"\xca\xfe")]);
        let (m, c, cfg, work) = setup(&jar);
        missing_then_stored(&m, &["META-INF/MANIFEST.MF", "a.class"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn lock_held_on_a_whole_above_is_not_counted_and_rests_until_it_expires() {
        let z = zip_of(&[("a.txt", b"a")]);
        let expires = chrono::DateTime::from_timestamp(unix_now() + 900, 0).unwrap().to_rfc3339();
        let held = json!({"error_id": "lock.held", "description": "a whole of this part is locked by someone else", "params": {"id": "outer", "holder": "x", "expires": expires}}).to_string();
        // on the query, and on the finish
        for on_finish in [false, true] {
            let (m, c, cfg, work) = setup(&z);
            if on_finish {
                missing_then_stored(&m, &["a.txt"], 1);
                m.answer(FIN, 409, &held, false);
            } else {
                m.answer(ADD, 409, &held, false);
            }
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(RESTING)), "{o:?}");
            assert!(m.bodies(KFAIL).is_empty(), "not reported");
            assert!(released(&m));
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::LockHeld));
            let left = cfg.skip.rest_left(&["arc".to_string()]).unwrap();
            assert!((800..=900).contains(&left), "{left}");
            let _ = std::fs::remove_dir_all(&work);
        }
        // a lock that expires sooner than the list's ten minutes: the rest follows it
        let soon = chrono::DateTime::from_timestamp(unix_now() + 120, 0).unwrap().to_rfc3339();
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 409, &json!({"error_id": "lock.held", "params": {"expires": soon}}).to_string(), false);
        go(&c, &cfg, &work);
        let left = cfg.skip.rest_left(&["arc".to_string()]).unwrap();
        assert!((60..=120).contains(&left), "{left}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_staging_space_full_three_times_in_a_row_is_reported_without_final() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.answer(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#, false);
        m.answer("POST /upload/t1", 409, r#"{"error_id":"upload.staging_full"}"#, false);
        let g = Granted { object: "stg".into(), lock: "lk".into(), expires_at: String::new() };
        m.answer("GET /v1/objects/stg", 200, &archive_body(&z, "application/zip").replacen("\"arc\"", "\"stg\"", 1), false);
        m.answer_bytes("GET /v1/objects/stg/content", 200, &z);
        m.answer("POST /v1/objects/stg/fail", 200, &kernel_answer(false), false);
        for _ in 0..2 {
            let o = run_one(&c, &cfg, &work, &g, &AtomicBool::new(false));
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(RESTING)), "{o:?}");
        }
        assert!(m.bodies("POST /v1/objects/stg/fail").is_empty());
        assert_eq!(run_one(&c, &cfg, &work, &g, &AtomicBool::new(false)), Outcome::Retry("upload.staging_full".into()));
        let k = json_bodies(&m, "POST /v1/objects/stg/fail");
        assert_eq!((k.len(), k[0]["final"].as_bool()), (1, Some(false)));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_lost_lock_reports_nothing() {
        let z = zip_of(&[("a.txt", b"a")]);
        // refused as expired on the parts op
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 409, r#"{"error_id":"lock.expired"}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(_)));
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(FIN).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        // lost on a refresh while uploading: no parts op after it
        let (m, c, mut cfg, work) = setup(&z);
        cfg.ttl = 2;
        m.answer("POST /v1/locks/lk/refresh", 409, r#"{"error_id":"lock.expired"}"#, false);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.before("POST /upload/t1", || std::thread::sleep(Duration::from_millis(2500)));
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(_)));
        assert_eq!(m.bodies(ADD).len(), 1, "only the query");
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(FIN).is_empty());
        assert!(!m.bodies("POST /v1/tickets/release").is_empty(), "the ticket goes back");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_stop_between_groups_releases_the_lock() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        let stop = Arc::new(AtomicBool::new(false));
        let s2 = stop.clone();
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        // the stop comes with the uploads: the parts op is not sent
        m.before("POST /upload/t1", move || s2.store(true, Ordering::Relaxed));
        let o = run_one(&c, &cfg, &work, &grant(), &stop);
        assert!(matches!(o, Outcome::Infra(_)), "{o:?}");
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(FIN).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_full_staging_space_mid_group_releases_the_tickets_and_rests() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /upload/t1", 200, &json!({"sha256": sha_hex(b"a"), "size": 1, "ticket": "tk_a"}).to_string());
        m.queue("POST /upload/t1", 409, r#"{"error_id":"upload.staging_full"}"#);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(RESTING)), "{o:?}");
        assert!(m.bodies(KFAIL).is_empty(), "not counted");
        let rel = json_bodies(&m, "POST /v1/tickets/release");
        assert_eq!(rel, [json!({"ticket": "tk_a"})]);
        assert_eq!(m.bodies(ADD).len(), 1, "no parts op");
        let left = cfg.skip.rest_left(&["arc".to_string()]).unwrap();
        assert!(left > 1700, "{left}");
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
        // another upload error: tickets back, counted without final
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /upload/t1", 200, &json!({"sha256": sha_hex(b"a"), "size": 1, "ticket": "tk_a"}).to_string());
        m.queue("POST /upload/t1", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /upload/t1", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /upload/t1", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /upload/t1", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /upload/t1", 503, r#"{"error_id":"server.busy"}"#);
        m.answer("POST /upload/t1", 503, r#"{"error_id":"server.busy"}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("unpack.interrupted".into()));
        assert_eq!(json_bodies(&m, "POST /v1/tickets/release"), [json!({"ticket": "tk_a"})]);
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], false);
        no_names(&k[0]);
        let _ = std::fs::remove_dir_all(&work);
        // a file the core refuses as too large: final
        let (m, c, cfg, work) = setup(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /upload/t1", 413, r#"{"error_id":"upload.too_large"}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("archive.too_large".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], true);
        no_names(&k[0]);
        assert!(k[0]["log"].as_str().unwrap().contains("a.txt"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn groups_are_cut_by_count_and_by_bytes() {
        let z = zip_of(&[("a.txt", &[b'a'; 600]), ("b.txt", &[b'b'; 600]), ("c.txt", b"c"), ("d.txt", &[b'd'; 2000])]);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 50;
        cfg.limits.group_bytes = 1000;
        missing_then_stored(&m, &["a.txt"], 1);
        missing_then_stored(&m, &["b.txt", "c.txt"], 2);
        missing_then_stored(&m, &["d.txt"], 4);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        let sizes: Vec<usize> = adds.iter().map(|b| b["parts"].as_array().unwrap().len()).collect();
        assert_eq!(sizes, [1, 1, 2, 2, 1, 1], "a | b c | d (larger than the budget, alone)");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_duplicate_part_is_left_out_and_noted_in_the_finish() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        // in the query
        let (m, c, cfg, work) = setup(&z);
        m.queue(ADD, 409, r#"{"error_id":"dms.duplicate_part","params":{"existing":[{"path":"a.txt","id":"pa"}]}}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"b.txt","needsUpload":true}]}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"b.txt","id":"pb"}]}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds[1]["parts"].as_array().unwrap().len(), 1, "the rest only");
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin[0]["notes"], json!([{"code": "part.kept_other_bytes", "path": "a.txt", "id": "pa"}]));
        assert!(fin[0]["md"].as_str().unwrap().contains("`pa`"));
        let _ = std::fs::remove_dir_all(&work);
        // with the uploads: its ticket goes back, the rest goes again
        let (m, c, cfg, work) = setup(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue(ADD, 409, r#"{"error_id":"dms.duplicate_part","params":{"existing":[{"path":"b.txt","id":"pb"}]}}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","id":"pa"}]}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds.len(), 3);
        assert_eq!(adds[2]["parts"].as_array().unwrap().iter().map(|p| p["path"].as_str().unwrap()).collect::<Vec<_>>(), ["a.txt"]);
        assert_eq!(m.bodies("POST /v1/tickets/release").len(), 1);
        let fin = json_bodies(&m, FIN);
        assert!(fin[0].get("notes").is_none(), "only a query's conflict is noted");
        assert!(fin[0]["md"].as_str().unwrap().contains("`pb`"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn container_chain_is_final() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 422, r#"{"error_id":"dms.container_chain"}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("dms.container_chain".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], true);
        no_names(&k[0]);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn nesting_limit_is_final() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 422, r#"{"error_id":"dms.nesting_limit","params":{"max":32}}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("dms.nesting_limit".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], true);
        assert!(k[0]["message"].as_str().unwrap().contains("dms.nesting_limit"), "{}", k[0]);
        no_names(&k[0]);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_kernels_answers_to_a_failure() {
        let z = zip_of(&[("a.txt", b"a")]);
        let busy = r#"{"error_id":"core.unavailable"}"#;
        // not counted: a retry all the same
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &json!({"attempts": 1, "retries": 3, "failed": false, "counted": false}).to_string(), false);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(FIN, 503, busy, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("unpack.interrupted".into()));
        let _ = std::fs::remove_dir_all(&work);
        // the outcome unknown: sent once, the archive rests
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 504, "<html>gateway timeout</html>", false);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(FIN, 503, busy, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(_)));
        assert_eq!(m.bodies(KFAIL).len(), 1);
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Unavailable));
        let _ = std::fs::remove_dir_all(&work);
        // the work type gone after a finish whose answer was lost
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 409, r#"{"error_id":"failure.not_attached"}"#, false);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(FIN, 503, busy, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Skipped(_)));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::FailureRefused));
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_hash_mismatch_or_a_refused_read_fails_without_final() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.answer_bytes(CONTENT, 200, &zip_of(&[("other.txt", b"x")]));
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("archive.hash_mismatch".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k.len(), k[0]["final"].as_bool()), (1, Some(false)));
        assert!(m.bodies(ADD).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.answer_bytes(CONTENT, 410, br#"{"error_id":"content.purged"}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("unpack.read_refused".into()));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], false);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn work_without_content_finishes_once_and_takes_no_content_as_done() {
        let (m, c, cfg, work) = setup(b"x");
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","parts":[{{"type":"{PENDING}","attributes":{{"sha256":"{}"}}}}]}}"#, "a".repeat(64)), false);
        m.answer(FIN, 200, r#"{"id":"arc","done":"no_content"}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 1);
        assert_eq!(fin[0]["contentHash"], format!("sha256:{}", "a".repeat(64)));
        assert!(m.bodies(ADD).is_empty() && m.bodies(KFAIL).is_empty());
        assert!(!m.log().iter().any(|l| l.starts_with(CONTENT)));
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
        // a failure open: no no_content, the archive rests
        let (m, c, cfg, work) = setup(b"x");
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","parts":[{{"type":"{PENDING}","attributes":{{"sha256":"{}"}}}}]}}"#, "a".repeat(64)), false);
        m.answer(FIN, 409, r#"{"error_id":"dms.failure_open"}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Skipped(_)));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::FailureRefused));
        assert!(m.bodies(KFAIL).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        // an answer without done: not taken as closed
        let (m, c, cfg, work) = setup(b"x");
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","parts":[{{"type":"{PENDING}","attributes":{{"sha256":"{}"}}}}]}}"#, "a".repeat(64)), false);
        m.answer(FIN, 200, r#"{"id":"arc","parts":0}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Skipped(_)));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Unreadable));
        let _ = std::fs::remove_dir_all(&work);
        // content there but its hash malformed: no finish, a failure without final
        let (m, c, cfg, work) = setup(b"x");
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{{"size":1,"sha256":"xyz"}},"parts":[{{"type":"{PENDING}","attributes":{{"sha256":"{}"}}}}]}}"#, "a".repeat(64)), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("unpack.bad_work".into()));
        assert!(m.bodies(FIN).is_empty());
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], false);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn parts_more_on_the_parts_op_repeats_the_same_body() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 200, r#"{"partsDeleted":40,"partsMore":true}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds.len(), 3);
        assert_eq!(adds[1], adds[2]);
        let keys: Vec<String> = m.log().iter().filter(|l| l.starts_with(ADD)).map(|l| l.split(" idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_ne!(keys[1], keys[2]);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn zero_blocks_only_finish_empty_with_a_note() {
        for (name, data) in [("tar", vec![0u8; 10240]), ("tar.gz", {
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            gz.write_all(&[0u8; 10240]).unwrap();
            gz.finish().unwrap()
        })] {
            let (m, c, cfg, work) = setup(&data);
            assert_eq!(go(&c, &cfg, &work), Outcome::Done, "{name}");
            assert!(m.bodies(ADD).is_empty());
            let fin = json_bodies(&m, FIN);
            assert_eq!(fin[0]["outcome"], "empty", "{name}");
            assert_eq!(fin[0]["notes"], json!([{"code": "archive.zero_blocks"}]), "{name}");
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn more_links_than_notes_end_in_a_count() {
        let mut b = tar::Builder::new(Vec::new());
        for i in 0..130 {
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(tar::EntryType::Symlink);
            h.set_size(0);
            h.set_path(format!("l{i}")).unwrap();
            h.set_link_name("x").unwrap();
            h.set_cksum();
            b.append(&h, &[][..]).unwrap();
        }
        let t = b.into_inner().unwrap();
        let (m, c, cfg, work) = setup(&t);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        let notes = fin[0]["notes"].as_array().unwrap();
        assert_eq!(notes.len(), MAX_NOTES);
        assert_eq!(notes[MAX_NOTES - 1], json!({"code": "link.skipped.more", "count": 31}));
        assert!(notes[..MAX_NOTES - 1].iter().all(|n| n["code"] == "link.skipped"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_refusal_for_every_archive_after_parts_counts_this_one_then_stops() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(FIN, 400, r#"{"error_id":"dms.bad_params","description":"x"}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Stop(_)));
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k.len(), k[0]["final"].as_bool()), (1, Some(false)));
        assert!(k[0]["message"].as_str().unwrap().starts_with("dms.bad_params: "));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_machines_trouble_rests_longer_each_time_and_old_work_is_cleared() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/mach", 200, &archive_body(&z, "application/zip").replacen("\"arc\"", "\"mach\"", 1), false);
        // a work directory that is a file: nothing can be written
        let file = work.join("not-a-dir");
        std::fs::write(&file, b"x").unwrap();
        let g = Granted { object: "mach".into(), lock: "lk".into(), expires_at: String::new() };
        let mut lefts = Vec::new();
        for _ in 0..2 {
            let o = run_one(&c, &cfg, &file, &g, &AtomicBool::new(false));
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(RESTING)), "{o:?}");
            lefts.push(cfg.skip.rest_left(&["mach".to_string()]).unwrap());
        }
        assert!(lefts[0] >= 590 && lefts[1] >= 1190, "{lefts:?}");
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(ADD).is_empty());
        // what an earlier run left goes at the start
        let old = work.join("unpack-old");
        std::fs::create_dir_all(old.join("out")).unwrap();
        std::fs::create_dir_all(work.join("keep")).unwrap();
        clear_work(&work);
        assert!(!old.exists() && work.join("keep").exists());
        let _ = std::fs::remove_dir_all(&work);
    }

    // The transaction (D-11): the parts and the done op inside one
    // explicit transaction, rolled back on every other way out.

    const TX: &str = "aaaa-1111";
    const BEGIN: &str = "POST /v1/transactions";
    const TLOCK: &str = "POST /v1/transactions/aaaa-1111/locks";
    const TEND: &str = "POST /v1/transactions/aaaa-1111/end";
    const TBACK: &str = "POST /v1/transactions/aaaa-1111/rollback";

    fn setup_tx(content: &[u8]) -> (Mock, Client, PartConfig, std::path::PathBuf) {
        let (m, c, mut cfg, work) = setup(content);
        cfg.tx = Some(TxConfig::new(&work));
        let h = sha_hex(content);
        let body = format!(r#"{{"id":"arc","_version":7,"rooms":["room1"],"content":{{"size":{},"mediaType":"application/zip","sha256":"{h}"}},"types":[{{"type":"dms:Document"}},{{"type":"{PENDING}"}}],"parts":[{{"type":"dms:Document","attributes":{{}}}},{{"type":"{PENDING}","attributes":{{"sha256":"{h}"}}}}]}}"#, content.len());
        m.answer("GET /v1/objects/arc", 200, &body, false);
        m.answer(BEGIN, 200, &json!({"id": TX, "state": "open", "deadline": "2026-12-25T12:00:00Z"}).to_string(), false);
        m.answer(TLOCK, 200, &json!({"lock": "tx_aaaa1111", "mode": "write", "objects": ["arc"], "expires": "2026-12-25T12:00:00Z"}).to_string(), false);
        m.answer(TEND, 200, r#"{"txn": 12, "dry_run": false}"#, false);
        m.answer(TBACK, 200, &json!({"id": TX, "state": "rolledBack"}).to_string(), false);
        (m, c, cfg, work)
    }

    fn at(log: &[String], p: &str) -> usize {
        log.iter().position(|l| l.starts_with(p)).unwrap_or_else(|| panic!("{p}: {log:?}"))
    }

    fn memo_empty(work: &Path) -> bool {
        std::fs::read_dir(work.join("tx-open")).map(|d| d.count() == 0).unwrap_or(true)
    }

    #[test]
    fn in_a_transaction_the_parts_and_the_finish_join_it_and_its_end_makes_them_valid() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        missing_then_stored(&m, &["c.txt"], 3);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        // begun with the archive's version expected, locked: archive, then its rooms
        assert_eq!(json_bodies(&m, BEGIN), [json!({"ttl": unpack_tx::TTL, "expect": {"arc": 7}})]);
        assert_eq!(json_bodies(&m, TLOCK), [json!({"objects": ["arc"], "mode": "write"}), json!({"objects": ["room1"], "mode": "write"})]);
        let log = m.log();
        let ops: Vec<&String> = log.iter().filter(|l| l.starts_with("POST /v1/modules/dms/ops/")).collect();
        assert_eq!(ops.len(), 5);
        for l in &ops {
            assert!(l.contains(&format!("?transaction={TX} ")), "{l}");
            assert!(l.contains("lock=lk ") && l.contains("release= "), "the lock goes with each call, never released by one: {l}");
        }
        // the end after the finish, the lock released after the end; no rollback
        assert!(at(&log, "POST /v1/modules/dms/ops/finishUnpack") < at(&log, TEND));
        assert!(at(&log, TEND) < at(&log, "DELETE /v1/locks/lk "));
        assert!(m.bodies(TBACK).is_empty() && m.bodies(KFAIL).is_empty());
        assert!(m.bodies("POST /v1/tickets/release").is_empty(), "the end used the tickets");
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_refusal_inside_the_transaction_rolls_it_back_before_the_kernel_hears_of_it() {
        let z = zip_of(&[("a.txt", b"a")]);
        // final: the circle of archives
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 422, r#"{"error_id":"dms.container_chain"}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("dms.container_chain".into()));
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, KFAIL), "rolled back first: {log:?}");
        assert!(at(&log, KFAIL) < at(&log, "DELETE /v1/locks/lk "));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], true);
        assert!(m.bodies(TEND).is_empty() && m.bodies(FIN).is_empty());
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
        // passing: the answer of an upload lost; its ticket goes back after the rollback
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.answer(ADD, 503, r#"{"error_id":"server.busy"}"#, false);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("unpack.interrupted".into()));
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, "POST /v1/tickets/release"), "{log:?}");
        assert!(at(&log, TBACK) < at(&log, KFAIL));
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k[0]["final"].as_bool(), k[0]["message"].as_str().map(|s| s.starts_with("unpack.interrupted"))), (Some(false), Some(true)));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_refused_end_and_the_limits_of_the_transaction_count_an_attempt() {
        let z = zip_of(&[("a.txt", b"a")]);
        for (status, body, code) in [
            (409, r#"{"error_id":"tx.too_large","params":{"max":100000,"objects":100001}}"#, "archive.too_large"),
            (409, r#"{"error_id":"tx.expired"}"#, "unpack.timeout"),
            (409, r#"{"error_id":"dms.archive_earlier_parts"}"#, "dms.archive_earlier_parts"),
        ] {
            let (m, c, cfg, work) = setup_tx(&z);
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(TEND, status, body, false);
            m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"aborted"}}"#, false);
            m.answer(KFAIL, 200, &kernel_answer(false), false);
            assert_eq!(go(&c, &cfg, &work), Outcome::Retry(code.into()), "{body}");
            let k = json_bodies(&m, KFAIL);
            assert_eq!(k.len(), 1);
            assert_eq!(k[0]["final"], false, "{body}");
            assert!(k[0]["message"].as_str().unwrap().starts_with(&format!("{code}: ")), "{}", k[0]);
            let log = m.log();
            assert!(at(&log, TBACK) < at(&log, KFAIL));
            // the attached ticket is valid again after the abort: released
            assert_eq!(m.bodies("POST /v1/tickets/release").len(), 1, "{body}");
            assert!(memo_empty(&work));
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn someone_elses_lock_at_the_start_of_the_transaction_rolls_back_and_rests_uncounted() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(TLOCK, 409, r#"{"error_id":"lock.held","params":{"id":"arc","holder":"acc-9","mode":"write","expires":"2999-01-01T00:00:00Z"}}"#);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(m) if m.starts_with(RESTING)));
        assert!(m.bodies(KFAIL).is_empty(), "not counted");
        assert!(m.bodies(ADD).is_empty() && uploads(&m) == 0);
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, "DELETE /v1/locks/lk "));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::LockHeld));
        let _ = std::fs::remove_dir_all(&work);
        // a refused lock on the rooms other than lock.held: the archive alone
        let (m, c, cfg, work) = setup_tx(&z);
        m.answer("POST /v1/transactions/aaaa-1111/resume", 200, r#"{"state":"open"}"#, false);
        m.queue(TLOCK, 200, r#"{"lock":"tx_aaaa1111","mode":"write"}"#);
        m.queue(TLOCK, 404, r#"{"error_id":"object.not_found"}"#);
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(TBACK).is_empty());
        assert!(cfg.tx.as_ref().unwrap().rooms_refused.load(Ordering::Relaxed), "rooms are not locked again in this run");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_kept_part_with_other_bytes_starts_a_new_transaction_without_its_path() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(BEGIN, 200, &json!({"id": TX, "state": "open"}).to_string());
        m.queue(BEGIN, 200, &json!({"id": "bbbb-2222", "state": "open"}).to_string());
        m.answer("POST /v1/transactions/bbbb-2222/locks", 200, r#"{"lock":"tx_bbbb2222","mode":"write"}"#, false);
        m.answer("POST /v1/transactions/bbbb-2222/end", 200, r#"{"txn": 13}"#, false);
        m.queue(ADD, 409, r#"{"error_id":"dms.duplicate_part","params":{"existing":[{"path":"a.txt","id":"pa"}]}}"#);
        missing_then_stored(&m, &["b.txt"], 2);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(m.bodies(BEGIN).len(), 2, "a second transaction");
        assert_eq!(m.bodies(TBACK).len(), 1, "the first one rolled back");
        assert!(m.bodies(TEND).is_empty());
        assert_eq!(m.bodies("POST /v1/transactions/bbbb-2222/end").len(), 1, "the second one ended");
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds[1]["parts"].as_array().unwrap().iter().map(|p| p["path"].as_str().unwrap()).collect::<Vec<_>>(), ["b.txt"]);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 1);
        assert_eq!(fin[0]["notes"], json!([{"code": "part.kept_other_bytes", "path": "a.txt", "id": "pa"}]));
        assert!(fin[0]["md"].as_str().unwrap().contains("`pa`") && fin[0]["md"].as_str().unwrap().contains("`p2`"));
        // keys differ per transaction: no replay of the aborted one's answers
        let keys: Vec<String> = m.log().iter().filter(|l| l.starts_with("POST /v1/modules/dms/ops/addParts")).map(|l| l.split(" idem=").nth(1).unwrap_or("").split(' ').next().unwrap_or("").to_string()).collect();
        assert_eq!(keys.iter().collect::<std::collections::BTreeSet<_>>().len(), keys.len(), "{keys:?}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_stop_before_the_end_rolls_back_and_reports_nothing() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        let stop = Arc::new(AtomicBool::new(false));
        let s2 = stop.clone();
        // the stop comes while the finish is answered
        m.before(FIN, move || s2.store(true, Ordering::Relaxed));
        let o = run_one(&c, &cfg, &work, &grant(), &stop);
        assert!(matches!(o, Outcome::Infra(_)), "{o:?}");
        assert!(m.bodies(TEND).is_empty(), "nothing becomes valid");
        assert_eq!(m.bodies(TBACK).len(), 1);
        assert!(m.bodies(KFAIL).is_empty());
        assert!(released(&m));
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn tx_unsupported_stops_the_drone_after_reporting_the_attempt() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"tx.unsupported","params":{"detail":"hide"}}"#);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Stop(m) if m.contains("unpackTransaction off")));
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], false);
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, KFAIL));
        let _ = std::fs::remove_dir_all(&work);
    }
}
