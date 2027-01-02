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
//! of the failure; one whose outcome stays unknown (an end still running,
//! a rollback not answered) is not reported at all, the archive rests.
//! Every refusal inside the transaction aborts it there; the refusals a
//! new round avoids (`dms.duplicate_part` on a query, a kept part with
//! other bytes; the table of contents refused) start the transaction once
//! more without those paths, or without the table. The paths are noted in
//! the work directory for the next attempt; tickets a rollback made valid
//! again are used in the next round instead of a new upload. An archive
//! with more files than one transaction takes ([`unpack_tx::MAX_PARTS`],
//! dms contract 9.4) is unpacked without a transaction. So is the rest of
//! an attempt whose transaction the kernel discarded for a reason the path
//! without one does not meet ([`End::Fallback`]: a `module.timeout` of the
//! parts op, `object.referenced` at the end), once the rollback is
//! confirmed; an outcome not known never falls back. The fallback is noted
//! per archive and content, so later attempts skip the transaction.
//!
//! Without a transaction a `module.timeout` of the parts op sends the group
//! again in two halves, down to one file (dms contract: retry with a
//! smaller group), with the tickets already uploaded.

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
    /// The files of an archive taken at most, as set (`--unpack-max-parts`):
    /// more is a final `archive.too_large` before anything is sent.
    pub max_parts: Option<usize>,
    /// The version of dms: its default limit applies without one set (none
    /// without either), and its hard limit to the last finish always.
    pub dms: Option<Arc<crate::dms_version::Watch>>,
    /// Gone answers in a row.
    pub gone: Arc<crate::job::GoneStreak>,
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
            max_parts: None,
            dms: None,
            gone: Default::default(),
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
    /// dms's contract: the `message` is one of its fixed codes only; the
    /// description (and the id of a refusal) goes to `log`.
    fn kernel_message(&self, f: &Fail) -> Option<String> {
        Some(kernel_code(&f.error_id).to_string())
    }
}

/// The fixed codes of dms's contract for the `message` of the kernel's
/// failure report of an unpacking (section 9.2; `unpack.not_an_archive` and
/// `unpack.unexpected_answer` are accepted now and listed in the contract
/// from dms 0.8.0-alpha.8).
const KERNEL_CODES: &[&str] = &[
    "archive.too_large",
    "archive.encrypted",
    "archive.unknown_method",
    "archive.damaged",
    "archive.unsupported",
    "archive.hash_mismatch",
    "unpack.crashed",
    "unpack.killed",
    "unpack.timeout",
    "unpack.read_refused",
    "unpack.bad_work",
    "unpack.interrupted",
    "unpack.not_an_archive",
    "unpack.unexpected_answer",
    "upload.staging_full",
    "dms.too_deep",
    "dms.container_chain",
    "dms.nesting_limit",
];

/// The code a failure goes to the kernel with: a fixed code as it is; a
/// file larger than the kernel takes is `archive.too_large`; any other id
/// (a refusal after parts were sent, or before a stop) is
/// `unpack.interrupted`, its id in the log.
fn kernel_code(id: &str) -> &str {
    match id {
        i if KERNEL_CODES.contains(&i) => i,
        "upload.too_large" => "archive.too_large",
        _ => "unpack.interrupted",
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
    /// `lock.held` from a call to dms: as [`End::Rest`] for
    /// [`Reason::LockHeld`], with the holder the kernel names.
    Held(String, u64, String),
    /// A write refused for lack of rights on this archive only (it may lie
    /// in a room the drone may not write): nothing reported, the lock goes
    /// back, it rests a short while in memory; many archives in a row stop
    /// the drone.
    Denied(String),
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
    /// transaction avoids (`dms.duplicate_part` on a query, the table of
    /// contents refused).
    Redo(String),
    /// Inside a transaction: whether it became valid is not known (its end
    /// still running, the rollback not answered). Nothing is reported, the
    /// lock goes back, the archive rests this long; the transaction stays
    /// noted for the next start.
    Undecided(String, u64),
    /// Inside a transaction: the kernel discarded it for a reason the path
    /// without a transaction does not meet (`module.timeout` of the parts
    /// op, `object.referenced` at the end). Once it is rolled back, the
    /// same attempt goes on without a transaction. The reason
    /// (`module.timeout`, `object.referenced`), and a line for the log.
    Fallback(&'static str, String),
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
}

/// The rest after `tx.too_many` (the account's open transactions).
const TX_BUSY_REST: u64 = 300;

/// Transactions of one attempt at most: each new one leaves out what
/// the last one learnt (a path dms keeps with other bytes, the table of
/// contents). The paths learnt are kept for the next attempt as well.
const TX_ROUNDS: usize = 5;


/// A read of the archive or its content refused: gone (404 of the
/// archive) is settled; any other refusal is a failure without `final`.
fn read_refused(e: Error, what: &str, gone_ok: bool, id: &str) -> End {
    match e {
        // naming the archive: counted towards the stop at MAX_GONE_IN_A_ROW
        // (an account that sees nothing); the rest the same
        ref e @ Error::Refused { status: 404, .. } if gone_ok && crate::job::gone_404(e, &[id]) => End::Settled(Outcome::Skipped(format!("{}{what}: object.not_found", crate::job::GONE)), format!("{what} gone or not readable"), Some(Reason::Gone)),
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
pub(crate) fn until_expires(params: &Value) -> u64 {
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
    // dms 0.7.0-alpha.10: a gone archive answers 404 object.not_found; done
    if crate::job::gone_404(&e, &[id]) {
        return Err(End::Settled(Outcome::Skipped(format!("{}{op}: {eid}", crate::job::GONE)), format!("{op}: {eid}: the archive is gone (done)"), Some(Reason::Gone)));
    }
    Err(match eid.as_str() {
        // dms 0.7.0-alpha.11: more parts than its detach checks within the
        // kernel's 10 s; every repeat fails the same way
        LAST_TIMEOUT => package("archive.too_large", format!("{op}: module.timeout on the last call: more parts than dms takes in one archive"), &[], &[]),
        CONTENT_CHANGED => End::ContentChanged(format!("{CONTENT_CHANGED}: {op}")),
        // a protected room, by its id whatever the status (400 or 403)
        crate::job::PROTECTED => End::Step(Step::Infra(crate::job::protected_line(op, &e))),
        "dms.unpack_closed" | "dms.failure_open" => End::Settled(Outcome::Done, format!("{op}: {eid}"), Some(Reason::Closed)),
        // final: only new content changes it, and new content resets the work
        "dms.not_an_archive" => package("unpack.not_an_archive", "dms refuses the content as no archive", &[], &[format!("{op}: {eid}")]),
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
            let holder = params["holder"].as_str().unwrap_or("").chars().take(64).collect::<String>();
            End::Held(holder, until_expires(&params), format!("{op}: lock.held"))
        }
        l if LOCK_LOST.contains(&l) => End::Lost(format!("{op}: {eid}")),
        // Inside a transaction (kernel 0.13.0-alpha.2): it is aborted.
        "tx.expired" => End::Passing(Fail { hint: Some(format!("{op}: {eid}")), ..fail("unpack.timeout", "the transaction ran past its deadline (the tenant's limit)") }),
        "tx.too_large" => package("archive.too_large", "the archive needs more objects than one transaction of the tenant takes", &[], &[format!("{op}: {eid}: {}", redact(&e.to_string()))]),
        "tx.not_open" | "tx.not_found" => End::Passing(Fail { hint: Some(format!("{op}: {}", redact(&e.to_string()))), ..fail("unpack.interrupted", "the transaction ended under the drone") }),
        // What dms writes cannot be written in a transaction: so for every archive.
        "tx.unsupported" => End::Halt("unpack.interrupted".into(), format!("{op}: tx.unsupported ({}): the unpacking cannot run in a transaction of this kernel; set unpackTransaction off", redact(&e.to_string()))),
        "dms.bad_params" | "dms.unpack_outcome" | "dms.unpack_payload" | "dms.md_inline_image" => End::Halt(eid.clone(), format!("{op}: {eid}: {}", redact(&e.to_string()))),
        _ if i3cm_core_client::is_denied(&e) && !matches!(e, Error::Infra(_)) => End::Denied(format!("{op} refused ({eid}): the account lacks write on {PENDING} or derive on this archive (profile dms:unpacker)")),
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
    /// Tickets the transaction holds (attached by a parts op inside it, or
    /// sent with a call whose answer was lost: `true`), by entry: a
    /// rollback makes them valid again.
    held: Vec<(usize, Up, bool)>,
    /// Valid tickets by entry, for the next round of the transaction (no
    /// upload again); released when the attempt ends.
    spare: BTreeMap<usize, Up>,
    /// Paths a query answered with `dms.duplicate_part` inside a
    /// transaction (which that aborted), with the part dms keeps: left out
    /// of the next round and the next attempt.
    kept_ids: BTreeMap<String, String>,
    /// The done op without the table of contents (dms refused it inside
    /// a transaction).
    no_md: bool,
    /// Without a transaction, after a `module.timeout`: the files per group
    /// at most (the size that went through), until [`STEP_UP`] groups in a
    /// row go through, then twice that, never above `--batch`.
    cap: Option<usize>,
    /// The smallest group that timed out in this attempt: the cap is never
    /// raised to it.
    failed_at: Option<usize>,
    /// Groups through in a row since the cap was set or raised.
    oks: u32,
    /// `module.timeout`s of the parts op in this attempt.
    timeouts: u32,
    /// Inside a transaction: a refused `next` of the finish started a new
    /// round in this attempt (at most one).
    next_redone: bool,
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

/// Tickets given back at the same time (one call each).
const RELEASE_THREADS: usize = 4;

/// Gives tickets no op took back to the core, so they stop counting
/// against the account's staging space.
fn release_tickets<'u>(client: &Client, why: &str, ups: impl Iterator<Item = &'u Up>) {
    // the core releases one ticket per call: a few calls at a time
    let ups: Vec<&Up> = ups.collect();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let counts = std::sync::Mutex::new((0u64, 0u64, 0u64, 0u64));
    std::thread::scope(|sc| {
        for _ in 0..RELEASE_THREADS.min(ups.len()) {
            sc.spawn(|| {
                while let Some(u) = ups.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let res = client.release_ticket(u.ticket.as_str());
                    let mut c = counts.lock().unwrap_or_else(|p| p.into_inner());
                    match res {
                        Ok(true) => {
                            c.0 += 1;
                            c.1 += u.size;
                        }
                        // attached (a transaction that took it), released or expired
                        Ok(false) => c.2 += 1,
                        Err(_) => {
                            c.3 += 1;
                            i3cm_tickets::forgotten("unpack", why, u.size);
                        }
                    }
                }
            });
        }
    });
    let (n, bytes, gone, failed) = counts.into_inner().unwrap_or_else(|p| p.into_inner());
    if n > 0 || gone > 0 || failed > 0 {
        let mut tail = String::new();
        if gone > 0 {
            tail.push_str(&format!(", {gone} gone already (used or expired)"));
        }
        if failed > 0 {
            tail.push_str(&format!(", {failed} not released (they expire)"));
        }
        eprintln!("unpack: {n} tickets ({bytes} bytes) released ({why}){tail}");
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

/// The files of the first group of `files`: at most `batch` (1 to 50) and
/// `budget` bytes (a larger file goes alone); at least one.
fn first_group(r: &Report, files: &[usize], batch: usize, budget: u64) -> usize {
    let mut bytes = 0u64;
    for (k, &i) in files.iter().enumerate() {
        let size = r.entries[i].size;
        if k > 0 && (k >= batch.clamp(1, 50) || bytes.saturating_add(size) > budget) {
            return k;
        }
        bytes = bytes.saturating_add(size);
    }
    files.len()
}

/// Tickets no op took: inside a transaction kept for its next round (they
/// stay valid), else given back to the core.
fn unused(client: &Client, job: &mut Job, why: &str, ups: Vec<(usize, Up)>) {
    if job.tx.is_some() {
        job.spare.extend(ups);
    } else {
        release_tickets(client, why, ups.iter().map(|(_, u)| u));
    }
}

/// Inside a transaction, the answer of a call with tickets was lost (or
/// its key is still running): whether the transaction took the tickets is
/// not known, so they are not sent again; the entries are asked again.
fn lost_answer(job: &mut Job, id: &str, n: &str, why: &str, asking: &mut Vec<usize>, ups: &mut Vec<(usize, Up)>) {
    eprintln!("unpack: {id}: group {n}: the answer of the parts op was lost ({}); its {} entries asked again", redact(why), ups.len());
    *asking = ups.iter().map(|(i, _)| *i).collect();
    job.held.extend(std::mem::take(ups).into_iter().map(|(i, u)| (i, u, true)));
}

/// One group: the query, the uploads of what is missing, the parts op.
/// Fills `ids` with the parts there. Inside a transaction a ticket used
/// there belongs to it: after a lost answer of the parts op its entries
/// are asked again as a query (once), the tickets never sent again.
#[allow(clippy::too_many_arguments)]
fn send_group(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, out: &Path, group: &[usize], n: &str, ids: &mut BTreeMap<String, String>) -> Result<(), End> {
    let id = job.grant.object.clone();
    let lock = job.grant.lock.clone();
    let ns = n;
    // The query: which of these files does the archive have already?
    let mut asking: Vec<usize> = group.to_vec();
    for pass in 0..2 {
        let key = |job: &Job, what: &str, round: usize| {
            let rs = round.to_string();
            let mut k = vec![what, ns, rs.as_str()];
            if pass > 0 {
                k.push("again");
            }
            job.key(&k)
        };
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
            let res = op_more(client, &job.op(&cfg.parts_op), &body, &key(job, "ask", round), &lock, false, &id);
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
            let reply = refusal(&id, &cfg.parts_op, res).map_err(|e| fallback(job, &cfg.parts_op, e))?;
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
        // tickets a rolled-back transaction gave back go first
        let mut ups: Vec<(usize, Up)> = Vec::new();
        let mut fresh: Vec<usize> = Vec::new();
        for i in to_upload {
            match job.spare.remove(&i) {
                Some(u) => ups.push((i, u)),
                None => fresh.push(i),
            }
        }
        if !ups.is_empty() {
            eprintln!("unpack: {id}: group {n}: {} tickets uploaded before used again (a rolled-back transaction, a call that timed out)", ups.len());
        }
        match upload(client, r, out, &fresh) {
            Ok(u) => ups.extend(u),
            Err(e) => {
                unused(client, job, "another upload of the group failed", ups);
                return Err(e);
            }
        }
        for round in 0..3 {
            if ups.is_empty() {
                return Ok(());
            }
            if let Err(e) = job.go_on() {
                unused(client, job, "the work stopped before the parts op", ups);
                return Err(e);
            }
            let parts = ups.iter().map(|(i, u)| {
                let e = &r.entries[*i];
                json!({"ticket": u.ticket.as_str(), "mediaType": e.media_type, "path": e.name, "size": e.size, "sha256": e.sha256.as_deref().unwrap_or("").to_ascii_lowercase()})
            });
            let body = job.body(parts.collect());
            // inside a transaction a lost answer is not sent again: its
            // tickets belong to the transaction from their first use
            let res = crate::unpack::op_more_with(client, &job.op(&cfg.parts_op), &body, &key(job, "parts", round), &lock, false, &id, if job.tx.is_some() { 0 } else { 3 });
            // A refusal took no ticket (a busy answer neither, nor a `done`).
            let refused = matches!(&res, Err(e @ (Error::Refused { .. } | Error::Auth { .. })) if e.error_id() != "idempotency.in_progress") || matches!(&res, Err(e) if crate::unpack::not_run(e)) || done_mark(&res).is_some();
            // the same key still running: its outcome is not known, as after a lost answer
            let in_progress = matches!(&res, Err(e) if e.error_id() == "idempotency.in_progress");
            if let Some(params) = duplicate(&res) {
                // dms refused the whole call: the named paths are left out, the rest goes again
                let names: Vec<&str> = ups.iter().map(|(i, _)| r.entries[*i].name.as_str()).collect();
                let known = match duplicates(job, &params, ids, &names, &cfg.parts_op, false) {
                    Ok(k) => k,
                    Err(e) => {
                        unused(client, job, "dms.duplicate_part outside the group", ups);
                        return Err(e);
                    }
                };
                if job.tx.is_some() {
                    // the refusal took no ticket and aborted the transaction,
                    // and with it what this round stored: the next round
                    // stores it again, with these tickets
                    unused(client, job, "", ups);
                    return Err(End::Redo(format!("{}: dms.duplicate_part on an upload", cfg.parts_op)));
                }
                let (dup, rest): (Vec<_>, Vec<_>) = ups.into_iter().partition(|(i, _)| known.contains(&r.entries[*i].name));
                release_tickets(client, "dms.duplicate_part", dup.iter().map(|(_, u)| u));
                ups = rest;
                continue;
            }
            match refusal(&id, &cfg.parts_op, res).map_err(|e| fallback(job, &cfg.parts_op, e)) {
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
                    let (k, used): (Vec<_>, Vec<_>) = ups.into_iter().partition(|(i, _)| kept.contains(&r.entries[*i].name));
                    release_tickets(client, "the parts op kept the part of earlier content", k.iter().map(|(_, u)| u));
                    if job.tx.is_some() {
                        // held by the transaction until its end
                        job.held.extend(used.into_iter().map(|(i, u)| (i, u, false)));
                    }
                    if let Some(n) = reply.body["replaced"].as_u64().filter(|n| *n > 0) {
                        eprintln!("unpack: {id}: {n} parts of earlier content replaced");
                    }
                    return Ok(());
                }
                Err(e) if refused => {
                    if job.tx.is_none() && is_timeout(&e) {
                        // nothing was stored: the smaller groups use them
                        job.spare.extend(ups);
                    } else {
                        unused(client, job, "the parts op refused", ups);
                    }
                    return Err(e);
                }
                Err(End::Step(Step::Infra(m))) if job.tx.is_some() && pass == 0 && !crate::job::is_protected(&m) => {
                    lost_answer(job, &id, n, &m, &mut asking, &mut ups);
                    break;
                }
                Err(_) if in_progress && job.tx.is_some() && pass == 0 => {
                    lost_answer(job, &id, n, "idempotency.in_progress", &mut asking, &mut ups);
                    break;
                }
                Err(e) => {
                    if job.tx.is_some() {
                        // taken or not: the rollback gives them back
                        job.held.extend(ups.into_iter().map(|(i, u)| (i, u, true)));
                    }
                    return Err(e);
                }
            }
        }
        if asking.is_empty() {
            unused(client, job, "repeated duplicates", ups);
            return Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))).into());
        }
    }
    Err(Step::Infra(format!("{}: the answer was lost twice", cfg.parts_op)).into())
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
    if outcome == "ok" && !job.no_md {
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
        // kernel 0.13.0-alpha.4: 404 naming the archive for one the account
        // cannot see, as for one that is gone; before any transaction
        if matches!(&res, Err(e) if crate::job::gone_404(e, &[a.id.as_str()])) {
            let _ = std::fs::remove_file(&input);
            return Err(End::Settled(Outcome::Skipped(format!("{}content: object.not_found", crate::job::GONE)), "content: object.not_found: the archive is gone or not visible to this account (done)".into(), Some(Reason::Gone)));
        }
        res.map_err(|e| read_refused(e, "content", false, &a.id))?;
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
    let o = client.get(&format!("/v1/objects/{id}")).map_err(|e| read_refused(e, "archive", true, &id))?.body;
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
                eprintln!("unpack: WARNING: {id}: {} on an archive without content answered without done \"no_content\" (keys {keys:?}); reported without final", cfg.done_op);
                Err(End::Passing(Fail { hint: Some(format!("keys {keys:?}")), ..fail("unpack.unexpected_answer", format!("{} on an archive without content answered without done \"no_content\"", cfg.done_op)) }))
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
    let a = Archive { id: id.clone(), hash: job.hash.clone(), version: o["_version"].as_u64() };
    let r = precheck(client, cfg, &a, dir)?;
    if !r.notes.is_empty() {
        let n: Vec<String> = r.notes.iter().take(20).map(|x| redact(x)).collect();
        eprintln!("unpack: {id}: read with notes: {}", n.join("; "));
    }
    let out = dir.join("out");
    let files: Vec<usize> = (0..r.entries.len()).filter(|&i| r.entries[i].file.is_some()).collect();
    parts_limit(client, cfg, files.len())?;
    if let Some(txc) = &cfg.tx {
        // a transaction noted for this archive (an earlier attempt) is
        // settled first, whichever path this one takes
        settle_noted_for(client, txc, &a)?;
        if let Some(reason) = unpack_tx::without_tx_noted(&txc.kept, &a.id, &a.hash) {
            // an earlier attempt fell back: the transaction is not tried again
            eprintln!("unpack: {}: a transaction was discarded for this content before ({reason}); unpacked without a transaction", a.id);
            learn_kept(client, txc, job, &a);
            return without_tx(client, cfg, job, &r, &out, &files);
        }
        if files.len() > txc.max_parts {
            // dms contract 9.4: one transaction at most 10,000 parts; a larger
            // archive goes the path without a transaction
            eprintln!("unpack: {}: {} files, more than one transaction takes ({} at most); unpacked without a transaction", a.id, files.len(), txc.max_parts);
            return without_tx(client, cfg, job, &r, &out, &files);
        }
        match in_transaction(client, cfg, txc, job, &a, &r, &out, &files) {
            Err(End::Fallback(reason, why)) => {
                // rolled back, its tickets valid again and kept in `spare`
                eprintln!("unpack: {}: {why}: the kernel discarded the transaction, which is rolled back; this attempt goes on without a transaction", a.id);
                // a stop already pending: nothing more is sent, nothing noted
                if let Err(e) = job.go_on() {
                    release_spare(client, job);
                    return Err(e);
                }
                // a timeout may pass on a faster or quieter host: a day; a
                // reference stays with the content
                let lasts = (reason == "module.timeout").then_some(unpack_tx::TIMEOUT_NOTE);
                unpack_tx::note_without_tx(&txc.kept, &a.id, &a.hash, reason, lasts);
                if reason == "module.timeout" {
                    // a group of --batch timed out: start at the half
                    job.cap = Some((cfg.batch / 2).max(1));
                    job.failed_at = Some(cfg.batch);
                }
                job.sent = false;
                return without_tx(client, cfg, job, &r, &out, &files);
            }
            res => return res,
        }
    }
    without_tx(client, cfg, job, &r, &out, &files)
}

/// The groups and the done op without a transaction: each call is an order
/// of its own. Paths dms keeps with other bytes, learnt before, are not
/// asked again; tickets a rolled-back transaction gave back are used
/// first, those left over released at the end.
fn without_tx(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, out: &Path, files: &[usize]) -> Result<Reply, End> {
    let mut ids = job.kept_ids.clone();
    let res = store(client, cfg, job, r, out, files, &mut ids, true).and_then(|_| finish(client, cfg, job, r, &ids, files.len(), true));
    release_spare(client, job);
    res
}

/// The groups of parts: every file of `files` gets its part (ids into
/// `ids`), or the attempt is not through. With `drop_files` a group's files
/// leave the disk once sent.
#[allow(clippy::too_many_arguments)]
fn store(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, out: &Path, files: &[usize], ids: &mut BTreeMap<String, String>, drop_files: bool) -> Result<(), End> {
    let id = job.grant.object.clone();
    let todo: Vec<usize> = files.iter().copied().filter(|&i| !ids.contains_key(&r.entries[i].name)).collect();
    // each group is cut when it is sent: a timeout may have lowered the cap
    let (mut pos, mut n) = (0, 0usize);
    while pos < todo.len() {
        let batch = job.cap.map_or(cfg.batch, |c| c.min(cfg.batch));
        let len = first_group(r, &todo[pos..], batch, cfg.limits.group_bytes);
        let group = &todo[pos..pos + len];
        send_halves(client, cfg, job, r, out, group, &n.to_string(), ids)?;
        eprintln!("unpack: {id} parts {}/{}", ids.len(), files.len());
        if drop_files {
            for &i in group {
                if let Some(f) = &r.entries[i].file {
                    let _ = std::fs::remove_file(out.join(f));
                }
            }
        }
        pos += len;
        n += 1;
    }
    let missing = files.iter().filter(|&&i| !ids.contains_key(&r.entries[i].name)).count();
    if missing > 0 {
        return Err(Step::Infra(format!("{missing} of {} files have no part after the parts op", files.len())).into());
    }
    Ok(())
}

/// Whether a refusal is the kernel's `module.timeout` (module code ran past
/// its limit; the call stored nothing).
fn is_timeout(e: &End) -> bool {
    matches!(e, End::Step(Step::Fail(f)) if f.error_id == "module.timeout")
}

/// Inside a transaction a `module.timeout` of the parts op made the kernel
/// discard it: the attempt goes on without a transaction (see
/// [`End::Fallback`]). Any other end stays as it is.
fn fallback(job: &Job, op: &str, e: End) -> End {
    if job.tx.is_some() && is_timeout(&e) {
        End::Fallback("module.timeout", format!("{op}: module.timeout"))
    } else {
        e
    }
}

/// Groups through in a row after which a cap set by a `module.timeout` is
/// doubled (never above `--batch`).
const STEP_UP: u32 = 20;

/// `module.timeout`s of the parts op one attempt halves after at most; the
/// next one fails as a group of one file does.
const MAX_TIMEOUTS: u32 = 16;

/// One group; outside a transaction a `module.timeout` of the parts op is
/// sent again in two halves (dms contract: retry with a smaller group),
/// down to one file, and the groups after it are cut at the half
/// ([`Job::cap`]). The halves have keys of their own (`3.0`, `3.1`); the
/// tickets of the call that timed out are used again. Bounded: a group of
/// one file that times out, or more than [`MAX_TIMEOUTS`] in the attempt,
/// end it as before (a failure without `final`).
#[allow(clippy::too_many_arguments)]
fn send_halves(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, out: &Path, group: &[usize], n: &str, ids: &mut BTreeMap<String, String>) -> Result<(), End> {
    match send_group(client, cfg, job, r, out, group, n, ids) {
        Ok(()) => {
            went_through(cfg, job);
            Ok(())
        }
        Err(e) if job.tx.is_none() && is_timeout(&e) => {
            job.timeouts += 1;
            job.oks = 0;
            job.failed_at = Some(job.failed_at.map_or(group.len(), |f| f.min(group.len())));
            let rest: Vec<usize> = group.iter().copied().filter(|&i| !ids.contains_key(&r.entries[i].name)).collect();
            if rest.len() < 2 || job.timeouts > MAX_TIMEOUTS {
                return Err(e);
            }
            let (a, b) = rest.split_at(rest.len() / 2);
            let cap = job.cap.map_or(a.len(), |c| c.min(a.len())).max(1);
            job.cap = Some(cap);
            eprintln!("unpack: {}: group {n}: {}: module.timeout; again in two groups of {} and {} files, the groups after at most {cap} files", job.grant.object, cfg.parts_op, a.len(), b.len());
            send_halves(client, cfg, job, r, out, a, &format!("{n}.0"), ids)?;
            send_halves(client, cfg, job, r, out, b, &format!("{n}.1"), ids)
        }
        res => res,
    }
}

/// A group went through: after [`STEP_UP`] in a row a cap is doubled, but
/// never to the size of a group that timed out in this attempt (at most one
/// below it), and dropped once it reaches `--batch`.
fn went_through(cfg: &PartConfig, job: &mut Job) {
    let Some(c) = job.cap else { return };
    job.oks += 1;
    if job.oks < STEP_UP {
        return;
    }
    job.oks = 0;
    let limit = job.failed_at.map_or(cfg.batch, |f| f.saturating_sub(1).min(cfg.batch));
    let up = (c * 2).min(limit);
    if up <= c {
        return;
    }
    job.cap = (up < cfg.batch).then_some(up);
    eprintln!("unpack: {}: {STEP_UP} groups through in a row; groups of at most {up} files again", job.grant.object);
}

/// The done op (once more without the table of contents, should dms refuse
/// it); with `release` the lock goes with its last answer.
fn finish(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, ids: &BTreeMap<String, String>, files: usize, release: bool) -> Result<Reply, End> {
    let id = job.grant.object.clone();
    job.go_on()?;
    let mut body = done_body(job, r, ids, files);
    let lock = job.grant.lock.clone();
    let op = job.op(&cfg.done_op);
    let hard = hard_limit(client, cfg);
    job.sent = true;
    let closes = closes_apart(client, cfg);
    let res = finish_more(client, &op, &body, &job.key(&["finish", "1"]), &lock, release, &id, files, job.tx.is_some(), hard, closes);
    // `next` refused inside a transaction: the refusal aborted it; a new
    // round, not counted, finishes from the start. Only once per attempt:
    // refused again (a dms that refuses every close, say), the transaction
    // is rolled back and the attempt fails without `final`, nothing of it
    // visible.
    if job.tx.is_some() && next_refused(&res) {
        if job.next_redone {
            return Err(End::Passing(Fail { hint: Some(format!("{}: dms.bad_params (next)", cfg.done_op)), ..fail("unpack.interrupted", "next refused again in a new transaction (dms.bad_params)") }));
        }
        job.next_redone = true;
        return Err(End::Redo(format!("{}: next refused (dms.bad_params)", cfg.done_op)));
    }
    match refusal(&id, &cfg.done_op, res) {
        // The table of contents refused inside a transaction: the refusal
        // aborted it, a new round goes without it.
        Err(End::Halt(code, m)) if body.get("md").is_some() && code == "dms.unpack_payload" && job.tx.is_some() => {
            job.no_md = true;
            Err(End::Redo(format!("{} refused the table of contents ({})", cfg.done_op, redact(&m))))
        }
        // Outside a transaction: once more without it.
        Err(End::Halt(code, m)) if body.get("md").is_some() && code == "dms.unpack_payload" => {
            eprintln!("unpack: {id}: {} refused with the table of contents ({}); once more without it", cfg.done_op, redact(&m));
            if let Some(o) = body.as_object_mut() {
                o.remove("md");
            }
            let res = finish_more(client, &op, &body, &job.key(&["finish", "2"]), &lock, release, &id, files, job.tx.is_some(), hard, closes);
            refusal(&id, &cfg.done_op, res)
        }
        r => r,
    }
}

/// Whether `holder` of a `lock.held` on `archive` is this drone's own
/// account: the holder of a lock on it the kernel marks as the caller's.
fn own_holder(client: &Client, archive: &str, holder: &str) -> bool {
    !holder.is_empty()
        && client.get(&format!("/v1/objects/{archive}/locks")).is_ok_and(|r| r.body["locks"].as_array().into_iter().flatten().any(|l| l["mine"].as_bool() == Some(true) && l["holder"].as_str() == Some(holder)))
}

/// Whether this drone's account has another transaction open besides the
/// one rolled back (an undecided one noted in the work directory, or one
/// the kernel lists open): a lock of the account may be that one's.
fn own_tx_open(client: &Client, txc: &TxConfig) -> bool {
    !unpack_tx::noted(&txc.memo).is_empty() || client.get("/v1/transactions?state=open").is_ok_and(|r| r.body["items"].as_array().is_some_and(|i| !i.is_empty()))
}

/// The paths dms keeps with other bytes, as noted before, checked again:
/// a part that is gone or no longer frozen is dropped (the next query
/// answers for its path as for any other). One not read stays.
fn verify_kept(client: &Client, kept: BTreeMap<String, String>) -> BTreeMap<String, String> {
    kept.into_iter()
        .filter(|(p, id)| {
            let keep = is_id(id)
                && match client.get(&format!("/v1/objects/{id}")) {
                    Ok(o) => o.body["frozen"].as_bool() != Some(false),
                    Err(Error::Refused { status: 404, .. }) => false,
                    Err(_) => true,
                };
            if !keep {
                eprintln!("unpack: the part kept at {p} is gone or no longer frozen; its path is asked again");
            }
            keep
        })
        .collect()
}

/// Settles the transactions noted for archive `a` (an undecided one of
/// this run or an earlier one) before a new one begins: rolled back or
/// committed, the note goes; still undecided, the archive rests again.
fn settle_noted_for(client: &Client, txc: &TxConfig, a: &Archive) -> Result<(), End> {
    for (tx, archive) in unpack_tx::noted(&txc.memo) {
        if archive != a.id {
            continue;
        }
        let r = unpack_tx::settle(client, &tx);
        if !unpack_tx::settle_noted(client, &txc.memo, &txc.kept, &tx, &archive, &r) {
            return Err(End::Undecided(format!("transaction {tx} of an earlier attempt: {r:?}; its outcome is still not known"), u64::from(txc.ttl) + 60));
        }
        eprintln!("unpack: {}: transaction {tx} of an earlier attempt settled: {r:?}", a.id);
    }
    Ok(())
}

/// Opens the transaction of one round: `begin` with the archive's version
/// expected, noted for a stop and a crash. It takes no locks of its own:
/// the drone's lock by filter, presented by every call, keeps others off
/// the archive.
/// Answers the transaction's id, its deadline (bounded by the deadline
/// asked, for reading its state), and the deadline its end is waited for:
/// the later of the deadline the kernel named and the begin's own time plus
/// the deadline the kernel took (the drone's clock may differ from the
/// kernel's), or that alone when none is named.
fn open_tx(client: &Client, txc: &TxConfig, a: &Archive) -> Result<(String, Instant, Instant), End> {
    let expect: Vec<(&str, u64)> = a.version.map(|v| vec![(a.id.as_str(), v)]).unwrap_or_default();
    let register = |tx: &str| crate::held::global().add_tx(client, tx, Some(&txc.memo));
    let sent = Instant::now();
    let (t, took) = match unpack_tx::begin(client, txc.route.as_deref(), txc.ttl, &expect, &register) {
        Ok(unpack_tx::Begun::Open(t, took)) => (t, took),
        Ok(unpack_tx::Begun::Stopping) => return Err(End::Interrupted),
        // a protected room (400 or 403): never a refusal of rights
        Err(e) if e.error_id() == crate::job::PROTECTED => return Err(End::Step(Step::Infra(crate::job::protected_line("begin of a transaction", &e)))),
        Err(e) if e.error_id() == "tx.too_many" => return Err(End::Rest(Reason::Unavailable, TX_BUSY_REST, format!("begin: tx.too_many: the account has {} transactions open", e_param(&e, "max")))),
        Err(e) if i3cm_core_client::is_denied(&e) && !matches!(e, Error::Infra(_)) => return Err(End::Denied(format!("begin of a transaction refused ({}): the account may not write this archive (profile dms:unpacker)", e.error_id()))),
        Err(e) => return Err(End::Step(Step::Infra(format!("begin of a transaction: {}", redact(&e.to_string()))))),
    };
    let tx = t["id"].as_str().unwrap_or_default().to_string();
    unpack_tx::remember(&txc.memo, &tx, &a.id);
    eprintln!("unpack: {}: transaction {tx} open until {}", a.id, t["deadline"].as_str().unwrap_or("?"));
    let named = unpack_tx::secs_until(&t["deadline"]);
    let now = Instant::now();
    let lasts = named.unwrap_or(u64::from(txc.ttl)).min(u64::from(txc.ttl) + 60);
    Ok((tx, now + Duration::from_secs(lasts), end_base(sent, now, took, named)))
}

/// The deadline the end of a transaction is waited for: the begin's own
/// time `sent` plus the deadline the kernel took (`took` seconds), or the
/// deadline it named (`named` seconds from `now`) when later, but that one
/// at most `took` and a minute (a clock far behind the kernel's, or a far
/// deadline, never makes one end wait hours).
fn end_base(sent: Instant, now: Instant, took: u32, named: Option<u64>) -> Instant {
    let took = u64::from(took);
    let own = sent + Duration::from_secs(took);
    named.map_or(own, |s| own.max(now + Duration::from_secs(s.min(took + 60))))
}

/// A parameter of a refusal, for a log.
fn e_param(e: &Error, k: &str) -> String {
    match e {
        Error::Refused { params, .. } => params[k].to_string(),
        _ => "?".into(),
    }
}

/// The notes for the done op of the paths dms keeps with other bytes, as
/// learnt by an earlier attempt.
fn kept_notes(kept: &BTreeMap<String, String>) -> Vec<Value> {
    kept.iter().map(|(p, id)| json!({"code": "part.kept_other_bytes", "path": p, "id": id})).collect()
}

/// The paths dms keeps with other bytes for this archive and content, as
/// learnt by earlier attempts and checked again: left out of the queries,
/// each a note in the finish.
fn learn_kept(client: &Client, txc: &TxConfig, job: &mut Job, a: &Archive) {
    let learnt = unpack_tx::load_kept(&txc.kept, &a.id, &a.hash);
    let n = learnt.len();
    job.kept_ids = verify_kept(client, learnt);
    if job.kept_ids.len() < n {
        unpack_tx::save_kept(&txc.kept, &a.id, &a.hash, &job.kept_ids);
    }
    if !job.kept_ids.is_empty() {
        eprintln!("unpack: {}: {} paths dms keeps with other bytes, learnt before, are left out", a.id, job.kept_ids.len());
        job.kept_other = kept_notes(&job.kept_ids);
    }
}

/// The transaction is committed: its tickets are used, the note goes, the
/// lock by filter goes back (the done op detached the work type).
fn committed(client: &Client, txc: &TxConfig, job: &mut Job, a: &Archive, tx: &str, reply: Reply) -> Reply {
    crate::held::global().tx_ended(tx);
    unpack_tx::forget(&txc.memo, tx);
    unpack_tx::drop_kept(&txc.kept, &a.id);
    unpack_tx::drop_without_tx(&txc.kept, &a.id);
    eprintln!("unpack: {}: transaction {tx} committed", a.id);
    let doubtful: Vec<Up> = job.held.drain(..).filter(|(_, _, d)| *d).map(|(_, u, _)| u).collect();
    release_tickets(client, "sent with a call whose answer was lost", doubtful.iter());
    let spare: Vec<Up> = std::mem::take(&mut job.spare).into_values().collect();
    release_tickets(client, "not needed in the last round", spare.iter());
    if let Err(e) = client.release_lock_held(&job.grant.lock) {
        eprintln!("unpack: {}: lock not released after the end: {}", a.id, redact(&e.to_string()));
    }
    reply
}

/// The parts and the done op inside one transaction, then its end. A
/// refusal that a new round avoids ([`End::Redo`]) starts another
/// transaction, up to [`TX_ROUNDS`]. Every way out other than a committed
/// end rolls the transaction back first; only when the kernel says it is
/// rolled back (or aborted) does the attempt end as it would without a
/// transaction. One whose outcome stays unknown ends as
/// [`End::Undecided`]: nothing is reported.
#[allow(clippy::too_many_arguments)]
fn in_transaction(client: &Client, cfg: &PartConfig, txc: &TxConfig, job: &mut Job, a: &Archive, r: &Report, out: &Path, files: &[usize]) -> Result<Reply, End> {
    learn_kept(client, txc, job, a);
    let undecided_rest = u64::from(txc.ttl) + 60;
    for round in 1..=TX_ROUNDS {
        if let Err(e) = job.go_on() {
            release_spare(client, job);
            return Err(e);
        }
        // a round begins with nothing stored: only its own calls count
        job.sent = false;
        let (tx, tx_deadline, end_base) = match open_tx(client, txc, a) {
            Ok(t) => t,
            Err(e) => {
                release_spare(client, job);
                return Err(e);
            }
        };
        job.tx = Some(tx.clone());
        let mut ids = job.kept_ids.clone();
        let mut reply = None;
        let mut res = store(client, cfg, job, r, out, files, &mut ids, false).and_then(|_| finish(client, cfg, job, r, &ids, files.len(), false));
        if let Ok(rp) = res {
            reply = Some(rp.clone());
            // a stop before the end: rolled back, nothing becomes valid
            res = job.go_on().and_then(|_| match unpack_tx::end(client, txc.route.as_deref(), &tx, end_until(Instant::now(), end_base)) {
                Ok(_) => Ok(rp),
                // kernel 0.13.0-beta.3: an old part of the archive in a
                // folder of dms; dms keeps it on the path without a transaction
                Err(e) if e.error_id() == "object.referenced" && referenced_falls_back(client, cfg, &a.id) => Err(End::Fallback("object.referenced", format!("end: object.referenced ({})", redact(&e.to_string())))),
                Err(e) => refusal(&a.id, "end", Err(e)).map(|_| Reply { status: 200, body: Value::Null, replay: false }),
            });
        }
        job.tx = None;
        let e = match res {
            Ok(rp) => return Ok(committed(client, txc, job, a, &tx, rp)),
            Err(e) => e,
        };
        // an end still running: its state is read until it settles
        if reply.is_some() {
            let stopping = || job.stop.load(Ordering::Relaxed) || crate::held::global().stopping();
            unpack_tx::await_ending(client, &tx, tx_deadline, &stopping);
        }
        let state = unpack_tx::state_line(client, &tx);
        match unpack_tx::settle(client, &tx) {
            unpack_tx::Rolled::Back => {
                crate::held::global().tx_ended(&tx);
                unpack_tx::forget(&txc.memo, &tx);
                eprintln!("unpack: {}: transaction {tx} rolled back ({state})", a.id);
                // valid again: kept for the next round
                job.spare.extend(job.held.drain(..).map(|(i, u, _)| (i, u)));
            }
            unpack_tx::Rolled::Committed if reply.is_some() => {
                eprintln!("unpack: {}: transaction {tx}: the end went through after all", a.id);
                return Ok(committed(client, txc, job, a, &tx, reply.unwrap_or(Reply { status: 200, body: Value::Null, replay: false })));
            }
            other => {
                // not known whether it becomes valid: nothing reported, the
                // note stays for the next start or pick, the tickets with it
                crate::held::global().tx_ended(&tx);
                let tickets: Vec<(String, u64)> = job.held.drain(..).map(|(_, u, _)| (u.ticket.as_str().to_string(), u.size)).collect();
                unpack_tx::note_tickets(&txc.memo, &tx, &tickets);
                release_spare(client, job);
                return Err(End::Undecided(format!("transaction {tx}: {other:?} after {}; its outcome is not known", redact(&end_line(&e))), undecided_rest));
            }
        }
        match e {
            // rolled back: the caller goes on without a transaction, with
            // the tickets in `spare` and the paths learnt in `kept_ids`
            End::Fallback(reason, why) => {
                unpack_tx::save_kept(&txc.kept, &a.id, &a.hash, &job.kept_ids);
                return Err(End::Fallback(reason, why));
            }
            End::Redo(why) if round < TX_ROUNDS => {
                unpack_tx::save_kept(&txc.kept, &a.id, &a.hash, &job.kept_ids);
                eprintln!("unpack: {}: {why}; a new transaction{} (round {})", a.id, redo_left_out(job), round + 1);
            }
            End::Redo(why) => {
                unpack_tx::save_kept(&txc.kept, &a.id, &a.hash, &job.kept_ids);
                release_spare(client, job);
                return Err(End::Passing(Fail { hint: Some(redact(&why)), ..fail("unpack.interrupted", format!("{TX_ROUNDS} transactions refused{}", match job.kept_ids.len() {
                    0 => String::new(),
                    1 => "; the next attempt goes on without the path learnt".into(),
                    n => format!("; the next attempt goes on without the {n} paths learnt"),
                })) }));
            }
            End::Held(holder, secs, why) if own_holder(client, &a.id, &holder) && own_tx_open(client, txc) => {
                // another transaction of this account (an undecided one) may hold it
                release_spare(client, job);
                return Err(End::Held(holder, secs, format!("{why} (the drone's own account, which has another transaction open)")));
            }
            End::Held(holder, _, why) if own_holder(client, &a.id, &holder) => {
                release_spare(client, job);
                return Err(End::Step(Step::Stop(format!("{why}: the holder is this drone's own account, whose lock the call presented; the kernel does not take it inside the transaction (set unpackTransaction off)"))));
            }
            e => {
                if matches!(e, End::Settled(..) | End::Package(_) | End::ContentChanged(_)) {
                    unpack_tx::drop_kept(&txc.kept, &a.id);
                }
                release_spare(client, job);
                return Err(e);
            }
        }
    }
    release_spare(client, job);
    Err(Step::Infra(format!("{TX_ROUNDS} transactions without an end")).into())
}

/// Whether an `object.referenced` at the end falls back: only with dms
/// [`unpack_tx::MIN_DMS_REFERENCED`] or later, which keeps a referenced
/// part on the path without a transaction. With an older dms, or a version
/// not known, the attempt fails as before, with a hint in the log.
fn referenced_falls_back(client: &Client, cfg: &PartConfig, id: &str) -> bool {
    let reading = cfg.dms.as_ref().map(|w| w.now(client));
    if reading.as_ref().and_then(|r| r.version()).is_some_and(|v| crate::dms_version::at_least(v, unpack_tx::MIN_DMS_REFERENCED)) {
        return true;
    }
    let line = reading.map(|r| r.line()).unwrap_or_else(|| "dms version not watched".into());
    eprintln!("unpack: {id}: end: object.referenced ({line}): a fallback without a transaction needs dms {} or later, so the attempt fails as before; set --unpack-transaction off for such archives, or update dms", unpack_tx::MIN_DMS_REFERENCED);
    false
}

/// What a new round leaves out, for the log: the paths dms keeps with
/// other bytes, and the table of contents (nothing when neither).
fn redo_left_out(job: &Job) -> String {
    let mut out = Vec::new();
    match job.kept_ids.len() {
        0 => {}
        1 => out.push("the path dms keeps with other bytes".to_string()),
        n => out.push(format!("the {n} paths dms keeps with other bytes")),
    }
    if job.no_md {
        out.push("the table of contents".into());
    }
    if out.is_empty() {
        String::new()
    } else {
        format!(" without {}", out.join(" and "))
    }
}

/// Until when the answer of a transaction's end is waited for, `now` as
/// it is sent: the transaction's `deadline` (see [`open_tx`]) and
/// [`END_MARGIN`], at least [`END_AT_LEAST`]. The end of thousands of
/// objects took minutes in a test on a slow host; an answer cut earlier
/// makes the kernel abort the end, and the transaction stays `ending` until
/// its deadline. Past this the state is read until the end settles. Not
/// bounded by a run's own time limit: cutting it would bring that back.
fn end_until(now: Instant, deadline: Instant) -> Instant {
    (deadline + END_MARGIN).max(now + END_AT_LEAST)
}

/// The end of a transaction is waited for at least this long (dms
/// contract 9.4: up to 300 s for the finish's work at the end).
const END_AT_LEAST: Duration = if cfg!(test) { Duration::from_millis(300) } else { Duration::from_secs(300) };

/// Past the transaction's deadline the answer of its end is waited for
/// this much longer (the clocks of drone and kernel differ).
const END_MARGIN: Duration = if cfg!(test) { Duration::from_millis(100) } else { Duration::from_secs(30) };

/// The tickets kept for a next round go back: the attempt ends.
fn release_spare(client: &Client, job: &mut Job) {
    let spare: Vec<Up> = std::mem::take(&mut job.spare).into_values().collect();
    release_tickets(client, "the attempt ended", spare.iter());
}

/// A short line for what ended a round, for a log.
fn end_line(e: &End) -> String {
    match e {
        End::Settled(_, w, _) | End::Rest(_, _, w) | End::Held(_, _, w) | End::Denied(w) | End::StagingFull(w) | End::Machine(w) | End::Halt(_, w) | End::Lost(w) | End::ContentChanged(w) | End::Redo(w) | End::Undecided(w, _) | End::Fallback(_, w) => w.clone(),
        End::Package(f) | End::Passing(f) | End::Step(Step::Fail(f)) => f.error_id.clone(),
        End::Step(Step::Infra(m)) | End::Step(Step::Stop(m)) => m.clone(),
        End::Interrupted => "a stop".into(),
    }
}

/// The parts per archive past which a `module.timeout` on the last finish
/// is final: by the version of dms (watched also with `unpackMaxParts`
/// set, so this and the start line agree), 25,000 while it is not known.
fn hard_limit(client: &Client, cfg: &PartConfig) -> usize {
    crate::dms_version::hard_max_parts(cfg.dms.as_ref().map(|w| w.now(client)).as_ref().and_then(|r| r.version()))
}

/// Whether dms closes its finish in a call of its own ([`CLOSE_DMS`] or
/// later, as watched); a version not known counts as older.
fn closes_apart(client: &Client, cfg: &PartConfig) -> bool {
    cfg.dms.as_ref().map(|w| w.now(client)).as_ref().and_then(|r| r.version()).is_some_and(|v| crate::dms_version::at_least(v, CLOSE_DMS))
}

/// How long an archive rests that the default limit of parts would refuse
/// while the version of dms is not read.
pub const NOT_READ_REST: u64 = 600;

/// The limit of files per archive, before anything is sent: the one set,
/// else the default by the version of dms. Over it, a final
/// `archive.too_large`; over a default whose version is not read (read
/// again at once), the archive rests without a report.
fn parts_limit(client: &Client, cfg: &PartConfig, files: usize) -> Result<(), End> {
    let limit = match (cfg.max_parts, &cfg.dms) {
        (Some(max), _) => Some(crate::dms_version::Limit { max, sure: true }),
        (None, Some(w)) => crate::dms_version::LimitOf::limit(w.as_ref(), client, files),
        (None, None) => None,
    };
    match limit {
        Some(l) if files > l.max && !l.sure => Err(End::Rest(Reason::Unavailable, NOT_READ_REST, format!("{files} files, more than {} while the version of dms is not read; no failure", l.max))),
        Some(l) if files > l.max => Err(package("archive.too_large", format!("{files} files: more parts than this unpacker takes per archive ({} at most)", l.max), &[], &[])),
        _ => Ok(()),
    }
}

/// Whether dms refused the `next` of a finish in steps (`dms.bad_params`,
/// `param: "next"`: not of the archive's current content).
fn next_refused(res: &Result<Reply, Error>) -> bool {
    matches!(res, Err(Error::Refused { error_id, params, .. }) if error_id == "dms.bad_params" && params["param"].as_str() == Some("next"))
}

/// What the done op's `module.timeout` on its last call becomes inside the
/// drone: the final `archive.too_large` (dms contract 9.4).
const LAST_TIMEOUT: &str = "module.timeout.last_finish";

/// The parts dms counts per call of the done op, for dms before
/// [`CLOSE_DMS`] only (0.7.0-alpha.11 to alpha.25): only the last-call rule
/// for those uses it. alpha.26 counts 2,000 and closes in a call of its own.
pub const FINISH_STEP: usize = 5000;

/// The oldest dms whose finish closes in a call of its own: from 500 parts
/// on, the call that ends the counting answers `more` with a `next` that
/// carries `close: true`, and the call after it only detaches the work
/// type (the expensive one for the kernel).
pub const CLOSE_DMS: &str = "0.7.0-alpha.26";

/// Answers with `next.close` one finish takes at most.
const CLOSE_STEPS: usize = 2;

/// Whether the next call of a finish is its last one, the one that
/// detaches the work type: the call after an answer whose `next` carries
/// `close: true`; with a dms that does not close so (`closes` false), the
/// call that takes the rest of the count after `counted` of `files`
/// parts (at most [`FINISH_STEP`]).
fn is_last_call(files: usize, counted: usize, closes: bool, close_seen: bool) -> bool {
    close_seen || (!closes && files.saturating_sub(counted) <= FINISH_STEP)
}

/// The calls of one finish at most, whatever step dms counts in (at least
/// 500 parts a call, then the close).
fn finish_cap(files: usize) -> usize {
    files.div_ceil(500) + 4
}

/// The done op, over several calls where dms counts the parts in steps
/// (since 0.7.0-alpha.11): an answer `{more: true, next}` asks for the same
/// call again with `next`, unchanged, until one without `more`; only the
/// last one writes. dms picks the step (5,000, 2,000 from alpha.26 on) and,
/// from alpha.26 on, closes in a call of its own (`next.close`). Another
/// call goes as long as the count grew since the one before (or the answer
/// names no count), plus at most [`CLOSE_STEPS`] closing answers, and never
/// more than [`finish_cap`] calls; else an infrastructure error (a failure
/// without `final`). Each call is logged with its time. Outside a
/// transaction `dms.unpack_closed` on the close (the call that carried
/// `next.close`, repeated after it went through) is the finish's success;
/// on any other call it stays a refusal. With `release` the lock goes after the last
/// answer that is no `done`. An older dms answers in one call, as before.
#[allow(clippy::too_many_arguments)]
fn finish_more(client: &Client, op: &str, body: &Value, key: &str, lock: &str, release: bool, id: &str, files: usize, in_tx: bool, hard: usize, closes: bool) -> Result<Reply, Error> {
    let cap = finish_cap(files);
    let mut b = body.clone();
    let timed = |b: &Value, k: &str, n: usize| {
        let t = Instant::now();
        let res = op_more(client, op, b, k, lock, false, id);
        let what = match &res {
            Ok(r) => format!("counted {}{}", r.body["counted"], if r.body["next"]["close"].as_bool() == Some(true) { ", close" } else if r.body["more"].as_bool() == Some(true) { "" } else { ", done" }),
            Err(e) => e.error_id().to_string(),
        };
        eprintln!("unpack: {id}: {op} step {n}{}: {what}, {:.1} s", if b["next"]["close"].as_bool() == Some(true) { " (close)" } else { "" }, t.elapsed().as_secs_f64());
        res
    };
    let mut res = timed(&b, key, 1);
    let mut calls = 1;
    let mut restarted = false;
    // the parts dms counted so far, and whether the last answer closed
    let mut counted: Option<usize> = None;
    let mut close_seen = false;
    let mut closing = 0usize;
    loop {
        // `next` refused (not of the archive's current content): once more
        // from the start without it; a second time is passing
        // Inside a transaction the refusal aborted it: the caller starts a
        // new round, whose finish goes without next.
        if b.get("next").is_some() && next_refused(&res) {
            if in_tx {
                break;
            }
            if restarted {
                return Err(Error::Infra(format!("{op}: next refused again after a new start (dms.bad_params)")));
            }
            restarted = true;
            eprintln!("unpack: {id}: {op}: next refused (dms.bad_params); the finish starts again without it");
            if let Some(o) = b.as_object_mut() {
                o.remove("next");
            }
            res = timed(&b, &format!("{key}-again"), 1);
            calls = 1;
            counted = None;
            close_seen = false;
            closing = 0;
            continue;
        }
        // The close (the call that carried `next.close`) repeated after it
        // went through, its answer lost: dms closed the archive, the finish
        // is done. On any other call `dms.unpack_closed` stays the
        // refusal it was (the archive closed by someone else, it rests).
        // Inside a transaction the refusal aborted it: the caller rolls back.
        if !in_tx && b["next"]["close"].as_bool() == Some(true) && matches!(&res, Err(Error::Refused { error_id, .. }) if error_id == "dms.unpack_closed") {
            eprintln!("unpack: {id}: {op}: dms.unpack_closed on the close: closed already (its answer lost); taken as the finish");
            let next = &b["next"];
            res = Ok(Reply { status: 200, body: json!({"id": id, "closed": true, "parts": next["parts"], "bytes": next["bytes"]}), replay: true });
            break;
        }
        // `module.timeout` on the last call of an archive past dms's hard
        // limit (`hard`: 10,000 from dms 0.7.0-alpha.14 on, 25,000 before;
        // let through by an unpackMaxParts set higher): the detach checks
        // every part, every repeat fails the same way. Within the limit a
        // timeout stays passing.
        if files > hard && is_last_call(files, counted.unwrap_or(0), closes, close_seen) {
            if let Err(Error::Refused { status, error_id, description, params, hint }) = &res {
                if error_id == "module.timeout" {
                    return Err(Error::Refused { status: *status, error_id: LAST_TIMEOUT.into(), description: description.clone(), params: params.clone(), hint: hint.clone() });
                }
            }
        }
        let Ok(r) = &res else { break };
        if r.body["more"].as_bool() != Some(true) {
            break;
        }
        let next = r.body["next"].clone();
        if next.is_null() {
            return Err(Error::Infra(format!("{op}: more without next")));
        }
        let now_counted = r.body["counted"].as_u64().map(|n| n as usize);
        close_seen = next["close"].as_bool() == Some(true);
        if close_seen {
            closing += 1;
            if closing > CLOSE_STEPS {
                return Err(Error::Infra(format!("{op}: still closing after {closing} answers")));
            }
        } else if next["counted"].as_bool() == Some(true) {
            // the call that ended the count (dms 0.7.0-alpha.28): the log
            // comes next; on a page boundary `counted` did not grow
        } else if let (Some(now), Some(before)) = (now_counted, counted) {
            if now <= before {
                return Err(Error::Infra(format!("{op}: more without progress ({now} counted, {before} before)")));
            }
        }
        if calls >= cap {
            return Err(Error::Infra(format!("{op}: still more after {calls} calls ({} counted)", r.body["counted"])));
        }
        if now_counted.is_some() {
            counted = now_counted;
        }
        // `next` goes back unchanged, a close's as well
        b["next"] = next;
        let tag = if restarted { "-again-next" } else { "-next" };
        calls += 1;
        res = timed(&b, &format!("{key}{tag}{}", calls - 1), calls);
    }
    if release && res.is_ok() && done_mark(&res).is_none() {
        if let Err(e) = client.release_lock_held(lock) {
            eprintln!("unpack: {id}: lock not released: {}", redact(&e.to_string()));
        }
    }
    res
}

/// Clears what earlier runs left in the work directory.
pub fn clear_work(work: &Path) {
    for f in std::fs::read_dir(work).into_iter().flatten().flatten() {
        if f.file_name().to_str().is_some_and(|n| n.starts_with("unpack-")) && f.path().is_dir() {
            let _ = std::fs::remove_dir_all(f.path());
        }
    }
}

/// The log line for a release of the lock that failed; none for a 404 on
/// the lock of a gone archive (`lock.unknown`: it went with the object).
fn release_line(id: &str, r: Result<(), Error>, gone: bool) -> Option<String> {
    match r {
        Err(Error::Refused { status: 404, .. }) if gone => None,
        Err(e) => Some(format!("unpack: {id}: lock not released: {}", redact(&e.to_string()))),
        Ok(()) => None,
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
    let mut job = Job { grant, keeper: &keeper, stop, hash: String::new(), sent: false, kept_other: Vec::new(), tx: None, held: Vec::new(), spare: BTreeMap::new(), kept_ids: BTreeMap::new(), no_md: false, cap: None, failed_at: None, oks: 0, timeouts: 0, next_redone: false };
    let r = attempt(client, cfg, &mut job, &dir);
    // through, or settled for good (gone, closed, no work type, a final
    // failure, new content): the notes of the archive go, whichever path
    if let Some(txc) = &cfg.tx {
        if matches!(r, Ok(_) | Err(End::Settled(..) | End::Package(_) | End::ContentChanged(_))) {
            unpack_tx::drop_kept(&txc.kept, id);
            unpack_tx::drop_without_tx(&txc.kept, id);
        }
    }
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
            eprintln!("unpack: {id}: unpacked{}, {} parts, {} bytes{}", if b["closed"].as_bool() == Some(true) { " (closed before)" } else { "" }, b["parts"], b["bytes"], b["partsDeleted"].as_u64().filter(|n| *n > 0).map(|n| format!(", {n} parts of earlier content deleted")).unwrap_or_default());
            TICKETS.ok(id);
            crate::job::protected_over(id);
            Outcome::Done
        }
        Err(End::Settled(o, why, rest)) => {
            // the lock of a gone archive went with it: a 404 on its release
            // (`lock.unknown`) is no news
            let gone = matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE));
            if let Some(line) = release_line(id, client.release_lock_held(&grant.lock), gone) {
                eprintln!("{line}");
            }
            if let Some(reason) = rest {
                cfg.skip.add(id, reason);
            }
            if !why.is_empty() {
                eprintln!("unpack: {id}: settled ({}); nothing more sent", redact(&why));
            }
            if matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE)) && cfg.gone.seen(id) {
                return Outcome::Stop(crate::job::gone_stop_line());
            }
            o
        }
        Err(End::Rest(reason, secs, why)) => {
            release();
            cfg.skip.add_exactly(id, reason, secs);
            eprintln!("unpack: {id}: {why}; not counted, it rests {secs} s");
            Outcome::Infra(format!("{RESTING}{why}"))
        }
        Err(End::Denied(why)) => {
            release();
            cfg.skip.add(id, Reason::WriteDenied);
            eprintln!("unpack: {id}: {why}; nothing reported, it rests {} s", crate::skip::REST);
            Outcome::Infra(format!("{}{why}", crate::job::DENIED))
        }
        Err(End::Held(holder, secs, why)) => {
            release();
            cfg.skip.add_exactly(id, Reason::LockHeld, secs);
            eprintln!("unpack: {id}: {why} (holder {}); not counted, it rests {secs} s", if holder.is_empty() { "?" } else { &holder });
            Outcome::Infra(format!("{RESTING}{why}"))
        }
        Err(End::Undecided(why, secs)) => {
            release();
            cfg.skip.add_exactly(id, Reason::Unavailable, secs);
            eprintln!("unpack: {id}: {why}; nothing reported, it rests {secs} s (the next start or its deadline settles it)");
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
        // Never here: `in_transaction` turns a redo into a new round or a
        // failure, and `attempt` a fallback into the path without a
        // transaction. Kept so the match is whole; should one slip through,
        // the lock goes back without a report (the safe way).
        Err(End::Redo(m) | End::Fallback(_, m)) => {
            release();
            Outcome::Infra(m)
        }
        // A protected room (kernel 0.13.0-beta.6): nothing counted, sent
        // or not; the archive rests, longer each time, and comes again.
        Err(End::Step(Step::Infra(m))) if crate::job::is_protected(&m) => {
            release();
            crate::job::rest_protected(&cfg.skip, id, &m);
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
    let filters = crate::job::FilterRefusals::default();
    let (mut done, mut failed, mut infra) = (0, 0, 0);
    let denials = i3cm_core_client::Denials::default();
    let mut cursor: Option<String> = None;
    // What an earlier run left (a crash, a kill) takes no disk from this one,
    // and its open transactions no locks.
    clear_work(work);
    let memo = cfg.tx.as_ref().map(|t| t.memo.clone()).unwrap_or_else(|| TxConfig::new(work).memo);
    let kept = cfg.tx.as_ref().map(|t| t.kept.clone()).unwrap_or_else(|| TxConfig::new(work).kept);
    unpack_tx::roll_back_left(client, &memo, &kept);
    let pruned = unpack_tx::prune_without_tx(&kept);
    if pruned > 0 {
        eprintln!("unpack: {pruned} notes of a fallback ran out; those archives try a transaction again");
    }
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        // Paused by the drone's configuration (while dms:upgradeStock runs):
        // no lock, no wait for events.
        if crate::dconfig::hold_while_paused(stop, deadline) {
            continue;
        }
        let job = match crate::job::lock_seen(&cfg.filter, client.lock_by_filter_held(&cfg.filter, cfg.skip.limit(1, 0), cfg.ttl)) {
            Ok(g) if g.is_empty() && crate::dconfig::noticed_empty() => continue,
            // an empty grant leaves the count of `filter.unknown` as it is
            Ok(g) if g.is_empty() => None,
            Ok(g) => {
                filters.ok(&cfg.filter);
                match crate::job::pass_listed("unpack", client, &cfg.skip, g, stop, deadline) {
                    Some(j) => Some(j),
                    None => continue,
                }
            }
            Err(e) if crate::job::lock_protected(&e, &cfg.skip, "unpack", &cfg.filter) => {
                crate::job::pause_lock_protected(stop, &cfg.filter);
                continue;
            }
            Err(e @ Error::Auth { .. }) => {
                eprintln!("unpack: lock {}: {e}; stopping", cfg.filter, e = redact(&e.to_string()));
                stop.store(true, Ordering::Relaxed);
                break;
            }
            Err(e) if filters.refused("unpack", &cfg.filter, "lock", &e) => {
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
                Ok(e) => {
                    filters.ok(ev);
                    cursor = e.next.or(cursor);
                }
                Err(e) if e.error_id() == "events.gone" => cursor = None,
                Err(e @ Error::Auth { .. }) => {
                    eprintln!("unpack: events {ev}: {e}; stopping", e = redact(&e.to_string()));
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                Err(e) if filters.refused("unpack", ev, "events", &e) => {
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                Err(_) => std::thread::sleep(Duration::from_secs(10).min(deadline.saturating_duration_since(Instant::now()))),
            }
            continue;
        };
        let t = Instant::now();
        let o = run_one(client, cfg, work, &job, stop);
        crate::job::rest_if_protected(&cfg.skip, &job.object, &o);
        if o == Outcome::Done {
            crate::job::protected_over(&job.object);
        }
        match o {
            Outcome::Done => {
                done += 1;
                denials.ok();
                cfg.gone.reset();
                eprintln!("unpack: {} done {:.1}s", job.object, t.elapsed().as_secs_f64());
            }
            Outcome::Skipped(why) => eprintln!("unpack: {} left alone: {why}", job.object),
            Outcome::Failed(id) | Outcome::Retry(id) => {
                failed += 1;
                denials.ok();
                cfg.gone.reset();
                eprintln!("unpack: {} failed: {id}", job.object);
            }
            Outcome::Stop(m) => {
                eprintln!("unpack: {} stopping: {m}", job.object, m = redact(&m));
                stop.store(true, Ordering::Relaxed);
            }
            Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED) => {
                eprintln!("unpack: {} released: {m}; it comes again with the new content", job.object, m = redact(&m));
            }
            Outcome::Infra(m) if m.starts_with(RESTING) || crate::job::is_protected(&m) => {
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
                // one archive refused: it rests; the next one at once
                if m.starts_with(crate::job::DENIED) {
                    continue;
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
        assert_eq!(k[0]["message"].as_str(), Some(kernel_code(code)), "{}", k[0]);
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
        assert_eq!(k["message"], "archive.too_large");
        assert!(k["log"].as_str().unwrap().contains("archive.too_large: too large for this unpacker: more than 1 file"), "{k}");
    }

    #[test]
    fn the_operators_disk_limit_counts_the_bytes_downloaded_not_the_size_named() {
        let z = zip_of(&[("a.txt", b"a")]);
        let k = fails_final(&z, "archive.too_large", |c| c.limits.disk = 10);
        assert!(k["log"].as_str().unwrap().contains("too large for this unpacker"));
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
        assert_eq!(k["message"], "archive.too_large");
        assert!(k["log"].as_str().unwrap().contains("archive.too_large: too large for this unpacker: a file is larger than 1000 bytes (one file at most)"), "{k}");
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
    fn not_an_archive_goes_to_the_kernel_final_and_rests_nowhere() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 422, r#"{"error_id":"dms.not_an_archive"}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("unpack.not_an_archive".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k.len(), 1);
        assert_eq!(k[0]["final"], true);
        assert_eq!(k[0]["message"], "unpack.not_an_archive");
        assert!(k[0]["log"].as_str().is_some_and(|l| l.contains("dms refuses the content as no archive") && l.contains("dms.not_an_archive")), "{}", k[0]);
        assert!(m.bodies(FIN).is_empty());
        assert!(released(&m));
        assert_eq!(cfg.skip.reason("arc"), None);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_kernels_message_is_a_fixed_code_only() {
        for (id, code) in [("archive.damaged", "archive.damaged"), ("unpack.unexpected_answer", "unpack.unexpected_answer"), ("upload.too_large", "archive.too_large"), ("dms.bad_params", "unpack.interrupted"), ("dms.duplicate_part", "unpack.interrupted")] {
            assert_eq!(Unpacker.kernel_message(&fail(id, "x")).as_deref(), Some(code), "{id}");
        }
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
    fn a_protected_room_rests_the_archive_without_a_report() {
        let protected = r#"{"error_id":"room.protected","description":"the room is protected"}"#;
        // the mapping, whatever the status
        for e in [Error::Auth { status: 403, error_id: crate::job::PROTECTED.into(), description: String::new() }, Error::Refused { status: 400, error_id: crate::job::PROTECTED.into(), description: String::new(), params: json!({}), hint: String::new() }] {
            assert!(matches!(refusal("arc", "dms:addParts", Err(e)), Err(End::Step(Step::Infra(ref m))) if crate::job::is_protected(m)));
        }
        let z = zip_of(&[("a.txt", b"a")]);
        for tx in [false, true] {
            // the parts op refused (in a transaction: no lost answer, one call)
            let (m, c, cfg, work) = if tx { setup_tx(&z) } else { setup(&z) };
            m.answer(ADD, 403, protected, false);
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(s) if crate::job::is_protected(s)), "tx {tx}: {o:?}");
            assert_eq!(m.bodies(ADD).len(), 1, "tx {tx}");
            assert!(m.bodies(KFAIL).is_empty(), "tx {tx}: nothing reported");
            assert!(released(&m), "tx {tx}");
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::Protected), "tx {tx}");
            let _ = std::fs::remove_dir_all(&work);
            // the finish refused after parts were sent: not interrupted, it rests
            let (m, c, cfg, work) = if tx { setup_tx(&z) } else { setup(&z) };
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(FIN, 400, protected, false);
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(s) if crate::job::is_protected(s)), "tx {tx}: {o:?}");
            assert!(m.bodies(KFAIL).is_empty(), "tx {tx}: no unpack.interrupted");
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::Protected), "tx {tx}");
            let _ = std::fs::remove_dir_all(&work);
        }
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
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::Closed), "{id} on the first finish call: settled, it rests");
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn a_gone_archive_answers_404_and_is_done_without_a_report() {
        let z = zip_of(&[("a.txt", b"a")]);
        let gone = r#"{"error_id":"object.not_found","params":{"id":"arc"}}"#;
        // on the query, on the upload, on the finish: params naming the archive
        for stage in 0..3 {
            let (m, c, cfg, work) = setup(&z);
            match stage {
                0 => m.answer(ADD, 404, gone, false),
                1 => {
                    m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
                    m.answer(ADD, 404, gone, false);
                }
                _ => {
                    missing_then_stored(&m, &["a.txt"], 1);
                    m.answer(FIN, 404, gone, false);
                }
            }
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE)), "stage {stage}: {o:?}");
            assert!(m.bodies(KFAIL).is_empty(), "nothing reported, stage {stage}");
            assert!(released(&m));
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::Gone));
            let _ = std::fs::remove_dir_all(&work);
        }
        // another object not found, or none named (the kernel's answer for a
        // missing link target, too): as before, a failure to the kernel
        for other in [r#"{"error_id":"object.not_found","params":{"id":"other"}}"#, r#"{"error_id":"object.not_found"}"#, r#"{"error_id":"object.not_found","params":{}}"#] {
            let (m, c, cfg, work) = setup(&z);
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(FIN, 404, other, false);
            go(&c, &cfg, &work);
            assert_eq!(m.bodies(KFAIL).len(), 1, "{other}");
            assert_ne!(cfg.skip.reason("arc"), Some(Reason::Gone), "{other}");
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn the_lock_of_a_gone_archive_is_released_without_a_line_for_its_404() {
        let unknown = || Err(Error::Refused { status: 404, error_id: "lock.unknown".into(), description: String::new(), params: json!({}), hint: String::new() });
        assert_eq!(release_line("arc", unknown(), true), None);
        assert!(release_line("arc", unknown(), false).is_some_and(|l| l.contains("lock not released")));
        assert!(release_line("arc", Err(Error::Infra("reset".into())), true).is_some());
        assert_eq!(release_line("arc", Ok(()), false), None);
        // a gone archive: the release is sent all the same
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 404, r#"{"error_id":"object.not_found","params":{"id":"arc"}}"#, false);
        m.answer("DELETE /v1/locks/lk", 404, r#"{"error_id":"lock.unknown"}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Skipped(w) if w.starts_with(crate::job::GONE)));
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn on_one_filter_empty_grants_keep_the_count_and_a_grant_starts_it_again() {
        // events answer filter.unknown while the lock grants nothing: the
        // count goes on over the empty grants; a grant in between resets it
        let (m, c, cfg, work) = setup(&zip_of(&[("a.txt", b"a")]));
        assert!(cfg.events_filter.is_empty() || cfg.events_filter == cfg.filter);
        let route = format!("GET /v1/filters/{}/events", cfg.filter.trim_start_matches('@'));
        m.answer(&route, 404, r#"{"error_id":"filter.unknown"}"#, false);
        m.queue("POST /v1/locks", 200, r#"{"objects":[]}"#);
        m.queue("POST /v1/locks", 200, r#"{"objects":[]}"#);
        m.queue("POST /v1/locks", 200, r#"{"lock":"lk","mode":"write","objects":["arc"],"expires":"t"}"#);
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        let (_, lines) = crate::job::tests::said(|| run(&c, &cfg, &work, Instant::now() + Duration::from_secs(80), &stop));
        assert!(stop.load(Ordering::Relaxed), "stopped: exit code 3");
        assert_eq!(m.log().iter().filter(|l| l.starts_with(&route)).count(), 5, "2, the grant, then 3: {:?}", m.log());
        assert!(lines.iter().any(|l| l.contains("3 times in a row")), "{lines:?}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn three_404_filter_unknown_in_a_row_on_the_lock_stop_the_drone() {
        // the kernel's answer for a filter the account does not see; the lock
        // and the events share the count. A proxy's 404 never stops.
        let (m, c, cfg, work) = setup(&zip_of(&[("a.txt", b"a")]));
        m.answer("POST /v1/locks", 404, r#"{"error_id":"filter.unknown"}"#, false);
        let stop = AtomicBool::new(false);
        let (_, lines) = crate::job::tests::said(|| run(&c, &cfg, &work, Instant::now() + Duration::from_secs(40), &stop));
        assert!(stop.load(Ordering::Relaxed), "stopped: exit code 3");
        assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /v1/locks ")).count(), 3, "{:?}", m.log());
        assert!(lines.iter().any(|l| l.contains("3 times in a row") && l.contains("check the account's profile")), "{lines:?}");
        let _ = std::fs::remove_dir_all(&work);
        let (m, c, cfg, work) = setup(&zip_of(&[("a.txt", b"a")]));
        m.answer("POST /v1/locks", 404, "404 page not found", false);
        let stop = AtomicBool::new(false);
        run(&c, &cfg, &work, Instant::now() + Duration::from_secs(25), &stop);
        assert!(!stop.load(Ordering::Relaxed), "a 404 without the kernel's id is infrastructure");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_archive_read_answering_404_naming_it_counts_towards_the_gone_stop() {
        // the safeguard for an account that sees nothing; the rest the same
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/arc", 404, r#"{"error_id":"object.not_found","params":{"id":"arc"}}"#, false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE)), "{o:?}");
        assert!(m.bodies(KFAIL).is_empty() && !m.log().iter().any(|l| l.contains("/content")));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Gone));
        cfg.gone.reset();
        for i in 1..crate::job::MAX_GONE_IN_A_ROW {
            assert!(!cfg.gone.seen(&format!("other-{i}")));
        }
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Stop(w) if w.contains("check the account's profile")), "{o:?}");
        // without the id: left alone as before, not counted
        cfg.gone.reset();
        for i in 1..crate::job::MAX_GONE_IN_A_ROW {
            assert!(!cfg.gone.seen(&format!("other-{i}")));
        }
        m.answer("GET /v1/objects/arc", 404, r#"{"error_id":"object.not_found"}"#, false);
        let o = go(&c, &cfg, &work);
        assert_eq!(o, Outcome::Skipped("archive gone or not readable".into()));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Gone));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_download_answering_404_naming_the_archive_is_gone_before_anything_is_sent() {
        // kernel 0.13.0-alpha.4: an archive the account cannot see answers
        // its content so, as one that is gone
        let z = zip_of(&[("a.txt", b"a")]);
        for tx in [false, true] {
            let (m, c, cfg, work) = if tx { setup_tx(&z) } else { setup(&z) };
            m.answer_bytes(CONTENT, 404, br#"{"error_id":"object.not_found","params":{"id":"arc"}}"#);
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE)), "tx {tx}: {o:?}");
            assert!(m.bodies(KFAIL).is_empty() && m.bodies(ADD).is_empty() && m.bodies(FIN).is_empty(), "tx {tx}: nothing sent or reported");
            assert!(!m.log().iter().any(|l| l.starts_with("POST /v1/transactions")), "tx {tx}: no transaction begun");
            assert!(released(&m), "tx {tx}");
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::Gone), "tx {tx}");
            // counted: after a reset and 19 others the 20th different one stops the drone
            cfg.gone.reset();
            for i in 1..crate::job::MAX_GONE_IN_A_ROW {
                assert!(!cfg.gone.seen(&format!("other-{i}")));
            }
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Stop(w) if w.contains("check the account's profile")), "tx {tx}: {o:?}");
            assert!(m.bodies(KFAIL).is_empty(), "tx {tx}");
            let _ = std::fs::remove_dir_all(&work);
        }
        // another object named, or none: a refused read as before (counted)
        for other in [&br#"{"error_id":"object.not_found","params":{"id":"other"}}"#[..], br#"{"error_id":"object.not_found"}"#] {
            let (m, c, cfg, work) = setup(&z);
            m.answer_bytes(CONTENT, 404, other);
            let o = go(&c, &cfg, &work);
            assert!(!matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE)), "{o:?}");
            assert_eq!(m.bodies(KFAIL).len(), 1, "{o:?}");
            assert_ne!(cfg.skip.reason("arc"), Some(Reason::Gone));
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn gone_answers_in_a_row_stop_the_drone_and_a_success_starts_the_count_again() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 404, r#"{"error_id":"object.not_found","params":{"id":"arc"}}"#, false);
        // one archive gone again and again counts once
        for _ in 0..2 * crate::job::MAX_GONE_IN_A_ROW {
            assert!(matches!(go(&c, &cfg, &work), Outcome::Skipped(_)));
        }
        // a reset, then 19 others gone: the 20th different one stops the drone
        cfg.gone.reset();
        for i in 1..crate::job::MAX_GONE_IN_A_ROW {
            assert!(!cfg.gone.seen(&format!("other-{i}")));
        }
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Stop(w) if w.contains("check the account's profile")), "{o:?}");
        assert!(m.bodies(KFAIL).is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn more_files_than_the_limit_per_archive_fail_finally_before_anything_is_sent() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.max_parts = Some(1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("archive.too_large".into()));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], true);
        assert!(m.bodies(ADD).is_empty() && m.bodies(FIN).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        // at the limit: unpacked
        let (m, c, mut cfg, work) = setup(&z);
        cfg.max_parts = Some(2);
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_default_limit_follows_the_version_of_dms() {
        use crate::dms_version::{Reading, Watch, CONTRACT_MAX_PARTS, NEW_DMS_MAX_PARTS, OLD_DMS_MAX_PARTS};
        let (_m, c, mut cfg, work) = setup(&zip_of(&[("a.txt", b"a")]));
        // dms 0.7.0-alpha.11 and later: its contract, 10,000 parts; more is
        // final before the first addParts
        for v in ["0.7.0-alpha.11", "0.7.0-alpha.14"] {
            cfg.dms = Some(Arc::new(Watch::new(Reading::Version(v.into()))));
            assert!(parts_limit(&c, &cfg, CONTRACT_MAX_PARTS).is_ok(), "{v}");
            assert!(matches!(parts_limit(&c, &cfg, CONTRACT_MAX_PARTS + 1), Err(End::Package(f)) if f.error_id == "archive.too_large"), "{v}");
            assert!(matches!(parts_limit(&c, &cfg, NEW_DMS_MAX_PARTS), Err(End::Package(_))), "{v}");
        }
        // older: 1000
        cfg.dms = Some(Arc::new(Watch::new(Reading::Version("0.7.0-alpha.10".into()))));
        assert!(parts_limit(&c, &cfg, OLD_DMS_MAX_PARTS).is_ok());
        assert!(matches!(parts_limit(&c, &cfg, OLD_DMS_MAX_PARTS + 1), Err(End::Package(_))));
        // one set wins over both
        cfg.max_parts = Some(30_000);
        assert!(parts_limit(&c, &cfg, 30_000).is_ok());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_default_limit_with_a_version_not_read_rests_the_archive_never_fails_it() {
        use crate::dms_version::{Reading, Watch, OLD_DMS_MAX_PARTS};
        let names: Vec<String> = (0..=OLD_DMS_MAX_PARTS).map(|i| format!("f{i}.txt")).collect();
        let files: Vec<(&str, &[u8])> = names.iter().map(|n| (n.as_str(), b"x" as &[u8])).collect();
        let z = zip_of(&files);
        // not read at start, and not answered when read again: the archive rests
        let (m, c, mut cfg, work) = setup(&z);
        cfg.dms = Some(Arc::new(Watch::new(Reading::Unanswered("502".into()))));
        m.answer("GET /v1/modules", 503, r#"{"error_id":"server.busy"}"#, false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Infra(w) if w.starts_with(RESTING) && w.contains("not read")), "{o:?}");
        assert!(m.log().iter().any(|l| l.starts_with("GET /v1/modules")), "read again before the limit");
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(ADD).is_empty());
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Unavailable));
        let _ = std::fs::remove_dir_all(&work);
        // read again: an old dms, the limit is sure, a final failure
        let (m, c, mut cfg, work) = setup(&z);
        cfg.dms = Some(Arc::new(Watch::new(Reading::Unanswered("502".into()))));
        m.answer("GET /v1/modules", 200, r#"[{"name":"dms","version":"0.7.0-alpha.10"}]"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("archive.too_large".into()));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], true);
        let _ = std::fs::remove_dir_all(&work);
        // listed without a version: sure, a final failure without reading again
        let (m, c, mut cfg, work) = setup(&z);
        cfg.dms = Some(Arc::new(Watch::new(Reading::NoVersion("dms names no version".into()))));
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("archive.too_large".into()));
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/modules")));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_finish_dms_counts_in_steps_goes_on_with_next_until_no_more() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"after":"p5000","n":1},"counted":5000}"#);
        // a lost answer in the middle: the same call, the same key, once more
        for _ in 0..i3cm_core_client::RETRIES {
            m.queue(FIN, 502, "bad gateway");
        }
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"after":"p10000","n":2},"counted":10000,"partsDeleted":3}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        let n = fin.len();
        assert_eq!(n, 3 + i3cm_core_client::RETRIES as usize);
        assert!(fin[0].get("next").is_none());
        assert_eq!(fin[1]["next"], json!({"after": "p5000", "n": 1}));
        assert_eq!(fin[n - 2]["next"], json!({"after": "p5000", "n": 1}), "the repeat is the same call");
        assert_eq!(fin[n - 1]["next"], json!({"after": "p10000", "n": 2}));
        let mut f0 = fin[0].clone();
        f0["next"] = fin[n - 1]["next"].clone();
        assert_eq!(f0, fin[n - 1], "the same arguments plus next");
        let log = m.log();
        let keys: Vec<&str> = log.iter().filter(|l| l.starts_with(FIN)).map(|l| l.split(" idem=").nth(1).unwrap().split(' ').next().unwrap()).collect();
        assert_eq!(keys[1], keys[n - 2], "a lost answer goes again under the same key");
        let last_fin = log.iter().rposition(|l| l.starts_with(FIN)).unwrap();
        let rel: Vec<usize> = log.iter().enumerate().filter(|(_, l)| l.starts_with("DELETE /v1/locks/lk ")).map(|(i, _)| i).collect();
        assert_eq!(rel.len(), 1);
        assert!(rel[0] > last_fin, "the lock goes after the last call only");
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(ADD).len() == 2, "no addParts between the calls");
        let _ = std::fs::remove_dir_all(&work);
        // more without progress: a failure without final
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":9},"counted":5000}"#, false);
        go(&c, &cfg, &work);
        assert_eq!(m.bodies(FIN).len(), 2, "the second answer counted no more");
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k[0]["final"].as_bool(), k[0]["message"].as_str().map(|s| s.starts_with("unpack.interrupted"))), (Some(false), Some(true)));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_module_timeout_on_the_last_finish_of_an_archive_past_dms_s_limit_is_final() {
        // 25,001 files (an unpackMaxParts set above dms's limit let it through)
        let m = crate::job::test_mock();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let timeout = r#"{"error_id":"module.timeout"}"#;
        let files = crate::dms_version::NEW_DMS_MAX_PARTS + 1;
        for n in 1..=4 {
            m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": {"n": n}, "counted": n * 5000}).to_string());
        }
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":5},"counted":24000}"#);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":6},"counted":25000}"#);
        m.answer(FIN, 400, timeout, false);
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", files, false, crate::dms_version::NEW_DMS_MAX_PARTS, false);
        assert!(matches!(refusal("arc", "dms:finishUnpack", res), Err(End::Package(f)) if f.error_id == "archive.too_large"));
        assert_eq!(m.bodies(FIN).len(), 7, "not repeated");
        // a counting call of it: passing
        let m = crate::job::test_mock();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        m.answer(FIN, 400, timeout, false);
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", files, false, crate::dms_version::NEW_DMS_MAX_PARTS, false);
        assert!(!matches!(refusal("arc", "dms:finishUnpack", res), Err(End::Package(_))));
    }

    #[test]
    fn the_hard_limit_follows_the_version_of_dms_also_with_a_limit_set() {
        let (_m, c, mut cfg, work) = setup(&zip_of(&[("a.txt", b"a")]));
        cfg.max_parts = Some(20_000);
        assert_eq!(hard_limit(&c, &cfg), 25_000, "no version watched: not known");
        cfg.dms = Some(Arc::new(crate::dms_version::Watch::new(crate::dms_version::Reading::Version("0.7.0-alpha.14".into()))));
        assert_eq!(hard_limit(&c, &cfg), 10_000, "set to 20,000 on alpha.14: a timeout past 10,000 is final");
        assert!(parts_limit(&c, &cfg, 20_000).is_ok(), "the limit set still decides what is taken");
        cfg.dms = Some(Arc::new(crate::dms_version::Watch::new(crate::dms_version::Reading::Version("0.7.0-alpha.13".into()))));
        assert_eq!(hard_limit(&c, &cfg), 25_000);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn from_dms_alpha_14_on_a_last_finish_past_10000_files_is_final() {
        use crate::dms_version::{hard_max_parts, CONTRACT_MAX_PARTS};
        let timeout = r#"{"error_id":"module.timeout"}"#;
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        // 10,001 files (an unpackMaxParts set above the contract let them through)
        let files = CONTRACT_MAX_PARTS + 1;
        for (dms, fin) in [("0.7.0-alpha.14", true), ("0.7.0-alpha.13", false)] {
            let m = crate::job::test_mock();
            let mut c = Client::new(&m.base(), "t");
            c.backoff = Duration::ZERO;
            m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":5000}"#);
            m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":2},"counted":10000}"#);
            m.answer(FIN, 400, timeout, false);
            let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", files, false, hard_max_parts(Some(dms)), false);
            assert_eq!(matches!(refusal("arc", "dms:finishUnpack", res), Err(End::Package(f)) if f.error_id == "archive.too_large"), fin, "{dms}");
        }
    }

    #[test]
    fn a_module_timeout_on_the_finish_of_a_small_archive_stays_passing() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(FIN, 400, r#"{"error_id":"module.timeout"}"#, false);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(o, Outcome::Retry(_)), "{o:?}");
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], false, "counted by the kernel, not final");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn only_the_call_that_takes_the_rest_is_the_last_one() {
        assert!(is_last_call(1, 0, false, false) && is_last_call(FINISH_STEP, 0, false, false));
        assert!(!is_last_call(FINISH_STEP + 1, 0, false, false), "a counting call: its timeout stays passing");
        assert!(is_last_call(12_000, 10_000, false, false) && !is_last_call(12_000, 5_000, false, false));
        assert!(is_last_call(25_000, 20_000, false, false));
        // a dms that closes apart: only the call after the close
        assert!(!is_last_call(12_000, 10_000, true, false) && is_last_call(12_000, 12_000, true, true));
        assert!(is_last_call(12_000, 0, false, true), "a close seen counts on any dms");
        assert_eq!(finish_cap(10_000), 24);
    }

    #[test]
    fn a_refused_next_starts_the_finish_again_once_then_is_passing() {
        let z = zip_of(&[("a.txt", b"a")]);
        let bad = r#"{"error_id":"dms.bad_params","params":{"param":"next"}}"#;
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":5000}"#);
        m.queue(FIN, 400, bad);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 3);
        assert!(fin[2].get("next").is_none(), "started again without next");
        assert!(m.bodies(KFAIL).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        // refused a second time: a failure without final
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":5000}"#);
        m.queue(FIN, 400, bad);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":5000}"#);
        m.queue(FIN, 400, bad);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(o, Outcome::Retry(_)), "{o:?}");
        assert_eq!(m.bodies(FIN).len(), 4);
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k[0]["final"].as_bool(), k[0]["message"].as_str().map(|s| s.starts_with("unpack.interrupted"))), (Some(false), Some(true)));
        let _ = std::fs::remove_dir_all(&work);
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
    fn rights_refused_on_one_archive_rest_it_without_a_stop() {
        let z = zip_of(&[("a.txt", b"a")]);
        for (status, body) in [(403, r#"{"error_id":"rights.denied"}"#), (404, r#"{"error_id":"rights.denied"}"#)] {
            // the parts op
            let (m, c, cfg, work) = setup(&z);
            m.answer(ADD, status, body, false);
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(crate::job::DENIED) && s.contains("dms:unpacker")), "{status}: {o:?}");
            assert!(m.bodies(KFAIL).is_empty(), "{status}: nothing reported");
            assert!(released(&m), "{status}");
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::WriteDenied), "{status}: it rests");
            let _ = std::fs::remove_dir_all(&work);
            // the finish after the parts
            let (m, c, cfg, work) = setup(&z);
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(FIN, status, body, false);
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(crate::job::DENIED)), "{status}: {o:?}");
            assert!(m.bodies(KFAIL).is_empty() && released(&m), "{status}");
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::WriteDenied), "{status}");
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn denied_archives_stop_the_loop_only_many_in_a_row_since_a_success() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 404, r#"{"error_id":"rights.denied"}"#, false);
        let n = i3cm_core_client::MAX_DENIED_IN_A_ROW as usize;
        // a resting archive the filter offers between the new ones: each
        // request for locks takes one new archive at most (the limit grows
        // with the resting ones)
        cfg.skip.add("rest0", Reason::WriteDenied);
        let seq = std::cell::Cell::new(0);
        let lock = |id: &str| {
            seq.set(seq.get() + 1);
            m.queue("POST /v1/locks", 200, &json!({"lock": format!("lk{}", seq.get()), "mode": "write", "objects": [id], "expires": "2099-01-01T00:00:00Z"}).to_string());
        };
        let archive = |id: &str, body: String| {
            m.answer(&format!("GET /v1/objects/{id}"), 200, &body, false);
            m.answer_bytes(&format!("GET /v1/objects/{id}/content"), 200, &z);
            lock(id);
            lock("rest0");
            lock("rest0");
        };
        let denied = |id: &str| archive(id, archive_body(&z, "application/zip").replacen(r#""id":"arc""#, &format!(r#""id":"{id}""#), 1));
        // n - 1 denied, one without work (done), n denied: the n-th
        // different one since the success stops the drone
        for i in 0..n - 1 {
            denied(&format!("x{i}"));
        }
        archive("ok1", format!(r#"{{"id":"ok1","content":{{"size":1,"sha256":"{}"}},"parts":[]}}"#, sha_hex(&z)));
        for i in 0..n {
            denied(&format!("y{i}"));
        }
        let stop = AtomicBool::new(false);
        let (done, failed, _) = run(&c, &cfg, &work, Instant::now() + Duration::from_secs(60), &stop);
        assert!(stop.load(Ordering::Relaxed), "the n-th different archive since the success stops the drone");
        assert_eq!((done, failed), (1, 0));
        assert_eq!(m.bodies(ADD).len(), 2 * n - 1, "each archive once");
        assert!(m.bodies(KFAIL).is_empty());
        assert_eq!(cfg.skip.reason("x0"), Some(Reason::WriteDenied));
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
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.answer(FIN, 200, r#"{"id":"arc","parts":0}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("unpack.unexpected_answer".into()));
        let f = json_bodies(&m, KFAIL);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0]["final"], false);
        assert_eq!(f[0]["message"], "unpack.unexpected_answer");
        assert!(f[0]["log"].as_str().is_some_and(|l| l.contains("no_content")), "{}", f[0]);
        assert!(released(&m));
        assert_eq!(cfg.skip.reason("arc"), None);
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
        assert_eq!(k[0]["message"], "unpack.interrupted");
        assert!(k[0]["log"].as_str().unwrap().contains("dms.bad_params"), "{}", k[0]);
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
    const TEND: &str = "POST /v1/transactions/aaaa-1111/end";
    const TBACK: &str = "POST /v1/transactions/aaaa-1111/rollback";
    const TSTATE: &str = "GET /v1/transactions/aaaa-1111";

    fn setup_tx(content: &[u8]) -> (Mock, Client, PartConfig, std::path::PathBuf) {
        let (m, c, mut cfg, work) = setup(content);
        let mut t = TxConfig::new(&work);
        t.route = cfg.fail.fail_route.clone();
        // a deadline of a second asked, as the kernel names below: an end
        // is waited for about that long
        t.ttl = 1;
        cfg.tx = Some(t);
        let h = sha_hex(content);
        let body = format!(r#"{{"id":"arc","_version":7,"content":{{"size":{},"mediaType":"application/zip","sha256":"{h}"}},"types":[{{"type":"dms:Document"}},{{"type":"{PENDING}"}}],"parts":[{{"type":"dms:Document","attributes":{{}}}},{{"type":"{PENDING}","attributes":{{"sha256":"{h}"}}}}]}}"#, content.len());
        m.answer("GET /v1/objects/arc", 200, &body, false);
        // a deadline a second ahead: an end still `ending` is read until then
        let deadline = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now() + Duration::from_secs(1)).to_rfc3339();
        m.answer(BEGIN, 200, &json!({"id": TX, "state": "open", "deadline": deadline}).to_string(), false);
        m.answer(TEND, 200, r#"{"txn": 12, "dry_run": false}"#, false);
        m.answer(TBACK, 200, &json!({"id": TX, "state": "rolledBack"}).to_string(), false);
        m.answer(TSTATE, 200, &json!({"id": TX, "state": "open"}).to_string(), false);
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
        // begun once, with the archive's version expected; no locks of its own
        assert_eq!(json_bodies(&m, BEGIN), [json!({"ttl": 1, "expect": {"arc": 7}})]);
        let log = m.log();
        assert!(!log.iter().any(|l| l.contains("/locks ") && l.contains("/v1/transactions/")), "{log:?}");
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
        // passing: the parts op busy all the time; its ticket goes back after the rollback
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
    fn in_a_transaction_the_finish_in_steps_joins_it_and_a_gone_archive_is_rolled_back_and_done() {
        let z = zip_of(&[("a.txt", b"a")]);
        // the finish in steps: every call inside the transaction, then its end
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":5000}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 2);
        assert_eq!(fin[1]["next"], json!({"n": 1}));
        let log = m.log();
        let calls: Vec<&String> = log.iter().filter(|l| l.starts_with(FIN)).collect();
        assert!(calls.iter().all(|l| l.contains(&format!("?transaction={TX} "))), "{calls:?}");
        assert!(log.iter().rposition(|l| l.starts_with(FIN)).unwrap() < at(&log, TEND));
        assert!(m.bodies(TBACK).is_empty() && m.bodies(KFAIL).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        // the archive gone (404 naming it): rolled back first, then done without a report
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 404, r#"{"error_id":"object.not_found","params":{"id":"arc"}}"#);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE)), "{o:?}");
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, "DELETE /v1/locks/lk "), "{log:?}");
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(TEND).is_empty() && m.bodies(FIN).is_empty());
        assert!(memo_empty(&work));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Gone));
        let _ = std::fs::remove_dir_all(&work);
        // none named: not gone; rolled back, then reported as before
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 404, r#"{"error_id":"object.not_found"}"#);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        go(&c, &cfg, &work);
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, KFAIL), "{log:?}");
        assert_ne!(cfg.skip.reason("arc"), Some(Reason::Gone));
        let _ = std::fs::remove_dir_all(&work);
        // a refused next: the refusal aborted the transaction; a new round,
        // not counted, whose finish goes without next
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":5000}"#);
        m.queue(FIN, 400, r#"{"error_id":"dms.bad_params","params":{"param":"next"}}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 3);
        assert_eq!(fin[1]["next"], json!({"n": 1}));
        assert!(fin[2].get("next").is_none(), "the next round's finish goes without next");
        assert_eq!(json_bodies(&m, BEGIN).len(), 2, "a new transaction");
        let log = m.log();
        assert!(at(&log, TBACK) < log.iter().rposition(|l| l.starts_with(BEGIN)).unwrap(), "rolled back before the new round: {log:?}");
        assert_eq!(m.bodies(TEND).len(), 1);
        assert!(m.bodies(KFAIL).is_empty(), "not counted");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn in_a_transaction_a_module_timeout_on_the_finish_of_a_small_archive_rolls_back_then_is_passing() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(FIN, 400, r#"{"error_id":"module.timeout"}"#, false);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(o, Outcome::Retry(_)), "{o:?}");
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], false, "within dms's limit: passing");
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, KFAIL), "rolled back first: {log:?}");
        assert!(m.bodies(TEND).is_empty() && m.bodies(FIN).len() == 1);
        assert!(dms_calls(&m).iter().all(|(_, t)| *t), "a timeout of the finish does not fall back: {:?}", dms_calls(&m));
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_end_of_a_large_transaction_is_waited_for_long_enough() {
        // until the transaction's deadline and a margin, at least the floor
        let now = Instant::now();
        let hour = now + Duration::from_secs(3600);
        assert_eq!(end_until(now, hour), hour + END_MARGIN);
        assert!(end_until(now, hour) > now + Duration::from_secs(300), "past 300 s when the deadline is later");
        assert_eq!(end_until(now, now), now + END_AT_LEAST, "never below the floor");
        // the deadline: the begin's own time and the deadline taken, or the
        // one named when later, at most a minute past the deadline taken
        let sent = now - Duration::from_secs(2);
        assert_eq!(end_base(sent, now, 3600, None), sent + Duration::from_secs(3600), "none named");
        assert_eq!(end_base(sent, now, 3600, Some(3550)), sent + Duration::from_secs(3600), "named earlier");
        assert_eq!(end_base(sent, now, 3600, Some(3630)), now + Duration::from_secs(3630), "named later");
        assert_eq!(end_base(sent, now, 3600, Some(5 * 3600)), now + Duration::from_secs(3660), "a far deadline is clamped");
    }

    #[test]
    fn in_a_transaction_the_default_limit_with_a_version_not_read_rests_before_the_begin() {
        use crate::dms_version::{Reading, Watch, OLD_DMS_MAX_PARTS};
        let names: Vec<String> = (0..=OLD_DMS_MAX_PARTS).map(|i| format!("f{i}.txt")).collect();
        let files: Vec<(&str, &[u8])> = names.iter().map(|n| (n.as_str(), b"x" as &[u8])).collect();
        let z = zip_of(&files);
        let (m, c, mut cfg, work) = setup_tx(&z);
        cfg.dms = Some(Arc::new(Watch::new(Reading::Unanswered("502".into()))));
        m.answer("GET /v1/modules", 503, r#"{"error_id":"server.busy"}"#, false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Infra(w) if w.starts_with(RESTING)), "{o:?}");
        assert!(m.bodies(BEGIN).is_empty() && m.bodies(KFAIL).is_empty() && m.bodies(ADD).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        // read again: dms 0.7.0-alpha.10, the limit is sure: final, before the begin
        let (m, c, mut cfg, work) = setup_tx(&z);
        m.answer("GET /v1/modules", 200, r#"[{"name":"dms","version":"0.7.0-alpha.10"}]"#, false);
        cfg.dms = Some(Arc::new(Watch::new(crate::dms_version::read(&c))));
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("archive.too_large".into()));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], true);
        assert!(m.bodies(BEGIN).is_empty(), "before the begin");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_protected_begin_of_a_transaction_rests_without_a_stop() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.answer(BEGIN, 403, r#"{"error_id":"room.protected","description":"the room is protected"}"#, false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(&o, Outcome::Infra(s) if crate::job::is_protected(s)), "{o:?}");
        assert!(m.bodies(ADD).is_empty() && m.bodies(KFAIL).is_empty());
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Protected));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_begin_of_a_transaction_refused_for_rights_rests_without_a_stop() {
        let z = zip_of(&[("a.txt", b"a")]);
        for status in [403, 404] {
            let (m, c, cfg, work) = setup_tx(&z);
            m.answer(BEGIN, status, r#"{"error_id":"rights.denied"}"#, false);
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(crate::job::DENIED) && s.contains("dms:unpacker")), "{status}: {o:?}");
            assert!(m.bodies(ADD).is_empty() && m.bodies(KFAIL).is_empty(), "{status}: nothing to the kernel");
            assert!(released(&m), "{status}");
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::WriteDenied), "{status}");
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn a_refusal_for_rights_inside_a_transaction_rolls_it_back_and_rests() {
        let z = zip_of(&[("a.txt", b"a")]);
        for fin in [false, true] {
            let (m, c, cfg, work) = setup_tx(&z);
            if fin {
                missing_then_stored(&m, &["a.txt"], 1);
                m.answer(FIN, 404, r#"{"error_id":"rights.denied"}"#, false);
            } else {
                m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
                m.answer(ADD, 404, r#"{"error_id":"rights.denied"}"#, false);
            }
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(crate::job::DENIED)), "finish {fin}: {o:?}");
            let log = m.log();
            assert!(at(&log, TBACK) < at(&log, "DELETE /v1/locks/lk "), "finish {fin}: rolled back before the release: {log:?}");
            assert!(m.bodies(TEND).is_empty() && m.bodies(KFAIL).is_empty(), "finish {fin}: no end, nothing to the kernel");
            assert!(m.log().iter().any(|l| l.starts_with("POST /v1/tickets/release")), "finish {fin}: the tickets go back");
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::WriteDenied), "finish {fin}");
            assert!(memo_empty(&work), "finish {fin}");
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn a_lost_answer_of_a_ticket_call_is_asked_again_as_a_query_never_with_the_ticket() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true}]}"#);
        // the core client repeats a lost answer itself; then the drone gives it up
        for _ in 0..i3cm_core_client::RETRIES {
            m.queue(ADD, 502, "bad gateway");
        }
        // asked again: the transaction took a.txt, b.txt needs its upload
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"b.txt","id":"p2"}]}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        let n = adds.len();
        assert!(adds[n - 2]["parts"].as_array().unwrap().iter().all(is_query), "asked again as a query: {}", adds[n - 2]);
        let first: Vec<&str> = adds[1]["parts"].as_array().unwrap().iter().map(|p| p["ticket"].as_str().unwrap()).collect();
        let last: Vec<&str> = adds[n - 1]["parts"].as_array().unwrap().iter().map(|p| p["ticket"].as_str().unwrap()).collect();
        assert_eq!(last.len(), 1);
        assert!(!first.contains(&last[0]), "a new ticket for b.txt, the old one is not sent again");
        assert_eq!(uploads(&m), 3);
        assert!(m.bodies(TBACK).is_empty() && m.bodies(KFAIL).is_empty());
        // the tickets of the lost call go back after the end (used ones are gone)
        assert!(at(&m.log(), TEND) < at(&m.log(), "POST /v1/tickets/release"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_refused_end_and_the_limits_of_the_transaction_count_an_attempt() {
        let z = zip_of(&[("a.txt", b"a")]);
        for (status, body, code, fin) in [
            (409, r#"{"error_id":"tx.too_large","params":{"max":100000,"objects":100001}}"#, "archive.too_large", true),
            (409, r#"{"error_id":"tx.expired"}"#, "unpack.timeout", false),
            (409, r#"{"error_id":"dms.archive_earlier_parts"}"#, "dms.archive_earlier_parts", false),
        ] {
            let (m, c, cfg, work) = setup_tx(&z);
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(TEND, status, body, false);
            m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"aborted"}}"#, false);
            m.answer(KFAIL, 200, &kernel_answer(fin), false);
            let o = go(&c, &cfg, &work);
            assert_eq!(o, if fin { Outcome::Failed(code.into()) } else { Outcome::Retry(code.into()) }, "{body}");
            let k = json_bodies(&m, KFAIL);
            assert_eq!(k.len(), 1);
            assert_eq!(k[0]["final"], fin, "{body}");
            assert_eq!(k[0]["message"].as_str(), Some(kernel_code(code)), "{}", k[0]);
            let log = m.log();
            assert!(at(&log, TBACK) < at(&log, KFAIL));
            // the attached ticket is valid again after the abort: released
            assert_eq!(m.bodies("POST /v1/tickets/release").len(), 1, "{body}");
            // no fallback for these: nothing sent without the transaction
            assert!(dms_calls(&m).iter().all(|(_, t)| *t), "{body}: {:?}", dms_calls(&m));
            assert!(memo_empty(&work));
            let _ = std::fs::remove_dir_all(&work);
        }
        // more files than one transaction takes (dms contract 9.4: 10,000):
        // unpacked without a transaction
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, mut cfg, work) = setup_tx(&z);
        cfg.tx.as_mut().unwrap().max_parts = 2;
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        missing_then_stored(&m, &["c.txt"], 3);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(BEGIN).is_empty() && m.bodies(KFAIL).is_empty());
        assert!(!m.log().iter().any(|l| l.contains("?transaction=")), "no call inside a transaction");
        assert_eq!(unpack_tx::MAX_PARTS, 10_000);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_lock_held_inside_the_transaction_rests_and_the_drones_own_stops() {
        let z = zip_of(&[("a.txt", b"a")]);
        let held = |holder: &str| json!({"error_id": "lock.held", "params": {"id": "arc", "holder": holder, "expires": "2999-01-01T00:00:00Z"}}).to_string();
        let locks = r#"{"locks":[{"mode":"write","holder":"acc-me","mine":true,"expires":"2999-01-01T00:00:00Z"}]}"#;
        // someone else's: rolled back, not counted, it rests
        let (m, c, cfg, work) = setup_tx(&z);
        m.answer("GET /v1/objects/arc/locks", 200, locks, false);
        m.queue(ADD, 409, &held("acc-9"));
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(m) if m.starts_with(RESTING)));
        assert!(m.bodies(KFAIL).is_empty(), "not counted");
        let log = m.log();
        assert!(at(&log, TBACK) < at(&log, "DELETE /v1/locks/lk "));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::LockHeld));
        let _ = std::fs::remove_dir_all(&work);
        // the drone's own account: the kernel does not take its lock in the transaction
        let (m, c, cfg, work) = setup_tx(&z);
        m.answer("GET /v1/objects/arc/locks", 200, locks, false);
        m.queue(ADD, 409, &held("acc-me"));
        assert!(matches!(go(&c, &cfg, &work), Outcome::Stop(ref s) if s.contains("own account")));
        assert!(m.bodies(KFAIL).is_empty());
        assert_eq!(m.bodies(TBACK).len(), 1);
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
        // the own account with another transaction open (an undecided one of a sibling): it rests
        for noted in [false, true] {
            let (m, c, cfg, work) = setup_tx(&z);
            m.answer("GET /v1/objects/arc/locks", 200, locks, false);
            m.queue(ADD, 409, &held("acc-me"));
            if noted {
                unpack_tx::remember(&work.join("tx-open"), "cccc-0007", "inner-1");
                m.answer("POST /v1/transactions/cccc-0007/rollback", 409, r#"{"error_id":"tx.not_open","params":{"state":"ending"}}"#, false);
            } else {
                m.answer("GET /v1/transactions", 200, r#"{"items":[{"id":"cccc-0008","state":"open"}]}"#, false);
            }
            assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(ref s) if s.starts_with(RESTING)), "noted {noted}");
            assert!(m.bodies(KFAIL).is_empty());
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::LockHeld));
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn a_kept_part_with_other_bytes_starts_a_new_transaction_without_its_path() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(BEGIN, 200, &json!({"id": TX, "state": "open"}).to_string());
        m.queue(BEGIN, 200, &json!({"id": "bbbb-2222", "state": "open"}).to_string());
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
        // through: the note of the kept paths is gone
        assert!(unpack_tx::load_kept(&work.join("tx-kept"), "arc", &format!("sha256:{}", sha_hex(&z))).is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn kept_parts_in_more_groups_than_rounds_go_on_in_the_next_attempt() {
        let names = ["a.txt", "b.txt", "c.txt", "d.txt", "e.txt", "f.txt"];
        let files: Vec<(&str, &[u8])> = names.iter().map(|n| (*n, n.as_bytes())).collect();
        let z = zip_of(&files);
        let (m, c, mut cfg, work) = setup_tx(&z);
        cfg.batch = 1;
        for (i, n) in names.iter().take(TX_ROUNDS).enumerate() {
            m.queue(ADD, 409, &json!({"error_id": "dms.duplicate_part", "params": {"existing": [{"path": n, "id": format!("k{i}")}]}}).to_string());
        }
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("unpack.interrupted".into()));
        assert_eq!((m.bodies(BEGIN).len(), m.bodies(TBACK).len()), (TX_ROUNDS, TX_ROUNDS));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], false);
        let hash = format!("sha256:{}", sha_hex(&z));
        assert_eq!(unpack_tx::load_kept(&work.join("tx-kept"), "arc", &hash).len(), TX_ROUNDS);
        // the next attempt leaves out what the last one learnt (still frozen)
        for i in 0..TX_ROUNDS {
            m.answer(&format!("GET /v1/objects/k{i}"), 200, r#"{"frozen": true}"#, false);
        }
        missing_then_stored(&m, &["f.txt"], 9);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds[TX_ROUNDS]["parts"].as_array().unwrap().iter().map(|p| p["path"].as_str().unwrap()).collect::<Vec<_>>(), ["f.txt"]);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 1);
        assert_eq!(fin[0]["notes"].as_array().unwrap().iter().filter(|n| n["code"] == "part.kept_other_bytes").count(), TX_ROUNDS);
        assert!(unpack_tx::load_kept(&work.join("tx-kept"), "arc", &hash).is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn kept_paths_noted_before_are_checked_again() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup_tx(&z);
        let hash = format!("sha256:{}", sha_hex(&z));
        let kept: BTreeMap<String, String> = [("a.txt", "pa"), ("b.txt", "pb"), ("c.txt", "pc")].iter().map(|(p, i)| (p.to_string(), i.to_string())).collect();
        unpack_tx::save_kept(&work.join("tx-kept"), "arc", &hash, &kept);
        m.answer("GET /v1/objects/pa", 200, r#"{"id":"pa","frozen":true}"#, false);
        m.answer("GET /v1/objects/pb", 404, r#"{"error_id":"object.not_found"}"#, false);
        m.answer("GET /v1/objects/pc", 200, r#"{"id":"pc","frozen":false}"#, false);
        missing_then_stored(&m, &["b.txt", "c.txt"], 2);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds[0]["parts"].as_array().unwrap().iter().map(|p| p["path"].as_str().unwrap()).collect::<Vec<_>>(), ["b.txt", "c.txt"]);
        assert_eq!(json_bodies(&m, FIN)[0]["notes"], json!([{"code": "part.kept_other_bytes", "path": "a.txt", "id": "pa"}]));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_ticket_call_whose_key_is_still_running_is_asked_again_as_a_query() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        for _ in 0..i3cm_core_client::RETRIES {
            m.queue(ADD, 409, r#"{"error_id":"idempotency.in_progress"}"#);
        }
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert!(adds.last().unwrap()["parts"].as_array().unwrap().iter().all(is_query));
        assert!(m.bodies(TBACK).is_empty() && m.bodies(KFAIL).is_empty(), "no rollback, nothing counted");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_refused_table_of_contents_goes_in_a_new_round_without_it_and_without_a_new_upload() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 422, r#"{"error_id":"dms.unpack_payload"}"#);
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 2);
        assert!(fin[0].get("md").is_some() && fin[1].get("md").is_none(), "{fin:?}");
        assert_eq!((m.bodies(BEGIN).len(), m.bodies(TBACK).len(), m.bodies(TEND).len()), (2, 1, 1));
        assert_eq!(uploads(&m), 1, "the ticket the rollback gave back is used again");
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds[1]["parts"][0]["ticket"], adds[3]["parts"][0]["ticket"]);
        assert!(m.bodies(KFAIL).is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_end_or_a_rollback_without_an_outcome_reports_nothing_and_keeps_the_note() {
        let z = zip_of(&[("a.txt", b"a")]);
        // the end lost every time, the transaction ending: not decided
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(TEND, 502, "bad gateway", false);
        m.answer(TSTATE, 200, &json!({"id": TX, "state": "ending"}).to_string(), false);
        m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"ending"}}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(ref s) if s.starts_with(RESTING) && s.contains("not known")));
        assert!(m.bodies(KFAIL).is_empty(), "no failure while it may become valid");
        assert!(!memo_empty(&work), "noted for the next start");
        assert!(released(&m));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Unavailable));
        assert!(m.bodies("POST /v1/tickets/release").is_empty(), "the tickets stay with the transaction");
        assert!(work.join("tx-open").join(format!("{TX}.tickets")).exists(), "noted beside it");
        assert!(m.bodies(TSTATE).len() > 2, "the ending one was read until its deadline");
        // the next pick of the archive settles it first: aborted now, its tickets released
        m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"aborted"}}"#, false);
        m.answer("POST /v1/tickets/release", 200, r#"{"released": true}"#, false);
        m.answer(TEND, 200, r#"{"txn": 12}"#, false);
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let rel = m.bodies("POST /v1/tickets/release");
        assert!(rel.iter().any(|b| String::from_utf8_lossy(b).contains("\"ticket\"")), "{rel:?}");
        assert!(memo_empty(&work) && !work.join("tx-open").join(format!("{TX}.tickets")).exists());
        let _ = std::fs::remove_dir_all(&work);
        // the end lost, the rollback says committed: done after all
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(TEND, 502, "bad gateway", false);
        m.answer(TSTATE, 200, r#"{"state":"ending"}"#, false);
        m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"committed"}}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(KFAIL).is_empty() && memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
        // a final refusal, the rollback not answered: no failure either
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 422, r#"{"error_id":"dms.container_chain"}"#);
        m.answer(TBACK, 503, r#"{"error_id":"server.busy"}"#, false);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(ref s) if s.starts_with(RESTING)));
        assert!(m.bodies(KFAIL).is_empty());
        assert!(m.bodies(TBACK).len() >= 4, "tried a few times");
        assert!(!memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_begin_refused_in_a_later_round_is_not_counted() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(BEGIN, 200, &json!({"id": TX, "state": "open"}).to_string());
        m.answer(BEGIN, 503, r#"{"error_id":"server.busy"}"#, false);
        m.queue(ADD, 409, r#"{"error_id":"dms.duplicate_part","params":{"existing":[{"path":"a.txt","id":"pa"}]}}"#);
        assert!(matches!(go(&c, &cfg, &work), Outcome::Infra(_)));
        assert!(m.bodies(KFAIL).is_empty(), "the first round was rolled back, the second stored nothing");
        assert_eq!(m.bodies(TBACK).len(), 1);
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_noted_transaction_is_settled_also_before_the_path_without_one() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, mut cfg, work) = setup_tx(&z);
        // more files than one transaction takes: the path without one
        cfg.tx.as_mut().unwrap().max_parts = 1;
        unpack_tx::remember(&work.join("tx-open"), "cccc-4444", "arc");
        m.answer("POST /v1/transactions/cccc-4444/rollback", 200, r#"{"state":"rolledBack"}"#, false);
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let log = m.log();
        assert!(at(&log, "POST /v1/transactions/cccc-4444/rollback") < at(&log, ADD), "settled first: {log:?}");
        assert!(m.bodies(BEGIN).is_empty());
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_start_rolls_back_what_an_earlier_run_left_open() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        unpack_tx::remember(&work.join("tx-open"), "cccc-3333", "arc");
        m.answer("POST /v1/transactions/cccc-3333/rollback", 200, r#"{"state":"rolledBack"}"#, false);
        let stop = AtomicBool::new(true);
        run(&c, &cfg, &work, Instant::now() + Duration::from_secs(5), &stop);
        assert_eq!(m.bodies("POST /v1/transactions/cccc-3333/rollback").len(), 1);
        assert!(memo_empty(&work));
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

    /// The calls to dms, each with whether it ran inside a transaction.
    fn dms_calls(m: &Mock) -> Vec<(String, bool)> {
        m.log().iter().filter(|l| l.starts_with("POST /v1/modules/dms/ops/")).map(|l| (l.split(['?', ' ']).nth(1).unwrap_or("").to_string(), l.contains("?transaction="))).collect()
    }

    fn tickets_of(b: &Value) -> Vec<String> {
        b["parts"].as_array().unwrap().iter().filter_map(|p| p["ticket"].as_str().map(String::from)).collect()
    }

    #[test]
    fn a_module_timeout_of_the_parts_op_in_a_transaction_goes_on_without_one_in_the_same_attempt() {
        let z = zip_of(&[("a.txt", b"a")]);
        let hash = format!("sha256:{}", sha_hex(&z));
        let (m, c, cfg, work) = setup_tx(&z);
        // inside: the query, then the parts op runs past the kernel's limit
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"aborted"}}"#, false);
        // without: asked again, stored
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(KFAIL).is_empty(), "no failure booked");
        assert_eq!((m.bodies(BEGIN).len(), m.bodies(TBACK).len(), m.bodies(TEND).len()), (1, 1, 0));
        let calls = dms_calls(&m);
        assert_eq!(calls.iter().map(|(_, t)| *t).collect::<Vec<_>>(), [true, true, false, false, false], "{calls:?}");
        assert_eq!(calls[4].0, "/v1/modules/dms/ops/finishUnpack");
        let log = m.log();
        assert!(at(&log, TBACK) < log.iter().position(|l| l.starts_with(ADD) && !l.contains("?transaction=")).unwrap(), "rolled back first: {log:?}");
        // the ticket the rollback made valid again is used, not uploaded anew
        let adds = json_bodies(&m, ADD);
        assert_eq!(uploads(&m), 1);
        assert_eq!(tickets_of(&adds[1]), tickets_of(&adds[3]));
        assert!(m.bodies("POST /v1/tickets/release").is_empty());
        // the keys of the path without a transaction are its own
        let keys: Vec<String> = log.iter().filter(|l| l.starts_with(ADD)).map(|l| l.split(" idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_eq!(keys.iter().collect::<std::collections::BTreeSet<_>>().len(), keys.len(), "{keys:?}");
        assert!(memo_empty(&work));
        assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &hash).is_none(), "through: the note goes");
        let _ = std::fs::remove_dir_all(&work);

        // the path without a transaction fails as well: its own handling (a
        // passing failure), and the next attempt begins no transaction
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("module.timeout".into()));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], false);
        assert_eq!(m.bodies("POST /v1/tickets/release").len(), 1, "the ticket goes back at the end");
        assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &hash).is_some());
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(m.bodies(BEGIN).len(), 1, "no transaction in the next attempt");
        assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &hash).is_none());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_next_refused_again_and_again_in_a_transaction_costs_one_new_round_and_shows_nothing() {
        // a dms that refuses every close: a new round once, then a failure
        // without final; nothing sent without a transaction
        let z = zip_of(&[("a.txt", b"a")]);
        let hash = format!("sha256:{}", sha_hex(&z));
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        missing_then_stored(&m, &["a.txt"], 1);
        let close = r#"{"id":"arc","more":true,"next":{"after":"p1","close":true},"counted":1}"#;
        let bad = r#"{"error_id":"dms.bad_params","params":{"param":"next"}}"#;
        for _ in 0..2 {
            m.queue(FIN, 200, close);
            m.queue(FIN, 400, bad);
        }
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        let o = go(&c, &cfg, &work);
        assert!(matches!(o, Outcome::Retry(_)), "{o:?}");
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k.len(), 1);
        assert_eq!(k[0]["final"], false, "a failure without final, counted");
        assert_eq!((m.bodies(BEGIN).len(), m.bodies(TBACK).len(), m.bodies(TEND).len()), (2, 2, 0), "one new round, both rolled back");
        assert_eq!(m.bodies(FIN).len(), 4);
        assert!(dms_calls(&m).iter().all(|(_, t)| *t), "nothing without a transaction: {:?}", dms_calls(&m));
        let log = m.log();
        assert!(log.iter().rposition(|l| l.starts_with(TBACK)).unwrap() < at(&log, KFAIL), "rolled back first: {log:?}");
        assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &hash).is_none(), "no fallback noted");
        assert!(memo_empty(&work));
        // the next attempt begins a transaction again, with a new round of its own
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(m.bodies(BEGIN).len(), 3, "a transaction again");
        assert_eq!(m.bodies(TEND).len(), 1);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_reference_refused_at_the_end_goes_on_without_a_transaction_in_the_same_attempt() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, mut cfg, work) = setup_tx(&z);
        cfg.dms = Some(dms_at(crate::unpack_tx::MIN_DMS_REFERENCED));
        missing_then_stored(&m, &["a.txt"], 1);
        m.answer(TEND, 409, r#"{"error_id":"object.referenced","params":{"blockers":[],"more_hidden":true}}"#, false);
        m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"aborted"}}"#, false);
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(KFAIL).is_empty());
        assert_eq!((m.bodies(BEGIN).len(), m.bodies(TEND).len(), m.bodies(TBACK).len()), (1, 1, 1));
        let calls = dms_calls(&m);
        assert_eq!(calls.iter().map(|(_, t)| *t).collect::<Vec<_>>(), [true, true, true, false, false, false], "{calls:?}");
        let log = m.log();
        assert!(at(&log, TBACK) < log.iter().position(|l| l.starts_with(ADD) && !l.contains("?transaction=")).unwrap());
        // the ticket attached in the transaction is valid again and used
        let adds = json_bodies(&m, ADD);
        assert_eq!(uploads(&m), 1);
        assert_eq!(tickets_of(&adds[1]), tickets_of(&adds[3]));
        assert!(m.bodies("POST /v1/tickets/release").is_empty());
        assert!(released(&m));
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_unknown_outcome_of_the_transaction_never_falls_back() {
        let z = zip_of(&[("a.txt", b"a")]);
        for (end_refused, rollback) in [
            (true, (503, r#"{"error_id":"server.busy"}"#)),
            (true, (409, r#"{"error_id":"tx.not_open","params":{"state":"ending"}}"#)),
            (false, (503, r#"{"error_id":"server.busy"}"#)),
        ] {
            let (m, c, mut cfg, work) = setup_tx(&z);
            cfg.dms = Some(dms_at(crate::unpack_tx::MIN_DMS_REFERENCED));
            if end_refused {
                missing_then_stored(&m, &["a.txt"], 1);
                m.answer(TEND, 409, r#"{"error_id":"object.referenced","params":{"blockers":[],"more_hidden":true}}"#, false);
            } else {
                m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
                m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
            }
            m.answer(TBACK, rollback.0, rollback.1, false);
            let o = go(&c, &cfg, &work);
            assert!(matches!(&o, Outcome::Infra(w) if w.starts_with(RESTING)), "{o:?}");
            assert!(dms_calls(&m).iter().all(|(_, t)| *t), "nothing without the transaction: {:?}", dms_calls(&m));
            assert!(m.bodies(KFAIL).is_empty(), "nothing reported");
            assert!(!memo_empty(&work), "the transaction stays noted");
            assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &format!("sha256:{}", sha_hex(&z))).is_none());
            assert_eq!(cfg.skip.reason("arc"), Some(Reason::Unavailable));
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn a_module_timeout_of_the_parts_op_without_a_transaction_goes_again_in_halves() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 3;
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true},{"path":"c.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        missing_then_stored(&m, &["a.txt"], 1);
        // the second half times out again: halved once more
        m.queue(ADD, 200, r#"{"parts":[{"path":"b.txt","needsUpload":true},{"path":"c.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        missing_then_stored(&m, &["b.txt"], 2);
        missing_then_stored(&m, &["c.txt"], 3);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(KFAIL).is_empty());
        let adds = json_bodies(&m, ADD);
        let sent: Vec<usize> = adds.iter().map(|b| b["parts"].as_array().unwrap().len()).collect();
        assert_eq!(sent, [3, 3, 1, 1, 2, 2, 1, 1, 1, 1]);
        // the tickets of the calls that timed out are used again
        assert_eq!(uploads(&m), 3);
        assert!(m.bodies("POST /v1/tickets/release").is_empty());
        let keys: Vec<String> = m.log().iter().filter(|l| l.starts_with(ADD)).map(|l| l.split(" idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_eq!(keys.iter().collect::<std::collections::BTreeSet<_>>().len(), keys.len(), "{keys:?}");
        assert_eq!(json_bodies(&m, FIN)[0]["md"].as_str().map(|md| md.contains("`p3`")), Some(true));
        let _ = std::fs::remove_dir_all(&work);
    }

    fn dms_at(v: &str) -> Arc<crate::dms_version::Watch> {
        Arc::new(crate::dms_version::Watch::new(crate::dms_version::Reading::Version(v.into())))
    }

    #[test]
    fn a_reference_at_the_end_with_an_older_or_unknown_dms_fails_as_before() {
        let z = zip_of(&[("a.txt", b"a")]);
        for dms in [Some("0.7.0-alpha.24"), None] {
            let (m, c, mut cfg, work) = setup_tx(&z);
            cfg.dms = dms.map(dms_at);
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(TEND, 409, r#"{"error_id":"object.referenced","params":{"blockers":[],"more_hidden":true}}"#, false);
            m.answer(TBACK, 409, r#"{"error_id":"tx.not_open","params":{"state":"aborted"}}"#, false);
            m.answer(KFAIL, 200, &kernel_answer(false), false);
            assert_eq!(go(&c, &cfg, &work), Outcome::Retry("object.referenced".into()), "{dms:?}");
            assert!(dms_calls(&m).iter().all(|(_, t)| *t), "{dms:?}: {:?}", dms_calls(&m));
            assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &format!("sha256:{}", sha_hex(&z))).is_none());
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn a_module_timeout_of_the_query_in_a_transaction_falls_back() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        missing_then_stored(&m, &["a.txt"], 1);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(KFAIL).is_empty());
        assert_eq!(dms_calls(&m).iter().map(|(_, t)| *t).collect::<Vec<_>>(), [true, false, false, false]);
        assert_eq!(m.bodies(TBACK).len(), 1);
        assert_eq!(uploads(&m), 1);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_fallback_after_groups_stored_in_the_transaction_uses_their_tickets_again() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c"), ("d.txt", b"d")]);
        let (m, c, cfg, work) = setup_tx(&z);
        // inside (groups of two): the first group stored, the second's tickets time out
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        m.queue(ADD, 200, r#"{"parts":[{"path":"c.txt","needsUpload":true},{"path":"d.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        // without: rolled back, so all four asked again, in groups of one (half of --batch)
        for (i, n) in ["a.txt", "b.txt", "c.txt", "d.txt"].iter().enumerate() {
            missing_then_stored(&m, &[n], i + 1);
        }
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(KFAIL).is_empty());
        assert_eq!(uploads(&m), 4, "no new upload after the rollback");
        let adds = json_bodies(&m, ADD);
        let inside: std::collections::BTreeSet<String> = [&adds[1], &adds[3]].iter().flat_map(|b| tickets_of(b)).collect();
        let outside: std::collections::BTreeSet<String> = adds[4..].iter().flat_map(tickets_of).collect();
        assert_eq!(inside.len(), 4);
        assert_eq!(inside, outside, "the same tickets");
        assert_eq!(adds[4..].iter().map(|b| b["parts"].as_array().unwrap().len()).collect::<Vec<_>>(), [1; 8], "the fallback starts at half of --batch");
        assert!(m.bodies("POST /v1/tickets/release").is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_half_refused_otherwise_releases_its_tickets_and_the_siblings() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 3;
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true},{"path":"c.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 422, r#"{"error_id":"dms.container_chain"}"#);
        assert_eq!(go(&c, &cfg, &work), Outcome::Failed("dms.container_chain".into()));
        assert_eq!(json_bodies(&m, ADD).len(), 4, "the sibling half is not sent");
        assert_eq!(uploads(&m), 3);
        assert_eq!(m.bodies("POST /v1/tickets/release").len(), 3, "a.txt's ticket and the sibling's two");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn after_a_timeout_the_groups_are_cut_at_the_size_that_went_through() {
        let names: Vec<String> = (0..6).map(|i| format!("f{i}.txt")).collect();
        let files: Vec<(&str, &[u8])> = names.iter().map(|n| (n.as_str(), b"x" as &[u8])).collect();
        let z = zip_of(&files);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 4;
        let n: Vec<&str> = names.iter().map(String::as_str).collect();
        m.queue(ADD, 200, &json!({"parts": n[..4].iter().map(|p| json!({"path": p, "needsUpload": true})).collect::<Vec<_>>()}).to_string());
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        missing_then_stored(&m, &n[0..2], 1);
        missing_then_stored(&m, &n[2..4], 3);
        // the rest in groups of two, not four
        missing_then_stored(&m, &n[4..6], 5);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let sent: Vec<usize> = json_bodies(&m, ADD).iter().map(|b| b["parts"].as_array().unwrap().len()).collect();
        assert_eq!(sent, [4, 4, 2, 2, 2, 2, 2, 2]);
        let _ = std::fs::remove_dir_all(&work);
        // a group of one that still times out fails as before; nothing loops
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 400, r#"{"error_id":"module.timeout"}"#, false);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("module.timeout".into()));
        assert_eq!(json_bodies(&m, ADD).len(), 2, "the query of two, then the query of the first half");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_cap_doubles_after_groups_through_in_a_row() {
        let names: Vec<String> = (0..(STEP_UP as usize * 2 + 9)).map(|i| format!("f{i:03}.txt")).collect();
        let files: Vec<(&str, &[u8])> = names.iter().map(|n| (n.as_str(), b"x" as &[u8])).collect();
        let z = zip_of(&files);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 4;
        let n: Vec<&str> = names.iter().map(String::as_str).collect();
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        // halves of two, each through; groups of two until STEP_UP went through, then of three (four timed out)
        let mut i = 0;
        let mut sizes = Vec::new();
        while i < n.len() {
            let through = sizes.len() as u32;
            let size = if through < STEP_UP { 2 } else { 3 }.min(n.len() - i);
            missing_then_stored(&m, &n[i..i + size], i + 1);
            sizes.push(size);
            i += size;
        }
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let sent: Vec<usize> = json_bodies(&m, ADD).iter().skip(1).step_by(2).map(|b| b["parts"].as_array().unwrap().len()).collect();
        assert_eq!(sent, sizes);
        assert_eq!(sent.last(), Some(&3), "up, but below the 4 that timed out");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_stop_between_the_rollback_and_the_fallback_sends_nothing_without_the_transaction() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
        let stop = Arc::new(AtomicBool::new(false));
        let s2 = stop.clone();
        m.before(TBACK, move || s2.store(true, Ordering::Relaxed));
        let o = run_one(&c, &cfg, &work, &grant(), &stop);
        assert!(matches!(o, Outcome::Infra(_)), "{o:?}");
        assert!(dms_calls(&m).iter().all(|(_, t)| *t), "{:?}", dms_calls(&m));
        assert!(m.bodies(KFAIL).is_empty());
        assert_eq!(m.bodies("POST /v1/tickets/release").len(), 1, "the ticket kept for the fallback goes back");
        assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &format!("sha256:{}", sha_hex(&z))).is_none(), "no note while stopping");
        assert!(released(&m));
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_noted_later_attempt_leaves_out_the_kept_paths_and_a_success_drops_both_notes() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let hash = format!("sha256:{}", sha_hex(&z));
        let (m, c, cfg, work) = setup_tx(&z);
        let kept_dir = work.join("tx-kept");
        unpack_tx::save_kept(&kept_dir, "arc", &hash, &[("a.txt".to_string(), "pa".to_string())].into());
        unpack_tx::note_without_tx(&kept_dir, "arc", &hash, "object.referenced", None);
        m.answer("GET /v1/objects/pa", 200, r#"{"frozen": true}"#, false);
        missing_then_stored(&m, &["b.txt"], 2);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(BEGIN).is_empty());
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds[0]["parts"].as_array().unwrap().iter().map(|p| p["path"].as_str().unwrap()).collect::<Vec<_>>(), ["b.txt"]);
        assert_eq!(json_bodies(&m, FIN)[0]["notes"], json!([{"code": "part.kept_other_bytes", "path": "a.txt", "id": "pa"}]));
        assert!(unpack_tx::without_tx_noted(&kept_dir, "arc", &hash).is_none());
        assert!(unpack_tx::load_kept(&kept_dir, "arc", &hash).is_empty());
        let _ = std::fs::remove_dir_all(&work);
        // a note set, the archive settled early (no work type any more): the note goes
        let (m, c, cfg, work) = setup_tx(&z);
        unpack_tx::note_without_tx(&work.join("tx-kept"), "arc", &hash, "module.timeout", Some(unpack_tx::TIMEOUT_NOTE));
        m.answer("GET /v1/objects/arc", 200, r#"{"id":"arc","parts":[]}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(unpack_tx::without_tx_noted(&work.join("tx-kept"), "arc", &hash).is_none());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn after_a_step_up_a_timed_out_size_is_never_tried_again() {
        // (files in the group, whether its query times out), in order
        let mut steps: Vec<(usize, bool)> = vec![(4, true), (2, false), (2, false)];
        steps.extend(vec![(2, false); STEP_UP as usize - 2]);
        // stepped up to 3, not 4 (4 timed out); 3 times out too
        steps.extend([(3, true), (1, false), (2, false)]);
        steps.extend(vec![(1, false); STEP_UP as usize - 2]);
        // stepped up to 2 (below 3); and never above it again
        steps.extend(vec![(2, false); STEP_UP as usize + 2]);
        let total: usize = steps.iter().filter(|(_, t)| !t).map(|(n, _)| n).sum();
        let names: Vec<String> = (0..total).map(|i| format!("f{i:03}.txt")).collect();
        let files: Vec<(&str, &[u8])> = names.iter().map(|n| (n.as_str(), b"x" as &[u8])).collect();
        let z = zip_of(&files);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 4;
        let n: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut i = 0;
        for &(size, timeout) in &steps {
            if timeout {
                m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
            } else {
                missing_then_stored(&m, &n[i..i + size], i + 1);
                i += size;
            }
        }
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        let asked: Vec<usize> = json_bodies(&m, ADD).iter().filter(|b| b["parts"].as_array().unwrap().iter().all(is_query)).map(|b| b["parts"].as_array().unwrap().len()).collect();
        assert_eq!(asked, steps.iter().map(|(n, _)| *n).collect::<Vec<_>>());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn past_max_timeouts_the_attempt_fails_without_final_and_releases_its_tickets() {
        let names: Vec<String> = (0..32).map(|i| format!("f{i:02}.txt")).collect();
        let files: Vec<(&str, &[u8])> = names.iter().map(|n| (n.as_str(), b"x" as &[u8])).collect();
        let z = zip_of(&files);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 32;
        let n: Vec<&str> = names.iter().map(String::as_str).collect();
        // every call with tickets for two or more files times out, one file goes through
        fn plan(m: &Mock, n: &[&str], lo: usize, hi: usize, count: &mut u32, stored: &mut usize) -> bool {
            if hi - lo >= 2 {
                m.queue(ADD, 200, &json!({"parts": n[lo..hi].iter().map(|p| json!({"path": p, "needsUpload": true})).collect::<Vec<_>>()}).to_string());
                m.queue(ADD, 400, r#"{"error_id":"module.timeout"}"#);
                *count += 1;
                if *count > MAX_TIMEOUTS {
                    return true;
                }
                let mid = lo + (hi - lo) / 2;
                return plan(m, n, lo, mid, count, stored) || plan(m, n, mid, hi, count, stored);
            }
            missing_then_stored(m, &[n[lo]], lo + 1);
            *stored += 1;
            false
        }
        let (mut count, mut stored) = (0, 0);
        assert!(plan(&m, &n, 0, 32, &mut count, &mut stored), "the plan reaches the bound");
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Retry("module.timeout".into()));
        assert_eq!(json_bodies(&m, KFAIL)[0]["final"], false);
        assert_eq!(uploads(&m), 32, "uploaded once");
        assert_eq!(m.bodies("POST /v1/tickets/release").len(), 32 - stored, "the tickets of the files not stored go back");
        assert!(m.bodies(FIN).is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_end_answered_past_the_floor_but_before_the_deadline_commits() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, mut cfg, work) = setup_tx(&z);
        cfg.tx.as_mut().unwrap().ttl = 3;
        let deadline = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now() + Duration::from_secs(3)).to_rfc3339();
        m.answer(BEGIN, 200, &json!({"id": TX, "state": "open", "deadline": deadline}).to_string(), false);
        missing_then_stored(&m, &["a.txt"], 1);
        // the kernel checks each object at the end: the answer comes after
        // the floor (300 s, 300 ms in tests) and after the least wait of one
        // send (1 s), within the deadline (3 s). Waiting only the floor, as
        // before, cut it and rolled the transaction back.
        m.before(TEND, || std::thread::sleep(Duration::from_millis(1500)));
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(m.bodies(TEND).len(), 1, "sent once, not cut");
        assert!(m.bodies(TBACK).is_empty() && m.bodies(KFAIL).is_empty());
        assert!(!m.log().iter().any(|l| l.starts_with(TSTATE)), "no state read: the answer came");
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    fn fin_client(m: &Mock) -> Client {
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        c
    }

    #[test]
    fn dms_alpha_26_counts_2000_a_call_then_closes_in_a_call_of_its_own() {
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        for n in 1..=4 {
            m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": {"after": format!("p{}", n * 2000)}, "counted": n * 2000}).to_string());
        }
        let close = json!({"after": "p10000", "close": true, "at": "2026-12-28T10:00:00Z", "parts": 10_000, "bytes": 12345});
        m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": close, "counted": 10_000}).to_string());
        m.queue(FIN, 200, r#"{"id":"arc","parts":10000,"bytes":12345}"#);
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", true, "arc", 10_000, false, crate::dms_version::CONTRACT_MAX_PARTS, true);
        assert_eq!(res.unwrap().body["parts"], 10_000);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 6, "five counting calls and the close");
        assert_eq!(fin[5]["next"], close, "the close's next goes back unchanged");
        assert_eq!(fin[4]["next"], json!({"after": "p8000"}));
        let keys: Vec<String> = m.log().iter().filter(|l| l.starts_with(FIN)).map(|l| l.split(" idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_eq!(keys.iter().collect::<std::collections::BTreeSet<_>>().len(), 6, "a key per call");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk ")), "the lock goes after the last call");
        // the older dms: 5,000 a call, no close
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":5000}"#);
        m.queue(FIN, 200, r#"{"id":"arc","parts":10000}"#);
        assert!(finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 10_000, false, crate::dms_version::CONTRACT_MAX_PARTS, false).is_ok());
        assert_eq!(m.bodies(FIN).len(), 2);
    }

    #[test]
    fn dms_alpha_28_ends_the_count_in_a_call_of_its_own_even_on_a_page_boundary() {
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        for n in 1..=3 {
            m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": {"after": format!("p{}", n * 1000)}, "counted": n * 1000}).to_string());
        }
        // the last page was full: the call that ends the count counts nothing more
        let ended = json!({"counted": true});
        m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": ended, "counted": 3000}).to_string());
        let close = json!({"close": true, "at": "2026-12-29T10:00:00Z", "parts": 3000, "bytes": 99});
        m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": close, "counted": 3000}).to_string());
        m.queue(FIN, 200, r#"{"id":"arc","parts":3000,"bytes":99}"#);
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 3000, false, crate::dms_version::CONTRACT_MAX_PARTS, true);
        assert_eq!(res.unwrap().body["parts"], 3000);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 6, "three counting calls, the end of the count, the log, the close");
        assert_eq!((fin[4]["next"].clone(), fin[5]["next"].clone()), (ended, close), "each next goes back unchanged");
    }

    #[test]
    fn a_repeated_close_answered_unpack_closed_is_the_finish() {
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        let close = json!({"after": "p600", "close": true, "parts": 600, "bytes": 77});
        // the close went through, its answer was lost; the repeat meets the closed archive
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": close, "counted": 600}).to_string());
        m.answer(FIN, 409, r#"{"error_id":"dms.unpack_closed"}"#, false);
        let r = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", true, "arc", 600, false, crate::dms_version::CONTRACT_MAX_PARTS, true).unwrap();
        assert_eq!((r.body["closed"].as_bool(), r.body["parts"].as_u64(), r.body["bytes"].as_u64()), (Some(true), Some(600), Some(77)));
        assert!(done_mark(&Ok(r)).is_none(), "not a done mark: the archive counts as unpacked");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk ")));
        // through the whole attempt: done, nothing reported
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": close, "counted": 1}).to_string());
        m.answer(FIN, 409, r#"{"error_id":"dms.unpack_closed"}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert!(m.bodies(KFAIL).is_empty() && released(&m));
        assert_eq!(cfg.skip.reason("arc"), None, "unpacked, not a closed one that rests");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn unpack_closed_on_a_call_that_carried_no_close_stays_a_refusal() {
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        // on the first call, and on a counting call with a next: as before
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.answer(FIN, 409, r#"{"error_id":"dms.unpack_closed"}"#, false);
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 600, false, crate::dms_version::CONTRACT_MAX_PARTS, true);
        assert!(matches!(refusal("arc", "dms:finishUnpack", res), Err(End::Settled(Outcome::Done, _, Some(Reason::Closed)))));
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"after":"p2000"},"counted":2000}"#);
        m.answer(FIN, 409, r#"{"error_id":"dms.unpack_closed"}"#, false);
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 5000, false, crate::dms_version::CONTRACT_MAX_PARTS, true);
        assert!(matches!(refusal("arc", "dms:finishUnpack", res), Err(End::Settled(Outcome::Done, _, Some(Reason::Closed)))));
        assert_eq!(m.bodies(FIN).len(), 2);
    }

    #[test]
    fn in_a_transaction_unpack_closed_on_the_close_rolls_back_and_settles() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup_tx(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"after":"p1","close":true,"parts":1,"bytes":1},"counted":1}"#);
        m.answer(FIN, 409, r#"{"error_id":"dms.unpack_closed"}"#, false);
        assert_eq!(go(&c, &cfg, &work), Outcome::Done);
        assert_eq!(m.bodies(FIN).len(), 2);
        assert_eq!(m.bodies(TBACK).len(), 1, "the refusal aborted the transaction: rolled back");
        assert!(m.bodies(TEND).is_empty() && m.bodies(KFAIL).is_empty());
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Closed));
        assert!(memo_empty(&work));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_refused_close_starts_the_finish_again_without_next() {
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        let stale = json!({"after": "p600", "close": true, "at": "2026-12-28T10:00:00Z", "parts": 600, "bytes": 77});
        let fresh = json!({"after": "p600", "close": true, "at": "2026-12-28T10:05:00Z", "parts": 600, "bytes": 77});
        m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": stale, "counted": 600}).to_string());
        m.queue(FIN, 400, r#"{"error_id":"dms.bad_params","params":{"param":"next","hint":"not of the current content"}}"#);
        m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": fresh, "counted": 600}).to_string());
        m.queue(FIN, 200, r#"{"id":"arc","parts":600,"bytes":77}"#);
        let r = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 600, false, crate::dms_version::CONTRACT_MAX_PARTS, true).unwrap();
        assert_eq!(r.body["parts"], 600);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 4);
        assert_eq!(fin[1]["next"], stale);
        assert!(fin[2].get("next").is_none(), "the new start goes without next");
        assert_eq!(fin[3]["next"], fresh, "the new close goes back unchanged");
        let keys: Vec<String> = m.log().iter().filter(|l| l.starts_with(FIN)).map(|l| l.split(" idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_eq!(keys.iter().collect::<std::collections::BTreeSet<_>>().len(), 4, "a key per call");
    }

    #[test]
    fn a_finish_without_progress_or_closing_on_and_on_ends_passing() {
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        // the count stands still
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1},"counted":2000}"#);
        m.answer(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":2},"counted":2000}"#, false);
        assert!(matches!(finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 10_000, false, 10_000, true), Err(Error::Infra(ref s)) if s.contains("without progress")));
        assert_eq!(m.bodies(FIN).len(), 2);
        // closing again and again
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.answer(FIN, 200, r#"{"id":"arc","more":true,"next":{"close":true},"counted":600}"#, false);
        assert!(matches!(finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 600, false, 10_000, true), Err(Error::Infra(ref s)) if s.contains("still closing")));
        assert_eq!(m.bodies(FIN).len(), CLOSE_STEPS + 1);
        // no count named: bounded by the cap
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.answer(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1}}"#, false);
        assert!(matches!(finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", 1000, false, 10_000, true), Err(Error::Infra(ref s)) if s.contains("still more")));
        assert_eq!(m.bodies(FIN).len(), finish_cap(1000));
    }

    #[test]
    fn with_a_closing_dms_only_a_timeout_after_the_close_is_final() {
        let body = json!({"id": "arc", "contentHash": "sha256:00", "outcome": "ok"});
        let files = crate::dms_version::CONTRACT_MAX_PARTS + 1;
        let timeout = r#"{"error_id":"module.timeout"}"#;
        // the call that ends the count (within the last 5,000) times out: passing
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        for n in 1..=4 {
            m.queue(FIN, 200, &json!({"id": "arc", "more": true, "next": {"n": n}, "counted": n * 2000}).to_string());
        }
        m.answer(FIN, 400, timeout, false);
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", files, false, crate::dms_version::CONTRACT_MAX_PARTS, true);
        assert!(!matches!(refusal("arc", "dms:finishUnpack", res), Err(End::Package(_))));
        // the call after the close times out: final
        let m = crate::job::test_mock();
        let c = fin_client(&m);
        m.queue(FIN, 200, r#"{"id":"arc","more":true,"next":{"n":1,"close":true},"counted":10001}"#);
        m.answer(FIN, 400, timeout, false);
        let res = finish_more(&c, "dms:finishUnpack", &body, "k", "lk", false, "arc", files, false, crate::dms_version::CONTRACT_MAX_PARTS, true);
        assert!(matches!(refusal("arc", "dms:finishUnpack", res), Err(End::Package(f)) if f.error_id == "archive.too_large"));
    }
}
