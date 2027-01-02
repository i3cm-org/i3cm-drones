//! The e-invoice mode (dms 0.7.0-alpha.15 and later, its contract §10 in
//! a first form): documents of the named filter `@dms:einvoice` carry the
//! work type `dms:EInvoicePending {einvoiceSha256}`. The drone locks them,
//! reads the content with that hash, looks for an e-invoice in it (XML,
//! or XML embedded in a PDF), writes the invoice data as a part of the
//! type `einvoiceDataType` names (when one is set; written for
//! `procurement:EInvoiceData`, see `fields`), and closes the
//! work with `dms:finishEInvoice` under its lock: `found`, `none` or
//! `failed`, with notes of fixed codes. Trouble that may pass goes to the
//! kernel's `fail` (type `dms:EInvoicePending`), with `final` only for what
//! will not pass.
//!
//! The answers of `finishEInvoice` (contract 10.3): `object.not_found` is
//! gone (counted towards the stop at [`crate::job::MAX_GONE_IN_A_ROW`]);
//! `dms.einvoice_closed`, `dms.content_changed` and `dms.failure_open`
//! release the lock and report nothing; `rights.denied` and
//! `dms.bad_params` stop the drone; `lock.held` waits until the other
//! lock's `params.expires`.

pub mod child;
mod extract;
pub mod fields;
pub mod pdf;
pub mod read;

use crate::held::HeldExt;
use crate::job::{fail, infra_or_fail, is_stop, Executor, Fail, FailWith, JobConfig, Keeper, Outcome, Step, LOCK_LOST};
use crate::record::{done_mark, Streak, MISMATCHES};
use crate::skip::{Reason, SkipList};
use crate::unpack::{is_id, CONTENT_CHANGED, RESTING};
use i3cm_core_client::{idempotency_key, Error, Granted, Reply};
use i3cm_tickets::redact;
use i3cm_token::Client;
use read::{Note, Read};
use serde_json::{json, Map, Value};
use sha2::Digest;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The named filter of this contract.
pub const FILTER: &str = "@dms:einvoice";
/// The work type, the processing type of the kernel's `fail`.
pub const PENDING: &str = "dms:EInvoicePending";
/// The operation that closes the work.
pub const FINISH: &str = "dms:finishEInvoice";
/// Where the drone's rights come from: none with the account, they work only with a room.
pub const RIGHTS: &str = "the e-invoice seat at the channel room, or dms:readsEInvoices (dms 0.7: dms:einvoiceReader) with a room";
/// The tool named in the log of dms.
pub const TOOL: &str = "i3cm-einvoice";
pub const TOOL_VERSION: &str = env!("CARGO_PKG_VERSION");
/// The first dms with the work (contract §10).
pub const MIN_DMS: &str = "0.7.0-alpha.15";
/// Documents locked per round: one at a time, each under its own keeper.
pub const LOCKS: u32 = 1;
/// Refusals of rights on the data write in a row at which the drone stops.
pub const DATA_DENIED_IN_A_ROW: usize = 3;
/// Readings in a row whose child did not start, at which the drone stops.
pub const NOT_STARTED_IN_A_ROW: usize = 3;
/// Seconds a document rests whose work names other content than it has.
pub const MISMATCH_REST: u64 = 60;

/// Work naming other content than the document has, in a row per document.
static WORK_MISMATCH: std::sync::LazyLock<Streak> = std::sync::LazyLock::new(Default::default);

/// The bounds of one reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// Content bytes at most; more is a final `einvoice.too_large`.
    pub content: u64,
    /// XML bytes at most (the content or one embedded file).
    pub xml: usize,
    /// Bytes the streams of a PDF inflate to at most, together.
    pub inflate: usize,
    /// Time of one reading at most.
    pub time: Duration,
}

impl Default for Bounds {
    fn default() -> Self {
        Bounds { content: 64 << 20, xml: 16 << 20, inflate: 256 << 20, time: Duration::from_secs(30) }
    }
}

pub struct EConfig {
    pub filter: String,
    /// The filter whose events wake the drone (the lock filter without).
    pub events_filter: String,
    pub ttl: u32,
    /// The type the invoice data is written as (`ns:Type`), attached to
    /// the document; none: nothing is written (note
    /// `einvoice.data_not_stored`).
    pub data_type: Option<String>,
    pub bounds: Bounds,
    pub skip: Arc<SkipList>,
    /// The kernel's failure path (type `dms:EInvoicePending`).
    pub fail: JobConfig,
    /// The version of dms, checked before each round.
    pub dms: Option<Arc<crate::dms_version::Watch>>,
    /// Gone answers in a row.
    pub gone: Arc<crate::job::GoneStreak>,
    /// Where the content is read.
    pub reader: child::Reader,
    /// Refusals of rights on the data write in a row.
    pub data_denied: AtomicUsize,
    /// Readings whose child did not start, in a row.
    pub not_started: AtomicUsize,
}

impl EConfig {
    pub fn new(filter: &str) -> EConfig {
        let skip: Arc<SkipList> = Default::default();
        EConfig {
            filter: filter.into(),
            events_filter: String::new(),
            ttl: 300,
            data_type: None,
            bounds: Bounds::default(),
            skip: skip.clone(),
            fail: fail_config(skip),
            dms: None,
            gone: Default::default(),
            reader: if cfg!(test) { child::Reader::InProcess } else { child::Reader::child() },
            data_denied: AtomicUsize::new(0),
            not_started: AtomicUsize::new(0),
        }
    }

    /// The skip list, shared with the failure path.
    pub fn set_skip(&mut self, skip: Arc<SkipList>) {
        self.fail.skip = skip.clone();
        self.skip = skip;
    }
}

fn fail_config(skip: Arc<SkipList>) -> JobConfig {
    JobConfig {
        filter: FILTER.into(),
        events_filter: String::new(),
        worker: "einvoice".into(),
        input_op: String::new(),
        done_op: String::new(),
        fail_op: String::new(),
        done_status: String::new(),
        ttl: 300,
        budget: Duration::from_secs(300),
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

/// The reader as the job mode's executor, for the kernel's failure report
/// only: its name and its tool.
struct Reader;

impl Executor for Reader {
    fn name(&self) -> String {
        "einvoice".into()
    }
    fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, Step> {
        Err(Step::Infra("the e-invoice reader runs no jobs".into()))
    }
    fn tool(&self) -> (String, String) {
        (TOOL.into(), TOOL_VERSION.into())
    }
    /// dms's contract: the `message` is the fixed code only (all of the
    /// reader's are `einvoice.*`); the description goes to `log`.
    fn kernel_message(&self, f: &Fail) -> Option<String> {
        Some(f.error_id.clone())
    }
}

/// Whether the version of dms carries the work: refused with a line when
/// it is known to be older.
pub fn dms_fits(r: &crate::dms_version::Reading) -> Result<(), String> {
    use crate::dms_version::Reading;
    match r {
        Reading::Version(v) if crate::dms_version::at_least(v, MIN_DMS) => Ok(()),
        Reading::Version(v) => Err(format!("dms {v} has no e-invoice work: the einvoice mode needs dms {MIN_DMS} or later")),
        Reading::NoVersion(_) => Err(format!("dms names no version (taken as older): the einvoice mode needs dms {MIN_DMS} or later")),
        Reading::Unanswered(_) => Ok(()),
    }
}

/// How the work on one document ends.
enum End {
    /// Settled without a report: the outcome, a line, a rest on the list.
    Settled(Outcome, String, Option<Reason>),
    /// The content changed: it comes again with the new hash.
    ContentChanged(String),
    /// The work names other content than the document has: it rests.
    WorkMismatch(String),
    /// The machine's trouble: released, it rests (seconds, why).
    Rest(u64, String),
    /// Someone else holds the document: rests until that lock expires.
    Held(String, u64, String),
    /// A write refused for lack of rights on this document only (it may
    /// lie in a room the drone may not write): released, it rests a short
    /// while in memory; many documents in a row stop the drone.
    Denied(String),
    /// The drone's lock is gone.
    Lost(String),
    /// To the kernel: the failure, and whether it is final.
    Kernel(Fail, bool),
    Step(Step),
}

fn kernel(code: &str, what: &str, fin: bool) -> End {
    End::Kernel(Fail { refusal_final: Some(fin), ..fail(code, what) }, fin)
}

fn gone(what: &str, e: &Error, id: &str) -> End {
    if crate::job::gone_404(e, &[id]) {
        return End::Settled(Outcome::Skipped(format!("{}{what}: object.not_found", crate::job::GONE)), format!("{what}: the document is gone or not readable"), Some(Reason::Gone));
    }
    End::Settled(Outcome::Skipped(format!("{what}: gone or not readable")), String::new(), Some(Reason::Gone))
}

/// A refusal of reading the document or its content.
fn read_refused(e: Error, what: &str, id: &str) -> End {
    match e {
        ref e @ Error::Refused { status: 404, .. } => gone(what, e, id),
        e => match infra_or_fail(e, what) {
            Step::Fail(f) => End::Kernel(Fail { hint: Some(format!("{}: {}", f.error_id, f.description)), refusal_final: Some(false), ..fail("einvoice.read_refused", format!("reading the {what} was refused")) }, false),
            s => End::Step(s),
        },
    }
}

/// A refusal of `lock.held`: the other holder, and the seconds until its
/// lock expires.
fn held(e: &Error, what: &str) -> End {
    let params = match e {
        Error::Refused { params, .. } => params.clone(),
        _ => Value::Null,
    };
    let holder = params["holder"].as_str().unwrap_or("").chars().take(64).collect::<String>();
    End::Held(holder, crate::unpack_part::until_expires(&params), format!("{what}: lock.held"))
}

/// The answer of `finishEInvoice`, after the table of 10.3.
fn finish_refused(id: &str, res: Result<Reply, Error>) -> Result<Reply, End> {
    if let Some(mark) = done_mark(&res) {
        let mark = redact(&mark).chars().take(80).collect::<String>();
        return Err(End::Settled(Outcome::Done, format!("{FINISH}: done: {mark}"), Some(Reason::Closed)));
    }
    let e = match res {
        Ok(r) => return Ok(r),
        Err(e) => e,
    };
    let eid = e.error_id().to_string();
    Err(match eid.as_str() {
        "object.not_found" => gone(FINISH, &e, id),
        "dms.einvoice_closed" => End::Settled(Outcome::Done, format!("{FINISH}: {eid}"), Some(Reason::Closed)),
        "dms.failure_open" => End::Settled(Outcome::Skipped(format!("{FINISH}: {eid}")), format!("{FINISH}: {eid}: the kernel's failure stands"), Some(Reason::Closed)),
        "dms.content_changed" => End::ContentChanged(format!("{CONTENT_CHANGED}: {FINISH}")),
        "rights.denied" => End::Denied(format!("{FINISH} refused (rights.denied): the account lacks write on {PENDING} of this document ({RIGHTS})")),
        "dms.bad_params" => End::Step(Step::Stop(format!("{FINISH}: dms.bad_params, the drone's own error: {}", redact(&e.to_string())))),
        "lock.held" => held(&e, FINISH),
        // a protected room (400 or 403): never a refusal of rights
        crate::job::PROTECTED => End::Step(infra_or_fail(e, FINISH)),
        l if LOCK_LOST.contains(&l) => End::Lost(format!("{FINISH}: {eid}")),
        _ if is_stop(&e) => End::Step(Step::Stop(format!("{FINISH}: {}", redact(&e.to_string())))),
        _ if i3cm_core_client::is_denied(&e) => End::Denied(format!("{FINISH} refused ({eid}): the account lacks write on {PENDING} of this document ({RIGHTS})")),
        _ => match infra_or_fail(e, FINISH) {
            Step::Fail(f) => End::Kernel(Fail { hint: Some(format!("{}: {}", f.error_id, f.description)), refusal_final: Some(false), ..fail("einvoice.finish_refused", format!("{FINISH} was refused")) }, false),
            s => End::Step(s),
        },
    })
}

/// A writer of the content that keeps at most `max` bytes.
struct Capped {
    buf: Vec<u8>,
    max: u64,
    over: bool,
}

impl std::io::Write for Capped {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.buf.len() as u64 + b.len() as u64 > self.max {
            self.over = true;
            return Err(std::io::Error::other("content larger than allowed"));
        }
        self.buf.extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Job<'a> {
    grant: &'a Granted,
    keeper: &'a Keeper,
    stop: &'a AtomicBool,
}

impl Job<'_> {
    fn key(&self, what: &str) -> String {
        idempotency_key(&["einvoice", self.grant.object.as_str(), self.grant.lock.as_str(), what])
    }

    /// Between steps: a lost lock or a stop ends the work.
    fn go_on(&self) -> Result<(), End> {
        if self.keeper.lost() {
            return Err(End::Lost("the lock was lost while reading".into()));
        }
        if self.stop.load(Ordering::Relaxed) {
            return Err(End::Step(Step::Infra("stopping; the lock went back".into())));
        }
        Ok(())
    }
}

/// `sha256` of the document's `dms:EInvoicePending`, if it carries one.
fn pending_sha(o: &Value) -> Option<&str> {
    o["parts"].as_array()?.iter().find(|p| p["type"].as_str() == Some(PENDING))?["attributes"]["einvoiceSha256"].as_str().filter(|s| !s.is_empty())
}

fn has_part(o: &Value, ty: &str) -> bool {
    o["parts"].as_array().is_some_and(|p| p.iter().any(|p| p["type"].as_str() == Some(ty)))
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// What becomes of the invoice data on the document.
enum Data {
    /// The invoice's core: attached, replacing a part there already.
    Put(Map<String, Value>),
    /// No invoice in the new content: a part there goes.
    Clear,
}

/// The hint of a refused data write for the kernel's log: the error id and
/// the attribute it names, never the description.
fn data_hint(e: &Error) -> String {
    let attr = match e {
        Error::Refused { params, .. } => ["attribute", "attr", "name"].iter().find_map(|k| params[*k].as_str()).filter(|a| !a.is_empty() && a.len() <= 64 && a.bytes().all(|b| b.is_ascii_alphanumeric() || b"_:.-".contains(&b))),
        _ => None,
    };
    match attr {
        Some(a) => format!("{} ({a})", e.error_id()),
        None => e.error_id().to_string(),
    }
}

fn data_refused(hint: String) -> End {
    End::Kernel(Fail { hint: Some(hint), refusal_final: Some(false), ..fail("einvoice.data_refused", "writing the invoice data was refused") }, false)
}

/// Writes (or clears) the invoice data as a part of `ty` on the document,
/// in one order under the drone's lock: `attach`, after a `detach` when
/// the document has such a part already (so nothing of an earlier reading
/// stays); for [`Data::Clear`] the `detach` alone. Kept apart from the
/// rest: the type and its module are the deployment's choice.
fn write_data(client: &Client, cfg: &EConfig, job: &Job, ty: &str, mut attached: bool, data: Data) -> Result<(), End> {
    let id = job.grant.object.as_str();
    let what = format!("writing the invoice data ({ty})");
    for round in 0..2 {
        job.go_on()?;
        let mut ops = Vec::new();
        if attached {
            ops.push(json!({"op": "detach", "id": id, "type": ty}));
        }
        if let Data::Put(values) = &data {
            let present: Map<String, Value> = values.iter().filter(|(_, v)| !v.is_null()).map(|(k, v)| (k.clone(), v.clone())).collect();
            ops.push(json!({"op": "attach", "id": id, "type": ty, "values": present}));
        }
        if ops.is_empty() {
            return Ok(());
        }
        let body = json!({"ops": ops, "locks": [job.grant.lock]});
        let key = job.key(&format!("data-{}{}", if attached { "replace" } else { "attach" }, if matches!(data, Data::Clear) { "-clear" } else { "" }));
        let e = match client.post("/v1/orders", &body, Some(&key)) {
            Ok(_) => {
                cfg.data_denied.store(0, Ordering::Relaxed);
                return Ok(());
            }
            Err(e) => e,
        };
        let eid = e.error_id().to_string();
        match eid.as_str() {
            // a part attached or detached meanwhile: once the other way
            "type.already_attached" if !attached && round == 0 => attached = true,
            "type.not_attached" if attached && round == 0 => attached = false,
            "object.not_found" => return Err(gone(&what, &e, id)),
            "lock.held" => return Err(held(&e, &what)),
            // a protected room (400 or 403): not counted, not reported
            crate::job::PROTECTED => return Err(End::Step(infra_or_fail(e, &what))),
            l if LOCK_LOST.contains(&l) => return Err(End::Lost(format!("{what}: {eid}"))),
            "type.unknown" => return Err(End::Step(Step::Stop(format!("{what}: type.unknown: set einvoiceDataType to a type of an active module")))),
            _ if is_stop(&e) => return Err(End::Step(Step::Stop(format!("{what}: {}", redact(&e.to_string()))))),
            _ if eid == "rights.denied" || i3cm_core_client::is_denied(&e) => {
                let n = cfg.data_denied.fetch_add(1, Ordering::Relaxed) + 1;
                if n >= DATA_DENIED_IN_A_ROW {
                    return Err(End::Step(Step::Stop(format!("{what} refused ({eid}) {n} times in a row: the account lacks create or delete on {ty}"))));
                }
                return Err(data_refused(data_hint(&e)));
            }
            _ => {
                return Err(match infra_or_fail(e.clone(), &what) {
                    Step::Fail(_) => data_refused(data_hint(&e)),
                    s => End::Step(s),
                })
            }
        }
    }
    Err(data_refused("type.already_attached / type.not_attached twice".into()))
}

/// Works on one locked document.
fn attempt(client: &Client, cfg: &EConfig, job: &Job) -> Result<String, End> {
    let id = job.grant.object.clone();
    let o = client.get(&format!("/v1/objects/{id}")).map_err(|e| read_refused(e, "document", &id))?.body;
    let Some(want) = pending_sha(&o).map(str::to_ascii_lowercase) else {
        // read meanwhile, or a filter that lags behind
        return Err(End::Settled(Outcome::Done, format!("no {PENDING}: not up for reading"), Some(Reason::Closed)));
    };
    if !is_hex64(&want) {
        return Err(kernel("einvoice.bad_work", &format!("{PENDING} names no valid hash"), false));
    }
    let hash = format!("sha256:{want}");
    let finish = |outcome: &str, notes: Vec<Note>| -> Result<String, End> {
        job.go_on()?;
        let mut body = json!({"id": id, "contentHash": hash, "outcome": outcome, "tool": TOOL, "toolVersion": TOOL_VERSION});
        if !notes.is_empty() {
            body["notes"] = Value::Array(notes.iter().take(read::MAX_NOTES).map(Note::json).collect());
        }
        let (module, op) = FINISH.split_once(':').unwrap_or(("dms", FINISH));
        let res = client.module_op_held(module, op, &body, &job.key(&format!("finish-{outcome}")), Some((&job.grant.lock, false)));
        let r = finish_refused(&id, res)?;
        Ok(r.body["outcome"].as_str().unwrap_or(outcome).chars().take(16).collect())
    };
    if o["content"].is_null() || o["content"]["sha256"].is_null() {
        // the work without content: dms answers `done: "no_content"`
        return finish("none", vec![]);
    }
    let Some(have) = o["content"]["sha256"].as_str().filter(|h| is_hex64(h)) else {
        return Err(kernel("einvoice.bad_work", "the document's content names no valid hash", false));
    };
    if !want.eq_ignore_ascii_case(have) {
        return Err(End::WorkMismatch(format!("{CONTENT_CHANGED}: {PENDING} names other content than the document has")));
    }
    let size = o["content"]["size"].as_u64().unwrap_or(0);
    if size > cfg.bounds.content {
        return Err(kernel("einvoice.too_large", &format!("the content is larger than {} MiB", cfg.bounds.content >> 20), true));
    }
    job.go_on()?;
    let mut w = Capped { buf: Vec::new(), max: cfg.bounds.content, over: false };
    if let Err(e) = client.download(&id, &mut w) {
        if w.over {
            return Err(kernel("einvoice.too_large", &format!("the content is larger than {} MiB", cfg.bounds.content >> 20), true));
        }
        return Err(read_refused(e, "content", &id));
    }
    let got = i3cm_unpack::hex(&sha2::Sha256::digest(&w.buf));
    if got != want {
        return Err(End::Kernel(Fail { hint: Some(format!("{} bytes downloaded", w.buf.len())), refusal_final: Some(false), ..fail("einvoice.hash_mismatch", "the content downloaded has another hash than the work names") }, false));
    }
    job.go_on()?;
    let media = read::Media::of(o["content"]["mediaType"].as_str().unwrap_or(""), &w.buf);
    let ended = child::run(cfg.reader, &w.buf, media, cfg.bounds.xml, cfg.bounds.inflate, cfg.bounds.time);
    drop(w);
    if !matches!(ended, child::Ended::NotStarted(_)) {
        cfg.not_started.store(0, Ordering::Relaxed);
    }
    let r = match ended {
        child::Ended::Read(r) => r,
        child::Ended::Timeout => Read::Timeout,
        child::Ended::OutOfMemory => return Err(End::Kernel(Fail { hint: Some("the reading ran out of memory".into()), refusal_final: Some(true), ..fail("einvoice.too_complex", "the content is beyond the reader's bounds") }, true)),
        // counted by the kernel: the same document crashing again ends
        // final after the last attempt
        child::Ended::Crashed(how) => return Err(End::Kernel(Fail { hint: Some(how), refusal_final: Some(false), ..fail("einvoice.read_crashed", "the reading ended abnormally") }, false)),
        child::Ended::Stopped => return Err(End::Step(Step::Infra("the reading was stopped with the drone".into()))),
        child::Ended::NotStarted(why) => {
            let n = cfg.not_started.fetch_add(1, Ordering::Relaxed) + 1;
            if n >= NOT_STARTED_IN_A_ROW {
                return Err(End::Step(Step::Stop(format!("the reading child did not start {n} times in a row ({}): check the machine (memory, process limits, the drone's executable)", redact(&why)))));
            }
            return Err(End::Rest(MISMATCH_REST, why));
        }
    };
    // new content without an invoice: data of an earlier reading goes
    let clear = |notes: Vec<Note>, outcome: &str| -> Result<String, End> {
        if let Some(ty) = &cfg.data_type {
            if has_part(&o, ty) {
                write_data(client, cfg, job, ty, true, Data::Clear)?;
            }
        }
        finish(outcome, notes)
    };
    match r {
        Read::Timeout => Err(kernel("einvoice.timeout", &format!("reading took more than {} s", cfg.bounds.time.as_secs()), false)),
        Read::TooComplex(what) => Err(End::Kernel(Fail { hint: Some(format!("bound: {what}")), refusal_final: Some(true), ..fail("einvoice.too_complex", "the PDF is beyond the reader's bounds") }, true)),
        Read::None(mut notes) => {
            if !notes.iter().any(|n| n.code == "einvoice.none") {
                notes.insert(0, Note::code("einvoice.none"));
            }
            clear(notes, "none")
        }
        Read::Failed(notes) => clear(notes, "failed"),
        Read::Found(inv, syntax, source, mut notes) => {
            match &cfg.data_type {
                Some(ty) => write_data(client, cfg, job, ty, has_part(&o, ty), Data::Put(inv.attributes(syntax.name(), source, &hash)))?,
                None => notes.push(Note::code("einvoice.data_not_stored")),
            }
            finish("found", notes)
        }
    }
}

fn release_line(id: &str, r: Result<(), Error>, gone: bool) -> Option<String> {
    match r {
        Err(Error::Refused { status: 404, .. }) if gone => None,
        Err(e) => Some(format!("einvoice: {id}: lock not released: {}", redact(&e.to_string()))),
        Ok(()) => None,
    }
}

/// Works on one locked document (`grant.object`). Every way out releases
/// the lock.
pub fn run_one(client: &Client, cfg: &EConfig, grant: &Granted, stop: &AtomicBool) -> Outcome {
    let id = grant.object.as_str();
    let release = |gone: bool| {
        if let Some(line) = release_line(id, client.release_lock_held(&grant.lock), gone) {
            eprintln!("{line}");
        }
    };
    if !is_id(id) {
        release(false);
        return Outcome::Infra(format!("not an object id: {:?}", id.chars().take(80).collect::<String>()));
    }
    let keeper = Keeper::start(client.clone(), grant.lock.clone(), cfg.ttl);
    let job = Job { grant, keeper: &keeper, stop };
    let r = attempt(client, cfg, &job);
    drop(keeper);
    if !matches!(r, Err(End::WorkMismatch(_))) {
        WORK_MISMATCH.clear(id);
    }
    match r {
        Ok(outcome) => {
            release(false);
            eprintln!("einvoice: {id}: read, outcome {outcome}");
            Outcome::Done
        }
        Err(End::Settled(o, why, rest)) => {
            let is_gone = matches!(&o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE));
            release(rest == Some(Reason::Gone));
            if let Some(reason) = rest {
                cfg.skip.add(id, reason);
            }
            if !why.is_empty() {
                eprintln!("einvoice: {id}: settled ({}); nothing reported", redact(&why));
            }
            if is_gone && cfg.gone.seen(id) {
                return Outcome::Stop(crate::job::gone_stop_line());
            }
            o
        }
        Err(End::ContentChanged(m)) => {
            release(false);
            Outcome::Infra(m)
        }
        Err(End::WorkMismatch(m)) => {
            release(false);
            // as the part unpacker: three in a row leave it out for a while
            if WORK_MISMATCH.bump(id) >= MISMATCHES {
                WORK_MISMATCH.clear(id);
                eprintln!("einvoice: {id}: the work named other content {MISMATCHES} times in a row; left out for a while");
                cfg.skip.add(id, Reason::ContentChanging);
            } else {
                cfg.skip.add_exactly(id, Reason::HashNotMoved, MISMATCH_REST);
            }
            Outcome::Infra(m)
        }
        Err(End::Rest(secs, why)) => {
            release(false);
            cfg.skip.add_exactly(id, Reason::Unavailable, secs);
            eprintln!("einvoice: {id}: {}; nothing reported, it rests {secs} s", redact(&why));
            Outcome::Infra(format!("{RESTING}{why}"))
        }
        Err(End::Denied(why)) => {
            release(false);
            cfg.skip.add(id, Reason::WriteDenied);
            eprintln!("einvoice: {id}: {}; nothing reported, it rests {} s", redact(&why), crate::skip::REST);
            Outcome::Infra(format!("{}{why}", crate::job::DENIED))
        }
        Err(End::Held(holder, secs, why)) => {
            release(false);
            cfg.skip.add_exactly(id, Reason::LockHeld, secs);
            eprintln!("einvoice: {id}: {why} (holder {}); nothing reported, it rests {secs} s", if holder.is_empty() { "?" } else { &holder });
            Outcome::Infra(format!("{RESTING}{why}"))
        }
        Err(End::Lost(m)) => {
            release(false);
            eprintln!("einvoice: {id}: {m}; nothing reported (the kernel counts an expired lock)");
            Outcome::Infra(m)
        }
        Err(End::Kernel(f, fin)) => {
            eprintln!("einvoice: {id}: {}: {}{}", f.error_id, redact(&f.description), if fin { " (final)" } else { "" });
            crate::job::report_to_kernel(client, &cfg.fail, &Reader, grant, &f, fin)
        }
        Err(End::Step(Step::Stop(m))) => {
            release(false);
            Outcome::Stop(m)
        }
        // a protected room: nothing counted; it rests, longer each time
        Err(End::Step(Step::Infra(m))) if crate::job::is_protected(&m) => {
            release(false);
            crate::job::rest_protected(&cfg.skip, id, &m);
            Outcome::Infra(m)
        }
        Err(End::Step(Step::Infra(m))) => {
            release(false);
            Outcome::Infra(m)
        }
        // refusals are mapped to the kernel above; kept for completeness
        Err(End::Step(Step::Fail(f))) => {
            release(false);
            Outcome::Infra(format!("{}: {}", f.error_id, redact(&f.description)))
        }
    }
}

/// Releases the locks of documents on the skip list; the others in their
/// order. Halts (and gives none) when the filter offers only listed ones.
fn take_unlisted(client: &Client, skip: &SkipList, grants: Vec<Granted>, stop: &AtomicBool) -> Vec<Granted> {
    let count = grants.len();
    let mut listed = 0;
    let mut out = Vec::new();
    for g in grants {
        match skip.reason(&g.object) {
            None => {
                out.push(g);
                continue;
            }
            Some(r) if r.rests() => {}
            Some(_) => listed += 1,
        }
        let _ = client.release_lock_held(&g.lock);
    }
    if skip.after_round("einvoice", count, listed) {
        stop.store(true, Ordering::Relaxed);
        for g in out.drain(..) {
            let _ = client.release_lock_held(&g.lock);
        }
    }
    out
}

/// Whether the version of dms lets the drone take work now: a version
/// known to be older stops it; one not read yet is asked again, and no
/// work is taken until it is.
fn dms_now(cfg: &EConfig, client: &Client, stop: &AtomicBool) -> bool {
    use crate::dms_version::Reading;
    let Some(w) = &cfg.dms else { return true };
    let r = if matches!(w.last(), Reading::Unanswered(_)) { w.reread(client) } else { w.now(client) };
    if let Err(line) = dms_fits(&r) {
        eprintln!("einvoice: {line}; stopping");
        stop.store(true, Ordering::Relaxed);
        return false;
    }
    !matches!(r, Reading::Unanswered(_))
}

/// Works on documents until the deadline or `stop`. Answers (done, failed,
/// infrastructure errors).
pub fn run(client: &Client, cfg: &EConfig, deadline: Instant, stop: &AtomicBool) -> (usize, usize, usize) {
    let filters = crate::job::FilterRefusals::default();
    let (mut done, mut failed, mut infra) = (0, 0, 0);
    let denials = i3cm_core_client::Denials::default();
    let mut cursor: Option<String> = None;
    let pause = |s: u64| std::thread::sleep(Duration::from_secs(if cfg!(test) { 0 } else { s }).min(deadline.saturating_duration_since(Instant::now())));
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        if crate::dconfig::hold_while_paused(stop, deadline) {
            continue;
        }
        if !dms_now(cfg, client, stop) {
            if !stop.load(Ordering::Relaxed) {
                eprintln!("einvoice: the version of dms is not read yet; no work taken");
                pause(30);
            }
            continue;
        }
        let grants = match crate::job::lock_seen(&cfg.filter, client.lock_by_filter_held(&cfg.filter, cfg.skip.limit(LOCKS, 0), cfg.ttl)) {
            Ok(g) if g.is_empty() && crate::dconfig::noticed_empty() => continue,
            // an empty grant leaves the count of `filter.unknown` as it is
            Ok(g) if g.is_empty() => vec![],
            Ok(g) => {
                filters.ok(&cfg.filter);
                let g = take_unlisted(client, &cfg.skip, g, stop);
                if g.is_empty() {
                    if !stop.load(Ordering::Relaxed) {
                        pause(30);
                    }
                    continue;
                }
                g
            }
            Err(e) if crate::job::lock_protected(&e, &cfg.skip, "einvoice", &cfg.filter) => {
                crate::job::pause_lock_protected(stop, &cfg.filter);
                continue;
            }
            Err(e @ Error::Auth { .. }) => {
                eprintln!("einvoice: lock {}: {e}; stopping", cfg.filter, e = redact(&e.to_string()));
                stop.store(true, Ordering::Relaxed);
                break;
            }
            Err(e) if filters.refused("einvoice", &cfg.filter, "lock", &e) => {
                stop.store(true, Ordering::Relaxed);
                break;
            }
            Err(e) => {
                eprintln!("einvoice: lock {}: {e}", cfg.filter, e = redact(&e.to_string()));
                infra += 1;
                pause(10);
                continue;
            }
        };
        if grants.is_empty() {
            let ev = if cfg.events_filter.is_empty() { &cfg.filter } else { &cfg.events_filter };
            match client.wait_events(ev, cursor.as_deref(), 55) {
                Ok(e) => {
                    filters.ok(ev);
                    cursor = e.next.or(cursor);
                }
                Err(e) if e.error_id() == "events.gone" => cursor = None,
                Err(e @ Error::Auth { .. }) => {
                    eprintln!("einvoice: events {ev}: {e}; stopping", e = redact(&e.to_string()));
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                Err(e) if filters.refused("einvoice", ev, "events", &e) => {
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                Err(_) => pause(10),
            }
            continue;
        }
        let mut rest = grants.into_iter();
        let mut wait = None;
        for job in rest.by_ref() {
            let t = Instant::now();
            let o = run_one(client, cfg, &job, stop);
            crate::job::rest_if_protected(&cfg.skip, &job.object, &o);
            if o == Outcome::Done {
                crate::job::protected_over(&job.object);
            }
            match o {
                Outcome::Done => {
                    done += 1;
                    denials.ok();
                    cfg.gone.reset();
                    eprintln!("einvoice: {} done {:.1}s", job.object, t.elapsed().as_secs_f64());
                }
                Outcome::Skipped(why) => eprintln!("einvoice: {} left alone: {why}", job.object),
                Outcome::Failed(id) | Outcome::Retry(id) => {
                    failed += 1;
                    denials.ok();
                    cfg.gone.reset();
                    eprintln!("einvoice: {} failed: {id}", job.object);
                }
                Outcome::Stop(m) => {
                    eprintln!("einvoice: {} stopping: {m}", job.object, m = redact(&m));
                    stop.store(true, Ordering::Relaxed);
                }
                Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED) => {
                    eprintln!("einvoice: {} released: {m}; it comes again with the new content", job.object, m = redact(&m));
                }
                Outcome::Infra(m) if m.starts_with(RESTING) || crate::job::is_protected(&m) => {
                    infra += 1;
                    eprintln!("einvoice: {} {m}", job.object, m = redact(&m));
                }
                Outcome::Infra(m) => {
                    infra += 1;
                    eprintln!("einvoice: {} infra: {m}", job.object, m = redact(&m));
                    if m.starts_with(crate::job::DENIED) && denials.denied(&job.object) {
                        eprintln!("einvoice: rights refused on {} documents since the last success; stopping", i3cm_core_client::MAX_DENIED_IN_A_ROW);
                        stop.store(true, Ordering::Relaxed);
                    }
                    let lasting = i3cm_core_client::is_lasting(&Error::Infra(m));
                    wait = Some(if lasting { 60 } else { 10 });
                }
            }
            if stop.load(Ordering::Relaxed) || wait.is_some() {
                break;
            }
        }
        // the locks not worked on go back before a pause or a stop
        for g in rest {
            let _ = client.release_lock_held(&g.lock);
        }
        if let Some(s) = wait {
            pause(s);
        }
    }
    (done, failed, infra)
}

#[cfg(test)]
mod tests;
