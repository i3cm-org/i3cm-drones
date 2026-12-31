//! The cutting executor of the job mode (`--worker mail-cut`): a mail the
//! module could not read itself (an original above what a module may read)
//! is read here, outside the module, and reported in groups.
//!
//! Contract (per mail, all with the mail's lock):
//! * input op `{id}` → `{worker: "mail-cut", task: {id, groups, round, lastKey?,
//!   receivedAt?}, inputs: [{name: "eml", object, sha256}]}`
//! * done op, once per group from `groups + 1`: `{id, sha256, idempotencyKey,
//!   group, more?, totals?, headers?, texts?, parts, nested, warnings?, tool,
//!   toolVersion}`; `totals`, `headers` and `texts` in group 1 only,
//!   `warnings` in the group of the entry they concern (else group 1);
//!   `sha256` as the input op gave it; `headers.receivedAt` only when the
//!   task had none; `more: true` on every group but the last, which alone
//!   releases the lock
//! * fail op `{id, status: "failed" | "retry" | "restart", errorId,
//!   description, error}` (release)
//! * or, on the kernel's failure path (`--fail-with kernel`, mail's order
//!   contract), only `restart` through the fail op; a failed attempt goes to
//!   the kernel's `fail` on `mail:CutRecord` (`final` for `failed`), and a
//!   restart the module refuses (`mail.too_many_restarts`,
//!   `mail.report_to_kernel`) as well, without `final`
//!
//! The key of a group, `cut:<id>:<sha256>:<round>:<group>:<toolVersion>`, is
//! also its idempotency key at the core. A group whose answer was lost is
//! sent again with the same key and the same body (kept in
//! `pending.cut/<id>.json`), so no new tickets are made.

pub mod child;
pub mod groups;
pub mod mailread;
pub mod reader;
pub mod recheck;

use crate::job::{self, JobConfig, Outcome, Up};
use crate::skip::{Reason, TICKETS};
use child::{Desc, FileRef, Kind, Report, TextFiles};
use i3cm_core_client::{Error, Granted};
use crate::held::HeldExt;
use i3cm_token::Client;
use reader::MailReader;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The worker's name, as the input op names it.
pub const WORKER: &str = "mail-cut";
/// Counts every change to the grouping or the cutting of texts; part of
/// `toolVersion`, so a changed drone never goes on with another's groups.
pub const CUT_FORMAT: u32 = 1;
/// `--max-mail-size` by default: larger originals are not read.
pub const DEFAULT_MAX_MAIL: u64 = 512 << 20;

/// Module refusals that say the mail is not waiting for a cut any more.
/// (`mail.recheck_failed`: a re-check that failed already.)
const CLOSED_IDS: &[&str] = &["mail.not_waiting", "mail.cut_failed", "mail.recheck_failed"];
/// Refusals that hold for every mail: the account lacks the profile. A
/// refusal of rights (`rights.denied`) holds for one mail only and counts
/// towards the drone's limit of refusals in a row.
const STOP_IDS: &[&str] = &["mail.not_cutter"];
/// Refusals of a report after which the next run reads the job afresh.
const RELEASE_IDS: &[&str] = &["mail.cut_stale_round", "mail.cut_out_of_order"];
/// Refusals of a restart after which the attempt goes to the kernel (the
/// kernel's failure path only).
const KERNEL_IDS: &[&str] = &["mail.too_many_restarts", "mail.report_to_kernel"];
/// Passing refusals after which a report is sent once more at once.
const REPEAT_IDS: &[&str] = &["lock.held", "order.retry", "version.changed"];

/// Where the reading runs.
pub enum Reading {
    /// In a child process with limits (the drone's own executable).
    Child,
    /// In this process (unit tests: the test binary is no drone).
    #[cfg(test)]
    InProcess(std::sync::Arc<dyn MailReader>),
    /// Tests: the child dies with this.
    #[cfg(test)]
    Crash(String),
}

/// The cutting executor's settings.
pub struct Cutter {
    pub reading: Reading,
    /// `<library>@<revision>` of the reader.
    pub revision: String,
    pub max_mail_size: u64,
    /// The drone's stop: checked before reading and between groups. A cut
    /// that stops keeps the groups stored so far and goes on at the next
    /// group in a later run; it counts no attempt.
    pub stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Tests: set `stop` once this group was stored.
    #[cfg(test)]
    pub stop_after: Option<usize>,
}

impl Cutter {
    pub fn child(reader: &dyn MailReader, max_mail_size: u64) -> Cutter {
        Cutter { reading: Reading::Child, revision: reader.revision(), max_mail_size, stop: Default::default(), #[cfg(test)] stop_after: None }
    }

    #[cfg(test)]
    pub fn in_process(reader: std::sync::Arc<dyn MailReader>, max_mail_size: u64) -> Cutter {
        Cutter { revision: reader.revision(), reading: Reading::InProcess(reader), max_mail_size, stop: Default::default(), stop_after: None }
    }

    fn stopping(&self) -> bool {
        self.stop.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// `toolVersion`: the reader's revision and the drone's cutting format.
    pub fn tool_version(&self) -> String {
        format!("{}+f{CUT_FORMAT}", self.revision.replace(':', "_"))
    }

    fn read(&self, input: &Path, out: &Path, received_at: Option<&str>, size: u64) -> child::Outcome {
        match &self.reading {
            Reading::Child => child::run(input, out, received_at, size),
            #[cfg(test)]
            Reading::InProcess(r) => child::of_report(child::read_into(r.as_ref(), input, out, received_at, &reader::Limits::DRONE), out, size),
            #[cfg(test)]
            Reading::Crash(m) => child::Outcome::Crashed(m.clone()),
        }
    }
}

/// `tool` of every report.
pub fn tool() -> String {
    format!("i3cm-drone {WORKER} {}", env!("CARGO_PKG_VERSION"))
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Status {
    Failed,
    Retry,
    /// The module drops the groups it has and starts a new round.
    Restart,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Status::Failed => "failed",
            Status::Retry => "retry",
            Status::Restart => "restart",
        }
    }
}

/// How a cut ended short of its last report.
#[derive(Debug)]
enum End {
    /// Reported through the fail op.
    Fail(Status, String, String),
    /// Nothing written; the lock is freed; the mail comes again.
    Infra(String),
    /// Nothing written; the lock is freed; the next run reads the job afresh.
    Released(String),
    /// The module says the mail no longer waits: nothing, the lock freed.
    Closed(String),
    /// Nothing written; the lock is freed; the object rests for a while
    /// (a lost lock, work that belongs to another object).
    Rests(Reason, String),
    /// The drone has to stop (exit code 3).
    Stop(String),
    /// The original is gone or not readable for this account (404
    /// `object.not_found` naming it): nothing reported, the lock freed,
    /// the mail rests; counted towards [`job::MAX_GONE_IN_A_ROW`].
    Gone(String),
}

fn fail(status: Status, id: &str, d: impl Into<String>) -> End {
    End::Fail(status, id.into(), d.into())
}

fn of_step(cfg: &JobConfig, s: job::Step) -> End {
    match s {
        // On the kernel's path a lost lock counts no attempt, and a refusal
        // is final only as the frame decides it (`params.final`,
        // `failedIds`; never one of `retryIds`).
        job::Step::Fail(f) if kernel(cfg) && job::LOCK_LOST.contains(&f.error_id.as_str()) => End::Rests(Reason::LockHeld, format!("lock lost: {}", f.error_id)),
        job::Step::Fail(f) if kernel(cfg) => {
            let fin = !cfg.retry_ids.contains(&f.error_id) && (job::kernel_final(&f) || cfg.failed_ids.contains(&f.error_id));
            End::Fail(if fin { Status::Failed } else { Status::Retry }, f.error_id, f.description)
        }
        job::Step::Fail(f) => End::Fail(Status::Failed, f.error_id, f.description),
        job::Step::Infra(m) => End::Infra(m),
        job::Step::Stop(m) => End::Stop(m),
    }
}

/// A refusal of the module or the core on one of the ops.
fn refusal(cfg: &JobConfig, e: Error, what: &str) -> End {
    let id = e.error_id().to_string();
    if !matches!(e, Error::Infra(_)) {
        if CLOSED_IDS.contains(&id.as_str()) || cfg.closed_ids.contains(&id) {
            return End::Closed(format!("{what}: {id}"));
        }
        if STOP_IDS.contains(&id.as_str()) {
            return End::Stop(i3cm_tickets::redact(&format!("{what}: {e}")));
        }
    }
    of_step(cfg, job::infra_or_fail(e, what))
}

/// Whether failed attempts go to the kernel (mail's order contract).
pub(crate) fn kernel(cfg: &JobConfig) -> bool {
    cfg.fail_with == job::FailWith::Kernel
}

/// What the input op gave for one mail.
#[derive(Debug)]
struct Task {
    groups: u64,
    round: u64,
    last_key: Option<String>,
    received_at: Option<String>,
    object: String,
    /// As the input op gave it: sent back and part of the keys so.
    sha256: String,
    /// Bare lowercase hex, to compare with the original read.
    sha_hex: String,
}

fn task_of(input: &Value, job: &str) -> Result<Task, End> {
    let bad = |d: &str| fail(Status::Failed, "drone.bad_input", d);
    let named = input["worker"].as_str();
    if named != Some(WORKER) {
        return Err(fail(Status::Failed, "drone.worker_mismatch", format!("the job names worker {named:?}, this drone runs {WORKER:?}")));
    }
    let t = &input["task"];
    if t["id"].as_str().is_some_and(|i| i != job) {
        return Err(bad("the task names another mail"));
    }
    // No round: a module that does not speak this contract (yet); the mail
    // comes again, nothing is failed.
    let round = t["round"].as_u64().filter(|r| *r >= 1).ok_or_else(|| End::Infra(format!("{job}: the task has no round")))?;
    let groups = t["groups"].as_u64().unwrap_or(0);
    let Original { object, sha256, sha_hex } = original_of(input)?;
    let text = |k: &str| t[k].as_str().filter(|s| !s.is_empty()).map(String::from);
    Ok(Task { groups, round, last_key: text("lastKey"), received_at: text("receivedAt"), object, sha256, sha_hex })
}

/// The original a job names (`inputs[0]`).
struct Original {
    object: String,
    /// As the input op gave it: sent back and part of the keys so.
    sha256: String,
    /// Bare lowercase hex, to compare with the original read.
    sha_hex: String,
}

fn original_of(input: &Value) -> Result<Original, End> {
    let bad = |d: &str| fail(Status::Failed, "drone.bad_input", d);
    let i = &input["inputs"][0];
    let object = i["object"].as_str().filter(|o| crate::unpack::is_id(o)).ok_or_else(|| bad("the job names no original"))?.to_string();
    let sha256 = i["sha256"].as_str().filter(|s| s.len() <= 80 && s.bytes().all(|b| b.is_ascii_graphic())).ok_or_else(|| bad("the original has no sha256"))?.to_string();
    let sha_hex = sha256.trim_start_matches("sha256:").to_ascii_lowercase();
    if sha_hex.len() != 64 || !sha_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(bad("the original has no sha256"));
    }
    Ok(Original { object, sha256, sha_hex })
}

/// The `toolVersion` a group key ends with: its last segment (a
/// `toolVersion` holds no colon; the sha256 before it may).
fn key_rev(key: &str) -> Option<&str> {
    key.strip_prefix("cut:")?.rsplit_once(':').map(|(_, r)| r).filter(|r| !r.is_empty())
}

/// The key of a group (also its idempotency key at the core).
fn group_key(id: &str, t: &Task, group: usize, tool_version: &str) -> String {
    format!("cut:{id}:{}:{}:{group}:{tool_version}", t.sha256, t.round)
}

/// The mark of a cut in progress; it outlives a crash of the drone.
fn marker_path(work: &Path) -> PathBuf {
    work.join("cutting.json")
}

/// The mark's path as a C string, for the handler of SIGTERM and SIGINT.
static TERM_MARK: std::sync::atomic::AtomicPtr<libc::c_char> = std::sync::atomic::AtomicPtr::new(std::ptr::null_mut());

/// Lets a stop (SIGTERM, SIGINT) remove the mark of a running cut: a stop
/// is no crash, so the next start does not count an attempt for it.
pub fn mark_for_term(work: &Path) {
    use std::os::unix::ffi::OsStrExt;
    if let Ok(c) = std::ffi::CString::new(marker_path(work).as_os_str().as_bytes()) {
        TERM_MARK.store(c.into_raw(), std::sync::atomic::Ordering::SeqCst);
    }
}

/// Called in the signal handler: `unlink` is async-signal-safe.
pub fn unmark_on_term() {
    let p = TERM_MARK.load(std::sync::atomic::Ordering::SeqCst);
    if !p.is_null() {
        // SAFETY: `p` is a C string leaked in `mark_for_term`, never freed.
        unsafe {
            libc::unlink(p);
        }
    }
}

/// Reports kept for a repeat after a lost answer, one file per mail (a name
/// no object id can have).
fn pending_path(work: &Path, id: &str) -> PathBuf {
    work.join("pending.cut").join(format!("{id}.json"))
}

/// A report sent but not answered: its key, its body (with tickets) and the
/// sizes of those tickets (the texts' apart: the module reads them without
/// taking them).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Pending {
    key: String,
    body: Value,
    sizes: Vec<u64>,
    text_sizes: Vec<u64>,
}

impl Pending {
    fn load(work: &Path, id: &str) -> Option<Pending> {
        serde_json::from_slice(&std::fs::read(pending_path(work, id)).ok()?).ok()
    }

    fn save(&self, work: &Path, id: &str) -> Result<(), End> {
        let p = pending_path(work, id);
        let _ = std::fs::create_dir_all(p.parent().unwrap_or(work));
        let b = serde_json::to_vec(self).map_err(|e| End::Infra(format!("pending report: {e}")))?;
        i3cm_core_client::write_private(&p, &b).map_err(|e| End::Infra(format!("pending report: {e}")))
    }

    fn all_sizes(&self) -> impl Iterator<Item = u64> + '_ {
        self.sizes.iter().chain(&self.text_sizes).copied()
    }

    fn drop_file(work: &Path, id: &str) {
        let _ = std::fs::remove_file(pending_path(work, id));
    }
}

/// Writes through to a file, hashing, and refuses more than `max` bytes.
struct Capped<'a> {
    f: &'a mut std::fs::File,
    h: Sha256,
    n: u64,
    max: u64,
    over: bool,
}

impl std::io::Write for Capped<'_> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.n + b.len() as u64 > self.max {
            self.over = true;
            return Err(std::io::Error::other("larger than --max-mail-size"));
        }
        let k = self.f.write(b)?;
        self.h.update(&b[..k]);
        self.n += k as u64;
        Ok(k)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.f.flush()
    }
}

/// The cutter reports in groups, with its own keys: it runs the whole job.
impl job::Executor for Cutter {
    fn name(&self) -> String {
        WORKER.into()
    }
    fn run_own(&self, client: &Client, cfg: &JobConfig, work: &Path, job: &Granted) -> Option<Outcome> {
        Some(run_one(client, cfg, self, work, job))
    }
    fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, job::Step> {
        Err(job::Step::Infra("the cutter runs on its own".into()))
    }
    fn tool(&self) -> (String, String) {
        (tool(), self.tool_version())
    }
}

/// Works on one locked mail.
pub fn run_one(client: &Client, cfg: &JobConfig, cutter: &Cutter, work: &Path, job: &Granted) -> Outcome {
    if !crate::unpack::is_id(&job.object) {
        let _ = client.release_lock_held(&job.lock);
        return Outcome::Infra(format!("not an object id: {:?}", job.object.chars().take(80).collect::<String>()));
    }
    let _keeper = job::Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    let _ = std::fs::create_dir_all(work);
    let marker = marker_path(work);
    if let Err(e) = i3cm_core_client::write_private(&marker, json!({"id": job.object}).to_string().as_bytes()) {
        let _ = client.release_lock_held(&job.lock);
        return Outcome::Infra(format!("mark of the cut: {e}"));
    }
    // A stop sets its mark before it removes the cut's: a mark written after
    // that removal is seen here and goes again.
    if crate::held::global().stopping() {
        let _ = std::fs::remove_file(&marker);
        let _ = client.release_lock_held(&job.lock);
        return Outcome::Infra(format!("{}; not cut", crate::held::STOPS));
    }
    let dir = work.join(format!("cut-{}", job.object));
    let _ = std::fs::remove_dir_all(&dir);
    let r = cut(client, cfg, cutter, work, &dir, job);
    let _ = std::fs::remove_dir_all(&dir);
    // The module closed the mail (after a last report whose answer was lost,
    // or another drone): a kept report goes nowhere.
    if let Err(End::Closed(_)) = &r {
        if let Some(p) = Pending::load(work, &job.object) {
            job::drop_uploads("cut", "the mail was closed before the report was answered", p.text_sizes.iter().copied());
            Pending::drop_file(work, &job.object);
        }
    }
    let o = settle(client, cfg, cutter, work, job, r);
    let _ = std::fs::remove_file(&marker);
    o
}

/// The cut of one mail up to its last report.
fn cut(client: &Client, cfg: &JobConfig, cutter: &Cutter, work: &Path, dir: &Path, job: &Granted) -> Result<(), End> {
    let id = job.object.as_str();
    let (m, op) = job::split_op(&cfg.input_op);
    let input = client.module_op_held(m, op, &json!({"id": id}), &job::job_key(job, "input"), Some((&job.lock, false))).map_err(|e| refusal(cfg, e, &cfg.input_op))?.body;
    let task = task_of(&input, id)?;
    let tool_version = cutter.tool_version();
    // Groups of another reading are not continued: the module starts again.
    if task.groups > 0 && task.last_key.as_deref().and_then(key_rev) != Some(tool_version.as_str()) {
        return Err(fail(Status::Restart, "cut.parser_changed", format!("the module has {} groups from {:?}, this drone reads with {tool_version}", task.groups, task.last_key.as_deref().and_then(key_rev).unwrap_or("?"))));
    }
    let meta = client.get(&format!("/v1/objects/{}", task.object)).map_err(|e| refusal(cfg, e, &format!("original {}", task.object)))?;
    if let Some(size) = meta.body["content"]["size"].as_u64().filter(|s| *s > cutter.max_mail_size) {
        return Err(too_large(&size.to_string(), cutter.max_mail_size));
    }
    if cutter.stopping() {
        return Err(End::Infra(format!("{id}: the drone stops; the cut waits for a later run")));
    }
    std::fs::create_dir_all(dir.join("out")).map_err(|e| End::Infra(format!("work dir: {e}")))?;
    let eml = dir.join("eml");
    let size = download(client, cfg, &task.object, &task.sha256, &task.sha_hex, &eml, cutter.max_mail_size)?;
    let report = match cutter.read(&eml, &dir.join("out"), task.received_at.as_deref(), size) {
        child::Outcome::Read(r) => *r,
        child::Outcome::Mail(w) => return Err(fail(Status::Failed, &w.error_id, w.detail)),
        child::Outcome::Crashed(d) => return Err(fail(Status::Retry, "cut.crashed", d)),
        child::Outcome::Infra(m) => return Err(End::Infra(m)),
    };
    let _ = std::fs::remove_file(&eml);
    let mut report = report;
    groups::sort(&mut report.entries);
    let plan = groups::plan(&report.entries, report.texts.ticket_bytes());
    let total = plan.len();
    if task.groups as usize >= total {
        return Err(fail(Status::Restart, "cut.parser_changed", format!("the module has {} groups, this reading gives {total}", task.groups)));
    }
    // A report kept for another key is of no use now: the module took it
    // (its answer was lost), or it belongs to an earlier round.
    if let Some(p) = Pending::load(work, id).filter(|p| p.key != group_key(id, &task, task.groups as usize + 1, &tool_version)) {
        if task.groups > 0 && p.key == group_key(id, &task, task.groups as usize, &tool_version) {
            job::drop_uploads("cut", "text ticket, read by mail without consuming", p.text_sizes.iter().copied());
        } else {
            job::drop_uploads("cut", "a report of an earlier round, not sent again", p.all_sizes());
        }
        Pending::drop_file(work, id);
    }
    let out = dir.join("out");
    let ctx = Ctx { client, cfg, job, work, out: &out, task: &task, report: &report, tool_version: &tool_version, plan: &plan, total };
    for (n, range) in plan.iter().enumerate().skip(task.groups as usize) {
        // Between groups: the groups stored stay, the next run goes on with
        // the next one (no attempt counted, the lock freed, the mark gone).
        if n > task.groups as usize && cutter.stopping() {
            return Err(End::Infra(format!("{id}: the drone stops after group {n} of {total}; the next run goes on with group {}", n + 1)));
        }
        ctx.send_group(n + 1, range.clone())?;
        #[cfg(test)]
        if cutter.stop_after == Some(n + 1) {
            cutter.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    Ok(())
}

fn too_large(size: &str, max: u64) -> End {
    fail(Status::Failed, "cut.too_large", format!("the original has {size} bytes; this drone reads at most {} MiB (--max-mail-size)", max >> 20))
}

/// Downloads the original, checks its size and its sha256; its size.
fn download(client: &Client, cfg: &JobConfig, object: &str, sha256: &str, sha_hex: &str, to: &Path, max: u64) -> Result<u64, End> {
    let mut f = std::fs::File::create(to).map_err(|e| End::Infra(format!("work file: {e}")))?;
    let mut w = Capped { f: &mut f, h: Sha256::new(), n: 0, max, over: false };
    let r = client.download(object, &mut w);
    if w.over {
        return Err(too_large(&format!("more than {max}"), max));
    }
    // kernel 0.13.0-alpha.4: 404 naming the original for one the account
    // cannot see, as for one that is gone
    r.map_err(|e| if job::gone_404(&e, &[object]) { End::Gone(format!("{}content of {object}: object.not_found", job::GONE)) } else { refusal(cfg, e, &format!("content of {object}")) })?;
    let got = child::hex(&w.h.finalize());
    let n = w.n;
    if got != sha_hex {
        return Err(fail(Status::Retry, "drone.input_changed", format!("the original {object} read has sha256 {got}, the job names {sha256}")));
    }
    Ok(n)
}

/// What the reports of one mail share.
struct Ctx<'a> {
    client: &'a Client,
    cfg: &'a JobConfig,
    job: &'a Granted,
    work: &'a Path,
    out: &'a Path,
    task: &'a Task,
    report: &'a Report,
    tool_version: &'a str,
    plan: &'a [std::ops::Range<usize>],
    total: usize,
}

/// Tickets uploaded for one report.
#[derive(Default)]
struct Uploads {
    sizes: Vec<u64>,
    text_sizes: Vec<u64>,
}

impl Ctx<'_> {
    /// Uploads one file of the child. An upload never fails the mail.
    fn upload(&self, ups: &mut Uploads, f: &FileRef, media_type: &str, filename: &str, text: bool) -> Result<Up, End> {
        match self.client.upload(&self.out.join(&f.file), &f.sha256, Some(media_type), Some(&job::upload_name(filename)), None, &mut |_| {}) {
            Ok(u) => {
                let u = Up::from(u);
                let sizes = if text { &mut ups.text_sizes } else { &mut ups.sizes };
                sizes.push(u.size);
                Ok(u)
            }
            Err(e) => {
                if let Error::Infra(m) = &e {
                    i3cm_tickets::interrupted("cut", m, f.size);
                }
                if job::is_stop(&e) {
                    return Err(End::Stop(i3cm_tickets::redact(&format!("upload: {e}"))));
                }
                Err(End::Infra(i3cm_tickets::redact(&format!("upload: {e}"))))
            }
        }
    }

    /// The group a warning goes with: that of the entry its path names, or
    /// of the nearest entry above it; else group 1.
    fn group_of(&self, w: &reader::Warning) -> usize {
        let Some(p) = w.path.as_deref() else { return 1 };
        let above = |e: &&Desc| p == e.path || p.strip_prefix(e.path.as_str()).is_some_and(|rest| rest.starts_with('.'));
        let Some(i) = self.report.entries.iter().enumerate().filter(|(_, e)| above(e)).max_by_key(|(_, e)| e.path.len()).map(|(i, _)| i) else { return 1 };
        self.plan.iter().position(|r| r.contains(&i)).map_or(1, |n| n + 1)
    }

    /// `{txt?, html?}`: inline up to 64 KiB, else a ticket.
    fn texts(&self, ups: &mut Uploads, t: &TextFiles) -> Result<Value, End> {
        let mut o = Map::new();
        for (k, f, mt) in [("txt", &t.txt, "text/plain"), ("html", &t.html, "text/html")] {
            let Some(f) = f else { continue };
            if f.size <= child::TEXT_INLINE {
                let s = std::fs::read(self.out.join(&f.file)).ok().and_then(|b| String::from_utf8(b).ok()).ok_or_else(|| End::Infra(format!("text {} not readable", f.file)))?;
                o.insert(k.into(), json!(s));
            } else {
                let u = self.upload(ups, f, mt, &format!("body.{k}"), true)?;
                o.insert(k.into(), json!({"ticket": u.ticket.as_str()}));
            }
        }
        Ok(Value::Object(o))
    }

    /// The body of group `g` with its uploads.
    fn body(&self, g: usize, range: std::ops::Range<usize>, key: &str, ups: &mut Uploads) -> Result<Value, End> {
        let r = self.report;
        let mut b = json!({"id": self.job.object, "sha256": self.task.sha256, "idempotencyKey": key, "group": g, "tool": tool(), "toolVersion": self.tool_version});
        if g < self.total {
            b["more"] = json!(true);
        }
        if g == 1 {
            let parts = r.entries.iter().filter(|e| e.kind == Kind::Part).count();
            b["totals"] = json!({"parts": parts, "nested": r.entries.len() - parts, "groups": self.total});
            let mut header = r.header.clone();
            // The module keeps the time it has from the import.
            if self.task.received_at.is_some() {
                header.received_at = None;
            }
            b["headers"] = json!(header);
            b["texts"] = self.texts(ups, &r.texts)?;
        }
        let warnings: Vec<Value> = r.warnings.iter().filter(|w| self.group_of(w) == g).map(|w| json!({"errorId": w.error_id, "detail": w.detail})).collect();
        if !warnings.is_empty() {
            b["warnings"] = Value::Array(warnings);
        }
        let (mut parts, mut nested) = (Vec::new(), Vec::new());
        for e in &r.entries[range] {
            match e.kind {
                Kind::Part => parts.push(self.part(ups, e)?),
                Kind::Nested => nested.push(self.nested(ups, e)?),
            }
        }
        b["parts"] = Value::Array(parts);
        b["nested"] = Value::Array(nested);
        Ok(b)
    }

    fn part(&self, ups: &mut Uploads, e: &Desc) -> Result<Value, End> {
        let u = self.upload(ups, &e.file, &e.media_type, &e.filename, false)?;
        let mut p = json!({"path": e.path, "ticket": u.ticket.as_str(), "filename": e.filename, "mediaType": e.media_type, "size": e.file.size, "sha256": e.file.sha256, "inline": e.inline});
        if let Some(c) = &e.content_id {
            p["contentId"] = json!(c);
        }
        Ok(p)
    }

    fn nested(&self, ups: &mut Uploads, e: &Desc) -> Result<Value, End> {
        let u = self.upload(ups, &e.file, "message/rfc822", &e.filename, false)?;
        let mut n = json!({"path": e.path, "ticket": u.ticket.as_str(), "filename": e.filename, "size": e.file.size, "sha256": e.file.sha256, "headers": e.header});
        let t = self.texts(ups, &e.texts)?;
        if t.as_object().is_some_and(|o| !o.is_empty()) {
            n["texts"] = t;
        }
        Ok(n)
    }

    /// Uploads and reports group `g`; the last one releases the lock.
    fn send_group(&self, g: usize, range: std::ops::Range<usize>) -> Result<(), End> {
        let id = self.job.object.as_str();
        let key = group_key(id, self.task, g, self.tool_version);
        let last = g == self.total;
        // The same key after a lost answer: the same body, no new tickets.
        let pending = match Pending::load(self.work, id).filter(|p| p.key == key) {
            Some(p) => {
                job::say(format!("cut: {id} group {g}: sent again as before"));
                p
            }
            None => {
                let mut ups = Uploads::default();
                // Tickets made for a report that is not made are forgotten,
                // its text tickets with them.
                let body = match self.body(g, range, &key, &mut ups) {
                    Ok(b) => b,
                    Err(e) => {
                        job::drop_uploads("cut", "the report could not be made", ups.sizes.iter().chain(&ups.text_sizes).copied());
                        return Err(e);
                    }
                };
                let p = Pending { key: key.clone(), body, sizes: ups.sizes, text_sizes: ups.text_sizes };
                if let Err(e) = p.save(self.work, id) {
                    job::drop_uploads("cut", "the report could not be kept", p.all_sizes());
                    return Err(e);
                }
                p
            }
        };
        let (m, op) = job::split_op(&self.cfg.done_op);
        let send = || self.client.module_op_held(m, op, &pending.body, &key, Some((&self.job.lock, last)));
        let mut r = send();
        if matches!(&r, Err(e) if REPEAT_IDS.contains(&e.error_id())) {
            std::thread::sleep(Duration::from_secs(if cfg!(test) { 0 } else { 2 }));
            r = send();
        }
        let e = match r {
            Ok(rep) => {
                job::log_warnings(id, &self.cfg.done_op, &rep.body);
                Pending::drop_file(self.work, id);
                job::drop_uploads("cut", "text ticket, read by mail without consuming", pending.text_sizes.iter().copied());
                TICKETS.ok(id);
                return Ok(());
            }
            Err(e) => e,
        };
        let eid = e.error_id().to_string();
        let what = format!("{} group {g}", self.cfg.done_op);
        // A protected room (400 or 403): nothing taken, the tickets still
        // ours; the kept report goes again under the same key after a
        // rest, without new uploads (a ticket expired meanwhile:
        // ticket.invalid, then new uploads).
        if eid == job::PROTECTED {
            return Err(End::Infra(job::protected_line(&what, &e)));
        }
        // Maybe run, or not run but the tickets still ours: the same body
        // goes again under the same key.
        if matches!(e, Error::Infra(_)) || eid == "idempotency.in_progress" || REPEAT_IDS.contains(&eid.as_str()) || eid == "tenant.busy" {
            return Err(End::Infra(i3cm_tickets::redact(&format!("{what}: {e}"))));
        }
        // Refused: nothing was taken.
        Pending::drop_file(self.work, id);
        job::drop_uploads("cut", &format!("{} refused", self.cfg.done_op), pending.all_sizes());
        if i3cm_core_client::is_ticket_invalid(&e) {
            let t = TICKETS.invalid(id);
            if t.stop {
                return Err(End::Stop(format!("ticket.invalid on {} jobs in a row", i3cm_core_client::MAX_DENIED_IN_A_ROW)));
            }
            if t.twice {
                self.cfg.skip.add(id, Reason::TicketInvalid);
                return Err(fail(Status::Retry, "drone.ticket_invalid", format!("{what}: ticket.invalid twice in a row")));
            }
            return Err(End::Infra(format!("{what}: ticket.invalid")));
        }
        if eid == "idempotency.conflict" {
            // Another body under the key: it stays taken for a while.
            self.cfg.skip.add(id, Reason::KeyTaken);
            return Err(End::Infra(format!("{what}: idempotency.conflict")));
        }
        match eid.as_str() {
            // The original is fixed, so this should not be; a retry counts an
            // attempt at the module, and the third ends the cut.
            "mail.content_changed" => Err(fail(Status::Retry, &eid, format!("{what}: the module says the mail changed although the original is fixed"))),
            i if RELEASE_IDS.contains(&i) => Err(End::Released(format!("{what}: {i}"))),
            "mail.cut_incomplete" => Err(fail(Status::Retry, &eid, format!("{what}: the module misses entries of earlier groups"))),
            // An upload whose bytes do not match the reported size and hash:
            // the next attempt uploads anew.
            "mail.part_mismatch" => Err(fail(Status::Retry, &eid, format!("{what}: an upload does not match its size and sha256"))),
            "mail.cut_too_large" | "mail.bad_params" => Err(fail(Status::Failed, &eid, i3cm_tickets::redact(&format!("{what}: {e}")))),
            _ => Err(refusal(self.cfg, e, &what)),
        }
    }
}

/// Reports how a cut ended and frees what is left.
fn settle(client: &Client, cfg: &JobConfig, exec: &dyn job::Executor, work: &Path, job: &Granted, r: Result<(), End>) -> Outcome {
    let release = || {
        let _ = client.release_lock_held(&job.lock);
    };
    match r {
        Ok(()) => {
            job::protected_over(&job.object);
            Outcome::Done
        }
        // a protected room: it rests, longer each time; the report kept
        Err(End::Infra(m)) if job::is_protected(&m) => {
            release();
            job::rest_protected(&cfg.skip, &job.object, &m);
            Outcome::Infra(m)
        }
        Err(End::Infra(m)) => {
            release();
            Outcome::Infra(m)
        }
        Err(End::Released(m)) => {
            release();
            job::say(format!("cut: {} {m}; the next run reads the job afresh", job.object));
            Outcome::Infra(m)
        }
        Err(End::Closed(m)) => {
            release();
            cfg.skip.add(&job.object, Reason::Closed);
            job::say(format!("job: {} closed already ({m}); nothing reported", job.object));
            Outcome::Done
        }
        Err(End::Stop(m)) => {
            release();
            Outcome::Stop(m)
        }
        Err(End::Gone(m)) => {
            release();
            cfg.skip.add(&job.object, Reason::Gone);
            job::say(format!("job: {} {m}: the original is gone or not visible to this account; nothing reported, it rests", job.object));
            Outcome::Skipped(m)
        }
        Err(End::Rests(reason, m)) => {
            release();
            cfg.skip.add(&job.object, reason);
            job::say(format!("job: {} {m}; nothing reported, it rests", job.object));
            Outcome::Infra(m)
        }
        Err(End::Fail(status, id, description)) => report_fail(client, cfg, exec, work, job, status, &id, &description),
    }
}

/// The fail op: `retry` at the limit of attempts goes as `failed`; a 409 of
/// the module (not a passing one) means the mail is closed already. A mail
/// that ended so drops the report kept for it. On the kernel's path only a
/// restart goes to the fail op; a failed attempt goes to the kernel.
#[allow(clippy::too_many_arguments)]
fn report_fail(client: &Client, cfg: &JobConfig, exec: &dyn job::Executor, work: &Path, job: &Granted, mut status: Status, id: &str, description: &str) -> Outcome {
    let forget = || {
        if let Some(p) = Pending::load(work, &job.object) {
            job::drop_uploads("cut", "the cut ended before the kept report was answered", p.all_sizes());
            Pending::drop_file(work, &job.object);
        }
    };
    // To the kernel, which counts: `final` for `failed`.
    let to_kernel = |status: Status, description: &str| {
        let f = job::Fail { error_id: id.into(), description: description.into(), hint: None, retry: status != Status::Failed, refusal_final: None };
        let o = job::report_to_kernel(client, cfg, exec, job, &f, status == Status::Failed);
        if matches!(o, Outcome::Failed(_)) {
            forget();
        }
        o
    };
    if kernel(cfg) && status != Status::Restart {
        return to_kernel(status, description);
    }
    let mut description = description.to_string();
    if status == Status::Retry && !cfg.attempts_attr.is_empty() && cfg.max_attempts > 0 {
        let n = job::attempts_of(client, &job.object, &cfg.attempts_attr).unwrap_or(0);
        if n + 1 >= cfg.max_attempts {
            status = Status::Failed;
            description = format!("gave up after {} attempts; last: {description}", n + 1);
        }
    }
    let description: String = i3cm_tickets::redact(&description).chars().take(2000).collect();
    let body = json!({"id": job.object, "status": status.as_str(), "errorId": id, "description": description, "error": format!("{id}: {description}")});
    let (m, op) = job::split_op(&cfg.fail_op);
    match client.module_op_held(m, op, &body, &job::job_key(job, "fail"), Some((&job.lock, true))) {
        Ok(r) => {
            job::log_warnings(&job.object, &cfg.fail_op, &r.body);
            job::protected_over(&job.object);
            match status {
                Status::Failed => {
                    forget();
                    Outcome::Failed(id.into())
                }
                Status::Retry | Status::Restart => Outcome::Retry(id.into()),
            }
        }
        // The lock is gone (on the kernel's path): nothing reported, the
        // mail rests.
        Err(ref e) if kernel(cfg) && job::LOCK_LOST.contains(&e.error_id()) => {
            let _ = client.release_lock_held(&job.lock);
            cfg.skip.add(&job.object, Reason::LockHeld);
            let m = format!("lock lost: {} on {}", e.error_id(), cfg.fail_op);
            job::say(format!("job: {} {m}; nothing reported, it rests", job.object));
            Outcome::Infra(m)
        }
        // The earlier contract against a module that speaks the order
        // contract: every report would be refused so, for every mail.
        Err(ref e) if !kernel(cfg) && KERNEL_IDS.contains(&e.error_id()) => {
            let _ = client.release_lock_held(&job.lock);
            Outcome::Stop(format!("{}: {}: the module speaks the order contract (failures to the kernel); use the kind mail-cut-order (--fail-with kernel --fail-type mail:CutRecord)", cfg.fail_op, e.error_id()))
        }
        // A restart the module no longer takes: the attempt goes to the
        // kernel instead, which counts it.
        Err(Error::Refused { status: 409, ref error_id, .. }) if kernel(cfg) && KERNEL_IDS.contains(&error_id.as_str()) => {
            job::say(format!("cut: {} {}: {error_id}; the attempt goes to the kernel", job.object, cfg.fail_op));
            to_kernel(Status::Retry, &format!("{description} ({} refused the restart: {error_id})", cfg.fail_op))
        }
        Err(Error::Refused { status: 409, ref error_id, .. }) if !job::PASSING.contains(&error_id.as_str()) => {
            let _ = client.release_lock_held(&job.lock);
            forget();
            Outcome::Done
        }
        // a protected room (400 or 403): not reported, not counted; it rests
        Err(e) if e.error_id() == job::PROTECTED => {
            let _ = client.release_lock_held(&job.lock);
            job::rest_protected(&cfg.skip, &job.object, &cfg.fail_op);
            Outcome::Infra(job::protected_line(&cfg.fail_op, &e))
        }
        Err(e) if job::is_stop(&e) || STOP_IDS.contains(&e.error_id()) => {
            let _ = client.release_lock_held(&job.lock);
            Outcome::Stop(i3cm_tickets::redact(&format!("{}: {e}", cfg.fail_op)))
        }
        Err(e) => {
            let _ = client.release_lock_held(&job.lock);
            let denied = if i3cm_core_client::is_denied(&e) { job::DENIED } else { "" };
            Outcome::Infra(i3cm_tickets::redact(&format!("{denied}{}: {e}", cfg.fail_op)))
        }
    }
}

/// At start: a mark left by a drone that ended during a cut. The mail is
/// locked by its id and reported as `retry` with `cut.crashed`; the module
/// (on the kernel's path the kernel) counts the attempt. Kept when the core
/// cannot be reached, and when the report says the drone must stop (the
/// answer, `Some`, stops the drone before it takes work).
pub fn recover(client: &Client, cfg: &JobConfig, cutter: &Cutter, work: &Path) -> Option<String> {
    clear_work(work);
    let p = marker_path(work);
    let Ok(b) = std::fs::read(&p) else { return None };
    let id = serde_json::from_slice::<Value>(&b).ok().and_then(|v| v["id"].as_str().map(String::from)).filter(|i| crate::unpack::is_id(i));
    let Some(id) = id else {
        let _ = std::fs::remove_file(&p);
        return None;
    };
    match client.lock_object_held(&id, cfg.ttl) {
        Ok(g) => match g.into_iter().find(|g| g.object == id) {
            Some(job) => {
                let o = report_fail(client, cfg, cutter, work, &job, Status::Retry, "cut.crashed", "the drone ended while it cut this mail");
                // the lock is freed already
                if let Outcome::Stop(m) = o {
                    job::say(format!("cut: {id} was being cut when the drone ended; not reported, the mark stays: {m}"));
                    return Some(m);
                }
                job::say(format!("cut: {id} was being cut when the drone ended: {o}"));
            }
            None => job::say(format!("cut: {id} was being cut when the drone ended; not granted, left alone")),
        },
        Err(Error::Infra(m)) => {
            job::say(format!("cut: {id} was being cut when the drone ended; the core is not reachable ({m}); the mark stays"));
            return None;
        }
        Err(e) => job::say(format!("cut: {id} was being cut when the drone ended; not locked ({}), left alone", e.error_id())),
    }
    let _ = std::fs::remove_file(&p);
    None
}

/// At start no mail is being cut or re-checked by this drone: what earlier
/// runs left (a killed drone, a mail that went elsewhere) goes.
pub fn clear_work(work: &Path) {
    let Ok(rd) = std::fs::read_dir(work) else { return };
    for f in rd.flatten() {
        let name = f.file_name();
        let name = name.to_string_lossy();
        if (name.starts_with("cut-") || name.starts_with("recheck-")) && f.path().is_dir() {
            if let Err(e) = std::fs::remove_dir_all(f.path()) {
                job::say(format!("cut: {name} from an earlier run not removed: {e}"));
            }
        }
    }
}

#[cfg(test)]
mod tests;
