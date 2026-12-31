//! The job mode: jobs of a module's named filter, taken by lease; the module's
//! input operation names worker, task and inputs; a worker component runs the
//! task; the result goes back through the module's done operation, a failure
//! through its fail operation. The frame knows no module: filter, worker and
//! the three operations come from its configuration.
//!
//! Contract (per job, all with the job's lock):
//! * input op `{id}` → `{worker, task, inputs: [{name, object, text?, sha256?}]}`
//!   (`sha256`: the content must still have it, else `drone.input_changed`)
//! * done op `{id, status, ticket?, mediaType?, filename?, texts?, metrics?, toolVersion?}` (release)
//! * fail op `{id, status: "failed" | "retry", errorId, description, error, hint?}` (release;
//!   `error` is `errorId: description` in one line)
//! * or, with the kernel's failure path ([`FailWith::Kernel`]), instead of the
//!   fail op: `POST /v1/objects/{id}/fail {type, message, final, tool,
//!   toolVersion, log}` while the lock is still held, then the lock is
//!   released; the kernel counts the attempts
//!
//! An infrastructure failure releases the lock and writes nothing; so do the
//! passing refusals of the core ([`PASSING`]: `lock.held`, `order.retry`,
//! `version.changed`, `idempotency.conflict`, `ticket.invalid`, …). Any other refusal (4xx) of the input or the done op is
//! the job's failure and goes to the fail op; a 409 of the fail op (not a
//! passing one) means the job is closed already: it counts as done. So does a
//! refusal named in `closed_ids` from the input or the done op: nothing is
//! reported, the lock is freed. Warnings in the answer of the done or fail op
//! are logged, one line each; they never change the outcome.

use crate::wasm::WasmWorker;
use crate::skip::{Reason, SkipList, TICKETS};
use i3cm_core_client::{idempotency_key, Error, Granted, Uploaded};
use crate::held::HeldExt;
use i3cm_token::Client;
use i3cm_tickets::Ticket;
use i3cm_worker_host::{Input, RunError, Tools, Verdict};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Inputs of one job together at most.
pub const MAX_INPUT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct JobConfig {
    /// Filter the jobs are locked from.
    pub filter: String,
    /// Filter whose events wake the drone (empty: `filter`). A filter with
    /// `now()` gives no events, so a module may lock from one and announce
    /// through another (mail: `readyToSend` / `needsSend`).
    pub events_filter: String,
    /// The only worker this drone runs.
    pub worker: String,
    pub input_op: String,
    pub done_op: String,
    pub fail_op: String,
    /// Word for success in the done op (`done`; `sent` for an older module).
    pub done_status: String,
    pub ttl: u32,
    pub budget: Duration,
    /// Attribute of the job that counts its reports (mail: `sendAttempts`);
    /// with `max_attempts`, a `retry` that would reach the limit is reported
    /// as `failed` instead. Empty: no limit.
    pub attempts_attr: String,
    pub max_attempts: u64,
    /// Send the first input's `sha256` back with the done op (mail's
    /// `storeArchivePdf` refuses then when the original changed meanwhile).
    pub echo_sha256: bool,
    /// Refusals of the module that pass: reported as `retry`, not `failed`
    /// (mail: `mail.content_changed`, the next job takes the new original).
    pub retry_ids: Vec<String>,
    /// Refusals of the module that say the job is closed already (another
    /// drone finished it, or a report went through before its answer was
    /// lost): from the input or the done op, no fail op, the lock freed, the
    /// job done (mail: `mail.not_waiting`, `mail.no_task`). With any set,
    /// `object.not_found` for the job itself at the input op counts as well
    /// (the module deletes a job once it is done); for an input it does not.
    pub closed_ids: Vec<String>,
    /// Jobs passed over (frozen objects of TNEF, `ticket.invalid` twice).
    pub skip: Arc<SkipList>,
    /// TNEF parts go to a frozen object as to any other (the module makes
    /// objects of their own for them).
    pub work_on_frozen: bool,
    /// Where a failed attempt goes: the module's fail op (the default) or
    /// the kernel's `fail`.
    pub fail_with: FailWith,
    /// The processing type named in the kernel's `fail` (`tpl:Rendering`).
    pub fail_type: String,
    /// Where the kernel's `fail` goes (required with [`FailWith::Kernel`]).
    pub fail_route: Option<Arc<FailRoute>>,
    /// Refusals of the module that end the work on the kernel's failure
    /// path: reported with `final: true` (mail: `mail.no_content`, a mail
    /// without its original). Only with [`FailWith::Kernel`].
    pub failed_ids: Vec<String>,
}

/// Where a failed attempt is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FailWith {
    /// The module's fail operation (`--fail-op`); the module counts.
    #[default]
    Module,
    /// The kernel's `POST /v1/objects/{id}/fail` for the processing type
    /// (`--fail-type`); the kernel counts.
    Kernel,
}

impl FailWith {
    pub fn parse(s: &str) -> Option<FailWith> {
        match s {
            "module" => Some(FailWith::Module),
            "kernel" => Some(FailWith::Kernel),
            _ => None,
        }
    }
}

/// The job's report count so far, from its attribute.
pub(crate) fn attempts_of(client: &Client, job: &str, attr: &str) -> Option<u64> {
    let o = client.get(&format!("/v1/objects/{job}")).ok()?;
    o.body["parts"].as_array()?.iter().find_map(|p| p["attributes"][attr].as_u64())
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    /// Result stored (or reported before).
    Done,
    /// Failure reported with this error id.
    Failed(String),
    /// A passing failure reported (`retry`): the job stays in the filter.
    Retry(String),
    /// Nothing written; the lock is released, the job comes again.
    Infra(String),
    /// Nothing written, the lock released; the drone has to stop.
    Stop(String),
    /// Left alone and put on the skip list; the lock released.
    Skipped(String),
}

impl std::fmt::Display for Outcome {
    /// For log lines: what happened, in words.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Outcome::Done => write!(f, "done"),
            Outcome::Failed(id) => write!(f, "reported failed ({id})"),
            Outcome::Retry(id) => write!(f, "reported retry ({id})"),
            Outcome::Infra(m) => write!(f, "nothing reported ({m})"),
            Outcome::Stop(m) => write!(f, "nothing reported, the drone stops ({m})"),
            Outcome::Skipped(m) => write!(f, "left alone ({m})"),
        }
    }
}

pub(crate) fn split_op(op: &str) -> (&str, &str) {
    op.split_once(':').unwrap_or(("", op))
}

/// A job failure the frame reports itself.
pub struct Fail {
    pub(crate) error_id: String,
    pub(crate) description: String,
    pub(crate) hint: Option<String>,
    /// Report `retry` (the job stays) instead of `failed`.
    pub(crate) retry: bool,
    /// A refusal of the core or a module: whether it said `params.final:
    /// true`. On the kernel's failure path only that makes such an attempt
    /// final; `None` for the drone's own failures (worker, executor), whose
    /// `retry` decides.
    pub(crate) refusal_final: Option<bool>,
}

pub(crate) fn fail(id: &str, d: impl Into<String>) -> Fail {
    Fail { error_id: id.into(), description: d.into(), hint: None, retry: false, refusal_final: None }
}

pub enum Step {
    Fail(Fail),
    Infra(String),
    /// A refusal that holds for every job (rights, a module or core that is
    /// not fit): nothing is reported, the lease goes back, the drone stops.
    Stop(String),
}

/// Refusals of the core that pass: a lock someone holds (a reference locks
/// both ends), an order to repeat, a version that moved on. They never fail
/// a job; the lease goes back and the job comes again.
/// `idempotency.conflict` and `ticket.invalid` belong here too: a conflict is
/// no proof that the op ran, and an invalid ticket is fixed by a new attempt
/// with new uploads (under a new lock, so a new key).
/// `room.protected` (kernel 0.13.0-beta.6): a write or report into a room
/// that is protected for now; nothing was written, the same report goes
/// again after a rest ([`rest_protected`]).
pub const PASSING: &[&str] = &["lock.held", "order.retry", "version.changed", "tenant.busy", "idempotency.in_progress", "idempotency.conflict", "ticket.invalid", PROTECTED];

/// The kernel's refusal of a write into a protected room (400 from kernel
/// 0.13.0-beta.6, 403 from beta.7): temporary; nothing is counted, the job
/// rests and its report goes again later. Recognised by its id before any
/// status: a 403 of it is never a refusal of rights.
pub const PROTECTED: &str = "room.protected";

/// Prefix of an infrastructure outcome that is a [`PROTECTED`] refusal.
pub(crate) const PROTECTED_MARK: &str = "room protected: ";

/// Objects refused with [`PROTECTED`] in a row, per object: their rest grows.
static PROTECTED_IN_A_ROW: std::sync::LazyLock<crate::record::Streak> = std::sync::LazyLock::new(Default::default);

/// The rest of an object after its `n`-th `room.protected` in a row: 5
/// minutes, doubled each time, at most an hour. A protection of hours
/// costs one try an hour, and never stops the drone.
pub(crate) fn protected_rest(n: u32) -> u64 {
    (crate::skip::PROTECTED_REST << n.saturating_sub(1).min(4)).min(3600)
}

/// Whether an infrastructure outcome is a [`PROTECTED`] one (marked with
/// [`PROTECTED_MARK`]).
pub(crate) fn is_protected(m: &str) -> bool {
    m.starts_with(PROTECTED_MARK)
}

/// The infrastructure message of a [`PROTECTED`] refusal of `what`.
pub(crate) fn protected_line(what: &str, e: &Error) -> String {
    i3cm_tickets::redact(&format!("{PROTECTED_MARK}{what}: {e}"))
}

/// Where outcomes are tallied: a protected outcome for an object that does
/// not rest yet (a path that did not rest it) rests it now.
pub(crate) fn rest_if_protected(skip: &SkipList, id: &str, o: &Outcome) {
    if let Outcome::Infra(m) = o {
        if is_protected(m) && skip.reason(id) != Some(Reason::Protected) {
            rest_protected(skip, id, m);
        }
    }
}

/// After a `room.protected`: `id` rests, longer each time in a row, with
/// one line in the log.
pub(crate) fn rest_protected(skip: &SkipList, id: &str, what: &str) {
    let rest = protected_rest(PROTECTED_IN_A_ROW.bump(id));
    skip.add_for(id, Reason::Protected, rest);
    say(format!("job: {id} {what}: the room is protected for now (room.protected); nothing counted, reported again in {} minutes", rest / 60));
}

/// A lock by filter refused with [`PROTECTED`] (new locks in a protected
/// area): no stop, no count of refusals; the object it names, if any,
/// rests. True when it was that refusal (the caller takes nothing this
/// round and asks again after a pause).
pub(crate) fn lock_protected(e: &Error, skip: &SkipList, who: &str, filter: &str) -> bool {
    if e.error_id() != PROTECTED {
        return false;
    }
    let named = match e {
        Error::Refused { params, .. } => params["id"].as_str().or(params["object"].as_str()).filter(|id| crate::unpack::is_id(id)).map(String::from),
        _ => None,
    };
    let n = {
        let mut m = LOCK_PROTECTED_IN_A_ROW.lock().unwrap();
        let c = m.entry(filter.to_string()).or_insert(0);
        *c += 1;
        *c
    };
    match named {
        Some(id) => rest_protected(skip, &id, &format!("lock {filter}")),
        // once per streak
        None if n == 1 => say(format!("{who}: lock {filter}: room.protected; nothing taken, asked again after a pause that grows up to an hour")),
        None => {}
    }
    true
}

/// Locks by filter refused with [`PROTECTED`] in a row, per filter (in the
/// core: per lane, each lane has its own filter).
static LOCK_PROTECTED_IN_A_ROW: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, u32>>> = std::sync::LazyLock::new(Default::default);

/// The pause after the `n`-th lock by filter refused with [`PROTECTED`] in
/// a row: 10 s, doubled each time, at most an hour.
pub(crate) fn lock_protected_pause(n: u32) -> Duration {
    Duration::from_secs((10u64 << n.saturating_sub(1).min(9)).min(3600))
}

/// The pause due now after locks by `filter` refused with [`PROTECTED`].
pub(crate) fn lock_protected_wait(filter: &str) -> Duration {
    lock_protected_pause(LOCK_PROTECTED_IN_A_ROW.lock().unwrap().get(filter).copied().unwrap_or(0))
}

/// Sleeps the pause after a lock by filter refused with [`PROTECTED`],
/// until `stop` or the end of the run.
pub(crate) fn pause_lock_protected(stop: &AtomicBool, filter: &str) {
    let end = Instant::now() + lock_protected_wait(filter).min(crate::run_until().saturating_duration_since(Instant::now()));
    while !cfg!(test) && !stop.load(Ordering::Relaxed) && Instant::now() < end {
        std::thread::sleep(end.saturating_duration_since(Instant::now()).min(Duration::from_secs(1)));
    }
}

/// A lock by `filter` went through (an empty grant too): its pause after
/// `room.protected` starts small again.
pub(crate) fn lock_not_protected(filter: &str) {
    if LOCK_PROTECTED_IN_A_ROW.lock().unwrap().remove(filter).is_some() {
        say(format!("lock {filter}: room.protected is over; locks are taken again"));
    }
}

/// The answer of a lock by `filter`, passed on; any success ends the
/// filter's `room.protected` streak.
pub(crate) fn lock_seen<T>(filter: &str, r: Result<T, Error>) -> Result<T, Error> {
    if r.is_ok() {
        lock_not_protected(filter);
    }
    r
}

/// The object's job went through: its `room.protected` streak starts again.
pub(crate) fn protected_over(id: &str) {
    PROTECTED_IN_A_ROW.clear(id);
}

/// Prefix of an infrastructure outcome that is a refusal of rights on one job.
pub(crate) const DENIED: &str = "rights refused: ";

/// Refusals that say the drone's account may not use the job's mailbox: the
/// setup's fault, not the mail's. Counted as a refusal of rights.
/// `mail.not_a_mailbox` (404) names it; `mail.no_sender` (400) is what mail
/// 0.14 answers when the account lacks `read` on the mailbox (the core hides
/// the reference to it). From mail 0.15 it means the mail really has no
/// mailbox; the stop after 20 distinct jobs in a row bounds that case too.
const MAILBOX_DENIED: &[&str] = &["mail.not_a_mailbox", "mail.no_sender"];
/// Marks such a refusal in an infrastructure outcome (after [`DENIED`]).
const NO_MAILBOX: &str = "mailbox not usable: ";

/// Jobs refused so in a row, per job: their rest grows.
static NO_MAILBOX_IN_A_ROW: std::sync::LazyLock<crate::record::Streak> = std::sync::LazyLock::new(Default::default);

/// The rest of a job after its `n`-th refusal in a row: 30 minutes,
/// doubled each time, at most 8 hours.
fn mailbox_rest(n: u32) -> u64 {
    (crate::skip::MAILBOX_REST << n.saturating_sub(1).min(4)).min(8 * 3600)
}

/// Refusals that hold for every job of this drone (core-client's `stops_all`).
pub(crate) fn is_stop(e: &Error) -> bool {
    i3cm_core_client::stops_all(e)
}

/// 404 `object.not_found` from `render`, `addParts` or `finishUnpack` on a
/// work-list item (dms 0.7.0-alpha.10: the same answer for an unknown id and
/// one the caller cannot read; a drone with its profile reads every
/// document), or from a download of content or a text (kernel
/// 0.13.0-alpha.4, likewise): the item is gone, so done, when `params.id` names one of
/// `items` (the work item, its document or archive). dms's answer always
/// names the id; one without an id is not taken as gone (the kernel answers
/// so for a missing link target, too).
pub(crate) fn gone_404(e: &Error, items: &[&str]) -> bool {
    matches!(e, Error::Refused { status: 404, error_id, params, .. } if error_id == "object.not_found" && params["id"].as_str().is_some_and(|id| !id.is_empty() && items.contains(&id)))
}

/// Gone answers in a row, with no success between, at which the drone
/// stops: a drone on an account without the profile reads nothing, and
/// every item answers gone.
pub const MAX_GONE_IN_A_ROW: usize = 20;

/// The start of an outcome's text for an item settled as gone (404).
pub const GONE: &str = "gone: ";

/// Why the drone stops after [`MAX_GONE_IN_A_ROW`] gone answers.
pub fn gone_stop_line() -> String {
    format!("every item answers gone ({MAX_GONE_IN_A_ROW} different items in a row with no success between, 404 object.not_found): check the account's profile")
}

/// The distinct items that answered gone in a row, per drone; whatever
/// resets the count of denials (a success, a failure reported) resets it.
/// A gone answer resets neither. One item that answers gone again and
/// again counts once.
#[derive(Debug, Default)]
pub struct GoneStreak(std::sync::Mutex<std::collections::HashSet<String>>);

impl GoneStreak {
    /// Counts a gone answer of `item`; true once [`MAX_GONE_IN_A_ROW`]
    /// different items answered gone in a row.
    pub fn seen(&self, item: &str) -> bool {
        let mut s = self.0.lock().unwrap_or_else(|p| p.into_inner());
        s.insert(item.to_string());
        s.len() >= MAX_GONE_IN_A_ROW
    }

    /// The count starts again.
    pub fn reset(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }
}

pub(crate) fn infra_or_fail(e: Error, what: &str) -> Step {
    // An error text may quote a ticket: never into a log line or a report.
    let what = &i3cm_tickets::redact(what);
    let e = match e {
        Error::Infra(m) => Error::Infra(i3cm_tickets::redact(&m)),
        Error::Auth { status, error_id, description } => Error::Auth { status, error_id, description: i3cm_tickets::redact(&description) },
        Error::Refused { status, error_id, description, params, hint } => Error::Refused { status, error_id, description: i3cm_tickets::redact(&description), params, hint: i3cm_tickets::redact(&hint) },
    };
    if MAILBOX_DENIED.contains(&e.error_id()) {
        // The mailbox's id, if the refusal names one (`params.mailbox`; a
        // `params.id` may be the mail's); never an address.
        let mailbox = match &e {
            Error::Refused { params, .. } => params["mailbox"].as_str().filter(|m| crate::unpack::is_id(m)).map(|m| format!(" (mailbox {m})")).unwrap_or_default(),
            _ => String::new(),
        };
        return Step::Infra(format!("{DENIED}{NO_MAILBOX}{what}: {}{mailbox}", e.error_id()));
    }
    match e {
        // a protected room, by its id whatever the status (400 up to kernel
        // 0.13.0-beta.6, 403 from beta.7): never a refusal of rights
        e if e.error_id() == PROTECTED => Step::Infra(protected_line(what, &e)),
        Error::Refused { error_id, description, .. } if PASSING.contains(&error_id.as_str()) => Step::Infra(format!("{what}: {error_id}: {description}")),
        Error::Infra(m) => Step::Infra(format!("{what}: {m}")),
        ref e @ Error::Auth { ref error_id, ref description, .. } if is_stop(e) => Step::Stop(format!("{what}: {error_id}: {description}")),
        // rights.denied / 403 on one object or mailbox: that job only.
        Error::Auth { error_id, description, .. } => Step::Infra(format!("{DENIED}{what}: {error_id}: {description}")),
        Error::Refused { error_id, description, hint, params, .. } => Step::Fail(Fail {
            error_id: if error_id.is_empty() { "drone.refused".into() } else { error_id },
            description: format!("{what}: {description}"),
            hint: Some(hint).filter(|h| !h.is_empty()),
            retry: false,
            refusal_final: Some(params["final"] == Value::Bool(true)),
        }),
    }
}

/// Prefix of an infrastructure outcome that is no trouble: the module says
/// the job is closed already ([`JobConfig::closed_ids`]).
pub(crate) const CLOSED: &str = "closed already: ";

/// The id of a refusal that says the job is closed already, if it is one.
/// `object.not_found` counts only at the input op, only with `closed_ids`
/// set, and only when it names the job itself (a bare one proves nothing).
fn closed_by(cfg: &JobConfig, job: &Granted, e: &Error, input_op: bool) -> Option<String> {
    let Error::Refused { error_id, params, .. } = e else { return None };
    if cfg.closed_ids.iter().any(|c| c == error_id) {
        return Some(error_id.clone());
    }
    let named = params["id"].as_str().or(params["object"].as_str());
    (input_op && !cfg.closed_ids.is_empty() && error_id == "object.not_found" && named == Some(job.object.as_str())).then(|| error_id.clone())
}

#[cfg(test)]
thread_local! {
    static SAID: std::cell::RefCell<Option<Vec<String>>> = const { std::cell::RefCell::new(None) };
}

/// One log line of a job (kept for the tests as well).
pub(crate) fn say(line: String) {
    eprintln!("{line}");
    #[cfg(test)]
    SAID.with(|c| {
        if let Some(v) = c.borrow_mut().as_mut() {
            v.push(line);
        }
    });
}

/// Warnings of one answer logged at most.
const MAX_WARNINGS: usize = 20;

/// Logs the warnings of a module's answer, one line each (control
/// characters replaced, at most [`MAX_WARNINGS`]); they change nothing.
pub(crate) fn log_warnings(job: &str, op: &str, answer: &Value) {
    let all = answer["warnings"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    for w in all.iter().take(MAX_WARNINGS) {
        let w = w.as_str().map(String::from).unwrap_or_else(|| w.to_string());
        let w: String = i3cm_tickets::redact(&w).chars().take(300).map(|c| if c.is_control() { ' ' } else { c }).collect();
        say(format!("job: {job} {op}: warning {w}"));
    }
    if all.len() > MAX_WARNINGS {
        say(format!("job: {job} {op}: {} more warnings not logged", all.len() - MAX_WARNINGS));
    }
}

/// `404 filter.unknown` on the same filter this many times in a row (its
/// lock or its events, no success between) stops the drone.
pub const FILTER_UNKNOWN_IN_A_ROW: u32 = 3;

/// `404 filter.unknown` in a row per filter, shared by its lock and its
/// events: the kernel's answer for a filter the account does not see (no
/// profile names it). A non-empty grant or an answered wait for events
/// starts the count again; an empty grant does not.
#[derive(Debug, Default)]
pub(crate) struct FilterRefusals(std::sync::Mutex<std::collections::HashMap<String, u32>>);

impl FilterRefusals {
    /// A call on `filter` succeeded.
    pub(crate) fn ok(&self, filter: &str) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).remove(filter);
    }

    /// A refused call (`what`: lock or events) on `filter`, other than
    /// `events.gone` and a refusal of the login: true when the drone has to
    /// stop, after [`FILTER_UNKNOWN_IN_A_ROW`] times `404 filter.unknown`.
    /// Any other answer (also a 404 with another or no id, as from a proxy
    /// during a redeploy) is infrastructure: a refused wait for events is
    /// logged once per error id (the caller logs a refused lock), and the
    /// caller pauses and asks again.
    pub(crate) fn refused(&self, who: &str, filter: &str, what: &str, e: &Error) -> bool {
        if matches!(e, Error::Refused { status: 404, error_id, .. } if error_id == "filter.unknown") {
            let n = {
                let mut m = self.0.lock().unwrap_or_else(|p| p.into_inner());
                let n = m.entry(filter.to_string()).or_insert(0);
                *n += 1;
                *n
            };
            if n >= FILTER_UNKNOWN_IN_A_ROW {
                say(format!("{who}: {what} {filter}: 404 filter.unknown {n} times in a row: the filter is not visible to this account; check the account's profile; stopping"));
                return true;
            }
            say(format!("{who}: {what} {filter}: 404 filter.unknown ({n} of {FILTER_UNKNOWN_IN_A_ROW} in a row before the drone stops)"));
            return false;
        }
        if what == "events" {
            static SEEN: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> = std::sync::LazyLock::new(Default::default);
            let id = match e.error_id() {
                "" => "infrastructure".to_string(),
                id => id.to_string(),
            };
            if SEEN.lock().unwrap_or_else(|p| p.into_inner()).insert(format!("{who} {filter} {id}")) {
                say(format!("{who}: events {filter}: {} (logged once per error id; the wait pauses and asks again)", i3cm_tickets::redact(&e.to_string())));
            }
        }
        false
    }
}

/// A refused read of an input's content or text. Kernel 0.13.0-alpha.4
/// answers 404 `object.not_found` naming the object for one the account
/// cannot see at all, as for one that is gone: the outcome gone (see
/// [`finish`]), counted towards [`MAX_GONE_IN_A_ROW`] by the input's id.
/// Without the id, or naming another one, it stays a refusal.
pub(crate) fn read_step(e: Error, object: &str, what: &str) -> Step {
    if gone_404(&e, &[object]) {
        return Step::Infra(format!("{GONE}{GONE_INPUT}{object}: {}: object.not_found", i3cm_tickets::redact(what)));
    }
    infra_or_fail(e, what)
}

/// After [`GONE`] in an outcome: the input object that answered gone.
const GONE_INPUT: &str = "input ";

/// The id a gone outcome counts by: the input object it names, else the
/// job itself.
fn gone_key<'a>(why: &'a str, job: &'a str) -> &'a str {
    why.strip_prefix(GONE).and_then(|r| r.strip_prefix(GONE_INPUT)).and_then(|r| r.split(':').next()).filter(|id| !id.is_empty()).unwrap_or(job)
}

/// Jobs whose input answered gone on an earlier offer (in memory: a
/// restart forgets them). A job outlives its input: the first time it
/// rests, the next time it fails as before.
static INPUT_GONE_BEFORE: std::sync::LazyLock<crate::record::Streak> = std::sync::LazyLock::new(Default::default);

/// Reads the inputs the input op named into `dir`.
fn fetch_inputs(client: &Client, list: &[Value], dir: &Path) -> Result<Vec<Input>, Step> {
    let mut out = Vec::new();
    let mut total = 0u64;
    for (n, i) in list.iter().enumerate() {
        let name = i["name"].as_str().filter(|s| !s.is_empty()).ok_or_else(|| Step::Fail(fail("drone.bad_input", format!("input {n} has no name"))))?;
        let object = i["object"].as_str().filter(|s| !s.is_empty()).ok_or_else(|| Step::Fail(fail("drone.bad_input", format!("input {name}: only object inputs are supported"))))?;
        let path: PathBuf = dir.join(format!("in-{n}"));
        let mut f = std::fs::File::create(&path).map_err(|e| Step::Infra(format!("work file: {e}")))?;
        let (size, media_type) = match i["text"].as_str() {
            Some(t) => (client.download_text(object, t, &mut f).map_err(|e| read_step(e, object, &format!("text {t} of {object}")))?, "text/markdown".to_string()),
            None => {
                let meta = client.get(&format!("/v1/objects/{object}")).map_err(|e| infra_or_fail(e, &format!("object {object}")))?;
                let mt = meta.body["content"]["mediaType"].as_str().unwrap_or("application/octet-stream").to_string();
                (client.download(object, &mut f).map_err(|e| read_step(e, object, &format!("content of {object}")))?, mt)
            }
        };
        drop(f);
        if let Some(want) = i["sha256"].as_str().filter(|w| !w.is_empty()) {
            let got = i3cm_core_client::sha256_file(&path).map_err(|e| Step::Infra(format!("work file: {e}")))?;
            if !got.eq_ignore_ascii_case(want.trim_start_matches("sha256:")) {
                return Err(Step::Fail(fail("drone.input_changed", format!("input {name} ({object}) changed since the job named it"))));
            }
        }
        total += size;
        if total > MAX_INPUT_BYTES {
            return Err(Step::Fail(fail("drone.inputs_too_large", format!("inputs exceed {} MiB", MAX_INPUT_BYTES >> 20))));
        }
        out.push(Input { name: name.into(), media_type, path });
    }
    Ok(out)
}

/// Keeps a lock alive at half its time while a job runs.
pub(crate) struct Keeper {
    stop: Arc<AtomicBool>,
    lost: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

/// The first pause after a lock refresh that failed passing (then 10 s,
/// 20 s, … up to half the lock time).
const KEEP_RETRY: Duration = Duration::from_secs(5);

/// Refusals that say the drone's lock is gone (ran out, unknown, or the
/// object is no longer under it).
pub const LOCK_LOST: &[&str] = &["lock.expired", "lock.unknown", "lock.not_in_lock"];

impl Keeper {
    pub(crate) fn start(client: Client, lock: String, ttl: u32) -> Keeper {
        Self::start_with(client, lock, ttl, KEEP_RETRY)
    }

    /// [`Keeper::start`] with the first pause after a refresh that failed
    /// passing: `retry`, twice as long each time, at most the normal
    /// cadence (half the lock time); after a success the normal cadence.
    pub(crate) fn start_with(client: Client, lock: String, ttl: u32, retry: Duration) -> Keeper {
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        let lost = Arc::new(AtomicBool::new(false));
        let l = lost.clone();
        let handle = std::thread::spawn(move || {
            let every = Duration::from_secs((ttl / 2).max(1) as u64);
            let tick = Duration::from_millis(200).min(retry);
            let mut next = Instant::now() + every;
            let mut fails = 0u32;
            while !s.load(Ordering::Relaxed) {
                std::thread::sleep(tick);
                if Instant::now() < next {
                    continue;
                }
                match client.refresh_lock_held(&lock, ttl) {
                    Ok(()) => {
                        fails = 0;
                        next = Instant::now() + every;
                    }
                    Err(e) if LOCK_LOST.contains(&e.error_id()) => {
                        eprintln!("job: lock lost on refresh: {}", e.error_id());
                        l.store(true, Ordering::Relaxed);
                        return;
                    }
                    // passing: again soon, not only at the next cadence
                    Err(e) => {
                        let pause = retry.saturating_mul(1u32 << fails.min(16)).min(every);
                        fails += 1;
                        eprintln!("job: lock refresh failed ({}); again in {} s", i3cm_tickets::redact(&e.to_string()), pause.as_secs_f32());
                        next = Instant::now() + pause;
                    }
                }
            }
        });
        Keeper { stop, lost, handle: Some(handle) }
    }

    /// The lock was refused on a refresh: whatever runs under it stops.
    pub(crate) fn lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }
}

impl Drop for Keeper {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// What carries out a job: the plug-in of the job mode. The framework finds
/// jobs over a named condition (`--events-filter` / `--filter`), locks them,
/// reads the input op and reports through the module's done or fail op; an
/// executor only turns an input into the body of the done op. The drone
/// writes to the object through the module's ops only, never directly.
///
/// Built in: a worker component ([`Wasm`]), the SMTP sender ([`Smtp`]),
/// the TNEF reader ([`Tnef`]) and the mail cutter ([`crate::cut::Cutter`]),
/// which reports in groups and so runs the whole job itself
/// ([`Executor::run_own`]).
pub trait Executor {
    /// The name a job's input must name.
    fn name(&self) -> String;
    /// Whether an input may leave the name out (a send job need not name its
    /// executor).
    fn unnamed_ok(&self) -> bool {
        false
    }
    /// Whether frozen objects are left alone (results would hang on them).
    fn needs_unfrozen(&self) -> bool {
        false
    }
    /// An executor with its own reporting runs the locked job here; `None`
    /// hands it to the framework's input / done / fail flow.
    fn run_own(&self, _client: &Client, _cfg: &JobConfig, _work: &Path, _job: &Granted) -> Option<Outcome> {
        None
    }
    /// The body of the done op from the job's input; `base` holds `id`,
    /// `status` and (with `--echo-sha256`) `sha256`. Sizes of uploaded
    /// tickets go to `tickets` (they are dropped when the done op is
    /// refused).
    #[allow(clippy::too_many_arguments)]
    fn result(&self, client: &Client, cfg: &JobConfig, job: &Granted, input: &Value, dir: &Path, base: Map<String, Value>, tickets: &mut Vec<u64>) -> Result<Value, Step>;
    /// The job ended for good (done or failed): state kept for it may go.
    fn forget(&self, _object: &str) {}
    /// Tool and version named in the kernel's failure report.
    fn tool(&self) -> (String, String) {
        (DRONE.into(), DRONE_VERSION.into())
    }
    /// A `message` for the kernel's failure report when the description may
    /// carry content (the description then goes to the log only).
    fn kernel_message(&self, _f: &Fail) -> Option<String> {
        None
    }
}

/// The drone as a tool in a failure report.
pub const DRONE: &str = "i3cm-drone";
pub const DRONE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// A worker component as the executor (`--worker NAME`).
pub struct Wasm<'a>(pub &'a WasmWorker, pub Arc<dyn Tools>);

impl Executor for Wasm<'_> {
    fn name(&self) -> String {
        crate::worker::Worker::name(self.0).to_string()
    }
    fn result(&self, client: &Client, cfg: &JobConfig, _job: &Granted, input: &Value, dir: &Path, base: Map<String, Value>, tickets: &mut Vec<u64>) -> Result<Value, Step> {
        wasm_result(client, cfg, self.0, self.1.clone(), input, dir, base, tickets)
    }
    fn tool(&self) -> (String, String) {
        (crate::worker::Worker::name(self.0).to_string(), self.0.version().to_string())
    }
}

/// The built-in SMTP sender (mail's `sendJob` / `sent` / `failSend`).
pub struct Smtp<'a>(pub &'a crate::smtp::SmtpSender);

impl Executor for Smtp<'_> {
    fn name(&self) -> String {
        "smtp".into()
    }
    fn unnamed_ok(&self) -> bool {
        true
    }
    fn result(&self, client: &Client, _cfg: &JobConfig, job: &Granted, input: &Value, _dir: &Path, base: Map<String, Value>, _tickets: &mut Vec<u64>) -> Result<Value, Step> {
        smtp_result(client, self.0, job, input, base)
    }
    fn forget(&self, object: &str) {
        self.0.forget(object);
    }
    fn tool(&self) -> (String, String) {
        ("smtp".into(), DRONE_VERSION.into())
    }
    /// The server's text may quote the mail: only the id and the SMTP code.
    /// A refusal of the module (not `send.*`) keeps its description.
    fn kernel_message(&self, f: &Fail) -> Option<String> {
        if !f.error_id.starts_with("send.") {
            return None;
        }
        Some(match smtp_code(&f.description) {
            Some(c) => format!("{}: SMTP {c}", f.error_id),
            None => format!("{}: no SMTP status code", f.error_id),
        })
    }
}

/// The first SMTP status code (three digits, 2 to 5 first) in a text.
fn smtp_code(text: &str) -> Option<String> {
    let b = text.as_bytes();
    (0..b.len().saturating_sub(2)).find_map(|i| {
        let w = &b[i..i + 3];
        let edge = |j: usize| j >= b.len() || !b[j].is_ascii_digit();
        // only where a reply line starts: at the start or after ": " or " said ",
        // or in the SMTP client's "transient error (451)"
        let starts = i == 0 || text[..i].ends_with(": ") || text[..i].ends_with(" said ") || text[..i].ends_with(" error (");
        (starts && w.iter().all(u8::is_ascii_digit) && (b'2'..=b'5').contains(&w[0]) && edge(i + 3)).then(|| String::from_utf8_lossy(w).into_owned())
    })
}

/// The built-in TNEF reader (mail's `tnefJob` / `addTnefParts` / `failTnef`).
pub struct Tnef(pub crate::container::Extractor);

impl Executor for Tnef {
    fn name(&self) -> String {
        "tnef".into()
    }
    fn needs_unfrozen(&self) -> bool {
        true
    }
    fn result(&self, client: &Client, _cfg: &JobConfig, _job: &Granted, input: &Value, dir: &Path, base: Map<String, Value>, tickets: &mut Vec<u64>) -> Result<Value, Step> {
        tnef_result(client, &self.0, input, dir, base, tickets)
    }
    fn tool(&self) -> (String, String) {
        (crate::container::TOOL.into(), crate::container::TOOL_VERSION.into())
    }
}

/// The result of a worker component for the done op.
#[allow(clippy::too_many_arguments)]
fn wasm_result(client: &Client, cfg: &JobConfig, wk: &WasmWorker, tools: Arc<dyn Tools>, input: &Value, dir: &Path, base: Map<String, Value>, tickets: &mut Vec<u64>) -> Result<Value, Step> {
    let inputs = fetch_inputs(client, input["inputs"].as_array().map(Vec::as_slice).unwrap_or(&[]), dir)?;
    let task = match &input["task"] {
        Value::Null => "{}".to_string(),
        Value::String(s) => s.clone(),
        v => v.to_string(),
    };
    let out = match wk.run_task(&task, &inputs, tools, cfg.budget) {
        Ok(o) => o,
        Err(RunError::Infra(m)) => return Err(Step::Infra(m)),
        Err(RunError::Worker { error_id, description, hint, .. }) => return Err(Step::Fail(Fail { error_id, description, hint, retry: false, refusal_final: None })),
    };
    if out.verdict == Verdict::Failed {
        return Err(Step::Fail(fail("worker.failed", out.note.clone().unwrap_or_else(|| "the worker judged its result failed".into()))));
    }
    if out.blobs.len() > 1 {
        return Err(Step::Fail(fail("drone.too_many_outputs", format!("{} files; the job mode takes at most one", out.blobs.len()))));
    }
    let mut body = base;
    if let Some(b) = out.blobs.first() {
        let p = dir.join("out.bin");
        std::fs::write(&p, &b.bytes).map_err(|e| Step::Infra(format!("work file: {e}")))?;
        let sha = i3cm_core_client::sha256_file(&p).map_err(|e| Step::Infra(e.to_string()))?;
        let up: Up = client.upload(&p, &sha, Some(&b.media_type), Some(&b.name), None, &mut |_| {}).map(Up::from).map_err(|e| {
            if let Error::Infra(m) = &e {
                i3cm_tickets::interrupted("job", m, b.bytes.len() as u64);
            }
            infra_or_fail(e, "upload")
        })?;
        tickets.push(up.size);
        body.insert("ticket".into(), json!(up.ticket.as_str()));
        body.insert("mediaType".into(), json!(b.media_type));
        body.insert("filename".into(), json!(b.name));
    }
    if !out.texts.is_empty() {
        body.insert("texts".into(), Value::Object(out.texts.iter().map(|(k, v)| (k.clone(), json!(v))).collect()));
    }
    if !out.metrics.is_empty() {
        body.insert("metrics".into(), Value::Object(out.metrics.iter().map(|(k, v)| (k.clone(), json!(v))).collect()));
    }
    body.insert("toolVersion".into(), json!(out.tool_version.clone().unwrap_or_else(|| wk.name_version())));
    if let Some(n) = out.note.as_deref().filter(|n| !n.is_empty()) {
        body.insert("note".into(), json!(n));
        body.insert("warnings".into(), json!(n.split("; ").collect::<Vec<_>>()));
    }
    Ok(Value::Object(body))
}

/// The result of a send for the done op.
fn smtp_result(client: &Client, sender: &crate::smtp::SmtpSender, granted: &Granted, input: &Value, base: Map<String, Value>) -> Result<Value, Step> {
    let job = granted.object.as_str();
    use crate::smtp::Sent;
    use base64::Engine;
    let eml = input["eml"].as_str().and_then(|e| base64::engine::general_purpose::STANDARD.decode(e).ok()).ok_or_else(|| Step::Fail(fail("send.bad_job", "no eml (base64) in the job")))?;
    let rcpt: Vec<String> = input["rcpt"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    let mailbox = input["mailbox"].as_str().unwrap_or("");
    let message_id = input["messageId"].as_str().map(String::from).or_else(|| crate::smtp::header(&eml, "message-id")).unwrap_or_default();
    if rcpt.is_empty() || mailbox.is_empty() || message_id.is_empty() {
        return Err(Step::Fail(fail("send.bad_job", "the job needs rcpt, mailbox and a Message-ID")));
    }
    if crate::smtp::header(&eml, "bcc").is_some() {
        return Err(Step::Fail(fail("send.bcc_header", "the mail carries a Bcc header; Bcc belongs into the envelope only")));
    }
    let mut mb = sender.mailbox(client, mailbox).map_err(|e| match e {
        crate::smtp::MailboxError::Core(e) => infra_or_fail(e, &format!("mailbox {mailbox}")),
        crate::smtp::MailboxError::Bad(d) => Step::Fail(fail("send.bad_mailbox", d)),
    })?;
    // The job's sendRate (mail 0.12 and later, default applied) wins over
    // the mailbox attribute.
    if let Some(r) = crate::smtp::rate(&input["sendRate"]) {
        mb.rate = Some(r);
    }
    let mut body = base;
    // From here the lock is left to expire if the drone ends: a stop must
    // not free the order while the dialogue runs. While stopping nothing
    // is sent.
    if !crate::held::global().begin_effect(&granted.lock) {
        return Err(Step::Infra(format!("{}; not sent", crate::held::STOPS)));
    }
    match sender.send(job, &mb, &rcpt, &eml, &message_id) {
        Sent::Accepted(response) => {
            body.insert("smtpResponse".into(), json!(response.chars().take(2000).collect::<String>()));
            body.insert("at".into(), json!(crate::smtp::now_rfc3339()));
            Ok(Value::Object(body))
        }
        // a broken connection without an answer stays a retry here, as before
        // no connection: a refusal at the greeting as before, else a retry
        Sent::Connect(d) if smtp_code(&d).is_some_and(|c| c.starts_with('5')) => Err(Step::Fail(fail("send.rejected", d))),
        Sent::Transient(d) | Sent::Unclear(d) | Sent::Connect(d) => Err(Step::Fail(Fail { error_id: "send.transient".into(), description: d, hint: None, retry: true, refusal_final: None })),
        Sent::Permanent(d) => Err(Step::Fail(fail("send.rejected", d))),
        Sent::Unsendable(id, d) => Err(Step::Fail(fail(id, d))),
        // no usable password: the mailbox's, as before
        Sent::Secret(d) => Err(Step::Infra(format!("SMTP login for mailbox {mailbox}: {d}"))),
        // other refusals of the login stay refusals of the mail here, as before
        Sent::Login(d) if !matches!(smtp_code(&d).as_deref(), Some("530" | "534" | "535")) => Err(Step::Fail(fail("send.rejected", d))),
        Sent::Login(d) => Err(Step::Infra(format!("SMTP login for mailbox {mailbox}: {d}"))),
        Sent::Journal(d) => Err(Step::Infra(format!("not sent: {d}"))),
    }
}

/// Uploads the files of a container's entries; forgets the tickets it got
/// when one fails. Gives `(entry index, ticket)` for each.
pub(crate) fn upload_entries(client: &Client, who: &str, r: &i3cm_unpack::Report, dir: &Path, which: &[usize]) -> Result<Vec<(usize, Up)>, Step> {
    let mut done: Vec<(usize, Up)> = Vec::new();
    for &i in which {
        let e = &r.entries[i];
        let (Some(f), Some(sha)) = (e.file.as_deref(), e.sha256.as_deref()) else { continue };
        match client.upload(&dir.join(f), sha, Some(&e.media_type), Some(&upload_name(&e.name)), None, &mut |_| {}) {
            Ok(u) => done.push((i, u.into())),
            Err(err) => {
                if let Error::Infra(m) = &err {
                    i3cm_tickets::interrupted(who, m, e.size);
                }
                drop_uploads(who, "another upload of the same call failed", done.iter().map(|(_, u)| u.size));
                return Err(infra_or_fail(err, "upload"));
            }
        }
    }
    Ok(done)
}

/// The file name an upload of an entry carries: the core takes 1 to 255
/// bytes without path separators. The entry's full path goes to the module
/// separately; here only its last segment, cut at a character boundary.
pub(crate) fn upload_name(path: &str) -> String {
    let last = path.rsplit(['/', '\\']).find(|s| !s.trim().is_empty()).unwrap_or("").trim();
    let mut end = last.len().min(255);
    while !last.is_char_boundary(end) {
        end -= 1;
    }
    if end == 0 { "part".to_string() } else { last[..end].to_string() }
}

/// Forgets tickets that no operation took. The core has no way to take a
/// ticket back: it expires by itself and counts against the account's
/// staging space until then. One line per ticket with the cause and the
/// size in bytes, never the ticket itself.
/// A finished upload as the drone keeps it: the ticket is a [`Ticket`],
/// which `Debug` output never shows.
#[derive(Debug, Clone)]
pub(crate) struct Up {
    pub ticket: Ticket,
    pub size: u64,
}

impl From<Uploaded> for Up {
    fn from(u: Uploaded) -> Up {
        Up { ticket: Ticket(u.ticket), size: u.size }
    }
}

pub(crate) fn drop_uploads(who: &str, why: &str, sizes: impl Iterator<Item = u64>) {
    for size in sizes {
        i3cm_tickets::forgotten(who, why, size);
    }
}

/// The result of the TNEF reader for `addTnefParts`.
fn tnef_result(client: &Client, ex: &crate::container::Extractor, input: &Value, dir: &Path, mut body: Map<String, Value>, tickets: &mut Vec<u64>) -> Result<Value, Step> {
    use i3cm_unpack::{Kind, Limits, Outcome as O};
    let inputs = fetch_inputs(client, input["inputs"].as_array().map(Vec::as_slice).unwrap_or(&[]), dir)?;
    let Some(tnef) = inputs.first() else { return Err(Step::Fail(fail("drone.bad_input", "the job names no input"))) };
    let out = dir.join("parts");
    std::fs::create_dir_all(&out).map_err(|e| Step::Infra(format!("work dir: {e}")))?;
    // mail checks the TNEF it read against this: always sent.
    if !body.contains_key("sha256") {
        let sha = input["inputs"][0]["sha256"].as_str().map(String::from).map(Ok).unwrap_or_else(|| i3cm_core_client::sha256_file(&tnef.path)).map_err(|e| Step::Infra(format!("work file: {e}")))?;
        body.insert("sha256".into(), json!(sha));
    }
    let r = ex.run(Kind::Tnef, &tnef.path, &out, Limits::TNEF);
    let note = crate::container::note(&r);
    if r.outcome == O::Failed {
        let id = r.reason.clone().unwrap_or_else(|| "tnef.broken".into());
        // The extraction not started: the machine's trouble, nothing reported.
        if id == "unpack.start" {
            return Err(Step::Infra(note));
        }
        // The id goes in front of the description anyway: not twice.
        let detail = note.strip_prefix(id.as_str()).map(|d| d.trim_start_matches("; ").to_string()).unwrap_or(note);
        let detail = if detail.is_empty() { "the TNEF stream cannot be read".to_string() } else { detail };
        // A crash may be the machine's too (memory): retry, which mail counts.
        return Err(Step::Fail(Fail { retry: id == "unpack.crashed", ..fail(&id, detail) }));
    }
    let which: Vec<usize> = (0..r.entries.len()).collect();
    let ups = upload_entries(client, "job", &r, &out, &which)?;
    tickets.extend(ups.iter().map(|(_, u)| u.size));
    let parts: Vec<Value> = ups
        .iter()
        .map(|(i, u)| {
            let e = &r.entries[*i];
            json!({"ticket": u.ticket.as_str(), "filename": e.name, "mediaType": e.media_type, "size": e.size, "sha256": e.sha256})
        })
        .collect();
    let outcome = match r.outcome {
        O::Ok | O::Empty => "ok",
        O::Partial => "partial",
        O::Skipped | O::Failed => "skipped",
    };
    body.insert("outcome".into(), json!(outcome));
    body.insert("parts".into(), Value::Array(parts));
    // The child turns HTML into Markdown; HTML itself never goes to the
    // module as Markdown (only an extraction in this process leaves it).
    if let Some(i3cm_unpack::Body::Text(md)) = &r.body {
        if !md.trim().is_empty() {
            body.insert("body".into(), json!({"md": md}));
        }
    }
    if !note.is_empty() {
        body.insert("note".into(), json!(note));
    }
    body.insert("toolVersion".into(), json!(format!("{} {}", crate::container::TOOL, crate::container::TOOL_VERSION)));
    Ok(Value::Object(body))
}

/// The idempotency key of one step of a locked job.
pub(crate) fn job_key(job: &Granted, op: &str) -> String {
    idempotency_key(&["job", &job.object, &job.lock, op])
}

/// The job's input, from the module's input op.
fn fetch_input(client: &Client, cfg: &JobConfig, job: &Granted) -> Result<Value, Step> {
    let (m, op) = split_op(&cfg.input_op);
    client.module_op_held(m, op, &json!({"id": job.object}), &job_key(job, "input"), Some((&job.lock, false))).map(|r| r.body).map_err(|e| match closed_by(cfg, job, &e, true) {
        Some(id) => Step::Infra(format!("{CLOSED}{}: {id}", cfg.input_op)),
        None => infra_or_fail(e, &cfg.input_op),
    })
}

/// Works on one locked job.
pub fn run_one(client: &Client, cfg: &JobConfig, exec: &dyn Executor, work: &Path, job: &Granted) -> Outcome {
    // An executor with its own reports (the cutter: groups, own keys).
    if let Some(o) = exec.run_own(client, cfg, work, job) {
        return o;
    }
    if !crate::unpack::is_id(&job.object) {
        let _ = client.release_lock_held(&job.lock);
        return Outcome::Infra(format!("not an object id: {:?}", job.object.chars().take(80).collect::<String>()));
    }
    // TNEF parts would hang on the object: a frozen one is left alone.
    if exec.needs_unfrozen() && !cfg.work_on_frozen {
        match client.get(&format!("/v1/objects/{}", job.object)) {
            Ok(o) if o.body["frozen"].as_bool() == Some(true) => return leave_frozen(client, cfg, job),
            Ok(_) => {}
            Err(e) => return finish(client, cfg, exec, job, Err(infra_or_fail(e, "object")), &[]),
        }
    }
    let _keeper = Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    // Sizes of the tickets the body for the done op carries.
    let mut tickets = Vec::new();
    let r = fetch_input(client, cfg, job).and_then(|input| execute(client, cfg, exec, work, job, &input, &mut tickets));
    finish(client, cfg, exec, job, r, &tickets)
}

/// A frozen object: no extraction, no upload, no op; the lock is freed and
/// the object listed.
fn leave_frozen(client: &Client, cfg: &JobConfig, job: &Granted) -> Outcome {
    let _ = client.release_lock_held(&job.lock);
    cfg.skip.add(&job.object, Reason::Frozen);
    Outcome::Skipped("frozen".into())
}

/// Runs the executor on a job's input; the body for the done op.
fn execute(client: &Client, cfg: &JobConfig, exec: &dyn Executor, work: &Path, job: &Granted, input: &Value, tickets: &mut Vec<u64>) -> Result<Value, Step> {
    let dir = work.join(format!("job-{}", job.object));
    let _ = std::fs::create_dir_all(&dir);
    let r = (|| -> Result<Value, Step> {
        if cfg.fail_with == FailWith::Kernel {
            if let Some((field, other)) = WORK_FIELDS.iter().find_map(|f| input[*f].as_str().filter(|o| *o != job.object).map(|o| (*f, o))) {
                let other: String = other.chars().take(80).collect();
                cfg.skip.add(&job.object, Reason::Closed);
                return Err(Step::Infra(format!("the job names its work on another object ({field} {other:?}); that one comes from its own filter")));
            }
        }
        let own = exec.name();
        let named = input["worker"].as_str();
        // A send job (mail:sendJob) need not name its executor.
        if named.map(|n| n != own).unwrap_or(!exec.unnamed_ok()) {
            return Err(Step::Fail(fail("drone.worker_mismatch", format!("the job names worker {named:?}, this drone runs {own:?}"))));
        }
        let mut base = Map::new();
        base.insert("id".into(), json!(job.object));
        base.insert("status".into(), json!(cfg.done_status));
        if cfg.echo_sha256 {
            if let Some(sha) = input["inputs"][0]["sha256"].as_str() {
                base.insert("sha256".into(), json!(sha));
            }
        }
        exec.result(client, cfg, job, input, &dir, base, tickets)
    })();
    let _ = std::fs::remove_dir_all(&dir);
    r
}

/// Reports a failure of an executor that runs the job itself (the fail op,
/// a closed job, a stop or an infrastructure error) and frees the lock.
pub(crate) fn report_failure(client: &Client, cfg: &JobConfig, exec: &dyn Executor, job: &Granted, step: Step) -> Outcome {
    finish(client, cfg, exec, job, Err(step), &[])
}

/// Reports a job's result (done op or fail op) and releases what is left.
fn finish(client: &Client, cfg: &JobConfig, exec: &dyn Executor, job: &Granted, r: Result<Value, Step>, tickets: &[u64]) -> Outcome {
    let key = |op: &str| job_key(job, op);
    let report = |op_name: &str, body: &Value| {
        let (m, op) = split_op(op_name);
        client.module_op_held(m, op, body, &key(op_name), Some((&job.lock, true))).map(|r| log_warnings(&job.object, op_name, &r.body))
    };
    let forget = || exec.forget(&job.object);
    if r.is_ok() {
        NO_MAILBOX_IN_A_ROW.clear(&job.object);
        INPUT_GONE_BEFORE.clear(&job.object);
    }
    // An input gone a second time for this job: reported as before.
    let r = match r {
        Err(Step::Infra(m)) if m.starts_with(GONE) && INPUT_GONE_BEFORE.bump(&job.object) > 1 => {
            INPUT_GONE_BEFORE.clear(&job.object);
            Err(Step::Fail(Fail { error_id: "object.not_found".into(), description: format!("{}; gone on an earlier offer, too", &m[GONE.len()..]), hint: None, retry: false, refusal_final: Some(false) }))
        }
        r => r,
    };
    let r = match r {
        Ok(body) => {
            let res = report(&cfg.done_op, &body);
            // The done op consumes the tickets. When it was refused, or a
            // busy answer came before anything was done, they were not
            // taken: forgotten (they expire). After a network error or
            // idempotency.in_progress the op may still run or have
            // committed: nothing is said about them.
            if matches!(&res, Err(e @ (Error::Refused { .. } | Error::Auth { .. })) if e.error_id() != "idempotency.in_progress") || matches!(&res, Err(e) if crate::unpack::not_run(e)) {
                drop_uploads("job", &format!("{} refused", cfg.done_op), tickets.iter().copied());
            }
            match res {
                Ok(()) => {
                    // A module may leave parts it has already (after a
                    // partial run); their tickets expire unused. The answer
                    // does not say which, so nothing is logged for them.
                    forget();
                    TICKETS.ok(&job.object);
                    // only now: a done op refused with room.protected keeps the streak
                    protected_over(&job.object);
                    return Outcome::Done;
                }
                // Closed already (another drone, or a report before a lost answer).
                Err(e) if closed_by(cfg, job, &e, false).is_some() => Err(Step::Infra(format!("{CLOSED}{}: {}", cfg.done_op, e.error_id()))),
                // Frozen between the read and the op: left alone as frozen.
                Err(e) if exec.needs_unfrozen() && e.error_id() == "object.frozen" => return leave_frozen(client, cfg, job),
                // A ticket the core does not know: a new attempt uploads
                // anew; twice in a row on the job, it is reported as retry
                // and passed over for a while; on many jobs in a row the
                // drone stops.
                Err(e) if i3cm_core_client::is_ticket_invalid(&e) => {
                    let t = TICKETS.invalid(&job.object);
                    if t.stop {
                        let _ = client.release_lock_held(&job.lock);
                        return Outcome::Stop(format!("ticket.invalid on {} jobs in a row", i3cm_core_client::MAX_DENIED_IN_A_ROW));
                    }
                    if t.twice {
                        cfg.skip.add(&job.object, Reason::TicketInvalid);
                        Err(Step::Fail(Fail { error_id: "drone.ticket_invalid".into(), description: format!("{}: ticket.invalid twice in a row", cfg.done_op), hint: None, retry: true, refusal_final: None }))
                    } else {
                        Err(infra_or_fail(e, &cfg.done_op))
                    }
                }
                Err(e @ (Error::Refused { .. } | Error::Auth { .. })) => Err(infra_or_fail(e, &cfg.done_op)),
                Err(e) => Err(Step::Infra(i3cm_tickets::redact(&format!("{}: {e:?}", cfg.done_op)))),
            }
        }
        Err(s) => Err(s),
    };
    match r {
        Ok(()) => Outcome::Done,
        Err(Step::Infra(m)) if m.starts_with(CLOSED) => {
            let _ = client.release_lock_held(&job.lock);
            forget();
            // The filter may still offer it for a while: it rests, so the
            // drone does not take it again at once.
            cfg.skip.add(&job.object, Reason::Closed);
            say(format!("job: {} closed already ({}); nothing reported", job.object, &m[CLOSED.len()..]));
            Outcome::Done
        }
        // An input gone or not visible (404 naming it), the first time for
        // this job: nothing reported, the job rests; many different inputs
        // in a row stop the drone (the run's tally).
        Err(Step::Infra(m)) if m.starts_with(GONE) => {
            let _ = client.release_lock_held(&job.lock);
            forget();
            cfg.skip.add(&job.object, Reason::Gone);
            say(format!("job: {} {m}: an input is gone or not visible to this account; nothing reported, it rests (on the next offer it fails)", job.object));
            Outcome::Skipped(m)
        }
        // The account cannot use the mailbox: nothing reported, the mail
        // stays queued; it rests, longer each time; on many jobs in a row
        // the drone stops (refusals of rights).
        Err(Step::Infra(m)) if m.contains(NO_MAILBOX) => {
            let _ = client.release_lock_held(&job.lock);
            let rest = mailbox_rest(NO_MAILBOX_IN_A_ROW.bump(&job.object));
            cfg.skip.add_for(&job.object, Reason::NoMailbox, rest);
            say(format!("job: WARNING: {}: the drone's account cannot see the job's mailbox (read missing?) or the mail has none ({}): a setup error, not the mail's; give the account read on the mailbox. Nothing reported, the mail stays queued; it rests {} minutes", job.object, &m[DENIED.len()..], rest / 60));
            Outcome::Infra(m)
        }
        // A protected room: nothing written, nothing counted; the job
        // rests, longer each time, and its report goes again later.
        Err(Step::Infra(m)) if is_protected(&m) => {
            let _ = client.release_lock_held(&job.lock);
            rest_protected(&cfg.skip, &job.object, &m);
            Outcome::Infra(m)
        }
        Err(Step::Infra(m)) => {
            let _ = client.release_lock_held(&job.lock);
            Outcome::Infra(m)
        }
        Err(Step::Stop(m)) => {
            let _ = client.release_lock_held(&job.lock);
            Outcome::Stop(m)
        }
        Err(Step::Fail(mut f)) => {
            if cfg.retry_ids.iter().any(|r| r == &f.error_id) {
                f.retry = true;
                f.refusal_final = f.refusal_final.map(|_| false);
            }
            if cfg.fail_with == FailWith::Kernel {
                // The lock is gone: another drone may hold the work now, so
                // no attempt is counted for it here. The object rests, so a
                // lock lost every time does not repeat the whole work at once.
                if LOCK_LOST.contains(&f.error_id.as_str()) {
                    let _ = client.release_lock_held(&job.lock);
                    cfg.skip.add(&job.object, Reason::LockHeld);
                    say(format!("job: {} lock lost ({}); nothing reported, it rests", job.object, f.error_id));
                    return Outcome::Infra(format!("lock lost: {}", f.error_id));
                }
                let fin = !cfg.retry_ids.contains(&f.error_id) && (kernel_final(&f) || cfg.failed_ids.contains(&f.error_id));
                return report_to_kernel(client, cfg, exec, job, &f, fin);
            }
            if f.retry && !cfg.attempts_attr.is_empty() && cfg.max_attempts > 0 {
                let n = attempts_of(client, &job.object, &cfg.attempts_attr).unwrap_or(0);
                if n + 1 >= cfg.max_attempts {
                    f.retry = false;
                    f.description = format!("gave up after {} attempts; last: {}", n + 1, f.description);
                }
            }
            let status = if f.retry { "retry" } else { "failed" };
            let description: String = i3cm_tickets::redact(&f.description).chars().take(2000).collect();
            // `error` for modules that keep one line (mail:sent's sendError).
            let mut body = json!({"id": job.object, "status": status, "errorId": f.error_id, "description": description, "error": format!("{}: {description}", f.error_id)});
            if let Some(h) = f.hint {
                body["hint"] = json!(h);
            }
            let res = report(&cfg.fail_op, &body);
            if res.is_ok() {
                protected_over(&job.object);
            }
            match res {
                Ok(()) if f.retry => Outcome::Retry(f.error_id),
                Ok(()) => {
                    forget();
                    Outcome::Failed(f.error_id)
                }
                // Closed already (reported before, after a lost answer): a 409
                // of the module itself, not a passing one of the core.
                Err(Error::Refused { status: 409, ref error_id, .. }) if !PASSING.contains(&error_id.as_str()) => {
                    forget();
                    let _ = client.release_lock_held(&job.lock);
                    Outcome::Done
                }
                // The failure into a protected room: not reported, not
                // counted; the job rests and comes again.
                Err(e) if e.error_id() == PROTECTED => {
                    let _ = client.release_lock_held(&job.lock);
                    rest_protected(&cfg.skip, &job.object, &cfg.fail_op);
                    Outcome::Infra(protected_line(&cfg.fail_op, &e))
                }
                Err(e) if is_stop(&e) => {
                    let _ = client.release_lock_held(&job.lock);
                    Outcome::Stop(i3cm_tickets::redact(&format!("{}: {e}", cfg.fail_op)))
                }
                Err(e) => {
                    let _ = client.release_lock_held(&job.lock);
                    let denied = if i3cm_core_client::is_denied(&e) || MAILBOX_DENIED.contains(&e.error_id()) { DENIED } else { "" };
                    Outcome::Infra(i3cm_tickets::redact(&format!("{denied}{}: {e:?}", cfg.fail_op)))
                }
            }
        }
    }
}

/// Whether a failed attempt is final for the kernel: a refusal only when it
/// said `params.final: true`, the drone's own failure when it would have
/// been reported `failed`.
pub(crate) fn kernel_final(f: &Fail) -> bool {
    // The input changed since the job named it: the next job takes the new one.
    if NOT_FINAL.contains(&f.error_id.as_str()) {
        return false;
    }
    match f.refusal_final {
        Some(fin) => fin,
        None => !f.retry,
    }
}

/// Raises the test binary's soft limit of open files to its hard limit,
/// once: every mock core keeps its listener for the whole run.
#[cfg(test)]
pub(crate) fn raise_fd_limit() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // SAFETY: getrlimit and setrlimit with a valid pointer to a local struct.
        unsafe {
            let mut r = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut r) == 0 && r.rlim_cur < r.rlim_max {
                r.rlim_cur = r.rlim_max;
                libc::setrlimit(libc::RLIMIT_NOFILE, &r);
            }
        }
    });
}

/// A mock core for the tests, after [`raise_fd_limit`].
#[cfg(test)]
pub(crate) fn test_mock() -> i3cm_core_client::mock::Mock {
    raise_fd_limit();
    i3cm_core_client::mock::Mock::start()
}

/// The drone's own failures that are never final on the kernel's path.
pub(crate) const NOT_FINAL: &[&str] = &["drone.input_changed"];

/// Fields of an input op's answer that name the object the work is on
/// (mail's `archiveJob`: `archiveOrder` the mail, `archivePdf` an open
/// archive PDF). On the kernel's failure path the drone reports on the
/// object it locked, so work named on another object is left to the filter
/// that offers that one.
pub const WORK_FIELDS: &[&str] = &["archiveOrder", "archivePdf"];

/// The kernel's `message` at most, in characters.
pub const MAX_MESSAGE: usize = 1000;
/// The kernel's `log` at most is 64 KiB; the drone stays below.
const MAX_LOG: usize = 60 * 1024;
/// `tool` and `toolVersion` at most, in characters.
const MAX_TOOL: usize = 200;
/// Answers of the kernel's `fail` after which the object rests: there is
/// nothing to report (an open failure, the processing type not attached).
pub const FAILURE_REST: &[&str] = &["failure.open", "failure.not_attached"];
/// The processing type is none (`--fail-type` wrong): a setup error.
pub const NOT_PROCESSING: &str = "failure.not_processing";
/// Answers of the kernel's `fail` after which it goes once more, shortened.
const FAILURE_SHORTEN: &[&str] = &["failure.bad_message", "failure.log_too_large"];
/// Answers that prove the kernel did not take a request: it may go again.
const NOT_TAKEN: &[&str] = &["server.busy", "tenant.busy", "order.retry"];
/// Sends of one `fail` at most when the kernel did not take it.
const SENDS: u32 = 3;
/// Repeats of one `fail` after a lost answer, with the same key, on a
/// kernel that honours it.
const LOST_REPEATS: u32 = 1;

/// One line, without control characters.
fn one_line(s: &str) -> String {
    s.chars().map(|c| if c.is_control() { ' ' } else { c }).collect()
}

/// Where the kernel's `fail` goes: the core's address and the bearer.
/// `fail` is sent outside the client's own resends, always with an
/// `Idempotency-Key` from the object, the lock and the processing type.
/// Kernels before 0.13.0-alpha.2 do not evaluate the key, so there a resend
/// after a lost answer would count the attempt twice: it is sent once. A
/// kernel that honours the key (K-73, announced with the feature `failures`
/// of 0.13.0-alpha.2: `idempotent`) gets one repeat with the same key after
/// a lost answer; a repeat of a report under the same lock by filter is the
/// same attempt there (`"counted": false`).
#[derive(Debug, Clone)]
pub struct FailRoute {
    pub base: String,
    pub token: FailToken,
    pub idempotent: bool,
}

/// The kernel's feature that comes with `fail` honouring `Idempotency-Key`
/// (0.13.0-alpha.2, K-72 and K-73 together; confirmed by the kernel as the
/// sign of K-73 until its own feature comes with K-136).
pub const IDEMPOTENT_FAIL_FEATURE: &str = "failures";
/// The kernel's own feature for it, from K-136 (0.13.0-alpha.5) on.
pub const IDEMPOTENT_FAIL_FEATURE_K136: &str = "fail-idempotency";

/// Whether the kernel's `fail` honours `Idempotency-Key`: its
/// `GET /v1/version` lists [`IDEMPOTENT_FAIL_FEATURE`].
pub fn kernel_fail_idempotent(answer: &Value) -> bool {
    answer["features"].as_array().is_some_and(|f| f.iter().any(|x| [IDEMPOTENT_FAIL_FEATURE, IDEMPOTENT_FAIL_FEATURE_K136].contains(&x.as_str().unwrap_or(""))))
}

#[derive(Clone)]
pub enum FailToken {
    /// A token as it stands (tests).
    #[cfg_attr(not(test), allow(dead_code))]
    Fixed(String),
    /// The drone's token file, read at each send (it holds the current token).
    File(PathBuf),
}

impl std::fmt::Debug for FailToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FailToken::Fixed(_) => f.write_str("Fixed(..)"),
            FailToken::File(p) => write!(f, "File({})", p.display()),
        }
    }
}

/// What came of one send of `fail` (or of another request sent once
/// through the route, such as the begin and the end of a transaction).
#[derive(Debug)]
pub(crate) enum Sent {
    Answer(Value),
    /// A refusal or a busy answer of the core: nothing was counted.
    Refused(Error),
    /// Not sent at all (name resolution, connection refused).
    Unsent(String),
    /// Sent, the outcome unknown (time-out, broken connection, 5xx, a
    /// proxy's 502/504, `idempotency.in_progress`): the attempt may have
    /// been counted.
    Unknown(String),
}

/// The read timeout of a `fail`.
const FAIL_READ: Duration = Duration::from_secs(120);

impl FailRoute {
    /// One `POST` to the kernel, never repeated: what came of it.
    pub(crate) fn post_once(&self, path: &str, body: &Value, key: Option<&str>, read: Duration) -> Sent {
        let token = match &self.token {
            FailToken::Fixed(t) => t.clone(),
            FailToken::File(p) => match std::fs::read_to_string(p) {
                Ok(t) => t.trim().to_string(),
                Err(e) => return Sent::Unsent(format!("token file: {e}")),
            },
        };
        let agent = ureq::AgentBuilder::new().timeout_connect(Duration::from_secs(10)).timeout_read(read).redirects(0).build();
        let url = format!("{}{path}", self.base.trim_end_matches('/'));
        let mut req = agent.post(&url).set("Authorization", &format!("Bearer {token}"));
        if let Some(k) = key {
            req = req.set("Idempotency-Key", k);
        }
        match req.send_json(body.clone()) {
            Ok(r) if (300..400).contains(&r.status()) => Sent::Unknown(format!("HTTP {} redirect not followed", r.status())),
            Ok(r) => match r.into_string() {
                Ok(t) => Sent::Answer(serde_json::from_str(&t).unwrap_or(Value::Null)),
                Err(e) => Sent::Unknown(format!("read answer: {e}")),
            },
            Err(ureq::Error::Status(code, r)) => {
                let e = i3cm_core_client::classify(code, &r.into_string().unwrap_or_default());
                match &e {
                    Error::Infra(m) if NOT_TAKEN.iter().any(|id| m.contains(id)) => Sent::Refused(e),
                    Error::Infra(m) => Sent::Unknown(m.clone()),
                    // the same key still running: its outcome is not known
                    e @ Error::Refused { .. } if e.error_id() == "idempotency.in_progress" => Sent::Unknown(e.to_string()),
                    _ => Sent::Refused(e),
                }
            }
            Err(ureq::Error::Transport(t)) if matches!(t.kind(), ureq::ErrorKind::Dns | ureq::ErrorKind::ConnectionFailed) => Sent::Unsent(t.to_string()),
            Err(e) => Sent::Unknown(e.to_string()),
        }
    }

    /// Sends until the kernel answers, but again only while it provably
    /// did not take the request (at most [`SENDS`] sends of that kind);
    /// after a lost answer once more with the same key, when the kernel
    /// honours it (`idempotent`, at most [`LOST_REPEATS`] besides).
    fn send_once(&self, path: &str, body: &Value, key: &str) -> Sent {
        let (mut plain, mut lost) = (0, 0);
        loop {
            plain += 1;
            let r = self.post_once(path, body, Some(key), FAIL_READ);
            let again = matches!(&r, Sent::Unsent(_) | Sent::Refused(Error::Infra(_))) && plain < SENDS;
            let repeat = self.idempotent && lost < LOST_REPEATS && matches!(&r, Sent::Unknown(_));
            if repeat {
                lost += 1;
                plain -= 1;
                if let Sent::Unknown(m) = &r {
                    say(format!("job: fail: the answer was lost ({}); once more with the same key", i3cm_tickets::redact(m)));
                }
            }
            if !(again || repeat) {
                return r;
            }
            std::thread::sleep(Duration::from_millis(if cfg!(test) { 0 } else { 2000 * u64::from(plain + lost) }));
        }
    }
}

/// The body of the kernel's `fail`: `message` is `<error_id>: <description>`
/// in one line, at most [`MAX_MESSAGE`] characters (an executor may give a
/// shorter one without content, [`Executor::kernel_message`]); `log` only
/// technical details (the drone, the executor, the whole description when
/// the message does not carry it).
pub(crate) fn kernel_fail_body(cfg: &JobConfig, exec: &dyn Executor, f: &Fail, fin: bool) -> Value {
    let (tool, version) = exec.tool();
    let full = one_line(&i3cm_tickets::redact(&format!("{}: {}", f.error_id, f.description)));
    let message: String = match exec.kernel_message(f) {
        Some(m) => one_line(&i3cm_tickets::redact(&m)),
        None => full.clone(),
    }
    .chars()
    .take(MAX_MESSAGE)
    .collect();
    let mut log = format!("{DRONE} {DRONE_VERSION}, executor {}, {}", exec.name(), if fin { "final" } else { "not final" });
    if let Some(h) = &f.hint {
        log.push_str(&format!("; hint: {}", one_line(&i3cm_tickets::redact(h))));
    }
    if message != full {
        log.push_str("; whole description: ");
        log.push_str(&full);
    }
    let log: String = log.chars().take(MAX_LOG / 4).collect();
    let cut = |s: String| s.chars().take(MAX_TOOL).collect::<String>();
    json!({"type": cfg.fail_type, "message": message, "final": fin, "tool": cut(tool), "toolVersion": cut(version), "log": log})
}

/// The `Idempotency-Key` of the kernel's `fail`: one report per object,
/// lock and processing type (a second report under the same lock by filter
/// is the same attempt for the kernel anyway).
pub(crate) fn fail_key(object: &str, lock: &str, fail_type: &str) -> String {
    i3cm_core_client::idempotency_key(&["kernel-fail", object, lock, fail_type])
}

/// Reports a failed attempt to the kernel (`POST /v1/objects/{id}/fail`)
/// while the lock is still held, then releases the lock. The kernel counts:
/// `failed` in its answer is the end of the work, anything else a retry
/// after its waiting time. After an unknown outcome it goes once more with
/// the same key where the kernel honours it (see [`FailRoute`]), then the
/// object rests and nothing goes again.
pub(crate) fn report_to_kernel(client: &Client, cfg: &JobConfig, exec: &dyn Executor, job: &Granted, f: &Fail, fin: bool) -> Outcome {
    let release = || {
        let _ = client.release_lock_held(&job.lock);
    };
    // A stop is no failure: what it broke (a child killed by the group's
    // signal) is not counted. A begun effect (a send) is still reported.
    if crate::held::global().stops_for(Some(&job.lock)) {
        release();
        return Outcome::Infra(format!("{}: {}; not reported", f.error_id, crate::held::STOPS));
    }
    let Some(route) = &cfg.fail_route else {
        release();
        return Outcome::Stop("--fail-with kernel without a route to the kernel".into());
    };
    let path = format!("/v1/objects/{}/fail", job.object);
    let body = kernel_fail_body(cfg, exec, f, fin);
    let key = fail_key(&job.object, &job.lock, &cfg.fail_type);
    let mut r = route.send_once(&path, &body, &key);
    if let Sent::Refused(e) = &r {
        if FAILURE_SHORTEN.contains(&e.error_id()) {
            say(format!("job: {} fail: {}; once more, shortened", job.object, e.error_id()));
            let mut short = body.clone();
            short["message"] = json!(format!("{}: the description was refused by the kernel", one_line(&i3cm_tickets::redact(&f.error_id))).chars().take(MAX_MESSAGE).collect::<String>());
            short["log"] = json!(format!("{DRONE} {DRONE_VERSION}, executor {}", exec.name()));
            r = route.send_once(&path, &short, &format!("{key}-short"));
        }
    }
    let e = match r {
        Sent::Answer(b) => {
            release();
            protected_over(&job.object);
            say(format!(
                "job: {} fail {} {}: attempt {} of {}, failed {}, counted {}{}",
                job.object,
                cfg.fail_type,
                f.error_id,
                b["attempts"],
                b["retries"],
                b["failed"],
                b["counted"],
                b["retryAfter"].as_str().map(|t| format!(", again after {t}")).unwrap_or_default()
            ));
            return if b["failed"].as_bool() == Some(true) {
                exec.forget(&job.object);
                Outcome::Failed(f.error_id.clone())
            } else {
                Outcome::Retry(f.error_id.clone())
            };
        }
        r @ (Sent::Unsent(_) | Sent::Unknown(_)) => {
            let (maybe, m) = match r {
                Sent::Unknown(m) => ("the kernel may have counted it", m),
                Sent::Unsent(m) => ("it did not reach the kernel", m),
                _ => unreachable!(),
            };
            release();
            cfg.skip.add(&job.object, Reason::Unavailable);
            let m = i3cm_tickets::redact(&m);
            say(format!("job: {} fail {}: {m}; not sent again ({maybe}), it rests", job.object, cfg.fail_type));
            return Outcome::Infra(format!("fail {}: {m}", cfg.fail_type));
        }
        Sent::Refused(e) => e,
    };
    release();
    match e {
        // a protected room: not counted; the object rests and comes again
        e if e.error_id() == PROTECTED => {
            rest_protected(&cfg.skip, &job.object, &format!("fail {}", cfg.fail_type));
            Outcome::Infra(protected_line(&format!("fail {}", cfg.fail_type), &e))
        }
        e if e.error_id() == NOT_PROCESSING => Outcome::Stop(format!("fail {}: {NOT_PROCESSING}: the type is no processing type (no @retries); --fail-type must be the processing type of the filter", cfg.fail_type)),
        e if FAILURE_REST.contains(&e.error_id()) => {
            cfg.skip.add(&job.object, Reason::FailureRefused);
            let why = if e.error_id() == "failure.open" { "a failure is open already" } else { "the processing type is no longer attached" };
            say(format!("job: {} fail {}: {} ({why}); nothing reported, it rests", job.object, cfg.fail_type, e.error_id()));
            Outcome::Skipped(format!("{}: {why}", e.error_id()))
        }
        e if e.error_id() == "lock.held" => {
            cfg.skip.add(&job.object, Reason::LockHeld);
            Outcome::Infra(format!("fail {}: lock.held; the object comes again", cfg.fail_type))
        }
        // a refused token: nothing counted; the client's next call deals with it
        Error::Auth { status: 401, error_id, .. } => {
            cfg.skip.add(&job.object, Reason::Unavailable);
            Outcome::Infra(format!("fail {}: {error_id}", cfg.fail_type))
        }
        e if is_stop(&e) => Outcome::Stop(i3cm_tickets::redact(&format!("fail {}: {e}", cfg.fail_type))),
        e @ Error::Auth { .. } => Outcome::Infra(i3cm_tickets::redact(&format!("{DENIED}fail {}: {e:?}", cfg.fail_type))),
        e => {
            cfg.skip.add(&job.object, Reason::FailureRefused);
            say(format!("job: {} fail {} refused: {}; it rests", job.object, cfg.fail_type, i3cm_tickets::redact(&e.to_string())));
            Outcome::Infra(i3cm_tickets::redact(&format!("fail {}: {e:?}", cfg.fail_type)))
        }
    }
}

/// The kernel's version from `GET /v1/version`: whether it takes `fail`
/// (0.13.0 or later, its pre-releases included, or `failures` among its
/// `features`).
pub fn kernel_has_fail(answer: &Value) -> bool {
    if answer["features"].as_array().is_some_and(|f| f.iter().any(|x| x.as_str() == Some("failures"))) {
        return true;
    }
    let v = answer["version"].as_str().unwrap_or("").trim_start_matches('v');
    let core = v.split(['-', '+']).next().unwrap_or("");
    let n: Vec<u64> = core.split('.').map(|p| p.parse().unwrap_or(0)).collect();
    let (major, minor) = (n.first().copied().unwrap_or(0), n.get(1).copied().unwrap_or(0));
    major > 0 || minor >= 13
}

/// What a run did; shared by the threads of a send run.
#[derive(Default)]
struct Tally {
    done: AtomicUsize,
    failed: AtomicUsize,
    infra: AtomicUsize,
    denials: i3cm_core_client::Denials,
    gone: GoneStreak,
    filters: FilterRefusals,
}

impl Tally {
    /// Counts one job's outcome and waits as it asks (after a retry or an
    /// infrastructure error); sets `stop` when the drone has to stop.
    fn note(&self, job: &Granted, o: Outcome, t: Instant, deadline: Instant, stop: &AtomicBool) {
        match o {
            Outcome::Done => {
                self.done.fetch_add(1, Ordering::Relaxed);
                self.denials.ok();
                self.gone.reset();
                eprintln!("job: {} done {:.1}s", job.object, t.elapsed().as_secs_f64());
            }
            Outcome::Failed(id) => {
                self.failed.fetch_add(1, Ordering::Relaxed);
                self.denials.ok();
                self.gone.reset();
                eprintln!("job: {} failed: {id}", job.object);
            }
            Outcome::Retry(id) => {
                self.infra.fetch_add(1, Ordering::Relaxed);
                self.denials.ok();
                self.gone.reset();
                eprintln!("job: {} retry later: {id}", job.object);
                std::thread::sleep(Duration::from_secs(10).min(deadline.saturating_duration_since(Instant::now())));
            }
            Outcome::Stop(m) => {
                eprintln!("job: {} stopping: {m}; nothing reported, the job stays", job.object, m = i3cm_tickets::redact(&m));
                stop.store(true, Ordering::Relaxed);
            }
            Outcome::Skipped(why) => {
                eprintln!("job: {} left alone: {why}", job.object);
                if why.starts_with(GONE) && self.gone.seen(gone_key(&why, &job.object)) {
                    say(format!("job: {}; stopping", gone_stop_line()));
                    stop.store(true, Ordering::Relaxed);
                }
            }
            Outcome::Infra(m) => {
                self.infra.fetch_add(1, Ordering::Relaxed);
                eprintln!("job: {} infra: {m}", job.object, m = i3cm_tickets::redact(&m));
                // the object rests; the others go on at once
                if is_protected(&m) {
                    return;
                }
                if m.starts_with(DENIED) && self.denials.denied(&job.object) {
                    eprintln!("job: rights refused on {} jobs since the last success; stopping", i3cm_core_client::MAX_DENIED_IN_A_ROW);
                    stop.store(true, Ordering::Relaxed);
                    return;
                }
                // The account's upload limits free up slowly (uploads expire after hours).
                let lasting = i3cm_core_client::is_lasting(&Error::Infra(m));
                let left = deadline.saturating_duration_since(Instant::now());
                std::thread::sleep(Duration::from_secs(if lasting { 60 } else { 10 }).min(left));
            }
        }
    }

    fn get(&self) -> (usize, usize, usize) {
        (self.done.load(Ordering::Relaxed), self.failed.load(Ordering::Relaxed), self.infra.load(Ordering::Relaxed))
    }
}

/// Locks up to `limit` jobs of the filter. When none is free it waits for an
/// event (at most 55 s) and gives none; so after an error.
/// Waits, while only resting jobs are offered, until an object that is not
/// listed enters the filter (an event), or until `until` (the first rest
/// ends) or the deadline; never locks. Without a cursor it takes the head
/// of the events and returns at once, so the next round reads the filter
/// after it (no gap). A filter without events, or an error, waits 30 s as
/// before.
fn wait_for_news(client: &Client, cfg: &JobConfig, cursor: &mut Option<String>, until: Instant, deadline: Instant, stop: &AtomicBool, filters: &FilterRefusals) {
    let ev_filter = if cfg.events_filter.is_empty() { &cfg.filter } else { &cfg.events_filter };
    let end = until.min(deadline);
    let fallback = |end: Instant| std::thread::sleep(Duration::from_secs(30).min(end.saturating_duration_since(Instant::now())));
    while !stop.load(Ordering::Relaxed) {
        let left = end.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        let first = cursor.is_none();
        let t = Instant::now();
        match client.wait_events(ev_filter, cursor.as_deref(), left.as_secs().clamp(1, 55) as u32) {
            Ok(ev) => {
                filters.ok(ev_filter);
                let news = ev.events.iter().any(|e| e.kind == "enter" && cfg.skip.reason(&e.object).is_none());
                *cursor = ev.next.or(cursor.take());
                if first || news {
                    return;
                }
            }
            Err(e) if e.error_id() == "events.gone" => {
                *cursor = None;
                return;
            }
            Err(e @ Error::Auth { .. }) => {
                eprintln!("job: events {ev_filter}: {e}; stopping", e = i3cm_tickets::redact(&e.to_string()));
                stop.store(true, Ordering::Relaxed);
                return;
            }
            Err(e) if filters.refused("job", ev_filter, "events", &e) => {
                stop.store(true, Ordering::Relaxed);
                return;
            }
            Err(_) => return fallback(end),
        }
        // A server that answers at once with nothing new is not polled
        // faster than once a second.
        std::thread::sleep(Duration::from_secs(1).saturating_sub(t.elapsed()).min(end.saturating_duration_since(Instant::now())));
    }
}

fn take(client: &Client, cfg: &JobConfig, limit: u32, cursor: &mut Option<String>, tally: &Tally, stop: &AtomicBool) -> Vec<Granted> {
    // Paused by the drone's configuration: no lock, no wait for events.
    if crate::dconfig::hold_while_paused(stop, crate::run_until()) {
        return Vec::new();
    }
    let grants = match lock_seen(&cfg.filter, client.lock_by_filter_held(&cfg.filter, limit, cfg.ttl)) {
        Ok(g) => {
            // an empty grant leaves the count of `filter.unknown` as it is
            if !g.is_empty() {
                tally.filters.ok(&cfg.filter);
            }
            g
        }
        Err(e) if lock_protected(&e, &cfg.skip, "job", &cfg.filter) => {
            pause_lock_protected(stop, &cfg.filter);
            return Vec::new();
        }
        // Any refusal of the filter itself holds for every job.
        Err(e @ Error::Auth { .. }) => {
            eprintln!("job: lock {}: {e}; stopping", cfg.filter, e = i3cm_tickets::redact(&e.to_string()));
            stop.store(true, Ordering::Relaxed);
            return Vec::new();
        }
        Err(e) if tally.filters.refused("job", &cfg.filter, "lock", &e) => {
            stop.store(true, Ordering::Relaxed);
            return Vec::new();
        }
        Err(e) => {
            eprintln!("job: lock {}: {e}", cfg.filter, e = i3cm_tickets::redact(&e.to_string()));
            tally.infra.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(Duration::from_secs(10));
            return Vec::new();
        }
    };
    if grants.is_empty() {
        // An empty lock is how a pause shows: the next round holds.
        if crate::dconfig::noticed_empty() {
            return grants;
        }
        // At most 55 s: then the lock filter is asked again, so jobs whose
        // waiting time ran out come back without an event.
        let ev_filter = if cfg.events_filter.is_empty() { &cfg.filter } else { &cfg.events_filter };
        match client.wait_events(ev_filter, cursor.as_deref(), 55) {
            Ok(ev) => {
                tally.filters.ok(ev_filter);
                *cursor = ev.next.or(cursor.take());
            }
            Err(e) if e.error_id() == "events.gone" => *cursor = None,
            Err(e @ Error::Auth { .. }) => {
                eprintln!("job: events {ev_filter}: {e}; stopping", e = i3cm_tickets::redact(&e.to_string()));
                stop.store(true, Ordering::Relaxed);
            }
            Err(e) if tally.filters.refused("job", ev_filter, "events", &e) => stop.store(true, Ordering::Relaxed),
            Err(_) => std::thread::sleep(Duration::from_secs(10)),
        }
    }
    grants
}

/// Works on jobs until the deadline or `stop`; waits on the filter's events
/// when nothing is free. Answers (done, failed, infrastructure errors).
pub fn run(client: &Client, cfg: &JobConfig, exec: &dyn Executor, work: &Path, deadline: Instant, stop: &AtomicBool) -> (usize, usize, usize) {
    let tally = Tally::default();
    let mut cursor: Option<String> = None;
    // The settings that may change while running (`retryIds`, `closedIds`).
    let mut live = cfg.clone();
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        if let Some(w) = crate::dconfig::get() {
            take_live(&mut live, cfg, &w.live());
        }
        let cfg = &live;
        let grants = take(client, cfg, cfg.skip.limit(1, 0), &mut cursor, &tally, stop);
        let Some(job) = pass_listed("job", client, &cfg.skip, grants, stop, deadline) else { continue };
        let t = Instant::now();
        let o = run_one(client, cfg, exec, work, &job);
        rest_if_protected(&cfg.skip, &job.object, &o);
        tally.note(&job, o, t, deadline, stop);
    }
    tally.get()
}

/// Takes over what the drone's configuration changed while running; a
/// setting no longer there goes back to the value at start. `failedIds`
/// only on the kernel's failure path (elsewhere it is not used).
pub(crate) fn take_live(live: &mut JobConfig, start: &JobConfig, l: &crate::dconfig::Live) {
    let failed = if start.fail_with == FailWith::Kernel { &l.failed_ids } else { &None };
    for (field, now, first, name) in [(&mut live.retry_ids, &l.retry_ids, &start.retry_ids, "retryIds"), (&mut live.closed_ids, &l.closed_ids, &start.closed_ids, "closedIds"), (&mut live.failed_ids, failed, &start.failed_ids, "failedIds")] {
        let want = now.as_ref().unwrap_or(first);
        if field != want {
            eprintln!("job: {name} now {}", if want.is_empty() { "none".to_string() } else { want.join(", ") });
            *field = want.clone();
        }
    }
}

/// The first granted object not on the skip list; the other locks are
/// freed (the listed ones were asked for so the filter hands out what lies
/// behind them). A full window of listed objects, rounds in a row, halts the
/// drone; only listed objects is a pause, not a halt.
pub(crate) fn pass_listed(who: &str, client: &Client, skip: &SkipList, grants: Vec<Granted>, stop: &AtomicBool, deadline: Instant) -> Option<Granted> {
    if grants.is_empty() {
        return None;
    }
    let count = grants.len();
    let mut listed = 0;
    let mut first = None;
    for g in grants {
        match skip.reason(&g.object) {
            // Resting objects are freed as listed ones, but do not count
            // for the halt.
            Some(r) if r.rests() => {}
            Some(_) => listed += 1,
            None if first.is_none() => {
                first = Some(g);
                continue;
            }
            None => {}
        }
        let _ = client.release_lock_held(&g.lock);
    }
    if skip.after_round(who, count, listed) {
        stop.store(true, Ordering::Relaxed);
        return None;
    }
    if first.is_none() {
        // Their own events would wake the drone at once: wait a while.
        std::thread::sleep(Duration::from_secs(if cfg!(test) { 0 } else { 30 }).min(deadline.saturating_duration_since(Instant::now())));
    }
    first
}

/// A send job waiting in its mailbox's lane.
struct Queued {
    job: Granted,
    input: Value,
}

/// The leases of the jobs a send run holds, kept by one thread: when a
/// refresh fails, the lease counts as lost (another drone may have the job).
struct Leases {
    ttl: u32,
    /// lock → (last refresh, lost)
    held: std::sync::Mutex<std::collections::HashMap<String, (Instant, bool)>>,
}

impl Leases {
    fn add(&self, lock: &str) {
        self.held.lock().unwrap().insert(lock.to_string(), (Instant::now(), false));
    }

    fn remove(&self, lock: &str) {
        self.held.lock().unwrap().remove(lock);
    }

    /// Refreshes the lease now; false when it is lost or the refresh fails.
    /// Only a refusal (the lock expired or was taken, or rights) loses the
    /// lease; after a network error the keeper tries again in 10 s.
    fn renew(&self, client: &Client, lock: &str) -> bool {
        if self.held.lock().unwrap().get(lock).is_none_or(|(_, lost)| *lost) {
            return false;
        }
        let r = client.refresh_lock_held(lock, self.ttl);
        let lost = matches!(r, Err(Error::Refused { .. } | Error::Auth { .. }));
        if let Some(e) = self.held.lock().unwrap().get_mut(lock) {
            let every = Duration::from_secs((self.ttl / 2).max(1) as u64);
            let again = Instant::now().checked_sub(every.saturating_sub(Duration::from_secs(10))).unwrap_or_else(Instant::now);
            *e = (if r.is_ok() { Instant::now() } else { again }, lost);
        }
        r.is_ok()
    }

    /// Refreshes the leases that are due (at half their time).
    fn tick(&self, client: &Client) {
        let every = Duration::from_secs((self.ttl / 2).max(1) as u64);
        let due: Vec<String> = self.held.lock().unwrap().iter().filter(|(_, (t, lost))| !lost && t.elapsed() >= every).map(|(l, _)| l.clone()).collect();
        for lock in due {
            self.renew(client, &lock);
        }
    }
}

/// Send jobs: one lane per mailbox. Each lane sends its mails one after the
/// other at the mailbox's own rate; the sender bounds the connections open
/// at once. A slow mailbox holds up only its own lane while fewer than
/// `max_held` of its jobs wait: jobs of a waiting lane stay locked (one
/// thread keeps all leases), so the filter hands out jobs of other
/// mailboxes meanwhile. Right before a send the lease is renewed; a job
/// whose lease is lost is not sent. At the end, queued jobs that were not
/// started are given back. With `order` the lanes speak the order contract
/// ([`crate::sendorder`]), else the done op with a status.
#[allow(clippy::too_many_arguments)]
pub fn run_lanes(client: &Client, cfg: &JobConfig, sender: &crate::smtp::SmtpSender, work: &Path, deadline: Instant, stop: &AtomicBool, max_held: usize, order: Option<&crate::sendorder::Ops>) -> (usize, usize, usize) {
    use std::collections::HashMap;
    use std::sync::mpsc;
    let tally = Tally::default();
    let held = AtomicUsize::new(0);
    let mut cursor: Option<String> = None;
    let exec = Smtp(sender);
    let leases = Leases { ttl: cfg.ttl, held: std::sync::Mutex::new(HashMap::new()) };
    let ended = AtomicBool::new(false);
    std::thread::scope(|sc| {
        let (leases, ended) = (&leases, &ended);
        sc.spawn(move || {
            while !ended.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(200));
                leases.tick(client);
            }
        });
        let mut lanes: HashMap<String, mpsc::Sender<Queued>> = HashMap::new();
        let mut threads = Vec::new();
        while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
            let free = max_held.saturating_sub(held.load(Ordering::Relaxed));
            if free == 0 {
                std::thread::sleep(Duration::from_millis(200));
                continue;
            }
            // Listed jobs (their mailbox not usable) are asked for as well,
            // so the filter hands out what lies behind them, and let go.
            let want = free.min(8);
            let (mut taken, mut resting) = (0usize, Vec::new());
            let grants = take(client, cfg, cfg.skip.limit(want as u32, 0), &mut cursor, &tally, stop);
            let count = grants.len();
            for job in grants {
                if cfg.skip.reason(&job.object).is_some() || taken >= want {
                    if cfg.skip.reason(&job.object).is_some() {
                        resting.push(job.object.clone());
                    }
                    let _ = client.release_lock_held(&job.lock);
                    continue;
                }
                taken += 1;
                let t = Instant::now();
                if !crate::unpack::is_id(&job.object) {
                    let _ = client.release_lock_held(&job.lock);
                    tally.note(&job, Outcome::Infra(format!("not an object id: {:?}", job.object.chars().take(80).collect::<String>())), t, deadline, stop);
                    continue;
                }
                leases.add(&job.lock);
                let input = match order {
                    Some(_) => crate::sendorder::send_job(client, cfg, sender, &job, 0),
                    None => fetch_input(client, cfg, &job).map_err(|s| finish(client, cfg, &exec, &job, Err(s), &[])),
                };
                let input = match input {
                    Ok(i) => i,
                    Err(o) => {
                        leases.remove(&job.lock);
                        rest_if_protected(&cfg.skip, &job.object, &o);
                        tally.note(&job, o, t, deadline, stop);
                        continue;
                    }
                };
                // A job without a mailbox fails in its lane like any other.
                let mailbox = crate::sendorder::lane_of(&input);
                let tx = lanes.entry(mailbox).or_insert_with(|| {
                    let (tx, rx) = mpsc::channel::<Queued>();
                    let (tally, held) = (&tally, &held);
                    threads.push(sc.spawn(move || {
                        let exec = Smtp(sender);
                        for q in rx {
                            let t = Instant::now();
                            let lock = q.job.lock.clone();
                            let object = q.job.object.clone();
                            let one = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let o = if stop.load(Ordering::Relaxed) || Instant::now() >= deadline {
                                // Not started: the lease goes back, the job comes again.
                                leases.remove(&q.job.lock);
                                let _ = client.release_lock_held(&q.job.lock);
                                None
                            } else if !leases.renew(client, &q.job.lock) {
                                // Another drone may have it now: not sent, not reported.
                                leases.remove(&q.job.lock);
                                let _ = client.release_lock_held(&q.job.lock);
                                tally.infra.fetch_add(1, Ordering::Relaxed);
                                eprintln!("job: {} lease lost while queued; not sent", q.job.object);
                                None
                            } else {
                                let o = match order {
                                    Some(ops) => crate::sendorder::run(client, cfg, ops, sender, &q.job, q.input),
                                    None => {
                                        let mut tickets = Vec::new();
                                        let r = execute(client, cfg, &exec, work, &q.job, &q.input, &mut tickets);
                                        finish(client, cfg, &exec, &q.job, r, &tickets)
                                    }
                                };
                                leases.remove(&q.job.lock);
                                Some(o)
                            };
                            held.fetch_sub(1, Ordering::Relaxed);
                            if let Some(o) = o {
                                rest_if_protected(&cfg.skip, &q.job.object, &o);
                                tally.note(&q.job, o, t, deadline, stop);
                            }
                            }));
                            if one.is_err() {
                                // A bug, not the mail: give the job back, keep the lane.
                                // (Release builds abort on a panic: the leases then
                                // run out and the journal keeps a mail from going twice.)
                                eprintln!("job: {object}: the send lane panicked; given back");
                                if leases.held.lock().unwrap().remove(&lock).is_some() {
                                    held.fetch_sub(1, Ordering::Relaxed);
                                }
                                let _ = client.release_lock_held(&lock);
                                tally.infra.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }));
                    tx
                });
                held.fetch_add(1, Ordering::Relaxed);
                if let Err(mpsc::SendError(q)) = tx.send(Queued { job, input }) {
                    // The lane is gone (it does not end before its queue closes): give back.
                    held.fetch_sub(1, Ordering::Relaxed);
                    leases.remove(&q.job.lock);
                    let _ = client.release_lock_held(&q.job.lock);
                }
            }
            // Only resting jobs offered: they are not locked again during
            // their rest; the lane waits for a job entering the filter, or
            // for the first rest to end.
            if count > 0 && resting.len() == count {
                let left = cfg.skip.rest_left(&resting).unwrap_or(30).max(1);
                wait_for_news(client, cfg, &mut cursor, Instant::now() + Duration::from_secs(left), deadline, stop, &tally.filters);
            }
        }
        // Closing the queues ends each lane after what it holds; then the
        // lease keeper ends.
        drop(lanes);
        for t in threads {
            let _ = t.join();
        }
        ended.store(true, Ordering::Relaxed);
    });
    tally.get()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use i3cm_worker_host::NoTools;

    /// The testkit component (echo, fail, blobs:n) as an unsigned package.
    fn testkit() -> WasmWorker {
        let wasm = crate::wasm::build_test_worker("testkit");
        let manifest = br#"{"name": "testkit", "version": "0.1.0", "world": "i3cm:worker@0.1.0", "tools": []}"#.to_vec();
        let sha = |b: &[u8]| i3cm_worker_host::package::sha256_hex(b);
        let sums = format!("{}  worker.json\n{}  worker.wasm\n", sha(&manifest), sha(&wasm));
        let mut b = tar::Builder::new(flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default()));
        for (n, d) in [("worker.json", manifest.as_slice()), ("worker.wasm", wasm.as_slice()), ("SHA256SUMS", sums.as_bytes())] {
            let mut h = tar::Header::new_gnu();
            h.set_size(d.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            b.append_data(&mut h, n, d).unwrap();
        }
        let pkg = b.into_inner().unwrap().finish().unwrap();
        WasmWorker::from_bytes(&pkg, None, &[], true, i3cm_text::Thresholds::default()).unwrap()
    }

    fn cfg(worker: &str) -> JobConfig {
        JobConfig {
            filter: "@tpl:openJobs".into(),
            events_filter: String::new(),
            worker: worker.into(),
            input_op: "tpl:jobInput".into(),
            done_op: "tpl:store".into(),
            fail_op: "tpl:fail".into(),
            done_status: "done".into(),
            ttl: 600,
            budget: Duration::from_secs(30),
            attempts_attr: String::new(),
            max_attempts: 0,
            echo_sha256: false,
            retry_ids: vec![],
            closed_ids: vec![],
            skip: Default::default(),
            work_on_frozen: false,
            fail_with: Default::default(),
            fail_type: String::new(),
            fail_route: None,
            failed_ids: vec![],
        }
    }

    fn job() -> Granted {
        Granted { object: "j1".into(), lock: "L1".into(), expires_at: String::new() }
    }

    fn body(m: &Mock, route: &str) -> Value {
        serde_json::from_slice(m.bodies(route).last().expect(route)).unwrap()
    }

    #[test]
    fn a_job_runs_and_its_result_goes_to_the_done_op() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": [{"name": "template", "object": "o1", "sha256": i3cm_worker_host::package::sha256_hex(b"Hallo Vorlage")}]}).to_string(), false);
        m.answer("GET /v1/objects/o1", 200, r#"{"content": {"mediaType": "text/plain"}}"#, false);
        m.answer("GET /v1/objects/o1/content", 200, "Hallo Vorlage", false);
        m.answer("POST /v1/modules/tpl/ops/store", 200, r#"{"job": "j1", "document": "d1"}"#, false);
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test-{}", std::process::id()));
        let mut c = cfg(&name);
        c.echo_sha256 = true;
        let out = run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &job());
        assert_eq!(out, Outcome::Done, "{:?}", m.log());
        let b = body(&m, "POST /v1/modules/tpl/ops/store");
        assert_eq!(b["id"], "j1");
        assert_eq!(b["status"], "done");
        assert_eq!(b["sha256"], json!(i3cm_worker_host::package::sha256_hex(b"Hallo Vorlage")), "echoed");
        assert!(b["ticket"].as_str().is_some_and(|u| u.starts_with("tk_")), "{b}");
        assert!(b.get("upload").is_none(), "{b}");
        assert!(!m.assembled(b["ticket"].as_str().unwrap()).is_empty());
        assert!(m.log().iter().any(|l| l.starts_with("POST /upload/t1?single=1") && l.contains("filename=")), "{:?}", m.log());
        let log = m.log();
        let store = log.iter().find(|l| l.contains("/ops/store")).unwrap();
        assert!(store.contains("lock=L1") && store.contains("release=true"), "{store}");
        let input = log.iter().find(|l| l.contains("/ops/jobInput")).unwrap();
        assert!(input.contains("lock=L1") && !input.contains("release=true"), "{input}");
    }

    #[test]
    fn a_foreign_worker_and_a_worker_error_go_to_the_fail_op() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test2-{}", std::process::id()));
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, r#"{"worker": "other", "task": {}, "inputs": []}"#, false);
        assert_eq!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("drone.worker_mismatch".into()));
        assert_eq!(body(&m, "POST /v1/modules/tpl/ops/fail")["status"], "failed");
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "fail", "inputs": []}).to_string(), false);
        let out = run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job());
        assert_eq!(out, Outcome::Failed("kit.failed".into()));
        assert_eq!(body(&m, "POST /v1/modules/tpl/ops/fail")["hint"], "do not ask");
        assert!(m.bodies("POST /v1/modules/tpl/ops/store").is_empty());
    }

    const KFAIL: &str = "POST /v1/objects/j1/fail";

    fn kernel_cfg(worker: &str, m: &Mock) -> JobConfig {
        let route = FailRoute { base: m.base(), token: FailToken::Fixed("t".into()), idempotent: false };
        JobConfig { fail_with: FailWith::Kernel, fail_type: "tpl:Rendering".into(), fail_route: Some(Arc::new(route)), ..cfg(worker) }
    }

    fn kernel_answer(failed: bool) -> String {
        json!({"attempts": 1, "retries": 3, "failed": failed, "counted": true, "failureType": "tpl:RenderingFailure", "retryAfter": "2026-12-24T10:00:00Z"}).to_string()
    }

    #[test]
    fn while_stopping_no_failure_goes_to_the_kernel() {
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        let client = Client::new(&m.base(), "t");
        let cfg = kernel_cfg("tnef", &m);
        let ex = Tnef(crate::container::Extractor::InProcess);
        crate::held::stopping_in_this_thread(true);
        let o = report_to_kernel(&client, &cfg, &ex, &job(), &fail("cut.crashed", "the cutting child ended on signal 15"), false);
        crate::held::stopping_in_this_thread(false);
        assert!(matches!(&o, Outcome::Infra(m) if m.contains(crate::held::STOPS)), "{o:?}");
        assert!(m.bodies(KFAIL).is_empty(), "not reported");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "the lock released");
        // not stopping: reported
        assert_eq!(report_to_kernel(&client, &cfg, &ex, &job(), &fail("cut.crashed", "x"), false), Outcome::Retry("cut.crashed".into()));
        assert_eq!(m.bodies(KFAIL).len(), 1);
    }

    #[test]
    fn with_the_kernel_path_a_failure_goes_to_the_kernel_not_to_the_fail_op() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-k1-{}", std::process::id()));
        // a worker error the drone reports as failed today: final
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer(KFAIL, 200, &kernel_answer(true), false);
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "fail", "inputs": []}).to_string(), false);
        let client = Client::new(&m.base(), "t");
        assert_eq!(run_one(&client, &kernel_cfg(&name, &m), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("kit.failed".into()));
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "no fail op");
        let b = body(&m, KFAIL);
        assert_eq!((b["type"].as_str(), b["final"].as_bool(), b["tool"].as_str(), b["toolVersion"].as_str()), (Some("tpl:Rendering"), Some(true), Some(name.as_str()), Some("0.1.0")));
        assert!(b["message"].as_str().unwrap().starts_with("kit.failed: "), "{b}");
        assert!(b["log"].as_str().unwrap().contains("do not ask"), "the hint goes to the log: {b}");
        // the report while the lock is held, the release after it
        let log = m.log();
        let at = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap_or_else(|| panic!("{p}: {log:?}"));
        assert!(at(KFAIL) < at("DELETE /v1/locks/L1"), "{log:?}");
        // a module refusal without params.final: not final, the kernel counts
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.answer("POST /v1/modules/tpl/ops/jobInput", 422, r#"{"error_id": "tpl.not_converted", "description": "not yet"}"#, false);
        let client = Client::new(&m.base(), "t");
        assert_eq!(run_one(&client, &kernel_cfg(&name, &m), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Retry("tpl.not_converted".into()));
        let b = body(&m, KFAIL);
        assert_eq!(b["final"], false);
        assert_eq!(b["message"], "tpl.not_converted: tpl:jobInput: not yet");
        // with params.final: final
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer(KFAIL, 200, &kernel_answer(true), false);
        m.answer("POST /v1/modules/tpl/ops/jobInput", 422, r#"{"error_id": "tpl.rejected", "description": "no", "params": {"final": true}}"#, false);
        let client = Client::new(&m.base(), "t");
        assert_eq!(run_one(&client, &kernel_cfg(&name, &m), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("tpl.rejected".into()));
        assert_eq!(body(&m, KFAIL)["final"], true);
        // --retry-ids wins over params.final
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        m.answer("POST /v1/modules/tpl/ops/jobInput", 422, r#"{"error_id": "tpl.rejected", "params": {"final": true}}"#, false);
        let client = Client::new(&m.base(), "t");
        let c = JobConfig { retry_ids: vec!["tpl.rejected".into()], ..kernel_cfg(&name, &m) };
        assert_eq!(run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Retry("tpl.rejected".into()));
        assert_eq!(body(&m, KFAIL)["final"], false);
    }

    #[test]
    fn the_kernel_message_is_one_line_of_at_most_1000_characters() {
        let f = Fail { error_id: "kit.failed".into(), description: format!("line\none {}", "x".repeat(3000)), hint: None, retry: false, refusal_final: None };
        let c = JobConfig { fail_with: FailWith::Kernel, fail_type: "tpl:Rendering".into(), ..cfg("testkit") };
        struct Bare;
        impl Executor for Bare {
            fn name(&self) -> String {
                "bare".into()
            }
            fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, Step> {
                Err(Step::Infra(String::new()))
            }
        }
        let b = kernel_fail_body(&c, &Bare, &f, true);
        let msg = b["message"].as_str().unwrap();
        assert_eq!(msg.chars().count(), MAX_MESSAGE);
        assert!(msg.starts_with("kit.failed: line one") && !msg.contains('\n'), "{msg}");
        assert!(b["log"].as_str().unwrap().contains("whole description"), "the rest goes to the log");
        assert_eq!((b["tool"].as_str(), b["toolVersion"].as_str()), (Some(DRONE), Some(DRONE_VERSION)));
        // tickets never reach message or log
        let f = Fail { error_id: "kit.failed".into(), description: "upload tk_0123456789abcdef0123456789abcdef refused".into(), hint: Some("see tk_0123456789abcdef0123456789abcdef".into()), retry: false, refusal_final: None };
        let b = kernel_fail_body(&c, &Bare, &f, false);
        assert!(!b.to_string().contains("tk_0123456789abcdef"), "{b}");
        // a long tool name is cut
        struct Long;
        impl Executor for Long {
            fn name(&self) -> String {
                "long".into()
            }
            fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, Step> {
                Err(Step::Infra(String::new()))
            }
            fn tool(&self) -> (String, String) {
                ("t".repeat(500), "v".repeat(500))
            }
        }
        let b = kernel_fail_body(&c, &Long, &f, false);
        assert_eq!((b["tool"].as_str().unwrap().len(), b["toolVersion"].as_str().unwrap().len()), (MAX_TOOL, MAX_TOOL));
    }

    #[test]
    fn smtp_tells_the_kernel_only_the_id_and_the_code() {
        assert_eq!(smtp_code("550 5.1.1 <a@b.example>: user unknown"), Some("550".into()));
        assert_eq!(smtp_code("server said: 451 4.7.1 try later"), Some("451".into()));
        assert_eq!(smtp_code("no connection to 10.0.0.1:1025"), None);
        assert_eq!(smtp_code("connection to host:587 failed"), None);
        assert_eq!(smtp_code("transient error (451): try later"), Some("451".into()));
        assert_eq!(smtp_code("permanent error (550): no such user"), Some("550".into()));
        let f = Fail { error_id: "send.rejected".into(), description: "550 5.1.1 <ceo@example.org> mailbox unknown".into(), hint: None, retry: false, refusal_final: None };
        let dir = std::env::temp_dir().join(format!("job-smtp-msg-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, b"{}").unwrap();
        let s = crate::smtp::SmtpSender::new(&secrets, &dir.join("journal"), vec![], 30, 600, None).unwrap();
        let m = Smtp(&s);
        let c = JobConfig { fail_with: FailWith::Kernel, fail_type: "mail:Send".into(), ..cfg("smtp") };
        let b = kernel_fail_body(&c, &m, &f, true);
        assert_eq!(b["message"], "send.rejected: SMTP 550");
        // a refusal of the module keeps its description
        let f = Fail { error_id: "mail.no_recipient".into(), description: "mail:sendJob: the mail has no recipient".into(), hint: None, retry: false, refusal_final: Some(false) };
        assert_eq!(kernel_fail_body(&c, &m, &f, false)["message"], "mail.no_recipient: mail:sendJob: the mail has no recipient");
        assert!(b["log"].as_str().unwrap().contains("ceo@example.org"), "the server's text goes to the log");
    }

    #[test]
    fn answers_of_the_kernel_fail_route() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-k2-{}", std::process::id()));
        let run = |m: &Mock, c: &JobConfig| {
            m.answer("DELETE /v1/locks/L1", 200, "{}", false);
            m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "fail", "inputs": []}).to_string(), false);
            let mut client = Client::new(&m.base(), "t");
            client.backoff = Duration::ZERO;
            run_one(&client, c, &Wasm(&wk, Arc::new(NoTools)), &work, &job())
        };
        // nothing to report: the object rests, no loop
        for id in FAILURE_REST {
            let m = crate::job::test_mock();
            m.answer(KFAIL, 409, &format!(r#"{{"error_id": "{id}"}}"#), false);
            let c = kernel_cfg(&name, &m);
            assert!(matches!(run(&m, &c), Outcome::Skipped(_)), "{id}");
            assert_eq!(c.skip.reason("j1"), Some(Reason::FailureRefused), "{id}");
            assert_eq!(m.bodies(KFAIL).len(), 1, "{id}: once");
            assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "{id}");
        }
        // a message or log refused: once more, shortened
        for id in ["failure.bad_message", "failure.log_too_large"] {
            let m = crate::job::test_mock();
            m.queue(KFAIL, 400, &format!(r#"{{"error_id": "{id}"}}"#));
            m.answer(KFAIL, 200, &kernel_answer(false), false);
            assert_eq!(run(&m, &kernel_cfg(&name, &m)), Outcome::Retry("kit.failed".into()), "{id}");
            let bodies = m.bodies(KFAIL);
            assert_eq!(bodies.len(), 2, "{id}");
            let second: Value = serde_json::from_slice(&bodies[1]).unwrap();
            assert_eq!(second["message"], "kit.failed: the description was refused by the kernel");
            assert!(!second["log"].as_str().unwrap().contains("whole description"));
            // refused twice: no third try
            let m = crate::job::test_mock();
            m.answer(KFAIL, 400, &format!(r#"{{"error_id": "{id}"}}"#), false);
            assert!(matches!(run(&m, &kernel_cfg(&name, &m)), Outcome::Infra(_)), "{id}");
            assert_eq!(m.bodies(KFAIL).len(), 2, "{id}");
        }
        // someone else's lock: passing
        let m = crate::job::test_mock();
        m.answer(KFAIL, 409, r#"{"error_id": "lock.held"}"#, false);
        let c = kernel_cfg(&name, &m);
        assert!(matches!(run(&m, &c), Outcome::Infra(_)));
        assert_eq!(c.skip.reason("j1"), Some(Reason::LockHeld));
        // a wrong --fail-type: a setup error, the drone stops
        let m = crate::job::test_mock();
        m.answer(KFAIL, 409, r#"{"error_id": "failure.not_processing"}"#, false);
        assert!(matches!(run(&m, &kernel_cfg(&name, &m)), Outcome::Stop(ref s) if s.contains("--fail-type")));
        // any other refusal (a 404 of any kind included): the object rests, no stop
        for answer in [r#"{"error_id": "route.not_found"}"#, "404 page not found", r#"{"error_id": "object.not_found"}"#] {
            let m = crate::job::test_mock();
            m.answer(KFAIL, 404, answer, false);
            let c = kernel_cfg(&name, &m);
            assert!(matches!(run(&m, &c), Outcome::Infra(_)), "{answer}");
            assert_eq!(c.skip.reason("j1"), Some(Reason::FailureRefused), "{answer}");
            assert_eq!(m.bodies(KFAIL).len(), 1);
        }
        // rights refused: one object's rights, no stop
        let m = crate::job::test_mock();
        m.answer(KFAIL, 404, r#"{"error_id": "rights.denied"}"#, false);
        assert!(matches!(run(&m, &kernel_cfg(&name, &m)), Outcome::Infra(ref s) if s.starts_with(DENIED)));
        // an unknown outcome is never sent again: it may have been counted
        for (status, answer) in [(502, "bad gateway"), (500, r#"{"error_id": "server.error"}"#), (504, "")] {
            let m = crate::job::test_mock();
            m.answer(KFAIL, status, answer, false);
            let c = kernel_cfg(&name, &m);
            assert!(matches!(run(&m, &c), Outcome::Infra(_)), "{status}");
            assert_eq!(m.bodies(KFAIL).len(), 1, "{status}: exactly one POST");
            assert_eq!(c.skip.reason("j1"), Some(Reason::Unavailable), "{status}");
            assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "{status}");
        }
        // a kernel that honours the key (feature `failures`): once more with
        // the same key after a lost answer, then the answer counts
        let idem = |m: &Mock| JobConfig { fail_route: Some(Arc::new(FailRoute { base: m.base(), token: FailToken::Fixed("t".into()), idempotent: true })), ..kernel_cfg(&name, m) };
        let m = crate::job::test_mock();
        m.queue(KFAIL, 502, "bad gateway");
        m.answer(KFAIL, 200, &json!({"attempts": 1, "retries": 3, "failed": false, "counted": false}).to_string(), false);
        assert_eq!(run(&m, &idem(&m)), Outcome::Retry("kit.failed".into()));
        let keys: Vec<String> = m.log().iter().filter(|l| l.starts_with(KFAIL)).map(|l| l.split(" idem=").nth(1).unwrap_or("").split(' ').next().unwrap_or("").to_string()).collect();
        assert_eq!(keys.len(), 2);
        assert!(keys[0].len() == 32 && keys[0] == keys[1], "{keys:?}");
        assert_eq!(keys[0], fail_key("j1", "L1", "tpl:Rendering"));
        // lost twice: no third send, the object rests
        let m = crate::job::test_mock();
        m.answer(KFAIL, 502, "bad gateway", false);
        let c = idem(&m);
        assert!(matches!(run(&m, &c), Outcome::Infra(_)));
        assert_eq!(m.bodies(KFAIL).len(), 2);
        assert_eq!(c.skip.reason("j1"), Some(Reason::Unavailable));
        // the key goes on an older kernel too (it ignores it)
        let m = crate::job::test_mock();
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        run(&m, &kernel_cfg(&name, &m));
        assert!(m.log().iter().filter(|l| l.starts_with(KFAIL)).all(|l| !l.contains(" idem= ")), "{:?}", m.log());
        assert!(kernel_fail_idempotent(&json!({"version": "0.13.0-alpha.2", "features": ["failures", "module-transactions"]})));
        assert!(kernel_fail_idempotent(&json!({"version": "0.13.0-alpha.5", "features": ["fail-idempotency"]})));
        assert!(!kernel_fail_idempotent(&json!({"version": "0.13.0-alpha.1"})));
        // busy all the time: SENDS sends, no more (with or without the key)
        for with_key in [false, true] {
            let m = crate::job::test_mock();
            m.answer(KFAIL, 503, r#"{"error_id": "server.busy"}"#, false);
            let c = if with_key { idem(&m) } else { kernel_cfg(&name, &m) };
            assert!(matches!(run(&m, &c), Outcome::Infra(_)));
            assert_eq!(m.bodies(KFAIL).len(), SENDS as usize, "busy only, key {with_key}");
        }
        // a lost answer, then busy: the repeat comes on top of the SENDS
        let m = crate::job::test_mock();
        m.queue(KFAIL, 502, "bad gateway");
        m.answer(KFAIL, 503, r#"{"error_id": "server.busy"}"#, false);
        assert!(matches!(run(&m, &idem(&m)), Outcome::Infra(_)));
        assert_eq!(m.bodies(KFAIL).len(), (SENDS + LOST_REPEATS) as usize);
        // the same key still running at the repeat: an unknown outcome, not a refusal
        let m = crate::job::test_mock();
        m.queue(KFAIL, 502, "bad gateway");
        m.answer(KFAIL, 409, r#"{"error_id": "idempotency.in_progress"}"#, false);
        let c = idem(&m);
        assert!(matches!(run(&m, &c), Outcome::Infra(_)));
        assert_eq!(m.bodies(KFAIL).len(), 2);
        assert_eq!(c.skip.reason("j1"), Some(Reason::Unavailable), "rests as an unknown outcome");
        // a bad message first, then an unknown outcome: two POSTs, no third
        let m = crate::job::test_mock();
        m.queue(KFAIL, 400, r#"{"error_id": "failure.bad_message"}"#);
        m.answer(KFAIL, 502, "bad gateway", false);
        assert!(matches!(run(&m, &kernel_cfg(&name, &m)), Outcome::Infra(_)));
        assert_eq!(m.bodies(KFAIL).len(), 2);
        // the core said it did not take it: sent again
        let m = crate::job::test_mock();
        m.queue(KFAIL, 503, r#"{"error_id": "server.busy"}"#);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(run(&m, &kernel_cfg(&name, &m)), Outcome::Retry("kit.failed".into()));
        assert_eq!(m.bodies(KFAIL).len(), 2);
        // not reachable at all: nothing sent, the object rests
        let m = crate::job::test_mock();
        let route = FailRoute { base: "http://127.0.0.1:1".into(), token: FailToken::Fixed("t".into()), idempotent: false };
        let c = JobConfig { fail_route: Some(Arc::new(route)), ..kernel_cfg(&name, &m) };
        assert!(matches!(run(&m, &c), Outcome::Infra(_)));
        assert_eq!(c.skip.reason("j1"), Some(Reason::Unavailable));
        // with the module path nothing goes to the kernel
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        assert_eq!(run(&m, &cfg(&name)), Outcome::Failed("kit.failed".into()));
        assert!(m.bodies(KFAIL).is_empty());
    }

    #[test]
    fn the_kernel_takes_fail_from_0_13_0_on() {
        for (v, ok) in [("0.13.0-alpha.1", true), ("0.13.0", true), ("v0.14.2", true), ("1.0.0", true), ("0.12.9", false), ("0.12.0-rc.1", false), ("", false)] {
            assert_eq!(kernel_has_fail(&json!({"version": v})), ok, "{v}");
        }
        assert!(kernel_has_fail(&json!({"version": "0.12.0", "features": ["failures"]})));
    }

    #[test]
    fn a_paused_drone_neither_locks_nor_waits_for_events() {
        let m = crate::job::test_mock();
        m.answer("GET /v1/drones/me", 200, r#"{"name": "d1", "config": {"paused": true}}"#, false);
        let start: Value = serde_json::from_str(r#"{"name": "d1", "config": {"paused": true}}"#).unwrap();
        let client = Client::new(&m.base(), "t");
        crate::dconfig::set_for_test(crate::dconfig::Watch::new(client.clone(), Some(&start), 5, &[]));
        let stop = AtomicBool::new(false);
        let wk = testkit();
        let work = std::env::temp_dir().join(format!("job-test-p-{}", std::process::id()));
        let (done, failed, infra) = run(&client, &cfg("w"), &Wasm(&wk, Arc::new(NoTools)), &work, Instant::now() + Duration::from_millis(300), &stop);
        assert_eq!((done, failed, infra), (0, 0, 0));
        let log = m.log();
        assert!(!log.is_empty() && log.iter().all(|l| l.starts_with("GET /v1/drones/me")), "only the entry is read: {log:?}");
        // lifted: the next round locks again
        m.answer("GET /v1/drones/me", 200, r#"{"name": "d1", "config": {"paused": false}}"#, false);
        m.answer("POST /v1/locks", 200, r#"{"lock": null, "objects": [], "expires": null}"#, false);
        m.answer("GET /v1/filters/tpl:openJobs/events", 200, r#"{"events": [], "next": "1"}"#, false);
        run(&client, &cfg("w"), &Wasm(&wk, Arc::new(NoTools)), &work, Instant::now() + Duration::from_millis(300), &stop);
        assert!(m.log().iter().any(|l| l.starts_with("POST /v1/locks")), "{:?}", m.log());
    }

    #[test]
    fn retry_and_closed_ids_follow_the_configuration_while_running() {
        let start = JobConfig { retry_ids: vec!["a.x".into()], ..cfg("w") };
        let mut live = start.clone();
        take_live(&mut live, &start, &crate::dconfig::Live { retry_ids: Some(vec!["b.y".into()]), closed_ids: Some(vec!["c.z".into()]), failed_ids: Some(vec!["d.w".into()]) });
        assert_eq!((live.retry_ids.clone(), live.closed_ids.clone()), (vec!["b.y".to_string()], vec!["c.z".to_string()]));
        // gone from the entry (or given by a flag): the value at start
        take_live(&mut live, &start, &crate::dconfig::Live::default());
        assert_eq!((live.retry_ids, live.closed_ids), (vec!["a.x".to_string()], vec![]));
        assert!(live.failed_ids.is_empty(), "failedIds only on the kernel's path");
        // on the kernel's path failedIds follows as well
        let start = JobConfig { fail_with: FailWith::Kernel, failed_ids: vec!["a.f".into()], ..cfg("w") };
        let mut live = start.clone();
        take_live(&mut live, &start, &crate::dconfig::Live { failed_ids: Some(vec!["d.w".into()]), ..Default::default() });
        assert_eq!(live.failed_ids, ["d.w"]);
        take_live(&mut live, &start, &crate::dconfig::Live::default());
        assert_eq!(live.failed_ids, ["a.f"]);
    }

    #[test]
    fn only_refusals_for_every_job_stop() {
        let auth = |status, id: &str| Error::Auth { status, error_id: id.into(), description: String::new() };
        for (st, id) in [(401, "auth.invalid_token"), (400, "module.inactive"), (400, "mail.kernel_too_old"), (401, "")] {
            assert!(matches!(infra_or_fail(auth(st, id), "x"), Step::Stop(_)), "{st} {id}");
        }
        for (st, id) in [(404, "rights.denied"), (403, "")] {
            assert!(matches!(infra_or_fail(auth(st, id), "x"), Step::Infra(ref m) if m.starts_with(DENIED)), "{st} {id}: one object only");
        }
    }

    #[test]
    fn a_protected_room_is_passing_by_its_id_at_400_and_403() {
        let refused = Error::Refused { status: 400, error_id: PROTECTED.into(), description: "protected".into(), params: json!({}), hint: String::new() };
        let auth = Error::Auth { status: 403, error_id: PROTECTED.into(), description: "protected".into() };
        for e in [refused, auth] {
            assert!(!is_stop(&e), "{e:?}");
            assert!(matches!(infra_or_fail(e.clone(), "x"), Step::Infra(ref m) if is_protected(m) && !m.starts_with(DENIED)), "{e:?}");
            // a lock by filter: no stop, nothing counted, the named object rests
            let skip = SkipList::default();
            assert!(lock_protected(&e, &skip, "job", "@tpl:open"));
        }
        let skip = SkipList::default();
        let named = Error::Refused { status: 400, error_id: PROTECTED.into(), description: String::new(), params: json!({"id": "01JABCDEFGHJKMNPQRSTVWXYZ0"}), hint: String::new() };
        assert!(lock_protected(&named, &skip, "job", "@tpl:open"));
        assert_eq!(skip.reason("01JABCDEFGHJKMNPQRSTVWXYZ0"), Some(Reason::Protected));
        assert!(!lock_protected(&Error::Infra("x".into()), &skip, "job", "@tpl:open"));
        // the pause after a refused lock: 10 s, doubled, at most an hour
        let secs = |n| lock_protected_pause(n).as_secs();
        assert_eq!((secs(1), secs(2), secs(6), secs(9), secs(30)), (10, 20, 320, 2560, 3600));
        // per filter: another filter's success does not end it; its own does
        let n = |f: &str| LOCK_PROTECTED_IN_A_ROW.lock().unwrap().get(f).copied().unwrap_or(0);
        let e = Error::Auth { status: 403, error_id: PROTECTED.into(), description: String::new() };
        assert!(lock_protected(&e, &skip, "job", "@t:a") && lock_protected(&e, &skip, "job", "@t:a") && lock_protected(&e, &skip, "job", "@t:b"));
        assert_eq!((n("@t:a"), n("@t:b")), (2, 1));
        assert_eq!(lock_protected_wait("@t:a").as_secs(), 20);
        assert!(lock_seen::<()>("@t:b", Ok(())).is_ok());
        assert_eq!((n("@t:a"), n("@t:b")), (2, 0));
        assert!(lock_seen::<()>("@t:a", Err(e)).is_err());
        assert_eq!(n("@t:a"), 2, "a refusal ends nothing");
        let _ = lock_seen("@t:a", Ok(Vec::<Granted>::new()));
        assert_eq!(n("@t:a"), 0, "an empty grant ends it too");
    }

    const PROTECTED_ANSWER: &str = r#"{"error_id": "room.protected", "description": "the room is protected"}"#;

    #[test]
    fn a_protected_done_or_fail_op_rests_the_job_longer_each_time() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test-prot-{}", std::process::id()));
        let jp = Granted { object: "jprot1".into(), lock: "L1".into(), expires_at: String::new() };
        let ids = ["jprot1".to_string()];
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        // the done op refused with 403: released, rested, no fail, longer each time
        m.answer("POST /v1/modules/tpl/ops/store", 403, PROTECTED_ANSWER, false);
        let c = cfg(&name);
        let mut rests = Vec::new();
        for _ in 0..3 {
            let o = run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &jp);
            assert!(matches!(&o, Outcome::Infra(m) if is_protected(m) && !m.starts_with(DENIED)), "{o:?}");
            assert_eq!(c.skip.reason("jprot1"), Some(Reason::Protected));
            rests.push(c.skip.rest_left(&ids).unwrap());
        }
        assert!(rests[0] <= 300 && rests[1] > 300 && rests[2] > 600, "the rest grows: {rests:?}");
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "nothing reported");
        assert_eq!(m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/L1")).count(), 3);
        // through at last: the streak starts again
        m.answer("POST /v1/modules/tpl/ops/store", 200, "{}", false);
        assert_eq!(run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &jp), Outcome::Done);
        m.answer("POST /v1/modules/tpl/ops/store", 400, PROTECTED_ANSWER, false);
        assert!(matches!(run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &jp), Outcome::Infra(_)));
        assert!(c.skip.rest_left(&ids).unwrap() <= 300, "5 minutes again");
        // the fail op refused with 400 or 403: not reported, nothing counted
        let jf = Granted { object: "jprot2".into(), lock: "L1".into(), expires_at: String::new() };
        m.answer("POST /v1/modules/tpl/ops/jobInput", 409, r#"{"error_id": "tpl.template_changed"}"#, false);
        for st in [400, 403] {
            m.answer("POST /v1/modules/tpl/ops/fail", st, PROTECTED_ANSWER, false);
            let o = run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &jf);
            assert!(matches!(&o, Outcome::Infra(m) if is_protected(m) && !m.starts_with(DENIED)), "{st}: {o:?}");
            assert_eq!(c.skip.reason("jprot2"), Some(Reason::Protected), "{st}");
        }
    }

    #[test]
    fn a_protected_outcome_rests_its_object_once_where_it_is_tallied() {
        let skip = SkipList::default();
        rest_if_protected(&skip, "jnet1", &Outcome::Infra("tpl:store: server.busy".into()));
        rest_if_protected(&skip, "jnet1", &Outcome::Done);
        assert_eq!(skip.reason("jnet1"), None, "only protected outcomes");
        let o = Outcome::Infra(format!("{PROTECTED_MARK}tpl:store: room.protected"));
        rest_if_protected(&skip, "jnet1", &o);
        assert_eq!(skip.reason("jnet1"), Some(Reason::Protected));
        let first = skip.rest_left(&["jnet1".to_string()]).unwrap();
        // resting already: not rested again (the streak does not grow twice)
        rest_if_protected(&skip, "jnet1", &o);
        assert!(skip.rest_left(&["jnet1".to_string()]).unwrap() <= first);
        protected_over("jnet1");
    }

    #[test]
    fn a_protected_kernel_fail_rests_the_object_and_counts_nothing() {
        let m = crate::job::test_mock();
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let cfg = kernel_cfg("tnef", &m);
        let ex = Tnef(crate::container::Extractor::InProcess);
        for st in [400, 403] {
            m.answer(KFAIL, st, PROTECTED_ANSWER, false);
            let o = report_to_kernel(&client, &cfg, &ex, &job(), &fail("tnef.bad", "broken"), false);
            assert!(matches!(&o, Outcome::Infra(m) if is_protected(m) && !m.starts_with(DENIED)), "{st}: {o:?}");
            assert_eq!(cfg.skip.reason("j1"), Some(Reason::Protected), "{st}");
        }
    }

    #[test]
    fn a_module_that_cannot_take_the_result_stops_the_drone_without_a_report() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test-stop-{}", std::process::id()));
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
        m.answer("POST /v1/modules/tpl/ops/store", 400, r#"{"error_id": "mail.kernel_too_old", "description": "the core cannot assign the upload"}"#, false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        let out = run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job());
        assert!(matches!(out, Outcome::Stop(ref s) if s.contains("mail.kernel_too_old")), "{out:?}");
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "no failure reported");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "lease given back");
    }

    #[test]
    fn infrastructure_releases_the_lock_and_a_409_counts_as_done() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test3-{}", std::process::id()));
        m.answer("POST /v1/modules/tpl/ops/jobInput", 503, r#"{"error_id": "server.busy"}"#, false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        assert!(matches!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Infra(_)));
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "infrastructure writes nothing");
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
        // a refusal of the done op is the job's failure ...
        m.answer("POST /v1/modules/tpl/ops/store", 409, r#"{"error_id": "tpl.template_changed", "description": "changed", "hint": "request again"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        assert_eq!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("tpl.template_changed".into()));
        let mut rc = cfg(&name);
        rc.retry_ids = vec!["tpl.template_changed".into()];
        assert_eq!(run_one(&client, &rc, &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Retry("tpl.template_changed".into()), "named refusal as retry");
        assert_eq!(body(&m, "POST /v1/modules/tpl/ops/fail")["status"], "retry");
        assert_eq!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("tpl.template_changed".into()));
        let f = body(&m, "POST /v1/modules/tpl/ops/fail");
        assert_eq!((f["errorId"].as_str(), f["hint"].as_str()), (Some("tpl.template_changed"), Some("request again")));
        // ... and a 409 of the fail op means closed before: done
        m.answer("POST /v1/modules/tpl/ops/store", 409, r#"{"error_id": "tpl.job_closed"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 409, r#"{"error_id": "tpl.job_closed"}"#, false);
        assert_eq!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Done);
        // a refusal of the input op is the job's failure too
        m.answer("POST /v1/modules/tpl/ops/jobInput", 409, r#"{"error_id": "tpl.template_changed"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        assert_eq!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("tpl.template_changed".into()));
    }

    #[test]
    fn the_ticket_of_a_refused_result_is_not_sent_back() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-upl-{}", std::process::id()));
        let back = |m: &Mock| m.log().iter().filter(|l| l.contains("/v1/uploads")).count();
        let setup = |st: u16, id: &str| {
            let m = crate::job::test_mock();
            m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
            m.answer("POST /v1/modules/tpl/ops/store", st, &json!({"error_id": id}).to_string(), false);
            m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
            m.answer("DELETE /v1/locks/L1", 200, "{}", false);
            m
        };
        // refused: the ticket is forgotten with a line; may still run: nothing said
        for (st, id, lines) in [(409, "tpl.template_changed", 1), (400, "mail.kernel_too_old", 1), (503, "server.busy", 0), (409, "idempotency.in_progress", 0)] {
            let m = setup(st, id);
            let (_, said) = i3cm_tickets::capture(|| run_one(&Client::new(&m.base(), "t"), &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()));
            assert_eq!(back(&m), 0, "{id}");
            assert_eq!(said.len(), lines, "{id}: {said:?}");
            assert!(said.iter().all(|l| l.starts_with("job: ticket forgotten: tpl:store refused; ") && l.ends_with(" bytes") && !l.contains("tk_")), "{said:?}");
        }
    }

    #[test]
    fn a_conflict_or_an_invalid_ticket_on_the_done_op_is_no_failure() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-conflict-{}", std::process::id()));
        for id in ["idempotency.conflict", "ticket.invalid"] {
            let m = crate::job::test_mock();
            m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
            m.answer("POST /v1/modules/tpl/ops/store", 409, &json!({"error_id": id}).to_string(), false);
            m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
            m.answer("DELETE /v1/locks/L1", 200, "{}", false);
            let (o, said) = i3cm_tickets::capture(|| run_one(&Client::new(&m.base(), "t"), &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()));
            assert!(matches!(o, Outcome::Infra(_)), "{id}: {o:?}");
            assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "{id}: no fail op");
            assert_eq!(said.len(), 1, "{id}: {said:?}");
        }
    }

    #[test]
    fn ticket_invalid_twice_on_a_job_is_reported_as_retry_and_listed() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-tinv-{}", std::process::id()));
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
        m.answer("POST /v1/modules/tpl/ops/store", 409, r#"{"error_id": "ticket.invalid"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        // an id of its own: the count is per object and shared by the process
        let j = Granted { object: "jtinv".into(), lock: "L1".into(), expires_at: String::new() };
        let c = cfg(&name);
        let client = Client::new(&m.base(), "t");
        assert!(matches!(run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &j), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty());
        assert_eq!(run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &j), Outcome::Retry("drone.ticket_invalid".into()));
        let f: Value = serde_json::from_slice(&m.bodies("POST /v1/modules/tpl/ops/fail")[0]).unwrap();
        assert_eq!((f["status"].as_str(), f["errorId"].as_str()), (Some("retry"), Some("drone.ticket_invalid")));
        assert_eq!(c.skip.reason("jtinv"), Some(Reason::TicketInvalid));
    }

    #[test]
    fn a_frozen_object_is_left_alone_by_tnef() {
        let _halt = crate::skip::halt_guard();
        let work = std::env::temp_dir().join(format!("job-test-tnef-frozen-{}", std::process::id()));
        let ex = Tnef(crate::container::Extractor::InProcess);
        let m = crate::job::test_mock();
        m.answer("GET /v1/objects/jfz", 200, r#"{"id": "jfz", "_version": 1, "frozen": true}"#, false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        let j = Granted { object: "jfz".into(), lock: "L1".into(), expires_at: String::new() };
        let c = cfg("tnef");
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &j), Outcome::Skipped("frozen".into()));
        let log = m.log();
        assert!(!log.iter().any(|l| l.contains("/ops/") || l.contains("/upload")), "no input, no upload, no op: {log:?}");
        assert!(log.iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
        assert_eq!(c.skip.reason("jfz"), Some(Reason::Frozen));
        // the run passes over it: a full window of listed objects, three rounds, halts
        let ids: Vec<String> = (0..50).map(|i| format!("z{i}")).collect();
        for id in &ids {
            c.skip.add(id, Reason::Frozen);
        }
        for _ in 0..3 {
            for id in &ids {
                m.queue("POST /v1/locks", 200, &json!({"lock": format!("L_{id}"), "objects": [id]}).to_string());
            }
        }
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        crate::skip::HALT.store(false, Ordering::Relaxed);
        run(&Client::new(&m.base(), "t"), &c, &ex, &work, Instant::now() + Duration::from_secs(20), &stop);
        assert!(stop.load(Ordering::Relaxed) && crate::skip::HALT.load(Ordering::Relaxed), "halted");
        assert_eq!(m.bodies("POST /v1/locks").len(), 150, "50 locks a round, three rounds");
        assert!(!m.log().iter().any(|l| l.contains("/ops/")));
        crate::skip::HALT.store(false, Ordering::Relaxed);
    }

    #[test]
    fn a_ticket_in_an_error_text_never_reaches_the_fail_op() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        let work = std::env::temp_dir().join(format!("job-test-redact-{}", std::process::id()));
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
        m.answer("POST /v1/modules/tpl/ops/store", 409, r#"{"error_id": "tpl.bad_file", "description": "file of tk_abc unreadable", "hint": "see tk_abc"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("tpl.bad_file".into()));
        let f = String::from_utf8(m.bodies("POST /v1/modules/tpl/ops/fail")[0].clone()).unwrap();
        assert!(!f.contains("tk_abc") && f.contains("tk_[redacted]"), "{f}");
    }

    #[test]
    fn tnef_parts_go_to_the_done_op_and_back_when_refused() {
        let tnef = i3cm_unpack::testdata::sample();
        let sha = i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(&tnef));
        let work = std::env::temp_dir().join(format!("job-test-tnef-{}", std::process::id()));
        let ex = Tnef(crate::container::Extractor::InProcess);
        let setup = |st: u16, answer: &str| {
            let m = crate::job::test_mock();
            m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": "tnef", "task": {}, "inputs": [{"name": "tnef", "object": "o1", "sha256": sha}]}).to_string(), false);
            m.answer("GET /v1/objects/o1", 200, r#"{"content": {"mediaType": "application/ms-tnef"}}"#, false);
            m.answer_bytes("GET /v1/objects/o1/content", 200, &tnef);
            m.answer("POST /v1/modules/tpl/ops/store", st, answer, false);
            m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
            m.answer("DELETE /v1/locks/L1", 200, "{}", false);
            m
        };
        let mut c = cfg("tnef");
        c.echo_sha256 = true;
        let m = setup(200, "{}");
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &job()), Outcome::Done);
        let b: Value = serde_json::from_slice(&m.bodies("POST /v1/modules/tpl/ops/store")[0]).unwrap();
        assert_eq!(b["id"], "j1");
        assert_eq!(b["sha256"], sha);
        assert_eq!(b["outcome"], "ok");
        let parts = b["parts"].as_array().unwrap();
        assert_eq!(parts.iter().map(|p| p["filename"].as_str().unwrap()).collect::<Vec<_>>(), ["Report März.pdf", "evil.txt", "Weitergeleitet.tnef"]);
        assert_eq!(parts[2]["mediaType"], "application/vnd.ms-tnef");
        assert!(parts.iter().all(|p| p["ticket"].as_str().unwrap().starts_with("tk_") && p.get("upload").is_none() && p["size"].as_u64().is_some() && p["sha256"].as_str().unwrap().len() == 64));
        assert_eq!(b["body"]["md"], "Hallo ä\nWelt");
        assert!(b["toolVersion"].as_str().unwrap().starts_with("i3cm-unpack "));
        assert!(!m.log().iter().any(|l| l.contains("/v1/uploads")), "{:?}", m.log());
        // Refused (a second TNEF changed the mail meanwhile): nothing goes back.
        let m = setup(409, r#"{"error_id": "mail.content_changed"}"#);
        run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &job());
        assert!(!m.log().iter().any(|l| l.contains("/v1/uploads")), "{:?}", m.log());
        // Not a TNEF after all: skipped, no parts.
        let m = setup(200, "{}");
        m.answer_bytes("GET /v1/objects/o1/content", 200, b"no tnef here, just text");
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": "tnef", "inputs": [{"name": "tnef", "object": "o1"}]}).to_string(), false);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &job()), Outcome::Done);
        let b: Value = serde_json::from_slice(&m.bodies("POST /v1/modules/tpl/ops/store")[0]).unwrap();
        assert_eq!((b["outcome"].as_str(), b["parts"].as_array().map(Vec::len)), (Some("skipped"), Some(0)));
        assert!(b["note"].as_str().unwrap().starts_with("tnef.invalid"));
        // No sha256 from the job: the drone's own of what it read.
        assert_eq!(b["sha256"], i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(b"no tnef here, just text")));
        // Cut off: what was read, as partial.
        let m = setup(200, "{}");
        m.answer_bytes("GET /v1/objects/o1/content", 200, &tnef[..tnef.len() - 30]);
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": "tnef", "inputs": [{"name": "tnef", "object": "o1"}]}).to_string(), false);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &job()), Outcome::Done);
        let b: Value = serde_json::from_slice(&m.bodies("POST /v1/modules/tpl/ops/store")[0]).unwrap();
        assert_eq!(b["outcome"], "partial");
        // Nothing readable: the fail op, failed.
        let m = setup(200, "{}");
        m.answer_bytes("GET /v1/objects/o1/content", 200, &tnef[..40]);
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": "tnef", "inputs": [{"name": "tnef", "object": "o1"}]}).to_string(), false);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &job()), Outcome::Failed("tnef.broken".into()));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn passing_refusals_of_the_core_never_fail_a_job() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test4-{}", std::process::id()));
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        for id in ["lock.held", "order.retry", "version.changed"] {
            m.answer("POST /v1/modules/tpl/ops/jobInput", 409, &json!({"error_id": id}).to_string(), false);
            assert!(matches!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Infra(_)), "{id} on input");
            m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
            m.answer("POST /v1/modules/tpl/ops/store", 409, &json!({"error_id": id}).to_string(), false);
            assert!(matches!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Infra(_)), "{id} on store");
        }
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "no job failed");
        // a passing 409 of the fail op is no "closed before"
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, r#"{"worker": "other", "inputs": []}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 409, r#"{"error_id": "lock.held"}"#, false);
        assert!(matches!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Infra(_)));
    }

    #[test]
    fn an_input_that_changed_fails_the_job() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = crate::job::test_mock();
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test5-{}", std::process::id()));
        m.answer("GET /v1/objects/o1", 200, r#"{"content": {"mediaType": "text/plain"}}"#, false);
        m.answer("GET /v1/objects/o1/content", 200, "Hallo Vorlage", false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        m.answer("POST /v1/modules/tpl/ops/store", 200, "{}", false);
        let good = i3cm_worker_host::package::sha256_hex(b"Hallo Vorlage");
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": [{"name": "template", "object": "o1", "sha256": good}]}).to_string(), false);
        assert_eq!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Done);
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": [{"name": "template", "object": "o1", "sha256": "00".repeat(32)}]}).to_string(), false);
        assert_eq!(run_one(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &job()), Outcome::Failed("drone.input_changed".into()));
    }

    #[test]
    fn a_retry_at_the_limit_is_reported_as_failed() {
        let c = crate::smtp::tests::catcher(Some("451"));
        let dir = std::env::temp_dir().join(format!("job-limit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, br#"{"kasse": "pw"}"#).unwrap();
        let sender = crate::smtp::SmtpSender::new(&secrets, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap();
        let m = crate::job::test_mock();
        use base64::Engine;
        m.answer("POST /v1/modules/mail/ops/sendJob", 200, &json!({"eml": base64::engine::general_purpose::STANDARD.encode(b"Message-ID: <l@x>\r\n\r\nx\r\n"), "rcpt": ["a@example.org"], "mailbox": "mb1"}).to_string(), false);
        m.answer("GET /v1/objects/mb1", 200, &json!({"parts": [{"type": "mail:Mailbox", "attributes": {"account": "k@example.org", "credentialRef": "kasse", "smtpServer": format!("127.0.0.1:{}", c.port), "smtpSecurity": "none"}}]}).to_string(), false);
        m.answer("POST /v1/modules/mail/ops/sent", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let mut cfg = JobConfig { filter: "@mail:readyToSend".into(), events_filter: "@mail:needsSend".into(), worker: "smtp".into(), input_op: "mail:sendJob".into(), done_op: "mail:sent".into(), fail_op: "mail:sent".into(), done_status: "done".into(), ttl: 600, budget: Duration::from_secs(30), attempts_attr: "sendAttempts".into(), max_attempts: 27, echo_sha256: false, retry_ids: vec![], closed_ids: vec![], skip: Default::default(), work_on_frozen: false, fail_with: Default::default(), fail_type: String::new(), fail_route: None, failed_ids: vec![] };
        m.answer("GET /v1/objects/j1", 200, r#"{"parts": [{"type": "mail:Mail", "attributes": {"sendAttempts": 3}}]}"#, false);
        assert_eq!(run_one(&client, &cfg, &Smtp(&sender), &dir.join("w"), &job()), Outcome::Retry("send.transient".into()));
        assert_eq!(body(&m, "POST /v1/modules/mail/ops/sent")["status"], "retry");
        m.answer("GET /v1/objects/j1", 200, r#"{"parts": [{"type": "mail:Mail", "attributes": {"sendAttempts": 26}}]}"#, false);
        assert_eq!(run_one(&client, &cfg, &Smtp(&sender), &dir.join("w"), &job()), Outcome::Failed("send.transient".into()));
        let b = body(&m, "POST /v1/modules/mail/ops/sent");
        assert_eq!(b["status"], "failed");
        assert!(b["description"].as_str().unwrap().contains("gave up after 27"), "{b}");
        cfg.max_attempts = 0;
        assert_eq!(run_one(&client, &cfg, &Smtp(&sender), &dir.join("w"), &job()), Outcome::Retry("send.transient".into()), "no limit");
    }

    #[test]
    fn without_a_usable_password_the_earlier_contract_fails_no_mail() {
        use base64::Engine;
        let c = crate::smtp::tests::catcher(None);
        let dir = std::env::temp_dir().join(format!("job-nopw-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, br#"{"other": "pw"}"#).unwrap();
        let sender = crate::smtp::SmtpSender::new(&secrets, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap();
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/mail/ops/sendJob", 200, &json!({"eml": base64::engine::general_purpose::STANDARD.encode(b"Message-ID: <p@x>\r\n\r\nx\r\n"), "rcpt": ["a@example.org"], "mailbox": "mb1"}).to_string(), false);
        m.answer("GET /v1/objects/mb1", 200, &json!({"parts": [{"type": "mail:Mailbox", "attributes": {"account": "k@example.org", "credentialRef": "kasse", "smtpServer": format!("127.0.0.1:{}", c.port), "smtpSecurity": "none"}}]}).to_string(), false);
        m.answer("POST /v1/modules/mail/ops/sent", 200, "{}", false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let cfg = JobConfig { filter: "@mail:readyToSend".into(), events_filter: "@mail:needsSend".into(), worker: "smtp".into(), input_op: "mail:sendJob".into(), done_op: "mail:sent".into(), fail_op: "mail:sent".into(), done_status: "done".into(), ttl: 600, budget: Duration::from_secs(30), attempts_attr: "sendAttempts".into(), max_attempts: 27, echo_sha256: false, retry_ids: vec![], closed_ids: vec![], skip: Default::default(), work_on_frozen: false, fail_with: Default::default(), fail_type: String::new(), fail_route: None, failed_ids: vec![] };
        assert!(matches!(run_one(&client, &cfg, &Smtp(&sender), &dir.join("w"), &job()), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/mail/ops/sent").iter().all(|b| !String::from_utf8_lossy(b).contains("failed")), "no mail failed");
        assert!(c.mails.lock().unwrap().is_empty());
    }

    #[test]
    fn a_send_job_goes_out_once_and_is_reported() {
        use base64::Engine;
        let c = crate::smtp::tests::catcher(None);
        let dir = std::env::temp_dir().join(format!("job-smtp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, br#"{"kasse": "pw"}"#).unwrap();
        let sender = crate::smtp::SmtpSender::new(&secrets, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap();
        let m = crate::job::test_mock();
        let eml = b"From: kasse@example.org\r\nTo: a@example.org\r\nMessage-ID: <s1@example.org>\r\n\r\nHallo\r\n";
        m.answer("POST /v1/modules/mail/ops/sendJob", 200, &json!({"eml": base64::engine::general_purpose::STANDARD.encode(eml), "rcpt": ["a@example.org", "b@example.org"], "mailbox": "mb1", "messageId": "<s1@example.org>"}).to_string(), false);
        m.answer("GET /v1/objects/mb1", 200, &json!({"parts": [{"type": "mail:Mailbox", "attributes": {"account": "kasse@example.org", "credentialRef": "kasse", "smtpServer": format!("127.0.0.1:{}", c.port), "smtpSecurity": "none"}}]}).to_string(), false);
        m.answer("POST /v1/modules/mail/ops/sent", 200, r#"{"sendStatus": "sent"}"#, false);
        let client = Client::new(&m.base(), "t");
        let cfg = JobConfig { filter: "@mail:needsSend".into(), events_filter: String::new(), worker: "smtp".into(), input_op: "mail:sendJob".into(), done_op: "mail:sent".into(), fail_op: "mail:sent".into(), done_status: "done".into(), ttl: 600, budget: Duration::from_secs(30), attempts_attr: String::new(), max_attempts: 0, echo_sha256: false, retry_ids: vec![], closed_ids: vec![], skip: Default::default(), work_on_frozen: false, fail_with: Default::default(), fail_type: String::new(), fail_route: None, failed_ids: vec![] };
        let work = dir.join("work");
        assert_eq!(run_one(&client, &cfg, &Smtp(&sender), &work, &job()), Outcome::Done, "{:?}", m.log());
        let b = body(&m, "POST /v1/modules/mail/ops/sent");
        assert_eq!(b["status"], "done");
        assert!(b["smtpResponse"].as_str().unwrap().contains("250"), "{b}");
        assert_eq!(c.mails.lock().unwrap().len(), 1);
        // a server that refuses for good: failed, nothing sent
        let c2 = crate::smtp::tests::catcher(Some("550"));
        m.answer("GET /v1/objects/mb1", 200, &json!({"parts": [{"type": "mail:Mailbox", "attributes": {"account": "kasse@example.org", "credentialRef": "kasse", "smtpServer": format!("127.0.0.1:{}", c2.port), "smtpSecurity": "none"}}]}).to_string(), false);
        let j2 = Granted { object: "j2".into(), lock: "L2".into(), expires_at: String::new() };
        assert_eq!(run_one(&client, &cfg, &Smtp(&sender), &work, &j2), Outcome::Failed("send.rejected".into()));
        let f = body(&m, "POST /v1/modules/mail/ops/sent");
        assert_eq!(f["status"], "failed");
        assert!(f["error"].as_str().unwrap().starts_with("send.rejected: "), "{f}");
        // a mail with a Bcc header is refused before any send
        let bcc = b"From: k@example.org\r\nBcc: x@example.org\r\nMessage-ID: <s3@x>\r\n\r\nx\r\n";
        m.answer("POST /v1/modules/mail/ops/sendJob", 200, &json!({"eml": base64::engine::general_purpose::STANDARD.encode(bcc), "rcpt": ["a@example.org"], "mailbox": "mb1"}).to_string(), false);
        let j3 = Granted { object: "j3".into(), lock: "L3".into(), expires_at: String::new() };
        assert_eq!(run_one(&client, &cfg, &Smtp(&sender), &work, &j3), Outcome::Failed("send.bcc_header".into()));
    }

    #[test]
    fn a_conflict_on_the_report_after_a_send_never_sends_again() {
        use base64::Engine;
        let c = crate::smtp::tests::catcher(None);
        let dir = std::env::temp_dir().join(format!("job-smtp-conflict-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, br#"{"kasse": "pw"}"#).unwrap();
        let sender = crate::smtp::SmtpSender::new(&secrets, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap();
        let m = crate::job::test_mock();
        let eml = b"From: kasse@example.org\r\nTo: a@example.org\r\nMessage-ID: <c1@example.org>\r\n\r\nHallo\r\n";
        m.answer("POST /v1/modules/mail/ops/sendJob", 200, &json!({"eml": base64::engine::general_purpose::STANDARD.encode(eml), "rcpt": ["a@example.org"], "mailbox": "mb1", "messageId": "<c1@example.org>"}).to_string(), false);
        m.answer("GET /v1/objects/mb1", 200, &json!({"parts": [{"type": "mail:Mailbox", "attributes": {"account": "kasse@example.org", "credentialRef": "kasse", "smtpServer": format!("127.0.0.1:{}", c.port), "smtpSecurity": "none"}}]}).to_string(), false);
        m.answer("POST /v1/modules/mail/ops/sent", 409, r#"{"error_id": "idempotency.conflict"}"#, false);
        m.answer("DELETE /v1/locks/Lc1", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let cfg = JobConfig { filter: "@mail:needsSend".into(), events_filter: String::new(), worker: "smtp".into(), input_op: "mail:sendJob".into(), done_op: "mail:sent".into(), fail_op: "mail:sent".into(), done_status: "done".into(), ttl: 600, budget: Duration::from_secs(30), attempts_attr: String::new(), max_attempts: 0, echo_sha256: false, retry_ids: vec![], closed_ids: vec![], skip: Default::default(), work_on_frozen: false, fail_with: Default::default(), fail_type: String::new(), fail_route: None, failed_ids: vec![] };
        let j = Granted { object: "jc1".into(), lock: "Lc1".into(), expires_at: String::new() };
        assert!(matches!(run_one(&client, &cfg, &Smtp(&sender), &dir.join("work"), &j), Outcome::Infra(_)));
        assert_eq!(c.mails.lock().unwrap().len(), 1, "sent once");
        assert_eq!(m.bodies("POST /v1/modules/mail/ops/sent").len(), 1, "no fail op: the job is not failed");
        // the next attempt (a new lock) finds the journal: reported, not sent again
        m.answer("POST /v1/modules/mail/ops/sent", 200, r#"{"sendStatus": "sent"}"#, false);
        let j = Granted { object: "jc1".into(), lock: "Lc2".into(), expires_at: String::new() };
        assert_eq!(run_one(&client, &cfg, &Smtp(&sender), &dir.join("work"), &j), Outcome::Done);
        assert_eq!(c.mails.lock().unwrap().len(), 1, "never sent again");
        let b = body(&m, "POST /v1/modules/mail/ops/sent");
        assert_eq!(b["status"], "done");
    }

    #[test]
    fn a_slow_mailbox_does_not_hold_up_another() {
        use base64::Engine;
        let slow_c = crate::smtp::tests::catcher(None);
        let fast_c = crate::smtp::tests::catcher(None);
        let dir = std::env::temp_dir().join(format!("job-lanes-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, br#"{"kasse": "pw"}"#).unwrap();
        let sender = crate::smtp::SmtpSender::new(&secrets, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap().with_connections(2);
        let m = crate::job::test_mock();
        // Lock order: two mails of the slow mailbox first, then two of the fast one.
        let jobs = [("s1", "mbS", 6), ("s2", "mbS", 6), ("f1", "mbF", 600), ("f2", "mbF", 600)];
        for (id, mb, rate) in jobs {
            m.queue("POST /v1/locks", 200, &format!(r#"{{"lock":"L{id}","mode":"write","objects":["{id}"],"expires":"t"}}"#));
            m.answer(&format!("POST /v1/locks/L{id}/refresh"), 200, "{}", false);
            let eml = format!("From: kasse@example.org\r\nMessage-ID: <{id}@example.org>\r\n\r\nx\r\n");
            m.queue("POST /v1/modules/mail/ops/sendJob", 200, &json!({"eml": base64::engine::general_purpose::STANDARD.encode(eml), "rcpt": ["a@example.org"], "mailbox": mb, "sendRate": rate}).to_string());
        }
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        m.answer("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[]}"#, false);
        for (mb, c) in [("mbS", &slow_c), ("mbF", &fast_c)] {
            m.answer(&format!("GET /v1/objects/{mb}"), 200, &json!({"parts": [{"type": "mail:Mailbox", "attributes": {"account": "kasse@example.org", "credentialRef": "kasse", "smtpServer": format!("127.0.0.1:{}", c.port), "smtpSecurity": "none"}}]}).to_string(), false);
        }
        m.answer("POST /v1/modules/mail/ops/sent", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let cfg = JobConfig { filter: "@mail:needsSend".into(), events_filter: String::new(), worker: "smtp".into(), input_op: "mail:sendJob".into(), done_op: "mail:sent".into(), fail_op: "mail:sent".into(), done_status: "done".into(), ttl: 600, budget: Duration::from_secs(30), attempts_attr: String::new(), max_attempts: 0, echo_sha256: false, retry_ids: vec![], closed_ids: vec![], skip: Default::default(), work_on_frozen: false, fail_with: Default::default(), fail_type: String::new(), fail_route: None, failed_ids: vec![] };
        let stop = AtomicBool::new(false);
        let t = Instant::now();
        let deadline = t + Duration::from_secs(3);
        std::thread::scope(|sc| {
            let run = sc.spawn(|| run_lanes(&client, &cfg, &sender, &dir.join("work"), deadline, &stop, 16, None));
            // The slow mailbox's second mail waits 10 s for its slot; the fast
            // mailbox's two mails go out meanwhile.
            std::thread::sleep(Duration::from_millis(2500));
            assert_eq!(fast_c.mails.lock().unwrap().len(), 2, "{:?}", m.log());
            assert_eq!(slow_c.mails.lock().unwrap().len(), 1);
            let (done, failed, _) = run.join().unwrap();
            assert_eq!((done, failed), (4, 0));
        });
        // exactly once each, the second slow mail at its slot
        assert_eq!(slow_c.mails.lock().unwrap().len(), 2);
        assert_eq!(fast_c.mails.lock().unwrap().len(), 2);
        assert!(t.elapsed() >= Duration::from_secs(10), "{:?}", t.elapsed());
        assert_eq!(m.bodies("POST /v1/modules/mail/ops/sent").len(), 4);
    }

    /// A send drone whose account may not read the mailbox `mb1`.
    fn no_mailbox() -> (Mock, Client, JobConfig, std::path::PathBuf, crate::smtp::SmtpSender) {
        let dir = std::env::temp_dir().join(format!("job-nomb-{}-{}", std::process::id(), rand_suffix()));
        std::fs::create_dir_all(&dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, br#"{"kasse": "pw"}"#).unwrap();
        let sender = crate::smtp::SmtpSender::new(&secrets, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap();
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/mail/ops/sendJob", 404, r#"{"error_id": "mail.not_a_mailbox", "description": "no mailbox kasse@example.org", "params": {"mailbox": "mb1"}}"#, false);
        m.answer("POST /v1/modules/mail/ops/sent", 200, "{}", false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let cfg = JobConfig { filter: "@mail:readyToSend".into(), events_filter: "@mail:needsSend".into(), worker: "smtp".into(), input_op: "mail:sendJob".into(), done_op: "mail:sent".into(), fail_op: "mail:sent".into(), done_status: "done".into(), ttl: 600, budget: Duration::from_secs(30), attempts_attr: String::new(), max_attempts: 0, echo_sha256: false, retry_ids: vec![], closed_ids: vec![], skip: Default::default(), work_on_frozen: false, fail_with: Default::default(), fail_type: String::new(), fail_route: None, failed_ids: vec![] };
        (m, c, cfg, dir, sender)
    }

    fn rand_suffix() -> u64 {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().subsec_nanos() as u64
    }

    #[test]
    fn a_mailbox_the_account_cannot_use_is_no_failure_of_the_mail() {
        let (m, c, cfg, dir, sender) = no_mailbox();
        // Its own job id: the count in a row is shared by the tests.
        let job = || Granted { object: "jnomb".into(), lock: "L1".into(), expires_at: String::new() };
        let (o, lines) = said(|| run_one(&c, &cfg, &Smtp(&sender), &dir.join("w"), &job()));
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(DENIED) && s.contains("mail.not_a_mailbox")), "{o:?}");
        assert!(m.bodies("POST /v1/modules/mail/ops/sent").is_empty(), "nothing reported: the mail stays queued");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "the lock goes back");
        assert_eq!(cfg.skip.reason("jnomb"), Some(Reason::NoMailbox));
        let warning = lines.iter().find(|l| l.contains("WARNING")).expect("a loud line");
        assert!(warning.contains("mailbox mb1") && warning.contains("rests 30 minutes") && !warning.contains('@'), "{warning}");
        // again: the rest grows
        let (_, lines) = said(|| run_one(&c, &cfg, &Smtp(&sender), &dir.join("w"), &job()));
        assert!(lines.iter().any(|l| l.contains("rests 60 minutes")), "{lines:?}");
        assert_eq!((mailbox_rest(1), mailbox_rest(2), mailbox_rest(5), mailbox_rest(9)), (1800, 3600, 8 * 3600, 8 * 3600));
        // a protected room: 5 minutes, doubled, at most an hour
        assert_eq!((protected_rest(1), protected_rest(2), protected_rest(4), protected_rest(5), protected_rest(20)), (300, 600, 2400, 3600, 3600));
        assert!(PASSING.contains(&PROTECTED) && is_protected("room protected: mail:recordAttempt: x") && !is_protected("mail:recordAttempt: room.protected: x"));
        // on the done op too (refused after the read)
        assert!(matches!(infra_or_fail(Error::Refused { status: 404, error_id: "mail.not_a_mailbox".into(), description: String::new(), params: json!({}), hint: String::new() }, "mail:sent"), Step::Infra(ref s) if s.starts_with(DENIED)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mail_no_sender_is_handled_as_a_mailbox_the_account_cannot_see() {
        let (m, c, cfg, dir, sender) = no_mailbox();
        m.answer("POST /v1/modules/mail/ops/sendJob", 400, r#"{"error_id": "mail.no_sender", "description": "the mail has no sender mailbox", "params": {"id": "mailid1"}}"#, false);
        let job = || Granted { object: "jnosnd".into(), lock: "L1".into(), expires_at: String::new() };
        let (o, lines) = said(|| run_one(&c, &cfg, &Smtp(&sender), &dir.join("w"), &job()));
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(DENIED) && s.contains("mail.no_sender")), "{o:?}");
        assert!(m.bodies("POST /v1/modules/mail/ops/sent").is_empty(), "nothing reported: the mail stays queued");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "the lock goes back");
        assert_eq!(cfg.skip.reason("jnosnd"), Some(Reason::NoMailbox));
        let warning = lines.iter().find(|l| l.contains("WARNING")).expect("a loud line");
        assert!(warning.contains("cannot see the job's mailbox (read missing?) or the mail has none") && warning.contains("rests 30 minutes"), "{warning}");
        assert!(!warning.contains("mailid1"), "params.id is the mail's, not a mailbox: {warning}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn refused_mailboxes_on_every_job_stop_the_drone() {
        let tally = Tally::default();
        let stop = AtomicBool::new(false);
        let m = format!("{DENIED}{NO_MAILBOX}mail:sendJob: mail.not_a_mailbox");
        for n in 0..i3cm_core_client::MAX_DENIED_IN_A_ROW {
            assert!(!stop.load(Ordering::Relaxed), "{n}");
            let j = Granted { object: format!("j{n}"), lock: "L".into(), expires_at: String::new() };
            tally.note(&j, Outcome::Infra(m.clone()), Instant::now(), Instant::now(), &stop);
        }
        assert!(stop.load(Ordering::Relaxed), "stops: exit code 3");
    }

    #[test]
    fn an_input_read_answering_404_naming_it_rests_the_job_once_then_fails_it() {
        // kernel 0.13.0-alpha.4: an object the account cannot see answers
        // its content and texts so, as one that is gone
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-gone-{}", std::process::id()));
        for (n, (text, route)) in [(None, "GET /v1/objects/o1/content"), (Some("md"), "GET /v1/objects/o1/texts/md")].into_iter().enumerate() {
            let input = || {
                let mut i = json!({"name": "template", "object": "o1"});
                if let Some(t) = text {
                    i["text"] = json!(t);
                }
                json!({"worker": name, "task": "blobs:1", "inputs": [i]}).to_string()
            };
            // its own job id: the memory of an earlier offer is the process's
            let j = Granted { object: format!("jgone{n}"), lock: "L1".into(), expires_at: String::new() };
            let m = crate::job::test_mock();
            m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &input(), false);
            m.answer("GET /v1/objects/o1", 200, r#"{"content": {"mediaType": "text/plain"}}"#, false);
            m.answer_bytes(route, 404, br#"{"error_id":"object.not_found","params":{"id":"o1"}}"#);
            m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
            let client = Client::new(&m.base(), "t");
            let c = cfg(&name);
            // the first offer: it rests, nothing reported
            let (out, lines) = said(|| run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &j));
            assert!(matches!(&out, Outcome::Skipped(w) if w.starts_with(GONE) && gone_key(w, &j.object) == "o1"), "{route}: {out:?}");
            assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty() && m.bodies("POST /v1/modules/tpl/ops/store").is_empty(), "{route}: nothing reported");
            assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "{route}: the lock goes back");
            assert_eq!(c.skip.reason(&j.object), Some(Reason::Gone), "{route}");
            assert!(lines.iter().any(|l| l.contains("gone or not visible")), "{lines:?}");
            // the next offer (after its rest): reported as before
            let out = run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &j);
            assert_eq!(out, Outcome::Failed("object.not_found".into()), "{route}");
            let f = body(&m, "POST /v1/modules/tpl/ops/fail");
            assert_eq!((f["status"].as_str(), f["errorId"].as_str()), (Some("failed"), Some("object.not_found")), "{route}");
            // another object named, or none: a refusal as before, at once
            for (k, other) in [&br#"{"error_id":"object.not_found","params":{"id":"o2"}}"#[..], br#"{"error_id":"object.not_found"}"#].into_iter().enumerate() {
                let j = Granted { object: format!("jnotgone{n}{k}"), lock: "L1".into(), expires_at: String::new() };
                let m = crate::job::test_mock();
                m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &input(), false);
                m.answer("GET /v1/objects/o1", 200, r#"{"content": {"mediaType": "text/plain"}}"#, false);
                m.answer_bytes(route, 404, other);
                m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
                let client = Client::new(&m.base(), "t");
                let c = cfg(&name);
                let out = run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &j);
                assert_eq!(out, Outcome::Failed("object.not_found".into()), "{route}");
                assert_eq!(m.bodies("POST /v1/modules/tpl/ops/fail").len(), 1, "{route}");
                assert_ne!(c.skip.reason(&j.object), Some(Reason::Gone), "{route}");
            }
        }
        // a success in between forgets the earlier offer
        INPUT_GONE_BEFORE.bump("jgone-ok");
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/store", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let j = Granted { object: "jgone-ok".into(), lock: "L1".into(), expires_at: String::new() };
        assert_eq!(finish(&client, &cfg(&name), &Wasm(&wk, Arc::new(NoTools)), &j, Ok(json!({"id": "jgone-ok"})), &[]), Outcome::Done);
        assert_eq!(INPUT_GONE_BEFORE.bump("jgone-ok"), 1);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn gone_inputs_count_by_the_input_and_twenty_different_ones_stop_the_drone() {
        // the safeguard for an account that sees no input at all
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-noread-{}", std::process::id()));
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let c = cfg(&name);
        let run = |tally: &Tally, stop: &AtomicBool, jn: &str, o: &str| {
            m.queue("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": [{"name": "template", "object": o}]}).to_string());
            m.answer(&format!("GET /v1/objects/{o}"), 200, r#"{"content": {"mediaType": "text/plain"}}"#, false);
            m.answer_bytes(&format!("GET /v1/objects/{o}/content"), 404, json!({"error_id": "object.not_found", "params": {"id": o}}).to_string().as_bytes());
            let j = Granted { object: jn.into(), lock: "L1".into(), expires_at: String::new() };
            let out = run_one(&client, &c, &Wasm(&wk, Arc::new(NoTools)), &work, &j);
            tally.note(&j, out, Instant::now(), Instant::now(), stop);
        };
        // 2 × 20 different jobs sharing one deleted input: no stop
        let (tally, stop) = (Tally::default(), AtomicBool::new(false));
        for n in 0..2 * MAX_GONE_IN_A_ROW {
            run(&tally, &stop, &format!("jshare{n}"), "oshared");
        }
        assert!(!stop.load(Ordering::Relaxed), "one input never stops the drone");
        // 20 different inputs (each of its own job): the drone stops
        let (tally, stop) = (Tally::default(), AtomicBool::new(false));
        for n in 0..MAX_GONE_IN_A_ROW - 1 {
            run(&tally, &stop, &format!("jsees{n}"), &format!("osees{n}"));
        }
        assert!(!stop.load(Ordering::Relaxed), "19 different ones");
        let (_, lines) = said(|| run(&tally, &stop, "jsees99", "osees99"));
        assert!(stop.load(Ordering::Relaxed), "stopped at 20 different inputs");
        assert!(lines.iter().any(|l| l.contains("check the account's profile")), "{lines:?}");
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "no failure reported");
        assert_eq!(tally.get(), (0, 0, 0), "neither a failure nor infrastructure");
        // a success (or a failure reported) starts the count again
        let (tally, stop) = (Tally::default(), AtomicBool::new(false));
        for n in 0..MAX_GONE_IN_A_ROW - 1 {
            assert!(!tally.gone.seen(&format!("x{n}")));
        }
        tally.note(&job(), Outcome::Done, Instant::now(), Instant::now(), &stop);
        tally.note(&Granted { object: "x99".into(), lock: "L".into(), expires_at: String::new() }, Outcome::Skipped(format!("{GONE}{GONE_INPUT}o99: content")), Instant::now(), Instant::now(), &stop);
        assert!(!stop.load(Ordering::Relaxed));
        assert_eq!((gone_key(&format!("{GONE}{GONE_INPUT}o7: x"), "j"), gone_key(&format!("{GONE}content of o1"), "j")), ("o7", "j"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn three_404_filter_unknown_in_a_row_stop_and_other_answers_never_do() {
        let refused = |status: u16, id: &str| Error::Refused { status, error_id: id.into(), description: String::new(), params: json!({}), hint: String::new() };
        let unknown = refused(404, "filter.unknown");
        let f = FilterRefusals::default();
        // the lock and the events share the count; the third in a row stops
        let (stops, lines) = said(|| [f.refused("job", "@t:a", "lock", &unknown), f.refused("job", "@t:a", "events", &unknown), f.refused("job", "@t:a", "lock", &unknown)]);
        assert_eq!(stops, [false, false, true]);
        assert!(lines[2].contains("check the account's profile"), "{lines:?}");
        // any success starts the count again; other filters count apart
        let f = FilterRefusals::default();
        for _ in 0..2 {
            assert!(!f.refused("job", "@t:a", "lock", &unknown));
        }
        f.ok("@t:a");
        assert!(!f.refused("job", "@t:b", "lock", &unknown) && !f.refused("job", "@t:b", "lock", &unknown));
        for _ in 0..2 {
            assert!(!f.refused("job", "@t:a", "events", &unknown));
        }
        assert!(f.refused("job", "@t:a", "events", &unknown));
        // a 404 with another id or none (a proxy during a redeploy), the
        // kernel without the route: infrastructure, never a stop
        let f = FilterRefusals::default();
        for _ in 0..10 {
            for e in [refused(404, ""), refused(404, "filter.not_found"), refused(404, "route.not_found"), refused(400, "filter.bad"), Error::Infra("connection reset".into())] {
                assert!(!f.refused("job", "@t:c", "events", &e) && !f.refused("job", "@t:c", "lock", &e));
            }
        }
        // a refused wait: one line per error id, then quiet
        let f = FilterRefusals::default();
        let (_, lines) = said(|| {
            for _ in 0..3 {
                f.refused("job", "@t:once2", "events", &refused(400, "filter.bad"));
                f.refused("job", "@t:once2", "events", &Error::Infra("connection reset".into()));
            }
        });
        assert_eq!(lines.len(), 2, "{lines:?}");
    }

    #[test]
    fn the_send_lanes_pass_over_resting_jobs() {
        let (m, c, cfg, dir, sender) = no_mailbox();
        cfg.skip.add_for("j1", Reason::NoMailbox, 3600);
        m.queue("POST /v1/locks", 200, r#"{"lock":"L1","mode":"write","objects":["j1"],"expires":"t"}"#);
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        m.answer("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[]}"#, false);
        let stop = AtomicBool::new(false);
        run_lanes(&c, &cfg, &sender, &dir.join("work"), Instant::now() + Duration::from_secs(1), &stop, 16, None);
        assert!(m.bodies("POST /v1/modules/mail/ops/sendJob").is_empty(), "{:?}", m.log());
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
        assert_eq!(cfg.skip.reason("j1"), Some(Reason::NoMailbox));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_resting_job_is_not_locked_again_during_its_rest() {
        let (m, c, cfg, dir, sender) = no_mailbox();
        cfg.skip.add_for("jrest", Reason::NoMailbox, 3600);
        // the filter offers only the resting job, every time it is asked
        m.answer("POST /v1/locks", 200, r#"{"lock":"L1","mode":"write","objects":["jrest"],"expires":"t"}"#, true);
        m.answer("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[],"next":"7"}"#, true);
        let stop = AtomicBool::new(false);
        run_lanes(&c, &cfg, &sender, &dir.join("work"), Instant::now() + Duration::from_secs(3), &stop, 16, None);
        let locks = m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/L1 ")).count();
        // locked (and let go) once to see it, once more after taking the
        // head of the events; then not again
        assert_eq!(locks, 2, "{:?}", m.log());
        assert!(m.log().iter().filter(|l| l.starts_with("GET /v1/filters/mail:needsSend/events")).count() >= 2);
        assert!(m.bodies("POST /v1/modules/mail/ops/sendJob").is_empty());
        // a job entering the filter ends the wait at once
        let (m, c, cfg, dir2, sender) = no_mailbox();
        cfg.skip.add_for("jrest", Reason::NoMailbox, 3600);
        m.answer("POST /v1/locks", 200, r#"{"lock":"L1","mode":"write","objects":["jrest"],"expires":"t"}"#, true);
        m.queue("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[],"next":"7"}"#);
        m.queue("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[{"seq":"8","id":"jrest","kind":"enter"}],"next":"8"}"#);
        m.queue("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[{"seq":"9","id":"jnew","kind":"enter"}],"next":"9"}"#);
        m.answer("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[],"next":"9"}"#, true);
        let t = Instant::now();
        run_lanes(&c, &cfg, &sender, &dir2.join("work"), Instant::now() + Duration::from_millis(3500), &stop, 16, None);
        let log = m.log();
        let locks = log.iter().filter(|l| l.starts_with("DELETE /v1/locks/L1 ")).count();
        assert_eq!(locks, 3, "head, then the new job's event (not the resting one's): {log:?}");
        assert!(t.elapsed() >= Duration::from_secs(3));
        assert_eq!(cfg.skip.rest_left(&["jrest".into()]).map(|s| s > 3500), Some(true));
        assert_eq!(cfg.skip.rest_left(&["jnew".into()]), None);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dir2);
    }

    #[test]
    fn a_lost_lease_is_not_sent() {
        let m = crate::job::test_mock();
        let client = Client::new(&m.base(), "t");
        let leases = Leases { ttl: 600, held: std::sync::Mutex::new(std::collections::HashMap::new()) };
        m.answer("POST /v1/locks/L1/refresh", 200, "{}", false);
        leases.add("L1");
        assert!(leases.renew(&client, "L1"));
        // a network or server error is not a loss: the next renewal may succeed
        m.answer("POST /v1/locks/L1/refresh", 503, r#"{"error_id":"core.unavailable"}"#, false);
        assert!(!leases.renew(&client, "L1"));
        m.answer("POST /v1/locks/L1/refresh", 200, "{}", false);
        assert!(leases.renew(&client, "L1"));
        m.answer("POST /v1/locks/L1/refresh", 409, r#"{"error_id":"lock.expired"}"#, false);
        assert!(!leases.renew(&client, "L1"));
        // once lost, it stays lost (no further refresh asked)
        m.answer("POST /v1/locks/L1/refresh", 200, "{}", false);
        assert!(!leases.renew(&client, "L1"));
        assert!(!leases.renew(&client, "unknown"));
    }

    /// The lines [`say`] wrote on this thread while `f` ran.
    pub(crate) fn said<R>(f: impl FnOnce() -> R) -> (R, Vec<String>) {
        SAID.with(|c| c.replace(Some(Vec::new())));
        let r = f();
        (r, SAID.with(|c| c.take()).unwrap_or_default())
    }

    /// The setup of an archive PDF drone on mail's archive tasks.
    fn archive(worker: &str) -> JobConfig {
        JobConfig {
            filter: "@mail:readyToArchive".into(),
            events_filter: "@mail:needsArchivePdf".into(),
            input_op: "mail:archiveJob".into(),
            done_op: "mail:storeArchivePdf".into(),
            fail_op: "mail:failArchivePdf".into(),
            echo_sha256: true,
            retry_ids: vec!["mail.content_changed".into(), "mail.not_frozen".into()],
            closed_ids: vec!["mail.not_waiting".into(), "mail.no_task".into()],
            ..cfg(worker)
        }
    }

    const EML: &[u8] = b"From: a@example.org\r\nSubject: x\r\n\r\nHallo\r\n";
    const INPUT: &str = "POST /v1/modules/mail/ops/archiveJob";
    const STORE: &str = "POST /v1/modules/mail/ops/storeArchivePdf";
    const FAIL: &str = "POST /v1/modules/mail/ops/failArchivePdf";

    /// A task `t1` whose input is the frozen mail `m1`.
    fn archive_mock(worker: &str) -> Mock {
        let m = crate::job::test_mock();
        let sha = i3cm_worker_host::package::sha256_hex(EML);
        m.answer(INPUT, 200, &json!({"worker": worker, "task": "blobs:1", "inputs": [{"name": "eml", "object": "m1", "sha256": sha}]}).to_string(), false);
        m.answer("GET /v1/objects/m1", 200, r#"{"id": "m1", "_version": 3, "frozen": true, "content": {"mediaType": "message/rfc822"}}"#, false);
        m.answer_bytes("GET /v1/objects/m1/content", 200, EML);
        m.answer(STORE, 200, r#"{"archivePdf": "p1"}"#, false);
        m.answer(FAIL, 200, "{}", false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m
    }

    fn task() -> Granted {
        Granted { object: "t1".into(), lock: "L1".into(), expires_at: String::new() }
    }

    #[test]
    fn a_frozen_input_is_read_and_the_job_never_listed() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = archive_mock(&name);
        let c = archive(&name);
        let work = std::env::temp_dir().join(format!("job-test-arch-{}", std::process::id()));
        let out = run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task());
        assert_eq!(out, Outcome::Done, "{:?}", m.log());
        assert_eq!(body(&m, INPUT)["id"], "t1", "the task's id, unchanged");
        let b = body(&m, STORE);
        assert_eq!((b["id"].as_str(), b["status"].as_str()), (Some("t1"), Some("done")));
        assert_eq!(b["sha256"], json!(i3cm_worker_host::package::sha256_hex(EML)));
        assert!(b["ticket"].as_str().is_some_and(|t| t.starts_with("tk_")), "{b}");
        assert!(m.bodies(FAIL).is_empty());
        assert_eq!((c.skip.reason("t1"), c.skip.reason("m1")), (None, None), "nothing listed");
    }

    #[test]
    fn a_job_closed_already_at_the_input_op_is_done_without_a_report() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-closed-{}", std::process::id()));
        let answers = [
            (409, r#"{"error_id": "mail.not_waiting"}"#),
            (409, r#"{"error_id": "mail.no_task"}"#),
            (404, r#"{"error_id": "object.not_found", "params": {"id": "t1"}}"#),
            (404, r#"{"error_id": "object.not_found", "params": {"object": "t1"}}"#),
        ];
        for (st, answer) in answers {
            let m = archive_mock(&name);
            m.answer(INPUT, st, answer, false);
            let c = archive(&name);
            let (out, lines) = said(|| run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task()));
            assert_eq!(out, Outcome::Done, "{answer}");
            assert_eq!(c.skip.reason("t1"), Some(Reason::Closed), "{answer}: rests");
            assert!(m.bodies(FAIL).is_empty() && m.bodies(STORE).is_empty(), "{answer}: no report");
            assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "{answer}: lock freed");
            let id = serde_json::from_str::<Value>(answer).unwrap()["error_id"].as_str().unwrap().to_string();
            assert_eq!(lines.len(), 1, "{answer}: {lines:?}");
            assert!(lines[0].contains("t1") && lines[0].contains(&id) && lines[0].contains("mail:archiveJob"), "{lines:?}");
        }
        // object.not_found that names another object, or none, proves nothing: the job's failure
        for answer in [r#"{"error_id": "object.not_found", "params": {"id": "m1"}}"#, r#"{"error_id": "object.not_found"}"#] {
            let m = archive_mock(&name);
            m.answer(INPUT, 404, answer, false);
            let c = archive(&name);
            assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task()), Outcome::Failed("object.not_found".into()), "{answer}");
            assert_eq!(body(&m, FAIL)["status"], "failed", "{answer}");
            assert_eq!(c.skip.reason("t1"), None);
        }
    }

    #[test]
    fn a_closed_job_rests_and_the_run_passes_over_it() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-closed-run-{}", std::process::id()));
        let m = archive_mock(&name);
        m.answer(INPUT, 409, r#"{"error_id": "mail.not_waiting"}"#, false);
        // the filter keeps offering the task
        m.answer("POST /v1/locks", 200, r#"{"lock": "L1", "objects": ["t1"]}"#, false);
        let c = archive(&name);
        let stop = AtomicBool::new(false);
        let (done, failed, _) = run(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, Instant::now() + Duration::from_millis(1500), &stop);
        assert_eq!((done, failed), (1, 0));
        assert_eq!(m.bodies(INPUT).len(), 1, "taken once, then passed over");
        assert_eq!(c.skip.reason("t1"), Some(Reason::Closed));
        assert!(Reason::Closed.rests() && Reason::Closed.in_memory());
    }

    #[test]
    fn a_job_closed_already_at_the_done_op_is_done_without_a_report() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-closed2-{}", std::process::id()));
        let m = archive_mock(&name);
        m.answer(STORE, 409, r#"{"error_id": "mail.not_waiting"}"#, false);
        let (out, lines) = said(|| run_one(&Client::new(&m.base(), "t"), &archive(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &task()));
        assert_eq!(out, Outcome::Done);
        assert_eq!(m.bodies(STORE).len(), 1);
        assert!(m.bodies(FAIL).is_empty(), "no failArchivePdf");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "lock freed");
        assert!(lines.iter().any(|l| l.contains("t1") && l.contains("mail:storeArchivePdf: mail.not_waiting")), "{lines:?}");
    }

    #[test]
    fn a_missing_input_stays_the_jobs_failure() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-noinput-{}", std::process::id()));
        let m = archive_mock(&name);
        m.answer("GET /v1/objects/m1", 404, r#"{"error_id": "object.not_found", "params": {"id": "m1"}}"#, false);
        let out = run_one(&Client::new(&m.base(), "t"), &archive(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &task());
        assert_eq!(out, Outcome::Failed("object.not_found".into()));
        let f = body(&m, FAIL);
        assert_eq!((f["id"].as_str(), f["status"].as_str()), (Some("t1"), Some("failed")));
    }

    #[test]
    fn a_mail_not_frozen_yet_is_always_retried() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-notfrozen-{}", std::process::id()));
        let m = archive_mock(&name);
        m.answer(STORE, 409, r#"{"error_id": "mail.not_frozen"}"#, false);
        let c = archive(&name);
        assert!(c.attempts_attr.is_empty());
        for n in 1..=3 {
            let out = run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task());
            assert_eq!(out, Outcome::Retry("mail.not_frozen".into()), "attempt {n}");
            let f = body(&m, FAIL);
            assert_eq!((f["id"].as_str(), f["status"].as_str(), f["errorId"].as_str()), (Some("t1"), Some("retry"), Some("mail.not_frozen")), "attempt {n}");
        }
        assert_eq!(body(&m, STORE)["status"], "done", "the done op never says replaced");
    }

    #[test]
    fn without_closed_ids_a_closed_answer_goes_to_the_fail_op() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-noclosed-{}", std::process::id()));
        let c = JobConfig { closed_ids: vec![], ..archive(&name) };
        for (st, id) in [(409, "mail.not_waiting"), (409, "mail.no_task"), (404, "object.not_found")] {
            let m = archive_mock(&name);
            m.answer(INPUT, st, &json!({"error_id": id, "params": {"id": "t1"}}).to_string(), false);
            let out = run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task());
            assert_eq!(out, Outcome::Failed(id.into()), "{id}");
            assert_eq!(body(&m, FAIL)["status"], "failed", "{id}");
        }
    }

    #[test]
    fn a_warning_in_the_answer_is_logged_and_changes_nothing() {
        let tnef = i3cm_unpack::testdata::sample();
        let work = std::env::temp_dir().join(format!("job-test-tnef-warn-{}", std::process::id()));
        let ex = Tnef(crate::container::Extractor::InProcess);
        let warned = r#"{"frozen": false, "warnings": ["mail.cannot_freeze"]}"#;
        let m = crate::job::test_mock();
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, r#"{"worker": "tnef", "inputs": [{"name": "tnef", "object": "o1"}]}"#, false);
        m.answer("GET /v1/objects/o1", 200, r#"{"content": {"mediaType": "application/ms-tnef"}}"#, false);
        m.answer_bytes("GET /v1/objects/o1/content", 200, &tnef);
        m.answer("POST /v1/modules/tpl/ops/store", 200, warned, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, warned, false);
        let c = JobConfig { work_on_frozen: true, ..cfg("tnef") };
        let (out, lines) = said(|| run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &job()));
        assert_eq!(out, Outcome::Done);
        assert_eq!(m.bodies("POST /v1/modules/tpl/ops/store").len(), 1, "not repeated");
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty());
        assert_eq!(lines, vec!["job: j1 tpl:store: warning mail.cannot_freeze".to_string()]);
        // the same on the fail op: the reported failure stays
        m.answer_bytes("GET /v1/objects/o1/content", 200, &tnef[..40]);
        let (out, lines) = said(|| run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &job()));
        assert_eq!(out, Outcome::Failed("tnef.broken".into()));
        assert_eq!(m.bodies("POST /v1/modules/tpl/ops/fail").len(), 1, "not repeated");
        assert_eq!(lines, vec!["job: j1 tpl:fail: warning mail.cannot_freeze".to_string()]);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn outcomes_read_as_words() {
        assert_eq!(Outcome::Retry("cut.crashed".into()).to_string(), "reported retry (cut.crashed)");
        assert_eq!(Outcome::Failed("tnef.broken".into()).to_string(), "reported failed (tnef.broken)");
        assert_eq!(Outcome::Done.to_string(), "done");
    }

    #[test]
    fn warnings_are_cleaned_and_capped() {
        let many: Vec<String> = (0..25).map(|i| format!("w{i}")).collect();
        let ((), lines) = said(|| log_warnings("j1", "x:op", &json!({"warnings": many})));
        assert_eq!(lines.len(), MAX_WARNINGS + 1);
        assert_eq!(lines.last().unwrap(), "job: j1 x:op: 5 more warnings not logged");
        let ((), lines) = said(|| log_warnings("j1", "x:op", &json!({"warnings": ["a\nb\u{1b}[31m", {"id": "mail.x"}]})));
        assert_eq!(lines[0], "job: j1 x:op: warning a b [31m");
        assert!(lines[1].contains("mail.x") && !lines.iter().any(|l| l.chars().any(char::is_control)));
        let ((), lines) = said(|| log_warnings("j1", "x:op", &json!({})));
        assert!(lines.is_empty());
    }

    /// mail's order contract for archive PDFs: the lock on the mail with its
    /// `mail:ArchiveOrder`, failed attempts to the kernel.
    fn archive_orders(worker: &str, m: &Mock) -> JobConfig {
        let route = FailRoute { base: m.base(), token: FailToken::Fixed("t".into()), idempotent: false };
        JobConfig {
            fail_op: "mail:storeArchivePdf".into(),
            retry_ids: vec!["mail.content_changed".into()],
            closed_ids: vec!["mail.not_waiting".into()],
            failed_ids: vec!["mail.no_content".into()],
            fail_with: FailWith::Kernel,
            fail_type: "mail:ArchiveOrder".into(),
            fail_route: Some(Arc::new(route)),
            ..archive(worker)
        }
    }

    const KFAIL_T1: &str = "POST /v1/objects/t1/fail";

    /// The answers for an open mail `t1` with its archive order, set anew on
    /// one mock (each mock keeps its port for the whole test run).
    fn order_answers(m: &Mock, worker: &str) {
        let sha = i3cm_worker_host::package::sha256_hex(EML);
        m.answer(INPUT, 200, &json!({"worker": worker, "task": "blobs:1", "archiveOrder": "t1", "inputs": [{"name": "eml", "object": "m1", "sha256": sha}]}).to_string(), false);
        m.answer("GET /v1/objects/m1", 200, r#"{"id": "m1", "_version": 3, "content": {"mediaType": "message/rfc822"}}"#, false);
        m.answer_bytes("GET /v1/objects/m1/content", 200, EML);
        m.answer(STORE, 200, r#"{"archivePdf": "p1"}"#, false);
        m.answer(FAIL, 200, "{}", false);
        m.answer(KFAIL_T1, 200, &kernel_answer(false), false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
    }

    /// A point in a mock's log: the calls after it belong to one scenario.
    pub(crate) struct Mark(usize);

    impl Mark {
        pub(crate) fn of(m: &Mock) -> Mark {
            Mark(m.log().len())
        }

        /// Calls of `route` since the mark.
        pub(crate) fn since(&self, m: &Mock, route: &str) -> usize {
            m.log().iter().skip(self.0).filter(|l| l.starts_with(route)).count()
        }
    }

    /// One failed attempt of a table test: the answers to set, the outcome, `final`.
    pub(crate) type Case<'a> = (Box<dyn Fn() + 'a>, Outcome, bool);

    /// The refusals of a lost lock with the statuses the kernel gives them.
    pub(crate) const LOCK_LOST_ANSWERS: &[(&str, u16)] = &[("lock.expired", 409), ("lock.unknown", 404), ("lock.not_in_lock", 400)];

    #[test]
    fn archive_orders_report_failed_attempts_to_the_kernel() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-ao-{}", std::process::id()));
        let m = crate::job::test_mock();
        let run = || run_one(&Client::new(&m.base(), "t"), &archive_orders(&name, &m), &Wasm(&wk, Arc::new(NoTools)), &work, &task());
        // done: the PDF stored, nothing failed
        order_answers(&m, &name);
        let at = Mark::of(&m);
        assert_eq!(run(), Outcome::Done, "{:?}", m.log());
        assert_eq!(body(&m, STORE)["sha256"], json!(i3cm_worker_host::package::sha256_hex(EML)));
        assert_eq!((at.since(&m, STORE), at.since(&m, FAIL), at.since(&m, KFAIL_T1)), (1, 0, 0));
        // one failed attempt each: (answer to set, outcome, final)
        let cases: Vec<Case<'_>> = vec![
            // a changed original: not final, no module fail op
            (Box::new(|| m.answer(STORE, 409, r#"{"error_id": "mail.content_changed", "description": "the mail changed"}"#, false)), Outcome::Retry("mail.content_changed".into()), false),
            // the worker fails on the mail: final
            (Box::new(|| m.answer(INPUT, 200, &json!({"worker": name, "task": "fail", "archiveOrder": "t1", "inputs": []}).to_string(), false)), Outcome::Failed("kit.failed".into()), true),
            // a mail without its original (failedIds): final
            (Box::new(|| m.answer(INPUT, 404, r#"{"error_id": "mail.no_content", "description": "the mail has no original"}"#, false)), Outcome::Failed("mail.no_content".into()), true),
            // the input changed while it was read: not final
            (Box::new(|| m.answer_bytes("GET /v1/objects/m1/content", 200, b"other")), Outcome::Retry("drone.input_changed".into()), false),
        ];
        for (set, want, fin) in cases {
            order_answers(&m, &name);
            set();
            m.answer(KFAIL_T1, 200, &kernel_answer(fin), false);
            let at = Mark::of(&m);
            assert_eq!(run(), want);
            assert_eq!((at.since(&m, FAIL), at.since(&m, KFAIL_T1)), (0, 1), "{want:?}");
            let b = body(&m, KFAIL_T1);
            assert_eq!((b["type"].as_str(), b["final"].as_bool()), (Some("mail:ArchiveOrder"), Some(fin)), "{want:?}");
        }
        // closed already, or the kernel too old for the carrier's upload
        // (stop): nothing reported
        for (st, answer, stop) in [(409, r#"{"error_id": "mail.not_waiting"}"#, false), (400, r#"{"error_id": "mail.kernel_too_old"}"#, true)] {
            order_answers(&m, &name);
            m.answer(STORE, st, answer, false);
            let at = Mark::of(&m);
            let o = run();
            assert_eq!(matches!(o, Outcome::Stop(_)), stop, "{answer}: {o:?}");
            assert!(stop || o == Outcome::Done, "{answer}: {o:?}");
            assert_eq!((at.since(&m, FAIL), at.since(&m, KFAIL_T1)), (0, 0), "{answer}");
        }
        // a lost lock: nothing reported, the lock freed, the object rests
        for (id, st) in LOCK_LOST_ANSWERS {
            order_answers(&m, &name);
            m.answer(STORE, *st, &format!(r#"{{"error_id": "{id}"}}"#), false);
            let c = archive_orders(&name, &m);
            let at = Mark::of(&m);
            let o = run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task());
            assert!(matches!(o, Outcome::Infra(ref s) if s.contains(id)), "{id}: {o:?}");
            assert_eq!((at.since(&m, FAIL), at.since(&m, KFAIL_T1), at.since(&m, "DELETE /v1/locks/L1")), (0, 0, 1), "{id}");
            assert_eq!(c.skip.reason("t1"), Some(Reason::LockHeld), "{id}");
        }
        // the earlier contract still reports it through the fail op
        order_answers(&m, &name);
        m.answer(STORE, 409, r#"{"error_id": "lock.expired"}"#, false);
        let at = Mark::of(&m);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &archive(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &task()), Outcome::Failed("lock.expired".into()));
        assert_eq!(at.since(&m, FAIL), 1);
        assert_eq!(body(&m, FAIL)["status"], "failed");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn work_named_on_another_object_is_left_to_its_filter() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let work = std::env::temp_dir().join(format!("job-test-ao-other-{}", std::process::id()));
        let sha = i3cm_worker_host::package::sha256_hex(EML);
        let m = crate::job::test_mock();
        // a frozen mail locked: the job names its open archive PDF
        order_answers(&m, &name);
        m.answer(INPUT, 200, &json!({"worker": name, "task": "blobs:1", "archivePdf": "p9", "inputs": [{"name": "eml", "object": "m1", "sha256": sha}]}).to_string(), false);
        let c = archive_orders(&name, &m);
        let at = Mark::of(&m);
        let o = run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task());
        assert!(matches!(o, Outcome::Infra(ref s) if s.contains("archivePdf") && s.contains("p9")), "{o:?}");
        assert_eq!((at.since(&m, STORE), at.since(&m, KFAIL_T1), at.since(&m, "GET /v1/objects/m1/content")), (0, 0, 0));
        assert_eq!(c.skip.reason("t1"), Some(Reason::Closed));
        // the open archive PDF itself locked (needsArchiveStock): its own work
        m.answer(INPUT, 200, &json!({"worker": name, "task": "blobs:1", "archivePdf": "t1", "inputs": [{"name": "eml", "object": "m1", "sha256": sha}]}).to_string(), false);
        let c = JobConfig { fail_type: "mail:ArchivePdf".into(), ..archive_orders(&name, &m) };
        let at = Mark::of(&m);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &Wasm(&wk, Arc::new(NoTools)), &work, &task()), Outcome::Done);
        assert_eq!((body(&m, STORE)["id"].as_str(), at.since(&m, STORE)), (Some("t1"), 1));
        // the earlier contract does not look at the field
        m.answer(INPUT, 200, &json!({"worker": name, "task": "blobs:1", "archivePdf": "p9", "inputs": [{"name": "eml", "object": "m1", "sha256": sha}]}).to_string(), false);
        let at = Mark::of(&m);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &archive(&name), &Wasm(&wk, Arc::new(NoTools)), &work, &task()), Outcome::Done);
        assert_eq!(at.since(&m, STORE), 1);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn tnef_orders_report_failed_attempts_to_the_kernel() {
        let tnef = i3cm_unpack::testdata::sample();
        let sha = i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(&tnef));
        let work = std::env::temp_dir().join(format!("job-test-tnef-k-{}", std::process::id()));
        let ex = Tnef(crate::container::Extractor::InProcess);
        const TJOB: &str = "POST /v1/modules/mail/ops/tnefJob";
        const ADD: &str = "POST /v1/modules/mail/ops/addTnefParts";
        const KF: &str = "POST /v1/objects/a1/fail";
        let m = crate::job::test_mock();
        let answers = |content: &[u8], with_sha: bool| {
            let input = if with_sha { json!({"name": "tnef", "object": "a1", "sha256": sha}) } else { json!({"name": "tnef", "object": "a1"}) };
            m.answer(TJOB, 200, &json!({"worker": "tnef", "task": {}, "inputs": [input]}).to_string(), false);
            m.answer("GET /v1/objects/a1", 200, r#"{"id": "a1", "frozen": false, "content": {"mediaType": "application/ms-tnef"}}"#, false);
            m.answer_bytes("GET /v1/objects/a1/content", 200, content);
            m.answer(ADD, 200, r#"{"id": "a1", "outcome": "ok"}"#, false);
            m.answer(KF, 200, &kernel_answer(false), false);
            m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        };
        let route = FailRoute { base: m.base(), token: FailToken::Fixed("t".into()), idempotent: false };
        let c = JobConfig {
            filter: "@mail:readyToTnef".into(),
            events_filter: "@mail:needsTnef".into(),
            input_op: "mail:tnefJob".into(),
            done_op: "mail:addTnefParts".into(),
            fail_op: "mail:addTnefParts".into(),
            retry_ids: vec!["mail.content_changed".into()],
            closed_ids: vec!["mail.not_waiting".into()],
            fail_with: FailWith::Kernel,
            fail_type: "mail:TnefOrder".into(),
            fail_route: Some(Arc::new(route)),
            ..cfg("tnef")
        };
        let j = Granted { object: "a1".into(), lock: "L1".into(), expires_at: String::new() };
        let run = || run_one(&Client::new(&m.base(), "t"), &c, &ex, &work, &j);
        // done
        answers(&tnef, true);
        let at = Mark::of(&m);
        assert_eq!(run(), Outcome::Done);
        let b = body(&m, ADD);
        assert_eq!((b["id"].as_str(), b["status"].as_str(), b["outcome"].as_str()), (Some("a1"), Some("done"), Some("ok")));
        assert_eq!((at.since(&m, ADD), at.since(&m, KF)), (1, 0));
        // a partial report without progress: the kernel's fail, not final
        answers(&tnef[..tnef.len() - 30], false);
        m.answer(ADD, 409, r#"{"error_id": "mail.no_progress", "description": "partial without a new part or body"}"#, false);
        let at = Mark::of(&m);
        assert_eq!(run(), Outcome::Retry("mail.no_progress".into()));
        assert_eq!(body(&m, ADD)["outcome"], "partial");
        let k = body(&m, KF);
        assert_eq!((k["type"].as_str(), k["final"].as_bool()), (Some("mail:TnefOrder"), Some(false)));
        assert!(k["message"].as_str().unwrap().starts_with("mail.no_progress: "), "{k}");
        assert_eq!((at.since(&m, ADD), at.since(&m, KF)), (1, 1), "the report once, no fail op");
        // nothing readable: final, nothing reported to the module
        answers(&tnef[..40], false);
        m.answer(KF, 200, &kernel_answer(true), false);
        let at = Mark::of(&m);
        assert_eq!(run(), Outcome::Failed("tnef.broken".into()));
        assert_eq!(body(&m, KF)["final"], true);
        let msg = body(&m, KF)["message"].as_str().unwrap_or_default().to_string();
        assert!(msg.starts_with("tnef.broken: ") && !msg.starts_with("tnef.broken: tnef.broken"), "the id once: {msg}");
        assert_eq!((at.since(&m, ADD), at.since(&m, KF)), (0, 1));
        // a changed attachment: not final
        answers(&tnef, true);
        m.answer(ADD, 409, r#"{"error_id": "mail.content_changed"}"#, false);
        let at = Mark::of(&m);
        assert_eq!(run(), Outcome::Retry("mail.content_changed".into()));
        assert_eq!((body(&m, KF)["final"].as_bool(), at.since(&m, KF)), (Some(false), 1));
        let _ = std::fs::remove_dir_all(&work);
    }
}

#[cfg(test)]
mod upload_name_tests {
    use super::upload_name;

    #[test]
    fn an_entry_in_a_folder_uploads_under_its_last_segment() {
        assert_eq!(upload_name("a/b.txt"), "b.txt");
        assert_eq!(upload_name("dir/inner.tar.gz"), "inner.tar.gz");
        assert_eq!(upload_name("win\\path\\c.csv"), "c.csv");
        assert_eq!(upload_name("plain.txt"), "plain.txt");
        assert_eq!(upload_name("trailing/"), "trailing");
        assert_eq!(upload_name("/"), "part");
        assert_eq!(upload_name(""), "part");
        let long = format!("x/{}", "ä".repeat(200));
        let n = upload_name(&long);
        assert!(n.len() <= 255 && n.chars().all(|c| c == 'ä'), "{}", n.len());
    }

    #[test]
    fn the_gone_streak_counts_different_items_and_starts_again_on_a_reset() {
        let g = crate::job::GoneStreak::default();
        for _ in 0..100 {
            assert!(!g.seen("same"));
        }
        for i in 1..crate::job::MAX_GONE_IN_A_ROW - 1 {
            assert!(!g.seen(&format!("i{i}")));
        }
        assert!(g.seen("last"));
        g.reset();
        assert!(!g.seen("last"));
    }

    #[test]
    fn a_refresh_that_failed_passing_is_tried_again_soon() {
        use crate::job::Keeper;
        use std::time::Duration;
        let m = crate::job::test_mock();
        let mut c = i3cm_token::Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        // the first refresh fails (with the client's own repeats), the next one is through
        for _ in 0..i3cm_core_client::RETRIES {
            m.queue("POST /v1/locks/lk/refresh", 503, r#"{"error_id":"server.busy"}"#);
        }
        m.answer("POST /v1/locks/lk/refresh", 200, "{}", false);
        let k = Keeper::start_with(c, "lk".into(), 2, Duration::from_millis(100));
        // the cadence is 1 s: the first refresh at 1 s fails, the retry at
        // about 1.1 s is through; the next comes only at about 2.1 s
        std::thread::sleep(Duration::from_millis(1600));
        let n = m.log().iter().filter(|l| l.starts_with("POST /v1/locks/lk/refresh")).count();
        assert_eq!(n, i3cm_core_client::RETRIES as usize + 1, "retried soon, then the normal cadence");
        assert!(!k.lost());
        drop(k);
    }
}
