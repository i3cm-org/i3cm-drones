//! The order contract of the `smtp` executor (`--send-contract order`,
//! setting `sendContract`): a mail is sent as an order on it, the module
//! keeps the attempts in a send log, the kernel counts the failed ones.
//!
//! Per locked order, all under the drone's lock:
//! * input op (`mail:sendJob {id}`) → `{attempt, eml, messageId, rcpt,
//!   mailbox: {id, smtpServer, smtpSecurity, account, secretRef, sendFrom,
//!   rate}, sentCopy: {wanted, folder}, resendIfUnclear, sendRate,
//!   started?}`, or `{send: false}` (the module closed the order itself, or
//!   an earlier attempt waits for a person as unclear);
//! * begin op (`mail:beginAttempt {id, attempt}`) before the SMTP dialogue;
//! * record op (`mail:recordAttempt {id, attempt, result, serverAnswer?,
//!   errorId?, message?, final?, sentCopy?, at?}`) with `sent`, `retry`,
//!   `failed` (with `final`), `unclear` or `not_sent` (no connection or a
//!   refused login after the begin op);
//! * after `retry` the kernel's `fail` on the processing type
//!   (`--fail-type`), which counts and lets the order wait; after `failed`
//!   with `final` none, unless the module only recorded it.
//!
//! A fault of the mailbox's setup (`setup.config`, `setup.secret`,
//! `setup.connect`, `setup.login`) concerns its lane, not the mail: nothing is reported, the
//! lock goes, and the lane pauses (10 minutes, doubled on each fault in a
//! row up to 2 hours) with a WARNING line naming the reason and the next try.
//!
//! Exactly once: the journal of the SMTP sender (per job, keyed by the
//! Message-ID) notes `begun` before the begin op, `taken` before the SMTP
//! dialogue, then `accepted` (with the server's time), `retry` or `failed`
//! with the attempt's number; without a note of `begun` or `taken` nothing
//! is sent. An order whose job names `started` (an attempt begun and never
//! reported) is reported from the journal when it tells what became of
//! that attempt, sent again under the same number when it never reached a
//! server, and reported `unclear` otherwise. A mail the journal knows as
//! accepted is never sent again: it is reported `sent`.

use crate::job::{infra_or_fail, is_stop, log_warnings, report_failure, report_to_kernel, say, split_op, Fail, Outcome, Smtp, Step, DENIED, PASSING};
use crate::skip::Reason;
use crate::smtp::{Entry, Mailbox, Sent, SmtpSender};
use i3cm_core_client::{idempotency_key, Error, Granted};
use crate::held::HeldExt;
use i3cm_token::Client;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The operations of the order contract besides the input op (`sendJob`)
/// and the done op (`recordAttempt`) of the job's configuration, and the
/// lanes paused for a fault of their setup.
#[derive(Debug, Default)]
pub struct Ops {
    /// `mail:beginAttempt`.
    pub begin_op: String,
    pub(crate) pauses: Pauses,
}

impl Ops {
    pub fn new(begin_op: impl Into<String>) -> Ops {
        Ops { begin_op: begin_op.into(), pauses: Pauses::default() }
    }
}

/// Which contract the `smtp` executor speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Contract {
    /// `sendJob` → `sent` (the done op with a status), the module counts.
    #[default]
    Mail,
    /// The order contract.
    Order,
}

impl Contract {
    pub fn parse(s: &str) -> Option<Contract> {
        match s {
            "mail" => Some(Contract::Mail),
            "order" => Some(Contract::Order),
            _ => None,
        }
    }
}

/// The module paused the mail's campaign: release, report nothing.
pub const CAMPAIGN_PAUSED: &str = "mail.campaign_paused";
/// The module cancelled the mail's campaign: release, drop it.
pub const CAMPAIGN_CANCELLED: &str = "mail.campaign_cancelled";
/// The mailbox no longer sends: release.
pub const MAILBOX_RETIRED: &str = "mail.mailbox_retired";
/// The mail carries no order (taken back, or reported already).
pub const NOT_WAITING: &str = "mail.not_waiting";
/// A report under another number than the one the order waits for.
pub const STALE: &str = "mail.stale_attempt";

/// Rounds of `sendJob` for one lock: after a stale number it is asked again.
const ROUNDS: u32 = 3;
/// The server's answer and messages in a report, at most (bytes, as the
/// module keeps them).
const MAX_TEXT: usize = 1000;
/// The first pause of a lane, and the longest.
const PAUSE_FIRST: u64 = 600;
const PAUSE_MAX: u64 = 7200;

/// Lanes (mailboxes) paused for a fault of their setup: until when, the
/// faults in a row, the reason.
#[derive(Debug, Default)]
pub(crate) struct Pauses(Mutex<HashMap<String, (Instant, u32, String)>>);

impl Pauses {
    /// Pauses the lane; the pause doubles with each fault in a row.
    fn pause(&self, lane: &str, why: &str) -> Duration {
        let mut m = self.0.lock().unwrap();
        let n = m.get(lane).map_or(0, |(_, n, _)| *n) + 1;
        let d = Duration::from_secs((PAUSE_FIRST << (n - 1).min(4)).min(PAUSE_MAX));
        m.insert(lane.to_string(), (Instant::now() + d, n, why.to_string()));
        say(format!("lane: WARNING: mailbox {lane} paused: {why}; next try at {} (in {} minutes); nothing reported to the kernel, its mails wait", crate::utc_in(d), d.as_secs() / 60));
        d
    }

    /// The time left of a lane's pause, if it is paused.
    fn left(&self, lane: &str) -> Option<Duration> {
        self.0.lock().unwrap().get(lane).map(|(t, _, _)| t.saturating_duration_since(Instant::now())).filter(|d| !d.is_zero())
    }

    /// A mail of the lane went out: the faults in a row end.
    fn clear(&self, lane: &str) {
        if self.0.lock().unwrap().remove(lane).is_some() {
            say(format!("lane: mailbox {lane} sends again"));
        }
    }
}

/// What comes after one step.
enum Next {
    /// The job ended so (the lock is released, or goes with the outcome).
    Over(Outcome),
    /// The number was stale: ask `sendJob` again.
    Again(String),
}

fn key(job: &Granted, op: &str, n: impl std::fmt::Display) -> String {
    idempotency_key(&["send", &job.object, &job.lock, op, &n.to_string()])
}

/// At most `max` bytes of one line, cut at a character boundary.
fn cut(s: &str, max: usize) -> String {
    let s: String = i3cm_tickets::redact(s).chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    let mut end = s.len().min(max);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

fn release(client: &Client, job: &Granted) {
    let _ = client.release_lock_held(&job.lock);
}

/// The module says the order is closed (or closed it itself): nothing to
/// report; the lock goes, the journal entry too, the job rests.
fn closed(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, why: &str) -> Outcome {
    release(client, job);
    sender.forget(&job.object);
    cfg.skip.add(&job.object, Reason::Closed);
    say(format!("job: {} {why}; nothing reported", job.object));
    Outcome::Done
}

/// A fault of the lane's setup: nothing reported, the lock goes, the lane
/// pauses, the job rests as long.
fn setup_fault(client: &Client, cfg: &crate::job::JobConfig, ops: &Ops, job: &Granted, lane: &str, id: &str, d: &str) -> Outcome {
    release(client, job);
    let rest = ops.pauses.pause(lane, &format!("{id}: {}", cut(d, 300)));
    cfg.skip.add_for(&job.object, Reason::LanePaused, rest.as_secs());
    Outcome::Skipped(id.into())
}

/// The journal could not note the attempt: nothing sent, the lock goes,
/// the order rests.
fn not_noted(client: &Client, cfg: &crate::job::JobConfig, job: &Granted, d: &str) -> Outcome {
    release(client, job);
    cfg.skip.add(&job.object, Reason::Unavailable);
    say(format!("job: WARNING: {}: the journal cannot note the send ({d}); not sent, it rests", job.object));
    Outcome::Infra(format!("journal: {d}"))
}

fn warn_unnoted(job: &Granted, r: Result<(), String>) {
    if let Err(d) = r {
        say(format!("job: WARNING: {}: {d}", job.object));
    }
}

/// `sendJob` for a locked order: the job, or how the lock ended.
/// `round` keeps the keys of a second ask apart.
pub(crate) fn send_job(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, round: u32) -> Result<Value, Outcome> {
    let (m, op) = split_op(&cfg.input_op);
    match client.module_op_held(m, op, &json!({"id": job.object}), &key(job, "job", round), Some((&job.lock, false))) {
        Ok(r) if r.body["send"] == Value::Bool(false) => {
            log_warnings(&job.object, &cfg.input_op, &r.body);
            // The module closed the order (`state: "sent"`) or, from mail
            // 0.22.3 on, marked an earlier attempt unclear and the order waits
            // for a person (`state: "unclear"`). Either way a send the journal
            // knows as accepted is reported first, as for `mail.not_waiting`.
            let state = r.body["state"].as_str().map_or_else(|| "state not named".to_string(), |s| format!("state {s}"));
            Err(not_waiting(client, cfg, sender, job, &format!("{}: send false ({state})", cfg.input_op)))
        }
        Ok(r) => Ok(r.body),
        Err(e) => {
            let id = e.error_id().to_string();
            match id.as_str() {
                CAMPAIGN_PAUSED | CAMPAIGN_CANCELLED | MAILBOX_RETIRED => {
                    release(client, job);
                    cfg.skip.add(&job.object, Reason::Closed);
                    say(format!("job: {} {}: {id}; released, nothing reported", job.object, cfg.input_op));
                    Err(Outcome::Skipped(id))
                }
                NOT_WAITING => Err(not_waiting(client, cfg, sender, job, &format!("{}: {id}", cfg.input_op))),
                _ => {
                    let (fin, attempt) = match &e {
                        Error::Refused { params, .. } => (params["final"] == Value::Bool(true), params["attempt"].as_i64().filter(|n| *n >= 1)),
                        _ => (false, None),
                    };
                    match infra_or_fail(e, &cfg.input_op) {
                        // a final refusal naming the attempt: failed for good, nothing begun
                        Step::Fail(f) if fin && attempt.is_some() => Err(match report_failed(client, cfg, sender, job, attempt.unwrap_or(1), &f.error_id, &f.description, false) {
                            Next::Over(o) => o,
                            Next::Again(why) => {
                                release(client, job);
                                Outcome::Infra(why)
                            }
                        }),
                        // any other refusal of the mail: nothing reported, it rests
                        Step::Fail(f) => {
                            release(client, job);
                            cfg.skip.add(&job.object, Reason::Unavailable);
                            say(format!("job: {} {}: {}; released, nothing reported, it rests", job.object, cfg.input_op, cut(&format!("{}: {}", f.error_id, f.description), 300)));
                            Err(Outcome::Skipped(f.error_id))
                        }
                        s => Err(report_failure(client, cfg, &Smtp(sender), job, s)),
                    }
                }
            }
        }
    }
}

/// The order is gone. A mail the journal knows as sent is reported sent
/// under the journal's number first (the module takes it while the order
/// waits for a person, or answers as for a report before); the entry goes
/// only when the module took it or still says the mail carries no order.
fn not_waiting(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, why: &str) -> Outcome {
    let Some(e) = sender.noted(&job.object).filter(|e| e.state == "accepted" && e.attempt.is_some()) else {
        return closed(client, cfg, sender, job, why);
    };
    let attempt = e.attempt.unwrap_or(1);
    say(format!("job: {} {why}; the journal says attempt {attempt} went out: reported sent", job.object));
    let mut body = json!({"id": job.object, "attempt": attempt, "result": "sent", "serverAnswer": cut(&e.response, MAX_TEXT), "at": e.at.clone().unwrap_or_else(crate::smtp::now_rfc3339)});
    body["sentCopy"] = json!(match e.copy.as_deref() {
        Some("trying") | None => "failed",
        Some(c) => c,
    });
    match record(client, cfg, sender, job, &body, true) {
        Ok(_) => {
            sender.forget(&job.object);
            Outcome::Done
        }
        Err(Next::Over(o)) => o,
        Err(Next::Again(w)) => {
            release(client, job);
            cfg.skip.add(&job.object, Reason::Unavailable);
            if w.contains(STALE) {
                say(format!("job: WARNING: {}: the server accepted the mail under attempt {attempt} (journal), but the module holds another attempt; not reported, the journal keeps it", job.object));
            }
            Outcome::Infra(format!("{w}; the journal keeps the attempt"))
        }
    }
}

/// The lane of a job: its mailbox's id (the order contract names an
/// object, the earlier one the id).
pub(crate) fn lane_of(input: &Value) -> String {
    input["mailbox"].as_str().or(input["mailbox"]["id"].as_str()).unwrap_or("").to_string()
}

/// Works on a locked order whose job `sendJob` gave; asks again after a
/// stale number, at most [`ROUNDS`] times.
pub(crate) fn run(client: &Client, cfg: &crate::job::JobConfig, ops: &Ops, sender: &SmtpSender, job: &Granted, first: Value) -> Outcome {
    let mut input = first;
    for round in 1..=ROUNDS {
        match one(client, cfg, ops, sender, job, &input) {
            Next::Over(o) => return o,
            Next::Again(why) => {
                say(format!("job: {} {why}; asking {} again", job.object, cfg.input_op));
                if round == ROUNDS {
                    break;
                }
                input = match send_job(client, cfg, sender, job, round) {
                    Ok(v) => v,
                    Err(o) => return o,
                };
            }
        }
    }
    release(client, job);
    cfg.skip.add(&job.object, Reason::Unavailable);
    Outcome::Infra(format!("{STALE} {ROUNDS} times in a row; it rests"))
}

/// What the order's job asks for.
struct Job {
    attempt: i64,
    eml: Vec<u8>,
    message_id: String,
    rcpt: Vec<String>,
    /// The mailbox, or the fault of its setup (`setup.config`).
    mailbox: Result<Mailbox, String>,
    copy: SentCopy,
    started: Option<i64>,
    resend_if_unclear: bool,
}

/// What the copy in the sent folder needs.
struct SentCopy {
    wanted: bool,
    folder: Option<String>,
    mailbox_id: String,
    /// The mail, when the job could be read.
    eml: Option<Vec<u8>>,
}

impl SentCopy {
    fn of(input: &Value, eml: Option<Vec<u8>>) -> SentCopy {
        SentCopy { wanted: input["sentCopy"]["wanted"] == Value::Bool(true), folder: input["sentCopy"]["folder"].as_str().map(String::from), mailbox_id: lane_of(input), eml }
    }
}

/// Why a job cannot be sent.
enum Unfit {
    /// The module does not speak the order contract: the drone stops.
    Stop(String),
    /// The mail cannot go: failed for good (`errorId`, reason).
    Mail(i64, String, String),
}

/// The attempt the job names as begun and never reported (`started`).
fn started_of(input: &Value, attempt: i64) -> Option<i64> {
    match &input["started"] {
        Value::Object(s) => Some(s.get("attempt").and_then(Value::as_i64).unwrap_or(attempt)),
        _ => None,
    }
}

/// The mailbox of the job, or the fault of its setup.
fn mailbox_of(input: &Value, sender: &SmtpSender) -> Result<Mailbox, String> {
    let mut mailbox = Mailbox::from_job(&input["mailbox"])?;
    if mailbox.security == crate::smtp::Security::None && !sender.plain_allowed(&mailbox.host) {
        return Err(format!("plain SMTP to {} is not allowed (only --smtp-plain-hosts)", mailbox.host));
    }
    if mailbox.from.parse::<lettre::Address>().is_err() {
        return Err(format!("mailbox {}: the sender {:?} is no address", mailbox.id, mailbox.from));
    }
    if let Some(r) = crate::smtp::rate(&input["sendRate"]) {
        mailbox.rate = Some(r);
    }
    Ok(mailbox)
}

/// Reads the job.
fn read(input: &Value, sender: &SmtpSender) -> Result<Job, Unfit> {
    let Some(attempt) = input["attempt"].as_i64().filter(|n| *n >= 1) else {
        return Err(Unfit::Stop("the send job names no attempt or no mailbox object: the module does not speak the order contract (set sendContract to mail, or update the module)".into()));
    };
    if !input["mailbox"].is_object() {
        return Err(Unfit::Stop("the send job names no mailbox object: the module does not speak the order contract (set sendContract to mail, or update the module)".into()));
    }
    use base64::Engine;
    let bad = |id: &str, d: &str| Err(Unfit::Mail(attempt, id.into(), d.into()));
    let Some(eml) = input["eml"].as_str().and_then(|e| base64::engine::general_purpose::STANDARD.decode(e).ok()) else {
        return bad("send.bad_job", "no eml (base64) in the job");
    };
    let rcpt: Vec<String> = input["rcpt"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    let message_id = input["messageId"].as_str().filter(|m| !m.is_empty()).map(String::from).or_else(|| crate::smtp::header(&eml, "message-id")).unwrap_or_default();
    if rcpt.is_empty() || message_id.is_empty() {
        return bad("send.bad_job", "the job needs rcpt and a Message-ID");
    }
    if rcpt.iter().any(|r| r.parse::<lettre::Address>().is_err()) {
        return bad("send.bad_recipient", "a recipient is no address");
    }
    if crate::smtp::header(&eml, "bcc").is_some() {
        return bad("send.bcc_header", "the mail carries a Bcc header; Bcc belongs into the envelope only");
    }
    Ok(Job {
        attempt,
        message_id,
        rcpt,
        mailbox: mailbox_of(input, sender),
        copy: SentCopy::of(input, Some(eml.clone())),
        eml,
        started: started_of(input, attempt),
        resend_if_unclear: input["resendIfUnclear"] == Value::Bool(true),
    })
}

/// A job that cannot be sent: a mail the journal knows as sent is reported
/// sent; an attempt begun elsewhere that no journal entry here settles is
/// reported unclear first (it may have gone out); then failed for good.
#[allow(clippy::too_many_arguments)]
fn unfit(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, input: &Value, attempt: i64, id: &str, d: &str) -> Next {
    let noted = sender.noted(&job.object);
    let mid = input["messageId"].as_str().filter(|m| !m.is_empty());
    let started = started_of(input, attempt);
    if let Some(e) = noted.clone().filter(|e| e.state == "accepted" && (mid == Some(e.message_id.as_str()) || (e.attempt.is_some() && e.attempt == started))) {
        say(format!("job: {} the job cannot be read ({id}), but the journal says the server took the mail: reported sent", job.object));
        return report_sent(client, cfg, sender, job, attempt, e, SentCopy::of(input, None));
    }
    let mut attempt = attempt;
    if let Some(s) = started {
        let here = noted.as_ref().filter(|e| e.attempt == Some(s)).map(|e| e.state.clone());
        if here.as_deref() != Some("begun") {
            match report_unclear(client, cfg, sender, job, attempt, s, here.as_deref(), input["resendIfUnclear"] == Value::Bool(true)) {
                Ok(n) => attempt = n,
                Err(next) => return next,
            }
        }
    }
    report_failed(client, cfg, sender, job, attempt, id, d, false)
}

/// Sends of one order under one lock, at most: the first and the one the
/// module allows after `unclear`.
const SENDS: u32 = 2;

/// One round on the job `sendJob` gave.
fn one(client: &Client, cfg: &crate::job::JobConfig, ops: &Ops, sender: &SmtpSender, job: &Granted, input: &Value) -> Next {
    let lane = lane_of(input);
    let j = match read(input, sender) {
        Ok(j) => j,
        Err(Unfit::Stop(m)) => {
            release(client, job);
            return Next::Over(Outcome::Stop(m));
        }
        Err(Unfit::Mail(attempt, id, d)) => return unfit(client, cfg, sender, job, input, attempt, &id, &d),
    };
    let mut attempt = j.attempt;
    let noted = sender.noted(&job.object).filter(|e| e.message_id == j.message_id);
    // What the journal tells needs no server: reported before the lane's
    // pause and its setup are looked at. Sent already (a report that was
    // lost or refused as stale): never again.
    if let Some(e) = noted.clone().filter(|e| e.state == "accepted") {
        say(format!("job: {} the journal says the server took {} already; reported sent, not sent again", job.object, j.message_id));
        return report_sent(client, cfg, sender, job, attempt, e, j.copy);
    }
    let ours = j.started.and_then(|s| noted.as_ref().filter(|e| e.attempt == Some(s)));
    match ours.map(|e| (e.state.as_str(), e.response.clone(), e.error_id.clone())) {
        Some(("retry", d, _)) => return report_retry(client, cfg, sender, job, attempt, "send.transient", &d),
        // refused by the server, or found unsendable by the drone itself
        Some(("failed", d, Some(id))) => return report_failed(client, cfg, sender, job, attempt, &id, &d, false),
        Some(("failed", d, None)) => return report_failed(client, cfg, sender, job, attempt, "send.rejected", &d, true),
        _ => {}
    }
    if let Some(left) = ops.pauses.left(&lane) {
        release(client, job);
        cfg.skip.add_for(&job.object, Reason::LanePaused, left.as_secs().max(1));
        return Next::Over(Outcome::Skipped(format!("mailbox {lane} paused")));
    }
    let mailbox = match &j.mailbox {
        Ok(m) => m,
        Err(d) => return Next::Over(setup_fault(client, cfg, ops, job, &lane, "setup.config", d)),
    };
    if let Some(s) = j.started {
        if ours.is_some_and(|e| e.state == "begun") {
            // noted, but no server was asked: sent under the same number
            say(format!("job: {} attempt {s} was begun here and never reached a server; sent under the same number", job.object));
        } else {
            match report_unclear(client, cfg, sender, job, attempt, s, ours.map(|e| e.state.as_str()), j.resend_if_unclear) {
                Ok(n) => attempt = n,
                Err(next) => return next,
            }
        }
    }
    // The password, before anything is begun.
    if let Err(d) = sender.password(&mailbox.credential_ref, &mailbox.host) {
        return Next::Over(setup_fault(client, cfg, ops, job, &lane, "setup.secret", &d));
    }
    for _ in 0..SENDS {
        // From here the lock is left to expire if the drone ends (a stop must
        // not free the order while the dialogue runs); while stopping nothing
        // is begun and the job goes back.
        if !crate::held::global().begin_effect(&job.lock) {
            release(client, job);
            return Next::Over(Outcome::Infra(format!("{}: {}; not sent", job.object, crate::held::STOPS)));
        }
        // Without the note nothing is begun: a later holder would take an
        // attempt it cannot tell for one that never reached a server.
        let begun = Entry { message_id: j.message_id.clone(), state: "begun".into(), attempt: Some(attempt), ..Default::default() };
        if let Err(d) = sender.note(&job.object, &begun) {
            return Next::Over(not_noted(client, cfg, job, &d));
        }
        if let Err(next) = begin(client, cfg, ops, sender, job, attempt) {
            // a stale attempt: no dialogue ran, the lock is an ordinary one again
            if matches!(next, Next::Again(_)) {
                crate::held::global().end_effect(client, &job.lock, cfg.ttl);
            }
            return next;
        }
        let noted = |state: &str, response: &str| warn_unnoted(job, sender.note(&job.object, &Entry { message_id: j.message_id.clone(), state: state.into(), response: cut(response, MAX_TEXT), attempt: Some(attempt), ..Default::default() }));
        match sender.send_attempt(&job.object, mailbox, &j.rcpt, &j.eml, &j.message_id, Some(attempt)) {
            Sent::Accepted(r) => {
                // only a mail sent ends the lane's faults in a row
                ops.pauses.clear(&lane);
                // The entry the sender wrote (with the server's time), or,
                // when it could not write it, what this process knows.
                let e = sender.noted(&job.object).filter(|e| e.state == "accepted" && e.message_id == j.message_id).unwrap_or_else(|| Entry { message_id: j.message_id.clone(), state: "accepted".into(), response: r, attempt: Some(attempt), copy: None, at: Some(crate::smtp::now_rfc3339()), error_id: None });
                return report_sent(client, cfg, sender, job, attempt, e, j.copy);
            }
            Sent::Journal(d) => return Next::Over(not_noted(client, cfg, job, &d)),
            Sent::Transient(d) => {
                noted("retry", &d);
                return report_retry(client, cfg, sender, job, attempt, "send.transient", &d);
            }
            Sent::Login(d) => return Next::Over(not_sent(client, cfg, ops, sender, job, &lane, attempt, &begun, "setup.login", &d)),
            Sent::Connect(d) => return Next::Over(not_sent(client, cfg, ops, sender, job, &lane, attempt, &begun, "setup.connect", &d)),
            // the password went meanwhile (it was there before the begin op)
            Sent::Secret(d) => return Next::Over(not_sent(client, cfg, ops, sender, job, &lane, attempt, &begun, "setup.secret", &d)),
            Sent::Unsendable(id, d) => {
                // noted first: a lost report is reported again, not unclear
                warn_unnoted(job, sender.note(&job.object, &Entry { message_id: j.message_id.clone(), state: "failed".into(), response: cut(&d, MAX_TEXT), attempt: Some(attempt), error_id: Some(id.into()), ..Default::default() }));
                return report_failed(client, cfg, sender, job, attempt, id, &d, false);
            }
            Sent::Permanent(d) => {
                noted("failed", &d);
                return report_failed(client, cfg, sender, job, attempt, "send.rejected", &d, true);
            }
            Sent::Unclear(d) => {
                say(format!("job: {} attempt {attempt}: the connection broke after the message without an answer ({}); reported unclear", job.object, cut(&d, 300)));
                let body = json!({"id": job.object, "attempt": attempt, "result": "unclear", "errorId": "send.unclear", "serverAnswer": cut(&d, MAX_TEXT),
                    "message": "the connection broke after the message without an answer from the server; whether it took the mail is not known"});
                match unclear(client, cfg, sender, job, &body, attempt) {
                    Ok(n) => attempt = n,
                    Err(next) => return next,
                }
            }
        }
    }
    // the module asked for more sends than it allows: none without a person
    release(client, job);
    cfg.skip.add(&job.object, Reason::Unavailable);
    say(format!("job: WARNING: {} the module answered resend again after {SENDS} sends under one lock; not sent again, it rests", job.object));
    Next::Over(Outcome::Infra(format!("resend asked again after {SENDS} sends; it rests")))
}

/// No usable connection, or the server refused the login, after the begin
/// op: `not_sent` with `setup.connect` or `setup.login` takes the begun
/// attempt back (no count, the order keeps
/// waiting); the lane pauses. A module that does not know `not_sent` gets
/// nothing: the journal notes the attempt begun again, so this drone sends
/// it under the same number after the pause.
#[allow(clippy::too_many_arguments)]
fn not_sent(client: &Client, cfg: &crate::job::JobConfig, ops: &Ops, sender: &SmtpSender, job: &Granted, lane: &str, attempt: i64, begun: &Entry, id: &str, d: &str) -> Outcome {
    let (m, op) = split_op(&cfg.done_op);
    let body = json!({"id": job.object, "attempt": attempt, "result": "not_sent", "errorId": id, "serverAnswer": cut(d, MAX_TEXT)});
    match client.module_op_held(m, op, &body, &key(job, "record-not_sent", attempt), Some((&job.lock, false))) {
        Ok(r) => {
            log_warnings(&job.object, &cfg.done_op, &r.body);
            sender.forget(&job.object);
        }
        Err(e) if e.error_id() == NOT_WAITING => {
            sender.forget(&job.object);
            say(format!("job: {} {} not_sent: {NOT_WAITING}", job.object, cfg.done_op));
        }
        Err(e) => {
            // not taken, or not known whether: begun again, so this drone
            // sends under the same number should the module keep it
            say(format!("job: {} {} not_sent: {}; the attempt stays begun", job.object, cfg.done_op, cut(&e.to_string(), 300)));
            warn_unnoted(job, sender.note(&job.object, begun));
            let m = i3cm_tickets::redact(&format!("{} not_sent: {e}", cfg.done_op));
            match &e {
                // a protected room (400 or 403): the journal keeps the
                // attempt; reported again after a growing rest
                e if e.error_id() == crate::job::PROTECTED => {
                    release(client, job);
                    crate::job::rest_protected(&cfg.skip, &job.object, &format!("{} not_sent", cfg.done_op));
                    return Outcome::Infra(crate::job::protected_line(&format!("{} not_sent", cfg.done_op), e));
                }
                e if is_stop(e) => {
                    release(client, job);
                    return Outcome::Stop(m);
                }
                Error::Auth { .. } => {
                    release(client, job);
                    return Outcome::Infra(format!("{DENIED}{m}"));
                }
                // a module that does not know not_sent (mail.bad_params):
                // the earlier handling, the lane pauses
                Error::Refused { .. } => {}
                _ => {
                    release(client, job);
                    cfg.skip.add(&job.object, Reason::Unavailable);
                    return Outcome::Infra(m);
                }
            }
        }
    }
    setup_fault(client, cfg, ops, job, lane, id, d)
}

/// The begin op; `Err` ends the round.
fn begin(client: &Client, cfg: &crate::job::JobConfig, ops: &Ops, sender: &SmtpSender, job: &Granted, attempt: i64) -> Result<(), Next> {
    let (m, op) = split_op(&ops.begin_op);
    match client.module_op_held(m, op, &json!({"id": job.object, "attempt": attempt}), &key(job, "begin", attempt), Some((&job.lock, false))) {
        Ok(r) => {
            log_warnings(&job.object, &ops.begin_op, &r.body);
            Ok(())
        }
        Err(e) if e.error_id() == STALE => Err(Next::Again(format!("{}: {STALE} for attempt {attempt}", ops.begin_op))),
        Err(e) if e.error_id() == NOT_WAITING => Err(Next::Over(closed(client, cfg, sender, job, &format!("{}: {NOT_WAITING}", ops.begin_op)))),
        Err(e) => Err(Next::Over(report_failure(client, cfg, &Smtp(sender), job, infra_or_fail(e, &ops.begin_op)))),
    }
}

/// The record op. A refusal other than a stale number or a closed order
/// releases the lock and keeps the journal: what was sent is reported again
/// next time, never sent again.
fn record(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, body: &Value, release_lock: bool) -> Result<Value, Next> {
    let (m, op) = split_op(&cfg.done_op);
    let attempt = body["attempt"].as_i64().unwrap_or(0);
    let result = body["result"].as_str().unwrap_or("");
    match client.module_op_held(m, op, body, &key(job, &format!("record-{result}"), attempt), Some((&job.lock, release_lock))) {
        Ok(r) => {
            log_warnings(&job.object, &cfg.done_op, &r.body);
            crate::job::protected_over(&job.object);
            if r.body["repeated"] == Value::Bool(true) {
                say(format!("job: {} {} {result} of attempt {attempt}: repeated (recorded before)", job.object, cfg.done_op));
            }
            Ok(r.body)
        }
        Err(e) if e.error_id() == STALE => Err(Next::Again(format!("{}: {STALE} for attempt {attempt}", cfg.done_op))),
        Err(e) if e.error_id() == NOT_WAITING => {
            if result == "sent" {
                say(format!("job: WARNING: {} {} sent of attempt {attempt}: {NOT_WAITING}; the mail went out, but the module keeps no order for it", job.object, cfg.done_op));
            }
            Err(Next::Over(closed(client, cfg, sender, job, &format!("{} {result}: {NOT_WAITING}", cfg.done_op))))
        }
        Err(e) => {
            release(client, job);
            let m = i3cm_tickets::redact(&format!("{} {result}: {e}", cfg.done_op));
            Err(Next::Over(match &e {
                // a protected room (400 up to kernel 0.13.0-beta.6, 403
                // from beta.7): the journal keeps the attempt, the same
                // report goes again after a growing rest; nothing is sent
                // again, no `fail`. The lock is released above (a released
                // lock is not counted by the kernel).
                e if e.error_id() == crate::job::PROTECTED => {
                    let what = format!("{} {result} of attempt {attempt}", cfg.done_op);
                    crate::job::rest_protected(&cfg.skip, &job.object, &what);
                    Outcome::Infra(crate::job::protected_line(&what, e))
                }
                e if is_stop(e) => Outcome::Stop(m),
                Error::Auth { .. } => Outcome::Infra(format!("{DENIED}{m}")),
                Error::Refused { error_id, .. } if !PASSING.contains(&error_id.as_str()) => {
                    cfg.skip.add(&job.object, Reason::Unavailable);
                    say(format!("job: {} {m}; it rests, the journal keeps the attempt", job.object));
                    Outcome::Infra(m)
                }
                _ => Outcome::Infra(m),
            }))
        }
    }
}

/// Reports `unclear`: the new number when the module asks to send again,
/// else the round ends (the order waits for a person).
fn unclear(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, body: &Value, attempt: i64) -> Result<i64, Next> {
    let a = record(client, cfg, sender, job, body, false)?;
    match a["attempt"].as_i64().filter(|n| *n > attempt) {
        Some(n) if a["resend"] == Value::Bool(true) => Ok(n),
        _ => {
            release(client, job);
            sender.forget(&job.object);
            Err(Next::Over(Outcome::Skipped("send unclear: the order waits for a person".into())))
        }
    }
}

/// `unclear` for an attempt begun elsewhere.
/// `here` is the state this drone's journal notes for that attempt, if any
/// (`taken`: the send began here and no answer of the server was noted).
#[allow(clippy::too_many_arguments)]
fn report_unclear(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, attempt: i64, started: i64, here: Option<&str>, resend_if_unclear: bool) -> Result<i64, Next> {
    let journal = match here {
        None => "this drone's journal has no entry for it".to_string(),
        Some(state) => format!("this drone's journal notes it {state:?}, without an answer of the server"),
    };
    say(format!("job: {} attempt {started} was begun and never reported, and {journal}: reported unclear (resendIfUnclear {resend_if_unclear})", job.object));
    let body = json!({"id": job.object, "attempt": attempt, "result": "unclear", "errorId": "send.unclear",
        "message": format!("attempt {started} was begun and never reported; {journal}")});
    unclear(client, cfg, sender, job, &body, attempt)
}

/// `sent`, with the copy into the sent folder first (once: the journal
/// keeps its outcome; a copy begun and never finished is not tried again).
fn report_sent(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, attempt: i64, noted: Entry, c: SentCopy) -> Next {
    let at = noted.at.clone().unwrap_or_else(crate::smtp::now_rfc3339);
    let mut body = json!({"id": job.object, "attempt": attempt, "result": "sent", "serverAnswer": cut(&noted.response, MAX_TEXT), "at": at});
    let accepted = |copy: &str| Entry { copy: Some(copy.into()), ..noted.clone() };
    let copy = match (noted.copy.clone(), c.eml) {
        (Some(c), _) if c == "trying" => {
            say(format!("job: {} a copy was being appended when the drone stopped; not appended again", job.object));
            body["message"] = json!("copy to the sent folder failed: the drone stopped while it appended the copy; not appended again");
            "failed".to_string()
        }
        (Some(c), _) => c,
        (None, _) if !c.wanted => {
            // noted, so that a late report from the journal says the same
            warn_unnoted(job, sender.note(&job.object, &accepted("skipped")));
            "skipped".to_string()
        }
        (None, None) => {
            body["message"] = json!("copy to the sent folder failed: the job could not be read");
            "failed".to_string()
        }
        (None, Some(eml)) => {
            warn_unnoted(job, sender.note(&job.object, &accepted("trying")));
            let (state, why) = match crate::sentcopy::access_of(client, sender, &c.mailbox_id).and_then(|a| crate::sentcopy::append(sender, &a, c.folder.as_deref(), &eml).map_err(crate::sentcopy::NoCopy::Failed)) {
                Ok(folder) => {
                    say(format!("job: {} copy appended to {folder}", job.object));
                    ("ok", None)
                }
                Err(crate::sentcopy::NoCopy::NotImap(d)) => ("skipped", Some(d)),
                Err(crate::sentcopy::NoCopy::Failed(d)) => ("failed", Some(d)),
            };
            if let Some(d) = &why {
                say(format!("job: {} no copy in the sent folder ({state}): {}", job.object, cut(d, 300)));
                body["message"] = json!(cut(&format!("copy to the sent folder {state}: {d}"), MAX_TEXT));
            }
            warn_unnoted(job, sender.note(&job.object, &accepted(state)));
            state.to_string()
        }
    };
    body["sentCopy"] = json!(copy);
    match record(client, cfg, sender, job, &body, true) {
        Ok(_) => {
            sender.forget(&job.object);
            Next::Over(Outcome::Done)
        }
        Err(next) => next,
    }
}

/// `retry`, then the failed attempt to the kernel, which counts.
fn report_retry(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, attempt: i64, error_id: &str, d: &str) -> Next {
    let body = json!({"id": job.object, "attempt": attempt, "result": "retry", "errorId": error_id, "serverAnswer": cut(d, MAX_TEXT)});
    if let Err(next) = record(client, cfg, sender, job, &body, false) {
        return next;
    }
    sender.forget(&job.object);
    let f = Fail { error_id: error_id.into(), description: d.into(), hint: None, retry: true, refusal_final: None };
    Next::Over(report_to_kernel(client, cfg, &Smtp(sender), job, &f, false))
}

/// `failed` with `final`: the module ends the order; when it only recorded
/// it (`state` not `failed`), the kernel gets it as final.
/// `answered`: a server's answer (else the drone's own finding).
#[allow(clippy::too_many_arguments)]
fn report_failed(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, attempt: i64, error_id: &str, d: &str, answered: bool) -> Next {
    let mut body = json!({"id": job.object, "attempt": attempt, "result": "failed", "final": true, "errorId": error_id});
    body[if answered { "serverAnswer" } else { "message" }] = json!(cut(d, MAX_TEXT));
    let a = match record(client, cfg, sender, job, &body, false) {
        Ok(a) => a,
        Err(next) => return next,
    };
    sender.forget(&job.object);
    if a["state"] == "failed" {
        release(client, job);
        return Next::Over(Outcome::Failed(error_id.into()));
    }
    let f = Fail { error_id: error_id.into(), description: d.into(), hint: None, retry: false, refusal_final: None };
    Next::Over(report_to_kernel(client, cfg, &Smtp(sender), job, &f, true))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::{FailRoute, FailToken, FailWith, JobConfig};
    use crate::smtp::tests::catcher;
    use i3cm_core_client::mock::Mock;
    use std::sync::Arc;
    use std::time::Duration;

    const JOB: &str = "POST /v1/modules/mail/ops/sendJob";
    const BEGIN: &str = "POST /v1/modules/mail/ops/beginAttempt";
    const RECORD: &str = "POST /v1/modules/mail/ops/recordAttempt";
    const KFAIL: &str = "POST /v1/objects/o1/fail";
    const RELEASE: &str = "DELETE /v1/locks/L1";
    const EML: &[u8] = b"From: kasse@example.org\r\nTo: a@example.org\r\nMessage-ID: <o1@example.org>\r\n\r\nHallo\r\n";

    struct Env {
        m: Mock,
        c: Client,
        cfg: JobConfig,
        sender: SmtpSender,
        dir: std::path::PathBuf,
    }

    impl Drop for Env {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn env(name: &str) -> Env {
        let dir = std::env::temp_dir().join(format!("sendorder-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let sender = crate::sentcopy::tests::sender(&dir);
        let m = crate::job::test_mock();
        m.answer(RELEASE, 200, "{}", false);
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let route = FailRoute { base: m.base(), token: FailToken::Fixed("t".into()), idempotent: false };
        let cfg = JobConfig {
            filter: "@mail:readyToSend".into(),
            events_filter: "@mail:needsSend".into(),
            worker: "smtp".into(),
            input_op: "mail:sendJob".into(),
            done_op: "mail:recordAttempt".into(),
            fail_op: "mail:recordAttempt".into(),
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
            fail_with: FailWith::Kernel,
            fail_type: "mail:SendOrder".into(),
            fail_route: Some(Arc::new(route)),
            failed_ids: vec![],
        };
        Env { m, c, cfg, sender, dir }
    }

    fn ops() -> Ops {
        Ops::new("mail:beginAttempt")
    }

    fn job() -> Granted {
        Granted { object: "o1".into(), lock: "L1".into(), expires_at: String::new() }
    }

    /// A job of `sendJob` for attempt `n` through the catcher at `port`.
    fn send_job_answer(n: i64, port: u16) -> Value {
        use base64::Engine;
        json!({"attempt": n, "eml": base64::engine::general_purpose::STANDARD.encode(EML), "messageId": "<o1@example.org>", "rcpt": ["a@example.org"],
               "mailbox": {"id": "mb1", "smtpServer": format!("127.0.0.1:{port}"), "smtpSecurity": "none", "account": "login-1", "secretRef": "kasse", "sendFrom": "kasse@example.org", "rate": 6000},
               "sentCopy": {"wanted": false, "folder": null}, "resendIfUnclear": false, "sendRate": 6000})
    }

    /// The whole job as the lanes run it.
    fn go(e: &Env) -> Outcome {
        go_with(e, &ops())
    }

    fn go_with(e: &Env, ops: &Ops) -> Outcome {
        match send_job(&e.c, &e.cfg, &e.sender, &job(), 0) {
            Ok(v) => run(&e.c, &e.cfg, ops, &e.sender, &job(), v),
            Err(o) => o,
        }
    }

    /// The idempotency keys of the requests to a route, in order.
    fn keys(m: &Mock, route: &str) -> Vec<String> {
        m.log().iter().filter(|l| l.starts_with(route)).filter_map(|l| l.split_whitespace().find_map(|w| w.strip_prefix("idem=")).map(String::from)).collect()
    }

    fn bodies(m: &Mock, route: &str) -> Vec<Value> {
        m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    fn released(m: &Mock) -> bool {
        m.log().iter().any(|l| l.starts_with(RELEASE))
    }

    fn kernel_answer(failed: bool) -> String {
        json!({"attempts": 1, "retries": 5, "failed": failed, "counted": true, "failureType": "mail:SendOrderFailure"}).to_string()
    }

    #[test]
    fn while_stopping_nothing_is_begun_and_the_job_goes_back() {
        let e = env("stopping");
        let s = catcher(None);
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, r#"{"mail": "o1", "attempt": 1}"#, false);
        let v = send_job(&e.c, &e.cfg, &e.sender, &job(), 0).unwrap_or_else(|o| panic!("the send job: {o:?}"));
        crate::held::stopping_in_this_thread(true);
        let o = run(&e.c, &e.cfg, &ops(), &e.sender, &job(), v);
        crate::held::stopping_in_this_thread(false);
        assert!(matches!(&o, Outcome::Infra(m) if m.contains(crate::held::STOPS)), "{o:?}");
        assert!(s.mails.lock().unwrap().is_empty(), "not sent");
        assert!(bodies(&e.m, BEGIN).is_empty() && e.sender.noted("o1").is_none(), "nothing begun");
        assert!(released(&e.m) && e.m.bodies(KFAIL).is_empty());
    }

    #[test]
    fn a_mail_is_begun_sent_and_recorded() {
        let e = env("sent");
        let s = catcher(None);
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, r#"{"mail": "o1", "attempt": 1}"#, false);
        e.m.answer(RECORD, 200, r#"{"mail": "o1", "attempt": 1, "result": "sent", "state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done, "{:?}", e.m.log());
        let mails = s.mails.lock().unwrap();
        assert_eq!(mails.len(), 1);
        assert!(mails[0].0.contains("kasse@example.org"), "the envelope sender is sendFrom: {}", mails[0].0);
        assert_eq!(bodies(&e.m, BEGIN), [json!({"id": "o1", "attempt": 1})]);
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["attempt"].as_i64(), r["result"].as_str(), r["sentCopy"].as_str()), (Some(1), Some("sent"), Some("skipped")));
        assert!(r["serverAnswer"].as_str().unwrap().starts_with("250"), "{r}");
        assert!(r["at"].is_string());
        // begun before the send, recorded after it, the lock released with the report
        let log = e.m.log();
        let at = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap();
        assert!(at(BEGIN) < at(RECORD));
        assert!(e.m.bodies(KFAIL).is_empty());
        assert!(e.sender.noted("o1").is_none(), "the journal entry goes once reported");
    }

    #[test]
    fn a_temporary_failure_is_recorded_as_retry_then_counted_by_the_kernel() {
        let e = env("retry");
        let s = catcher(Some("451"));
        e.m.answer(JOB, 200, &send_job_answer(2, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&e), Outcome::Retry("send.transient".into()));
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["attempt"].as_i64(), r["result"].as_str(), r["errorId"].as_str()), (Some(2), Some("retry"), Some("send.transient")));
        let k = &bodies(&e.m, KFAIL)[0];
        assert_eq!((k["type"].as_str(), k["final"].as_bool(), k["tool"].as_str()), (Some("mail:SendOrder"), Some(false), Some("smtp")));
        assert_eq!(k["message"], "send.transient: SMTP 451");
        let log = e.m.log();
        let at = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap();
        assert!(at(RECORD) < at(KFAIL) && at(KFAIL) < at(RELEASE), "record, then the kernel under the lock, then release: {log:?}");
        // a break after the greeting, before the message: retry as well
        let e = env("rcptdrop");
        let dropping = catcher(Some("drop-rcpt"));
        e.m.answer(JOB, 200, &send_job_answer(1, dropping.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&e), Outcome::Retry("send.transient".into()));
        assert_eq!(bodies(&e.m, RECORD)[0]["result"], "retry");
        assert_eq!(bodies(&e.m, KFAIL)[0]["message"], "send.transient: no SMTP status code");
        // no connection at all: the lane's, not_sent with setup.connect
        let silent = catcher(Some("drop-greeting"));
        // (port 1: nothing listens there, and no test binds it; a freed port
        // may be taken by another test meanwhile)
        for (name, port) in [("noconn", 1), ("greeting", silent.port)] {
            let e = env(name);
            e.m.answer(JOB, 200, &send_job_answer(1, port).to_string(), false);
            e.m.answer(BEGIN, 200, "{}", false);
            e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
            assert_eq!(go(&e), Outcome::Skipped("setup.connect".into()), "{name}");
            let r = bodies(&e.m, RECORD);
            assert_eq!((r.len(), r[0]["result"].as_str(), r[0]["errorId"].as_str()), (1, Some("not_sent"), Some("setup.connect")), "{name}");
            assert!(e.m.bodies(KFAIL).is_empty() && released(&e.m) && e.sender.noted("o1").is_none(), "{name}");
        }
        // the kernel's fifth: failed
        // (a server answering 451: a freed port may be taken by another test meanwhile)
        let e = env("fifth");
        let later = catcher(Some("451"));
        e.m.answer(JOB, 200, &send_job_answer(5, later.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(true), false);
        assert_eq!(go(&e), Outcome::Failed("send.transient".into()));
    }

    #[test]
    fn a_final_refusal_ends_the_order_without_the_kernel() {
        let e = env("final");
        let s = catcher(Some("550"));
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "failed"}"#, false);
        assert_eq!(go(&e), Outcome::Failed("send.rejected".into()));
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["result"].as_str(), r["final"].as_bool(), r["errorId"].as_str()), (Some("failed"), Some(true), Some("send.rejected")));
        assert!(r["serverAnswer"].as_str().unwrap().contains("550"), "{r}");
        assert!(e.m.bodies(KFAIL).is_empty(), "the module ends the order");
        assert!(released(&e.m));
        // a module that only records it (its switch off): the kernel gets it as final
        let e = env("final-off");
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(true), false);
        assert_eq!(go(&e), Outcome::Failed("send.rejected".into()));
        assert_eq!(bodies(&e.m, KFAIL)[0]["final"], true);
        // a job the drone cannot send (a Bcc header): failed for good, nothing begun
        let e = env("bcc");
        use base64::Engine;
        let mut j = send_job_answer(1, s.port);
        j["eml"] = json!(base64::engine::general_purpose::STANDARD.encode(b"Bcc: x@example.org\r\nMessage-ID: <b@x>\r\n\r\nx\r\n"));
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "failed"}"#, false);
        assert_eq!(go(&e), Outcome::Failed("send.bcc_header".into()));
        assert!(e.m.bodies(BEGIN).is_empty());
        assert_eq!(bodies(&e.m, RECORD)[0]["message"].as_str().map(|m| m.contains("Bcc")), Some(true));
    }

    #[test]
    fn an_attempt_begun_elsewhere_is_unclear_and_sent_again_when_the_order_asks() {
        let e = env("unclear-resend");
        let s = catcher(None);
        let mut j = send_job_answer(3, s.port);
        j["started"] = json!({"attempt": 3, "at": "2026-12-24T10:00:00Z"});
        j["resendIfUnclear"] = json!(true);
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.queue(RECORD, 200, r#"{"mail": "o1", "attempt": 4, "result": "unclear", "state": "waiting", "resend": true}"#);
        e.m.queue(RECORD, 200, r#"{"state": "sent"}"#);
        assert_eq!(go(&e), Outcome::Done, "{:?}", e.m.log());
        let r = bodies(&e.m, RECORD);
        assert_eq!((r[0]["attempt"].as_i64(), r[0]["result"].as_str()), (Some(3), Some("unclear")));
        assert_eq!((r[1]["attempt"].as_i64(), r[1]["result"].as_str()), (Some(4), Some("sent")));
        assert_eq!(bodies(&e.m, BEGIN), [json!({"id": "o1", "attempt": 4})]);
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        // without resendIfUnclear: the order waits for a person, nothing sent
        let e = env("unclear-hold");
        let s = catcher(None);
        let mut j = send_job_answer(3, s.port);
        j["started"] = json!({"attempt": 3, "at": "2026-12-24T10:00:00Z"});
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"mail": "o1", "attempt": 3, "result": "unclear", "state": "unclear"}"#, false);
        assert!(matches!(go(&e), Outcome::Skipped(_)));
        assert!(e.m.bodies(BEGIN).is_empty() && s.mails.lock().unwrap().is_empty());
        assert!(released(&e.m) && e.m.bodies(KFAIL).is_empty());
        // a journal that says the dialogue started counts as none: unclear
        let e = env("unclear-taken");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "taken".into(), attempt: Some(3), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "unclear"}"#, false);
        assert!(matches!(go(&e), Outcome::Skipped(_)));
        assert_eq!(bodies(&e.m, RECORD)[0]["result"], "unclear");
    }

    #[test]
    fn an_attempt_begun_here_is_settled_from_the_journal() {
        // begun, never at a server: sent under the same number, no unclear
        let e = env("begun");
        let s = catcher(None);
        let mut j = send_job_answer(2, s.port);
        j["started"] = json!({"attempt": 2, "at": "2026-12-24T10:00:00Z"});
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "begun".into(), attempt: Some(2), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, r#"{"repeated": true}"#, false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(bodies(&e.m, BEGIN), [json!({"id": "o1", "attempt": 2})]);
        assert_eq!(bodies(&e.m, RECORD).iter().map(|r| r["result"].clone()).collect::<Vec<_>>(), [json!("sent")]);
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        // refused by the server before, the report lost: reported again, not sent
        let e = env("retry-noted");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "retry".into(), response: "451 later".into(), attempt: Some(2), copy: None, at: None, error_id: None }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&e), Outcome::Retry("send.transient".into()));
        assert!(e.m.bodies(BEGIN).is_empty());
        assert_eq!(bodies(&e.m, RECORD)[0]["serverAnswer"], "451 later");
        assert_eq!(s.mails.lock().unwrap().len(), 1, "not sent again");
    }

    #[test]
    fn a_protected_room_counts_no_attempt_and_sends_nothing_again() {
        let protected = r#"{"error_id": "room.protected", "description": "the room is protected"}"#;
        // the begin refused: nothing sent, nothing counted; the next round begins the same attempt
        let e = env("protected-begin");
        let s = catcher(None);
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.queue(BEGIN, 400, protected);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        let o = go(&e);
        assert!(matches!(&o, Outcome::Infra(m) if crate::job::is_protected(m) && !m.starts_with(crate::job::DENIED)), "{o:?}");
        assert!(s.mails.lock().unwrap().is_empty(), "not sent");
        assert!(e.m.bodies(KFAIL).is_empty() && e.m.bodies(RECORD).is_empty(), "no attempt counted, nothing recorded");
        assert!(released(&e.m));
        assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::Protected), "it rests");
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        assert_eq!(bodies(&e.m, BEGIN).iter().map(|b| b["attempt"].as_i64().unwrap()).collect::<Vec<_>>(), [1, 1], "the same attempt");
        // the record refused: the journal keeps the attempt, the next round reports it, no new dialogue
        let e = env("protected-record");
        let s = catcher(None);
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        // from kernel 0.13.0-beta.7 it comes as 403: never a refusal of rights
        e.m.queue(RECORD, 403, protected);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        let o = go(&e);
        assert!(matches!(&o, Outcome::Infra(m) if crate::job::is_protected(m) && !m.starts_with(crate::job::DENIED)), "{o:?}");
        assert_eq!(e.sender.noted("o1").map(|n| n.state), Some("accepted".into()), "the journal keeps it");
        assert!(e.m.bodies(KFAIL).is_empty() && released(&e.m));
        assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::Protected));
        let mut j = send_job_answer(1, s.port);
        j["started"] = json!({"attempt": 1, "at": "2026-12-31T10:00:00Z"});
        e.m.answer(JOB, 200, &j.to_string(), false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(s.mails.lock().unwrap().len(), 1, "never sent again");
        assert_eq!(e.m.bodies(BEGIN).len(), 1, "not begun again");
        let r = bodies(&e.m, RECORD);
        assert_eq!((r.len(), r[0].clone(), r[1]["result"].as_str()), (2, r[1].clone(), Some("sent")), "the same report again");
        assert!(e.sender.noted("o1").is_none());
    }

    #[test]
    fn a_mail_sent_whose_report_was_lost_is_reported_again_never_sent_again() {
        let e = env("lost");
        let s = catcher(None);
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 409, r#"{"error_id": "idempotency.conflict", "description": "in use"}"#, false);
        assert!(matches!(go(&e), Outcome::Infra(_)));
        assert!(released(&e.m));
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        assert_eq!(e.sender.noted("o1").map(|n| n.state), Some("accepted".into()), "the journal keeps it");
        assert_eq!(e.sender.noted("o1").and_then(|n| n.copy), Some("skipped".into()), "no copy wanted: noted as skipped");
        // the next holder (this drone) finds `started` and its journal: sent, repeated
        let mut j = send_job_answer(1, s.port);
        j["started"] = json!({"attempt": 1, "at": "2026-12-24T10:00:00Z"});
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"mail": "o1", "attempt": 1, "result": "sent", "state": "sent", "repeated": true}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(s.mails.lock().unwrap().len(), 1, "never sent again");
        assert_eq!(e.m.bodies(BEGIN).len(), 1, "not begun again");
        let r = bodies(&e.m, RECORD);
        assert_eq!((r[1]["result"].as_str(), r[1]["attempt"].as_i64()), (Some("sent"), Some(1)));
        // the order waits for a person meanwhile (sendJob: mail.not_waiting):
        // reported sent under the journal's number, with the server's time
        let e = env("lost-closed");
        let accepted = Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(4), copy: Some("skipped".into()), at: Some("2026-12-24T10:00:00Z".into()), error_id: None };
        e.sender.note("o1", &accepted).unwrap();
        e.m.answer(JOB, 409, r#"{"error_id": "mail.not_waiting", "description": "no order"}"#, false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["attempt"].as_i64(), r["result"].as_str(), r["at"].as_str(), r["sentCopy"].as_str()), (Some(4), Some("sent"), Some("2026-12-24T10:00:00Z"), Some("skipped")));
        assert!(e.sender.noted("o1").is_none());
        assert!(e.m.log().iter().any(|l| l.starts_with(RECORD) && l.contains("release=true")), "the lock goes with the report");
        // not_waiting again: the entry goes as well
        let e = env("lost-closed-2");
        e.sender.note("o1", &Entry { copy: Some("trying".into()), ..accepted.clone() }).unwrap();
        e.m.answer(JOB, 409, r#"{"error_id": "mail.not_waiting", "description": "no order"}"#, false);
        e.m.answer(RECORD, 409, r#"{"error_id": "mail.not_waiting", "description": "no order"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(bodies(&e.m, RECORD)[0]["sentCopy"], "failed", "a copy begun and never finished");
        assert!(e.sender.noted("o1").is_none());
        // another refusal: the entry stays
        let e = env("lost-closed-3");
        e.sender.note("o1", &accepted).unwrap();
        e.m.answer(JOB, 409, r#"{"error_id": "mail.not_waiting", "description": "no order"}"#, false);
        e.m.answer(RECORD, 422, r#"{"error_id": "mail.bad_report", "description": "no"}"#, false);
        assert!(matches!(go(&e), Outcome::Infra(_)));
        assert!(e.sender.noted("o1").is_some());
    }

    #[test]
    fn a_stale_number_asks_send_job_again() {
        let e = env("stale-begin");
        let s = catcher(None);
        e.m.queue(JOB, 200, &send_job_answer(1, s.port).to_string());
        e.m.queue(JOB, 200, &send_job_answer(2, s.port).to_string());
        e.m.queue(BEGIN, 409, r#"{"error_id": "mail.stale_attempt", "description": "stale", "params": {"attempt": 1, "expected": 2}}"#);
        e.m.queue(BEGIN, 200, "{}");
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done, "{:?}", e.m.log());
        assert_eq!(e.m.bodies(JOB).len(), 2);
        assert_eq!(bodies(&e.m, BEGIN).iter().map(|b| b["attempt"].as_i64().unwrap()).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(bodies(&e.m, RECORD)[0]["attempt"], 2);
        // the keys of the two asks differ (no replay of the first answer)
        let k = keys(&e.m, JOB);
        assert_eq!(k.len(), 2);
        assert_ne!(k[0], k[1], "{k:?}");
        // stale on the report after the send: asked again, reported under the new number, not sent again
        let e = env("stale-record");
        let s = catcher(None);
        e.m.queue(JOB, 200, &send_job_answer(1, s.port).to_string());
        e.m.queue(JOB, 200, &send_job_answer(2, s.port).to_string());
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.queue(RECORD, 409, r#"{"error_id": "mail.stale_attempt", "description": "stale"}"#);
        e.m.queue(RECORD, 200, r#"{"state": "sent"}"#);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        assert_eq!(bodies(&e.m, RECORD).iter().map(|b| b["attempt"].as_i64().unwrap()).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(e.m.bodies(BEGIN).len(), 1);
        // stale every time: it rests after three rounds
        let e = env("stale-always");
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 409, r#"{"error_id": "mail.stale_attempt", "description": "stale"}"#, false);
        assert!(matches!(go(&e), Outcome::Infra(m) if m.contains("mail.stale_attempt")));
        assert_eq!(e.m.bodies(JOB).len(), 3);
        assert!(released(&e.m));
    }

    #[test]
    fn paused_or_cancelled_campaigns_and_closed_orders_report_nothing() {
        for id in [CAMPAIGN_PAUSED, CAMPAIGN_CANCELLED, MAILBOX_RETIRED] {
            let e = env(id);
            e.m.answer(JOB, 409, &json!({"error_id": id, "description": "x", "params": {"campaign": "c1"}}).to_string(), false);
            assert_eq!(go(&e), Outcome::Skipped(id.into()));
            assert!(released(&e.m), "{id}");
            assert!(e.m.bodies(BEGIN).is_empty() && e.m.bodies(RECORD).is_empty() && e.m.bodies(KFAIL).is_empty(), "{id}");
            assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::Closed));
        }
        // the module closed the order itself (reported sent before): send false
        let e = env("send-false");
        e.m.answer(JOB, 200, r#"{"mail": "o1", "state": "sent", "send": false, "hint": "release"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert!(released(&e.m) && e.m.bodies(BEGIN).is_empty() && e.m.bodies(RECORD).is_empty() && e.m.bodies(KFAIL).is_empty());
        // send false with an earlier attempt marked unclear (mail 0.22.3):
        // a send the journal knows as accepted is reported first
        let e = env("send-false-unclear");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(3), copy: Some("skipped".into()), at: Some("2026-12-30T10:00:00Z".into()), error_id: None }).unwrap();
        e.m.answer(JOB, 200, r#"{"mail": "o1", "state": "unclear", "send": false}"#, false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        let r = bodies(&e.m, RECORD);
        assert_eq!((r.len(), r[0]["attempt"].as_i64(), r[0]["result"].as_str(), r[0]["at"].as_str()), (1, Some(3), Some("sent"), Some("2026-12-30T10:00:00Z")));
        assert!(e.m.bodies(BEGIN).is_empty() && e.m.bodies(KFAIL).is_empty());
        assert!(e.sender.noted("o1").is_none(), "the entry goes once the module took it");
        // without such an entry: nothing reported, as before
        let e = env("send-false-unclear-none");
        e.m.answer(JOB, 200, r#"{"mail": "o1", "state": "unclear", "send": false}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert!(released(&e.m) && e.m.bodies(RECORD).is_empty() && e.m.bodies(KFAIL).is_empty());
        // a refusal of the late report keeps the entry
        let e = env("send-false-unclear-refused");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(3), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, r#"{"mail": "o1", "state": "unclear", "send": false}"#, false);
        e.m.answer(RECORD, 422, r#"{"error_id": "mail.bad_report", "description": "no"}"#, false);
        assert!(matches!(go(&e), Outcome::Infra(_)));
        assert!(e.sender.noted("o1").is_some());
        // a stale number for the late report: the entry stays, the lock goes
        let e = env("send-false-unclear-stale");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(3), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, r#"{"mail": "o1", "state": "unclear", "send": false}"#, false);
        e.m.answer(RECORD, 409, r#"{"error_id": "mail.stale_attempt", "description": "attempt 4 expected"}"#, false);
        assert!(matches!(go(&e), Outcome::Infra(m) if m.contains("mail.stale_attempt")));
        assert!(released(&e.m));
        assert!(e.sender.noted("o1").is_some(), "the journal keeps the proof");
        // mail.not_waiting for the late report: the entry goes
        let e = env("send-false-unclear-gone");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(3), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, r#"{"mail": "o1", "state": "unclear", "send": false}"#, false);
        e.m.answer(RECORD, 409, r#"{"error_id": "mail.not_waiting", "description": "no order"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert!(e.sender.noted("o1").is_none());
        // state sent with a leftover entry: the report is repeated, the entry goes
        let e = env("send-false-sent-leftover");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(2), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, r#"{"mail": "o1", "state": "sent", "send": false}"#, false);
        e.m.answer(RECORD, 200, r#"{"mail": "o1", "attempt": 2, "result": "sent", "state": "sent", "repeated": true}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert!(e.sender.noted("o1").is_none());
        // a module of the earlier contract: the drone stops
        let e = env("old-module");
        e.m.answer(JOB, 200, r#"{"eml": "eA==", "rcpt": ["a@example.org"], "mailbox": "mb1"}"#, false);
        assert!(matches!(go(&e), Outcome::Stop(m) if m.contains("order contract")));
        assert!(e.m.bodies(RECORD).is_empty());
    }

    #[test]
    fn the_copy_goes_to_the_sent_folder_when_wanted() {
        let imap = crate::sentcopy::tests::fake_imap(&[("\\HasNoChildren", "INBOX"), ("\\Sent", "Sent")], false);
        let mailbox = |port: u16, access: &str| json!({"parts": [{"type": "mail:Mailbox", "attributes": {"server": format!("127.0.0.1:{port}"), "imapSecurity": "none", "account": "k@example.org", "credentialRef": "kasse", "access": access}}]}).to_string();
        let e = env("copy");
        let s = catcher(None);
        let mut j = send_job_answer(1, s.port);
        j["sentCopy"] = json!({"wanted": true, "folder": null});
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        e.m.answer("GET /v1/objects/mb1", 200, &mailbox(imap.port, "imap-password"), false);
        assert_eq!(go(&e), Outcome::Done, "{:?}", e.m.log());
        assert_eq!(bodies(&e.m, RECORD)[0]["sentCopy"], "ok");
        assert_eq!(imap.appended.lock().unwrap().as_slice(), &[("Sent".to_string(), EML.to_vec())]);
        // the copy fails: the mail is sent all the same, the report says so
        let refusing = crate::sentcopy::tests::fake_imap(&[("\\Sent", "Sent")], true);
        let e = env("copy-failed");
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        e.m.answer("GET /v1/objects/mb1", 200, &mailbox(refusing.port, ""), false);
        assert_eq!(go(&e), Outcome::Done);
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["result"].as_str(), r["sentCopy"].as_str()), (Some("sent"), Some("failed")));
        assert!(r["message"].as_str().unwrap().starts_with("copy to the sent folder failed"), "{r}");
        // a mailbox reached otherwise: skipped
        let e = env("copy-graph");
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        e.m.answer("GET /v1/objects/mb1", 200, &mailbox(imap.port, "graph"), false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(bodies(&e.m, RECORD)[0]["sentCopy"], "skipped");
        // a report repeated after a lost answer does not copy twice
        let e = env("copy-once");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(1), copy: Some("ok".into()), at: None, error_id: None }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "sent", "repeated": true}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(bodies(&e.m, RECORD)[0]["sentCopy"], "ok");
        assert_eq!(imap.appended.lock().unwrap().len(), 1, "appended once");
        assert!(e.m.log().iter().all(|l| !l.starts_with("GET /v1/objects/mb1")));
    }

    #[test]
    fn the_lane_of_a_job_is_its_mailbox() {
        assert_eq!(lane_of(&json!({"mailbox": "mb1"})), "mb1");
        assert_eq!(lane_of(&json!({"mailbox": {"id": "mb2"}})), "mb2");
        assert_eq!(lane_of(&json!({})), "");
        assert_eq!((Contract::parse("order"), Contract::parse("mail"), Contract::parse("x")), (Some(Contract::Order), Some(Contract::Mail), None));
    }

    #[test]
    fn a_journal_that_cannot_note_the_send_sends_nothing() {
        let e = env("journal-full");
        let s = catcher(None);
        // the entry's place is taken by a directory: every write fails
        std::fs::create_dir_all(e.dir.join("journal/o1.json/x")).unwrap();
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        assert!(matches!(go(&e), Outcome::Infra(m) if m.starts_with("journal")));
        assert!(e.m.bodies(BEGIN).is_empty() && e.m.bodies(RECORD).is_empty() && s.mails.lock().unwrap().is_empty());
        assert!(released(&e.m));
        assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::Unavailable));
        assert!(e.sender.note("o1", &Entry::default()).is_err());
    }

    #[test]
    fn faults_of_the_setup_pause_the_lane_and_report_nothing() {
        let quiet = |e: &Env| e.m.bodies(BEGIN).is_empty() && e.m.bodies(RECORD).is_empty() && e.m.bodies(KFAIL).is_empty();
        let s = catcher(None);
        // no password for the reference: setup.secret
        let e = env("setup-secret");
        let ops = ops();
        let mut j = send_job_answer(1, s.port);
        j["mailbox"]["secretRef"] = json!("nobody");
        e.m.answer(JOB, 200, &j.to_string(), false);
        let (o, lines) = crate::job::tests::said(|| go_with(&e, &ops));
        assert_eq!(o, Outcome::Skipped("setup.secret".into()));
        assert!(quiet(&e) && released(&e.m));
        let w = lines.iter().find(|l| l.contains("WARNING") && l.contains("mailbox mb1 paused")).expect("a WARNING per lane");
        assert!(w.contains("setup.secret") && w.contains("next try at") && w.contains("in 10 minutes"), "{w}");
        assert!(e.cfg.skip.rest_left(&["o1".into()]).is_some_and(|l| l > 500));
        // the next mail of the lane waits without a try; a second fault doubles the pause
        assert_eq!(go_with(&e, &ops), Outcome::Skipped("mailbox mb1 paused".into()));
        assert_eq!(ops.pauses.pause("mb1", "again"), Duration::from_secs(1200));
        // plain SMTP to a host not named, no server: setup.config
        for (k, v) in [("smtpServer", json!("smtp.example.org")), ("smtpServer", json!(""))] {
            let e = env("setup-config");
            let mut j = send_job_answer(1, s.port);
            j["mailbox"][k] = v;
            e.m.answer(JOB, 200, &j.to_string(), false);
            assert_eq!(go(&e), Outcome::Skipped("setup.config".into()));
            assert!(quiet(&e) && released(&e.m));
        }
        // the server refuses the login (any 5xx at AUTH): not_sent takes the
        // begun attempt back, the lane pauses, no kernel
        for code in ["535", "504", "538"] {
            let refusing = catcher(Some(code));
            let e = env("setup-login-ns");
            e.m.answer(JOB, 200, &send_job_answer(1, refusing.port).to_string(), false);
            e.m.answer(BEGIN, 200, "{}", false);
            e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
            assert_eq!(go(&e), Outcome::Skipped("setup.login".into()), "{code}");
            let r = bodies(&e.m, RECORD);
            assert_eq!(r.len(), 1);
            assert_eq!((r[0]["attempt"].as_i64(), r[0]["result"].as_str(), r[0]["errorId"].as_str()), (Some(1), Some("not_sent"), Some("setup.login")));
            assert!(e.m.bodies(KFAIL).is_empty() && refusing.mails.lock().unwrap().is_empty() && released(&e.m));
            assert!(e.sender.noted("o1").is_none());
            assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::LanePaused), "rests as long as the lane's pause");
        }
        // a module that does not know not_sent: begun again for the same number
        let refusing = catcher(Some("535"));
        let e = env("setup-login");
        e.m.answer(JOB, 200, &send_job_answer(1, refusing.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.queue(RECORD, 422, r#"{"error_id": "mail.bad_params", "description": "unknown result not_sent"}"#);
        assert_eq!(go(&e), Outcome::Skipped("setup.login".into()));
        assert_eq!(e.m.bodies(BEGIN).len(), 1);
        assert!(e.m.bodies(KFAIL).is_empty() && refusing.mails.lock().unwrap().is_empty());
        assert_eq!(e.sender.noted("o1").map(|n| (n.state, n.attempt)), Some(("begun".to_string(), Some(1))));
        // after the pause this drone sends under the same number, without unclear
        let mut j = send_job_answer(1, s.port);
        j["started"] = json!({"attempt": 1, "at": "2026-12-24T10:00:00Z"});
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(bodies(&e.m, RECORD).iter().map(|r| r["result"].clone()).collect::<Vec<_>>(), [json!("not_sent"), json!("sent")]);
        assert_eq!(bodies(&e.m, BEGIN).iter().map(|b| b["attempt"].as_i64().unwrap()).collect::<Vec<_>>(), [1, 1]);
    }

    #[test]
    fn what_the_journal_tells_is_reported_in_a_paused_lane_and_only_a_send_ends_the_pause() {
        let ops = ops();
        ops.pauses.pause("mb1", "setup.login: test");
        // sent already, the mailbox now unusable: reported sent all the same
        let e = env("paused-journal");
        let mut j = send_job_answer(2, 1);
        j["mailbox"]["smtpServer"] = json!("");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(2), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go_with(&e, &ops), Outcome::Done);
        assert_eq!(bodies(&e.m, RECORD)[0]["result"], "sent");
        assert!(ops.pauses.left("mb1").is_some(), "a report from the journal is no send");
        // a closed order neither
        let e = env("paused-closed");
        e.m.answer(JOB, 200, r#"{"send": false}"#, false);
        assert_eq!(go_with(&e, &ops), Outcome::Done);
        assert!(ops.pauses.left("mb1").is_some());
        // a retry noted here is reported, no server asked
        let e = env("paused-retry");
        let mut j = send_job_answer(2, 1);
        j["started"] = json!({"attempt": 2, "at": "2026-12-24T10:00:00Z"});
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "retry".into(), response: "451 later".into(), attempt: Some(2), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go_with(&e, &ops), Outcome::Retry("send.transient".into()));
        // a mail sent ends it
        let s = catcher(None);
        let e = env("paused-send");
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        let fresh = Ops::new("mail:beginAttempt");
        fresh.pauses.pause("mb1", "setup.login: test");
        fresh.pauses.0.lock().unwrap().get_mut("mb1").unwrap().0 = Instant::now();
        assert_eq!(go_with(&e, &fresh), Outcome::Done);
        assert!(fresh.pauses.0.lock().unwrap().is_empty());
    }

    #[test]
    fn an_unreadable_job_whose_mail_the_journal_knows_as_sent_is_reported_sent() {
        let e = env("unfit-accepted");
        let mut j = send_job_answer(2, 1);
        j["eml"] = json!("not base64!");
        j["started"] = json!({"attempt": 1, "at": "2026-12-24T10:00:00Z"});
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(1), at: Some("2026-12-24T10:00:01Z".into()), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        let r = bodies(&e.m, RECORD);
        assert_eq!(r.len(), 1);
        assert_eq!((r[0]["result"].as_str(), r[0]["at"].as_str(), r[0]["sentCopy"].as_str()), (Some("sent"), Some("2026-12-24T10:00:01Z"), Some("skipped")));
    }

    #[test]
    fn not_sent_refused_for_rights_or_lost_is_no_lane_pause() {
        let refusing = catcher(Some("535"));
        // rights: denied, the attempt stays begun
        let e = env("ns-denied");
        let ops = ops();
        e.m.answer(JOB, 200, &send_job_answer(1, refusing.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 403, r#"{"error_id": "rights.denied", "description": "no"}"#, false);
        assert!(matches!(go_with(&e, &ops), Outcome::Infra(m) if m.starts_with(DENIED)));
        assert_eq!(e.sender.noted("o1").map(|n| n.state), Some("begun".to_string()));
        assert!(ops.pauses.left("mb1").is_none() && released(&e.m) && e.m.bodies(KFAIL).is_empty());
        // the answer lost: the same, it rests
        let e = env("ns-lost");
        e.m.answer(JOB, 200, &send_job_answer(1, refusing.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 502, "bad gateway", false);
        assert!(matches!(go_with(&e, &ops), Outcome::Infra(_)));
        assert_eq!(e.sender.noted("o1").map(|n| n.state), Some("begun".to_string()));
        assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::Unavailable));
        assert!(ops.pauses.left("mb1").is_none());
    }

    #[test]
    fn an_unsendable_mail_is_noted_so_a_lost_report_is_reported_again() {
        let none = catcher(Some("no-utf8"));
        let e = env("utf8-lost");
        let mut j = send_job_answer(1, none.port);
        j["rcpt"] = json!(["jörg@example.org"]);
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.queue(RECORD, 502, "bad gateway");
        assert!(matches!(go(&e), Outcome::Infra(_)));
        let n = e.sender.noted("o1").unwrap();
        assert_eq!((n.state.as_str(), n.error_id.as_deref()), ("failed", Some("send.no_smtputf8")));
        // the next holder reports it again, no server asked, nothing unclear
        j["started"] = json!({"attempt": 1, "at": "2026-12-24T10:00:00Z"});
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "failed"}"#, false);
        assert_eq!(go(&e), Outcome::Failed("send.no_smtputf8".into()));
        let r = bodies(&e.m, RECORD);
        // (the client may repeat a report whose answer was lost)
        assert!(r.len() >= 2 && r.iter().all(|b| b["result"] == "failed" && b["errorId"] == "send.no_smtputf8"), "{r:?}");
        assert_eq!(e.m.bodies(BEGIN).len(), 1);
        assert!(none.mails.lock().unwrap().is_empty());
    }

    #[test]
    fn refusals_of_send_job_report_only_a_final_one() {
        // final, naming the attempt: failed for good, nothing begun, no kernel
        let e = env("job-final");
        e.m.answer(JOB, 422, r#"{"error_id": "mail.no_recipient", "description": "the mail has no recipient", "params": {"final": true, "attempt": 3}}"#, false);
        e.m.answer(RECORD, 200, r#"{"state": "failed"}"#, false);
        assert_eq!(go(&e), Outcome::Failed("mail.no_recipient".into()));
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["attempt"].as_i64(), r["result"].as_str(), r["final"].as_bool()), (Some(3), Some("failed"), Some(true)));
        assert!(e.m.bodies(BEGIN).is_empty() && e.m.bodies(KFAIL).is_empty());
        // without final: nothing reported, it rests
        let e = env("job-other");
        e.m.answer(JOB, 422, r#"{"error_id": "mail.no_recipient", "description": "the mail has no recipient"}"#, false);
        assert_eq!(go(&e), Outcome::Skipped("mail.no_recipient".into()));
        assert!(e.m.bodies(RECORD).is_empty() && e.m.bodies(KFAIL).is_empty() && released(&e.m));
        assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::Unavailable));
    }

    #[test]
    fn an_unknown_outcome_of_the_kernel_fail_is_not_sent_again() {
        let e = env("kfail-unknown");
        let s = catcher(Some("451"));
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 502, "bad gateway", false);
        assert!(matches!(go(&e), Outcome::Infra(_)));
        assert_eq!(e.m.bodies(KFAIL).len(), 1, "one fail, never a second");
        assert!(released(&e.m));
        assert_eq!(e.cfg.skip.reason("o1"), Some(Reason::Unavailable));
    }

    #[test]
    fn a_lost_begin_answer_then_the_next_holder_sends_once() {
        let e = env("begin-lost");
        let s = catcher(None);
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 503, r#"{"error_id": "server.busy", "description": "busy"}"#, false);
        assert!(matches!(go(&e), Outcome::Infra(_)));
        assert!(s.mails.lock().unwrap().is_empty() && e.m.bodies(RECORD).is_empty() && released(&e.m));
        // the module noted it (started); this drone's journal says begun
        let mut j = send_job_answer(1, s.port);
        j["started"] = json!({"attempt": 1, "at": "2026-12-24T10:00:00Z"});
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, r#"{"repeated": true}"#, false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        assert!(bodies(&e.m, BEGIN).iter().all(|b| b["attempt"] == 1));
        assert_eq!(bodies(&e.m, RECORD)[0]["result"], "sent");
        // refused for good before, the report lost: reported again, not sent
        let e = env("failed-noted");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "failed".into(), response: "550 no".into(), attempt: Some(1), ..Default::default() }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "failed"}"#, false);
        assert_eq!(go(&e), Outcome::Failed("send.rejected".into()));
        assert!(e.m.bodies(BEGIN).is_empty());
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["result"].as_str(), r["final"].as_bool(), r["serverAnswer"].as_str()), (Some("failed"), Some(true), Some("550 no")));
        assert_eq!(s.mails.lock().unwrap().len(), 1, "not sent");
    }

    #[test]
    fn a_connection_broken_after_the_data_is_unclear() {
        let e = env("drop");
        let s = catcher(Some("drop"));
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.queue(RECORD, 200, r#"{"attempt": 2, "result": "unclear", "state": "waiting", "resend": true}"#);
        e.m.queue(RECORD, 200, r#"{"attempt": 2, "result": "unclear", "state": "unclear"}"#);
        assert!(matches!(go(&e), Outcome::Skipped(_)), "{:?}", e.m.log());
        let r = bodies(&e.m, RECORD);
        assert_eq!(r.iter().map(|b| (b["attempt"].as_i64().unwrap(), b["result"].as_str().unwrap().to_string())).collect::<Vec<_>>(), [(1, "unclear".to_string()), (2, "unclear".to_string())]);
        assert_eq!(s.mails.lock().unwrap().len(), 2, "sent again only when the module asked");
        assert!(e.m.bodies(KFAIL).is_empty() && released(&e.m));
        // a module asking for a third send under one lock gets none
        let e = env("drop-more");
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.queue(RECORD, 200, r#"{"attempt": 2, "result": "unclear", "state": "waiting", "resend": true}"#);
        e.m.queue(RECORD, 200, r#"{"attempt": 3, "result": "unclear", "state": "waiting", "resend": true}"#);
        assert!(matches!(go(&e), Outcome::Infra(_)));
        assert_eq!(s.mails.lock().unwrap().len(), 4, "two more, not three");
        assert!(e.m.bodies(KFAIL).is_empty() && released(&e.m));
    }

    #[test]
    fn a_copy_begun_and_never_finished_is_not_appended_again() {
        let imap = crate::sentcopy::tests::fake_imap(&[("\\Sent", "Sent")], false);
        let e = env("copy-trying");
        let s = catcher(None);
        let mut j = send_job_answer(1, s.port);
        j["sentCopy"] = json!({"wanted": true, "folder": null});
        j["started"] = json!({"attempt": 1, "at": "2026-12-24T10:00:00Z"});
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(1), copy: Some("trying".into()), at: Some("2026-12-24T10:00:01Z".into()), error_id: None }).unwrap();
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        e.m.answer("GET /v1/objects/mb1", 200, &json!({"parts": [{"type": "mail:Mailbox", "attributes": {"server": format!("127.0.0.1:{}", imap.port), "imapSecurity": "none", "account": "k", "credentialRef": "kasse"}}]}).to_string(), false);
        assert_eq!(go(&e), Outcome::Done);
        let r = &bodies(&e.m, RECORD)[0];
        assert_eq!((r["sentCopy"].as_str(), r["at"].as_str()), (Some("failed"), Some("2026-12-24T10:00:01Z")));
        assert!(imap.appended.lock().unwrap().is_empty() && s.mails.lock().unwrap().is_empty());
    }

    #[test]
    fn the_lanes_speak_the_order_contract() {
        let e = env("lanes");
        let s = catcher(None);
        e.m.queue("POST /v1/locks", 200, r#"{"lock":"L1","mode":"write","objects":["o1"],"expires":"t"}"#);
        e.m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        e.m.answer("POST /v1/locks/L1/refresh", 200, "{}", false);
        e.m.answer("GET /v1/filters/mail:needsSend/events", 200, r#"{"events":[]}"#, false);
        e.m.answer(JOB, 200, &send_job_answer(1, s.port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        let stop = std::sync::atomic::AtomicBool::new(false);
        let ops = ops();
        let (done, failed, _) = crate::job::run_lanes(&e.c, &e.cfg, &e.sender, &e.dir.join("work"), Instant::now() + Duration::from_secs(2), &stop, 16, Some(&ops));
        assert_eq!((done, failed), (1, 0), "{:?}", e.m.log());
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        assert_eq!(bodies(&e.m, RECORD)[0]["result"], "sent");
        assert!(e.m.bodies("POST /v1/modules/mail/ops/sent").is_empty(), "not the earlier contract");
    }
}
