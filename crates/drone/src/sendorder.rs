//! The order contract of the `smtp` executor (`--send-contract order`,
//! setting `sendContract`): a mail is sent as an order on it, the module
//! keeps the attempts in a send log, the kernel counts the failed ones.
//!
//! Per locked order, all under the drone's lock:
//! * input op (`mail:sendJob {id}`) → `{attempt, eml, messageId, rcpt,
//!   mailbox: {id, smtpServer, smtpSecurity, account, secretRef, sendFrom,
//!   rate}, sentCopy: {wanted, folder}, resendIfUnclear, sendRate,
//!   started?}`, or `{send: false}` (the module closed the order itself);
//! * begin op (`mail:beginAttempt {id, attempt}`) before the SMTP dialogue;
//! * record op (`mail:recordAttempt {id, attempt, result, serverAnswer?,
//!   errorId?, message?, final?, sentCopy?, at?}`) with `sent`, `retry`,
//!   `failed` (with `final`) or `unclear`;
//! * after `retry` the kernel's `fail` on the processing type
//!   (`--fail-type`), which counts and lets the order wait; after `failed`
//!   with `final` none, unless the module only recorded it.
//!
//! Exactly once: the journal of the SMTP sender (per job, keyed by the
//! Message-ID) notes `begun` before the begin op, `taken` before the SMTP
//! dialogue, then `accepted`, `retry` or `failed` with the attempt's
//! number. An order whose job names `started` (an attempt begun and never
//! reported) is reported from the journal when it tells what became of
//! that attempt, sent again under the same number when it never reached a
//! server, and reported `unclear` otherwise. A mail the journal knows as
//! accepted is never sent again: it is reported `sent` under the number the
//! module hands out.

use crate::job::{infra_or_fail, is_stop, log_warnings, report_failure, report_to_kernel, say, split_op, Fail, Outcome, Smtp, Step, DENIED, PASSING};
use crate::skip::Reason;
use crate::smtp::{Entry, Mailbox, Sent, SmtpSender};
use i3cm_core_client::{idempotency_key, Error, Granted};
use i3cm_token::Client;
use serde_json::{json, Value};

/// The operations of the order contract besides the input op (`sendJob`)
/// and the done op (`recordAttempt`) of the job's configuration.
#[derive(Debug, Clone)]
pub struct Ops {
    /// `mail:beginAttempt`.
    pub begin_op: String,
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
    let _ = client.release_lock(&job.lock);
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

/// `sendJob` for a locked order: the job, or how the lock ended.
/// `round` keeps the keys of a second ask apart.
pub(crate) fn send_job(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, round: u32) -> Result<Value, Outcome> {
    let (m, op) = split_op(&cfg.input_op);
    match client.module_op(m, op, &json!({"id": job.object}), &key(job, "job", round), Some((&job.lock, false))) {
        Ok(r) if r.body["send"] == Value::Bool(false) => {
            log_warnings(&job.object, &cfg.input_op, &r.body);
            Err(closed(client, cfg, sender, job, &format!("{}: send false (reported sent before; the module closed the order)", cfg.input_op)))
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
                NOT_WAITING => Err(closed(client, cfg, sender, job, &format!("{}: {id}", cfg.input_op))),
                _ => Err(report_failure(client, cfg, &Smtp(sender), job, infra_or_fail(e, &cfg.input_op))),
            }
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
    mailbox: Mailbox,
    copy_wanted: bool,
    copy_folder: Option<String>,
    started: Option<i64>,
    resend_if_unclear: bool,
}

/// Reads the job; a job the drone cannot send is failed for good.
fn read(input: &Value) -> Result<Job, (i64, Step)> {
    let Some(attempt) = input["attempt"].as_i64().filter(|n| *n >= 1) else {
        return Err((0, Step::Stop("the send job names no attempt or no mailbox object: the module does not speak the order contract (set sendContract to mail, or update the module)".into())));
    };
    if !input["mailbox"].is_object() {
        return Err((0, Step::Stop("the send job names no mailbox object: the module does not speak the order contract (set sendContract to mail, or update the module)".into())));
    }
    use base64::Engine;
    let bad = |id: &str, d: String| Err((attempt, Step::Fail(crate::job::fail(id, d))));
    let Some(eml) = input["eml"].as_str().and_then(|e| base64::engine::general_purpose::STANDARD.decode(e).ok()) else {
        return bad("send.bad_job", "no eml (base64) in the job".into());
    };
    let rcpt: Vec<String> = input["rcpt"].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    let message_id = input["messageId"].as_str().filter(|m| !m.is_empty()).map(String::from).or_else(|| crate::smtp::header(&eml, "message-id")).unwrap_or_default();
    if rcpt.is_empty() || message_id.is_empty() {
        return bad("send.bad_job", "the job needs rcpt and a Message-ID".into());
    }
    if crate::smtp::header(&eml, "bcc").is_some() {
        return bad("send.bcc_header", "the mail carries a Bcc header; Bcc belongs into the envelope only".into());
    }
    let mut mailbox = match Mailbox::from_job(&input["mailbox"]) {
        Ok(m) => m,
        Err(d) => return bad("send.bad_mailbox", d),
    };
    if let Some(r) = crate::smtp::rate(&input["sendRate"]) {
        mailbox.rate = Some(r);
    }
    let started = match &input["started"] {
        Value::Object(s) => Some(s.get("attempt").and_then(Value::as_i64).unwrap_or(attempt)),
        _ => None,
    };
    Ok(Job {
        attempt,
        eml,
        message_id,
        rcpt,
        mailbox,
        copy_wanted: input["sentCopy"]["wanted"] == Value::Bool(true),
        copy_folder: input["sentCopy"]["folder"].as_str().map(String::from),
        started,
        resend_if_unclear: input["resendIfUnclear"] == Value::Bool(true),
    })
}

/// One round on the job `sendJob` gave.
fn one(client: &Client, cfg: &crate::job::JobConfig, ops: &Ops, sender: &SmtpSender, job: &Granted, input: &Value) -> Next {
    let j = match read(input) {
        Ok(j) => j,
        Err((_, Step::Stop(m))) => {
            release(client, job);
            return Next::Over(Outcome::Stop(m));
        }
        Err((attempt, Step::Fail(f))) => return report_failed(client, cfg, sender, job, attempt, &f.error_id, &f.description, false),
        Err((_, s)) => return Next::Over(report_failure(client, cfg, &Smtp(sender), job, s)),
    };
    let mut attempt = j.attempt;
    let noted = sender.noted(&job.object).filter(|e| e.message_id == j.message_id);
    // Sent already (a report that was lost or refused as stale): never again.
    if let Some(e) = noted.as_ref().filter(|e| e.state == "accepted") {
        say(format!("job: {} the journal says the server took {} already; reported sent, not sent again", job.object, j.message_id));
        return report_sent(client, cfg, sender, job, &j, attempt, &e.response, e.copy.clone());
    }
    if let Some(s) = j.started {
        let ours = noted.as_ref().filter(|e| e.attempt == Some(s));
        match ours.map(|e| e.state.as_str()) {
            // noted, but no server was asked: sent under the same number
            Some("begun") => say(format!("job: {} attempt {s} was begun here and never reached a server; sent under the same number", job.object)),
            Some("retry") => {
                let d = ours.map(|e| e.response.clone()).unwrap_or_default();
                return report_retry(client, cfg, sender, job, attempt, "send.transient", &d);
            }
            Some("failed") => {
                let d = ours.map(|e| e.response.clone()).unwrap_or_default();
                return report_failed(client, cfg, sender, job, attempt, "send.rejected", &d, true);
            }
            _ => match report_unclear(client, cfg, sender, job, attempt, s, j.resend_if_unclear) {
                Ok(n) => attempt = n,
                Err(next) => return next,
            },
        }
    }
    // What can be checked before any server is asked.
    match sender.prepare(&j.mailbox, &j.rcpt) {
        Ok(_) => {}
        Err(Sent::Login(d)) => {
            release(client, job);
            return Next::Over(Outcome::Infra(format!("SMTP login for mailbox {}: {d}", j.mailbox.id)));
        }
        Err(Sent::Permanent(d)) => return report_failed(client, cfg, sender, job, attempt, "send.rejected", &d, false),
        Err(_) => {}
    }
    sender.note(&job.object, &Entry { message_id: j.message_id.clone(), state: "begun".into(), attempt: Some(attempt), ..Default::default() });
    if let Err(next) = begin(client, cfg, ops, sender, job, attempt) {
        return next;
    }
    let noted = |state: &str, response: &str| sender.note(&job.object, &Entry { message_id: j.message_id.clone(), state: state.into(), response: cut(response, MAX_TEXT), attempt: Some(attempt), copy: None });
    match sender.send_attempt(&job.object, &j.mailbox, &j.rcpt, &j.eml, &j.message_id, Some(attempt)) {
        Sent::Accepted(r) => report_sent(client, cfg, sender, job, &j, attempt, &r, None),
        Sent::Transient(d) => {
            noted("retry", &d);
            report_retry(client, cfg, sender, job, attempt, "send.transient", &d)
        }
        Sent::Login(d) => {
            noted("retry", &d);
            report_retry(client, cfg, sender, job, attempt, "send.login", &d)
        }
        Sent::Permanent(d) => {
            noted("failed", &d);
            report_failed(client, cfg, sender, job, attempt, "send.rejected", &d, true)
        }
    }
}

/// The begin op; `Err` ends the round.
fn begin(client: &Client, cfg: &crate::job::JobConfig, ops: &Ops, sender: &SmtpSender, job: &Granted, attempt: i64) -> Result<(), Next> {
    let (m, op) = split_op(&ops.begin_op);
    match client.module_op(m, op, &json!({"id": job.object, "attempt": attempt}), &key(job, "begin", attempt), Some((&job.lock, false))) {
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
    match client.module_op(m, op, body, &key(job, &format!("record-{result}"), attempt), Some((&job.lock, release_lock))) {
        Ok(r) => {
            log_warnings(&job.object, &cfg.done_op, &r.body);
            if r.body["repeated"] == Value::Bool(true) {
                say(format!("job: {} {} {result} of attempt {attempt}: repeated (recorded before)", job.object, cfg.done_op));
            }
            Ok(r.body)
        }
        Err(e) if e.error_id() == STALE => Err(Next::Again(format!("{}: {STALE} for attempt {attempt}", cfg.done_op))),
        Err(e) if e.error_id() == NOT_WAITING => Err(Next::Over(closed(client, cfg, sender, job, &format!("{} {result}: {NOT_WAITING}", cfg.done_op)))),
        Err(e) => {
            release(client, job);
            let m = i3cm_tickets::redact(&format!("{} {result}: {e}", cfg.done_op));
            Err(Next::Over(match &e {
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

/// `unclear` for an attempt begun elsewhere: the new number when the module
/// asks to send again, else the round ends (the order waits for a person).
fn report_unclear(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, attempt: i64, started: i64, resend_if_unclear: bool) -> Result<i64, Next> {
    say(format!("job: {} attempt {started} was begun and never reported, and no journal here tells its outcome: reported unclear (resendIfUnclear {resend_if_unclear})", job.object));
    let body = json!({"id": job.object, "attempt": attempt, "result": "unclear", "errorId": "send.unclear",
        "message": format!("attempt {started} was begun by an earlier holder and never reported; no journal of this drone tells its outcome")});
    let a = record(client, cfg, sender, job, &body, false)?;
    match a["attempt"].as_i64().filter(|n| *n > attempt) {
        Some(n) if a["resend"] == Value::Bool(true) => Ok(n),
        _ => {
            release(client, job);
            sender.forget(&job.object);
            Err(Next::Over(Outcome::Skipped("send unclear: the order waits for a person".into())))
        }
    }
}

/// `sent`, with the copy into the sent folder first (once: the journal
/// keeps its outcome).
#[allow(clippy::too_many_arguments)]
fn report_sent(client: &Client, cfg: &crate::job::JobConfig, sender: &SmtpSender, job: &Granted, j: &Job, attempt: i64, response: &str, copied: Option<String>) -> Next {
    let mut body = json!({"id": job.object, "attempt": attempt, "result": "sent", "serverAnswer": cut(response, MAX_TEXT), "at": crate::smtp::now_rfc3339()});
    let copy = match copied {
        Some(c) => c,
        None if !j.copy_wanted => "skipped".to_string(),
        None => {
            let (state, why) = match crate::sentcopy::access_of(client, sender, &j.mailbox.id).and_then(|a| crate::sentcopy::append(sender, &a, j.copy_folder.as_deref(), &j.eml).map_err(crate::sentcopy::NoCopy::Failed)) {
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
            sender.note(&job.object, &Entry { message_id: j.message_id.clone(), state: "accepted".into(), response: response.to_string(), attempt: Some(attempt), copy: Some(state.into()) });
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
        let m = Mock::start();
        m.answer(RELEASE, 200, "{}", false);
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let route = FailRoute { base: m.base(), token: FailToken::Fixed("t".into()) };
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
        };
        Env { m, c, cfg, sender, dir }
    }

    fn ops() -> Ops {
        Ops { begin_op: "mail:beginAttempt".into() }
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
        match send_job(&e.c, &e.cfg, &e.sender, &job(), 0) {
            Ok(v) => run(&e.c, &e.cfg, &ops(), &e.sender, &job(), v),
            Err(o) => o,
        }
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
        // no connection at all: retry as well
        let e = env("noconn");
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        e.m.answer(JOB, 200, &send_job_answer(1, port).to_string(), false);
        e.m.answer(BEGIN, 200, "{}", false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&e), Outcome::Retry("send.transient".into()));
        assert_eq!(bodies(&e.m, KFAIL)[0]["message"], "send.transient: no SMTP status code");
        // the kernel's fifth: failed
        let e = env("fifth");
        e.m.answer(JOB, 200, &send_job_answer(5, port).to_string(), false);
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
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "taken".into(), attempt: Some(3), ..Default::default() });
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
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "begun".into(), attempt: Some(2), ..Default::default() });
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(BEGIN, 200, r#"{"repeated": true}"#, false);
        e.m.answer(RECORD, 200, r#"{"state": "sent"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert_eq!(bodies(&e.m, BEGIN), [json!({"id": "o1", "attempt": 2})]);
        assert_eq!(bodies(&e.m, RECORD).iter().map(|r| r["result"].clone()).collect::<Vec<_>>(), [json!("sent")]);
        assert_eq!(s.mails.lock().unwrap().len(), 1);
        // refused by the server before, the report lost: reported again, not sent
        let e = env("retry-noted");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "retry".into(), response: "451 later".into(), attempt: Some(2), copy: None });
        e.m.answer(JOB, 200, &j.to_string(), false);
        e.m.answer(RECORD, 200, r#"{"state": "waiting"}"#, false);
        e.m.answer(KFAIL, 200, &kernel_answer(false), false);
        assert_eq!(go(&e), Outcome::Retry("send.transient".into()));
        assert!(e.m.bodies(BEGIN).is_empty());
        assert_eq!(bodies(&e.m, RECORD)[0]["serverAnswer"], "451 later");
        assert_eq!(s.mails.lock().unwrap().len(), 1, "not sent again");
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
        // the order ended meanwhile: mail.not_waiting closes it
        let e = env("lost-closed");
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(1), copy: Some("skipped".into()) });
        e.m.answer(JOB, 409, r#"{"error_id": "mail.not_waiting", "description": "no order"}"#, false);
        assert_eq!(go(&e), Outcome::Done);
        assert!(e.sender.noted("o1").is_none() && released(&e.m));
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
        e.sender.note("o1", &Entry { message_id: "<o1@example.org>".into(), state: "accepted".into(), response: "250 ok".into(), attempt: Some(1), copy: Some("ok".into()) });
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
}
