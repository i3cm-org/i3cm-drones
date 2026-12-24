//! The re-checking executor of the job mode (`--worker mail-recheck`): a
//! mail that an earlier importer stored from a stripped copy is checked once
//! against its real original. The drone reads the original as the module
//! does (in the same limited child as the cut, without writing anything)
//! and compares what it reads with what the module stored.
//!
//! Contract (per re-check, under the lock of the `mail:Recheck`):
//! * input op `{id}` → `{worker: "mail-recheck", task: {id, mail, tries,
//!   lastKey?, stored}, inputs: [{name: "eml", object, sha256}]}`; `stored`
//!   has every field, `null` for "not stored, not compared"
//! * done op, once: `{id, sha256, idempotencyKey, matches, key?}` (release);
//!   `idempotencyKey` is `recheck:<id>:<sha256>:<rev>`, so a report whose
//!   answer was lost goes again under the same key; `key` is the mail key
//!   read (information only)
//! * fail op `{id, status: "retry" | "failed", errorId, description, error}`
//!   (release); the module counts the tries
//!
//! The drone only reads: no uploads, no tickets, nothing written but the
//! two reports.

use super::child::{self, Reread};
use super::reader::{MailReader, StoredLimits};
use super::{download, fail, original_of, refusal, settle, too_large, End, Reading, Status, REPEAT_IDS};
use crate::job::{self, JobConfig, Outcome};
use crate::skip::Reason;
use i3cm_core_client::{Error, Granted};
use i3cm_token::Client;
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// The worker's name, as the input op names it.
pub const WORKER: &str = "mail-recheck";
/// Counts every change to how the drone compares; part of `<rev>`.
pub const RECHECK_FORMAT: u32 = 1;

/// The re-checking executor's settings.
pub struct Rechecker {
    pub reading: Reading,
    /// `<library>@<revision>` of the reader.
    pub revision: String,
    pub max_mail_size: u64,
    /// The drone's stop: checked before reading.
    pub stop: Arc<AtomicBool>,
}

impl Rechecker {
    pub fn child(reader: &dyn MailReader, max_mail_size: u64) -> Rechecker {
        Rechecker { reading: Reading::Child, revision: reader.revision(), max_mail_size, stop: Default::default() }
    }

    #[cfg(test)]
    pub fn in_process(reader: Arc<dyn MailReader>, max_mail_size: u64) -> Rechecker {
        Rechecker { revision: reader.revision(), reading: Reading::InProcess(reader), max_mail_size, stop: Default::default() }
    }

    /// `<rev>` of the report's key: the reader's revision and the drone's
    /// comparing format, without a colon.
    pub fn rev(&self) -> String {
        format!("{}+r{RECHECK_FORMAT}", self.revision.replace(':', "_"))
    }

    fn read(&self, input: &Path, size: u64, limits: StoredLimits) -> Reread {
        match &self.reading {
            Reading::Child => child::reread(input, size, limits),
            #[cfg(test)]
            Reading::InProcess(r) => child::of_reread(child::reread_in(r.as_ref(), input, limits)),
            #[cfg(test)]
            Reading::Crash(m) => Reread::Crashed(m.clone()),
        }
    }
}

/// The idempotency key of the report.
pub fn report_key(id: &str, sha256: &str, rev: &str) -> String {
    format!("recheck:{id}:{sha256}:{rev}")
}

impl job::Executor for Rechecker {
    fn name(&self) -> String {
        WORKER.into()
    }
    fn run_own(&self, client: &Client, cfg: &JobConfig, work: &Path, job: &Granted) -> Option<Outcome> {
        Some(run_one(client, cfg, self, work, job))
    }
    fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, job::Step> {
        Err(job::Step::Infra("the re-checker runs on its own".into()))
    }
}

/// Works on one locked re-check.
pub fn run_one(client: &Client, cfg: &JobConfig, rc: &Rechecker, work: &Path, job: &Granted) -> Outcome {
    if !crate::unpack::is_id(&job.object) {
        let _ = client.release_lock(&job.lock);
        return Outcome::Infra(format!("not an object id: {:?}", job.object.chars().take(80).collect::<String>()));
    }
    let _keeper = job::Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    let dir = work.join(format!("recheck-{}", job.object));
    let _ = std::fs::remove_dir_all(&dir);
    let r = recheck(client, cfg, rc, &dir, job);
    let _ = std::fs::remove_dir_all(&dir);
    settle(client, cfg, work, job, r)
}

/// What the input op gave for one re-check.
struct Task {
    object: String,
    sha256: String,
    sha_hex: String,
    stored: Value,
    limits: StoredLimits,
}

fn task_of(input: &Value, job: &str) -> Result<Task, End> {
    let bad = |d: &str| fail(Status::Failed, "drone.bad_input", d);
    let named = input["worker"].as_str();
    if named != Some(WORKER) {
        return Err(fail(Status::Failed, "drone.worker_mismatch", format!("the job names worker {named:?}, this drone runs {WORKER:?}")));
    }
    let t = &input["task"];
    if t["id"].as_str().is_some_and(|i| i != job) {
        return Err(bad("the task names another re-check"));
    }
    let stored = t["stored"].clone();
    if !stored.is_object() {
        return Err(bad("the task has no stored values"));
    }
    // The contract names two values and no default: anything else is not
    // guessed.
    let limits = match t["limits"].as_str().and_then(StoredLimits::parse) {
        Some(l) => l,
        None => return Err(fail(Status::Failed, "drone.bad_task", format!("the task names limits {}, not \"module\" or \"cut\"", t["limits"].to_string().chars().take(40).collect::<String>()))),
    };
    let o = original_of(input)?;
    Ok(Task { object: o.object, sha256: o.sha256, sha_hex: o.sha_hex, stored, limits })
}

fn instant(v: &Value) -> Option<chrono::DateTime<chrono::Utc>> {
    v.as_str().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()).map(|d| d.with_timezone(&chrono::Utc))
}

fn addresses(v: &Value) -> Option<BTreeSet<&str>> {
    match v {
        Value::Null => Some(BTreeSet::new()),
        Value::Array(a) => a.iter().map(|x| x.as_str()).collect(),
        _ => None,
    }
}

/// The fields in which the reading differs from what was stored. Only
/// fields not `null` in `stored` are compared; `to` as a set, `sentAt` as
/// an instant.
pub fn differences(stored: &Value, read: &Value) -> Vec<&'static str> {
    let mut d = Vec::new();
    for k in ["contentHash", "messageId", "subject", "from", "attachments"] {
        if !stored[k].is_null() && stored[k] != read[k] {
            d.push(k);
        }
    }
    let to = &stored["to"];
    if !to.is_null() {
        let same = match (addresses(to), addresses(&read["to"])) {
            (Some(a), Some(b)) => a == b,
            _ => to == &read["to"],
        };
        if !same {
            d.push("to");
        }
    }
    let at = &stored["sentAt"];
    if !at.is_null() {
        let same = match (instant(at), instant(&read["sentAt"])) {
            (Some(a), Some(b)) => a == b,
            _ => at == &read["sentAt"],
        };
        if !same {
            d.push("sentAt");
        }
    }
    for (k, name) in [("txt", "texts.txt"), ("html", "texts.html")] {
        let s = &stored["texts"][k];
        if !s.is_null() && s != &read["texts"][k] {
            d.push(name);
        }
    }
    d
}

/// The re-check of one mail up to its report.
fn recheck(client: &Client, cfg: &JobConfig, rc: &Rechecker, dir: &Path, job: &Granted) -> Result<(), End> {
    let id = job.object.as_str();
    let (m, op) = job::split_op(&cfg.input_op);
    let input = client.module_op(m, op, &json!({"id": id}), &job::job_key(job, "input"), Some((&job.lock, false))).map_err(|e| refusal(cfg, e, &cfg.input_op))?.body;
    let task = task_of(&input, id)?;
    let meta = client.get(&format!("/v1/objects/{}", task.object)).map_err(|e| refusal(cfg, e, &format!("original {}", task.object)))?;
    if let Some(size) = meta.body["content"]["size"].as_u64().filter(|s| *s > rc.max_mail_size) {
        return Err(too_large(&size.to_string(), rc.max_mail_size));
    }
    if rc.stop.load(Ordering::Relaxed) {
        return Err(End::Infra(format!("{id}: the drone stops; the re-check waits for a later run")));
    }
    std::fs::create_dir_all(dir).map_err(|e| End::Infra(format!("work dir: {e}")))?;
    let eml = dir.join("eml");
    let size = download(client, cfg, &task.object, &task.sha256, &task.sha_hex, &eml, rc.max_mail_size)?;
    let read = match rc.read(&eml, size, task.limits) {
        Reread::Stored(v) => v,
        // Over the limits or not readable: failed with the reader's id,
        // never a verdict.
        Reread::Mail(w) => return Err(fail(Status::Failed, &w.error_id, w.detail)),
        Reread::Crashed(d) => return Err(fail(Status::Retry, "recheck.crashed", d)),
        Reread::Infra(m) => return Err(End::Infra(m)),
    };
    let _ = std::fs::remove_file(&eml);
    let diffs = differences(&task.stored, &read);
    let matches = diffs.is_empty();
    if !matches {
        job::say(format!("recheck: {id}: the original differs in {}", diffs.join(", ")));
    }
    let key = report_key(id, &task.sha256, &rc.rev());
    let mut body = json!({"id": id, "sha256": task.sha256, "idempotencyKey": key, "matches": matches});
    if let Some(k) = read["contentHash"].as_str() {
        body["key"] = json!(k);
    }
    let (m, op) = job::split_op(&cfg.done_op);
    let send = || client.module_op(m, op, &body, &key, Some((&job.lock, true)));
    let mut r = send();
    if matches!(&r, Err(e) if REPEAT_IDS.contains(&e.error_id())) {
        std::thread::sleep(Duration::from_secs(if cfg!(test) { 0 } else { 2 }));
        r = send();
    }
    let what = cfg.done_op.clone();
    match r {
        Ok(rep) => {
            job::log_warnings(id, &cfg.done_op, &rep.body);
            let a = &rep.body;
            job::say(format!("recheck: {id}: matches {matches}, status {}, keyMatches {}{}", a["status"], a["keyMatches"], a["replacement"].as_str().map(|r| format!(", replacement {r}")).unwrap_or_default()));
            Ok(())
        }
        Err(e) => {
            let eid = e.error_id().to_string();
            // Maybe taken, maybe not: the same report goes again later
            // under the same key.
            if matches!(e, Error::Infra(_)) || eid == "idempotency.in_progress" || REPEAT_IDS.contains(&eid.as_str()) || eid == "tenant.busy" {
                return Err(End::Infra(i3cm_tickets::redact(&format!("{what}: {e}"))));
            }
            if eid == "idempotency.conflict" {
                cfg.skip.add(id, Reason::KeyTaken);
                return Err(End::Infra(format!("{what}: idempotency.conflict")));
            }
            if eid == "mail.content_changed" {
                // The original the job named is not the one read: the next
                // job takes the current one; the module counts a try.
                return Err(fail(Status::Retry, &eid, format!("{what}: the module has another original than the one read")));
            }
            Err(refusal(cfg, e, &what))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::mailread::MailRead;
    use super::*;
    use i3cm_core_client::mock::Mock;
    use sha2::{Digest, Sha256};
    use std::path::PathBuf;

    const ID: &str = "rc1";
    const JOB: &str = "POST /v1/modules/mail/ops/recheckJob";
    const REPORT: &str = "POST /v1/modules/mail/ops/recheckMail";
    const FAIL: &str = "POST /v1/modules/mail/ops/failRecheck";
    const EML: &str = "From: A <a@example.org>\r\nTo: b@example.org, c@example.org\r\nSubject: Hallo\r\nDate: Tue, 1 Dec 2026 10:00:00 +0000\r\nMessage-ID: <m1@example.org>\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b1\"\r\n\r\n--b1\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nHallo Welt\r\n--b1\r\nContent-Type: application/pdf\r\nContent-Disposition: attachment; filename=\"a.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\nUERG\r\n--b1--\r\n";

    fn sha() -> String {
        child::hex(&Sha256::digest(EML.as_bytes()))
    }

    /// What the module stored of `EML`, read the module's way.
    fn stored() -> Value {
        mail_read::stored::Stored::of_mail(&mail_read::parse::parse(EML.as_bytes(), None).unwrap().mail).to_json()
    }

    fn cfg() -> JobConfig {
        JobConfig {
            filter: "@mail:readyToRecheck".into(),
            events_filter: "@mail:needsRecheck".into(),
            worker: WORKER.into(),
            input_op: "mail:recheckJob".into(),
            done_op: "mail:recheckMail".into(),
            fail_op: "mail:failRecheck".into(),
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
        }
    }

    fn job() -> Granted {
        Granted { object: ID.into(), lock: "L1".into(), expires_at: String::new() }
    }

    fn work(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("recheck-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn setup(stored: Value) -> Mock {
        setup_with(stored, json!("module"), EML.as_bytes())
    }

    fn setup_with(stored: Value, limits: Value, eml: &[u8]) -> Mock {
        let m = Mock::start();
        let mut task = json!({"id": ID, "mail": "m1", "tries": 0, "stored": stored});
        if !limits.is_null() {
            task["limits"] = limits;
        }
        let input = json!({"worker": WORKER, "task": task, "inputs": [{"name": "eml", "object": "m1", "sha256": child::hex(&Sha256::digest(eml))}]});
        m.answer(JOB, 200, &input.to_string(), false);
        m.answer_bytes("GET /v1/objects/m1/content", 200, eml);
        m.answer(REPORT, 200, r#"{"id": "rc1", "status": "matched", "keyMatches": true}"#, false);
        m.answer(FAIL, 200, "{}", false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m
    }

    fn client(m: &Mock) -> Client {
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        c
    }

    fn rechecker() -> Rechecker {
        Rechecker::in_process(Arc::new(MailRead), super::super::DEFAULT_MAX_MAIL)
    }

    fn bodies(m: &Mock, route: &str) -> Vec<Value> {
        m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    fn run(stored: Value, name: &str) -> (Outcome, Mock) {
        let m = setup(stored);
        let o = run_one(&client(&m), &cfg(), &rechecker(), &work(name), &job());
        (o, m)
    }

    #[test]
    fn a_matching_mail_is_reported_with_its_key_and_releases() {
        let (o, m) = run(stored(), "match");
        assert_eq!(o, Outcome::Done);
        let b = &bodies(&m, REPORT)[0];
        let rc = rechecker();
        assert_eq!(b["matches"], true);
        assert_eq!(b["sha256"], sha());
        assert_eq!(b["idempotencyKey"], report_key(ID, &sha(), &rc.rev()));
        assert_eq!(b["key"], stored()["contentHash"]);
        assert!(!rc.rev().contains(':') && rc.rev().starts_with("mail-read@49d2dfa"), "{}", rc.rev());
        let line = m.log().into_iter().find(|l| l.starts_with(REPORT)).unwrap();
        assert!(line.contains("release=true") && line.contains(&format!("idem={}", report_key(ID, &sha(), &rc.rev()))), "{line}");
        assert!(bodies(&m, FAIL).is_empty());
        assert!(!m.log().iter().any(|l| l.contains("/upload")), "reads only");
    }

    #[test]
    fn one_field_that_differs_makes_it_differ() {
        for (k, v) in [("subject", json!("Other")), ("attachments", json!(2)), ("from", json!("x@example.org")), ("contentHash", json!("mailv2:00"))] {
            let mut s = stored();
            s[k] = v;
            let (o, m) = run(s, "differs");
            assert_eq!(o, Outcome::Done, "{k}");
            assert_eq!(bodies(&m, REPORT)[0]["matches"], false, "{k}");
        }
        let mut s = stored();
        s["texts"]["txt"] = json!("00");
        assert_eq!(differences(&s, &stored()), ["texts.txt"]);
    }

    #[test]
    fn null_is_not_compared() {
        let mut s = stored();
        for k in ["contentHash", "messageId", "subject", "from", "to", "sentAt", "attachments"] {
            s[k] = Value::Null;
        }
        s["texts"] = json!({"txt": null, "html": null});
        let (o, m) = run(s, "null");
        assert_eq!(o, Outcome::Done);
        assert_eq!(bodies(&m, REPORT)[0]["matches"], true);
        // a value stored where the reading has none differs
        let mut read = stored();
        read["subject"] = Value::Null;
        assert_eq!(differences(&stored(), &read), ["subject"]);
    }

    #[test]
    fn to_is_a_set_and_times_are_instants() {
        let mut s = stored();
        s["to"] = json!(["c@example.org", "b@example.org", "c@example.org"]);
        s["sentAt"] = json!("2026-12-01T11:00:00+01:00");
        let (o, m) = run(s, "set");
        assert_eq!(o, Outcome::Done);
        assert_eq!(bodies(&m, REPORT)[0]["matches"], true);
        let mut s = stored();
        s["to"] = json!(["b@example.org"]);
        s["sentAt"] = json!("2026-12-01T10:00:01Z");
        assert_eq!(differences(&s, &stored()), ["to", "sentAt"]);
    }

    #[test]
    fn content_changed_is_a_retry_and_not_waiting_is_done() {
        let m = setup(stored());
        m.answer(REPORT, 409, r#"{"error_id": "mail.content_changed"}"#, false);
        assert_eq!(run_one(&client(&m), &cfg(), &rechecker(), &work("changed"), &job()), Outcome::Retry("mail.content_changed".into()));
        let f = &bodies(&m, FAIL)[0];
        assert_eq!((f["status"].as_str(), f["errorId"].as_str()), (Some("retry"), Some("mail.content_changed")));
        for id in ["mail.not_waiting", "mail.recheck_failed"] {
            let m = setup(stored());
            m.answer(REPORT, 409, &format!(r#"{{"error_id": "{id}"}}"#), false);
            let c = cfg();
            assert_eq!(run_one(&client(&m), &c, &rechecker(), &work("closed"), &job()), Outcome::Done, "{id}");
            assert!(bodies(&m, FAIL).is_empty(), "{id}");
            assert_eq!(c.skip.reason(ID), Some(Reason::Closed), "{id}");
        }
        let m = setup(stored());
        m.answer(JOB, 404, r#"{"error_id": "mail.not_cutter"}"#, false);
        assert!(matches!(run_one(&client(&m), &cfg(), &rechecker(), &work("stop"), &job()), Outcome::Stop(_)));
    }

    #[test]
    fn a_lost_answer_sends_the_same_key_again() {
        let m = setup(stored());
        // every try of the client's (i3cm_core_client::RETRIES) gets no answer
        for _ in 0..i3cm_core_client::RETRIES {
            m.queue(REPORT, 503, r#"{"error_id": "server.busy"}"#);
        }
        let rc = rechecker();
        let first = run_one(&client(&m), &cfg(), &rc, &work("lost"), &job());
        assert!(matches!(first, Outcome::Infra(_)), "{first:?}");
        assert_eq!(run_one(&client(&m), &cfg(), &rc, &work("lost"), &job()), Outcome::Done);
        let keys: BTreeSet<String> = bodies(&m, REPORT).iter().map(|b| b["idempotencyKey"].as_str().unwrap().to_string()).collect();
        assert_eq!(keys.len(), 1, "{keys:?}");
        let idem: BTreeSet<String> = m.log().into_iter().filter(|l| l.starts_with(REPORT)).map(|l| l.split("idem=").nth(1).unwrap().split_whitespace().next().unwrap().to_string()).collect();
        assert_eq!(idem, keys);
        assert!(bodies(&m, FAIL).is_empty());
    }

    /// A mail with more attachments than the module's limits allow.
    fn many() -> String {
        let mut s = String::from("From: a@example.org\r\nDate: Tue, 1 Dec 2026 10:00:00 +0000\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b\"\r\n\r\n");
        for i in 0..=mail_read::Limits::MODULE.objects {
            s.push_str(&format!("--b\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"f{i}.bin\"\r\n\r\nx\r\n"));
        }
        s.push_str("--b--\r\n");
        s
    }

    #[test]
    fn the_task_names_the_limits_to_read_with() {
        let raw = many();
        let n = mail_read::Limits::MODULE.objects + 1;
        // "cut": read with the cut's limits
        let m = setup_with(json!({"attachments": n}), json!("cut"), raw.as_bytes());
        assert_eq!(run_one(&client(&m), &cfg(), &rechecker(), &work("cut"), &job()), Outcome::Done);
        assert_eq!(bodies(&m, REPORT)[0]["matches"], true);
        // "module": over its limits, failed with the reader's id, no verdict
        let m = setup_with(json!({"attachments": n}), json!("module"), raw.as_bytes());
        assert_eq!(run_one(&client(&m), &cfg(), &rechecker(), &work("module"), &job()), Outcome::Failed("mail.too_many_parts".into()));
        let f = &bodies(&m, FAIL)[0];
        assert_eq!((f["status"].as_str(), f["errorId"].as_str()), (Some("failed"), Some("mail.too_many_parts")));
        assert!(bodies(&m, REPORT).is_empty(), "never matches: false");
        // missing or unknown: failed, not guessed
        for limits in [Value::Null, json!("drone"), json!(3)] {
            let m = setup_with(stored(), limits.clone(), EML.as_bytes());
            assert_eq!(run_one(&client(&m), &cfg(), &rechecker(), &work("bad"), &job()), Outcome::Failed("drone.bad_task".into()), "{limits}");
            assert_eq!(bodies(&m, FAIL)[0]["status"], "failed");
            assert!(bodies(&m, REPORT).is_empty() && !m.log().iter().any(|l| l.contains("/content")), "{limits}: nothing read");
        }
    }

    #[test]
    fn a_crashed_child_is_a_retry_and_an_unreadable_mail_fails() {
        let m = setup(stored());
        let mut rc = rechecker();
        rc.reading = Reading::Crash("the cutting child ended on signal 9".into());
        assert_eq!(run_one(&client(&m), &cfg(), &rc, &work("crash"), &job()), Outcome::Retry("recheck.crashed".into()));
        assert_eq!(bodies(&m, FAIL)[0]["status"], "retry");
        assert!(bodies(&m, REPORT).is_empty());
        // another original than the job names: retry, nothing reported
        let m = setup(stored());
        m.answer_bytes("GET /v1/objects/m1/content", 200, b"From: x\r\n\r\nother");
        assert_eq!(run_one(&client(&m), &cfg(), &rechecker(), &work("sha"), &job()), Outcome::Retry("drone.input_changed".into()));
        assert!(bodies(&m, REPORT).is_empty());
        // the reading refuses the mail: failed
        assert!(matches!(child::of_reread(json!({"error": {"errorId": "mail.unparsable", "detail": "x"}})), Reread::Mail(_)));
        assert!(matches!(child::of_reread(json!({"error": {"errorId": "cut.write", "detail": "x"}})), Reread::Infra(_)));
        assert!(matches!(child::of_reread(json!({"nothing": 1})), Reread::Crashed(_)));
    }
}
