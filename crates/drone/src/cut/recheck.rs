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
//! * or, on the kernel's failure path (`--fail-with kernel`, mail's order
//!   contract: the lock on the mail with its `mail:RecheckOrder`, or on the
//!   `mail:Recheck` of a frozen mail), no fail op: a failed attempt goes to
//!   the kernel's `fail` on that type (`final` for `failed`)
//!
//! The drone only reads: no uploads, no tickets, nothing written but the
//! two reports.

use super::child::{self, Reread};
use super::reader::{MailReader, StoredLimits};
use super::{download, fail, kernel, original_of, refusal, settle, too_large, End, Reading, Status, REPEAT_IDS};
use crate::job::{self, JobConfig, Outcome};
use crate::skip::Reason;
use i3cm_core_client::{Error, Granted};
use crate::held::HeldExt;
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
    fn tool(&self) -> (String, String) {
        (format!("i3cm-drone {WORKER} {}", env!("CARGO_PKG_VERSION")), self.rev())
    }
}

/// Works on one locked re-check.
pub fn run_one(client: &Client, cfg: &JobConfig, rc: &Rechecker, work: &Path, job: &Granted) -> Outcome {
    if !crate::unpack::is_id(&job.object) {
        let _ = client.release_lock_held(&job.lock);
        return Outcome::Infra(format!("not an object id: {:?}", job.object.chars().take(80).collect::<String>()));
    }
    let _keeper = job::Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    let dir = work.join(format!("recheck-{}", job.object));
    let _ = std::fs::remove_dir_all(&dir);
    let r = recheck(client, cfg, rc, &dir, job);
    let _ = std::fs::remove_dir_all(&dir);
    settle(client, cfg, rc, work, job, r)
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
    let input = client.module_op_held(m, op, &json!({"id": id}), &job::job_key(job, "input"), Some((&job.lock, false))).map_err(|e| refusal(cfg, e, &cfg.input_op))?.body;
    // On the kernel's path a failure is reported on the locked object: a
    // job for another one (the re-check the module made for a frozen mail)
    // is left to the filter that offers it.
    if let Some(other) = input["task"]["id"].as_str().filter(|t| kernel(cfg) && *t != id) {
        return Err(End::Rests(Reason::Closed, format!("the job names another re-check ({:?}), which comes from its own filter", other.chars().take(80).collect::<String>())));
    }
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
    let send = || client.module_op_held(m, op, &body, &key, Some((&job.lock, true)));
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
            // A protected room (400 or 403): nothing taken; it rests and
            // the same report goes again later.
            if eid == job::PROTECTED {
                return Err(End::Infra(job::protected_line(&what, &e)));
            }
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
            failed_ids: vec![],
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
        let m = crate::job::test_mock();
        answers_on(&m, stored, limits, eml);
        m
    }

    /// The answers of [`setup_with`], set anew on one mock.
    fn answers_on(m: &Mock, stored: Value, limits: Value, eml: &[u8]) {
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
    fn an_original_whose_content_answers_404_naming_it_is_gone_and_nothing_is_reported() {
        // kernel 0.13.0-alpha.4: an original the account cannot see answers
        // its content so, as one that is gone
        let m = setup(stored());
        m.answer_bytes("GET /v1/objects/m1/content", 404, br#"{"error_id":"object.not_found","params":{"id":"m1"}}"#);
        let c = cfg();
        let o = run_one(&client(&m), &c, &rechecker(), &work("gone"), &job());
        assert!(matches!(&o, Outcome::Skipped(w) if w.starts_with(job::GONE)), "{o:?}");
        assert!(bodies(&m, FAIL).is_empty() && bodies(&m, REPORT).is_empty(), "nothing reported");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
        assert_eq!(c.skip.reason(ID), Some(Reason::Gone));
        // none named: a refusal as before (reported)
        let m = setup(stored());
        m.answer_bytes("GET /v1/objects/m1/content", 404, br#"{"error_id":"object.not_found"}"#);
        let o = run_one(&client(&m), &cfg(), &rechecker(), &work("gone"), &job());
        assert_eq!(o, Outcome::Failed("object.not_found".into()));
        assert_eq!(bodies(&m, FAIL).len(), 1);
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

    const KFAIL: &str = "POST /v1/objects/rc1/fail";
    use crate::job::tests::Mark;

    /// mail's order contract: the lock on the mail with its re-check order,
    /// failed attempts to the kernel.
    fn kernel_cfg(m: &Mock) -> JobConfig {
        let route = job::FailRoute { base: m.base(), token: job::FailToken::Fixed("t".into()), idempotent: false };
        JobConfig { fail_with: job::FailWith::Kernel, fail_type: "mail:RecheckOrder".into(), fail_route: Some(Arc::new(route)), fail_op: "mail:recheckMail".into(), failed_ids: vec!["mail.no_content".into()], ..cfg() }
    }

    fn kernel_answer(failed: bool) -> String {
        json!({"attempts": 1, "retries": 3, "failed": failed, "counted": true}).to_string()
    }

    /// The answers of [`setup`] on one mock, the kernel's `fail` included.
    fn kernel_answers(m: &Mock) {
        answers_on(m, stored(), json!("module"), EML.as_bytes());
        m.answer(KFAIL, 200, &kernel_answer(false), false);
    }

    #[test]
    fn on_the_order_contract_failures_go_to_the_kernel() {
        let m = crate::job::test_mock();
        let run = |rc: &Rechecker, name: &str| {
            let w = work(name);
            let o = run_one(&client(&m), &kernel_cfg(&m), rc, &w, &job());
            let _ = std::fs::remove_dir_all(&w);
            o
        };
        // done: the report, no fail of any kind
        kernel_answers(&m);
        let at = Mark::of(&m);
        assert_eq!(run(&rechecker(), "k-done"), Outcome::Done);
        assert_eq!((at.since(&m, REPORT), at.since(&m, FAIL), at.since(&m, KFAIL)), (1, 0, 0));
        // a passing failure (the child crashed): the kernel's fail without final
        kernel_answers(&m);
        let mut rc = rechecker();
        rc.reading = Reading::Crash("the cutting child ended on signal 9".into());
        let at = Mark::of(&m);
        assert_eq!(run(&rc, "k-crash"), Outcome::Retry("recheck.crashed".into()));
        assert_eq!((at.since(&m, REPORT), at.since(&m, FAIL), at.since(&m, KFAIL)), (0, 0, 1), "no module fail op");
        let b = bodies(&m, KFAIL).last().cloned().unwrap();
        assert_eq!((b["type"].as_str(), b["final"].as_bool()), (Some("mail:RecheckOrder"), Some(false)));
        assert!(b["message"].as_str().unwrap().starts_with("recheck.crashed: "), "{b}");
        assert!(b["tool"].as_str().unwrap().starts_with("i3cm-drone mail-recheck ") && b["toolVersion"] == json!(rechecker().rev()), "{b}");
        let log = m.log();
        let pos = |p: &str| log.iter().rposition(|l| l.starts_with(p)).unwrap_or_else(|| panic!("{p}: {log:?}"));
        assert!(pos(KFAIL) < pos("DELETE /v1/locks/L1"), "reported under the lock: {log:?}");
        // one failed attempt each: (answers to set, outcome, final)
        let raw = many();
        let cases: Vec<crate::job::tests::Case<'_>> = vec![
            // the module has another original: not final
            (Box::new(|| m.answer(REPORT, 409, r#"{"error_id": "mail.content_changed"}"#, false)), Outcome::Retry("mail.content_changed".into()), false),
            // the drone read another original than the job named: not final
            (Box::new(|| m.answer_bytes("GET /v1/objects/m1/content", 200, b"From: x\r\n\r\nother")), Outcome::Retry("drone.input_changed".into()), false),
            // over the limits the stored values were read with: final
            (Box::new(|| answers_on(&m, json!({"attachments": 1}), json!("module"), raw.as_bytes())), Outcome::Failed("mail.too_many_parts".into()), true),
            // a mail without its original (failedIds): final
            (Box::new(|| m.answer(JOB, 404, r#"{"error_id": "mail.no_content", "description": "the mail has no original"}"#, false)), Outcome::Failed("mail.no_content".into()), true),
            // another module refusal without params.final: the kernel counts it
            (Box::new(|| m.answer(REPORT, 400, r#"{"error_id": "mail.bad_params"}"#, false)), Outcome::Retry("mail.bad_params".into()), false),
        ];
        for (set, want, fin) in cases {
            kernel_answers(&m);
            set();
            m.answer(KFAIL, 200, &kernel_answer(fin), false);
            let at = Mark::of(&m);
            assert_eq!(run(&rechecker(), "k-case"), want);
            assert_eq!((at.since(&m, KFAIL), at.since(&m, FAIL)), (1, 0), "{want:?}");
            assert_eq!(bodies(&m, KFAIL).last().unwrap()["final"], fin, "{want:?}");
        }
    }

    #[test]
    fn on_the_order_contract_a_lost_lock_or_closed_work_reports_nothing() {
        let m = crate::job::test_mock();
        let w = work("k-quiet");
        for (id, st) in crate::job::tests::LOCK_LOST_ANSWERS {
            kernel_answers(&m);
            m.answer(REPORT, *st, &format!(r#"{{"error_id": "{id}"}}"#), false);
            let c = kernel_cfg(&m);
            let at = Mark::of(&m);
            let o = run_one(&client(&m), &c, &rechecker(), &w, &job());
            assert!(matches!(o, Outcome::Infra(ref s) if s.contains(id)), "{id}: {o:?}");
            assert_eq!((at.since(&m, KFAIL), at.since(&m, FAIL), at.since(&m, "DELETE /v1/locks/L1")), (0, 0, 1), "{id}");
            assert_eq!(c.skip.reason(ID), Some(Reason::LockHeld), "{id}: it rests");
        }
        kernel_answers(&m);
        m.answer(REPORT, 409, r#"{"error_id": "mail.not_waiting"}"#, false);
        let c = kernel_cfg(&m);
        let at = Mark::of(&m);
        assert_eq!(run_one(&client(&m), &c, &rechecker(), &w, &job()), Outcome::Done);
        assert_eq!(at.since(&m, KFAIL), 0);
        assert_eq!(c.skip.reason(ID), Some(Reason::Closed));
        // a job for another re-check (a frozen mail's, made by the module):
        // released unread, it rests, left to the filter that offers that one
        kernel_answers(&m);
        let input = json!({"worker": WORKER, "task": {"id": "rc9", "mail": "m1", "tries": 0, "limits": "module", "stored": stored()}, "inputs": [{"name": "eml", "object": "m1", "sha256": sha()}]});
        m.answer(JOB, 200, &input.to_string(), false);
        let c = kernel_cfg(&m);
        let at = Mark::of(&m);
        let (o, said) = job::tests::said(|| run_one(&client(&m), &c, &rechecker(), &w, &job()));
        assert!(matches!(o, Outcome::Infra(ref s) if s.contains("rc9")), "{o:?}");
        assert_eq!((at.since(&m, KFAIL), at.since(&m, REPORT), at.since(&m, "GET /v1/objects/m1/content"), at.since(&m, "DELETE /v1/locks/L1")), (0, 0, 0, 1));
        assert_eq!(c.skip.reason(ID), Some(Reason::Closed));
        assert!(said.iter().any(|l| l.contains("rc9") && l.contains("it rests") && !l.contains("afresh")), "{said:?}");
        // the earlier contract keeps its fail op for such a job
        let at = Mark::of(&m);
        assert_eq!(run_one(&client(&m), &cfg(), &rechecker(), &w, &job()), Outcome::Failed("drone.bad_input".into()));
        assert_eq!(at.since(&m, FAIL), 1);
        assert_eq!(bodies(&m, FAIL).last().unwrap()["status"], "failed");
        let _ = std::fs::remove_dir_all(&w);
    }
}
