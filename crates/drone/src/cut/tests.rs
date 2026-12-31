//! The cutter against the mock core, with a reader that hands out what it
//! was built with.

use super::reader::fake::Fake;
use super::reader::{Header, Texts, Warning};
use super::*;
use i3cm_core_client::mock::Mock;
use std::sync::Arc;
use crate::job::tests::Mark;

const EML: &[u8] = b"From: a@example.org\r\nSubject: Hallo\r\n\r\nHallo Welt\r\n";
const CUT_JOB: &str = "POST /v1/modules/mail/ops/cutJob";
const CUT_MAIL: &str = "POST /v1/modules/mail/ops/cutMail";
const FAIL_CUT: &str = "POST /v1/modules/mail/ops/failCut";

fn sha(b: &[u8]) -> String {
    child::hex(&Sha256::digest(b))
}

fn cfg() -> JobConfig {
    JobConfig {
        filter: "@mail:readyToCut".into(),
        events_filter: "@mail:needsCut".into(),
        worker: WORKER.into(),
        input_op: "mail:cutJob".into(),
        done_op: "mail:cutMail".into(),
        fail_op: "mail:failCut".into(),
        done_status: "done".into(),
        ttl: 600,
        budget: Duration::from_secs(30),
        attempts_attr: "cutTries".into(),
        max_attempts: 3,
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

fn job(id: &str) -> Granted {
    Granted { object: id.into(), lock: "L1".into(), expires_at: String::new() }
}

fn work(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("cut-test-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn input(id: &str, groups: u64, round: u64, last_key: Option<&str>, sha256: &str) -> String {
    let mut task = json!({"id": id, "groups": groups, "round": round, "receivedAt": "2026-12-01T10:00:09Z"});
    if let Some(k) = last_key {
        task["lastKey"] = json!(k);
    }
    json!({"worker": "mail-cut", "task": task, "inputs": [{"name": "eml", "object": "o1", "sha256": sha256}]}).to_string()
}

/// A mock with a mail `id` waiting for its first group.
fn setup(id: &str) -> Mock {
    let m = crate::job::test_mock();
    answers_on(&m, id);
    m
}

/// The answers of [`setup`], set anew on one mock.
fn answers_on(m: &Mock, id: &str) {
    m.answer(CUT_JOB, 200, &input(id, 0, 1, None, &sha(EML)), false);
    m.answer_bytes("GET /v1/objects/o1/content", 200, EML);
    m.answer(CUT_MAIL, 200, r#"{"done": false}"#, false);
    m.answer(FAIL_CUT, 200, "{}", false);
    m.answer("DELETE /v1/locks/L1", 200, "{}", false);
}

fn cutter(f: Fake) -> Cutter {
    Cutter::in_process(Arc::new(f), DEFAULT_MAX_MAIL)
}

fn bodies(m: &Mock, route: &str) -> Vec<Value> {
    m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
}

fn uploads(m: &Mock) -> usize {
    m.log().iter().filter(|l| l.starts_with("POST /upload/")).count()
}

fn lines(m: &Mock, route: &str) -> Vec<String> {
    m.log().into_iter().filter(|l| l.starts_with(route)).collect()
}

fn key(id: &str, round: u64, group: usize) -> String {
    format!("cut:{id}:{}:{round}:{group}:mail-logic@0000000+f1", sha(EML))
}

#[test]
fn a_mail_without_parts_is_one_report_with_headers_and_texts() {
    let m = setup("c1");
    let w = work("one");
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &w, &job("c1"));
    assert_eq!(out, Outcome::Done, "{:?}", m.log());
    let b = bodies(&m, CUT_MAIL);
    assert_eq!(b.len(), 1);
    let b = &b[0];
    assert_eq!((b["id"].as_str(), b["group"].as_u64(), b.get("more")), (Some("c1"), Some(1), None));
    assert_eq!(b["sha256"], sha(EML));
    assert_eq!(b["idempotencyKey"], key("c1", 1, 1));
    assert_eq!(b["totals"], json!({"parts": 0, "nested": 0, "groups": 1}));
    assert_eq!(b["headers"]["subject"], "Hallo");
    assert_eq!(b["headers"]["messageId"], "m1@example.org");
    assert_eq!(b["headers"]["sentAt"], "2026-12-01T10:00:00Z");
    assert!(b["headers"].get("receivedAt").is_none(), "the module keeps the time the task gave");
    assert!(b["headers"].get("dateAsWritten").is_none());
    assert_eq!(b["texts"], json!({"txt": "Hallo Welt"}));
    assert_eq!((b["parts"].as_array().map(Vec::len), b["nested"].as_array().map(Vec::len)), (Some(0), Some(0)));
    assert!(b["tool"].as_str().unwrap().starts_with("i3cm-drone mail-cut "));
    assert_eq!(b["toolVersion"], "mail-logic@0000000+f1");
    assert!(b.get("status").is_none() && b.get("hint").is_none(), "no foreign fields");
    let sent = lines(&m, CUT_MAIL);
    assert!(sent[0].contains("lock=L1") && sent[0].contains("release=true") && sent[0].contains(&format!("idem={}", key("c1", 1, 1))), "{sent:?}");
    assert!(lines(&m, CUT_JOB)[0].contains("lock=L1") && !lines(&m, CUT_JOB)[0].contains("release=true"));
    assert!(bodies(&m, FAIL_CUT).is_empty());
    assert!(!w.join("cutting.json").exists() && !w.join("cut-c1").exists(), "mark and work files gone");
}

/// 30 nested mails with 5 parts each and 100 parts of the mail itself, handed
/// out in reverse.
fn many() -> Fake {
    let mut f = Fake::new();
    for k in 1..=30 {
        f = f.nested(&k.to_string(), format!("Subject: {k}\r\n\r\n{k}").as_bytes());
        for j in 1..=5 {
            f = f.part(&format!("{k}.{j}"), format!("part {k}.{j}").as_bytes());
        }
    }
    for k in 31..=130 {
        f = f.part(&k.to_string(), format!("part {k}").as_bytes());
    }
    f.entries.reverse();
    f
}

#[test]
fn many_parts_go_in_groups_and_no_nested_mail_after_its_parts() {
    let m = setup("c2");
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(many()), &work("many"), &job("c2"));
    assert_eq!(out, Outcome::Done, "{:?}", bodies(&m, FAIL_CUT));
    let b = bodies(&m, CUT_MAIL);
    let n = b.len();
    assert!(n >= 3, "{n}");
    assert_eq!(b[0]["totals"], json!({"parts": 250, "nested": 30, "groups": n}));
    let mut group_of = std::collections::HashMap::new();
    let (mut parts, mut nested) = (0, 0);
    for (i, g) in b.iter().enumerate() {
        assert_eq!(g["group"].as_u64(), Some(i as u64 + 1));
        assert_eq!(g["idempotencyKey"], key("c2", 1, i + 1));
        assert_eq!(g.get("more").is_some(), i + 1 < n, "more on all but the last");
        assert_eq!(g.get("headers").is_some(), i == 0, "headers in group 1 only");
        let (p, ne) = (g["parts"].as_array().unwrap(), g["nested"].as_array().unwrap());
        assert!(p.len() <= 100 && ne.len() <= 20, "group {}: {} parts, {} nested", i + 1, p.len(), ne.len());
        parts += p.len();
        nested += ne.len();
        for e in ne {
            group_of.insert(e["path"].as_str().unwrap().to_string(), i);
            assert!(e["filename"].as_str().unwrap().ends_with(".eml") && e["headers"]["subject"].is_string() && e["texts"]["txt"].is_string());
        }
        for e in p {
            let path = e["path"].as_str().unwrap();
            if let Some((outer, _)) = path.split_once('.') {
                assert!(group_of.get(outer).is_some_and(|gi| *gi <= i), "{path} before its nested mail");
            }
            assert!(e["ticket"].as_str().unwrap().starts_with("tk_") && e["sha256"].as_str().unwrap().len() == 64);
        }
    }
    assert_eq!((parts, nested), (250, 30));
    let sent = lines(&m, CUT_MAIL);
    assert_eq!(sent.iter().filter(|l| l.contains("release=true")).count(), 1);
    assert!(sent.last().unwrap().contains("release=true"));
}

#[test]
fn a_cut_goes_on_after_the_groups_the_module_has() {
    let m = setup("c3");
    let all = {
        let m0 = setup("c3");
        run_one(&Client::new(&m0.base(), "t"), &cfg(), &cutter(many()), &work("cont0"), &job("c3"));
        bodies(&m0, CUT_MAIL)
    };
    m.answer(CUT_JOB, 200, &input("c3", 2, 1, Some(&key("c3", 1, 2)), &sha(EML)), false);
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(many()), &work("cont"), &job("c3"));
    assert_eq!(out, Outcome::Done);
    let b = bodies(&m, CUT_MAIL);
    assert_eq!(b.len(), all.len() - 2, "two groups skipped");
    assert_eq!(b[0]["group"], 3);
    assert_eq!(b[0]["idempotencyKey"], key("c3", 1, 3));
    assert!(b[0].get("headers").is_none() && b[0].get("totals").is_none());
    let paths = |v: &Value| v["parts"].as_array().unwrap().iter().chain(v["nested"].as_array().unwrap()).map(|e| e["path"].as_str().unwrap().to_string()).collect::<Vec<_>>();
    assert_eq!(paths(&b[0]), paths(&all[2]), "the same groups");
    // another reading: the module starts again, nothing is reported
    let m = setup("c3b");
    m.answer(CUT_JOB, 200, &input("c3b", 2, 1, Some(&format!("cut:c3b:{}:1:2:mail-logic@1111111+f1", sha(EML))), &sha(EML)), false);
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(many()), &work("cont2"), &job("c3b"));
    assert_eq!(out, Outcome::Retry("cut.parser_changed".into()));
    let f = &bodies(&m, FAIL_CUT)[0];
    assert_eq!((f["status"].as_str(), f["errorId"].as_str()), (Some("restart"), Some("cut.parser_changed")));
    assert!(bodies(&m, CUT_MAIL).is_empty() && uploads(&m) == 0);
    // more groups at the module than this reading gives
    let m = setup("c3c");
    m.answer(CUT_JOB, 200, &input("c3c", 1, 1, Some(&key("c3c", 1, 1)), &sha(EML)), false);
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &work("cont3"), &job("c3c")), Outcome::Retry("cut.parser_changed".into()));
}

#[test]
fn long_texts_go_as_tickets_and_very_long_ones_are_cut() {
    let m = setup("c4");
    let mut f = Fake::new();
    f.top.texts = Texts { txt: Some("x".repeat(1 << 20)), html: Some(format!("<p>{}</p>", "y".repeat(child::TEXT_MAX))) };
    let client = Client::new(&m.base(), "t");
    let (out, said) = i3cm_tickets::capture(|| run_one(&client, &cfg(), &cutter(f), &work("texts"), &job("c4")));
    assert_eq!(out, Outcome::Done);
    let b = &bodies(&m, CUT_MAIL)[0];
    let txt = b["texts"]["txt"]["ticket"].as_str().expect("txt as ticket");
    assert_eq!(m.assembled(txt).len(), 1 << 20);
    let html = b["texts"]["html"]["ticket"].as_str().expect("html as ticket");
    assert_eq!(m.assembled(html).len(), child::TEXT_MAX);
    assert_eq!(b["warnings"][0]["errorId"], "cut.text_truncated");
    // the module reads text tickets without taking them
    assert_eq!(said.iter().filter(|l| l.contains("text ticket, read by mail without consuming")).count(), 2, "{said:?}");
}

#[test]
fn an_original_that_differs_from_its_hash_is_retried() {
    let m = setup("c5");
    m.answer(CUT_JOB, 200, &input("c5", 0, 1, None, &"00".repeat(32)), false);
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &work("sha"), &job("c5"));
    assert_eq!(out, Outcome::Retry("drone.input_changed".into()));
    let f = &bodies(&m, FAIL_CUT)[0];
    assert_eq!((f["status"].as_str(), f["errorId"].as_str()), (Some("retry"), Some("drone.input_changed")));
    assert!(f.get("hint").is_none());
    assert!(lines(&m, FAIL_CUT)[0].contains("release=true"));
    // the third attempt goes as failed
    m.answer("GET /v1/objects/c5", 200, r#"{"parts": [{"type": "mail:Mail", "attributes": {"cutTries": 2}}]}"#, false);
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &work("sha"), &job("c5"));
    assert_eq!(out, Outcome::Failed("drone.input_changed".into()));
}

#[test]
fn an_original_whose_content_answers_404_naming_it_is_gone_and_nothing_is_reported() {
    // kernel 0.13.0-alpha.4: an original the account cannot see answers
    // its content so, as one that is gone
    let m = setup("c6");
    m.answer_bytes("GET /v1/objects/o1/content", 404, br#"{"error_id":"object.not_found","params":{"id":"o1"}}"#);
    let c = cfg();
    let out = run_one(&Client::new(&m.base(), "t"), &c, &cutter(Fake::new()), &work("gone"), &job("c6"));
    assert!(matches!(&out, Outcome::Skipped(w) if w.starts_with(job::GONE)), "{out:?}");
    assert!(bodies(&m, FAIL_CUT).is_empty() && bodies(&m, CUT_MAIL).is_empty(), "nothing reported");
    assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "the lock goes back");
    assert_eq!(c.skip.reason("c6"), Some(Reason::Gone));
    // on the kernel's path, too
    let m = setup("c6");
    m.answer_bytes("GET /v1/objects/o1/content", 404, br#"{"error_id":"object.not_found","params":{"id":"o1"}}"#);
    let c = kernel_cfg(&m);
    let out = run_one(&Client::new(&m.base(), "t"), &c, &cutter(Fake::new()), &work("gone"), &job("c6"));
    assert!(matches!(&out, Outcome::Skipped(w) if w.starts_with(job::GONE)), "{out:?}");
    assert!(m.bodies("POST /v1/objects/c6/fail").is_empty() && bodies(&m, FAIL_CUT).is_empty(), "nothing reported");
    // another object named, or none: a refusal as before (reported)
    for other in [&br#"{"error_id":"object.not_found","params":{"id":"o2"}}"#[..], br#"{"error_id":"object.not_found"}"#] {
        let m = setup("c6");
        m.answer_bytes("GET /v1/objects/o1/content", 404, other);
        let c = cfg();
        let out = run_one(&Client::new(&m.base(), "t"), &c, &cutter(Fake::new()), &work("gone"), &job("c6"));
        assert_eq!(out, Outcome::Failed("object.not_found".into()));
        assert_eq!(bodies(&m, FAIL_CUT).len(), 1);
        assert_ne!(c.skip.reason("c6"), Some(Reason::Gone));
    }
}

#[test]
fn unparsable_too_large_not_waiting_and_out_of_order() {
    // the reader cannot read it: failed
    let m = setup("c6");
    let mut f = Fake::new();
    f.error = Some(Warning::new("mail.unparsable", "no header block"));
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(f), &work("c6"), &job("c6")), Outcome::Failed("mail.unparsable".into()));
    assert_eq!(bodies(&m, FAIL_CUT)[0]["status"], "failed");
    // over --max-mail-size, by the object's size or while downloading
    for meta in [Some(r#"{"content": {"size": 4096}}"#), None] {
        let m = setup("c6b");
        if let Some(b) = meta {
            m.answer("GET /v1/objects/o1", 200, b, false);
        }
        let c = Cutter::in_process(Arc::new(Fake::new()), 10);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &c, &work("c6b"), &job("c6b")), Outcome::Failed("cut.too_large".into()));
        assert_eq!(bodies(&m, FAIL_CUT)[0]["errorId"], "cut.too_large");
        assert_eq!(meta.is_some(), !m.log().iter().any(|l| l.starts_with("GET /v1/objects/o1/content")), "no download when the size is known");
    }
    // not waiting any more: nothing reported, the lock freed
    let m = setup("c6c");
    m.answer(CUT_JOB, 409, r#"{"error_id": "mail.not_waiting"}"#, false);
    let c = cfg();
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &c, &cutter(Fake::new()), &work("c6c"), &job("c6c")), Outcome::Done);
    assert!(bodies(&m, FAIL_CUT).is_empty() && bodies(&m, CUT_MAIL).is_empty());
    assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
    assert_eq!(c.skip.reason("c6c"), Some(Reason::Closed));
    // out of order: the tickets are forgotten, the lock freed, nothing reported
    let m = setup("c6d");
    m.answer(CUT_MAIL, 409, r#"{"error_id": "mail.cut_out_of_order"}"#, false);
    let client = Client::new(&m.base(), "t");
    let (out, said) = i3cm_tickets::capture(|| run_one(&client, &cfg(), &cutter(Fake::new().part("2", b"x")), &work("c6d"), &job("c6d")));
    assert!(matches!(out, Outcome::Infra(ref s) if s.contains("mail.cut_out_of_order")), "{out:?}");
    assert!(bodies(&m, FAIL_CUT).is_empty());
    assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(!std::env::temp_dir().join(format!("cut-test-c6d-{}", std::process::id())).join("pending.cut").join("c6d.json").exists());
}

#[test]
fn a_report_after_a_lost_answer_goes_again_with_the_same_key_and_tickets() {
    let m = setup("c7");
    m.answer(CUT_MAIL, 503, r#"{"error_id": "server.busy"}"#, false);
    let w = work("lost");
    let f = Fake::new().part("2", b"PDF").nested("3", b"Subject: n\r\n\r\nn");
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(f.clone()), &w, &job("c7"));
    assert!(matches!(out, Outcome::Infra(_)), "{out:?}");
    assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
    assert!(w.join("pending.cut").join("c7.json").exists());
    let first = m.bodies(CUT_MAIL).last().unwrap().clone();
    let ups = uploads(&m);
    assert_eq!(ups, 2);
    m.answer(CUT_MAIL, 200, r#"{"done": true, "warnings": ["mail.cannot_freeze"]}"#, false);
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(f), &w, &job("c7"));
    assert_eq!(out, Outcome::Done);
    assert_eq!(m.bodies(CUT_MAIL).last().unwrap(), &first, "the same body");
    assert_eq!(uploads(&m), ups, "no new tickets");
    assert!(lines(&m, CUT_MAIL).iter().all(|l| l.contains(&format!("idem={}", key("c7", 1, 1)))));
    assert!(!w.join("pending.cut").join("c7.json").exists());
}

#[test]
fn a_report_into_a_protected_room_goes_again_with_the_same_key_and_tickets() {
    let m = setup("c8");
    m.answer(CUT_MAIL, 403, r#"{"error_id": "room.protected", "description": "the room is protected"}"#, false);
    let w = work("protected");
    let f = Fake::new().part("2", b"PDF");
    let c = cfg();
    let out = run_one(&Client::new(&m.base(), "t"), &c, &cutter(f.clone()), &w, &job("c8"));
    assert!(matches!(&out, Outcome::Infra(s) if job::is_protected(s) && !s.starts_with(job::DENIED)), "{out:?}");
    assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
    assert!(m.bodies(FAIL_CUT).is_empty(), "nothing reported");
    assert_eq!(c.skip.reason("c8"), Some(Reason::Protected));
    assert!(w.join("pending.cut").join("c8.json").exists(), "the report is kept");
    let first = m.bodies(CUT_MAIL).last().unwrap().clone();
    let ups = uploads(&m);
    m.answer(CUT_MAIL, 200, r#"{"done": true}"#, false);
    let out = run_one(&Client::new(&m.base(), "t"), &c, &cutter(f), &w, &job("c8"));
    assert_eq!(out, Outcome::Done);
    assert_eq!(m.bodies(CUT_MAIL).last().unwrap(), &first, "the same body");
    assert_eq!(uploads(&m), ups, "no new upload");
    assert!(lines(&m, CUT_MAIL).iter().all(|l| l.contains(&format!("idem={}", key("c8", 1, 1)))));
    assert!(m.bodies(FAIL_CUT).is_empty());
}

#[test]
fn refusals_of_a_report() {
    let run = |id: &str, answer: &str| {
        let m = setup(id);
        m.answer(CUT_MAIL, 409, answer, false);
        let o = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new().part("2", b"x")), &work(id), &job(id));
        (o, bodies(&m, FAIL_CUT).first().cloned(), m)
    };
    let (o, f, _) = run("r1", r#"{"error_id": "mail.cut_incomplete"}"#);
    assert_eq!((o, f.unwrap()["status"].clone()), (Outcome::Retry("mail.cut_incomplete".into()), json!("retry")));
    let (o, f, _) = run("r2", r#"{"error_id": "mail.cut_too_large"}"#);
    assert_eq!((o, f.unwrap()["status"].clone()), (Outcome::Failed("mail.cut_too_large".into()), json!("failed")));
    let (o, f, _) = run("r3", r#"{"error_id": "mail.bad_params"}"#);
    assert_eq!((o, f.unwrap()["status"].clone()), (Outcome::Failed("mail.bad_params".into()), json!("failed")));
    let (o, f, _) = run("r4", r#"{"error_id": "mail.cut_stale_round"}"#);
    assert!(matches!(o, Outcome::Infra(_)) && f.is_none());
    let (o, f, _) = run("r5", r#"{"error_id": "mail.not_cutter"}"#);
    assert!(matches!(o, Outcome::Stop(_)) && f.is_none(), "{o:?}");
    let (o, f, _) = run("r6", r#"{"error_id": "mail.cut_failed"}"#);
    assert!(o == Outcome::Done && f.is_none());
    let (o, f, _) = run("r7", r#"{"error_id": "idempotency.conflict"}"#);
    assert!(matches!(o, Outcome::Infra(_)) && f.is_none());
    // a passing refusal: sent once more, then the lock is freed
    let (o, f, m) = run("r8", r#"{"error_id": "lock.held"}"#);
    assert!(matches!(o, Outcome::Infra(_)) && f.is_none());
    assert_eq!(m.bodies(CUT_MAIL).len(), 2);
    assert!(std::env::temp_dir().join(format!("cut-test-r8-{}", std::process::id())).join("pending.cut").join("r8.json").exists(), "kept for the next run");
    // rights refused on one mail: that mail only, counted as a denial
    let m = setup("r9");
    m.answer(CUT_JOB, 404, r#"{"error_id": "rights.denied"}"#, false);
    let o = run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &work("r9"), &job("r9"));
    assert!(matches!(&o, Outcome::Infra(m) if m.starts_with(job::DENIED)), "{o:?}");
    let (o, f, _) = run("r9b", r#"{"error_id": "rights.denied"}"#);
    assert!(f.is_none() && matches!(&o, Outcome::Infra(m) if m.starts_with(job::DENIED)), "{o:?}");
    // the module says the mail changed: a retry, counted, not a loop
    let (o, f, _) = run("r11", r#"{"error_id": "mail.content_changed"}"#);
    assert_eq!((o, f.unwrap()["status"].clone()), (Outcome::Retry("mail.content_changed".into()), json!("retry")));
    // a foreign worker
    let m = setup("r10");
    m.answer(CUT_JOB, 200, &input("r10", 0, 1, None, &sha(EML)).replace("mail-cut", "tnef"), false);
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &work("r10"), &job("r10")), Outcome::Failed("drone.worker_mismatch".into()));
}

#[test]
fn a_mark_left_by_a_crash_reports_the_mail_at_start() {
    let w = work("mark");
    std::fs::create_dir_all(&w).unwrap();
    std::fs::write(w.join("cutting.json"), r#"{"id": "c8"}"#).unwrap();
    let m = crate::job::test_mock();
    m.answer("POST /v1/locks", 200, r#"{"lock": "L9", "objects": ["c8"]}"#, false);
    m.answer(FAIL_CUT, 200, "{}", false);
    assert_eq!(recover(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &w), None);
    let f = &bodies(&m, FAIL_CUT)[0];
    assert_eq!((f["id"].as_str(), f["status"].as_str(), f["errorId"].as_str()), (Some("c8"), Some("retry"), Some("cut.crashed")));
    assert!(lines(&m, FAIL_CUT)[0].contains("lock=L9") && lines(&m, FAIL_CUT)[0].contains("release=true"));
    assert!(!w.join("cutting.json").exists());
    // the core not reachable: the mark stays
    std::fs::write(w.join("cutting.json"), r#"{"id": "c8"}"#).unwrap();
    assert_eq!(recover(&Client::new("http://127.0.0.1:1", "t"), &cfg(), &cutter(Fake::new()), &w), None);
    assert!(w.join("cutting.json").exists());
    // someone else holds it: left alone
    m.answer("POST /v1/locks", 409, r#"{"error_id": "lock.held"}"#, false);
    assert_eq!(recover(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &w), None);
    assert!(!w.join("cutting.json").exists());
    assert_eq!(bodies(&m, FAIL_CUT).len(), 1);
    // the module speaks the order contract: the drone stops, the mark stays
    for refusal in ["mail.report_to_kernel", "mail.too_many_restarts"] {
        std::fs::write(w.join("cutting.json"), r#"{"id": "c8"}"#).unwrap();
        m.answer("POST /v1/locks", 200, r#"{"lock": "L9", "objects": ["c8"]}"#, false);
        m.answer("DELETE /v1/locks/L9", 200, "{}", false);
        m.answer(FAIL_CUT, 409, &format!(r#"{{"error_id": "{refusal}"}}"#), false);
        let at = Mark::of(&m);
        let o = recover(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &w);
        assert!(o.as_deref().is_some_and(|s| s.contains(refusal) && s.contains("mail-cut-order")), "{refusal}: {o:?}");
        assert!(w.join("cutting.json").exists(), "{refusal}");
        assert_eq!((at.since(&m, FAIL_CUT), at.since(&m, "DELETE /v1/locks/L9")), (1, 1), "{refusal}");
    }
    let _ = std::fs::remove_dir_all(&w);
}

#[test]
fn nested_mails_carry_name_size_hash_headers_and_texts() {
    let m = setup("c9");
    let mut f = Fake::new().nested("2", b"Subject: inner\r\n\r\ninner");
    if let reader::fake::Entry::Nested { header, texts, .. } = &mut f.entries[0] {
        *header = Header { subject: Some("inner".into()), date_as_written: Some("gestern".into()), ..Header::default() };
        *texts = Texts { txt: None, html: Some("h".repeat(70 << 10)) };
    }
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(f), &work("c9"), &job("c9")), Outcome::Done);
    let n = &bodies(&m, CUT_MAIL)[0]["nested"][0];
    assert_eq!((n["path"].as_str(), n["filename"].as_str()), (Some("2"), Some("attachment-2.eml")));
    let raw: &[u8] = b"Subject: inner\r\n\r\ninner";
    assert_eq!((n["size"].as_u64(), n["sha256"].as_str()), (Some(raw.len() as u64), Some(sha(raw).as_str())));
    assert_eq!(m.assembled(n["ticket"].as_str().unwrap()), b"Subject: inner\r\n\r\ninner");
    assert_eq!(n["headers"]["dateAsWritten"], "gestern", "kept without sentAt");
    assert!(n["texts"]["html"]["ticket"].is_string() && n["texts"].get("txt").is_none());
}

#[test]
fn keys_and_tasks() {
    assert_eq!(key_rev("cut:m1:abc:2:3:mail-logic@1+f1"), Some("mail-logic@1+f1"));
    assert_eq!(key_rev("job:m1"), None);
    let given = format!("sha256:{}", "AB".repeat(32));
    let t = task_of(&serde_json::from_str(&input("m1", 0, 2, None, &given)).unwrap(), "m1").unwrap();
    assert_eq!((t.round, t.sha256.as_str(), t.sha_hex.as_str()), (2, given.as_str(), "ab".repeat(32).as_str()));
    let k = group_key("m1", &t, 3, "mail-logic@1+f1");
    assert_eq!(k, format!("cut:m1:{given}:2:3:mail-logic@1+f1"));
    assert_eq!(key_rev(&k), Some("mail-logic@1+f1"));
    assert!(task_of(&serde_json::from_str(&input("m2", 0, 1, None, &sha(EML))).unwrap(), "m1").is_err(), "another mail");
    assert!(matches!(task_of(&serde_json::from_str(&input("m1", 0, 0, None, &sha(EML))).unwrap(), "m1"), Err(End::Infra(_))), "no round: not failed");
    assert!(matches!(task_of(&serde_json::from_str(&input("m1", 0, 1, None, "xyz")).unwrap(), "m1"), Err(End::Fail(Status::Failed, ..))));
}

#[test]
fn a_kept_report_the_module_took_is_dropped_without_forgetting_its_parts() {
    // group 1 of two went through, its answer was lost: the module has it
    let w = work("taken");
    let mut f = Fake::new();
    for k in 1..=101 {
        f = f.part(&k.to_string(), b"x");
    }
    let m = setup("c10");
    m.answer(CUT_MAIL, 503, r#"{"error_id": "server.busy"}"#, false);
    run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(f.clone()), &w, &job("c10"));
    assert!(w.join("pending.cut").join("c10.json").exists());
    let m = setup("c10");
    m.answer(CUT_JOB, 200, &input("c10", 1, 1, Some(&key("c10", 1, 1)), &sha(EML)), false);
    let client = Client::new(&m.base(), "t");
    let (out, said) = i3cm_tickets::capture(|| run_one(&client, &cfg(), &cutter(f), &w, &job("c10")));
    assert_eq!(out, Outcome::Done);
    assert!(said.is_empty(), "the parts were taken: {said:?}");
    let b = bodies(&m, CUT_MAIL);
    assert_eq!((b.len(), b[0]["group"].as_u64()), (1, Some(2)));
    assert!(!w.join("pending.cut").join("c10.json").exists());
}

#[test]
fn the_hash_goes_back_as_the_module_gave_it() {
    let given = format!("sha256:{}", sha(EML).to_ascii_uppercase());
    let m = setup("c11");
    m.answer(CUT_JOB, 200, &input("c11", 0, 1, None, &given), false);
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &work("c11"), &job("c11")), Outcome::Done, "{:?}", m.log());
    let b = &bodies(&m, CUT_MAIL)[0];
    assert_eq!(b["sha256"], json!(given));
    assert_eq!(b["idempotencyKey"], format!("cut:c11:{given}:1:1:mail-logic@0000000+f1"));
}

#[test]
fn without_a_time_from_the_task_the_reader_s_goes() {
    let m = setup("c12");
    let mut i: Value = serde_json::from_str(&input("c12", 0, 1, None, &sha(EML))).unwrap();
    i["task"].as_object_mut().unwrap().remove("receivedAt");
    m.answer(CUT_JOB, 200, &i.to_string(), false);
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(Fake::new()), &work("c12"), &job("c12")), Outcome::Done);
    assert_eq!(bodies(&m, CUT_MAIL)[0]["headers"]["receivedAt"], "2026-12-01T10:00:05Z");
}

#[test]
fn warnings_go_with_the_group_of_their_entry() {
    let m = setup("c13");
    let mut f = Fake::new();
    for k in 1..=101 {
        f = f.part(&k.to_string(), b"x");
    }
    f = f.nested("200", b"Subject: n\r\n\r\nn");
    if let reader::fake::Entry::Nested { texts, .. } = &mut f.entries[101] {
        *texts = Texts { txt: Some("t".repeat(child::TEXT_MAX + 10)), html: None };
    }
    f.top.warnings = vec![Warning::new("mail.bad_date", "z")];
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(f), &work("c13"), &job("c13")), Outcome::Done);
    let b = bodies(&m, CUT_MAIL);
    assert_eq!(b.len(), 2);
    assert_eq!(b[0]["warnings"], json!([{"errorId": "mail.bad_date", "detail": "z"}]), "no path: group 1");
    assert_eq!(b[1]["nested"][0]["path"], "200");
    assert_eq!(b[1]["warnings"][0]["errorId"], "cut.text_truncated", "with the nested mail in group 2");
    assert!(b[1]["warnings"][0].get("path").is_none(), "the path stays in the drone");
}

#[test]
fn a_failed_cut_drops_the_report_kept_for_it() {
    let w = work("failkept");
    let f = Fake::new().part("2", b"PDF");
    let m = setup("c14");
    m.answer(CUT_MAIL, 503, r#"{"error_id": "server.busy"}"#, false);
    run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(f.clone()), &w, &job("c14"));
    assert!(w.join("pending.cut").join("c14.json").exists());
    let m = setup("c14");
    m.answer("GET /v1/objects/o1", 200, r#"{"content": {"size": 4096}}"#, false);
    let client = Client::new(&m.base(), "t");
    let (out, said) = i3cm_tickets::capture(|| run_one(&client, &cfg(), &Cutter::in_process(Arc::new(f), 10), &w, &job("c14")));
    assert_eq!(out, Outcome::Failed("cut.too_large".into()));
    assert!(!w.join("pending.cut").join("c14.json").exists());
    assert!(said.iter().any(|l| l.contains("the cut ended before the kept report was answered")), "{said:?}");
}

#[test]
fn tickets_of_a_report_that_could_not_be_made_are_forgotten() {
    // the first upload goes, the second is refused for good
    let m = setup("c15");
    let w = work("c15");
    let f = Fake::new().part("2", b"PDF").part("3", b"DOC");
    m.queue("POST /upload/t1", 200, r#"{"ticket": "tk_q"}"#);
    m.answer("POST /upload/t1", 400, r#"{"error_id": "upload.bad"}"#, false);
    let client = Client::new(&m.base(), "t");
    let (out, said) = i3cm_tickets::capture(|| run_one(&client, &cfg(), &cutter(f), &w, &job("c15")));
    assert!(matches!(out, Outcome::Infra(_)), "{out:?}");
    assert!(said.iter().any(|l| l.contains("the report could not be made")), "{said:?}");
    assert!(!w.join("pending.cut").join("c15.json").exists());
}

#[test]
fn a_stop_between_groups_keeps_them_and_the_next_run_goes_on() {
    let m = setup("c11");
    let w = work("stop");
    let c = Client::new(&m.base(), "t");
    let mut first = cutter(many());
    first.stop_after = Some(1);
    let out = run_one(&c, &cfg(), &first, &w, &job("c11"));
    assert!(matches!(out, Outcome::Infra(ref s) if s.contains("stops after group 1")), "{out:?}");
    let b = bodies(&m, CUT_MAIL);
    assert_eq!(b.len(), 1, "group 1 only");
    assert!(bodies(&m, FAIL_CUT).is_empty(), "a stop is no failure");
    assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")), "the lock is freed");
    assert!(!w.join("cutting.json").exists(), "no mark: the next start counts no crash");
    assert!(Pending::load(&w, "c11").is_none(), "nothing kept: group 1 was answered");
    // The next run: the module has group 1, the drone goes on with group 2.
    m.answer(CUT_JOB, 200, &input("c11", 1, 1, Some(&key("c11", 1, 1)), &sha(EML)), false);
    let out = run_one(&c, &cfg(), &cutter(many()), &w, &job("c11"));
    assert_eq!(out, Outcome::Done, "{:?}", bodies(&m, FAIL_CUT));
    let b = bodies(&m, CUT_MAIL);
    assert!(b.len() >= 3, "{}", b.len());
    assert_eq!(b[1]["group"].as_u64(), Some(2), "goes on with group 2");
    assert_eq!(b[1]["idempotencyKey"], key("c11", 1, 2));
    assert!(bodies(&m, FAIL_CUT).is_empty());
}

#[test]
fn a_stop_before_reading_reads_nothing() {
    let m = setup("c12");
    let c = cutter(Fake::new());
    c.stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let out = run_one(&Client::new(&m.base(), "t"), &cfg(), &c, &work("stop0"), &job("c12"));
    assert!(matches!(out, Outcome::Infra(_)), "{out:?}");
    assert!(!m.log().iter().any(|l| l.contains("/content")), "no download");
    assert!(bodies(&m, CUT_MAIL).is_empty() && bodies(&m, FAIL_CUT).is_empty());
    assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
}

#[test]
fn work_dirs_of_earlier_runs_go_at_start() {
    let w = std::env::temp_dir().join(format!("cut-clear-{}", std::process::id()));
    for d in ["cut-m1", "recheck-m2", "unpack-r3"] {
        std::fs::create_dir_all(w.join(d)).unwrap();
        std::fs::write(w.join(d).join("x"), b"x").unwrap();
    }
    std::fs::write(w.join("cut-file"), b"not a dir").unwrap();
    clear_work(&w);
    assert!(!w.join("cut-m1").exists() && !w.join("recheck-m2").exists());
    assert!(w.join("unpack-r3").exists() && w.join("cut-file").exists(), "only cut and recheck dirs");
    let _ = std::fs::remove_dir_all(&w);
}

/// mail's order contract: the cut is `mail:CutRecord`, failed attempts go to
/// the kernel; only a restart goes to `failCut`.
fn kernel_cfg(m: &Mock) -> JobConfig {
    let route = job::FailRoute { base: m.base(), token: job::FailToken::Fixed("t".into()), idempotent: false };
    JobConfig { fail_with: job::FailWith::Kernel, fail_type: "mail:CutRecord".into(), fail_route: Some(Arc::new(route)), attempts_attr: String::new(), max_attempts: 0, ..cfg() }
}

fn kfail(id: &str) -> String {
    format!("POST /v1/objects/{id}/fail")
}

fn kernel_answer(failed: bool) -> String {
    json!({"attempts": 1, "retries": 3, "failed": failed, "counted": true}).to_string()
}

/// The answers of [`setup`] for `id` on one mock, the kernel's `fail`
/// (not the last attempt) included.
fn kernel_answers(m: &Mock, id: &str) {
    answers_on(m, id);
    m.answer(&kfail(id), 200, &kernel_answer(false), false);
}

#[test]
fn on_the_order_contract_failures_go_to_the_kernel() {
    let m = crate::job::test_mock();
    let run = |c: &Cutter, id: &str| {
        let w = work(id);
        let o = run_one(&Client::new(&m.base(), "t"), &kernel_cfg(&m), c, &w, &job(id));
        let _ = std::fs::remove_dir_all(&w);
        o
    };
    // done: the groups, no fail of any kind
    kernel_answers(&m, "k1");
    let at = Mark::of(&m);
    assert_eq!(run(&cutter(Fake::new()), "k1"), Outcome::Done);
    assert_eq!((at.since(&m, CUT_MAIL), at.since(&m, FAIL_CUT), at.since(&m, &kfail("k1"))), (1, 0, 0));
    // a mail the reader cannot read: final
    kernel_answers(&m, "k2");
    m.answer(&kfail("k2"), 200, &kernel_answer(true), false);
    let mut f = Fake::new();
    f.error = Some(Warning::new("mail.unparsable", "no header block"));
    let at = Mark::of(&m);
    assert_eq!(run(&cutter(f), "k2"), Outcome::Failed("mail.unparsable".into()));
    assert_eq!((at.since(&m, FAIL_CUT), at.since(&m, &kfail("k2"))), (0, 1), "no failCut");
    let b = &bodies(&m, &kfail("k2"))[0];
    assert_eq!((b["type"].as_str(), b["final"].as_bool()), (Some("mail:CutRecord"), Some(true)));
    assert!(b["message"].as_str().unwrap().starts_with("mail.unparsable: "), "{b}");
    assert!(b["tool"].as_str().unwrap().starts_with("i3cm-drone mail-cut ") && b["toolVersion"] == json!("mail-logic@0000000+f1"), "{b}");
    let log = m.log();
    let pos = |p: &str| log.iter().rposition(|l| l.starts_with(p)).unwrap_or_else(|| panic!("{p}: {log:?}"));
    assert!(pos(&kfail("k2")) < pos("DELETE /v1/locks/L1"), "reported under the lock: {log:?}");
    // passing: another original than the job names, a refusal the module
    // counts, a changed mail; never final, never failCut
    for (id, answer) in [("k3", None), ("k4", Some(r#"{"error_id": "mail.cut_incomplete"}"#)), ("k5", Some(r#"{"error_id": "mail.content_changed"}"#))] {
        kernel_answers(&m, id);
        if id == "k3" {
            m.answer(CUT_JOB, 200, &input(id, 0, 1, None, &"00".repeat(32)), false);
        }
        if let Some(a) = answer {
            m.answer(CUT_MAIL, 409, a, false);
        }
        let at = Mark::of(&m);
        let o = run(&cutter(Fake::new().part("2", b"x")), id);
        assert!(matches!(o, Outcome::Retry(_)), "{id}: {o:?}");
        assert_eq!((at.since(&m, FAIL_CUT), at.since(&m, &kfail(id))), (0, 1), "{id}");
        assert_eq!(bodies(&m, &kfail(id))[0]["final"], false, "{id}");
    }
    // a crashed child: not final
    kernel_answers(&m, "k6");
    let mut c = cutter(Fake::new());
    c.reading = Reading::Crash("signal 9".into());
    assert_eq!(run(&c, "k6"), Outcome::Retry("cut.crashed".into()));
    assert_eq!(bodies(&m, &kfail("k6"))[0]["final"], false);
    // the kernel's last attempt: failed, the kept report dropped
    let w = work("k7");
    kernel_answers(&m, "k7");
    m.answer(CUT_MAIL, 503, r#"{"error_id": "server.busy"}"#, false);
    run_one(&Client::new(&m.base(), "t"), &kernel_cfg(&m), &cutter(Fake::new().part("2", b"x")), &w, &job("k7"));
    assert!(w.join("pending.cut").join("k7.json").exists());
    kernel_answers(&m, "k7");
    m.answer("GET /v1/objects/o1", 200, r#"{"content": {"size": 4096}}"#, false);
    m.answer(&kfail("k7"), 200, &kernel_answer(true), false);
    let at = Mark::of(&m);
    let (o, said) = i3cm_tickets::capture(|| run_one(&Client::new(&m.base(), "t"), &kernel_cfg(&m), &Cutter::in_process(Arc::new(Fake::new().part("2", b"x")), 10), &w, &job("k7")));
    assert_eq!(o, Outcome::Failed("cut.too_large".into()));
    assert_eq!((at.since(&m, FAIL_CUT), at.since(&m, &kfail("k7"))), (0, 1));
    assert_eq!(bodies(&m, &kfail("k7")).last().unwrap()["final"], true);
    assert!(!w.join("pending.cut").join("k7.json").exists());
    assert!(said.iter().any(|l| l.contains("the cut ended before the kept report was answered")), "{said:?}");
    let _ = std::fs::remove_dir_all(&w);
}

/// The job of a mail whose groups were read by another revision: the
/// drone asks for a restart.
fn restart_job(m: &Mock, id: &str) {
    m.answer(CUT_JOB, 200, &input(id, 2, 4, Some(&format!("cut:{id}:{}:4:2:mail-logic@1111111+f1", sha(EML))), &sha(EML)), false);
}

#[test]
fn on_the_order_contract_a_restart_stays_with_failcut() {
    let m = crate::job::test_mock();
    let w = work("krestart");
    // another reading: failCut restart, no kernel fail
    kernel_answers(&m, "k8");
    restart_job(&m, "k8");
    let at = Mark::of(&m);
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &kernel_cfg(&m), &cutter(many()), &w, &job("k8")), Outcome::Retry("cut.parser_changed".into()));
    assert_eq!((at.since(&m, FAIL_CUT), at.since(&m, &kfail("k8"))), (1, 0));
    let f = bodies(&m, FAIL_CUT).last().cloned().unwrap();
    assert_eq!((f["status"].as_str(), f["errorId"].as_str()), (Some("restart"), Some("cut.parser_changed")));
    // too many restarts, or the module wants the kernel: the attempt goes there
    for (id, refusal) in [("k9", "mail.too_many_restarts"), ("k9b", "mail.report_to_kernel")] {
        kernel_answers(&m, id);
        restart_job(&m, id);
        m.answer(FAIL_CUT, 409, &format!(r#"{{"error_id": "{refusal}"}}"#), false);
        let at = Mark::of(&m);
        assert_eq!(run_one(&Client::new(&m.base(), "t"), &kernel_cfg(&m), &cutter(many()), &w, &job(id)), Outcome::Retry("cut.parser_changed".into()), "{refusal}");
        assert_eq!(at.since(&m, &kfail(id)), 1, "{refusal}");
        let b = &bodies(&m, &kfail(id))[0];
        assert_eq!(b["final"], false, "{refusal}");
        assert!(b["message"].as_str().unwrap().contains(refusal), "{b}");
    }
    // the restart refused because the lock is gone: nothing reported, the mail rests
    for (lost, st) in crate::job::tests::LOCK_LOST_ANSWERS {
        kernel_answers(&m, "k9c");
        restart_job(&m, "k9c");
        m.answer(FAIL_CUT, *st, &format!(r#"{{"error_id": "{lost}"}}"#), false);
        let c = kernel_cfg(&m);
        let at = Mark::of(&m);
        let o = run_one(&Client::new(&m.base(), "t"), &c, &cutter(many()), &w, &job("k9c"));
        assert!(matches!(o, Outcome::Infra(ref s) if s.contains(lost)), "{lost}: {o:?}");
        assert_eq!((at.since(&m, &kfail("k9c")), at.since(&m, "DELETE /v1/locks/L1")), (0, 1), "{lost}");
        assert_eq!(c.skip.reason("k9c"), Some(Reason::LockHeld), "{lost}");
    }
    let _ = std::fs::remove_dir_all(&w);
}

#[test]
fn the_earlier_contract_stops_against_a_module_of_the_order_contract() {
    let m = crate::job::test_mock();
    let w = work("kold");
    // failCut failed or retry, refused: the module wants the kernel; every
    // mail would end so, so the drone stops instead of passing it as closed
    for (id, refusal) in [("k10", "mail.report_to_kernel"), ("k10b", "mail.too_many_restarts")] {
        answers_on(&m, id);
        m.answer(FAIL_CUT, 409, &format!(r#"{{"error_id": "{refusal}"}}"#), false);
        let mut f = Fake::new();
        f.error = Some(Warning::new("mail.unparsable", "no header block"));
        let c = cfg();
        let at = Mark::of(&m);
        let o = run_one(&Client::new(&m.base(), "t"), &c, &cutter(f), &w, &job(id));
        assert!(matches!(o, Outcome::Stop(ref s) if s.contains(refusal) && s.contains("mail-cut-order")), "{refusal}: {o:?}");
        assert_eq!((at.since(&m, FAIL_CUT), at.since(&m, &kfail(id)), at.since(&m, "DELETE /v1/locks/L1")), (1, 0, 1), "{refusal}");
        assert_eq!(c.skip.reason(id), None, "{refusal}: not passed as closed");
    }
    // another 409 of the module still means closed
    answers_on(&m, "k10c");
    restart_job(&m, "k10c");
    m.answer(FAIL_CUT, 409, r#"{"error_id": "mail.not_waiting"}"#, false);
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &cfg(), &cutter(many()), &w, &job("k10c")), Outcome::Done);
    let _ = std::fs::remove_dir_all(&w);
}

#[test]
fn on_the_order_contract_a_lost_lock_a_closed_cut_or_a_crash_mark() {
    let m = crate::job::test_mock();
    let w = work("k11");
    for (id, st) in crate::job::tests::LOCK_LOST_ANSWERS {
        kernel_answers(&m, "k11");
        m.answer(CUT_MAIL, *st, &format!(r#"{{"error_id": "{id}"}}"#), false);
        let c = kernel_cfg(&m);
        let at = Mark::of(&m);
        let o = run_one(&Client::new(&m.base(), "t"), &c, &cutter(Fake::new()), &w, &job("k11"));
        assert!(matches!(o, Outcome::Infra(ref s) if s.contains(id)), "{id}: {o:?}");
        assert_eq!((at.since(&m, &kfail("k11")), at.since(&m, FAIL_CUT), at.since(&m, "DELETE /v1/locks/L1")), (0, 0, 1), "{id}");
        assert_eq!(c.skip.reason("k11"), Some(Reason::LockHeld), "{id}: it rests");
    }
    kernel_answers(&m, "k12");
    m.answer(CUT_JOB, 409, r#"{"error_id": "mail.not_waiting"}"#, false);
    let at = Mark::of(&m);
    assert_eq!(run_one(&Client::new(&m.base(), "t"), &kernel_cfg(&m), &cutter(Fake::new()), &w, &job("k12")), Outcome::Done);
    assert_eq!((at.since(&m, &kfail("k12")), at.since(&m, FAIL_CUT)), (0, 0));
    let _ = std::fs::remove_dir_all(&w);
    // the mark of a cut that died goes to the kernel at the next start
    let w = work("kmark");
    std::fs::create_dir_all(&w).unwrap();
    std::fs::write(w.join("cutting.json"), r#"{"id": "k13"}"#).unwrap();
    m.answer("POST /v1/locks", 200, r#"{"lock": "L9", "objects": ["k13"]}"#, false);
    m.answer(&kfail("k13"), 200, &kernel_answer(false), false);
    m.answer("DELETE /v1/locks/L9", 200, "{}", false);
    let at = Mark::of(&m);
    assert_eq!(recover(&Client::new(&m.base(), "t"), &kernel_cfg(&m), &cutter(Fake::new()), &w), None);
    assert_eq!((at.since(&m, &kfail("k13")), at.since(&m, FAIL_CUT)), (1, 0));
    let b = &bodies(&m, &kfail("k13"))[0];
    assert_eq!((b["final"].as_bool(), b["type"].as_str()), (Some(false), Some("mail:CutRecord")));
    assert!(b["message"].as_str().unwrap().starts_with("cut.crashed: "));
    assert!(!w.join("cutting.json").exists());
    let _ = std::fs::remove_dir_all(&w);
}
