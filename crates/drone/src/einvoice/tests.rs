use super::*;
use crate::dms_version::{Reading, Watch};
use crate::job::{FailRoute, FailToken};
use i3cm_core_client::mock::Mock;

const FIN: &str = "POST /v1/modules/dms/ops/finishEInvoice";
const KFAIL: &str = "POST /v1/objects/doc/fail";
const CONTENT: &str = "GET /v1/objects/doc/content";
const OBJ: &str = "GET /v1/objects/doc";
const ORDER: &str = "POST /v1/orders";
const DATA: &str = "procurement:EInvoiceData";

fn sha_hex(b: &[u8]) -> String {
    i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(b))
}

fn doc_body(content: &[u8], media_type: &str, extra: &[&str]) -> String {
    let h = sha_hex(content);
    let mut parts = vec![json!({"type": "dms:Document", "attributes": {}}), json!({"type": PENDING, "attributes": {"einvoiceSha256": h}})];
    parts.extend(extra.iter().map(|t| json!({"type": t, "attributes": {}})));
    json!({"id": "doc", "content": {"size": content.len(), "mediaType": media_type, "sha256": h}, "parts": parts}).to_string()
}

fn setup(content: &[u8], media_type: &str) -> (Mock, Client, EConfig) {
    let m = crate::job::test_mock();
    let mut c = Client::new(&m.base(), "tok");
    c.backoff = Duration::ZERO;
    let mut cfg = EConfig::new(FILTER);
    cfg.data_type = Some(DATA.into());
    cfg.fail.fail_route = Some(Arc::new(FailRoute { base: m.base(), token: FailToken::Fixed("t".into()), idempotent: false }));
    m.answer(OBJ, 200, &doc_body(content, media_type, &[]), false);
    m.answer_bytes(CONTENT, 200, content);
    m.answer(FIN, 200, r#"{"id":"doc","outcome":"found"}"#, false);
    m.answer(ORDER, 200, r#"{"results":[{}]}"#, false);
    m.answer(KFAIL, 200, &json!({"attempts": 1, "retries": 3, "failed": false, "counted": true}).to_string(), false);
    m.answer("DELETE /v1/locks/lk", 200, "{}", false);
    (m, c, cfg)
}

fn grant() -> Granted {
    Granted { object: "doc".into(), lock: "lk".into(), expires_at: String::new() }
}

fn go(c: &Client, cfg: &EConfig) -> Outcome {
    run_one(c, cfg, &grant(), &AtomicBool::new(false))
}

fn json_bodies(m: &Mock, route: &str) -> Vec<Value> {
    m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
}

fn released(m: &Mock) -> bool {
    m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk "))
}

fn finished(m: &Mock) -> Vec<Value> {
    json_bodies(m, FIN)
}

fn notes(b: &Value) -> Vec<String> {
    b["notes"].as_array().map(|n| n.iter().map(|n| n["code"].as_str().unwrap().to_string()).collect()).unwrap_or_default()
}

#[test]
fn a_ubl_invoice_is_written_as_data_then_finished_found_under_the_lock() {
    let x = read::tests::UBL.as_bytes();
    let (m, c, cfg) = setup(x, "application/xml");
    assert_eq!(go(&c, &cfg), Outcome::Done);
    let orders = json_bodies(&m, ORDER);
    assert_eq!(orders.len(), 1);
    let op = &orders[0]["ops"][0];
    assert_eq!((op["op"].as_str(), op["id"].as_str(), op["type"].as_str()), (Some("attach"), Some("doc"), Some(DATA)));
    assert_eq!(op["values"]["einvoiceNumber"], "R-2026-17");
    assert_eq!(op["values"]["einvoicePayableAmount"], "119.00");
    assert_eq!(op["values"]["einvoiceSyntax"], "ubl");
    assert_eq!(op["values"]["einvoiceLineCount"], 2);
    assert_eq!(op["values"]["einvoiceLines"][0]["allowance"], "7.50");
    assert_eq!(op["values"]["einvoiceAccounts"][0]["iban"], "DE02120300000000202051");
    assert!(op["values"]["einvoiceContentHash"].as_str().unwrap().starts_with("sha256:"));
    // a value the invoice does not give is left out of an attach
    assert!(op["values"].get("einvoiceBuyerVatId").is_none());
    assert_eq!(orders[0]["locks"], json!(["lk"]));
    let f = finished(&m);
    assert_eq!(f.len(), 1);
    let hash = format!("sha256:{}", sha_hex(x));
    assert_eq!((f[0]["id"].as_str(), f[0]["contentHash"].as_str(), f[0]["outcome"].as_str()), (Some("doc"), Some(hash.as_str()), Some("found")));
    assert_eq!((f[0]["tool"].as_str(), f[0]["toolVersion"].as_str()), (Some(TOOL), Some(TOOL_VERSION)));
    assert!(f[0].get("notes").is_none());
    let log = m.log();
    let fin = log.iter().find(|l| l.starts_with(FIN)).unwrap();
    assert!(fin.contains(" lock=lk "), "{fin}");
    assert!(!fin.contains("idem= "), "{fin}");
    // the data before the finish, the release after it
    let pos = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap();
    assert!(pos(ORDER) < pos(FIN) && pos(FIN) < pos("DELETE /v1/locks/lk"));
    assert!(m.bodies(KFAIL).is_empty());
}

#[test]
fn without_a_data_type_nothing_is_written_and_the_note_says_so() {
    let (m, c, mut cfg) = setup(read::tests::CII_XML.as_bytes(), "text/xml");
    cfg.data_type = None;
    assert_eq!(go(&c, &cfg), Outcome::Done);
    assert!(m.bodies(ORDER).is_empty());
    let f = finished(&m);
    assert_eq!(f[0]["outcome"], "found");
    assert_eq!(notes(&f[0]), ["einvoice.data_not_stored"]);
}

fn ops(o: &Value) -> Vec<String> {
    o["ops"].as_array().unwrap().iter().map(|op| format!("{} {}", op["op"].as_str().unwrap(), op["type"].as_str().unwrap())).collect()
}

/// M3: data of an earlier reading is replaced in one order, detach and
/// attach under the lock; nothing relies on `null` clearing a value.
#[test]
fn data_a_document_has_already_is_replaced_in_one_order() {
    let x = read::tests::UBL.as_bytes();
    let (m, c, cfg) = setup(x, "application/xml");
    m.answer(OBJ, 200, &doc_body(x, "application/xml", &[DATA]), false);
    assert_eq!(go(&c, &cfg), Outcome::Done);
    let o = json_bodies(&m, ORDER);
    assert_eq!(o.len(), 1);
    assert_eq!(ops(&o[0]), [format!("detach {DATA}"), format!("attach {DATA}")]);
    assert_eq!(o[0]["locks"], json!(["lk"]));
    assert!(o[0]["ops"][1]["values"].get("einvoiceBuyerVatId").is_none());
    assert_eq!(o[0]["ops"][1]["values"]["einvoiceNumber"], "R-2026-17");
    // attached meanwhile: once more, replacing
    let (m, c, cfg) = setup(x, "application/xml");
    m.queue(ORDER, 409, r#"{"error_id":"type.already_attached"}"#);
    assert_eq!(go(&c, &cfg), Outcome::Done);
    let o = json_bodies(&m, ORDER);
    assert_eq!((ops(&o[0]), ops(&o[1])), (vec![format!("attach {DATA}")], vec![format!("detach {DATA}"), format!("attach {DATA}")]));
}

/// M2: new content without an invoice takes the stale data off; without
/// a data type nothing is touched.
#[test]
fn new_content_without_an_invoice_detaches_stale_data() {
    for (content, outcome) in [(b"<note/>".as_slice(), "none"), (br#"<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2"/>"#.as_slice(), "failed")] {
        let (m, c, cfg) = setup(content, "application/xml");
        m.answer(OBJ, 200, &doc_body(content, "application/xml", &[DATA]), false);
        assert_eq!(go(&c, &cfg), Outcome::Done);
        let o = json_bodies(&m, ORDER);
        assert_eq!(o.len(), 1, "{outcome}");
        assert_eq!(ops(&o[0]), [format!("detach {DATA}")]);
        assert_eq!(o[0]["locks"], json!(["lk"]));
        assert_eq!(finished(&m)[0]["outcome"], outcome);
        // detached meanwhile: nothing more to do
        let (m, c, cfg) = setup(content, "application/xml");
        m.answer(OBJ, 200, &doc_body(content, "application/xml", &[DATA]), false);
        m.answer(ORDER, 400, r#"{"error_id":"type.not_attached"}"#, false);
        assert_eq!(go(&c, &cfg), Outcome::Done);
        assert_eq!(json_bodies(&m, ORDER).len(), 1);
        // no such part, or no data type: no order
        let (m, c, cfg) = setup(content, "application/xml");
        assert_eq!(go(&c, &cfg), Outcome::Done);
        assert!(m.bodies(ORDER).is_empty());
        let (m, c, mut cfg) = setup(content, "application/xml");
        m.answer(OBJ, 200, &doc_body(content, "application/xml", &[DATA]), false);
        cfg.data_type = None;
        assert_eq!(go(&c, &cfg), Outcome::Done);
        assert!(m.bodies(ORDER).is_empty());
    }
}

/// The reading in its child: how it ended, per document.
#[test]
fn a_crash_a_hang_and_exhausted_memory_end_one_document_only() {
    type End = fn() -> child::Ended;
    let rows: [(End, &str, bool); 3] = [
        (|| child::Ended::Crashed("the reading ended on signal 11".into()), "einvoice.read_crashed", false),
        (|| child::Ended::Timeout, "einvoice.timeout", false),
        (|| child::Ended::OutOfMemory, "einvoice.too_complex", true),
    ];
    for (f, code, fin) in rows {
        let (m, c, mut cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
        cfg.reader = child::Reader::Fake(f);
        assert_eq!(go(&c, &cfg), Outcome::Retry(code.into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k[0]["final"].as_bool(), k[0]["message"].as_str().unwrap().starts_with(code)), (Some(fin), true), "{code}");
        assert!(finished(&m).is_empty() && released(&m));
    }
    // stopped with the drone: nothing reported; not started: it rests
    let (m, c, mut cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    cfg.reader = child::Reader::Fake(|| child::Ended::Stopped);
    assert!(matches!(go(&c, &cfg), Outcome::Infra(_)));
    cfg.reader = child::Reader::Fake(|| child::Ended::NotStarted("x".into()));
    assert!(matches!(go(&c, &cfg), Outcome::Infra(m) if m.starts_with(RESTING)));
    assert_eq!(cfg.skip.reason("doc"), Some(Reason::Unavailable));
    assert!(m.bodies(KFAIL).is_empty());
    // three in a row stop the drone; a reading that started between
    // starts the count again
    assert!(matches!(go(&c, &cfg), Outcome::Infra(_)));
    assert!(matches!(go(&c, &cfg), Outcome::Stop(m) if m.contains("did not start 3 times")));
    cfg.not_started.store(0, Ordering::Relaxed);
    for _ in 0..2 {
        cfg.reader = child::Reader::Fake(|| child::Ended::NotStarted("x".into()));
        assert!(matches!(go(&c, &cfg), Outcome::Infra(_)));
        cfg.reader = child::Reader::Fake(|| child::Ended::Timeout);
        go(&c, &cfg);
    }
    assert_eq!(cfg.not_started.load(Ordering::Relaxed), 0);
}

/// Optional values left out and too many positions are noted on the
/// finish; the reading stays found and the rest is written.
#[test]
fn left_out_values_and_positions_are_noted_on_a_found_reading() {
    let line = read::tests::UBL.split(" <cac:InvoiceLine>").nth(2).unwrap().trim_end_matches("</Invoice>").to_string();
    let head = read::tests::UBL.split(" <cac:InvoiceLine>").next().unwrap().replace("<cbc:ActualDeliveryDate>2026-11-28", "<cbc:ActualDeliveryDate>28.11.2026");
    let x = format!("{head}{}</Invoice>", format!(" <cac:InvoiceLine>{line}").repeat(2001));
    let (m, c, mut cfg) = setup(x.as_bytes(), "application/xml");
    cfg.bounds.xml = 16 << 20;
    assert_eq!(go(&c, &cfg), Outcome::Done);
    let v = &json_bodies(&m, ORDER)[0]["ops"][0]["values"];
    assert_eq!((v["einvoiceLineCount"].as_u64(), v.get("einvoiceLines"), v.get("einvoiceDeliveryDate")), (Some(2001), None, None));
    let f = &finished(&m)[0];
    assert_eq!(f["outcome"], "found");
    assert_eq!(f["notes"], json!([{"code": "einvoice.lines_left_out", "path": "BG-25", "count": 2001}, {"code": "einvoice.value_left_out", "path": "BT-72", "count": 1}]));
}

#[test]
fn factur_x_in_a_pdf_is_found() {
    let pdf = pdf::tests::pdf_with(&[("factur-x.xml", read::tests::CII_XML.as_bytes())]);
    let (m, c, cfg) = setup(&pdf, "application/pdf");
    assert_eq!(go(&c, &cfg), Outcome::Done);
    let o = json_bodies(&m, ORDER);
    assert_eq!((o[0]["ops"][0]["values"]["einvoiceSource"].as_str(), o[0]["ops"][0]["values"]["einvoiceSyntax"].as_str()), (Some("pdf"), Some("cii")));
    assert_eq!(finished(&m)[0]["outcome"], "found");
}

#[test]
fn a_pdf_without_an_invoice_is_none_and_writes_nothing() {
    let pdf = pdf::tests::pdf_with(&[("notes.txt", b"hello")]);
    let (m, c, cfg) = setup(&pdf, "application/pdf");
    m.answer(FIN, 200, r#"{"id":"doc","outcome":"none"}"#, false);
    assert_eq!(go(&c, &cfg), Outcome::Done);
    assert!(m.bodies(ORDER).is_empty());
    let f = finished(&m);
    assert_eq!(f[0]["outcome"], "none");
    assert_eq!(notes(&f[0]), ["einvoice.none"]);
}

#[test]
fn an_invoice_that_cannot_be_read_is_failed_with_paths_and_counts_only() {
    let x = read::tests::UBL.replace("<cbc:ID>R-2026-17</cbc:ID>", "").replace("Seller GmbH", "Seller-Secret-Name");
    let (m, c, cfg) = setup(x.as_bytes(), "application/xml");
    m.answer(FIN, 200, r#"{"id":"doc","outcome":"failed"}"#, false);
    assert_eq!(go(&c, &cfg), Outcome::Done);
    assert!(m.bodies(ORDER).is_empty());
    let f = finished(&m);
    assert_eq!(f[0]["outcome"], "failed");
    assert_eq!(f[0]["notes"], json!([{"code": "einvoice.invalid", "path": "BT-1", "count": 1}]));
    let all = String::from_utf8(m.bodies(FIN).concat()).unwrap();
    assert!(!all.contains("Secret") && !all.contains("Buyer AG"), "{all}");
}

#[test]
fn hostile_xml_is_failed_with_a_note() {
    let bomb = br#"<?xml version="1.0"?><!DOCTYPE l [<!ENTITY a "aaaaaaaaaa"><!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">]><Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2">&b;</Invoice>"#;
    let (m, c, cfg) = setup(bomb, "application/xml");
    assert_eq!(go(&c, &cfg), Outcome::Done);
    let f = finished(&m);
    assert_eq!(f[0]["outcome"], "failed");
    assert_eq!(f[0]["notes"], json!([{"code": "einvoice.dtd", "path": "xml", "count": 1}]));
}

#[test]
fn a_pdf_beyond_the_bounds_fails_for_good_at_the_kernel() {
    let mut deep = b"%PDF-1.7\n1 0 obj\n".to_vec();
    deep.extend(std::iter::repeat_n(b'[', 50_000));
    let (m, c, cfg) = setup(&deep, "application/pdf");
    m.answer(KFAIL, 200, &json!({"attempts": 1, "retries": 3, "failed": true, "counted": true}).to_string(), false);
    assert_eq!(go(&c, &cfg), Outcome::Failed("einvoice.too_complex".into()));
    let k = json_bodies(&m, KFAIL);
    assert_eq!((k[0]["type"].as_str(), k[0]["final"].as_bool()), (Some(PENDING), Some(true)));
    assert!(k[0]["message"].as_str().unwrap().starts_with("einvoice.too_complex"));
    assert!(finished(&m).is_empty());
    assert!(released(&m));
    // a huge stream under an invoice's name: the reading's own outcome
    let pdf = pdf::tests::pdf_with(&[("factur-x.xml", &vec![b' '; 2 << 20])]);
    let (m, c, mut cfg) = setup(&pdf, "application/pdf");
    cfg.bounds.inflate = 1 << 20;
    assert_eq!(go(&c, &cfg), Outcome::Done);
    assert_eq!(finished(&m)[0]["notes"], json!([{"code": "einvoice.too_large", "path": "pdf.attachment", "count": 1}]));
}

#[test]
fn content_over_the_bound_fails_for_good_without_a_download() {
    let (m, c, mut cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    cfg.bounds.content = 100;
    m.answer(KFAIL, 200, &json!({"attempts": 1, "retries": 3, "failed": true, "counted": true}).to_string(), false);
    assert_eq!(go(&c, &cfg), Outcome::Failed("einvoice.too_large".into()));
    assert_eq!(json_bodies(&m, KFAIL)[0]["final"], true);
    assert!(!m.log().iter().any(|l| l.starts_with(CONTENT)));
}

#[test]
fn a_hash_mismatch_goes_to_the_kernel_without_final() {
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer_bytes(CONTENT, 200, b"other bytes");
    assert_eq!(go(&c, &cfg), Outcome::Retry("einvoice.hash_mismatch".into()));
    let k = json_bodies(&m, KFAIL);
    assert_eq!((k[0]["type"].as_str(), k[0]["final"].as_bool()), (Some(PENDING), Some(false)));
    assert!(finished(&m).is_empty());
    assert!(released(&m));
}

#[test]
fn a_reading_out_of_time_goes_to_the_kernel_without_final() {
    let pdf = pdf::tests::pdf_with(&[("factur-x.xml", read::tests::CII_XML.as_bytes())]);
    let (m, c, mut cfg) = setup(&pdf, "application/pdf");
    cfg.bounds.time = Duration::ZERO;
    assert_eq!(go(&c, &cfg), Outcome::Retry("einvoice.timeout".into()));
    assert_eq!(json_bodies(&m, KFAIL)[0]["final"], false);
}

#[test]
fn a_refused_read_goes_to_the_kernel_and_a_gone_document_is_gone() {
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer_bytes(CONTENT, 409, br#"{"error_id":"content.unavailable"}"#);
    assert_eq!(go(&c, &cfg), Outcome::Retry("einvoice.read_refused".into()));
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer(OBJ, 404, r#"{"error_id":"object.not_found","params":{"id":"doc"}}"#, false);
    assert!(matches!(go(&c, &cfg), Outcome::Skipped(w) if w.starts_with(crate::job::GONE)));
    assert!(m.bodies(KFAIL).is_empty() && finished(&m).is_empty() && released(&m));
    assert_eq!(cfg.skip.reason("doc"), Some(Reason::Gone));
}

#[test]
fn work_without_content_or_already_done() {
    // no content: one finish, dms answers done no_content
    let (m, c, cfg) = setup(b"", "application/xml");
    let h = "a".repeat(64);
    m.answer(OBJ, 200, &json!({"id": "doc", "content": null, "parts": [{"type": PENDING, "attributes": {"einvoiceSha256": h}}]}).to_string(), false);
    m.answer(FIN, 200, r#"{"id":"doc","done":"no_content"}"#, false);
    assert_eq!(go(&c, &cfg), Outcome::Done);
    assert_eq!(finished(&m)[0]["outcome"], "none");
    // no work type: settled, nothing sent
    let (m, c, cfg) = setup(b"x", "application/xml");
    m.answer(OBJ, 200, r#"{"id":"doc","content":null,"parts":[]}"#, false);
    assert_eq!(go(&c, &cfg), Outcome::Done);
    assert!(finished(&m).is_empty());
    // the work names other content: released, it comes again
    let (m, c, cfg) = setup(b"x", "application/xml");
    m.answer(OBJ, 200, &json!({"id": "doc", "content": {"sha256": "b".repeat(64), "size": 1}, "parts": [{"type": PENDING, "attributes": {"einvoiceSha256": h}}]}).to_string(), false);
    assert!(matches!(go(&c, &cfg), Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED)));
    assert!(finished(&m).is_empty() && released(&m));
    // M4: it rests a minute on the skip list, the third time in a row it
    // is listed as content that keeps changing
    assert_eq!(cfg.skip.reason("doc"), Some(Reason::HashNotMoved));
    assert!(Reason::HashNotMoved.hint().contains("not yet moved"));
}

/// M4: the count of mismatches in a row, on an id of its own (the count
/// is the process's, shared by tests that run at once).
#[test]
fn a_work_naming_other_content_three_times_is_listed_as_changing() {
    let (m, c, cfg) = setup(b"x", "application/xml");
    m.answer("GET /v1/objects/mis", 200, &json!({"id": "mis", "content": {"sha256": "b".repeat(64), "size": 1}, "parts": [{"type": PENDING, "attributes": {"einvoiceSha256": "a".repeat(64)}}]}).to_string(), false);
    m.answer("DELETE /v1/locks/lk2", 200, "{}", false);
    let g = Granted { object: "mis".into(), lock: "lk2".into(), expires_at: String::new() };
    for want in [Reason::HashNotMoved, Reason::HashNotMoved, Reason::ContentChanging] {
        assert!(matches!(run_one(&c, &cfg, &g, &AtomicBool::new(false)), Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED)));
        assert_eq!(cfg.skip.reason("mis"), Some(want));
    }
}

/// Every row of the table of `finishEInvoice` (contract 10.3).
#[test]
fn the_answers_of_finish_e_invoice() {
    type Check = fn(&Outcome) -> bool;
    let rows: [(u16, &str, Check, bool); 7] = [
        (404, r#"{"error_id":"object.not_found","params":{"id":"doc"}}"#, |o| matches!(o, Outcome::Skipped(w) if w.starts_with(crate::job::GONE)), false),
        (409, r#"{"error_id":"dms.einvoice_closed"}"#, |o| *o == Outcome::Done, false),
        (409, r#"{"error_id":"dms.content_changed"}"#, |o| matches!(o, Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED)), false),
        (409, r#"{"error_id":"dms.failure_open"}"#, |o| matches!(o, Outcome::Skipped(_)), false),
        (404, r#"{"error_id":"rights.denied"}"#, |o| matches!(o, Outcome::Infra(m) if m.starts_with(crate::job::DENIED) && m.contains(RIGHTS)), false),
        (400, r#"{"error_id":"dms.bad_params","description":"outcome"}"#, |o| matches!(o, Outcome::Stop(m) if m.contains("dms.bad_params")), true),
        (409, r#"{"error_id":"lock.held","params":{"holder":"acc_x","expires":"2099-01-01T00:00:00Z"}}"#, |o| matches!(o, Outcome::Infra(m) if m.starts_with(RESTING)), false),
    ];
    for (status, body, ok, stops) in rows {
        let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
        m.answer(FIN, status, body, false);
        let o = go(&c, &cfg);
        assert!(ok(&o), "{body}: {o:?}");
        assert_eq!(matches!(o, Outcome::Stop(_)), stops, "{body}");
        // nothing reported, the lock released in every row
        assert!(m.bodies(KFAIL).is_empty(), "{body}");
        assert!(released(&m), "{body}");
    }
    // lock.held rests until the other lock expires (at most an hour)
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer(FIN, 409, r#"{"error_id":"lock.held","params":{"expires":"2099-01-01T00:00:00Z"}}"#, false);
    go(&c, &cfg);
    assert_eq!(cfg.skip.reason("doc"), Some(Reason::LockHeld));
    // a lost lock: nothing reported either
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer(FIN, 409, r#"{"error_id":"lock.expired"}"#, false);
    assert!(matches!(go(&c, &cfg), Outcome::Infra(_)));
    assert!(m.bodies(KFAIL).is_empty());
}

/// L3: rights refused on the data write stop the drone only three times
/// in a row; L2: the hint names the error and the attribute only.
#[test]
fn a_refused_data_write_stops_on_rights_and_counts_otherwise() {
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer(ORDER, 404, r#"{"error_id":"rights.denied","description":"no create on einvoice:Data for Seller GmbH"}"#, false);
    for _ in 1..DATA_DENIED_IN_A_ROW {
        assert_eq!(go(&c, &cfg), Outcome::Retry("einvoice.data_refused".into()));
    }
    assert!(matches!(go(&c, &cfg), Outcome::Stop(m) if m.contains(DATA)));
    assert!(finished(&m).is_empty() && released(&m));
    assert_eq!(json_bodies(&m, KFAIL).len(), DATA_DENIED_IN_A_ROW - 1);
    assert!(!json_bodies(&m, KFAIL)[0].to_string().contains("Seller"));
    // a success in between starts the count again
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.queue(ORDER, 404, r#"{"error_id":"rights.denied"}"#);
    m.queue(ORDER, 404, r#"{"error_id":"rights.denied"}"#);
    for _ in 0..2 {
        assert_eq!(go(&c, &cfg), Outcome::Retry("einvoice.data_refused".into()));
    }
    assert_eq!(go(&c, &cfg), Outcome::Done);
    assert_eq!(cfg.data_denied.load(Ordering::Relaxed), 0);
    let _ = m;
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer(ORDER, 400, r#"{"error_id":"value.invalid","description":"Seller GmbH is too long","params":{"attribute":"sellerName"}}"#, false);
    assert_eq!(go(&c, &cfg), Outcome::Retry("einvoice.data_refused".into()));
    assert!(finished(&m).is_empty());
    let k = json_bodies(&m, KFAIL);
    let log = k[0]["log"].as_str().unwrap();
    assert!(log.contains("value.invalid (sellerName)"), "{log}");
    assert!(!k[0].to_string().contains("Seller GmbH"), "{}", k[0]);
    // a required value refused (`value.required`): not final, the
    // attribute named, no value
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer(ORDER, 400, r#"{"error_id":"value.required","description":"R-2026-17 lacks einvoiceNumber","params":{"attribute":"einvoiceNumber","type":"procurement:EInvoiceData"}}"#, false);
    assert_eq!(go(&c, &cfg), Outcome::Retry("einvoice.data_refused".into()));
    assert!(finished(&m).is_empty() && released(&m));
    let k = json_bodies(&m, KFAIL);
    assert_eq!(k[0]["final"], false);
    assert!(k[0]["log"].as_str().unwrap().contains("value.required (einvoiceNumber)"), "{}", k[0]);
    assert!(!k[0].to_string().contains("R-2026-17"), "{}", k[0]);
    let (_m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    _m.answer(ORDER, 400, r#"{"error_id":"type.unknown"}"#, false);
    assert!(matches!(go(&c, &cfg), Outcome::Stop(m) if m.contains("einvoiceDataType")));
}

#[test]
fn a_protected_room_rests_the_document_without_a_report_or_a_stop() {
    let protected = r#"{"error_id":"room.protected","description":"the room is protected"}"#;
    for (route, status) in [(FIN, 400), (FIN, 403), (ORDER, 400), (ORDER, 403)] {
        let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
        m.answer(route, status, protected, false);
        for _ in 0..DATA_DENIED_IN_A_ROW + 1 {
            let o = go(&c, &cfg);
            assert!(matches!(&o, Outcome::Infra(s) if crate::job::is_protected(s)), "{route} {status}: {o:?}");
        }
        assert!(m.bodies(KFAIL).is_empty(), "{route} {status}: nothing reported");
        assert!(released(&m));
        assert_eq!(cfg.skip.reason("doc"), Some(Reason::Protected), "{route} {status}");
        assert_eq!(cfg.data_denied.load(Ordering::Relaxed), 0, "{route} {status}: no rights counted");
    }
}

#[test]
fn gone_documents_count_towards_the_stop() {
    let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer(FIN, 404, r#"{"error_id":"object.not_found","params":{"id":"doc"}}"#, false);
    for i in 0..crate::job::MAX_GONE_IN_A_ROW - 1 {
        assert!(!cfg.gone.seen(&format!("other{i}")));
    }
    assert!(matches!(go(&c, &cfg), Outcome::Stop(m) if m.contains("gone")));
}

#[test]
fn the_version_of_dms_decides_the_start() {
    assert!(dms_fits(&Reading::Version("0.7.0-alpha.15".into())).is_ok());
    assert!(dms_fits(&Reading::Version("0.7.0".into())).is_ok());
    assert!(dms_fits(&Reading::Version("0.7.0-alpha.14".into())).unwrap_err().contains(MIN_DMS));
    assert!(dms_fits(&Reading::NoVersion("x".into())).is_err());
    assert!(dms_fits(&Reading::Unanswered("x".into())).is_ok());
}

#[test]
fn the_loop_stops_against_an_older_dms_without_taking_work() {
    let (m, c, mut cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer("GET /v1/modules", 200, r#"[{"name":"dms","version":"0.7.0-alpha.14"}]"#, false);
    cfg.dms = Some(Arc::new(Watch::new(Reading::Unanswered("not yet".into()))));
    let stop = AtomicBool::new(false);
    run(&c, &cfg, Instant::now() + Duration::from_secs(5), &stop);
    assert!(stop.load(Ordering::Relaxed));
    assert!(!m.log().iter().any(|l| l.starts_with("POST /v1/locks")));
}

#[test]
fn rights_refused_on_one_document_rest_it_without_a_stop() {
    for status in [403, 404] {
        let (m, c, cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
        m.answer(FIN, status, r#"{"error_id":"rights.denied"}"#, false);
        let o = go(&c, &cfg);
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(crate::job::DENIED) && s.contains(RIGHTS)), "{status}: {o:?}");
        assert!(m.bodies(KFAIL).is_empty() && released(&m), "{status}");
        assert_eq!(cfg.skip.reason("doc"), Some(Reason::WriteDenied), "{status}: it rests");
    }
}

#[test]
fn denied_documents_stop_the_loop_only_many_in_a_row_since_a_success() {
    let ubl = read::tests::UBL.as_bytes();
    let (m, c, mut cfg) = setup(ubl, "application/xml");
    m.answer("GET /v1/modules", 200, r#"[{"name":"dms","version":"0.7.0-alpha.15"}]"#, false);
    cfg.dms = Some(Arc::new(Watch::new(Reading::Unanswered("not yet".into()))));
    let n = i3cm_core_client::MAX_DENIED_IN_A_ROW as usize;
    // a resting document the filter offers between the new ones: each
    // request for locks takes one new document at most (the limit grows
    // with the resting ones)
    cfg.skip.add("rest0", Reason::WriteDenied);
    let seq = std::cell::Cell::new(0);
    let lock = |id: &str| {
        seq.set(seq.get() + 1);
        m.queue("POST /v1/locks", 200, &json!({"lock": format!("lk{}", seq.get()), "mode": "write", "objects": [id], "expires": "2099-01-01T00:00:00Z"}).to_string());
    };
    let doc = |id: &str| {
        m.answer(&format!("GET /v1/objects/{id}"), 200, &doc_body(ubl, "application/xml", &[]).replacen(r#""id":"doc""#, &format!(r#""id":"{id}""#), 1), false);
        m.answer_bytes(&format!("GET /v1/objects/{id}/content"), 200, ubl);
        lock(id);
        lock("rest0");
        lock("rest0");
    };
    // n - 1 denied, one found, n denied: the n-th different one since the success stops
    for i in 0..n - 1 {
        doc(&format!("x{i}"));
        m.queue(FIN, 404, r#"{"error_id":"rights.denied"}"#);
    }
    doc("ok1");
    m.queue(FIN, 200, r#"{"id":"ok1","outcome":"found"}"#);
    for i in 0..n {
        doc(&format!("y{i}"));
        m.queue(FIN, 404, r#"{"error_id":"rights.denied"}"#);
    }
    let stop = AtomicBool::new(false);
    let (done, failed, _) = run(&c, &cfg, Instant::now() + Duration::from_secs(60), &stop);
    assert!(stop.load(Ordering::Relaxed));
    assert_eq!((done, failed), (1, 0));
    assert_eq!(finished(&m).len(), 2 * n, "each document once");
    assert!(m.bodies(KFAIL).is_empty());
    assert_eq!(cfg.skip.reason("x0"), Some(Reason::WriteDenied));
}

#[test]
fn the_loop_reads_locked_documents_and_stops_on_a_refusal_for_all() {
    let (m, c, mut cfg) = setup(read::tests::UBL.as_bytes(), "application/xml");
    m.answer("GET /v1/modules", 200, r#"[{"name":"dms","version":"0.7.0-alpha.15"}]"#, false);
    cfg.dms = Some(Arc::new(Watch::new(Reading::Unanswered("not yet".into()))));
    m.answer("POST /v1/locks", 200, r#"{"lock":"lk","mode":"write","objects":["doc"],"expires":"2099-01-01T00:00:00Z"}"#, false);
    m.queue(FIN, 200, r#"{"id":"doc","outcome":"found"}"#);
    // a refusal for every document: the token
    m.answer(FIN, 401, r#"{"error_id":"auth.invalid_token"}"#, false);
    let stop = AtomicBool::new(false);
    let (done, failed, _) = run(&c, &cfg, Instant::now() + Duration::from_secs(20), &stop);
    assert!(stop.load(Ordering::Relaxed));
    assert_eq!((done, failed), (1, 0));
    assert_eq!(finished(&m).len(), 2);
    let lock = json_bodies(&m, "POST /v1/locks");
    assert_eq!(lock[0]["filter"], FILTER);
}
