use super::*;
use i3cm_core_client::mock::Mock;
use i3cm_core_client::{sha256_file, write_private};
use serde_json::json;
use std::thread;

const REVOKED: &str = r#"{"error_id":"auth.revoked_token","description":"the token was revoked"}"#;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("i3cm-token-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

/// A token file holding `token`, mode 600.
fn token_file(name: &str, token: &str) -> PathBuf {
    let p = dir(name).join("token");
    write_private(&p, token.as_bytes()).unwrap();
    p
}

fn settings(wait: Duration) -> Settings {
    Settings { tick: Duration::from_millis(30), wait, pause: Duration::from_millis(20), who: "test".into() }
}

fn client(m: &Mock, p: &Path, wait: Duration) -> Client {
    let mut c = Client::watching(&m.base(), p, settings(wait)).unwrap();
    c.backoff = Duration::ZERO;
    c
}

fn answer_me(m: &Mock) {
    m.answer("GET /v1/drones/me", 200, r#"{"id":"drn_1","name":"d1"}"#, false);
}

/// Requests to `route` ("METHOD /path") that carried `token`.
fn sent(m: &Mock, route: &str, token: &str) -> usize {
    let auth = format!(" auth=Bearer {token} ");
    m.log().iter().filter(|l| l.starts_with(&format!("{route} ")) && l.contains(&auth)).count()
}

/// Requests of any kind that carried `token`.
fn carried(m: &Mock, token: &str) -> usize {
    let auth = format!(" auth=Bearer {token} ");
    m.log().iter().filter(|l| l.contains(&auth)).count()
}

/// The token of the last request in the mock's log.
fn last_token(m: &Mock) -> String {
    let l = m.log().last().cloned().unwrap_or_default();
    l.split(" auth=Bearer ").nth(1).and_then(|r| r.split(' ').next()).unwrap_or("").to_string()
}

fn until(limit: Duration, mut f: impl FnMut() -> bool) -> bool {
    let t0 = Instant::now();
    while t0.elapsed() < limit {
        if f() {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    f()
}

/// No log line names a token.
fn discreet(c: &Client) {
    let said = c.said();
    assert!(said.iter().all(|l| !l.contains("tok-")), "{said:?}");
}

fn waited(c: &Client) -> bool {
    c.said().iter().any(|l| l.contains("waiting up to"))
}

#[test]
fn the_timer_confirms_a_new_token_while_an_upload_runs_and_when_idle() {
    let m = Mock::start();
    answer_me(&m);
    m.answer("POST /v1/modules/dms/ops/render", 200, "{}", false);
    let p = token_file("busy", "tok-old");
    let c = client(&m, &p, Duration::from_secs(5));
    c.start_timer();
    let f = p.with_file_name("doc.bin");
    std::fs::write(&f, b"a long upload").unwrap();
    // the upload's answer comes late: the work thread is busy meanwhile
    m.before("POST /upload/t1", || thread::sleep(Duration::from_millis(1500)));
    let c2 = c.clone();
    let up = thread::spawn(move || {
        let sha = sha256_file(&f).unwrap();
        c2.upload(&f, &sha, None, None, None, &mut |_| {})
    });
    thread::sleep(Duration::from_millis(100));
    write_private(&p, b"tok-new").unwrap();
    assert!(until(Duration::from_secs(1), || sent(&m, "GET /v1/drones/me", "tok-new") == 1), "{:?}", m.log());
    assert!(!up.is_finished(), "confirmed while the upload still runs");
    assert!(up.join().unwrap().is_ok());
    assert!(until(Duration::from_secs(1), || !c.token_pending()));
    c.module_op("dms", "render", &json!({"id": "o1"}), "k1", None).unwrap();
    assert_eq!(last_token(&m), "tok-new");
    // nothing was repeated
    assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /upload/t1")).count(), 1);
    assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /v1/modules/dms/ops/render")).count(), 1);
    // idle: the next change is confirmed just the same
    write_private(&p, b"tok-third").unwrap();
    assert!(until(Duration::from_secs(1), || sent(&m, "GET /v1/drones/me", "tok-third") == 1 && !c.token_pending()));
    c.get("/v1/objects/o1").unwrap();
    assert_eq!(last_token(&m), "tok-third");
    assert!(!waited(&c));
    discreet(&c);
}

#[test]
fn a_refused_call_is_repeated_at_once_when_the_file_is_already_new() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("renewed", "tok-a");
    let c = client(&m, &p, Duration::from_secs(5));
    m.revoke_bearer("tok-a");
    write_private(&p, b"tok-b").unwrap();
    let t0 = Instant::now();
    let r = c.get("/v1/objects/o1").unwrap();
    assert_eq!(r.status, 200);
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert!(!waited(&c));
    assert_eq!(sent(&m, "GET /v1/objects/o1", "tok-a"), 1);
    assert_eq!(sent(&m, "GET /v1/objects/o1", "tok-b"), 1);
    assert!(!c.token_pending(), "the new token was confirmed");
    assert!(!c.no_token_left());
    discreet(&c);
}

#[test]
fn two_refused_threads_take_the_new_token_once() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("two", "tok-a");
    let c = client(&m, &p, Duration::from_secs(10));
    m.revoke_bearer("tok-a");
    let calls: Vec<_> = (1..=2)
        .map(|n| {
            let c = c.clone();
            thread::spawn(move || c.get(&format!("/v1/objects/o{n}")))
        })
        .collect();
    thread::sleep(Duration::from_millis(300));
    write_private(&p, b"tok-b").unwrap();
    for h in calls {
        assert_eq!(h.join().unwrap().unwrap().status, 200);
    }
    assert_eq!(c.token_generation(), 1, "one change");
    assert_eq!(c.said().iter().filter(|l| l.contains("took a new token")).count(), 1);
    assert_eq!(c.said().iter().filter(|l| l.contains("waiting up to")).count(), 1, "one thread waited");
    assert_eq!(sent(&m, "GET /v1/objects/o1", "tok-b") + sent(&m, "GET /v1/objects/o2", "tok-b"), 2);
    assert!(!c.no_token_left());
    discreet(&c);
}

#[test]
fn a_call_whose_lock_ran_out_during_the_wait_is_an_infrastructure_error() {
    let m = Mock::start();
    answer_me(&m);
    m.answer("POST /v1/locks/L1/refresh", 404, r#"{"error_id":"lock.unknown","description":"no such lock (or it expired)"}"#, false);
    let p = token_file("lease", "tok-a");
    let c = client(&m, &p, Duration::from_secs(10));
    m.revoke_bearer("tok-a");
    let c2 = c.clone();
    let h = thread::spawn(move || c2.refresh_lock("L1", 60));
    thread::sleep(Duration::from_millis(200));
    write_private(&p, b"tok-b").unwrap();
    let r = h.join().unwrap();
    assert!(matches!(r, Err(Error::Infra(_))), "{r:?}");
    assert!(!c.no_token_left());
    discreet(&c);
}

#[test]
fn a_refused_new_token_goes_back_to_the_previous_one_and_is_not_taken_again() {
    for how in ["revoked", "expired", "unknown"] {
        let m = Mock::start();
        answer_me(&m);
        let p = token_file(&format!("back-{how}"), "tok-old");
        let c = client(&m, &p, Duration::from_millis(300));
        write_private(&p, b"tok-bad").unwrap();
        match how {
            "revoked" => m.revoke_bearer("tok-bad"),
            "expired" => m.expire_bearer("tok-bad"),
            _ => m.unknown_bearer("tok-bad"),
        }
        c.tick();
        assert!(!c.token_pending(), "{how}");
        assert_eq!(c.token_generation(), 2, "{how}: the change and the way back");
        assert!(c.said().iter().any(|l| l.contains("back to the previous one")), "{how}");
        // the refused token stays in the file for five ticks
        for _ in 0..5 {
            c.tick();
        }
        assert_eq!(c.token_generation(), 2, "{how}");
        c.get("/v1/objects/o1").unwrap();
        assert_eq!(last_token(&m), "tok-old", "{how}");
        assert_eq!(carried(&m, "tok-bad"), 1, "{how}: only the confirmation carried it");
        assert!(!c.no_token_left(), "{how}");
        // a third token is confirmed, the old one dropped
        write_private(&p, b"tok-third").unwrap();
        c.tick();
        assert!(!c.token_pending(), "{how}");
        assert_eq!(sent(&m, "GET /v1/drones/me", "tok-third"), 1, "{how}");
        c.get("/v1/objects/o1").unwrap();
        assert_eq!(last_token(&m), "tok-third", "{how}");
        discreet(&c);
    }
}

#[test]
fn a_half_written_file_changes_nothing_for_the_work() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("half", "tok-old");
    let c = client(&m, &p, Duration::from_millis(300));
    // a plausible beginning of the new token, which the core does not know
    write_private(&p, b"tok-ne").unwrap();
    m.unknown_bearer("tok-ne");
    c.tick();
    c.get("/v1/objects/o1").unwrap();
    assert_eq!(last_token(&m), "tok-old");
    write_private(&p, b"tok-new").unwrap();
    c.tick();
    assert!(!c.token_pending());
    c.get("/v1/objects/o1").unwrap();
    assert_eq!(last_token(&m), "tok-new");
    assert!(!c.no_token_left());
    discreet(&c);
}

#[test]
fn an_unknown_token_without_a_change_is_handed_on_at_once() {
    let m = Mock::start();
    let p = token_file("unknown", "tok-a");
    let c = client(&m, &p, Duration::from_secs(10));
    m.unknown_bearer("tok-a");
    let t0 = Instant::now();
    let r = c.get("/v1/objects/o1");
    assert!(matches!(&r, Err(e) if e.error_id() == "auth.invalid_token"), "{r:?}");
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert!(!waited(&c));
    assert!(!c.no_token_left(), "an ordinary stop (exit code 3), not the end for want of a token");
    discreet(&c);
}

#[test]
fn an_unknown_token_during_a_change_waits_for_the_file() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("unknown-change", "tok-a");
    let c = client(&m, &p, Duration::from_secs(10));
    write_private(&p, b"tok-b").unwrap();
    c.tick();
    assert!(!c.token_pending());
    // the new token is lost in the core (say its row was deleted)
    m.unknown_bearer("tok-b");
    let c2 = c.clone();
    let h = thread::spawn(move || c2.get("/v1/objects/o1"));
    thread::sleep(Duration::from_millis(200));
    write_private(&p, b"tok-c").unwrap();
    assert!(h.join().unwrap().is_ok());
    assert!(waited(&c));
    assert_eq!(last_token(&m), "tok-c");
    discreet(&c);
}

#[test]
fn a_refusal_during_a_pending_change_decides_it_first() {
    // case A: the new token is confirmed
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("pending-a", "tok-old");
    let c = client(&m, &p, Duration::from_secs(5));
    assert_eq!(c.set_token("tok-new").unwrap(), Reload::Taken);
    // a third token in the file shows whether the file was read
    write_private(&p, b"tok-third").unwrap();
    m.queue("GET /v1/objects/o1", 401, REVOKED);
    assert!(c.get("/v1/objects/o1").is_ok());
    assert!(!c.token_pending());
    assert_eq!(last_token(&m), "tok-new", "the file was not read");
    assert_eq!(sent(&m, "GET /v1/drones/me", "tok-new"), 1);
    discreet(&c);

    // case B: the new token is refused, back to the previous one
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("pending-b", "tok-old");
    let c = client(&m, &p, Duration::from_secs(5));
    c.set_token("tok-new").unwrap();
    m.unknown_bearer("tok-new");
    assert!(c.get("/v1/objects/o1").is_ok());
    assert!(!c.token_pending());
    assert_eq!(last_token(&m), "tok-old");
    assert!(!waited(&c));
    discreet(&c);
}

#[test]
fn a_change_during_the_confirmation_is_confirmed_at_the_next_tick() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("superseded", "tok-old");
    let c = client(&m, &p, Duration::from_secs(5));
    let (core, p2) = ((*c).clone(), p.clone());
    m.before("GET /v1/drones/me", move || {
        write_private(&p2, b"tok-newer").unwrap();
        core.set_token("tok-newer").unwrap();
    });
    write_private(&p, b"tok-new").unwrap();
    c.tick();
    assert!(c.token_pending(), "the newer token is still open");
    assert!(c.said().iter().any(|l| l.contains("changed during its confirmation")));
    c.tick();
    assert!(!c.token_pending());
    assert_eq!(sent(&m, "GET /v1/drones/me", "tok-newer"), 1);
    discreet(&c);
}

#[test]
fn a_confirmation_that_does_not_reach_the_core_keeps_both_tokens() {
    let m = Mock::start();
    let p = token_file("unreachable", "tok-old");
    let c = client(&m, &p, Duration::from_secs(5));
    for _ in 0..3 {
        m.queue("GET /v1/drones/me", 503, r#"{"error_id":"server.busy"}"#);
    }
    write_private(&p, b"tok-new").unwrap();
    c.tick();
    assert!(c.token_pending());
    answer_me(&m);
    c.tick();
    assert!(!c.token_pending());
    discreet(&c);
}

#[test]
fn answers_that_may_come_from_a_relay_decide_nothing() {
    let m = Mock::start();
    let p = token_file("relay", "tok-old");
    let c = client(&m, &p, Duration::from_secs(5));
    write_private(&p, b"tok-new").unwrap();
    m.queue("GET /v1/drones/me", 401, "{}");
    c.tick();
    assert!(c.token_pending());
    m.queue("GET /v1/drones/me", 403, r#"{"error_id":"rights.denied"}"#);
    c.tick();
    assert!(c.token_pending());
    assert_eq!(c.said().iter().filter(|l| l.contains("confirmation not decided")).count(), 1, "logged once per 10 minutes");
    // a work thread refused now ends its call as an infrastructure error
    m.queue("GET /v1/objects/o1", 401, REVOKED);
    m.queue("GET /v1/drones/me", 401, "{}");
    let t0 = Instant::now();
    let r = c.get("/v1/objects/o1");
    assert!(matches!(r, Err(Error::Infra(_))), "{r:?}");
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert!(!waited(&c) && !c.no_token_left());
    answer_me(&m);
    c.tick();
    assert!(!c.token_pending());
    discreet(&c);
}

#[test]
fn no_token_accepted_ends_after_the_wait() {
    let m = Mock::start();
    let p = token_file("dead", "tok-a");
    let c = client(&m, &p, Duration::from_millis(400));
    m.expire_bearer("tok-a");
    let p2 = p.clone();
    // an empty file during the wait counts as not replaced yet
    let h = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        write_private(&p2, b"").unwrap();
    });
    let t0 = Instant::now();
    let r = c.get("/v1/objects/o1");
    h.join().unwrap();
    assert!(matches!(&r, Err(e) if e.error_id() == "auth.expired_token"), "{r:?}");
    assert!(t0.elapsed() >= Duration::from_millis(400));
    assert!(c.no_token_left() && no_token());
    assert!(c.said().iter().any(|l| l.contains("auth.expired_token") && l.contains("exit code 4")));
    // later calls do not wait again
    let t0 = Instant::now();
    assert!(c.get("/v1/objects/o2").is_err());
    assert!(t0.elapsed() < Duration::from_millis(400));
    discreet(&c);
}

#[test]
fn a_refused_token_left_in_the_file_is_not_taken_again_when_the_previous_one_dies() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("pendulum", "tok-old");
    let c = client(&m, &p, Duration::from_millis(400));
    write_private(&p, b"tok-new").unwrap();
    m.revoke_bearer("tok-new");
    c.tick();
    assert!(!c.token_pending());
    m.revoke_bearer("tok-old");
    let t0 = Instant::now();
    assert!(c.get("/v1/objects/o1").is_err());
    assert!(t0.elapsed() >= Duration::from_millis(400));
    assert!(c.no_token_left());
    assert_eq!(carried(&m, "tok-new"), 1, "only its confirmation");
    discreet(&c);
}

#[test]
fn upload_token_refusals_leave_the_bearer_token_alone() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("upload", "tok-a");
    let c = client(&m, &p, Duration::from_secs(5));
    let f = p.with_file_name("doc.bin");
    std::fs::write(&f, b"content").unwrap();
    let sha = sha256_file(&f).unwrap();
    c.upload(&f, &sha, None, None, None, &mut |_| {}).unwrap();
    // a new token in the file would show a read out of turn
    write_private(&p, b"tok-b").unwrap();
    m.expire_upload_tokens();
    c.upload(&f, &sha, None, None, None, &mut |_| {}).unwrap();
    assert_eq!(c.token_generation(), 0);
    assert_eq!(carried(&m, "tok-b"), 0);
    // another tenant in the upload address stops (exit code 3), it is no token matter
    m.set_token_url(&format!("{}/upload/t2", m.base()));
    m.expire_upload_tokens();
    let r = c.upload(&f, &sha, None, None, None, &mut |_| {});
    assert!(matches!(&r, Err(e) if e.error_id() == "upload.wrong_tenant"), "{r:?}");
    assert_eq!(c.token_generation(), 0);
    assert!(!c.no_token_left() && !waited(&c));
    discreet(&c);
}

#[test]
fn an_importer_acknowledges_with_its_first_request() {
    let m = Mock::start();
    answer_me(&m);
    let p = token_file("ack", "tok-a");
    let c = client(&m, &p, Duration::from_secs(5));
    c.acknowledge();
    assert!(m.log().first().is_some_and(|l| l.starts_with("GET /v1/drones/me ")), "{:?}", m.log());
    // an account that is no drone acknowledges just the same
    let m = Mock::start();
    m.answer("GET /v1/drones/me", 404, r#"{"error_id":"drone.not_a_drone"}"#, false);
    let c = client(&m, &p, Duration::from_secs(5));
    c.acknowledge();
    assert_eq!(m.log().len(), 1);
    assert!(c.said().is_empty(), "{:?}", c.said());
}

#[test]
fn a_client_without_a_file_goes_straight_through() {
    let m = Mock::start();
    let mut c = Client::new(&m.base(), "tok-a");
    c.backoff = Duration::ZERO;
    m.revoke_bearer("tok-a");
    let t0 = Instant::now();
    assert!(c.get("/v1/objects/o1").is_err());
    assert!(t0.elapsed() < Duration::from_secs(2));
    c.tick();
    c.acknowledge();
    assert_eq!(m.log().len(), 1);
    assert!(!c.no_token_left());
}

#[test]
fn settings_pause_one_two_four_eight_then_fifteen() {
    let s = settings(WAIT);
    let p: Vec<u128> = (0..7).map(|n| s.pause_after(n).as_millis()).collect();
    assert_eq!(p, vec![20, 40, 80, 160, 300, 300, 300]);
}
