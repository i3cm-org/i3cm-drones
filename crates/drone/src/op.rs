//! The operations executor of the job mode (`--worker op`): a module does the
//! work of one step itself, in portions, in its own operation; the drone only
//! finds the work, holds the lock and calls the operation until the step is
//! done.
//!
//! Contract (per process, names free, one drone line each):
//! * the module attaches a part type to the object for the open step, with an
//!   events condition `@ns:needsX` (wakes the drone) and a polled lock
//!   condition `@ns:readyToX` (may use `now()`, e.g. to wait after a `retry`);
//!   the drone's profile has `write` on that part type only, for the lock
//! * `ns:stepX {id}`, under the drone's lock: one portion. `{"more": true}`:
//!   the next portion is called at once, without a pause; without `more` the
//!   step is done (the module took the part type off) and the drone releases
//!   the lock. The lock is renewed while portions run; there is no time limit
//!   per object
//! * `ns:failX {id, status: retry | failed, errorId, description}` when
//!   `stepX` is refused with an error that does not pass; the module keeps the
//!   counter on the part type
//! * passing errors (the job framework's, without `idempotency.conflict` and
//!   `ticket.invalid`) and lost answers get no `failX`: the same portion goes
//!   again under the same key. A lost lock (`lock.expired`, `lock.unknown`,
//!   `lock.not_in_lock`, on a refresh or from `stepX`) ends the run on the
//!   object without a report; a step unavailable after all resends rests,
//!   and three such runs in a row go to `failX` as `retry`
//! * other refusals go to `failX` as `retry` (the module counts and gives
//!   up), those named as failed as `failed`
//!
//! The drone writes to the object only through `stepX` and `failX`.
//!
//! The key of a portion is `op:<id>:<lock>.<n>`: `n` counts the portions
//! answered with 2xx under this lock (from 1). A portion sent again after a
//! lost answer or a passing error keeps its key; after a 2xx the next one
//! gets a new key. The lock is part of it, so a step done again later (under
//! a new lock) never meets a key whose 2xx answer the core still keeps.

use crate::job::{self, Executor, Fail, JobConfig, Outcome, Step};
use crate::skip::Reason;
use i3cm_core_client::{Error, Granted};
use i3cm_token::Client;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The worker's name.
pub const WORKER: &str = "op";
/// Passing refusals of the job framework that do not pass here: the key of
/// a portion is taken (`idempotency.conflict`) or a ticket is refused
/// (`ticket.invalid`, the drone sends none) only through a fault of the
/// module or the drone; a repeat would only meet it again.
const NOT_PASSING: &[&str] = &["idempotency.conflict", "ticket.invalid"];
/// How often one portion is sent again after a passing error or a lost
/// answer before the lock goes back (the object comes again later).
const REPEATS: u32 = 5;
/// Runs in a row on one object that end with the step unavailable after all
/// resends: then `failX` with `retry` and [`UNAVAILABLE`], and the module's
/// counter decides.
pub const GIVE_UPS: u32 = 3;
pub const UNAVAILABLE: &str = "drone.step_unavailable";
/// A step done this short a time ago and offered again: it rests.
const AGAIN: Duration = Duration::from_secs(120);
/// Portions of one object at most under one lock: a module that answers
/// `more` for ever does not hold the drone for ever.
pub const DEFAULT_MAX_PORTIONS: u64 = 100_000;
/// Entries of the per-object memories at most (then they start again).
const REMEMBERED: usize = 10_000;

/// A refusal after which the same portion goes again under the same key.
pub fn passing(error_id: &str) -> bool {
    job::PASSING.contains(&error_id) && !NOT_PASSING.contains(&error_id)
}

/// The operations executor.
pub struct Op {
    /// `ns:stepX`.
    pub step_op: String,
    /// The drone's stop: checked between portions.
    pub stop: Arc<AtomicBool>,
    pub max_portions: u64,
    /// Refusals reported as `failed`; all others go as `retry`.
    pub failed_ids: Vec<String>,
    /// The end of the drone's run time (`--max-minutes`), checked between
    /// portions; `None`: the process's.
    pub until: Option<Instant>,
    /// Runs in a row per object that gave up with the step unavailable.
    gave_up: Mutex<HashMap<String, u32>>,
    /// When a step was done last, per object.
    done_at: Mutex<HashMap<String, Instant>>,
}

impl Op {
    pub fn new(step_op: &str) -> Op {
        Op { step_op: step_op.into(), stop: Default::default(), max_portions: DEFAULT_MAX_PORTIONS, failed_ids: vec![], until: None, gave_up: Default::default(), done_at: Default::default() }
    }
}

fn remember<T>(m: &Mutex<HashMap<String, T>>, id: &str, v: T) {
    let mut m = m.lock().unwrap();
    if m.len() >= REMEMBERED {
        m.clear();
    }
    m.insert(id.to_string(), v);
}

/// The key of portion `n` under `lock`.
pub fn portion_key(id: &str, lock: &str, n: u64) -> String {
    format!("op:{id}:{lock}.{n}")
}

impl Executor for Op {
    fn name(&self) -> String {
        WORKER.into()
    }

    fn run_own(&self, client: &Client, cfg: &JobConfig, _work: &Path, job: &Granted) -> Option<Outcome> {
        Some(run_one(client, cfg, self, job))
    }

    fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, Step> {
        Err(Step::Infra("the operations executor runs on its own".into()))
    }
}

fn release(client: &Client, job: &Granted) {
    let _ = client.release_lock(&job.lock);
}

/// Whether a 2xx answer asks for the next portion: only `"more": true`.
/// Anything else ends the step; an answer of another shape is logged.
fn more(object: &str, op: &str, body: &Value) -> bool {
    match body {
        Value::Object(o) => match o.get("more") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(v) => {
                eprintln!("job: {object}: {op} answered more = {}, not a boolean; taken as done", v.to_string().chars().take(40).collect::<String>());
                false
            }
        },
        v => {
            eprintln!("job: {object}: {op} answered {}, not an object; taken as done", if v.is_null() { "nothing".to_string() } else { v.to_string().chars().take(40).collect() });
            false
        }
    }
}

/// Works on one locked object until its step is done.
pub fn run_one(client: &Client, cfg: &JobConfig, op: &Op, job: &Granted) -> Outcome {
    if !crate::unpack::is_id(&job.object) {
        release(client, job);
        return Outcome::Infra(format!("not an object id: {:?}", job.object.chars().take(80).collect::<String>()));
    }
    let last = op.done_at.lock().unwrap().remove(&job.object);
    if let Some(t) = last.filter(|t| t.elapsed() < AGAIN) {
        // The filter still offers a step that was done: it rests, so the
        // drone does not loop on it.
        release(client, job);
        cfg.skip.add(&job.object, Reason::Closed);
        return Outcome::Skipped(format!("done {}s ago and offered again; resting", t.elapsed().as_secs()));
    }
    let until = op.until.unwrap_or_else(crate::run_until);
    let keeper = job::Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    let (m, name) = job::split_op(&op.step_op);
    let mut n: u64 = 1;
    loop {
        let why = if keeper.lost() {
            Some("the lock was lost")
        } else if n > 1 && op.stop.load(Ordering::Relaxed) {
            Some("the drone stops")
        } else if n > 1 && Instant::now() >= until {
            Some("the run time is over")
        } else if n > op.max_portions {
            Some("too many portions under one lock")
        } else {
            None
        };
        if let Some(why) = why {
            drop(keeper);
            release(client, job);
            return Outcome::Infra(format!("{}: {why} after {} portions; the step goes on in a later run", job.object, n - 1));
        }
        let key = portion_key(&job.object, &job.lock, n);
        let mut tries = 0;
        let r = loop {
            let r = client.module_op(m, name, &json!({"id": job.object}), &key, Some((&job.lock, false)));
            let again = match &r {
                Err(Error::Infra(_)) => true,
                Err(e) => passing(e.error_id()),
                Ok(_) => false,
            };
            tries += 1;
            if !again || tries > REPEATS || keeper.lost() {
                break r;
            }
            std::thread::sleep(Duration::from_millis(if cfg!(test) { 0 } else { 2000 * tries as u64 }));
        };
        let what = format!("{} portion {n}", op.step_op);
        match r {
            Ok(rep) => {
                job::log_warnings(&job.object, &op.step_op, &rep.body);
                if more(&job.object, &op.step_op, &rep.body) {
                    n += 1;
                    continue;
                }
                drop(keeper);
                release(client, job);
                op.gave_up.lock().unwrap().remove(&job.object);
                remember(&op.done_at, &job.object, Instant::now());
                return Outcome::Done;
            }
            Err(e) if job::LOCK_LOST.contains(&e.error_id()) || (keeper.lost() && !matches!(e, Error::Refused { .. })) => {
                drop(keeper);
                release(client, job);
                return Outcome::Infra(format!("{}: {what}: the lock was lost ({}); nothing reported", job.object, e.error_id()));
            }
            Err(e) if matches!(e, Error::Infra(_)) || passing(e.error_id()) => {
                drop(keeper);
                let msg = i3cm_tickets::redact(&format!("{what}: {e}"));
                let runs = if matches!(e, Error::Infra(_)) {
                    let mut g = op.gave_up.lock().unwrap();
                    let c = g.entry(job.object.clone()).or_insert(0);
                    *c += 1;
                    *c
                } else {
                    0
                };
                if runs >= GIVE_UPS {
                    op.gave_up.lock().unwrap().remove(&job.object);
                    let f = Fail { error_id: UNAVAILABLE.into(), description: format!("unavailable in {runs} runs in a row; last: {msg}"), hint: None, retry: true };
                    return job::report_failure(client, cfg, op, job, Step::Fail(f));
                }
                release(client, job);
                cfg.skip.add(&job.object, if e.error_id() == "lock.held" { Reason::LockHeld } else { Reason::Unavailable });
                return Outcome::Infra(msg);
            }
            Err(e) => {
                drop(keeper);
                op.gave_up.lock().unwrap().remove(&job.object);
                let step = if cfg.closed_ids.iter().any(|c| c == e.error_id()) {
                    Step::Infra(format!("{}{what}: {}", job::CLOSED, e.error_id()))
                } else if NOT_PASSING.contains(&e.error_id()) {
                    // passing elsewhere, a refusal here (infra_or_fail would pass it)
                    let f = Fail { error_id: e.error_id().to_string(), description: i3cm_tickets::redact(&format!("{what}: {e}")), hint: None, retry: !op.failed_ids.iter().any(|x| x == e.error_id()) };
                    Step::Fail(f)
                } else {
                    match job::infra_or_fail(e, &what) {
                        // the module keeps the counter: retry unless named as failed
                        Step::Fail(mut f) => {
                            f.retry = !op.failed_ids.contains(&f.error_id);
                            Step::Fail(f)
                        }
                        s => s,
                    }
                };
                return job::report_failure(client, cfg, op, job, step);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;

    const STEP: &str = "POST /v1/modules/massmail/ops/stepPrepare";
    const FAIL: &str = "POST /v1/modules/massmail/ops/failPrepare";
    const ID: &str = "0f5e2b8a-6a3c-4c1e-9d2b-7f1a2b3c4d5e";

    fn cfg() -> JobConfig {
        JobConfig {
            filter: "@massmail:readyToPrepare".into(),
            events_filter: "@massmail:needsPrepare".into(),
            worker: WORKER.into(),
            input_op: String::new(),
            done_op: "massmail:stepPrepare".into(),
            fail_op: "massmail:failPrepare".into(),
            done_status: "done".into(),
            ttl: 600,
            budget: Duration::from_secs(30),
            attempts_attr: String::new(),
            max_attempts: 0,
            echo_sha256: false,
            retry_ids: vec!["massmail.list_unreadable".into()],
            closed_ids: vec!["massmail.not_preparing".into()],
            skip: Default::default(),
            work_on_frozen: false,
        }
    }

    fn job() -> Granted {
        Granted { object: ID.into(), lock: "L1".into(), expires_at: String::new() }
    }

    fn op() -> Op {
        Op::new("massmail:stepPrepare")
    }

    fn client(m: &Mock) -> Client {
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        c
    }

    fn mock() -> Mock {
        let m = Mock::start();
        m.answer(FAIL, 200, "{}", false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer("POST /v1/locks/L1/refresh", 200, "{}", false);
        m
    }

    fn keys(m: &Mock) -> Vec<String> {
        m.log().into_iter().filter(|l| l.starts_with(STEP)).map(|l| l.split("idem=").nth(1).unwrap_or("").split_whitespace().next().unwrap_or("").to_string()).collect()
    }

    fn released(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/L1")).count()
    }

    fn fails(m: &Mock) -> Vec<Value> {
        m.bodies(FAIL).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    #[test]
    fn a_more_chain_runs_without_pauses_and_done_releases() {
        let m = mock();
        for _ in 0..130 {
            m.queue(STEP, 200, r#"{"more": true}"#);
        }
        m.answer(STEP, 200, r#"{"done": true}"#, false);
        let t = std::time::Instant::now();
        let out = run_one(&client(&m), &cfg(), &op(), &job());
        assert_eq!(out, Outcome::Done);
        assert!(t.elapsed() < Duration::from_secs(10), "no pause between portions: {:?}", t.elapsed());
        let k = keys(&m);
        assert_eq!(k.len(), 131);
        assert_eq!(k[0], portion_key(ID, "L1", 1));
        assert_eq!(k[130], portion_key(ID, "L1", 131));
        assert_eq!(released(&m), 1);
        assert!(fails(&m).is_empty());
        let bodies: Vec<Value> = m.bodies(STEP).iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert!(bodies.iter().all(|b| *b == json!({"id": ID})), "the drone sends only the id");
        let lines: Vec<String> = m.log().into_iter().filter(|l| l.starts_with(STEP)).collect();
        assert!(lines.iter().all(|l| l.contains("lock=L1") && !l.contains("release=true")), "{:?}", &lines[..1]);
        assert!(m.log().iter().all(|l| l.starts_with(STEP) || l.starts_with("DELETE /v1/locks/") || l.starts_with("POST /v1/locks/")), "nothing else written: {:?}", m.log());
    }

    #[test]
    fn a_refusal_goes_to_fail_as_retry_unless_named_as_failed() {
        let m = mock();
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.answer(STEP, 422, r#"{"error_id": "massmail.odd", "description": "something odd"}"#, false);
        let out = run_one(&client(&m), &cfg(), &op(), &job());
        assert_eq!(out, Outcome::Retry("massmail.odd".into()), "the module keeps the counter");
        let f = fails(&m);
        assert_eq!(f.len(), 1);
        assert_eq!((f[0]["id"].as_str(), f[0]["status"].as_str(), f[0]["errorId"].as_str()), (Some(ID), Some("retry"), Some("massmail.odd")));
        assert!(f[0]["description"].as_str().unwrap().contains("something odd"));
        assert!(m.log().iter().any(|l| l.starts_with(FAIL) && l.contains("release=true")), "the fail op releases");
        // named as failed: failed at once
        let m = mock();
        m.answer(STEP, 422, r#"{"error_id": "massmail.bad_list", "description": "no address column"}"#, false);
        let mut o = op();
        o.failed_ids = vec!["massmail.bad_list".into()];
        assert_eq!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Failed("massmail.bad_list".into()));
        assert_eq!(fails(&m)[0]["status"], "failed");
        // --retry-ids still means retry
        let m = mock();
        m.answer(STEP, 422, r#"{"error_id": "massmail.list_unreadable"}"#, false);
        assert_eq!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Retry("massmail.list_unreadable".into()));
        // not passing here: a taken key is a refusal, not a resend
        let m = mock();
        m.answer(STEP, 409, r#"{"error_id": "idempotency.conflict"}"#, false);
        assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Retry("idempotency.conflict".into()));
        assert_eq!(keys(&m).len(), 1);
        assert!(!passing("ticket.invalid") && passing("lock.held") && !passing("massmail.odd"));
    }

    #[test]
    fn passing_errors_send_the_same_portion_again_under_the_same_key() {
        for id in job::PASSING.iter().filter(|i| passing(i)) {
            let m = mock();
            m.queue(STEP, 200, r#"{"more": true}"#);
            m.queue(STEP, 409, &format!(r#"{{"error_id": "{id}"}}"#));
            m.answer(STEP, 200, "{}", false);
            assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done, "{id}");
            assert_eq!(keys(&m), [portion_key(ID, "L1", 1), portion_key(ID, "L1", 2), portion_key(ID, "L1", 2)], "{id}");
            assert!(fails(&m).is_empty(), "{id}: no fail op");
        }
        // passing to the last: the lock goes back, nothing reported
        let m = mock();
        m.answer(STEP, 409, r#"{"error_id": "lock.held"}"#, false);
        assert!(matches!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Infra(_)));
        assert_eq!(keys(&m).len(), REPEATS as usize + 1);
        assert!(keys(&m).iter().all(|k| *k == portion_key(ID, "L1", 1)));
        assert!(fails(&m).is_empty() && released(&m) == 1);
        let c = cfg();
        let m = mock();
        m.answer(STEP, 409, r#"{"error_id": "tenant.busy"}"#, false);
        assert!(matches!(run_one(&client(&m), &c, &op(), &job()), Outcome::Infra(_)));
        assert_eq!(c.skip.reason(ID), Some(Reason::Unavailable), "rests");
    }

    #[test]
    fn a_lost_answer_sends_the_same_portion_again() {
        let m = mock();
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(STEP, 503, r#"{"error_id": "server.busy"}"#);
        m.answer(STEP, 200, "{}", false);
        assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done);
        let k = keys(&m);
        assert_eq!(k.first(), Some(&portion_key(ID, "L1", 1)));
        assert!(k.len() >= 3 && k[1..].iter().all(|x| *x == portion_key(ID, "L1", 2)), "{k:?}");
        assert!(fails(&m).is_empty());
    }

    #[test]
    fn a_closed_step_is_done_without_a_report() {
        let m = mock();
        m.answer(STEP, 409, r#"{"error_id": "massmail.not_preparing"}"#, false);
        let c = cfg();
        assert_eq!(run_one(&client(&m), &c, &op(), &job()), Outcome::Done);
        assert!(fails(&m).is_empty() && released(&m) == 1);
        assert_eq!(c.skip.len(), 1, "rests on the skip list");
    }

    #[test]
    fn a_stop_between_portions_releases_without_a_report() {
        let m = mock();
        let o = op();
        let stop = o.stop.clone();
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        // set while the first portion is answered
        m.before(STEP, move || stop.store(true, Ordering::Relaxed));
        let out = run_one(&client(&m), &cfg(), &o, &job());
        assert!(matches!(out, Outcome::Infra(ref s) if s.contains("stops after 1 portions")), "{out:?}");
        assert_eq!(keys(&m).len(), 1);
        assert!(fails(&m).is_empty() && released(&m) == 1);
    }

    #[test]
    fn the_lock_is_renewed_while_portions_run() {
        let m = mock();
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.answer(STEP, 200, "{}", false);
        // the second portion takes longer than half the lock time
        m.before(STEP, || std::thread::sleep(Duration::from_millis(1500)));
        let mut c = cfg();
        c.ttl = 2;
        assert_eq!(run_one(&client(&m), &c, &op(), &job()), Outcome::Done);
        assert!(m.log().iter().any(|l| l.starts_with("POST /v1/locks/L1/refresh")), "{:?}", m.log());
    }

    #[test]
    fn a_lost_lock_ends_the_chain_without_a_report() {
        // refused on a refresh while a portion runs
        let m = mock();
        m.answer("POST /v1/locks/L1/refresh", 404, r#"{"error_id": "lock.unknown"}"#, false);
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        m.before(STEP, || std::thread::sleep(Duration::from_millis(1500)));
        let mut c = cfg();
        c.ttl = 2;
        let out = run_one(&client(&m), &c, &op(), &job());
        assert!(matches!(out, Outcome::Infra(ref s) if s.contains("lock was lost")), "{out:?}");
        assert_eq!(keys(&m).len(), 1);
        assert!(fails(&m).is_empty() && released(&m) == 1);
        // refused by the step operation
        for id in job::LOCK_LOST {
            let m = mock();
            m.queue(STEP, 200, r#"{"more": true}"#);
            m.answer(STEP, 409, &format!(r#"{{"error_id": "{id}"}}"#), false);
            assert!(matches!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Infra(_)), "{id}");
            assert_eq!(keys(&m).len(), 2, "{id}: no resend");
            assert!(fails(&m).is_empty(), "{id}: no fail op");
        }
    }

    #[test]
    fn a_step_unavailable_rests_and_the_third_run_reports_retry() {
        let m = mock();
        m.answer(STEP, 503, r#"{"error_id": "server.error"}"#, false);
        let (c, o) = (cfg(), op());
        for run in 1..GIVE_UPS {
            assert!(matches!(run_one(&client(&m), &c, &o, &job()), Outcome::Infra(_)), "run {run}");
            assert_eq!(c.skip.reason(ID), Some(Reason::Unavailable), "run {run}: rests");
            assert!(fails(&m).is_empty(), "run {run}");
        }
        assert_eq!(run_one(&client(&m), &c, &o, &job()), Outcome::Retry(UNAVAILABLE.into()));
        let f = fails(&m);
        assert_eq!((f.len(), f[0]["status"].as_str(), f[0]["errorId"].as_str()), (1, Some("retry"), Some(UNAVAILABLE)));
        // the count starts again after a report
        assert!(matches!(run_one(&client(&m), &c, &o, &job()), Outcome::Infra(_)));
        assert_eq!(fails(&m).len(), 1);
    }

    #[test]
    fn only_a_boolean_more_goes_on_and_a_done_offered_again_rests() {
        for body in [r#"{"more": "yes"}"#, r#"{"more": 1}"#, "[1]", "", r#""more""#] {
            let m = mock();
            m.answer(STEP, 200, body, false);
            assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done, "{body}");
            assert_eq!(keys(&m).len(), 1, "{body}");
        }
        let m = mock();
        m.answer(STEP, 200, "{}", false);
        let (c, o) = (cfg(), op());
        assert_eq!(run_one(&client(&m), &c, &o, &job()), Outcome::Done);
        assert!(matches!(run_one(&client(&m), &c, &o, &job()), Outcome::Skipped(_)));
        assert_eq!(keys(&m).len(), 1, "not called again");
        assert_eq!(c.skip.reason(ID), Some(Reason::Closed));
        assert_eq!(released(&m), 2);
    }

    #[test]
    fn the_run_time_ends_between_portions() {
        let m = mock();
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        let mut o = op();
        o.until = Some(Instant::now());
        let out = run_one(&client(&m), &cfg(), &o, &job());
        assert!(matches!(out, Outcome::Infra(ref s) if s.contains("run time")), "{out:?}");
        assert_eq!(keys(&m).len(), 1);
        assert!(fails(&m).is_empty() && released(&m) == 1);
    }

    #[test]
    fn too_many_portions_give_the_lock_back() {
        let m = mock();
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        let mut o = op();
        o.max_portions = 5;
        assert!(matches!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Infra(_)));
        assert_eq!(keys(&m).len(), 5);
        assert!(fails(&m).is_empty() && released(&m) == 1);
    }
}
