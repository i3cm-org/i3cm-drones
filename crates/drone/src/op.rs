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
//!   the drone releases the lock, waits a second and locks the same object
//!   again (`POST /v1/locks` with its id), so others (the author, a cancel)
//!   can get in between portions; then the next portion goes under the new
//!   lock. Someone else holding it then (`lock.held`), or the object gone or
//!   not granted: the object rests 30 s; nothing reported. A stop or the end
//!   of the run time, also during the gap, ends the run without a re-lock. Without `more` the step is done (the module took the part
//!   type off) and the drone releases the lock. The lock is renewed while a
//!   portion runs; there is no time limit per object
//! * `{"later": true, "retryAfter": s}` (also with `more`, which it goes
//!   before): the module cannot go on now (no failed attempt). The drone
//!   releases the lock, reports nothing and lets the object rest `s` seconds
//!   (60 when missing, 5 to 3600); the next run starts anew; ten such
//!   answers in a row on one object are logged as a warning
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
//! With the kernel's failure path (`--fail-with kernel`) the executor
//! follows the operations contract: `stepX {id, tx?, portion}`; the `tx` of
//! an answer goes with the next portion, numbered after the `portion` the
//! answer names (the module's own count: a resumed `tx` goes on from its
//! stored portion), else counted by the drone from 1 per transaction; the key is `op:<id>:<tx>:<portion>`, without a `tx`
//! `op:<id>:<lock>:<n>` (`n` the drone's distinct calls under this lock,
//! from 1; not the portion, which starts again after a rollback), and for
//! the first call of a run, which knows
//! no `tx` yet, `op:<id>:new:<lock>`. A refusal with `params.final: true` (or
//! named in `--failed-ids`) goes to `failX {id, tx?, kind: "failed", error:
//! {id, message}}` and then to the kernel's `fail` with `final`; any other
//! refusal that does not pass to `failX` with `kind: "retry"` and the
//! kernel's `fail` without `final`. `failX` runs under the lock without
//! releasing it and is optional; the kernel counts.
//!
//! On the old contract (failures through the module's fail operation,
//! without `--fail-with kernel`) the key of a portion is
//! `op:<id>:<lock>.<n>`: `n` counts the drone's distinct calls under this
//! lock from 1, so it is 1 as each portion has its own lock, and rises only
//! when a re-lock gives the same lock again. A portion sent again after a lost answer or a
//! passing error keeps its key; after a 2xx the next one, under its new lock,
//! gets a new key. The lock is part of it, so a step
//! done again later (under a new lock) never meets a key whose 2xx answer the
//! core still keeps. An object offered again after its step was done is
//! worked again; when its step is then done again within two minutes of the
//! last done, it rests 30 s. A closed id from `stepX` lets it rest as usual.

use crate::job::{self, Executor, Fail, FailWith, JobConfig, Outcome, Step};
use crate::skip::Reason;
use i3cm_core_client::{Error, Granted};
use crate::held::HeldExt;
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
/// A step done again within this time of the last done: the object rests
/// briefly (a module whose condition keeps offering a done object does not
/// keep the drone busy).
const DONE_AGAIN: Duration = Duration::from_secs(120);
/// Portions of one object at most in one run (across its re-locks): a
/// module that answers `more` for ever does not hold the drone for ever.
pub const DEFAULT_MAX_PORTIONS: u64 = 100_000;
/// The rest of an answer `later` without a usable `retryAfter`.
pub const LATER_DEFAULT: u64 = 60;
/// The shortest rest after `later`: a module answering it at once again
/// does not keep the drone busy.
pub const LATER_MIN: u64 = 5;
/// `later` answers in a row on one object that bring a warning (and every
/// so many after).
pub const LATER_WARN: u32 = 10;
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
    /// `later` answers in a row per object.
    laters: Mutex<HashMap<String, u32>>,
}

impl Op {
    pub fn new(step_op: &str) -> Op {
        Op { step_op: step_op.into(), stop: Default::default(), max_portions: DEFAULT_MAX_PORTIONS, failed_ids: vec![], until: None, gave_up: Default::default(), done_at: Default::default(), laters: Default::default() }
    }
}


/// The key of portion `n` under `lock`.
pub fn portion_key(id: &str, lock: &str, n: u64) -> String {
    format!("op:{id}:{lock}.{n}")
}

/// The key of a portion by the operations contract (the kernel's failure
/// path): with a `tx` `op:<id>:<tx>:<portion>`; without one
/// `op:<id>:<lock>:<call>`, `call` counting the drone's distinct calls under
/// this lock from 1 (not the module's portion, which starts at 1 again after
/// a rollback), and for a new start (the first call of a run)
/// `op:<id>:new:<lock>`.
pub fn contract_key(id: &str, tx: Option<&str>, lock: &str, portion: u64, call: u64, new_start: bool) -> String {
    match tx {
        Some(tx) => format!("op:{id}:{tx}:{portion}"),
        None if new_start => format!("op:{id}:new:{lock}"),
        None => format!("op:{id}:{lock}:{call}"),
    }
}

/// The `tx` of a step's answer; an empty one is none.
fn tx_of(body: &Value) -> Option<String> {
    body["tx"].as_str().filter(|t| !t.is_empty()).map(String::from)
}

/// Reports a failure. On the kernel's path a [`Step::Fail`] first goes to
/// the module's fail operation as a clean-up (`kind`, `error`, `tx`; under
/// the lock, not releasing it), then to the kernel's `fail`; the rest as
/// the job framework reports it.
fn report(client: &Client, cfg: &JobConfig, op: &Op, job: &Granted, step: Step, tx: Option<&str>) -> Outcome {
    let mut f = match step {
        Step::Fail(f) if cfg.fail_with == FailWith::Kernel => f,
        s => return job::report_failure(client, cfg, op, job, s),
    };
    if cfg.retry_ids.iter().any(|r| r == &f.error_id) {
        f.retry = true;
        f.refusal_final = f.refusal_final.map(|_| false);
    }
    let fin = job::kernel_final(&f);
    if !cfg.fail_op.is_empty() {
        let message: String = i3cm_tickets::redact(&f.description).chars().map(|c| if c.is_control() { ' ' } else { c }).take(job::MAX_MESSAGE).collect();
        let mut body = json!({"id": job.object, "kind": if fin { "failed" } else { "retry" }, "error": {"id": f.error_id, "message": message}});
        if let Some(tx) = tx {
            body["tx"] = json!(tx);
        }
        let (m, name) = job::split_op(&cfg.fail_op);
        match client.module_op_held(m, name, &body, &job::job_key(job, &cfg.fail_op), Some((&job.lock, false))) {
            Ok(r) => job::log_warnings(&job.object, &cfg.fail_op, &r.body),
            // a protected room (400 or 403): no report, nothing counted
            Err(e) if e.error_id() == job::PROTECTED => {
                let _ = client.release_lock_held(&job.lock);
                job::rest_protected(&cfg.skip, &job.object, &cfg.fail_op);
                return Outcome::Infra(i3cm_tickets::redact(&format!("{}: {e}", cfg.fail_op)));
            }
            Err(e) if job::is_stop(&e) => {
                let _ = client.release_lock_held(&job.lock);
                return Outcome::Stop(i3cm_tickets::redact(&format!("{}: {e}", cfg.fail_op)));
            }
            Err(e) => job::say(format!("job: {}: {} failed ({}); the kernel is told all the same", job.object, cfg.fail_op, i3cm_tickets::redact(&e.to_string()))),
        }
    }
    job::report_to_kernel(client, cfg, op, job, &f, fin)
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
    let _ = client.release_lock_held(&job.lock);
}

/// Notes a done step; true when the one before on the object was done less
/// than [`DONE_AGAIN`] ago.
fn done_again(op: &Op, object: &str) -> bool {
    let mut m = op.done_at.lock().unwrap();
    if m.len() >= REMEMBERED && !m.contains_key(object) {
        m.clear();
    }
    m.insert(object.to_string(), Instant::now()).is_some_and(|t| t.elapsed() < DONE_AGAIN)
}

/// Locks the object again between two portions; `Err` is how the run ends
/// on it (nothing reported, nothing held).
fn relock(client: &Client, cfg: &JobConfig, object: &str, portions: u64) -> Result<Granted, Outcome> {
    let after = format!("{object}: re-lock after {portions} portions");
    match client.lock_object_held(object, cfg.ttl) {
        Ok(g) => match g.into_iter().find(|g| g.object == object) {
            Some(g) => Ok(g),
            None => {
                cfg.skip.add(object, Reason::NotRelocked);
                Err(Outcome::Skipped(format!("{after}: not granted; resting {} s", crate::skip::HELD_REST)))
            }
        },
        // a protected room (400 or 403): it rests, the step goes on later
        Err(e) if e.error_id() == job::PROTECTED => {
            job::rest_protected(&cfg.skip, object, &after);
            Err(Outcome::Infra(job::protected_line(&after, &e)))
        }
        Err(e) if e.error_id() == "lock.held" => {
            cfg.skip.add(object, Reason::HeldBetween);
            Err(Outcome::Skipped(format!("{after}: locked by someone else; resting {} s", crate::skip::HELD_REST)))
        }
        // The core answers a lock on an object that is gone or no longer
        // lockable for this account with 404 rights.denied (an Auth error
        // in the client): gone, not a refusal of the drone's rights.
        Err(e @ Error::Refused { status: 404, .. }) | Err(e @ Error::Auth { status: 404, .. }) if !matches!(e, Error::Auth { .. }) || e.error_id() == "rights.denied" => {
            cfg.skip.add(object, Reason::NotRelocked);
            Err(Outcome::Skipped(format!("{after}: {} (gone); resting {} s", e.error_id(), crate::skip::HELD_REST)))
        }
        Err(e) => Err(match job::infra_or_fail(e, &after) {
            Step::Stop(m) => Outcome::Stop(m),
            Step::Infra(m) => Outcome::Infra(m),
            Step::Fail(f) => Outcome::Infra(format!("{}: {}; nothing reported", f.description, f.error_id)),
        }),
    }
}

/// The rest a 2xx answer asks for with `"later": true` (the JSON boolean;
/// it goes before `more`): `retryAfter` seconds, [`LATER_DEFAULT`] when
/// missing or no whole number, clamped to
/// [`LATER_MIN`]..[`crate::skip::LATER_MAX`]. A `later` that is no boolean
/// is logged and ignored.
fn later(object: &str, op: &str, body: &Value) -> Option<u64> {
    match body.get("later") {
        Some(Value::Bool(true)) => {}
        None | Some(Value::Null) | Some(Value::Bool(false)) => return None,
        Some(v) => {
            eprintln!("job: {object}: {op} answered later = {}, not a boolean; ignored", v.to_string().chars().take(40).collect::<String>());
            return None;
        }
    }
    Some(body.get("retryAfter").and_then(Value::as_u64).unwrap_or(LATER_DEFAULT).clamp(LATER_MIN, crate::skip::LATER_MAX))
}

/// Counts a `later` answer on `object`; the count when it is the
/// [`LATER_WARN`]th in a row (or a multiple of it), for a warning.
fn later_again(op: &Op, object: &str) -> Option<u32> {
    let mut m = op.laters.lock().unwrap();
    if m.len() >= REMEMBERED && !m.contains_key(object) {
        m.clear();
    }
    let c = m.entry(object.to_string()).or_insert(0);
    *c += 1;
    c.is_multiple_of(LATER_WARN).then_some(*c)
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
    let until = op.until.unwrap_or_else(crate::run_until);
    // The lock held now: a new one after each re-lock.
    let mut job = job.clone();
    let job = &mut job;
    let mut keeper = job::Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    let (m, name) = job::split_op(&op.step_op);
    // `n` counts the portions of this run; each has its own lock.
    let mut n: u64 = 1;
    // The operations contract (the kernel's failure path): the `tx` of the
    // last answer and the portion within it.
    let contract = cfg.fail_with == FailWith::Kernel;
    let mut tx: Option<String> = None;
    let mut portion: u64 = 1;
    // The drone's distinct calls under the lock held, for the key without a
    // `tx` and the old contract's key; a resend keeps it. Each portion has its own lock, so it is 1,
    // unless the re-lock gives the same lock again: then it rises.
    let mut call: u64 = 1;
    loop {
        let why = if keeper.lost() {
            Some("the lock was lost")
        } else if n > 1 && op.stop.load(Ordering::Relaxed) {
            Some("the drone stops")
        } else if n > 1 && Instant::now() >= until {
            Some("the run time is over")
        } else if n > op.max_portions {
            Some("too many portions in one run")
        } else {
            None
        };
        if let Some(why) = why {
            drop(keeper);
            release(client, job);
            return Outcome::Infra(format!("{}: {why} after {} portions; the step goes on in a later run", job.object, n - 1));
        }
        let (key, body) = if contract {
            let mut b = json!({"id": job.object, "portion": portion});
            if let Some(t) = &tx {
                b["tx"] = json!(t);
            }
            (contract_key(&job.object, tx.as_deref(), &job.lock, portion, call, n == 1), b)
        } else {
            (portion_key(&job.object, &job.lock, call), json!({"id": job.object}))
        };
        let mut tries = 0;
        let r = loop {
            let r = client.module_op_held(m, name, &body, &key, Some((&job.lock, false)));
            let again = match &r {
                Err(Error::Infra(_)) => true,
                // a protected room stays so for minutes or hours: no resend
                // within the run, the object rests (below)
                Err(e) => passing(e.error_id()) && e.error_id() != job::PROTECTED,
                Ok(_) => false,
            };
            tries += 1;
            if !again || tries > REPEATS || keeper.lost() {
                break r;
            }
            std::thread::sleep(Duration::from_millis(if cfg!(test) { 0 } else { 2000 * tries as u64 }));
        };
        let what = format!("{} portion {n}", op.step_op);
        let wait = match &r {
            Ok(rep) => later(&job.object, &op.step_op, &rep.body),
            Err(_) => None,
        };
        if wait.is_none() {
            // any other answer ends a row of `later`
            op.laters.lock().unwrap().remove(&job.object);
        }
        match r {
            Ok(rep) => {
                job::log_warnings(&job.object, &op.step_op, &rep.body);
                if let Some(rest) = wait {
                    // The module cannot go on now: no failed attempt,
                    // nothing reported; the next run starts anew (the
                    // module resumes its open `tx`).
                    drop(keeper);
                    release(client, job);
                    op.gave_up.lock().unwrap().remove(&job.object);
                    cfg.skip.add_exactly(&job.object, Reason::Later, rest);
                    if let Some(c) = later_again(op, &job.object) {
                        eprintln!("job: WARNING: {}: {} answered later {c} times in a row; the module does not get on with the object", job.object, op.step_op);
                    }
                    return Outcome::Skipped(format!("{what}: the module asks to come back later; resting {rest} s"));
                }
                if more(&job.object, &op.step_op, &rep.body) {
                    n += 1;
                    if contract {
                        // The module names the portion it applied (a
                        // resumed `tx` goes on from its stored one);
                        // without it a new `tx` (the first, or a new start)
                        // had its portion 1 now.
                        let now = tx_of(&rep.body);
                        portion = match rep.body["portion"].as_u64().filter(|p| *p > 0) {
                            Some(p) => p.saturating_add(1),
                            None if now.is_some() && now != tx => 2,
                            None => portion + 1,
                        };
                        tx = now;
                    }
                    // Between portions the lock goes back for a moment, so
                    // others can get in; checks first, no re-lock for nothing.
                    let why = if keeper.lost() {
                        Some("the lock was lost")
                    } else if op.stop.load(Ordering::Relaxed) {
                        Some("the drone stops")
                    } else if Instant::now() >= until {
                        Some("the run time is over")
                    } else if n > op.max_portions {
                        Some("too many portions in one run")
                    } else {
                        None
                    };
                    drop(keeper);
                    if let Err(e) = client.release_lock_held(&job.lock) {
                        // The lock may then still stand: the re-lock may meet it as lock.held.
                        eprintln!("job: {}: releasing the lock between portions failed: {}", job.object, i3cm_tickets::redact(&e.to_string()));
                    }
                    if let Some(why) = why {
                        return Outcome::Infra(format!("{}: {why} after {} portions; the step goes on in a later run", job.object, n - 1));
                    }
                    std::thread::sleep(Duration::from_millis(if cfg!(test) { 0 } else { 1000 }));
                    // The gap may have brought the stop or the end of the run time.
                    let why = if op.stop.load(Ordering::Relaxed) {
                        Some("the drone stops")
                    } else if Instant::now() >= until {
                        Some("the run time is over")
                    } else {
                        None
                    };
                    if let Some(why) = why {
                        return Outcome::Infra(format!("{}: {why} after {} portions; the step goes on in a later run", job.object, n - 1));
                    }
                    match relock(client, cfg, &job.object, n - 1) {
                        Ok(g) => {
                            call = if g.lock == job.lock { call + 1 } else { 1 };
                            *job = g;
                        }
                        Err(o) => return o,
                    }
                    keeper = job::Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
                    continue;
                }
                drop(keeper);
                release(client, job);
                op.gave_up.lock().unwrap().remove(&job.object);
                job::protected_over(&job.object);
                if done_again(op, &job.object) {
                    cfg.skip.add(&job.object, Reason::DoneTwice);
                    eprintln!("job: {}: step done twice within {} s; resting {} s", job.object, DONE_AGAIN.as_secs(), crate::skip::HELD_REST);
                }
                return Outcome::Done;
            }
            Err(e) if job::LOCK_LOST.contains(&e.error_id()) || (keeper.lost() && !matches!(e, Error::Refused { .. })) => {
                drop(keeper);
                release(client, job);
                return Outcome::Infra(format!("{}: {what}: the lock was lost ({}); nothing reported", job.object, e.error_id()));
            }
            Err(e) if matches!(e, Error::Infra(_)) || passing(e.error_id()) => {
                drop(keeper);
                let msg = if e.error_id() == job::PROTECTED { job::protected_line(&what, &e) } else { i3cm_tickets::redact(&format!("{what}: {e}")) };
                // A busy core or tenant says nothing about the step: rest
                // without counting towards giving up.
                // The client turns these into Infra; their id is in the text.
                let busy = matches!(&e, Error::Infra(m) if ["tenant.busy", "server.busy", "order.retry"].iter().any(|id| m.contains(id)));
                let runs = if matches!(e, Error::Infra(_)) && !busy {
                    let mut g = op.gave_up.lock().unwrap();
                    if g.len() >= REMEMBERED && !g.contains_key(&job.object) {
                        g.clear();
                    }
                    let c = g.entry(job.object.clone()).or_insert(0);
                    *c += 1;
                    *c
                } else {
                    0
                };
                if runs >= GIVE_UPS {
                    op.gave_up.lock().unwrap().remove(&job.object);
                    let f = Fail { error_id: UNAVAILABLE.into(), description: format!("unavailable in {runs} runs in a row; last: {msg}"), hint: None, retry: true, refusal_final: None };
                    return report(client, cfg, op, job, Step::Fail(f), tx.as_deref());
                }
                release(client, job);
                if e.error_id() == job::PROTECTED {
                    job::rest_protected(&cfg.skip, &job.object, &what);
                } else {
                    cfg.skip.add(&job.object, if e.error_id() == "lock.held" { Reason::LockHeld } else { Reason::Unavailable });
                }
                return Outcome::Infra(msg);
            }
            Err(e) => {
                drop(keeper);
                op.gave_up.lock().unwrap().remove(&job.object);
                let step = if cfg.closed_ids.iter().any(|c| c == e.error_id()) {
                    Step::Infra(format!("{}{what}: {}", job::CLOSED, e.error_id()))
                } else if NOT_PASSING.contains(&e.error_id()) {
                    // passing elsewhere, a refusal here (infra_or_fail would pass it)
                    let named = op.failed_ids.iter().any(|x| x == e.error_id());
                    let f = Fail { error_id: e.error_id().to_string(), description: i3cm_tickets::redact(&format!("{what}: {e}")), hint: None, retry: !named, refusal_final: Some(named) };
                    Step::Fail(f)
                } else {
                    match job::infra_or_fail(e, &what) {
                        // the module keeps the counter: retry unless named as failed
                        Step::Fail(mut f) => {
                            let named = op.failed_ids.contains(&f.error_id);
                            f.retry = !named;
                            // the kernel's path: final when named or when
                            // the refusal said `params.final: true`
                            f.refusal_final = Some(named || f.refusal_final == Some(true));
                            Step::Fail(f)
                        }
                        s => s,
                    }
                };
                return report(client, cfg, op, job, step, tx.as_deref());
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
            fail_with: Default::default(),
            fail_type: String::new(),
            fail_route: None,
            failed_ids: vec![],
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
        let m = crate::job::test_mock();
        m.answer(FAIL, 200, "{}", false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        m.answer("POST /v1/locks/L1/refresh", 200, "{}", false);
        // the re-lock between portions, unless a test queues its own
        m.answer(LOCKS, 200, &grant("LR"), false);
        m.answer("DELETE /v1/locks/LR", 200, "{}", false);
        m.answer("POST /v1/locks/LR/refresh", 200, "{}", false);
        m
    }

    const LOCKS: &str = "POST /v1/locks";

    fn grant(lock: &str) -> String {
        json!({"lock": lock, "mode": "write", "objects": [ID], "expires": "t"}).to_string()
    }

    fn relocks(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.split_whitespace().nth(1) == Some("/v1/locks") && l.starts_with("POST")).count()
    }

    fn keys(m: &Mock) -> Vec<String> {
        m.log().into_iter().filter(|l| l.starts_with(STEP)).map(|l| l.split("idem=").nth(1).unwrap_or("").split_whitespace().next().unwrap_or("").to_string()).collect()
    }

    /// Releases of any lock.
    fn released(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/")).count()
    }

    fn fails(m: &Mock) -> Vec<Value> {
        m.bodies(FAIL).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    const KFAIL: &str = "POST /v1/objects/0f5e2b8a-6a3c-4c1e-9d2b-7f1a2b3c4d5e/fail";

    fn kcfg(m: &Mock) -> JobConfig {
        let route = job::FailRoute { base: m.base(), token: job::FailToken::Fixed("t".into()), idempotent: false };
        JobConfig { fail_with: FailWith::Kernel, fail_type: "massmail:Preparing".into(), fail_route: Some(Arc::new(route)), ..cfg() }
    }

    fn kmock(failed: bool) -> Mock {
        let m = mock();
        m.answer(KFAIL, 200, &json!({"attempts": 1, "retries": 3, "failed": failed, "counted": true}).to_string(), false);
        m
    }

    fn steps(m: &Mock) -> Vec<Value> {
        m.bodies(STEP).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    #[test]
    fn the_contract_carries_tx_and_portion_and_keys_by_them() {
        let m = kmock(false);
        m.queue(STEP, 200, r#"{"more": true, "tx": "T1"}"#);
        m.queue(LOCKS, 200, &grant("L2"));
        m.queue(STEP, 200, r#"{"more": true, "tx": "T1", "progress": {"done": 2, "total": 5}}"#);
        m.queue(LOCKS, 200, &grant("L3"));
        // the module started anew (a new tx): that answer was its portion 1
        m.queue(STEP, 200, r#"{"more": true, "tx": "T2"}"#);
        m.queue(LOCKS, 200, &grant("L4"));
        m.answer(STEP, 200, r#"{"more": false}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Done);
        assert_eq!(keys(&m), [format!("op:{ID}:new:L1"), format!("op:{ID}:T1:2"), format!("op:{ID}:T1:3"), format!("op:{ID}:T2:2")]);
        assert_eq!(steps(&m), [json!({"id": ID, "portion": 1}), json!({"id": ID, "tx": "T1", "portion": 2}), json!({"id": ID, "tx": "T1", "portion": 3}), json!({"id": ID, "tx": "T2", "portion": 2})]);
        assert!(fails(&m).is_empty() && m.bodies(KFAIL).is_empty());
    }

    #[test]
    fn a_resumed_tx_goes_on_from_the_portion_the_module_names() {
        // a second run: the first call knows no tx; the module takes up its
        // stored one and applied its portion 5
        let m = kmock(false);
        m.queue(STEP, 200, r#"{"more": true, "tx": "T9", "portion": 5}"#);
        m.queue(LOCKS, 200, &grant("L2"));
        // a lost answer: the same portion again under the tx key
        m.queue(STEP, 503, r#"{"error_id": "server.busy"}"#);
        m.queue(STEP, 503, r#"{"error_id": "server.busy"}"#);
        m.queue(STEP, 503, r#"{"error_id": "server.busy"}"#);
        m.queue(STEP, 200, r#"{"more": true, "tx": "T9"}"#);
        m.queue(LOCKS, 200, &grant("L3"));
        m.answer(STEP, 200, r#"{"more": false, "tx": "T9", "portion": 7}"#, false);
        let mut c = client(&m);
        c.backoff = Duration::ZERO;
        assert_eq!(run_one(&c, &kcfg(&m), &op(), &job()), Outcome::Done);
        let k = keys(&m);
        assert_eq!(k.first(), Some(&format!("op:{ID}:new:L1")));
        assert!(k[1..k.len() - 1].iter().all(|x| *x == format!("op:{ID}:T9:6")), "{k:?}");
        assert!(k.len() >= 4, "resent: {k:?}");
        assert_eq!(k.last(), Some(&format!("op:{ID}:T9:7")));
        let b = steps(&m);
        assert_eq!(b[1], json!({"id": ID, "tx": "T9", "portion": 6}));
        assert_eq!(b.last().unwrap(), &json!({"id": ID, "tx": "T9", "portion": 7}));
    }

    #[test]
    fn tickets_never_reach_the_fail_op_or_the_kernel() {
        let m = kmock(false);
        m.answer(STEP, 422, r#"{"error_id": "tpl.odd", "description": "ticket tk_0123456789abcdef0123456789abcdef refused"}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Retry("tpl.odd".into()));
        let f = fails(&m);
        assert!(!f[0].to_string().contains("tk_0123456789abcdef"), "{}", f[0]);
        let k = String::from_utf8(m.bodies(KFAIL)[0].clone()).unwrap();
        assert!(!k.contains("tk_0123456789abcdef"), "{k}");
    }

    #[test]
    fn without_tx_the_key_is_the_lock_and_the_portion() {
        let m = kmock(false);
        m.queue(STEP, 200, r#"{"more": true, "tx": ""}"#);
        m.queue(LOCKS, 200, &grant("L2"));
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(LOCKS, 200, &grant("L3"));
        // a lost answer: the same portion under the same key
        m.queue(STEP, 503, r#"{"error_id": "server.busy"}"#);
        m.answer(STEP, 200, r#"{"more": false}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Done);
        let k = keys(&m);
        assert_eq!(k[..3], [format!("op:{ID}:new:L1"), format!("op:{ID}:L2:1"), format!("op:{ID}:L3:1")]);
        assert!(k[3..].iter().all(|x| *x == format!("op:{ID}:L3:1")), "{k:?}");
        assert!(steps(&m).iter().all(|b| b.get("tx").is_none()));
    }

    #[test]
    fn a_final_refusal_goes_to_fail_op_as_failed_then_to_the_kernel_with_final() {
        let m = kmock(true);
        m.queue(STEP, 200, r#"{"more": true, "tx": "T1"}"#);
        m.answer(STEP, 422, r#"{"error_id": "tpl.missing_data", "description": "field x", "params": {"final": true}}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Failed("tpl.missing_data".into()));
        let f = fails(&m);
        assert_eq!(f.len(), 1);
        assert_eq!((f[0]["kind"].as_str(), f[0]["tx"].as_str(), f[0]["error"]["id"].as_str()), (Some("failed"), Some("T1"), Some("tpl.missing_data")));
        assert!(f[0]["error"]["message"].as_str().unwrap().contains("field x"));
        assert!(f[0].get("status").is_none(), "the contract's names");
        let k: Vec<Value> = m.bodies(KFAIL).iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert_eq!((k.len(), k[0]["final"].as_bool(), k[0]["type"].as_str()), (1, Some(true), Some("massmail:Preparing")));
        assert!(k[0]["message"].as_str().unwrap().starts_with("tpl.missing_data: "));
        // fail op under the lock, not releasing; then the kernel; then the release
        let log = m.log();
        let at = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap_or_else(|| panic!("{p}: {log:?}"));
        assert!(log[at(FAIL)].contains("lock=LR") && !log[at(FAIL)].contains("release=true"), "{log:?}");
        assert!(at(FAIL) < at(KFAIL) && at(KFAIL) < at("DELETE /v1/locks/LR"), "{log:?}");
    }

    #[test]
    fn another_refusal_goes_as_retry_and_passing_errors_report_nothing() {
        let m = kmock(false);
        m.answer(STEP, 422, r#"{"error_id": "tpl.odd", "description": "odd"}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Retry("tpl.odd".into()));
        assert_eq!(fails(&m)[0]["kind"], "retry");
        assert!(fails(&m)[0].get("tx").is_none());
        let k: Value = serde_json::from_slice(&m.bodies(KFAIL)[0]).unwrap();
        assert_eq!(k["final"], false);
        // the kernel says the limit is reached
        let m = kmock(true);
        m.answer(STEP, 422, r#"{"error_id": "tpl.odd"}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Failed("tpl.odd".into()));
        // named in --failed-ids: failed and final
        let m = kmock(true);
        m.answer(STEP, 422, r#"{"error_id": "tpl.bad_run"}"#, false);
        let mut o = op();
        o.failed_ids = vec!["tpl.bad_run".into()];
        assert_eq!(run_one(&client(&m), &kcfg(&m), &o, &job()), Outcome::Failed("tpl.bad_run".into()));
        assert_eq!(fails(&m)[0]["kind"], "failed");
        // passing: no fail op, no kernel
        let m = kmock(false);
        m.answer(STEP, 409, r#"{"error_id": "lock.held"}"#, false);
        assert!(matches!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Infra(_)));
        assert!(fails(&m).is_empty() && m.bodies(KFAIL).is_empty());
        // without a fail op only the kernel
        let m = kmock(false);
        m.answer(STEP, 422, r#"{"error_id": "tpl.odd"}"#, false);
        let c = JobConfig { fail_op: String::new(), ..kcfg(&m) };
        assert_eq!(run_one(&client(&m), &c, &op(), &job()), Outcome::Retry("tpl.odd".into()));
        assert!(fails(&m).is_empty() && m.bodies(KFAIL).len() == 1);
        // the old path stays the default: status, no kernel, params.final ignored
        let m = kmock(true);
        m.answer(STEP, 422, r#"{"error_id": "tpl.missing_data", "params": {"final": true}}"#, false);
        assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Retry("tpl.missing_data".into()));
        assert_eq!(fails(&m)[0]["status"], "retry");
        assert!(m.bodies(KFAIL).is_empty());
        assert_eq!(steps(&m), [json!({"id": ID})]);
    }

    #[test]
    fn between_portions_the_lock_goes_back_and_the_object_is_locked_again() {
        let m = mock();
        for n in 2..=12 {
            m.queue(STEP, 200, r#"{"more": true}"#);
            m.queue(LOCKS, 200, &grant(&format!("L{n}")));
        }
        m.answer(STEP, 200, r#"{"done": true}"#, false);
        let out = run_one(&client(&m), &cfg(), &op(), &job());
        assert_eq!(out, Outcome::Done);
        // each portion under its own lock, with a new key
        let k = keys(&m);
        assert_eq!(k.len(), 12);
        for (i, key) in k.iter().enumerate() {
            assert_eq!(*key, portion_key(ID, &format!("L{}", i + 1), 1));
        }
        let lines: Vec<String> = m.log().into_iter().filter(|l| l.starts_with(STEP)).collect();
        for (i, l) in lines.iter().enumerate() {
            assert!(l.contains(&format!("lock=L{} ", i + 1)) && !l.contains("release=true"), "{l}");
        }
        // released, then locked again: step, release, lock, step, ...
        let kinds: Vec<&str> = m.log().iter().map(|l| if l.starts_with(STEP) { "step" } else if l.starts_with("DELETE /v1/locks/") { "release" } else if l.starts_with("POST /v1/locks ") { "lock" } else { "other" }).collect::<Vec<_>>().into_iter().filter(|k| *k != "other").collect();
        assert_eq!(&kinds[..7], ["step", "release", "lock", "step", "release", "lock", "step"]);
        assert_eq!(kinds.last(), Some(&"release"));
        for n in 1..=12 {
            assert_eq!(m.log().iter().filter(|l| l.starts_with(&format!("DELETE /v1/locks/L{n} "))).count(), 1, "L{n} released once");
        }
        let lock_bodies: Vec<Value> = m.bodies(LOCKS).iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert_eq!(lock_bodies.len(), 11);
        assert!(lock_bodies.iter().all(|b| *b == json!({"objects": [ID], "mode": "write", "ttl": 600})), "{:?}", lock_bodies[0]);
        assert!(fails(&m).is_empty());
        let bodies: Vec<Value> = m.bodies(STEP).iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert!(bodies.iter().all(|b| *b == json!({"id": ID})), "the drone sends only the id");
        assert!(m.log().iter().all(|l| l.starts_with(STEP) || l.starts_with("DELETE /v1/locks/") || l.starts_with("POST /v1/locks")), "nothing else written: {:?}", m.log());
    }

    #[test]
    fn someone_else_holding_the_lock_between_portions_lets_the_object_rest_briefly() {
        let m = mock();
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        m.answer(LOCKS, 409, r#"{"error_id": "lock.held"}"#, false);
        let c = cfg();
        let out = run_one(&client(&m), &c, &op(), &job());
        assert!(matches!(out, Outcome::Skipped(ref s) if s.contains("someone else")), "{out:?}");
        assert_eq!(c.skip.reason(ID), Some(Reason::HeldBetween));
        assert_eq!(crate::skip::HELD_REST, 30);
        assert!(Reason::HeldBetween.rests() && Reason::HeldBetween.in_memory());
        assert_eq!(keys(&m).len(), 1);
        assert!(fails(&m).is_empty() && released(&m) == 1);
    }

    #[test]
    fn an_object_gone_or_not_granted_at_the_re_lock_rests_briefly() {
        for (status, answer) in [(200, r#"{"objects": []}"#), (404, r#"{"error_id": "object.not_found"}"#), (404, r#"{"error_id": "rights.denied"}"#)] {
            let m = mock();
            m.answer(STEP, 200, r#"{"more": true}"#, false);
            m.answer(LOCKS, status, answer, false);
            let c = cfg();
            let out = run_one(&client(&m), &c, &op(), &job());
            assert!(matches!(out, Outcome::Skipped(_)), "{answer}: {out:?}");
            assert_eq!(c.skip.reason(ID), Some(Reason::NotRelocked), "{answer}: rests 30 s");
            assert!(Reason::NotRelocked.rests() && Reason::NotRelocked.in_memory());
            assert_eq!((keys(&m).len(), relocks(&m), released(&m)), (1, 1, 1), "{answer}");
            assert!(fails(&m).is_empty(), "{answer}");
        }
    }

    #[test]
    fn a_closed_id_after_the_re_lock_releases_without_a_report() {
        let m = mock();
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.answer(STEP, 409, r#"{"error_id": "massmail.not_preparing"}"#, false);
        let c = cfg();
        assert_eq!(run_one(&client(&m), &c, &op(), &job()), Outcome::Done);
        assert_eq!(keys(&m), [portion_key(ID, "L1", 1), portion_key(ID, "LR", 1)]);
        assert!(fails(&m).is_empty());
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/LR ")), "the new lock goes back: {:?}", m.log());
        assert_eq!(c.skip.reason(ID), Some(Reason::Closed));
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
    fn a_protected_room_rests_the_object_without_resends_or_a_report() {
        let m = mock();
        // 400 up to kernel 0.13.0-beta.6, 403 from beta.7: the same
        m.queue(STEP, 403, r#"{"error_id": "room.protected", "description": "the room is protected"}"#);
        m.queue(STEP, 400, r#"{"error_id": "room.protected", "description": "the room is protected"}"#);
        m.answer(STEP, 200, "{}", false);
        let c = cfg();
        for round in 1..=2 {
            let o = run_one(&client(&m), &c, &op(), &job());
            assert!(matches!(&o, Outcome::Infra(s) if job::is_protected(s) && !s.starts_with(job::DENIED)), "{o:?}");
            assert_eq!(keys(&m).len(), round, "no resend within the run");
            assert!(fails(&m).is_empty() && released(&m) == round, "nothing reported, the lock goes back");
            assert_eq!(c.skip.reason(ID), Some(Reason::Protected));
        }
        // the next time: the same portion under the same key, then done
        assert_eq!(run_one(&client(&m), &c, &op(), &job()), Outcome::Done);
        assert!(fails(&m).is_empty());
        let k = keys(&m);
        assert_eq!(k, [portion_key(ID, "L1", 1), portion_key(ID, "L1", 1), portion_key(ID, "L1", 1)]);
    }

    #[test]
    fn passing_errors_send_the_same_portion_again_under_the_same_key() {
        for id in job::PASSING.iter().filter(|i| passing(i) && **i != job::PROTECTED) {
            let m = mock();
            m.queue(STEP, 200, r#"{"more": true}"#);
            m.queue(STEP, 409, &format!(r#"{{"error_id": "{id}"}}"#));
            m.answer(STEP, 200, "{}", false);
            assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done, "{id}");
            assert_eq!(keys(&m), [portion_key(ID, "L1", 1), portion_key(ID, "LR", 1), portion_key(ID, "LR", 1)], "{id}");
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
        // a busy tenant in many runs in a row only rests, nothing is reported
        let o = op();
        for _ in 0..GIVE_UPS + 1 {
            assert!(matches!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Infra(_)));
        }
        assert!(fails(&m).is_empty(), "busy counts no run");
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
        assert!(k.len() >= 3 && k[1..].iter().all(|x| *x == portion_key(ID, "LR", 1)), "{k:?}");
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
        assert_eq!((keys(&m).len(), relocks(&m)), (1, 0), "no re-lock");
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
    fn only_a_boolean_more_goes_on_and_a_done_offered_again_is_worked_again() {
        for body in [r#"{"more": "yes"}"#, r#"{"more": 1}"#, "[1]", "", r#""more""#] {
            let m = mock();
            m.answer(STEP, 200, body, false);
            assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done, "{body}");
            assert_eq!(keys(&m).len(), 1, "{body}");
        }
        // a step offered again right after it was done is worked again;
        // done again within two minutes, it rests briefly
        let m = mock();
        m.answer(STEP, 200, "{}", false);
        let (c, o) = (cfg(), op());
        assert_eq!(run_one(&client(&m), &c, &o, &job()), Outcome::Done);
        assert_eq!(c.skip.len(), 0, "no rest after the first done");
        assert_eq!(run_one(&client(&m), &c, &o, &job()), Outcome::Done);
        assert_eq!(keys(&m).len(), 2, "called again");
        assert_eq!(c.skip.reason(ID), Some(Reason::DoneTwice), "the second done within 120 s rests");
        assert!(Reason::DoneTwice.rests() && Reason::DoneTwice.in_memory());
        assert_eq!(released(&m), 2);
        // another object's done is its own
        let other = Granted { object: "1a2b3c4d-0000-4000-8000-000000000001".into(), lock: "L1".into(), expires_at: String::new() };
        assert!(!done_again(&o, &other.object));
        // a done longer ago does not count
        o.done_at.lock().unwrap().insert(ID.into(), Instant::now() - DONE_AGAIN - Duration::from_secs(1));
        assert!(!done_again(&o, ID));
    }

    #[test]
    fn a_stop_during_the_gap_ends_without_a_re_lock() {
        let m = mock();
        let o = op();
        let stop = o.stop.clone();
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        // the stop comes with the release before the gap
        m.before("DELETE /v1/locks/L1", move || stop.store(true, Ordering::Relaxed));
        let out = run_one(&client(&m), &cfg(), &o, &job());
        assert!(matches!(out, Outcome::Infra(ref s) if s.contains("stops after 1 portions")), "{out:?}");
        assert_eq!((keys(&m).len(), relocks(&m), released(&m)), (1, 0, 1), "{:?}", m.log());
        assert!(fails(&m).is_empty());
    }

    #[test]
    fn the_run_time_ends_between_portions() {
        let m = mock();
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        let mut o = op();
        o.until = Some(Instant::now());
        let out = run_one(&client(&m), &cfg(), &o, &job());
        assert!(matches!(out, Outcome::Infra(ref s) if s.contains("run time")), "{out:?}");
        assert_eq!((keys(&m).len(), relocks(&m)), (1, 0));
        assert!(fails(&m).is_empty() && released(&m) == 1);
    }

    #[test]
    fn too_many_portions_give_the_lock_back() {
        let m = mock();
        m.answer(STEP, 200, r#"{"more": true}"#, false);
        let mut o = op();
        o.max_portions = 5;
        assert!(matches!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Infra(_)));
        assert_eq!(keys(&m).len(), 5, "counted across the re-locks");
        assert_eq!(relocks(&m), 4);
        assert!(fails(&m).is_empty() && released(&m) == 5);
    }

    #[test]
    fn later_releases_reports_nothing_and_rests_for_the_time_asked() {
        for (c, m) in [{ let m = mock(); (cfg(), m) }, { let m = kmock(false); (kcfg(&m), m) }] {
            m.answer(STEP, 200, r#"{"later": true, "retryAfter": 8}"#, false);
            let out = run_one(&client(&m), &c, &op(), &job());
            assert!(matches!(out, Outcome::Skipped(ref s) if s.contains("later") && s.contains("8 s")), "{out:?}");
            assert_eq!(c.skip.reason(ID), Some(Reason::Later));
            let left = c.skip.rest_left(&[ID.into()]).unwrap();
            assert!((5..=8).contains(&left), "{left}");
            assert_eq!((keys(&m).len(), relocks(&m), released(&m)), (1, 0, 1));
            assert!(fails(&m).is_empty() && m.bodies(KFAIL).is_empty(), "no fail op, no kernel fail");
        }
    }

    #[test]
    fn later_without_a_usable_retry_after_rests_a_minute_and_is_clamped() {
        for (body, rest) in [(r#"{"later": true}"#, 60), (r#"{"later": true, "retryAfter": "x"}"#, 60), (r#"{"later": true, "retryAfter": -3}"#, 60), (r#"{"later": true, "retryAfter": 0}"#, 5), (r#"{"later": true, "retryAfter": 3}"#, 5), (r#"{"later": true, "retryAfter": 99999}"#, 3600)] {
            let m = mock();
            m.answer(STEP, 200, body, false);
            let c = cfg();
            let out = run_one(&client(&m), &c, &op(), &job());
            assert!(matches!(out, Outcome::Skipped(ref s) if s.contains(&format!("resting {rest} s"))), "{body}: {out:?}");
            let left = c.skip.rest_left(&[ID.into()]).unwrap();
            assert!(left <= rest && left + 3 >= rest, "{body}: {left}");
            assert!(fails(&m).is_empty(), "{body}");
        }
        // only the boolean counts (a warning, then ignored), with and without more
        let m = mock();
        m.answer(STEP, 200, r#"{"later": "yes"}"#, false);
        assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done);
        let m = mock();
        m.queue(STEP, 200, r#"{"more": true, "later": 1}"#);
        m.answer(STEP, 200, "{}", false);
        assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done);
        assert_eq!(keys(&m).len(), 2, "more went on");
    }

    #[test]
    fn later_after_portions_with_a_tx_starts_the_next_run_anew() {
        let m = kmock(false);
        m.queue(STEP, 200, r#"{"more": true, "tx": "T1"}"#);
        m.queue(LOCKS, 200, &grant("L2"));
        m.queue(STEP, 200, r#"{"later": true, "tx": "T1", "retryAfter": 30}"#);
        let (c, o) = (kcfg(&m), op());
        assert!(matches!(run_one(&client(&m), &c, &o, &job()), Outcome::Skipped(_)));
        assert_eq!(c.skip.reason(ID), Some(Reason::Later));
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L2 ")), "released: {:?}", m.log());
        assert!(fails(&m).is_empty() && m.bodies(KFAIL).is_empty());
        // the next run (a new lock) starts like a new start
        m.answer(STEP, 200, r#"{"more": false, "tx": "T1", "portion": 3}"#, false);
        let next = Granted { object: ID.into(), lock: "L9".into(), expires_at: String::new() };
        m.answer("DELETE /v1/locks/L9", 200, "{}", false);
        assert_eq!(run_one(&client(&m), &c, &o, &next), Outcome::Done);
        let k = keys(&m);
        assert_eq!(k, [format!("op:{ID}:new:L1"), format!("op:{ID}:T1:2"), format!("op:{ID}:new:L9")]);
        assert_eq!(steps(&m).last().unwrap(), &json!({"id": ID, "portion": 1}));
    }

    #[test]
    fn later_goes_before_more() {
        for (c, m) in [{ let m = mock(); (cfg(), m) }, { let m = kmock(false); (kcfg(&m), m) }] {
            m.answer(STEP, 200, r#"{"more": true, "later": true, "retryAfter": 20}"#, false);
            let out = run_one(&client(&m), &c, &op(), &job());
            assert!(matches!(out, Outcome::Skipped(ref s) if s.contains("20 s")), "{out:?}");
            assert_eq!((keys(&m).len(), relocks(&m), released(&m)), (1, 0, 1), "no re-lock");
            assert_eq!(c.skip.reason(ID), Some(Reason::Later));
            assert!(fails(&m).is_empty() && m.bodies(KFAIL).is_empty());
        }
    }

    #[test]
    fn a_rollback_to_no_tx_and_portion_1_repeats_no_key() {
        let m = kmock(false);
        m.queue(STEP, 200, r#"{"more": true, "tx": "T1", "portion": 1}"#);
        m.queue(LOCKS, 200, &grant("L2"));
        // the module rolled back: no tx, portion 1 again
        m.queue(STEP, 200, r#"{"more": true, "tx": "", "portion": 1}"#);
        m.queue(LOCKS, 200, &grant("L3"));
        m.queue(STEP, 200, r#"{"more": true, "portion": 1}"#);
        m.queue(LOCKS, 200, &grant("L4"));
        m.answer(STEP, 200, r#"{"more": false}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Done);
        let k = keys(&m);
        assert_eq!(k, [format!("op:{ID}:new:L1"), format!("op:{ID}:T1:2"), format!("op:{ID}:L3:1"), format!("op:{ID}:L4:1")]);
        let mut d = k.clone();
        d.sort();
        d.dedup();
        assert_eq!(d.len(), k.len(), "no key twice: {k:?}");
        assert_eq!(contract_key(ID, None, "L", 9, 2, false), format!("op:{ID}:L:2"));
    }

    #[test]
    fn the_same_lock_again_at_the_re_lock_raises_the_call_count() {
        let m = kmock(false);
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(LOCKS, 200, &grant("LX"));
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(LOCKS, 200, &grant("LX"));
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(LOCKS, 200, &grant("LX"));
        m.answer(STEP, 200, r#"{"more": false}"#, false);
        assert_eq!(run_one(&client(&m), &kcfg(&m), &op(), &job()), Outcome::Done);
        assert_eq!(keys(&m), [format!("op:{ID}:new:L1"), format!("op:{ID}:LX:1"), format!("op:{ID}:LX:2"), format!("op:{ID}:LX:3")]);
    }

    #[test]
    fn later_with_more_false_resets_the_give_ups_and_follows_resends() {
        // more false
        let m = mock();
        m.answer(STEP, 200, r#"{"more": false, "later": true}"#, false);
        let c = cfg();
        assert!(matches!(run_one(&client(&m), &c, &op(), &job()), Outcome::Skipped(_)));
        assert_eq!(c.skip.reason(ID), Some(Reason::Later));
        // a run unavailable before, then later: the count of give-ups starts again
        let o = op();
        let m = mock();
        m.answer(STEP, 503, r#"{"error_id": "server.error"}"#, false);
        assert!(matches!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Infra(_)));
        assert_eq!(o.gave_up.lock().unwrap().get(ID), Some(&1));
        let m = mock();
        m.answer(STEP, 200, r#"{"later": true}"#, false);
        assert!(matches!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Skipped(_)));
        assert!(o.gave_up.lock().unwrap().is_empty());
        // later after resends for passing errors: the same key, then rests
        let m = mock();
        m.queue(STEP, 409, r#"{"error_id": "lock.held"}"#);
        m.queue(STEP, 409, r#"{"error_id": "version.changed"}"#);
        m.answer(STEP, 200, r#"{"later": true, "retryAfter": 30}"#, false);
        let c = cfg();
        assert!(matches!(run_one(&client(&m), &c, &op(), &job()), Outcome::Skipped(ref s) if s.contains("30 s")));
        assert_eq!(keys(&m), [portion_key(ID, "L1", 1), portion_key(ID, "L1", 1), portion_key(ID, "L1", 1)]);
        assert_eq!(c.skip.reason(ID), Some(Reason::Later));
        assert!(fails(&m).is_empty() && released(&m) == 1);
    }

    #[test]
    fn later_with_the_lock_lost_meanwhile_still_reports_nothing() {
        let m = kmock(false);
        m.answer("POST /v1/locks/L1/refresh", 404, r#"{"error_id": "lock.unknown"}"#, false);
        m.answer(STEP, 200, r#"{"later": true}"#, false);
        m.before(STEP, || std::thread::sleep(Duration::from_millis(1500)));
        let mut c = kcfg(&m);
        c.ttl = 2;
        assert!(matches!(run_one(&client(&m), &c, &op(), &job()), Outcome::Skipped(_)));
        assert!(m.log().iter().any(|l| l.starts_with("POST /v1/locks/L1/refresh")), "the lock was lost: {:?}", m.log());
        assert_eq!(c.skip.reason(ID), Some(Reason::Later));
        assert!(fails(&m).is_empty() && m.bodies(KFAIL).is_empty());
    }

    #[test]
    fn the_same_lock_again_raises_the_old_contract_s_key_too() {
        let m = mock();
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(LOCKS, 200, &grant("LX"));
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(LOCKS, 200, &grant("LX"));
        m.queue(STEP, 200, r#"{"more": true}"#);
        m.queue(LOCKS, 200, &grant("LY"));
        m.answer(STEP, 200, "{}", false);
        assert_eq!(run_one(&client(&m), &cfg(), &op(), &job()), Outcome::Done);
        assert_eq!(keys(&m), [portion_key(ID, "L1", 1), portion_key(ID, "LX", 1), portion_key(ID, "LX", 2), portion_key(ID, "LY", 1)]);
    }

    #[test]
    fn ten_laters_in_a_row_are_counted_and_another_answer_resets() {
        let m = mock();
        m.answer(STEP, 200, r#"{"later": true}"#, false);
        let o = op();
        for _ in 0..LATER_WARN {
            assert!(matches!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Skipped(_)));
        }
        assert_eq!(o.laters.lock().unwrap().get(ID), Some(&LATER_WARN));
        assert_eq!(later_again(&o, ID), None, "the 11th warns not");
        let m = mock();
        m.answer(STEP, 200, "{}", false);
        assert_eq!(run_one(&client(&m), &cfg(), &o, &job()), Outcome::Done);
        assert!(o.laters.lock().unwrap().is_empty(), "reset by another answer");
        let o = op();
        assert!((1..LATER_WARN).all(|_| later_again(&o, ID).is_none()));
        assert_eq!(later_again(&o, ID), Some(LATER_WARN));
    }

    #[test]
    fn objects_resting_after_later_do_not_count_for_the_halt() {
        let _g = crate::skip::halt_guard();
        let skip = crate::skip::SkipList::in_memory();
        let m = mock();
        let ids: Vec<String> = (0..crate::skip::MAX_LOCKS).map(|i| format!("0f5e2b8a-6a3c-4c1e-9d2b-{i:012}")).collect();
        for id in &ids {
            skip.add_exactly(id, Reason::Later, 60);
        }
        let stop = AtomicBool::new(false);
        for _ in 0..5 {
            let grants: Vec<Granted> = ids.iter().map(|id| Granted { object: id.clone(), lock: "L1".into(), expires_at: String::new() }).collect();
            assert!(job::pass_listed("job", &client(&m), &skip, grants, &stop, Instant::now()).is_none());
        }
        assert!(!stop.load(Ordering::Relaxed), "no halt");
        assert!(!crate::skip::HALT.load(Ordering::Relaxed));
    }
}
