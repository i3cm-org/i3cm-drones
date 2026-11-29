//! The job mode: jobs of a module's named filter, taken by lease; the module's
//! input operation names worker, task and inputs; a worker component runs the
//! task; the result goes back through the module's done operation, a failure
//! through its fail operation. The frame knows no module: filter, worker and
//! the three operations come from its configuration.
//!
//! Contract (per job, all with the job's lock):
//! * input op `{id}` → `{worker, task, inputs: [{name, object, text?}]}`
//! * done op `{id, status, upload?, mediaType?, filename?, texts?, metrics?, toolVersion?}` (release)
//! * fail op `{id, status: "failed" | "retry", errorId, description, hint?}` (release)
//!
//! An infrastructure failure releases the lock and writes nothing. A refusal
//! (4xx) of the input or the done op is the job's failure and goes to the fail
//! op; a 409 of the fail op means the job is closed already: it counts as done.

use crate::wasm::WasmWorker;
use i3cm_core_client::{idempotency_key, Client, Error, Granted};
use i3cm_worker_host::{Input, RunError, Tools, Verdict};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Inputs of one job together at most (A-3).
pub const MAX_INPUT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct JobConfig {
    pub filter: String,
    /// The only worker this drone runs (A-2).
    pub worker: String,
    pub input_op: String,
    pub done_op: String,
    pub fail_op: String,
    /// Word for success in the done op (`done`; `sent` for an older module).
    pub done_status: String,
    pub ttl: u32,
    pub budget: Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    /// Result stored (or reported before).
    Done,
    /// Failure reported with this error id.
    Failed(String),
    /// Nothing written; the lock is released, the job comes again.
    Infra(String),
}

fn split_op(op: &str) -> (&str, &str) {
    op.split_once(':').unwrap_or(("", op))
}

/// A job failure the frame reports itself.
struct Fail {
    error_id: String,
    description: String,
    hint: Option<String>,
}

fn fail(id: &str, d: impl Into<String>) -> Fail {
    Fail { error_id: id.into(), description: d.into(), hint: None }
}

enum Step {
    Fail(Fail),
    Infra(String),
}

fn infra_or_fail(e: Error, what: &str) -> Step {
    match e {
        Error::Infra(m) => Step::Infra(format!("{what}: {m}")),
        Error::Auth { error_id, description, .. } => Step::Infra(format!("{what}: {error_id}: {description}")),
        Error::Refused { error_id, description, hint, .. } => Step::Fail(Fail {
            error_id: if error_id.is_empty() { "drone.refused".into() } else { error_id },
            description: format!("{what}: {description}"),
            hint: Some(hint).filter(|h| !h.is_empty()),
        }),
    }
}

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
            Some(t) => (client.download_text(object, t, &mut f).map_err(|e| infra_or_fail(e, &format!("text {t} of {object}")))?, "text/markdown".to_string()),
            None => {
                let meta = client.get(&format!("/v1/objects/{object}")).map_err(|e| infra_or_fail(e, &format!("object {object}")))?;
                let mt = meta.body["content"]["mediaType"].as_str().unwrap_or("application/octet-stream").to_string();
                (client.download(object, &mut f).map_err(|e| infra_or_fail(e, &format!("content of {object}")))?, mt)
            }
        };
        total += size;
        if total > MAX_INPUT_BYTES {
            return Err(Step::Fail(fail("drone.inputs_too_large", format!("inputs exceed {} MiB", MAX_INPUT_BYTES >> 20))));
        }
        out.push(Input { name: name.into(), media_type, path });
    }
    Ok(out)
}

/// Keeps a lock alive at half its time while a job runs.
struct Keeper {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Keeper {
    fn start(client: Client, lock: String, ttl: u32) -> Keeper {
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        let handle = std::thread::spawn(move || {
            let every = Duration::from_secs((ttl / 2).max(1) as u64);
            let mut last = Instant::now();
            while !s.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(200));
                if last.elapsed() >= every {
                    let _ = client.refresh_lock(&lock, ttl);
                    last = Instant::now();
                }
            }
        });
        Keeper { stop, handle: Some(handle) }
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

/// Works on one locked job.
pub fn run_one(client: &Client, cfg: &JobConfig, wk: &WasmWorker, tools: Arc<dyn Tools>, work: &Path, job: &Granted) -> Outcome {
    let key = |op: &str| idempotency_key(&["job", &job.object, &job.lock, op]);
    let dir = work.join(format!("job-{}", job.object));
    let _ = std::fs::create_dir_all(&dir);
    let _keeper = Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    let r = (|| -> Result<Value, Step> {
        let (m, op) = split_op(&cfg.input_op);
        let input = client.module_op(m, op, &json!({"id": job.object}), &key("input"), Some((&job.lock, false))).map_err(|e| infra_or_fail(e, &cfg.input_op))?;
        let named = input.body["worker"].as_str().unwrap_or("");
        if named != cfg.worker {
            return Err(Step::Fail(fail("drone.worker_mismatch", format!("the job names worker {named:?}, this drone runs {:?}", cfg.worker))));
        }
        let inputs = fetch_inputs(client, input.body["inputs"].as_array().map(Vec::as_slice).unwrap_or(&[]), &dir)?;
        let task = match &input.body["task"] {
            Value::Null => "{}".to_string(),
            Value::String(s) => s.clone(),
            v => v.to_string(),
        };
        let out = match wk.run_task(&task, &inputs, tools, cfg.budget) {
            Ok(o) => o,
            Err(RunError::Infra(m)) => return Err(Step::Infra(m)),
            Err(RunError::Worker { error_id, description, hint, .. }) => return Err(Step::Fail(Fail { error_id, description, hint })),
        };
        if out.verdict == Verdict::Failed {
            return Err(Step::Fail(fail("worker.failed", out.note.clone().unwrap_or_else(|| "the worker judged its result failed".into()))));
        }
        if out.blobs.len() > 1 {
            return Err(Step::Fail(fail("drone.too_many_outputs", format!("{} files; the job mode takes at most one", out.blobs.len()))));
        }
        let mut body = Map::new();
        body.insert("id".into(), json!(job.object));
        body.insert("status".into(), json!(cfg.done_status));
        if let Some(b) = out.blobs.first() {
            let p = dir.join("out.bin");
            std::fs::write(&p, &b.bytes).map_err(|e| Step::Infra(format!("work file: {e}")))?;
            let sha = i3cm_core_client::sha256_file(&p).map_err(|e| Step::Infra(e.to_string()))?;
            let up = client.upload(&p, &sha, &key("upload"), None, &mut |_| {}).map_err(|e| infra_or_fail(e, "upload"))?;
            body.insert("upload".into(), json!(up.id));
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
        Ok(Value::Object(body))
    })();
    let _ = std::fs::remove_dir_all(&dir);
    let report = |op_name: &str, body: &Value| {
        let (m, op) = split_op(op_name);
        client.module_op(m, op, body, &key(op_name), Some((&job.lock, true))).map(|_| ())
    };
    let r = match r {
        Ok(body) => match report(&cfg.done_op, &body) {
            Ok(()) => return Outcome::Done,
            Err(e @ Error::Refused { .. }) => Err(infra_or_fail(e, &cfg.done_op)),
            Err(e) => Err(Step::Infra(format!("{}: {e:?}", cfg.done_op))),
        },
        Err(s) => Err(s),
    };
    match r {
        Ok(()) => Outcome::Done,
        Err(Step::Infra(m)) => {
            let _ = client.release_lock(&job.lock);
            Outcome::Infra(m)
        }
        Err(Step::Fail(f)) => {
            let mut body = json!({"id": job.object, "status": "failed", "errorId": f.error_id, "description": f.description.chars().take(2000).collect::<String>()});
            if let Some(h) = f.hint {
                body["hint"] = json!(h);
            }
            match report(&cfg.fail_op, &body) {
                Ok(()) => Outcome::Failed(f.error_id),
                // Closed already (reported before, after a lost answer).
                Err(Error::Refused { status: 409, .. }) => Outcome::Done,
                Err(e) => {
                    let _ = client.release_lock(&job.lock);
                    Outcome::Infra(format!("{}: {e:?}", cfg.fail_op))
                }
            }
        }
    }
}

/// Works on jobs until the deadline or `stop`; waits on the filter's events
/// when nothing is free. Answers (done, failed, infrastructure errors).
pub fn run(client: &Client, cfg: &JobConfig, wk: &WasmWorker, tools: Arc<dyn Tools>, work: &Path, deadline: Instant, stop: &AtomicBool) -> (usize, usize, usize) {
    let (mut done, mut failed, mut infra) = (0, 0, 0);
    let mut cursor: Option<String> = None;
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        let grants = match client.lock_by_filter(&cfg.filter, 1, cfg.ttl) {
            Ok(g) => g,
            Err(e) => {
                eprintln!("job: lock {}: {e:?}", cfg.filter);
                infra += 1;
                std::thread::sleep(Duration::from_secs(10));
                continue;
            }
        };
        let Some(job) = grants.into_iter().next() else {
            match client.wait_events(&cfg.filter, cursor.as_deref(), 55) {
                Ok(ev) => cursor = ev.next.or(cursor),
                Err(e) if e.error_id() == "events.gone" => cursor = None,
                Err(_) => std::thread::sleep(Duration::from_secs(10)),
            }
            continue;
        };
        let t = Instant::now();
        match run_one(client, cfg, wk, tools.clone(), work, &job) {
            Outcome::Done => {
                done += 1;
                eprintln!("job: {} done {:.1}s", job.object, t.elapsed().as_secs_f64());
            }
            Outcome::Failed(id) => {
                failed += 1;
                eprintln!("job: {} failed: {id}", job.object);
            }
            Outcome::Infra(m) => {
                infra += 1;
                eprintln!("job: {} infra: {m}", job.object);
                std::thread::sleep(Duration::from_secs(10));
            }
        }
    }
    (done, failed, infra)
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use i3cm_worker_host::NoTools;

    /// The testkit component (echo, fail, blobs:n) as an unsigned package.
    fn testkit() -> WasmWorker {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../workers/testkit");
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
        assert!(std::process::Command::new(cargo).args(["build", "--release", "--target", "wasm32-wasip2", "-q"]).current_dir(&root).status().unwrap().success());
        let wasm = std::fs::read(root.join("target/wasm32-wasip2/release/i3cm_worker_testkit.wasm")).unwrap();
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
        WasmWorker::from_bytes(&pkg, None, &[], true, i3cm_mdplain::Thresholds::default()).unwrap()
    }

    fn cfg(worker: &str) -> JobConfig {
        JobConfig {
            filter: "@tpl:openJobs".into(),
            worker: worker.into(),
            input_op: "tpl:jobInput".into(),
            done_op: "tpl:store".into(),
            fail_op: "tpl:fail".into(),
            done_status: "done".into(),
            ttl: 600,
            budget: Duration::from_secs(30),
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
        let m = Mock::start();
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": [{"name": "template", "object": "o1"}]}).to_string(), false);
        m.answer("GET /v1/objects/o1", 200, r#"{"content": {"mediaType": "text/plain"}}"#, false);
        m.answer("GET /v1/objects/o1/content", 200, "Hallo Vorlage", false);
        m.answer("POST /v1/modules/tpl/ops/store", 200, r#"{"job": "j1", "document": "d1"}"#, false);
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test-{}", std::process::id()));
        let out = run_one(&client, &cfg(&name), &wk, Arc::new(NoTools), &work, &job());
        assert_eq!(out, Outcome::Done, "{:?}", m.log());
        let b = body(&m, "POST /v1/modules/tpl/ops/store");
        assert_eq!(b["id"], "j1");
        assert_eq!(b["status"], "done");
        assert!(b["upload"].as_str().is_some_and(|u| !u.is_empty()), "{b}");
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
        let m = Mock::start();
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test2-{}", std::process::id()));
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, r#"{"worker": "other", "task": {}, "inputs": []}"#, false);
        assert_eq!(run_one(&client, &cfg(&name), &wk, Arc::new(NoTools), &work, &job()), Outcome::Failed("drone.worker_mismatch".into()));
        assert_eq!(body(&m, "POST /v1/modules/tpl/ops/fail")["status"], "failed");
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "fail", "inputs": []}).to_string(), false);
        let out = run_one(&client, &cfg(&name), &wk, Arc::new(NoTools), &work, &job());
        assert_eq!(out, Outcome::Failed("kit.failed".into()));
        assert_eq!(body(&m, "POST /v1/modules/tpl/ops/fail")["hint"], "do not ask");
        assert!(m.bodies("POST /v1/modules/tpl/ops/store").is_empty());
    }

    #[test]
    fn infrastructure_releases_the_lock_and_a_409_counts_as_done() {
        let wk = testkit();
        let name = crate::worker::Worker::name(&wk).to_string();
        let m = Mock::start();
        let client = Client::new(&m.base(), "t");
        let work = std::env::temp_dir().join(format!("job-test3-{}", std::process::id()));
        m.answer("POST /v1/modules/tpl/ops/jobInput", 503, r#"{"error_id": "server.busy"}"#, false);
        m.answer("DELETE /v1/locks/L1", 200, "{}", false);
        assert!(matches!(run_one(&client, &cfg(&name), &wk, Arc::new(NoTools), &work, &job()), Outcome::Infra(_)));
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/L1")));
        assert!(m.bodies("POST /v1/modules/tpl/ops/fail").is_empty(), "infrastructure writes nothing");
        m.answer("POST /v1/modules/tpl/ops/jobInput", 200, &json!({"worker": name, "task": "blobs:1", "inputs": []}).to_string(), false);
        // a refusal of the done op is the job's failure ...
        m.answer("POST /v1/modules/tpl/ops/store", 409, r#"{"error_id": "tpl.template_changed", "description": "changed", "hint": "request again"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        assert_eq!(run_one(&client, &cfg(&name), &wk, Arc::new(NoTools), &work, &job()), Outcome::Failed("tpl.template_changed".into()));
        let f = body(&m, "POST /v1/modules/tpl/ops/fail");
        assert_eq!((f["errorId"].as_str(), f["hint"].as_str()), (Some("tpl.template_changed"), Some("request again")));
        // ... and a 409 of the fail op means closed before: done
        m.answer("POST /v1/modules/tpl/ops/store", 409, r#"{"error_id": "tpl.job_closed"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 409, r#"{"error_id": "tpl.job_closed"}"#, false);
        assert_eq!(run_one(&client, &cfg(&name), &wk, Arc::new(NoTools), &work, &job()), Outcome::Done);
        // a refusal of the input op is the job's failure too
        m.answer("POST /v1/modules/tpl/ops/jobInput", 409, r#"{"error_id": "tpl.template_changed"}"#, false);
        m.answer("POST /v1/modules/tpl/ops/fail", 200, "{}", false);
        assert_eq!(run_one(&client, &cfg(&name), &wk, Arc::new(NoTools), &work, &job()), Outcome::Failed("tpl.template_changed".into()));
    }
}
