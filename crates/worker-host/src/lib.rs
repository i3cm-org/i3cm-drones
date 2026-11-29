//! Host for worker components of the world `i3cm:worker` (see `wit/worker.wit`).
//!
//! The component gets no file system, no network and no environment: it
//! reads its inputs through `read-input`, writes blobs through
//! `write-output` and reaches tools only through `run-tool`, which the frame
//! maps to a runner ([`Tools`]). Every run has its own store with limits:
//! memory, a wall-clock budget (epochs), output bytes and files, log size.
//!
//! Errors keep the frame's rule: trouble of the infrastructure (a runner that
//! does not answer) never counts as an attempt ([`RunError::Infra`]); what the
//! worker decides, or a limit it breaks, does ([`RunError::Worker`]).

pub mod package;

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use wasmtime::component::{Component, HasSelf, Linker, ResourceTable};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder, Trap};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};

wasmtime::component::bindgen!({ path: "../../wit/worker.wit", world: "worker" });

use i3cm::worker::types as wit;

/// Milliseconds per epoch tick.
const TICK_MS: u64 = 10;
/// `stdout` and `stderr` of a tool, each.
pub const TOOL_TEXT: usize = 64 << 10;
/// Largest piece `read-input` hands out at once.
const MAX_READ: u32 = 4 << 20;

/// Limits of one run (outputs and log as the core limits its worker preview).
#[derive(Debug, Clone)]
pub struct Limits {
    pub memory: usize,
    /// Wall-clock budget of the whole run, tools included.
    pub budget: Duration,
    pub output_bytes: usize,
    pub output_files: usize,
    pub log_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits { memory: 512 << 20, budget: Duration::from_secs(600), output_bytes: 64 << 20, output_files: 32, log_bytes: 1 << 20 }
    }
}

/// An input of a run: a local file under a name.
#[derive(Debug, Clone)]
pub struct Input {
    pub name: String,
    pub media_type: String,
    pub path: PathBuf,
}

/// A file to place for a tool.
#[derive(Debug, Clone)]
pub enum ToolSource {
    Input(PathBuf),
    Bytes(Vec<u8>),
}

#[derive(Debug, Clone)]
pub struct ToolRequest {
    pub cmd: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub files: Vec<(String, ToolSource)>,
    pub timeout_s: u32,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ToolOutcome {
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub timed_out: bool,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
    pub files: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ToolError {
    /// The runner did not answer: the run is aborted and does not count.
    Infra(String),
    /// The tool is not there or refused the request: the worker sees an error.
    Refused { error_id: String, description: String },
}

/// What a frame offers to `run-tool`: logical tool names mapped to runners.
pub trait Tools: Send + Sync {
    fn run_tool(&self, tool: &str, req: &ToolRequest) -> Result<ToolOutcome, ToolError>;
    fn fetch(&self, tool: &str, path: &str) -> Result<Vec<u8>, ToolError>;
}

/// No tools (as in the core's preview).
pub struct NoTools;

impl Tools for NoTools {
    fn run_tool(&self, tool: &str, _: &ToolRequest) -> Result<ToolOutcome, ToolError> {
        Err(ToolError::Refused { error_id: "worker.needs_tools".into(), description: format!("no tool {tool} here") })
    }
    fn fetch(&self, tool: &str, _: &str) -> Result<Vec<u8>, ToolError> {
        self.run_tool(tool, &ToolRequest { cmd: String::new(), args: vec![], env: vec![], files: vec![], timeout_s: 0 }).map(|_| vec![])
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Ok,
    Poor,
    Empty,
    Skipped,
    Failed,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Blob {
    pub name: String,
    pub media_type: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunResult {
    pub verdict: Verdict,
    pub texts: Vec<(String, String)>,
    pub blobs: Vec<Blob>,
    pub metrics: Vec<(String, u64)>,
    pub note: Option<String>,
    pub tool_version: Option<String>,
    pub log: String,
    pub duration: Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RunError {
    /// Infrastructure: nothing is recorded, the attempt does not count.
    Infra(String),
    /// The worker's own error or a broken limit: counts as `failed`.
    Worker { error_id: String, description: String, hint: Option<String>, log: String },
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunError::Infra(m) => write!(f, "infrastructure: {m}"),
            RunError::Worker { error_id, description, .. } => write!(f, "{error_id}: {description}"),
        }
    }
}

struct State {
    table: ResourceTable,
    wasi: WasiCtx,
    limits: StoreLimits,
    cfg: Limits,
    inputs: HashMap<String, Input>,
    tools: Arc<dyn Tools>,
    blobs: Vec<Blob>,
    out_bytes: usize,
    log: String,
    infra: Option<String>,
    /// A limit broken inside a host call: reported as the run's error.
    broken: Option<(String, String)>,
}

impl WasiView for State {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView { ctx: &mut self.wasi, table: &mut self.table }
    }
}

fn werr(id: &str, description: String, hint: Option<&str>) -> wit::Error {
    wit::Error { error_id: id.into(), description, hint: hint.map(String::from) }
}

fn cut(mut s: String, max: usize) -> String {
    if s.len() > max {
        let mut i = max;
        while !s.is_char_boundary(i) {
            i -= 1;
        }
        s.truncate(i);
    }
    s
}

impl i3cm::worker::types::Host for State {}

impl i3cm::worker::host::Host for State {
    fn read_input(&mut self, name: String, offset: u64, len: u32) -> Result<Vec<u8>, wit::Error> {
        let Some(input) = self.inputs.get(&name) else {
            return Err(werr("worker.no_input", format!("no input {name}"), None));
        };
        let mut f = std::fs::File::open(&input.path).map_err(|e| werr("worker.input", format!("{name}: {e}"), None))?;
        f.seek(SeekFrom::Start(offset)).map_err(|e| werr("worker.input", format!("{name}: {e}"), None))?;
        let mut buf = Vec::new();
        f.take(len.min(MAX_READ) as u64).read_to_end(&mut buf).map_err(|e| werr("worker.input", format!("{name}: {e}"), None))?;
        Ok(buf)
    }

    fn write_output(&mut self, name: String, media_type: String, bytes: Vec<u8>) -> Result<(), wit::Error> {
        if self.blobs.len() >= self.cfg.output_files || self.out_bytes + bytes.len() > self.cfg.output_bytes {
            let d = format!("outputs over {} files or {} bytes", self.cfg.output_files, self.cfg.output_bytes);
            self.broken = Some(("worker.too_large".into(), d.clone()));
            return Err(werr("worker.too_large", d, Some("write fewer or smaller outputs")));
        }
        if name.is_empty() || name.contains('/') || name.contains('\\') || name.starts_with('.') {
            return Err(werr("worker.bad_output", format!("output name {name:?} not allowed"), Some("use a plain file name")));
        }
        self.out_bytes += bytes.len();
        self.blobs.retain(|b| b.name != name);
        self.blobs.push(Blob { name, media_type, bytes });
        Ok(())
    }

    fn log(&mut self, line: String) {
        if self.log.len() + line.len() < self.cfg.log_bytes {
            self.log.push_str(&line);
            self.log.push('\n');
        }
    }

    fn run_tool(&mut self, tool: String, cmd: String, args: Vec<String>, env: Vec<(String, String)>, files: Vec<wit::ToolFile>, timeout_s: u32) -> Result<wit::ToolResult, wit::Error> {
        let mut placed = Vec::new();
        for f in files {
            let src = match (f.input, f.bytes) {
                (Some(name), None) => match self.inputs.get(&name) {
                    Some(i) => ToolSource::Input(i.path.clone()),
                    None => return Err(werr("worker.no_input", format!("no input {name}"), None)),
                },
                (None, Some(b)) => ToolSource::Bytes(b),
                _ => return Err(werr("worker.bad_tool_file", format!("{}: give either input or bytes", f.path), None)),
            };
            placed.push((f.path, src));
        }
        let req = ToolRequest { cmd, args, env, files: placed, timeout_s };
        match self.tools.run_tool(&tool, &req) {
            Ok(o) => Ok(wit::ToolResult {
                exit_code: o.exit_code,
                signal: o.signal,
                timed_out: o.timed_out,
                duration_ms: o.duration_ms,
                stdout: cut(o.stdout, TOOL_TEXT),
                stderr: cut(o.stderr, TOOL_TEXT),
                files: o.files,
            }),
            Err(ToolError::Infra(m)) => {
                self.infra = Some(format!("{tool}: {m}"));
                Err(werr("worker.infra", m, None))
            }
            Err(ToolError::Refused { error_id, description }) => Err(werr(&error_id, description, None)),
        }
    }

    fn fetch_tool_file(&mut self, tool: String, path: String) -> Result<Vec<u8>, wit::Error> {
        match self.tools.fetch(&tool, &path) {
            Ok(b) => Ok(b),
            Err(ToolError::Infra(m)) => {
                self.infra = Some(format!("{tool}: {m}"));
                Err(werr("worker.infra", m, None))
            }
            Err(ToolError::Refused { error_id, description }) => Err(werr(&error_id, description, None)),
        }
    }
}

/// A loaded, checked component, ready to be run many times.
pub struct Loaded {
    pre: WorkerPre<State>,
}

/// The engine with its epoch clock; one per process.
pub struct WorkerHost {
    engine: Engine,
    linker: Linker<State>,
    stop: Arc<AtomicBool>,
}

impl Drop for WorkerHost {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

impl WorkerHost {
    pub fn new() -> Result<WorkerHost, String> {
        let mut cfg = Config::new();
        cfg.epoch_interruption(true);
        let engine = Engine::new(&cfg).map_err(|e| format!("wasm engine: {e}"))?;
        let mut linker: Linker<State> = Linker::new(&engine);
        // WASI only as far as the standard library of a guest needs it: the
        // context is empty (no directories, no environment, no network).
        wasmtime_wasi::p2::add_to_linker_sync(&mut linker).map_err(|e| format!("wasi: {e}"))?;
        Worker::add_to_linker::<_, HasSelf<_>>(&mut linker, |s| s).map_err(|e| format!("linker: {e}"))?;
        let stop = Arc::new(AtomicBool::new(false));
        {
            let engine = engine.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(TICK_MS));
                    engine.increment_epoch();
                }
            });
        }
        Ok(WorkerHost { engine, linker, stop })
    }

    /// Compiles a component and checks that it is a worker this host can run.
    pub fn load(&self, wasm: &[u8]) -> Result<Loaded, String> {
        let comp = Component::new(&self.engine, wasm).map_err(|e| format!("not a component: {e}"))?;
        let pre = self.linker.instantiate_pre(&comp).and_then(WorkerPre::new).map_err(|e| format!("component does not fit the world i3cm:worker: {e}"))?;
        Ok(Loaded { pre })
    }

    /// Runs the worker once on `inputs`.
    pub fn run(&self, loaded: &Loaded, task: &str, inputs: &[Input], tools: Arc<dyn Tools>, limits: &Limits) -> Result<RunResult, RunError> {
        let t0 = Instant::now();
        let mut refs = Vec::new();
        let mut map = HashMap::new();
        for i in inputs {
            let size = std::fs::metadata(&i.path).map_err(|e| RunError::Infra(format!("input {}: {e}", i.name)))?.len();
            refs.push(wit::InputRef { name: i.name.clone(), media_type: i.media_type.clone(), size });
            map.insert(i.name.clone(), i.clone());
        }
        let state = State {
            table: ResourceTable::new(),
            wasi: WasiCtx::builder().build(),
            limits: StoreLimitsBuilder::new().memory_size(limits.memory).instances(4).build(),
            cfg: limits.clone(),
            inputs: map,
            tools,
            blobs: Vec::new(),
            out_bytes: 0,
            log: String::new(),
            infra: None,
            broken: None,
        };
        let mut store = Store::new(&self.engine, state);
        store.limiter(|s| &mut s.limits);
        store.set_epoch_deadline((limits.budget.as_millis() as u64 / TICK_MS).max(1));
        store.epoch_deadline_trap();
        let worker_error = |store: &mut Store<State>, id: &str, d: String, hint: Option<String>| RunError::Worker { error_id: id.into(), description: d, hint, log: std::mem::take(&mut store.data_mut().log) };
        let inst = match loaded.pre.instantiate(&mut store) {
            Ok(i) => i,
            Err(e) => return Err(worker_error(&mut store, "worker.instantiate", format!("{e:#}"), None)),
        };
        let r = inst.call_run(&mut store, task, &refs);
        let st = store.data_mut();
        if let Some(m) = st.infra.take() {
            return Err(RunError::Infra(m));
        }
        if let Some((id, d)) = st.broken.take() {
            return Err(worker_error(&mut store, &id, d, None));
        }
        match r {
            Ok(Ok(o)) => {
                let st = store.data_mut();
                Ok(RunResult {
                    verdict: match o.verdict {
                        wit::Verdict::Ok => Verdict::Ok,
                        wit::Verdict::Poor => Verdict::Poor,
                        wit::Verdict::Empty => Verdict::Empty,
                        wit::Verdict::Skipped => Verdict::Skipped,
                        wit::Verdict::Failed => Verdict::Failed,
                    },
                    texts: o.texts,
                    blobs: std::mem::take(&mut st.blobs).into_iter().filter(|b| o.blobs.contains(&b.name)).collect(),
                    metrics: o.metrics,
                    note: o.note,
                    tool_version: o.tool_version,
                    log: std::mem::take(&mut st.log),
                    duration: t0.elapsed(),
                })
            }
            Ok(Err(e)) => Err(worker_error(&mut store, &e.error_id, e.description, e.hint)),
            Err(trap) => {
                let (id, d) = match trap.downcast_ref::<Trap>() {
                    Some(Trap::Interrupt) => ("worker.timeout", format!("budget of {} s used up", limits.budget.as_secs())),
                    _ if format!("{trap:#}").contains("memory") => ("worker.too_large", format!("memory over {} bytes: {trap:#}", limits.memory)),
                    _ => ("worker.trap", format!("{trap:#}")),
                };
                Err(worker_error(&mut store, id, d, None))
            }
        }
    }
}
