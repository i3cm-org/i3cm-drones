//! A worker component (`i3cm:worker`) as a worker of the frame: the
//! component gets the document as input `content`, its tools reach the
//! thread's runner through [`RunnerTools`], and its output becomes a
//! [`Rendition`]. The frame's own verdict (from `mdplain`) fills in the
//! figures; the outcome is the component's verdict.

use crate::runner::{InfraError, Runner};
use crate::tools::RunnerTools;
use crate::worker::{timeout_for, Rendition, RenditionOutcome, Worker};
use i3cm_text::{to_mdplain, verdict, Thresholds};
use i3cm_worker_host::package::{self, Manifest};
use i3cm_worker_host::{Input, Limits, Loaded, RunError, Verdict, WorkerHost};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

pub struct WasmWorker {
    host: WorkerHost,
    loaded: Loaded,
    manifest: Manifest,
    th: Thresholds,
    /// Name under which the document goes in (`content` by default; `md` for
    /// a worker that reads Markdown, such as `mdplain`).
    pub input_name: String,
}

/// Media type from the file name the frame gave the work file.
fn media_type(p: &Path) -> &'static str {
    match p.extension().map(|e| e.to_string_lossy().to_ascii_lowercase()).as_deref() {
        Some("pdf") => "application/pdf",
        Some("tif") | Some("tiff") => "image/tiff",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("png") => "image/png",
        Some("md") => "text/markdown",
        Some("txt") => "text/plain",
        Some("html") | Some("htm") => "text/html",
        Some("csv") => "text/csv",
        _ => "application/octet-stream",
    }
}

impl WasmWorker {
    /// Loads a package file (`<file>.sig` next to it, if signed).
    pub fn open(pkg_path: &Path, trusted: &[String], allow_unsigned: bool, th: Thresholds) -> Result<WasmWorker, String> {
        let pkg = std::fs::read(pkg_path).map_err(|e| format!("{}: {e}", pkg_path.display()))?;
        let sig = std::fs::read_to_string(format!("{}.sig", pkg_path.display())).ok();
        Self::from_bytes(&pkg, sig.as_deref(), trusted, allow_unsigned, th)
    }

    /// Loads a package from memory (as `GET /v1/workers/{name}/package` gives it).
    pub fn from_bytes(pkg: &[u8], sig: Option<&str>, trusted: &[String], allow_unsigned: bool, th: Thresholds) -> Result<WasmWorker, String> {
        let (manifest, wasm) = package::open(pkg, sig, trusted, allow_unsigned).map_err(|e| e.to_string())?;
        let host = WorkerHost::new()?;
        let loaded = host.load(&wasm)?;
        let input_name = manifest.inputs.first().cloned().unwrap_or_else(|| "content".into());
        Ok(WasmWorker { host, loaded, manifest, th, input_name })
    }

    pub fn needs_tools(&self) -> bool {
        !self.manifest.tools.is_empty()
    }

    /// The tool names of its manifest.
    pub fn tools(&self) -> &[String] {
        &self.manifest.tools
    }

    /// The version from the manifest.
    pub fn version(&self) -> &str {
        &self.manifest.version
    }

    /// `name@version` from the manifest.
    pub fn name_version(&self) -> String {
        format!("{}@{}", self.manifest.name, self.manifest.version)
    }

    /// Runs the component on a task of its own (the job mode): task and
    /// inputs as the module gave them, the output unchanged.
    pub fn run_task(&self, task: &str, inputs: &[Input], tools: Arc<dyn i3cm_worker_host::Tools>, budget: Duration) -> Result<i3cm_worker_host::RunResult, RunError> {
        let limits = Limits { budget, ..Limits::default() };
        self.host.run(&self.loaded, task, inputs, tools, &limits)
    }
}

impl Worker for WasmWorker {
    fn name(&self) -> &str {
        &self.manifest.name
    }

    fn tool_version(&self, _runner: &Runner) -> Result<String, InfraError> {
        Ok(format!("{}@{}", self.manifest.name, self.manifest.version))
    }

    fn needs_runner(&self) -> bool {
        self.needs_tools()
    }

    fn input_name(&self) -> &str {
        &self.input_name
    }

    fn render(&self, runner: &Runner, input: &Path, job: &str, version: &str) -> Result<Rendition, InfraError> {
        let size = std::fs::metadata(input).map(|m| m.len()).unwrap_or(0);
        let groups: HashMap<String, Vec<Runner>> = self.manifest.tools.iter().map(|t| (t.clone(), vec![runner.clone()])).collect();
        let tools = Arc::new(RunnerTools::new(groups, "/work", &std::env::temp_dir()));
        let limits = Limits { budget: Duration::from_secs_f64(timeout_for(size) + 120.0), ..Limits::default() };
        let inputs = [Input { name: self.input_name.clone(), media_type: media_type(input).into(), path: input.to_path_buf() }];
        let task = serde_json::json!({"job": job}).to_string();
        let r = self.host.run(&self.loaded, &task, &inputs, tools.clone(), &limits);
        tools.cleanup();
        let name = self.manifest.name.as_str();
        match r {
            Err(RunError::Infra(m)) => Err(InfraError(m)),
            Err(RunError::Worker { error_id, description, .. }) => {
                let mut f = Rendition::from_md(name, version, "wasm", String::new(), 1, &self.th, 0);
                f.outcome = RenditionOutcome::Failed;
                f.note = format!("{error_id}: {description}").chars().take(600).collect();
                Ok(f)
            }
            Ok(out) => {
                let text = |k: &str| out.texts.iter().find(|(n, _)| n == k).map(|(_, t)| t.clone());
                let md = crate::images::strip_unsafe_links(&text("md").unwrap_or_default());
                let pages = out.metrics.iter().find(|(k, _)| k == "pages").map(|(_, v)| *v as u32).unwrap_or(1).max(1);
                let mut r = Rendition::from_md(name, out.tool_version.as_deref().unwrap_or(version), "wasm", md, pages, &self.th, out.duration.as_millis() as u64);
                if let Some(p) = text("mdplain") {
                    r.verdict = Some(verdict(&p, pages, &self.th));
                    r.mdplain = p;
                } else if r.mdplain.is_empty() {
                    r.mdplain = to_mdplain(&r.md);
                }
                r.outcome = match out.verdict {
                    Verdict::Ok => RenditionOutcome::Ok,
                    Verdict::Poor => RenditionOutcome::Poor,
                    Verdict::Empty => RenditionOutcome::Empty,
                    Verdict::Skipped => RenditionOutcome::Skipped,
                    Verdict::Failed => RenditionOutcome::Failed,
                };
                r.note = out.note.unwrap_or_default();
                if r.outcome == RenditionOutcome::Ok {
                    r.images = out.blobs.iter().map(|b| b.name.clone()).collect();
                    r.image_data = out.blobs.into_iter().map(|b| (b.name, b.bytes)).collect();
                }
                Ok(r)
            }
        }
    }
}

/// Builds the worker `workers/<name>` for wasm32-wasip2 and returns the
/// component. An inherited CARGO_TARGET_DIR (CI sets one) would move the
/// output, so the directory is named explicitly: one per worker below it when
/// set, else the worker's own `target`. Keep in step with `build` in
/// `crates/worker-host/tests/components.rs`.
#[cfg(test)]
pub(crate) fn build_test_worker(name: &str) -> Vec<u8> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../workers").join(name);
    let target = match std::env::var_os("CARGO_TARGET_DIR") {
        Some(t) => std::path::PathBuf::from(t).join("workers").join(name),
        None => root.join("target"),
    };
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let st = std::process::Command::new(cargo)
        .args(["build", "--locked", "--release", "--target", "wasm32-wasip2", "-q", "--target-dir"])
        .arg(&target)
        .current_dir(&root)
        .status()
        .unwrap();
    assert!(st.success(), "build of {name} failed");
    std::fs::read(target.join(format!("wasm32-wasip2/release/i3cm_worker_{name}.wasm"))).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The mdplain component as a package (unsigned, allowed here), built
    /// from `workers/mdplain`.
    fn mdplain_pkg() -> std::path::PathBuf {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../workers/mdplain");
        let wasm = build_test_worker("mdplain");
        let manifest = std::fs::read(root.join("worker.json")).unwrap();
        let sha = |b: &[u8]| package::sha256_hex(b);
        let sums = format!("{}  worker.json\n{}  worker.wasm\n", sha(&manifest), sha(&wasm));
        let mut b = tar::Builder::new(flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default()));
        for (n, d) in [("worker.json", manifest.as_slice()), ("worker.wasm", wasm.as_slice()), ("SHA256SUMS", sums.as_bytes())] {
            let mut h = tar::Header::new_gnu();
            h.set_size(d.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            b.append_data(&mut h, n, d).unwrap();
        }
        let p = std::env::temp_dir().join(format!("drone-wasm-{}.tar.gz", std::process::id()));
        std::fs::write(&p, b.into_inner().unwrap().finish().unwrap()).unwrap();
        p
    }

    #[test]
    fn a_component_renders_through_the_frame() {
        let pkg = mdplain_pkg();
        assert!(WasmWorker::open(&pkg, &[], false, Thresholds::default()).err().unwrap().contains("worker.unsigned"), "unsigned refused by default");
        let mut w = WasmWorker::open(&pkg, &[], true, Thresholds::default()).unwrap();
        w.input_name = "md".into();
        assert_eq!(w.name(), "mdplain");
        assert!(!w.needs_tools());
        let rn = Runner::new("none:0", "none:0");
        assert_eq!(w.tool_version(&rn).unwrap(), "mdplain@0.2.1");
        let input = std::env::temp_dir().join(format!("drone-wasm-in-{}.md", std::process::id()));
        let md = "# Rechnung\n\nBetrag **120 €** fällig zum 1. Dezember, bitte überweisen Sie den Betrag auf das angegebene Konto. Vielen Dank.\n";
        std::fs::write(&input, md).unwrap();
        let r = w.render(&rn, &input, "j1", "v").unwrap();
        assert_eq!(r.outcome, RenditionOutcome::Ok);
        assert_eq!(r.mdplain, to_mdplain(md));
        assert_eq!(r.tool, "mdplain");
        assert_eq!(r.source, "wasm");
    }
}
