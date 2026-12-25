//! Runs the components under `workers/` (built here for wasm32-wasip2).

use i3cm_worker_host::*;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

fn build(name: &str) -> Vec<u8> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../workers").join(name);
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    // An inherited CARGO_TARGET_DIR (CI sets one) would move the output: name the
    // directory explicitly, one per worker below it when set, else the worker's own.
    // Keep in step with `build_test_worker` in `crates/drone/src/wasm.rs`.
    let target = match std::env::var_os("CARGO_TARGET_DIR") {
        Some(t) => PathBuf::from(t).join("workers").join(name),
        None => dir.join("target"),
    };
    let st = Command::new(cargo)
        .args(["build", "--locked", "--release", "--target", "wasm32-wasip2", "-q", "--target-dir"])
        .arg(&target)
        .current_dir(&dir)
        .status()
        .expect("cargo");
    assert!(st.success(), "build of {name} failed");
    std::fs::read(target.join(format!("wasm32-wasip2/release/i3cm_worker_{}.wasm", name.replace('-', "_")))).unwrap()
}

fn host() -> &'static WorkerHost {
    static H: OnceLock<WorkerHost> = OnceLock::new();
    H.get_or_init(|| WorkerHost::new().unwrap())
}

fn kit() -> &'static Loaded {
    static K: OnceLock<Loaded> = OnceLock::new();
    K.get_or_init(|| host().load(&build("testkit")).unwrap())
}

fn file(name: &str, bytes: &[u8]) -> PathBuf {
    // Tests run in parallel: one file per call, not per name.
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let p = std::env::temp_dir().join(format!("worker-host-{}-{n}-{name}", std::process::id()));
    std::fs::write(&p, bytes).unwrap();
    p
}

fn input(name: &str, bytes: &[u8]) -> Input {
    Input { name: name.into(), media_type: "application/octet-stream".into(), path: file(name, bytes) }
}

/// Every worker under `workers/` builds from its lock file as it stands
/// (`--locked`): a lock file behind a path dependency's version fails here.
#[test]
fn the_archive_pdf_component_builds_locked() {
    let wasm = build("archive-pdf");
    assert!(wasm.starts_with(b"\0asm"), "a WebAssembly file");
}

#[test]
fn mdplain_component_matches_the_library() {
    let w = host().load(&build("mdplain")).unwrap();
    let md = "# Titel\n\nText mit **fett** und ![Bild](images/a.png/a.png) und [Link](https://x.org).\n\n<!-- page 2 -->\n| a | b |\n|---|---|\n| 1 | 2 |\n";
    let r = host().run(&w, "{}", &[input("md", md.as_bytes())], Arc::new(NoTools), &Limits::default()).unwrap();
    assert_eq!(r.verdict, Verdict::Ok);
    assert_eq!(r.texts, vec![("mdplain".to_string(), i3cm_text::to_mdplain(md))]);
    assert!(r.metrics.contains(&("tables".to_string(), 1)));
    assert!(r.log.contains("visible characters"));
    let r = host().run(&w, "{}", &[input("md", b"<!-- nothing -->")], Arc::new(NoTools), &Limits::default()).unwrap();
    assert_eq!(r.verdict, Verdict::Empty);
}

#[test]
fn mdplain_component_reads_raw_html_up_to_the_depth_limit() {
    // Native frames differ from wasm frames: the depth limit of i3cm-text
    // (2 000 levels) must also fit the component's stack.
    let w = host().load(&build("mdplain")).unwrap();
    for (md, want) in [
        (format!("Vorher\n\n{}tief\n\nNachher\n", "<div>".repeat(1_900)), true),
        (format!("Vorher\n\n{}tief\n\nNachher\n", "<table><tr><td>".repeat(450)), true),
        (format!("Vorher\n\n{}tief\n\nNachher\n", "<div></x>".repeat(5_000)), false),
    ] {
        let r = host().run(&w, "{}", &[input("md", md.as_bytes())], Arc::new(NoTools), &Limits::default()).unwrap();
        assert_eq!(r.texts[0].1.contains("tief"), want, "{}", r.texts[0].1);
        assert!(r.texts[0].1.contains("Nachher"));
    }
}

#[test]
fn inputs_are_read_in_pieces_and_outputs_collected() {
    let data: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
    let r = host().run(kit(), "echo", &[input("in", &data)], Arc::new(NoTools), &Limits::default()).unwrap();
    assert_eq!(r.blobs.len(), 1);
    assert_eq!(r.blobs[0].bytes, data);
    assert_eq!(r.texts[0].1, "1000");
}

#[test]
fn budget_memory_and_output_limits() {
    let l = Limits { budget: Duration::from_millis(300), ..Limits::default() };
    let e = host().run(kit(), "loop", &[], Arc::new(NoTools), &l).unwrap_err();
    assert!(matches!(e, RunError::Worker { ref error_id, .. } if error_id == "worker.timeout"), "{e}");
    assert!(host().run(kit(), "alloc", &[], Arc::new(NoTools), &Limits::default()).is_ok(), "256 MiB fit into 512 MiB");
    let l = Limits { memory: 64 << 20, ..Limits::default() };
    let e = host().run(kit(), "alloc", &[], Arc::new(NoTools), &l).unwrap_err();
    assert!(matches!(e, RunError::Worker { .. }), "{e}");
    let l = Limits { output_files: 3, ..Limits::default() };
    assert!(host().run(kit(), "blobs:3", &[], Arc::new(NoTools), &l).is_ok());
    let e = host().run(kit(), "blobs:4", &[], Arc::new(NoTools), &l).unwrap_err();
    assert!(matches!(e, RunError::Worker { ref error_id, .. } if error_id == "worker.too_large"), "{e}");
}

#[test]
fn worker_errors_keep_their_id_and_hint() {
    let e = host().run(kit(), "fail", &[], Arc::new(NoTools), &Limits::default()).unwrap_err();
    assert_eq!(e, RunError::Worker { error_id: "kit.failed".into(), description: "asked to fail".into(), hint: Some("do not ask".into()), log: String::new() });
}

struct FakeTools {
    seen: Mutex<Vec<(String, ToolRequest)>>,
    infra: bool,
}

impl Tools for FakeTools {
    fn run_tool(&self, tool: &str, req: &ToolRequest) -> Result<ToolOutcome, ToolError> {
        self.seen.lock().unwrap().push((tool.into(), req.clone()));
        if self.infra {
            return Err(ToolError::Infra("runner gone".into()));
        }
        Ok(ToolOutcome { exit_code: Some(0), stdout: "x".repeat(TOOL_TEXT + 10), files: vec!["out.txt".into()], ..Default::default() })
    }
    fn fetch(&self, _: &str, path: &str) -> Result<Vec<u8>, ToolError> {
        Ok(format!("content of {path}").into_bytes())
    }
}

#[test]
fn tools_reach_the_frame_and_infra_does_not_count() {
    let t = Arc::new(FakeTools { seen: Mutex::new(vec![]), infra: false });
    let r = host().run(kit(), "tool", &[input("pdf", b"%PDF")], t.clone(), &Limits::default()).unwrap();
    let seen = t.seen.lock().unwrap();
    assert_eq!(seen[0].0, "ocr");
    assert!(matches!(&seen[0].1.files[0], (p, ToolSource::Input(_)) if p == "in.pdf"));
    assert_eq!(r.texts[0].1.len(), TOOL_TEXT, "stdout cut");
    assert_eq!(r.texts[1].1, "content of out.txt");
    let t = Arc::new(FakeTools { seen: Mutex::new(vec![]), infra: true });
    let e = host().run(kit(), "tool", &[input("pdf", b"%PDF")], t, &Limits::default()).unwrap_err();
    assert_eq!(e, RunError::Infra("ocr: runner gone".into()));
    let e = host().run(kit(), "tool", &[input("pdf", b"%PDF")], Arc::new(NoTools), &Limits::default()).unwrap_err();
    assert!(matches!(e, RunError::Worker { ref error_id, .. } if error_id == "worker.needs_tools"), "{e}");
}

#[test]
fn a_module_that_is_not_a_worker_is_refused() {
    assert!(host().load(b"not wasm").is_err());
}

/// Opens a package made by the core's `pack.mjs worker` (set I3CM_PACK_DIR to
/// a directory with `mdplain-*.tar.gz`, its `.sig` and `keys/signing.pub`).
#[test]
fn package_from_the_core_packer_opens_and_runs() {
    let Ok(dir) = std::env::var("I3CM_PACK_DIR") else { return };
    let dir = PathBuf::from(dir);
    let pkg_path = std::fs::read_dir(&dir).unwrap().flatten().map(|e| e.path()).find(|p| p.to_string_lossy().ends_with(".tar.gz")).unwrap();
    let pkg = std::fs::read(&pkg_path).unwrap();
    let sig = std::fs::read_to_string(format!("{}.sig", pkg_path.display())).unwrap();
    let key = std::fs::read_to_string(dir.join("keys/signing.pub")).unwrap().trim().to_string();
    let (m, wasm) = package::open(&pkg, Some(&sig), &[key], false).unwrap();
    assert_eq!((m.name.as_str(), m.world.as_str()), ("mdplain", package::WORLD));
    let w = host().load(&wasm).unwrap();
    let r = host().run(&w, "{}", &[input("md", b"# T\n\nx")], Arc::new(NoTools), &Limits::default()).unwrap();
    assert_eq!(r.texts[0].1, i3cm_text::to_mdplain("# T\n\nx"));
}
