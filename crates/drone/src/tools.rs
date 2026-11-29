//! `run-tool` of worker components over runners: a logical tool name
//! (`ocrmypdf`, `docling`, `soffice`) maps to a group of runners; each call
//! gets its own working directory on one of them, its files are placed
//! through port B, and the command runs there. The directory of the last
//! call per tool stays until the next call or [`RunnerTools::cleanup`], so
//! the worker can fetch what the tool produced. `{cwd}` in arguments and
//! environment values becomes that working directory.

use crate::runner::{InfraError, Runner, Task};
use i3cm_worker_host::{ToolError, ToolOutcome, ToolRequest, ToolSource, Tools};
use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

pub struct RunnerTools {
    groups: HashMap<String, Vec<Runner>>,
    /// Root of the working directories in the tool containers.
    root: String,
    /// Local directory for bytes the worker hands over.
    tmp: PathBuf,
    next: AtomicUsize,
    last: Mutex<HashMap<String, (Runner, String)>>,
}

fn infra(e: InfraError) -> ToolError {
    ToolError::Infra(e.0)
}

/// A relative path that stays inside the working directory.
fn safe(rel: &str) -> bool {
    !rel.is_empty() && Path::new(rel).components().all(|c| matches!(c, Component::Normal(_)))
}

impl RunnerTools {
    pub fn new(groups: HashMap<String, Vec<Runner>>, root: &str, tmp: &Path) -> Self {
        RunnerTools { groups, root: root.trim_end_matches('/').to_string(), tmp: tmp.to_path_buf(), next: AtomicUsize::new(0), last: Mutex::new(HashMap::new()) }
    }

    /// Removes the working directories still kept.
    pub fn cleanup(&self) {
        for (_, (r, dir)) in self.last.lock().unwrap().drain() {
            let _ = r.remove(&dir);
        }
    }

    fn pick(&self, tool: &str) -> Result<Runner, ToolError> {
        let g = self.groups.get(tool).filter(|g| !g.is_empty()).ok_or_else(|| ToolError::Refused { error_id: "worker.needs_tools".into(), description: format!("no runner for tool {tool}") })?;
        Ok(g[self.next.fetch_add(1, Ordering::Relaxed) % g.len()].clone())
    }
}

impl Tools for RunnerTools {
    fn run_tool(&self, tool: &str, req: &ToolRequest) -> Result<ToolOutcome, ToolError> {
        for (p, _) in &req.files {
            if !safe(p) {
                return Err(ToolError::Refused { error_id: "worker.bad_tool_file".into(), description: format!("path {p:?} leaves the working directory") });
            }
        }
        let r = self.pick(tool)?;
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        let dir = format!("{}/wt-{}-{n}", self.root, std::process::id());
        if let Some((old, d)) = self.last.lock().unwrap().remove(tool) {
            let _ = old.remove(&d);
        }
        for (rel, src) in &req.files {
            let (id, _) = match src {
                ToolSource::Input(p) => r.upload(p).map_err(infra)?,
                ToolSource::Bytes(b) => {
                    let p = self.tmp.join(format!("wt-{}-{n}-{}", std::process::id(), rel.replace('/', "_")));
                    std::fs::write(&p, b).map_err(|e| ToolError::Infra(format!("temp file: {e}")))?;
                    let up = r.upload(&p);
                    let _ = std::fs::remove_file(&p);
                    up.map_err(infra)?
                }
            };
            r.place(&id, &format!("{dir}/{rel}")).map_err(infra)?;
        }
        let mut task = Task::new(&req.cmd, &[], &dir, req.timeout_s as f64);
        // `{cwd}` stands for the call's working directory (a worker does not
        // know it; LibreOffice wants an absolute profile URL, for example).
        let cwd = |v: &str| v.replace("{cwd}", &dir);
        task.args = req.args.iter().map(|a| cwd(a)).collect();
        task.env = req.env.iter().map(|(k, v)| (k.clone(), cwd(v))).collect();
        let o = r.run(&task).map_err(infra)?;
        self.last.lock().unwrap().insert(tool.to_string(), (r, dir));
        if let Some(e) = o.error {
            // The runner could not start the command (not found, bad cwd).
            return Err(ToolError::Refused { error_id: "worker.tool_error".into(), description: e });
        }
        Ok(ToolOutcome {
            exit_code: o.exit_code,
            signal: o.signal,
            timed_out: o.timed_out,
            duration_ms: o.duration_ms,
            stdout: o.stdout,
            stderr: o.stderr,
            files: o.files.into_iter().map(|f| f.path).collect(),
        })
    }

    fn fetch(&self, tool: &str, path: &str) -> Result<Vec<u8>, ToolError> {
        if !safe(path) {
            return Err(ToolError::Refused { error_id: "worker.bad_tool_file".into(), description: format!("path {path:?} leaves the working directory") });
        }
        let (r, dir) = self.last.lock().unwrap().get(tool).cloned().ok_or_else(|| ToolError::Refused { error_id: "worker.no_tool_run".into(), description: format!("no run of {tool} to fetch from") })?;
        r.fetch(&format!("{dir}/{path}")).map_err(infra)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;

    /// A runner in miniature: port B stores uploads, port A places them,
    /// "runs" by listing the placed files, serves and removes files.
    struct Fake {
        http: String,
        raw: String,
        log: Arc<Mutex<Vec<String>>>,
    }

    fn fake() -> Fake {
        let files: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let blobs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let log: Arc<Mutex<Vec<String>>> = Arc::default();
        let raw = TcpListener::bind("127.0.0.1:0").unwrap();
        let http = TcpListener::bind("127.0.0.1:0").unwrap();
        let (ra, ha) = (raw.local_addr().unwrap().to_string(), http.local_addr().unwrap().to_string());
        let b = blobs.clone();
        std::thread::spawn(move || {
            for (n, s) in raw.incoming().flatten().enumerate() {
                let mut s = s;
                let mut buf = Vec::new();
                s.read_to_end(&mut buf).unwrap();
                let id = format!("u{n}");
                writeln!(s, "{id} {}", buf.len()).unwrap();
                b.lock().unwrap().insert(id, buf);
            }
        });
        let (f, l) = (files.clone(), log.clone());
        std::thread::spawn(move || {
            for s in http.incoming().flatten() {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                let mut len = 0;
                loop {
                    let mut h = String::new();
                    r.read_line(&mut h).unwrap();
                    if h.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; len];
                r.read_exact(&mut body).unwrap();
                let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                let target = line.split_whitespace().nth(1).unwrap_or("").to_string();
                l.lock().unwrap().push(format!("{} {}", target.split('?').next().unwrap(), v));
                let (status, out): (u16, Vec<u8>) = if target.starts_with("/place") {
                    let data = blobs.lock().unwrap().remove(v["id"].as_str().unwrap()).unwrap();
                    f.lock().unwrap().insert(v["path"].as_str().unwrap().to_string(), data);
                    (200, b"{}".to_vec())
                } else if target.starts_with("/run") {
                    let cwd = v["cwd"].as_str().unwrap().to_string();
                    let mut fs = f.lock().unwrap();
                    fs.insert(format!("{cwd}/out.txt"), b"tool output".to_vec());
                    let list: Vec<_> = fs.keys().filter_map(|k| k.strip_prefix(&format!("{cwd}/")).map(|r| serde_json::json!({"path": r, "size": 1}))).collect();
                    (200, serde_json::json!({"exit_code": 0, "timed_out": false, "duration_ms": 5, "stdout": v["cmd"], "stderr": "", "files": list}).to_string().into_bytes())
                } else if target.starts_with("/file") {
                    let p = target.split("path=").nth(1).unwrap().replace("%2F", "/");
                    match f.lock().unwrap().get(&p) {
                        Some(d) => (200, d.clone()),
                        None => (404, b"{}".to_vec()),
                    }
                } else {
                    let p = v["path"].as_str().unwrap_or("").to_string();
                    f.lock().unwrap().retain(|k, _| !k.starts_with(&p));
                    (200, b"{}".to_vec())
                };
                let mut s = s;
                write!(s, "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", out.len()).unwrap();
                s.write_all(&out).unwrap();
            }
        });
        Fake { http: ha, raw: ra, log }
    }

    #[test]
    fn places_runs_fetches_and_cleans_up() {
        let fk = fake();
        let tools = RunnerTools::new(HashMap::from([("ocrmypdf".to_string(), vec![Runner::new(&fk.http, &fk.raw)])]), "/work", &std::env::temp_dir());
        let input = std::env::temp_dir().join(format!("rt-in-{}", std::process::id()));
        std::fs::write(&input, b"%PDF").unwrap();
        let req = ToolRequest {
            cmd: "ocrmypdf".into(),
            args: vec!["in.pdf".into(), "-env:UserInstallation=file://{cwd}/profile".into()],
            env: vec![("OMP_THREAD_LIMIT".into(), "1".into()), ("HOME".into(), "{cwd}".into())],
            files: vec![("in.pdf".into(), ToolSource::Input(input)), ("cfg/x.txt".into(), ToolSource::Bytes(b"cfg".to_vec()))],
            timeout_s: 30,
        };
        let o = tools.run_tool("ocrmypdf", &req).unwrap();
        assert_eq!(o.exit_code, Some(0));
        assert!(o.files.contains(&"in.pdf".to_string()) && o.files.contains(&"cfg/x.txt".to_string()) && o.files.contains(&"out.txt".to_string()));
        assert_eq!(tools.fetch("ocrmypdf", "out.txt").unwrap(), b"tool output");
        assert_eq!(tools.fetch("ocrmypdf", "in.pdf").unwrap(), b"%PDF");
        let run = fk.log.lock().unwrap().iter().find(|l| l.starts_with("/run")).cloned().unwrap();
        assert!(run.contains("\"OMP_THREAD_LIMIT\":\"1\"") && run.contains("\"args\":[\"in.pdf\",\"-env:UserInstallation=file:///work/wt-"), "{run}");
        assert!(!run.contains("{cwd}") && run.contains("\"HOME\":\"/work/wt-"), "{run}");
        tools.cleanup();
        assert!(fk.log.lock().unwrap().iter().any(|l| l.starts_with("/remove")));
        assert!(matches!(tools.fetch("ocrmypdf", "out.txt"), Err(ToolError::Refused { .. })));
    }

    #[test]
    fn unknown_tools_unsafe_paths_and_dead_runners() {
        let tools = RunnerTools::new(HashMap::from([("ocrmypdf".to_string(), vec![Runner::new("127.0.0.1:9", "127.0.0.1:9")])]), "/work", &std::env::temp_dir());
        let req = |p: &str| ToolRequest { cmd: "x".into(), args: vec![], env: vec![], files: vec![(p.into(), ToolSource::Bytes(vec![1]))], timeout_s: 1 };
        assert!(matches!(tools.run_tool("docling", &req("a")), Err(ToolError::Refused { ref error_id, .. }) if error_id == "worker.needs_tools"));
        assert!(matches!(tools.run_tool("ocrmypdf", &req("../etc/x")), Err(ToolError::Refused { ref error_id, .. }) if error_id == "worker.bad_tool_file"));
        assert!(matches!(tools.run_tool("ocrmypdf", &req("/abs")), Err(ToolError::Refused { .. })));
        assert!(matches!(tools.run_tool("ocrmypdf", &req("a")), Err(ToolError::Infra(_))), "a dead runner is infrastructure");
    }
}
