//! Client for one `i3cm-runner`: port A (HTTP) and port B (raw upload).

use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

#[derive(Debug, Clone, Serialize)]
pub struct Task {
    pub cmd: String,
    pub args: Vec<String>,
    pub cwd: String,
    pub env: BTreeMap<String, String>,
    pub timeout_s: f64,
    pub max_output: usize,
}

impl Task {
    pub fn new(cmd: &str, args: &[&str], cwd: &str, timeout_s: f64) -> Self {
        Task {
            cmd: cmd.into(),
            args: args.iter().map(|s| s.to_string()).collect(),
            cwd: cwd.into(),
            env: BTreeMap::new(),
            timeout_s,
            max_output: 64 * 1024,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[allow(dead_code)]
pub struct FileEntry {
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct Outcome {
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub timed_out: bool,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
    pub files: Vec<FileEntry>,
    pub error: Option<String>,
}

/// A failure of the transport or the runner itself, not of the tool.
/// It never counts as a try of the document.
#[derive(Debug)]
pub struct InfraError(pub String);

impl std::fmt::Display for InfraError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

fn infra<E: std::fmt::Display>(what: &str) -> impl Fn(E) -> InfraError + '_ {
    move |e| InfraError(format!("{what}: {e}"))
}

#[derive(Clone)]
pub struct Runner {
    /// `host:port` of port A.
    pub http: String,
    /// `host:port` of port B.
    pub raw: String,
    agent: ureq::Agent,
}

impl Runner {
    pub fn new(http: &str, raw: &str) -> Self {
        Runner {
            http: http.into(),
            raw: raw.into(),
            agent: ureq::AgentBuilder::new().timeout_connect(Duration::from_secs(10)).build(),
        }
    }

    fn url(&self, p: &str) -> String {
        format!("http://{}{}", self.http, p)
    }

    #[allow(dead_code)]
    pub fn health(&self) -> Result<serde_json::Value, InfraError> {
        self.agent
            .get(&self.url("/health"))
            .timeout(Duration::from_secs(10))
            .call()
            .map_err(infra("health"))?
            .into_json()
            .map_err(infra("health json"))
    }

    /// Port B: send the file, get its id back in the same connection.
    pub fn upload(&self, file: &Path) -> Result<(String, u64), InfraError> {
        let mut f = std::fs::File::open(file).map_err(infra("open source"))?;
        let addr = self
            .raw
            .to_socket_addrs()
            .map_err(infra("resolve"))?
            .next()
            .ok_or_else(|| InfraError("no address".into()))?;
        let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).map_err(infra("connect raw"))?;
        s.set_write_timeout(Some(Duration::from_secs(120))).ok();
        s.set_read_timeout(Some(Duration::from_secs(120))).ok();
        std::io::copy(&mut f, &mut s).map_err(infra("send"))?;
        s.flush().ok();
        s.shutdown(Shutdown::Write).map_err(infra("shutdown"))?;
        let mut line = String::new();
        s.read_to_string(&mut line).map_err(infra("read id"))?;
        let mut it = line.split_whitespace();
        match (it.next(), it.next()) {
            (Some("ERR"), _) | (None, _) => Err(InfraError(format!("upload refused: {}", line.trim()))),
            (Some(id), Some(size)) => Ok((id.to_string(), size.parse().unwrap_or(0))),
            _ => Err(InfraError(format!("upload answer: {}", line.trim()))),
        }
    }

    pub fn place(&self, id: &str, path: &str) -> Result<(), InfraError> {
        self.agent
            .post(&self.url("/place"))
            .timeout(Duration::from_secs(60))
            .send_json(json!({"id": id, "path": path}))
            .map_err(infra("place"))?;
        Ok(())
    }

    pub fn run(&self, task: &Task) -> Result<Outcome, InfraError> {
        let t = Duration::from_secs_f64(task.timeout_s + 60.0);
        self.agent
            .post(&self.url("/run"))
            .timeout(t)
            .send_json(task)
            .map_err(infra("run"))?
            .into_json()
            .map_err(infra("run json"))
    }

    pub fn fetch(&self, path: &str) -> Result<Vec<u8>, InfraError> {
        let r = self
            .agent
            .get(&self.url("/file"))
            .query("path", path)
            .timeout(Duration::from_secs(120))
            .call()
            .map_err(infra("fetch"))?;
        let mut buf = Vec::new();
        r.into_reader().take(1 << 30).read_to_end(&mut buf).map_err(infra("fetch body"))?;
        Ok(buf)
    }

    pub fn remove(&self, path: &str) -> Result<(), InfraError> {
        self.agent
            .post(&self.url("/remove"))
            .timeout(Duration::from_secs(60))
            .send_json(json!({"path": path}))
            .map_err(infra("remove"))?;
        Ok(())
    }
}
