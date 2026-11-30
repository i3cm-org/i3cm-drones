//! Running one task: a fresh process in its own process group, a deadline
//! that ends the whole group, bounded capture of stdout and stderr.
//!
//! The runner may be PID 1 inside a container, so it reaps every child
//! itself with `waitpid(-1)`. All waiting goes through [`REAP`] so the
//! background reaper never steals the exit status of the running task.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::io::Read;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Held by whoever calls `waitpid`.
pub static REAP: Mutex<()> = Mutex::new(());

pub const DEFAULT_MAX_OUTPUT: usize = 1 << 20;
/// Time between SIGTERM and SIGKILL when a deadline passes.
pub const KILL_GRACE: Duration = Duration::from_secs(3);
/// How long to wait for output pipes after the group is gone.
const PIPE_GRACE: Duration = Duration::from_secs(2);
const MAX_LISTED_FILES: usize = 10_000;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Task {
    pub cmd: String,
    #[serde(default)]
    pub args: Vec<String>,
    /// Working directory; created if missing.
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Deadline in seconds for the whole process group.
    pub timeout_s: f64,
    /// Bytes kept per stream (head and tail); default 1 MiB.
    #[serde(default)]
    pub max_output: Option<usize>,
    /// List files below `cwd` after the run (default true).
    #[serde(default = "yes")]
    pub list_files: bool,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FileEntry {
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Outcome {
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub timed_out: bool,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
    pub stdout_bytes: u64,
    pub stderr_bytes: u64,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub files: Vec<FileEntry>,
    pub error: Option<String>,
}

/// Keeps the first and the last `max/2` bytes of a stream.
#[derive(Default)]
pub struct Capture {
    head: Vec<u8>,
    tail: VecDeque<u8>,
    half: usize,
    total: u64,
}

impl Capture {
    pub fn new(max: usize) -> Self {
        Capture { half: (max / 2).max(1), ..Default::default() }
    }

    pub fn push(&mut self, mut data: &[u8]) {
        self.total += data.len() as u64;
        if self.head.len() < self.half {
            let n = (self.half - self.head.len()).min(data.len());
            self.head.extend_from_slice(&data[..n]);
            data = &data[n..];
        }
        if data.len() >= self.half {
            self.tail.clear();
            self.tail.extend(&data[data.len() - self.half..]);
        } else {
            let over = (self.tail.len() + data.len()).saturating_sub(self.half);
            self.tail.drain(..over);
            self.tail.extend(data);
        }
    }

    pub fn truncated(&self) -> bool {
        self.total > (self.head.len() + self.tail.len()) as u64
    }

    pub fn render(&self) -> String {
        let mut out = String::from_utf8_lossy(&self.head).into_owned();
        if self.truncated() {
            let dropped = self.total - (self.head.len() + self.tail.len()) as u64;
            out.push_str(&format!("\n[... {dropped} bytes dropped ...]\n"));
        }
        let tail: Vec<u8> = self.tail.iter().copied().collect();
        out.push_str(&String::from_utf8_lossy(&tail));
        out
    }
}

fn reader<R: Read + Send + 'static>(mut src: R, cap: Arc<Mutex<Capture>>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut buf = [0u8; 64 * 1024];
        loop {
            match src.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => cap.lock().unwrap().push(&buf[..n]),
            }
        }
    })
}

fn killpg(pgid: i32, sig: i32) {
    // SAFETY: plain syscall; ESRCH (group already gone) is fine.
    unsafe {
        libc::kill(-pgid, sig);
    }
}

/// Runs a task to completion. Never panics on bad input: problems go
/// into `Outcome::error`.
pub fn run(task: &Task) -> Outcome {
    let started = Instant::now();
    let mut out = Outcome::default();
    let max = task.max_output.unwrap_or(DEFAULT_MAX_OUTPUT);

    if let Some(cwd) = &task.cwd {
        if let Err(e) = crate::isolate::create_dirs(Path::new(cwd)) {
            out.error = Some(format!("cannot create cwd {cwd}: {e}"));
            return out;
        }
    }

    let mut cmd = Command::new(&task.cmd);
    if crate::isolate::enabled() {
        let uid = crate::isolate::next_uid();
        // Only a directory below the work root is handed over; a cwd like
        // /tmp (version probes) stays as it is.
        let root = std::env::var("I3CM_RUNNER_WORK").unwrap_or_else(|_| "/work".into());
        if let Some(cwd) = task.cwd.as_deref().filter(|c| Path::new(c).starts_with(&root) && Path::new(c) != Path::new(&root)) {
            if let Err(e) = crate::isolate::prepare(Path::new(cwd), uid) {
                out.error = Some(format!("cannot isolate {cwd}: {e}"));
                return out;
            }
            if !task.env.contains_key("HOME") {
                cmd.env("HOME", cwd);
            }
        }
        crate::isolate::apply(&mut cmd, uid);
    }
    cmd.args(&task.args)
        .envs(&task.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    if let Some(cwd) = &task.cwd {
        cmd.current_dir(cwd);
    }

    let _reap = REAP.lock().unwrap_or_else(|e| e.into_inner());
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            out.error = Some(format!("cannot start {}: {e}", task.cmd));
            out.duration_ms = started.elapsed().as_millis() as u64;
            return out;
        }
    };
    let pid = child.id() as i32;
    let cap_out = Arc::new(Mutex::new(Capture::new(max)));
    let cap_err = Arc::new(Mutex::new(Capture::new(max)));
    let r_out = reader(child.stdout.take().unwrap(), cap_out.clone());
    let r_err = reader(child.stderr.take().unwrap(), cap_err.clone());

    let deadline = started + Duration::from_secs_f64(task.timeout_s.max(0.0));
    let mut term_sent: Option<Instant> = None;
    let mut status: libc::c_int = 0;
    loop {
        // SAFETY: waitpid with a valid pointer.
        let r = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
        if r == pid {
            break;
        }
        if r > 0 {
            continue; // an orphan reaped on the way
        }
        if r < 0 {
            out.error = Some(format!("waitpid: {}", std::io::Error::last_os_error()));
            break;
        }
        let now = Instant::now();
        match term_sent {
            None if now >= deadline => {
                out.timed_out = true;
                killpg(pid, libc::SIGTERM);
                term_sent = Some(now);
            }
            Some(t) if now >= t + KILL_GRACE => {
                killpg(pid, libc::SIGKILL);
                // SAFETY: blocking wait for the leader after SIGKILL.
                unsafe { libc::waitpid(pid, &mut status, 0) };
                break;
            }
            _ => thread::sleep(Duration::from_millis(10)),
        }
    }
    drop(child);
    // Whatever is left in the group (background children) goes too.
    killpg(pid, libc::SIGKILL);
    loop {
        // SAFETY: reap what the SIGKILL produced, without blocking.
        let r = unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) };
        if r <= 0 {
            break;
        }
    }
    drop(_reap);

    if out.error.is_none() {
        if libc::WIFEXITED(status) {
            out.exit_code = Some(libc::WEXITSTATUS(status));
        } else if libc::WIFSIGNALED(status) {
            out.signal = Some(libc::WTERMSIG(status));
        }
    }

    // A process that escaped the group may still hold a pipe open.
    let pipe_deadline = Instant::now() + PIPE_GRACE;
    for h in [r_out, r_err] {
        while !h.is_finished() && Instant::now() < pipe_deadline {
            thread::sleep(Duration::from_millis(10));
        }
        if h.is_finished() {
            let _ = h.join();
        }
    }
    {
        let c = cap_out.lock().unwrap();
        out.stdout = c.render();
        out.stdout_bytes = c.total;
        out.stdout_truncated = c.truncated();
    }
    {
        let c = cap_err.lock().unwrap();
        out.stderr = c.render();
        out.stderr_bytes = c.total;
        out.stderr_truncated = c.truncated();
    }
    if task.list_files {
        if let Some(cwd) = &task.cwd {
            out.files = list_files(Path::new(cwd));
        }
    }
    out.duration_ms = started.elapsed().as_millis() as u64;
    out
}

/// Regular files below `root`, relative paths, sorted; symlinks are not followed.
pub fn list_files(root: &Path) -> Vec<FileEntry> {
    let mut found = Vec::new();
    let mut stack: Vec<PathBuf> = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&dir) else { continue };
        for e in rd.flatten() {
            let Ok(ft) = e.file_type() else { continue };
            let p = e.path();
            if ft.is_dir() {
                stack.push(p);
            } else if ft.is_file() {
                let size = e.metadata().map(|m| m.len()).unwrap_or(0);
                let rel = p.strip_prefix(root).unwrap_or(&p).to_string_lossy().into_owned();
                found.push(FileEntry { path: rel, size });
                if found.len() >= MAX_LISTED_FILES {
                    found.sort_by(|a, b| a.path.cmp(&b.path));
                    return found;
                }
            }
        }
    }
    found.sort_by(|a, b| a.path.cmp(&b.path));
    found
}

/// Reaps orphans while no task runs (the runner may be PID 1).
pub fn spawn_reaper() {
    thread::spawn(|| loop {
        if let Ok(_g) = REAP.try_lock() {
            loop {
                // SAFETY: non-blocking reap of any child.
                let r = unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) };
                if r <= 0 {
                    break;
                }
            }
        }
        thread::sleep(Duration::from_secs(1));
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(script: &str, timeout_s: f64) -> Task {
        Task {
            cmd: "/bin/sh".into(),
            args: vec!["-c".into(), script.into()],
            cwd: None,
            env: BTreeMap::new(),
            timeout_s,
            max_output: None,
            list_files: true,
        }
    }

    #[test]
    fn exit_code_and_output() {
        let o = run(&sh("echo hello; echo oops >&2; exit 3", 10.0));
        assert_eq!(o.exit_code, Some(3));
        assert_eq!(o.stdout, "hello\n");
        assert_eq!(o.stderr, "oops\n");
        assert!(!o.timed_out);
        assert!(o.error.is_none());
    }

    #[test]
    fn deadline_ends_whole_group() {
        let dir = std::env::temp_dir().join(format!("i3cm-runner-t-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let marker = dir.join("survivor");
        // A background child that would write the marker after 4 s.
        let script = format!("(sleep 4; touch {}) & sleep 60", marker.display());
        let t0 = Instant::now();
        let o = run(&sh(&script, 0.5));
        assert!(o.timed_out);
        assert!(t0.elapsed() < Duration::from_secs(5), "took {:?}", t0.elapsed());
        thread::sleep(Duration::from_secs(5));
        assert!(!marker.exists(), "background child survived the deadline");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn hanging_process_that_ignores_term() {
        let t0 = Instant::now();
        let o = run(&sh("trap '' TERM; while true; do sleep 1; done", 1.5));
        assert!(o.timed_out);
        assert_eq!(o.signal, Some(libc::SIGKILL));
        assert!(t0.elapsed() < Duration::from_secs(3) + KILL_GRACE);
    }

    #[test]
    fn large_output_is_bounded() {
        let mut t = sh("head -c 20000000 /dev/zero | tr '\\0' 'a'; echo END", 30.0);
        t.max_output = Some(1000);
        let o = run(&t);
        assert_eq!(o.exit_code, Some(0));
        assert_eq!(o.stdout_bytes, 20_000_004);
        assert!(o.stdout_truncated);
        assert!(o.stdout.len() < 1100);
        assert!(o.stdout.ends_with("END\n"));
    }

    #[test]
    fn missing_command_is_an_error() {
        let mut t = sh("", 1.0);
        t.cmd = "/nonexistent/tool".into();
        let o = run(&t);
        assert!(o.error.unwrap().contains("cannot start"));
        assert_eq!(o.exit_code, None);
    }

    #[test]
    fn lists_result_files() {
        let dir = std::env::temp_dir().join(format!("i3cm-runner-l-{}", std::process::id()));
        let mut t = sh("mkdir -p out && printf abc > out/r.txt && printf x > a", 5.0);
        t.cwd = Some(dir.to_string_lossy().into());
        let o = run(&t);
        assert_eq!(o.exit_code, Some(0));
        assert_eq!(
            o.files,
            vec![
                FileEntry { path: "a".into(), size: 1 },
                FileEntry { path: "out/r.txt".into(), size: 3 }
            ]
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn capture_keeps_head_and_tail() {
        let mut c = Capture::new(8);
        c.push(b"0123");
        c.push(b"456789");
        c.push(b"ab");
        assert_eq!(c.total, 12);
        assert!(c.truncated());
        let r = c.render();
        assert!(r.starts_with("0123"));
        assert!(r.ends_with("89ab"));
    }
}
