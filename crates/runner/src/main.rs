//! i3cm-runner: a static, tool-agnostic task runner.
//!
//! It is mounted read-only into an unmodified official tool image and set
//! as the entrypoint. It knows nothing about the tool: the caller says which
//! command runs with which arguments.
//!
//! Port A (HTTP, internal network only):
//!   GET  /health                      liveness and state
//!   POST /run     {Task}              run one task, answer with its Outcome (409 while busy)
//!   POST /place   {"id","path"}       move an upload from port B to `path`
//!   GET  /file?path=/abs/path         fetch a result file
//!   GET  /list?path=/abs/dir          list files below a directory
//!   POST /remove  {"path"}            delete a file or directory tree
//! Port B (raw TCP): see `files.rs`.
//!
//! There is no authentication of any kind. Never publish these ports
//! outside a protected network.
//!
//! `i3cm-runner install DIR` copies the runner into DIR as `i3cm-runner`
//! (mode 0555, written under a temporary name and renamed) and ends: for
//! filling a read-only volume from an image that has no shell.

mod exec;
mod isolate;
mod files;

use serde::Deserialize;
use serde_json::json;
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use tiny_http::{Header, Method, Request, Response, Server};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const MAX_JSON_BODY: u64 = 4 << 20;
const SPOOL_TTL: Duration = Duration::from_secs(3600);

struct State {
    started: Instant,
    spool: Arc<files::Spool>,
    /// Held while a task runs; `try_lock` decides busy or not.
    task: Mutex<()>,
    current: Mutex<Option<(String, Instant)>>,
    tasks_done: AtomicU64,
}

struct Config {
    http: String,
    raw: String,
    spool: String,
}

/// Copy the running binary into `dir` as `i3cm-runner`, mode 0555.
/// The file appears complete or not at all.
fn install(dir: &Path) -> std::io::Result<std::path::PathBuf> {
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let me = std::env::current_exe()?;
    let data = std::fs::read(&me)?;
    let dest = dir.join("i3cm-runner");
    // The pid is 1 in every container: the name also carries the time, and
    // create_new never takes over another installer's file.
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
    let tmp = dir.join(format!(".i3cm-runner.{}.{nanos}", std::process::id()));
    let mut f = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
    let res = (|| {
        f.write_all(&data)?;
        f.set_permissions(std::fs::Permissions::from_mode(0o555))?;
        f.sync_all()?;
        std::fs::rename(&tmp, &dest)
    })();
    if let Err(e) = res {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    // Some file systems refuse fsync on a directory; the file is in place.
    if let Err(e) = std::fs::File::open(dir).and_then(|d| d.sync_all()) {
        eprintln!("i3cm-runner: install: sync of {}: {e}", dir.display());
    }
    Ok(dest)
}

fn config() -> Config {
    let mut c = Config {
        http: std::env::var("I3CM_RUNNER_HTTP").unwrap_or_else(|_| "0.0.0.0:8700".into()),
        raw: std::env::var("I3CM_RUNNER_RAW").unwrap_or_else(|_| "0.0.0.0:8701".into()),
        spool: std::env::var("I3CM_RUNNER_SPOOL").unwrap_or_else(|_| "/tmp/i3cm-runner/spool".into()),
    };
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("install") {
        let Some(dir) = args.get(1).filter(|d| args.len() == 2 && !d.starts_with('-')) else {
            eprintln!("usage: i3cm-runner install DIR");
            std::process::exit(2);
        };
        match install(Path::new(dir)) {
            Ok(p) => {
                println!("i3cm-runner {VERSION}: installed {}", p.display());
                std::process::exit(0);
            }
            Err(e) => {
                eprintln!("i3cm-runner: install into {dir}: {e}");
                std::process::exit(1);
            }
        }
    }
    let mut i = 0;
    while i < args.len() {
        let v = args.get(i + 1).cloned().unwrap_or_default();
        match args[i].as_str() {
            "--http" => c.http = v,
            "--raw" => c.raw = v,
            "--spool" => c.spool = v,
            "--version" => {
                println!("i3cm-runner {VERSION}");
                std::process::exit(0);
            }
            "-h" | "--help" => {
                println!("i3cm-runner {VERSION}\nusage: i3cm-runner [--http ADDR] [--raw ADDR] [--spool DIR]\n       i3cm-runner install DIR");
                std::process::exit(0);
            }
            other => {
                eprintln!("i3cm-runner: unknown argument {other}");
                std::process::exit(2);
            }
        }
        i += 2;
    }
    c
}

extern "C" fn on_term(_: libc::c_int) {
    // SAFETY: async-signal-safe exit.
    unsafe { libc::_exit(0) }
}

fn json_response(status: u16, v: serde_json::Value) -> Response<std::io::Cursor<Vec<u8>>> {
    Response::from_data(serde_json::to_vec(&v).unwrap())
        .with_status_code(status)
        .with_header(Header::from_bytes("Content-Type", "application/json").unwrap())
}

fn error(status: u16, msg: impl Into<String>) -> Response<std::io::Cursor<Vec<u8>>> {
    json_response(status, json!({ "error": msg.into() }))
}

fn read_json<T: for<'de> Deserialize<'de>>(req: &mut Request) -> Result<T, String> {
    if req.body_length().unwrap_or(0) as u64 > MAX_JSON_BODY {
        return Err("body too large".into());
    }
    let mut body = Vec::new();
    std::io::Read::take(req.as_reader(), MAX_JSON_BODY).read_to_end(&mut body).map_err(|e| e.to_string())?;
    serde_json::from_slice(&body).map_err(|e| format!("bad json: {e}"))
}

use std::io::Read as _;

fn query_param(url: &str, key: &str) -> Option<String> {
    let q = url.split_once('?')?.1;
    q.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == key).then(|| percent_decode(v))
    })
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => {
                match u8::from_str_radix(std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz"), 16) {
                    Ok(v) => {
                        out.push(v);
                        i += 2;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[derive(Deserialize)]
struct PlaceReq {
    id: String,
    path: String,
}

#[derive(Deserialize)]
struct PathReq {
    path: String,
}

fn handle(st: &State, mut req: Request) {
    let url = req.url().to_string();
    let path = url.split('?').next().unwrap_or("").to_string();
    let method = req.method().clone();
    let resp = match (method, path.as_str()) {
        (Method::Get, "/health") => {
            let cur = st.current.lock().unwrap().as_ref().map(|(c, t)| json!({"cmd": c, "running_s": t.elapsed().as_secs()}));
            json_response(
                200,
                json!({
                    "ok": true,
                    "version": VERSION,
                    "uptime_s": st.started.elapsed().as_secs(),
                    "busy": cur.is_some(),
                    "current": cur,
                    "tasks_done": st.tasks_done.load(Ordering::Relaxed),
                }),
            )
        }
        (Method::Post, "/run") => match read_json::<exec::Task>(&mut req) {
            Err(e) => error(400, e),
            Ok(task) => match st.task.try_lock() {
                Err(_) => error(409, "busy: one task at a time"),
                Ok(_guard) => {
                    *st.current.lock().unwrap() = Some((task.cmd.clone(), Instant::now()));
                    let out = exec::run(&task);
                    *st.current.lock().unwrap() = None;
                    st.tasks_done.fetch_add(1, Ordering::Relaxed);
                    json_response(200, serde_json::to_value(out).unwrap())
                }
            },
        },
        (Method::Post, "/place") => match read_json::<PlaceReq>(&mut req) {
            Err(e) => error(400, e),
            Ok(p) => match st.spool.place(&p.id, Path::new(&p.path)) {
                Ok(size) => json_response(200, json!({"path": p.path, "size": size})),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => error(404, format!("unknown id {}", p.id)),
                Err(e) => error(400, e.to_string()),
            },
        },
        (Method::Get, "/file") => match query_param(&url, "path") {
            None => error(400, "missing path"),
            Some(p) => match std::fs::File::open(&p) {
                Ok(f) => {
                    let _ = req.respond(Response::from_file(f));
                    return;
                }
                Err(e) => error(404, format!("{p}: {e}")),
            },
        },
        (Method::Get, "/list") => match query_param(&url, "path") {
            None => error(400, "missing path"),
            Some(p) => json_response(200, json!({ "files": exec::list_files(Path::new(&p)) })),
        },
        (Method::Post, "/remove") => match read_json::<PathReq>(&mut req) {
            Err(e) => error(400, e),
            Ok(p) if p.path.trim_end_matches('/').is_empty() => error(400, "refusing to remove /"),
            Ok(p) => {
                let pp = Path::new(&p.path);
                let r = if pp.is_dir() { std::fs::remove_dir_all(pp) } else { std::fs::remove_file(pp) };
                match r {
                    Ok(()) => json_response(200, json!({"removed": p.path})),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => json_response(200, json!({"removed": null})),
                    Err(e) => error(400, e.to_string()),
                }
            }
        },
        _ => error(404, "unknown endpoint"),
    };
    let _ = req.respond(resp);
}

fn main() {
    let cfg = config();
    // SAFETY: installing a plain handler for SIGTERM/SIGINT (we may be PID 1).
    unsafe {
        libc::signal(libc::SIGTERM, on_term as *const () as libc::sighandler_t);
        libc::signal(libc::SIGINT, on_term as *const () as libc::sighandler_t);
    }
    if isolate::enabled() {
        eprintln!("i3cm-runner: isolation on: each task runs as a fresh UID (from {}) in its own directory (mode 700)", isolate::UID_BASE);
    } else {
        eprintln!("i3cm-runner: WARNING isolation off (not root, or I3CM_RUNNER_ISOLATE=0): tasks share one user and can read each other's files");
    }
    let spool = match files::Spool::new(cfg.spool.clone().into()) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("i3cm-runner: spool {}: {e}", cfg.spool);
            std::process::exit(1);
        }
    };
    let raw = TcpListener::bind(&cfg.raw).unwrap_or_else(|e| {
        eprintln!("i3cm-runner: raw port {}: {e}", cfg.raw);
        std::process::exit(1);
    });
    let server = Server::http(&cfg.http).unwrap_or_else(|e| {
        eprintln!("i3cm-runner: http port {}: {e}", cfg.http);
        std::process::exit(1);
    });
    exec::spawn_reaper();
    {
        let sp = spool.clone();
        thread::spawn(move || files::serve(raw, sp));
        let sp = spool.clone();
        thread::spawn(move || loop {
            sp.expire(SPOOL_TTL);
            thread::sleep(Duration::from_secs(300));
        });
    }
    eprintln!("i3cm-runner {VERSION}: http {} raw {} spool {}", cfg.http, cfg.raw, cfg.spool);
    let st = Arc::new(State {
        started: Instant::now(),
        spool,
        task: Mutex::new(()),
        current: Mutex::new(None),
        tasks_done: AtomicU64::new(0),
    });
    for req in server.incoming_requests() {
        let st = st.clone();
        thread::spawn(move || handle(&st, req));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_query() {
        assert_eq!(query_param("/file?path=%2Fwork%2Fa%20b.md", "path").unwrap(), "/work/a b.md");
        assert_eq!(query_param("/file?x=1&path=/w/x", "path").unwrap(), "/w/x");
        assert_eq!(percent_decode("100%"), "100%");
        assert!(query_param("/file", "path").is_none());
    }

    #[test]
    fn installs_itself_read_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("i3cm-runner-install-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = install(&dir).unwrap();
        let meta = std::fs::metadata(&p).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o555);
        assert_eq!(meta.len(), std::fs::metadata(std::env::current_exe().unwrap()).unwrap().len());
        // a second install replaces the read-only file
        install(&dir).unwrap();
        let left: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().map(|e| e.file_name()).collect();
        assert_eq!(left, vec![std::ffi::OsString::from("i3cm-runner")]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
