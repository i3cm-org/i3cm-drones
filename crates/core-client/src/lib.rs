//! Client for the i3cm core, cut to what drones need.
//!
//! * uploads: one request up to [`SINGLE_LIMIT`], above that open, parts,
//!   complete; an interrupted upload resumes with the missing parts only;
//! * idempotent calls: every write carries a key derived from business
//!   facts ([`idempotency_key`]), so a retry after a break carries the same key;
//! * error classes: decided on `error_id`, never on the HTTP status alone
//!   ([`Error`]);
//! * locks (leases) by filter: one lock per object (`limit: 1`), presented with
//!   `I3cm-Lock`, released on commit or with `DELETE /v1/locks/{id}`;
//! * filter events (long-poll): the call follows the published contract and
//!   its answer is read tolerantly until the core ships it; until then the
//!   drone polls the filter after a pause.
//!
//! Synchronous on purpose (`ureq`): a drone does one thing at a time per
//! thread, and a blocking client keeps it simple to reason about.

// The closures hand back `ureq::Error`, which is large; it is ureq's type.
#![allow(clippy::result_large_err)]

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fmt;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::Duration;

/// Stand-in for the core for tests of this crate and of the drones.
#[cfg(any(test, feature = "mock"))]
pub mod mock;

/// Files up to this size go in one request (`?single=1`).
pub const SINGLE_LIMIT: u64 = 64 * 1024 * 1024;
/// Part size for larger files.
pub const PART_SIZE: u64 = 16 * 1024 * 1024;
/// Attempts for one call when the trouble is the network or the server.
pub const RETRIES: u32 = 3;

/// The longest `Retry-After` a request waits for before it tries again.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(60);

/// `Retry-After` in seconds (the core sends it with 503 `tenant.syncing`,
/// for example); the HTTP-date form is not used by the core and is ignored.
fn retry_after(resp: &ureq::Response) -> Option<Duration> {
    resp.header("Retry-After").and_then(|v| v.trim().parse::<u64>().ok()).map(Duration::from_secs)
}

/// Why a call did not succeed.
#[derive(Debug, Clone, PartialEq)]
pub enum Error {
    /// Network, 5xx (also `tenant.syncing` after a core start), 408, 429,
    /// `server.busy`, and the account's upload limits (`upload.too_many_open`,
    /// `upload.staging_full`, which free up as uploads are consumed or expire):
    /// nothing is known to be written; try again later. Never counts against
    /// the item.
    Infra(String),
    /// 401/403, and refusals that hold for every item (`rights.denied` comes
    /// as 404, `module.inactive`, `module.unknown_operation`): stop the drone,
    /// book nothing.
    Auth { status: u16, error_id: String, description: String },
    /// A refusal of this very request (4xx with an `error_id`, or without one).
    Refused { status: u16, error_id: String, description: String, params: Value, hint: String },
}

impl Error {
    /// The `error_id` of a refusal or auth error, empty otherwise.
    pub fn error_id(&self) -> &str {
        match self {
            Error::Infra(_) => "",
            Error::Auth { error_id, .. } | Error::Refused { error_id, .. } => error_id,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Infra(m) => write!(f, "infrastructure: {m}"),
            Error::Auth { status, error_id, description } => write!(f, "HTTP {status} {error_id}: {description}"),
            Error::Refused { status, error_id, description, hint, .. } => {
                write!(f, "HTTP {status} {error_id}: {description}")?;
                if !hint.is_empty() {
                    write!(f, " ({hint})")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for Error {}

/// Refusals that say nothing about the item but about the drone's account or
/// setup; the core sends `rights.denied` as 404. `mail.kernel_too_old`: the
/// core cannot let mail take the drone's upload (cores before 0.11.1).
pub const STOP_IDS: &[&str] = &["rights.denied", "module.inactive", "module.unknown_operation", "auth.invalid_token", "auth.expired", "mail.kernel_too_old"];

/// Classifies an HTTP error answer. Module errors come as 400 with an
/// `error_id`, flat or under `error`; the class follows the id first.
pub fn classify(status: u16, body: &str) -> Error {
    let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let err = v.get("error").filter(|e| e.is_object()).unwrap_or(&v);
    let s = |k: &str| err.get(k).and_then(|x| x.as_str()).unwrap_or("").to_string();
    let error_id = s("error_id");
    let description = if error_id.is_empty() { body.chars().take(300).collect() } else { s("description") };
    let mut hint = s("hint");
    if hint.is_empty() {
        hint = err.pointer("/params/hint").and_then(|x| x.as_str()).unwrap_or("").to_string();
    }
    if ["server.busy", "order.retry", "tenant.busy", "tenant.syncing", "upload.too_many_open", "upload.staging_full"].contains(&error_id.as_str()) || status >= 500 || status == 408 || status == 429 {
        return Error::Infra(format!("HTTP {status} {error_id} {description}").trim().to_string());
    }
    if status == 401 || status == 403 || STOP_IDS.contains(&error_id.as_str()) {
        return Error::Auth { status, error_id, description };
    }
    Error::Refused { status, error_id, description, params: err.get("params").cloned().unwrap_or(Value::Null), hint }
}

/// Whether a refusal holds for every item of this account, so the drone
/// stops: the token (401, `auth.*`), the module (inactive, unknown
/// operation), mail's `kernel_too_old`. A refusal of rights (403,
/// `rights.denied`) may concern one object only and does not stop by itself.
pub fn stops_all(e: &Error) -> bool {
    match e {
        Error::Auth { status, error_id, .. } => {
            *status == 401 || error_id.starts_with("auth.") || ["module.inactive", "module.unknown_operation", "mail.kernel_too_old"].contains(&error_id.as_str())
        }
        _ => false,
    }
}

/// Consecutive refusals of rights on single items after which a drone stops:
/// a token that may read the filter but none of its items would otherwise
/// fetch and refuse the same items until its deadline.
pub const MAX_DENIED_IN_A_ROW: u32 = 20;

/// Distinct items refused for rights since the last success. A drone stops
/// when it reaches [`MAX_DENIED_IN_A_ROW`]: one item refused again and again
/// does not count more than once. Shared by all threads of a drone.
#[derive(Default)]
pub struct Denials(std::sync::Mutex<std::collections::HashSet<String>>);

impl Denials {
    /// Records a refusal for `item`; true when the drone should stop.
    pub fn denied(&self, item: &str) -> bool {
        let mut s = self.0.lock().unwrap();
        s.insert(item.to_string());
        s.len() as u32 >= MAX_DENIED_IN_A_ROW
    }

    /// A success: the count starts again.
    pub fn ok(&self) {
        self.0.lock().unwrap().clear();
    }
}

/// A refusal of rights on one item (403, `rights.denied`): not `stops_all`.
pub fn is_denied(e: &Error) -> bool {
    matches!(e, Error::Auth { .. }) && !stops_all(e)
}

/// Infrastructure that lasts hours, not seconds: the account's upload limits
/// free up only as uploads are consumed or expire. A request does not repeat
/// itself for these; the caller decides when to come back.
pub fn is_lasting(e: &Error) -> bool {
    matches!(e, Error::Infra(m) if m.contains("upload.too_many_open") || m.contains("upload.staging_full"))
}

/// Idempotency key from business facts: 32 hex characters of SHA-256 over
/// the parts joined with NUL. Same facts, same key, also after a restart.
pub fn idempotency_key(parts: &[&str]) -> String {
    let h = Sha256::digest(parts.join("\0"));
    h.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

/// SHA-256 of a file as hex, streamed.
pub fn sha256_file(path: &Path) -> std::io::Result<String> {
    let mut f = std::fs::File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

/// Refuses a secrets or token file that group or others can access.
pub fn check_private(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path)?.permissions().mode();
    if mode & 0o077 != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!("{} is readable by others (mode {:o}); run: chmod 600 {}", path.display(), mode & 0o777, path.display()),
        ));
    }
    Ok(())
}

/// Writes a file atomically (temp file, rename) with mode 600.
pub fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_extension("tmp");
    {
        let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(tmp, path)
}

/// One worker per state file: an exclusive `flock(2)` on `<state>.lock`.
/// The kernel drops it when the process ends in any way (also SIGKILL, also
/// as PID 1 in a container), so there is no stale lock to take over.
pub struct StateLock {
    _file: std::fs::File,
}

impl StateLock {
    pub fn take(state: &Path) -> Result<StateLock, String> {
        use std::os::unix::fs::OpenOptionsExt;
        use std::os::unix::io::AsRawFd;
        let p = state.with_extension("lock");
        let f = std::fs::OpenOptions::new().write(true).create(true).truncate(false).mode(0o600).open(&p).map_err(|e| format!("lock {}: {e}", p.display()))?;
        // SAFETY: flock on a file descriptor we own.
        if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(format!("another importer works on {} (lock {})", state.display(), p.display()));
        }
        Ok(StateLock { _file: f })
    }
}

/// Answer of a successful call.
#[derive(Debug, Clone)]
pub struct Reply {
    pub status: u16,
    pub body: Value,
    /// `Idempotent-Replay: true`: the core answered from its store.
    pub replay: bool,
}

/// A completed upload, ready to be assigned once.
#[derive(Debug, Clone, PartialEq)]
pub struct Uploaded {
    pub id: String,
    pub sha256: String,
    pub size: u64,
}

/// A password in a secrets file: plain, or bound to the hosts it may be sent
/// to. Server and credential reference of a mailbox come from the core, so a
/// bound entry keeps someone who may edit a mailbox from steering another
/// mailbox's password to a host of their choice.
#[derive(Clone, serde::Deserialize)]
#[serde(untagged)]
pub enum Secret {
    Plain(String),
    Bound { password: String, hosts: Vec<String> },
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The password never shows up in logs.
        match self {
            Secret::Plain(_) => f.write_str("Secret(plain)"),
            Secret::Bound { hosts, .. } => f.debug_struct("Secret").field("hosts", hosts).finish_non_exhaustive(),
        }
    }
}

/// Reads a secrets file (`{reference: password | {password, hosts}}`, mode
/// 600 or stricter).
pub fn load_secrets(path: &Path) -> Result<std::collections::BTreeMap<String, Secret>, String> {
    check_private(path).map_err(|e| e.to_string())?;
    let m: std::collections::BTreeMap<String, Secret> =
        serde_json::from_slice(&std::fs::read(path).map_err(|_| "secrets unreadable".to_string())?).map_err(|_| "secrets malformed".to_string())?;
    Ok(m)
}

/// The password for `reference`, to be sent to `host`; never part of an
/// error. Missing and not bound give the same text, so whoever may edit a
/// mailbox cannot probe which references the file holds. A binding is by
/// host, not by port.
///
/// `host_from_core`: the host was named by the core, so whoever may edit the
/// mailbox could point it at a host of their own; an unbound password then
/// draws a warning (once per reference and host in a process), or is
/// refused with `I3CM_BOUND_SECRETS_ONLY` set (any value but empty or `0`).
pub fn password_for(secrets: &std::collections::BTreeMap<String, Secret>, reference: &str, host: &str, host_from_core: bool) -> Result<String, String> {
    match secrets.get(reference) {
        None => Err(format!("credential {reference:?} not usable for host {host:?}")),
        Some(Secret::Plain(_)) if host_from_core && std::env::var_os("I3CM_BOUND_SECRETS_ONLY").is_some_and(|v| !v.is_empty() && v != "0") => {
            Err(format!("credential {reference:?} not usable for host {host:?}"))
        }
        Some(Secret::Plain(p)) => {
            static WARNED: std::sync::Mutex<Option<std::collections::HashSet<(String, String)>>> = std::sync::Mutex::new(None);
            let first = host_from_core && WARNED.lock().map(|mut w| w.get_or_insert_with(Default::default).insert((reference.to_string(), host.to_string()))).unwrap_or(true);
            if first {
                eprintln!("warning: credential {reference:?} is not bound to a host and goes to {host:?}, which the core names; bind it ({{\"password\", \"hosts\"}})");
            }
            Ok(p.clone())
        }
        Some(Secret::Bound { password, hosts }) if hosts.iter().any(|h| h.eq_ignore_ascii_case(host)) => Ok(password.clone()),
        Some(Secret::Bound { .. }) => Err(format!("credential {reference:?} not usable for host {host:?}")),
    }
}

/// One object handed out with its own lock.
#[derive(Debug, Clone, PartialEq)]
pub struct Granted {
    pub object: String,
    pub lock: String,
    pub expires_at: String,
}

/// A worker package as the core hands it out.
#[derive(Debug, Clone)]
pub struct WorkerPackage {
    pub bytes: Vec<u8>,
    pub signature: Option<String>,
    pub version: Option<String>,
}

/// One filter event: `{"seq", "kind", "id", "filter"}` (`id` is the object).
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub seq: String,
    pub object: String,
    /// `enter` or `leave`.
    pub kind: String,
}

/// An answer of the long poll: the events and the cursor to continue from.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Events {
    pub events: Vec<Event>,
    pub next: Option<String>,
}

#[derive(Clone)]
pub struct Client {
    base: String,
    token: String,
    agent: ureq::Agent,
    /// Pause before retry n is `backoff * 2^n`; tests set it to zero.
    pub backoff: Duration,
    pub part_size: u64,
    pub single_limit: u64,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The token never shows up in logs.
        f.debug_struct("Client").field("base", &self.base).finish_non_exhaustive()
    }
}

impl Client {
    pub fn new(base: &str, token: &str) -> Self {
        Client {
            base: base.trim_end_matches('/').to_string(),
            token: token.trim().to_string(),
            agent: ureq::AgentBuilder::new().timeout_connect(Duration::from_secs(10)).timeout_read(Duration::from_secs(600)).build(),
            backoff: Duration::from_secs(2),
            part_size: PART_SIZE,
            single_limit: SINGLE_LIMIT,
        }
    }

    /// Reads the token from a file that only its owner can read (mode 600 or
    /// stricter); never from argv.
    pub fn from_token_file(base: &str, path: &Path) -> std::io::Result<Self> {
        check_private(path)?;
        Ok(Client::new(base, &std::fs::read_to_string(path)?))
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    fn req(&self, method: &str, path: &str) -> ureq::Request {
        self.agent.request(method, &self.url(path)).set("Authorization", &format!("Bearer {}", self.token))
    }

    /// Pause before retry `attempt`: `backoff * 2^attempt`, or the server's
    /// `Retry-After` when that is longer (at most [`MAX_RETRY_AFTER`]).
    fn pause(&self, attempt: u32, retry_after: Option<Duration>) {
        let own = self.backoff * (1 << attempt);
        std::thread::sleep(retry_after.map(|r| r.min(MAX_RETRY_AFTER)).filter(|r| *r > own).unwrap_or(own));
    }

    /// Runs `send` up to [`RETRIES`] times while the trouble is infrastructure
    /// or `idempotency.in_progress`; anything else is final.
    fn with_retries(&self, mut send: impl FnMut() -> Result<ureq::Response, ureq::Error>) -> Result<Reply, Error> {
        let mut last = Error::Infra("no attempt".into());
        let mut hint = None;
        for attempt in 0..RETRIES {
            if attempt > 0 {
                self.pause(attempt, hint.take());
            }
            match send() {
                Ok(resp) => {
                    let status = resp.status();
                    let replay = resp.header("Idempotent-Replay").map(|v| v.eq_ignore_ascii_case("true")).unwrap_or(false);
                    let text = resp.into_string().map_err(|e| Error::Infra(format!("read answer: {e}")))?;
                    let body = if text.trim().is_empty() { Value::Null } else { serde_json::from_str(&text).unwrap_or(Value::String(text)) };
                    return Ok(Reply { status, body, replay });
                }
                Err(ureq::Error::Status(code, resp)) => {
                    hint = retry_after(&resp);
                    let e = classify(code, &resp.into_string().unwrap_or_default());
                    match &e {
                        _ if is_lasting(&e) => return Err(e),
                        Error::Infra(_) => last = e,
                        Error::Refused { error_id, .. } if error_id == "idempotency.in_progress" => last = e,
                        _ => return Err(e),
                    }
                }
                Err(e) => last = Error::Infra(e.to_string().chars().take(300).collect()),
            }
        }
        Err(last)
    }

    /// GET returning JSON.
    pub fn get(&self, path: &str) -> Result<Reply, Error> {
        self.with_retries(|| self.req("GET", path).call())
    }

    /// POST with a JSON body and an optional idempotency key.
    pub fn post(&self, path: &str, body: &Value, key: Option<&str>) -> Result<Reply, Error> {
        self.with_retries(|| {
            let mut r = self.req("POST", path);
            if let Some(k) = key {
                r = r.set("Idempotency-Key", k);
            }
            r.send_json(body.clone())
        })
    }

    pub fn delete(&self, path: &str) -> Result<Reply, Error> {
        self.with_retries(|| self.req("DELETE", path).call())
    }

    /// `POST /v1/modules/{module}/ops/{op}` with a key; `lock` goes as
    /// `I3cm-Lock` header (open question K-D1 to the core).
    pub fn module_op(&self, module: &str, op: &str, body: &Value, key: &str, lock: Option<(&str, bool)>) -> Result<Reply, Error> {
        let path = format!("/v1/modules/{module}/ops/{op}");
        self.with_retries(|| {
            let mut r = self.req("POST", &path).set("Idempotency-Key", key);
            if let Some((l, release)) = lock {
                r = r.set("I3cm-Lock", l);
                if release {
                    r = r.set("I3cm-Lock-Release", "true");
                }
            }
            r.send_json(body.clone())
        })
    }

    /// Uploads a file and returns the completed handle. `resume` is the id of
    /// an earlier, interrupted upload of the same file: only the parts the
    /// core lacks are sent. `key` is the idempotency key for open/single and
    /// complete (derived from the caller's facts, e.g. source and sha256).
    pub fn upload(&self, path: &Path, sha256: &str, key: &str, resume: Option<&str>, on_open: &mut dyn FnMut(&str)) -> Result<Uploaded, Error> {
        let size = std::fs::metadata(path).map_err(|e| Error::Infra(format!("{}: {e}", path.display())))?.len();
        if size <= self.single_limit && resume.is_none() {
            let bytes = std::fs::read(path).map_err(|e| Error::Infra(format!("{}: {e}", path.display())))?;
            let r = self.with_retries(|| self.req("POST", "/v1/uploads?single=1").set("Idempotency-Key", key).send_bytes(&bytes))?;
            return uploaded_of(&r.body, sha256, size);
        }
        let part = self.part_size.max(1);
        let parts = size.div_ceil(part).max(1);
        // Open, or look up what an earlier attempt already sent.
        let (id, have) = match resume {
            Some(id) => match self.get(&format!("/v1/uploads/{id}")) {
                Ok(r) => match r.body.get("state").and_then(|s| s.as_str()) {
                    Some("complete") => return uploaded_of(&r.body, sha256, size),
                    Some("open") => (id.to_string(), parts_of(&r.body)),
                    _ => self.open_upload(sha256, key, on_open)?,
                },
                Err(Error::Refused { .. }) => self.open_upload(sha256, key, on_open)?,
                Err(e) => return Err(e),
            },
            None => self.open_upload(sha256, key, on_open)?,
        };
        let mut f = std::fs::File::open(path).map_err(|e| Error::Infra(e.to_string()))?;
        let mut buf = Vec::with_capacity(part as usize);
        for n in 1..=parts {
            if have.contains(&n) {
                continue;
            }
            buf.clear();
            f.seek(SeekFrom::Start((n - 1) * part)).map_err(|e| Error::Infra(e.to_string()))?;
            (&mut f).take(part).read_to_end(&mut buf).map_err(|e| Error::Infra(e.to_string()))?;
            let p = format!("/v1/uploads/{id}/parts/{n}");
            self.with_retries(|| self.req("PUT", &p).send_bytes(&buf))?;
        }
        let r = self.post(&format!("/v1/uploads/{id}/complete"), &json!({"parts": parts, "sha256": sha256}), Some(&format!("{key}-complete")))?;
        uploaded_of(&r.body, sha256, size)
    }

    fn open_upload(&self, sha256: &str, key: &str, on_open: &mut dyn FnMut(&str)) -> Result<(String, Vec<u64>), Error> {
        let r = self.post("/v1/uploads", &json!({"sha256": sha256}), Some(key))?;
        let id = r.body.get("id").and_then(|x| x.as_str()).ok_or_else(|| Error::Infra("upload: no id in answer".into()))?.to_string();
        on_open(&id);
        Ok((id, Vec::new()))
    }

    /// Streams the content of an object into `out`; returns the bytes written.
    pub fn download(&self, object: &str, out: &mut dyn Write) -> Result<u64, Error> {
        self.download_path(&format!("/v1/objects/{object}/content"), out)
    }

    /// A text of an object (`GET /v1/objects/{id}/texts/{type}`) as it is stored.
    pub fn download_text(&self, object: &str, text_type: &str, out: &mut dyn Write) -> Result<u64, Error> {
        self.download_path(&format!("/v1/objects/{object}/texts/{text_type}"), out)
    }

    fn download_path(&self, path: &str, out: &mut dyn Write) -> Result<u64, Error> {
        let object = path;
        let mut hint = None;
        for attempt in 0..RETRIES {
            if attempt > 0 {
                self.pause(attempt, hint.take());
            }
            match self.req("GET", path).call() {
                Ok(resp) => {
                    return std::io::copy(&mut resp.into_reader(), out).map_err(|e| Error::Infra(format!("download: {e}")));
                }
                Err(ureq::Error::Status(code, resp)) => {
                    hint = retry_after(&resp);
                    let e = classify(code, &resp.into_string().unwrap_or_default());
                    if !matches!(e, Error::Infra(_)) || is_lasting(&e) {
                        return Err(e);
                    }
                }
                Err(_) => {}
            }
        }
        Err(Error::Infra(format!("download {object}: no answer")))
    }

    /// The drone's own entry (`GET /v1/drones/me`): configuration
    /// (`config.filters`, `config.worker`, …), state, errors, queue.
    pub fn drone_me(&self) -> Result<Value, Error> {
        self.get("/v1/drones/me").map(|r| r.body)
    }

    /// A worker package (`GET /v1/workers/{name}/package`): the bytes, the
    /// signature (`I3cm-Signature`, hex) and the version, as the core has them.
    /// The caller verifies the signature.
    pub fn worker_package(&self, name: &str) -> Result<WorkerPackage, Error> {
        let path = format!("/v1/workers/{name}/package");
        let mut hint = None;
        for attempt in 0..RETRIES {
            if attempt > 0 {
                self.pause(attempt, hint.take());
            }
            match self.req("GET", &path).call() {
                Ok(resp) => {
                    let signature = resp.header("I3cm-Signature").map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
                    let version = resp.header("I3cm-Worker-Version").map(String::from);
                    let mut bytes = Vec::new();
                    resp.into_reader().take(64 << 20).read_to_end(&mut bytes).map_err(|e| Error::Infra(format!("worker package: {e}")))?;
                    return Ok(WorkerPackage { bytes, signature, version });
                }
                Err(ureq::Error::Status(code, resp)) => {
                    hint = retry_after(&resp);
                    let e = classify(code, &resp.into_string().unwrap_or_default());
                    if !matches!(e, Error::Infra(_)) || is_lasting(&e) {
                        return Err(e);
                    }
                }
                Err(_) => {}
            }
        }
        Err(Error::Infra(format!("worker package {name}: no answer")))
    }

    /// `POST /v1/locks {"filter", "limit": 1, "mode": "write", "ttl"}`, up to
    /// `limit` times: one lock per object, so that releasing one object when
    /// its result is written (`I3cm-Lock-Release`) leaves the others held.
    /// Stops early when the filter has nothing more to give.
    pub fn lock_by_filter(&self, filter: &str, limit: u32, ttl_s: u32) -> Result<Vec<Granted>, Error> {
        let mut out = Vec::new();
        for _ in 0..limit.max(1) {
            let r = match self.post("/v1/locks", &json!({"filter": filter, "limit": 1, "mode": "write", "ttl": ttl_s}), None) {
                Ok(r) => r,
                Err(e) if out.is_empty() => return Err(e),
                Err(_) => break,
            };
            let got = granted_of(&r.body);
            // Nothing free (or, defensively, an object granted twice): done.
            if got.is_empty() || got.iter().any(|g| out.iter().any(|o: &Granted| o.object == g.object)) {
                break;
            }
            out.extend(got);
        }
        Ok(out)
    }

    /// `POST /v1/locks {"objects": [id], "mode": "write", "ttl"}`: one named
    /// object (all or nothing; `lock.held` if someone else holds it).
    pub fn lock_object(&self, object: &str, ttl_s: u32) -> Result<Vec<Granted>, Error> {
        let r = self.post("/v1/locks", &json!({"objects": [object], "mode": "write", "ttl": ttl_s}), None)?;
        Ok(granted_of(&r.body))
    }

    pub fn refresh_lock(&self, lock: &str, ttl_s: u32) -> Result<(), Error> {
        self.post(&format!("/v1/locks/{lock}/refresh"), &json!({"ttl": ttl_s}), None).map(|_| ())
    }

    /// Frees a lock without writing (`DELETE /v1/locks/{id}`), e.g. when the
    /// work failed on infrastructure.
    pub fn release_lock(&self, lock: &str) -> Result<(), Error> {
        self.delete(&format!("/v1/locks/{lock}")).map(|_| ())
    }

    /// Deletes an own completed upload that was never assigned
    /// (`DELETE /v1/uploads/{id}`, core 0.11.1 and later), so it no longer
    /// counts against the open uploads. An assigned one is `upload.consumed`.
    pub fn delete_upload(&self, id: &str) -> Result<(), Error> {
        self.delete(&format!("/v1/uploads/{id}")).map(|_| ())
    }

    /// Long poll for events of a named filter:
    /// `GET /v1/filters/{ns:name}/events?after=<seq>&wait=<s>` (wait at most 60).
    /// Without `after` the answer starts at the current end (no events, only
    /// `next`). An old cursor is refused with `events.gone`: start again
    /// without `after` and read the filter.
    pub fn wait_events(&self, filter: &str, after: Option<&str>, wait_s: u32) -> Result<Events, Error> {
        let name = filter.trim_start_matches('@');
        let wait_s = wait_s.min(60);
        let mut path = format!("/v1/filters/{name}/events?wait={wait_s}");
        if let Some(a) = after {
            path.push_str(&format!("&after={a}"));
        }
        let r = self.req("GET", &path).timeout(Duration::from_secs(wait_s as u64 + 30));
        match r.call() {
            Ok(resp) => Ok(events_of(&resp.into_json().unwrap_or(Value::Null))),
            Err(ureq::Error::Status(code, resp)) => Err(classify(code, &resp.into_string().unwrap_or_default())),
            Err(e) => Err(Error::Infra(e.to_string())),
        }
    }
}

fn uploaded_of(body: &Value, sha256: &str, size: u64) -> Result<Uploaded, Error> {
    let id = body.get("id").and_then(|x| x.as_str()).ok_or_else(|| Error::Infra("upload: no id in answer".into()))?;
    let got = body.get("sha256").and_then(|x| x.as_str()).unwrap_or(sha256);
    if !sha256.is_empty() && got != sha256 {
        return Err(Error::Refused {
            status: 200,
            error_id: "upload.checksum_mismatch".into(),
            description: format!("core has {got}, file has {sha256}"),
            params: Value::Null,
            hint: String::new(),
        });
    }
    Ok(Uploaded { id: id.to_string(), sha256: got.to_string(), size: body.get("size").and_then(|x| x.as_u64()).unwrap_or(size) })
}

fn parts_of(body: &Value) -> Vec<u64> {
    body.get("parts")
        .and_then(|p| p.as_array())
        .map(|a| a.iter().filter_map(|p| p.get("part").and_then(|n| n.as_u64())).collect())
        .unwrap_or_default()
}

/// Reads a lock grant: `{"lock", "mode", "objects": ["<id>", ...], "expires"}`
/// (an empty `lock` means nothing was free). Object entries may also be
/// `{"id"|"object", "lock"?}`, and a bare list of such entries is accepted.
fn granted_of(body: &Value) -> Vec<Granted> {
    let s = |v: &Value, ks: &[&str]| ks.iter().find_map(|k| v.get(*k).and_then(|x| x.as_str())).filter(|x| !x.is_empty()).map(String::from);
    let lock = s(body, &["lock", "lockId"]);
    let expires = s(body, &["expires", "expiresAt"]).unwrap_or_default();
    let list = body.as_array().or_else(|| ["objects", "items", "locks"].iter().find_map(|k| body.get(*k).and_then(|v| v.as_array()))).cloned().unwrap_or_default();
    list.iter()
        .filter_map(|g| {
            let (object, own_lock, own_exp) = match g.as_str() {
                Some(id) => (id.to_string(), None, None),
                None => (s(g, &["object", "objectId", "id"])?, s(g, &["lock", "lockId"]), s(g, &["expires", "expiresAt"])),
            };
            Some(Granted { object, lock: own_lock.or_else(|| lock.clone())?, expires_at: own_exp.unwrap_or_else(|| expires.clone()) })
        })
        .collect()
}

fn events_of(body: &Value) -> Events {
    // `seq` and `next` are numbers; kept as text, they go back into the URL as they came.
    let text = |v: Option<&Value>| v.and_then(|x| x.as_str().map(String::from).or_else(|| x.as_u64().map(|n| n.to_string())));
    let list = body.get("events").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let events = list
        .iter()
        .filter_map(|e| Some(Event { seq: text(e.get("seq")).unwrap_or_default(), object: text(e.get("id"))?, kind: text(e.get("kind")).unwrap_or_default() }))
        .collect();
    Events { events, next: text(body.get("next")) }
}

#[cfg(test)]
mod tests {
    use super::mock::Mock;
    use super::*;

    fn client(m: &Mock) -> Client {
        let mut c = Client::new(&m.base(), "t0ken");
        c.backoff = Duration::ZERO;
        c
    }

    #[test]
    fn classify_follows_error_id_first() {
        assert!(matches!(classify(400, r#"{"error_id":"mail.duplicate","params":{"existing":"m1"}}"#), Error::Refused { error_id, .. } if error_id == "mail.duplicate"));
        assert!(matches!(classify(409, r#"{"error":{"error_id":"lock.held"}}"#), Error::Refused { error_id, .. } if error_id == "lock.held"));
        assert!(matches!(classify(503, r#"{"error_id":"server.busy"}"#), Error::Infra(_)));
        assert!(matches!(classify(409, r#"{"error_id":"order.retry"}"#), Error::Infra(_)));
        assert!(matches!(classify(409, r#"{"error_id":"tenant.busy"}"#), Error::Infra(_)));
        assert!(matches!(classify(502, "bad gateway"), Error::Infra(_)));
        assert!(matches!(classify(503, r#"{"error_id":"tenant.syncing"}"#), Error::Infra(_)));
        assert!(matches!(classify(409, r#"{"error_id":"upload.too_many_open","params":{"limit":"100"}}"#), Error::Infra(_)));
        assert!(matches!(classify(409, r#"{"error_id":"upload.staging_full"}"#), Error::Infra(_)));
        for (st, b) in [(401, r#"{"error_id":"auth.invalid_token"}"#), (400, r#"{"error_id":"module.inactive"}"#), (400, r#"{"error_id":"mail.kernel_too_old"}"#)] {
            assert!(stops_all(&classify(st, b)) && !is_denied(&classify(st, b)), "{st} {b}");
        }
        for (st, b) in [(404, r#"{"error_id":"rights.denied"}"#), (403, "")] {
            assert!(!stops_all(&classify(st, b)) && is_denied(&classify(st, b)), "{st} {b}");
        }
        assert!(!stops_all(&classify(503, "")) && !is_denied(&classify(503, "")));
        assert!(matches!(classify(401, r#"{"error_id":"auth.invalid_token"}"#), Error::Auth { status: 401, .. }));
        let e = classify(400, r#"{"error_id":"dms.duplicate","params":{"hint":"nothing to do"}}"#);
        assert_eq!(e.error_id(), "dms.duplicate");
        assert!(e.to_string().contains("nothing to do"));
    }

    #[test]
    fn a_syncing_tenant_is_waited_for_as_it_asks() {
        let m = Mock::start();
        let c = client(&m);
        m.answer("GET /v1/drones/me", 503, r#"{"error_id":"tenant.syncing","description":"catalog sync"}"#, false);
        let t = std::time::Instant::now();
        assert!(matches!(c.drone_me(), Err(Error::Infra(_))), "not a failure of anything");
        assert!(t.elapsed() >= Duration::from_secs(2), "Retry-After wins over a shorter own pause");
        assert_eq!(m.log().iter().filter(|l| l.starts_with("GET /v1/drones/me")).count(), RETRIES as usize);
    }

    #[test]
    fn upload_limits_are_not_repeated_by_the_request() {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "t0ken");
        c.backoff = Duration::from_secs(5);
        m.answer("GET /v1/drones/me", 409, r#"{"error_id":"upload.too_many_open","params":{"limit":"100"}}"#, false);
        let t = std::time::Instant::now();
        let e = c.drone_me().unwrap_err();
        assert!(is_lasting(&e), "{e}");
        assert!(t.elapsed() < Duration::from_secs(2), "returned at once");
        assert_eq!(m.log().iter().filter(|l| l.starts_with("GET /v1/drones/me")).count(), 1);
        assert!(!is_lasting(&classify(503, r#"{"error_id":"tenant.syncing"}"#)));
    }

    #[test]
    fn denials_count_distinct_items_until_a_success() {
        let d = Denials::default();
        for _ in 0..50 {
            assert!(!d.denied("same"), "one item never stops by itself");
        }
        for i in 1..MAX_DENIED_IN_A_ROW - 1 {
            assert!(!d.denied(&format!("o{i}")));
        }
        assert!(d.denied("last"));
        d.ok();
        assert!(!d.denied("again"));
    }

    #[test]
    fn account_level_refusals_stop() {
        assert!(matches!(classify(404, r#"{"error_id":"rights.denied"}"#), Error::Auth { status: 404, .. }));
        assert!(matches!(classify(400, r#"{"error_id":"module.inactive"}"#), Error::Auth { .. }));
        assert!(matches!(classify(404, r#"{"error_id":"object.not_found"}"#), Error::Refused { .. }));
    }

    #[test]
    fn private_files_and_flock() {
        use std::os::unix::fs::PermissionsExt;
        let d = std::env::temp_dir().join(format!("cc-priv-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let f = d.join("token");
        std::fs::write(&f, "t").unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Client::from_token_file("http://x", &f).is_err());
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(Client::from_token_file("http://x", &f).is_ok());
        let st = d.join("state.json");
        write_private(&st, b"{}").unwrap();
        assert_eq!(std::fs::metadata(&st).unwrap().permissions().mode() & 0o777, 0o600);
        let l = StateLock::take(&st).unwrap();
        assert!(StateLock::take(&st).is_err(), "second taker refused");
        drop(l);
        // A lock file left behind by a dead process does not block.
        assert!(StateLock::take(&st).is_ok());
    }

    #[test]
    fn a_bound_password_goes_only_to_its_hosts() {
        let s: std::collections::BTreeMap<String, Secret> = serde_json::from_str(r#"{"a": "pa", "b": {"password": "pb", "hosts": ["imap.example.org"]}}"#).unwrap();
        assert_eq!(password_for(&s, "a", "anywhere", true).unwrap(), "pa");
        assert_eq!(password_for(&s, "b", "IMAP.example.org", true).unwrap(), "pb");
        let e = password_for(&s, "b", "evil.example", true).unwrap_err();
        assert!(!e.contains("pb"), "{e}");
        // the same words for missing and not bound
        assert_eq!(password_for(&s, "c", "evil.example", true).unwrap_err(), e.replace("\"b\"", "\"c\""));
        assert!(!format!("{:?}", s).contains("pa") && !format!("{:?}", s).contains("pb"));
    }

    #[test]
    fn keys_are_stable_and_distinct() {
        let a = idempotency_key(&["i3cm-scan", "src", "abc"]);
        assert_eq!(a.len(), 32);
        assert_eq!(a, idempotency_key(&["i3cm-scan", "src", "abc"]));
        assert_ne!(a, idempotency_key(&["i3cm-scan", "srcabc", ""]));
    }

    #[test]
    fn token_stays_out_of_debug() {
        assert!(!format!("{:?}", Client::new("http://x", "secret-token")).contains("secret"));
    }

    #[test]
    fn small_file_goes_in_one_request() {
        let m = Mock::start();
        let dir = std::env::temp_dir().join(format!("cc-small-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("a.pdf");
        std::fs::write(&f, b"%PDF-1.4 small").unwrap();
        let sha = sha256_file(&f).unwrap();
        let u = client(&m).upload(&f, &sha, "k1", None, &mut |_| {}).unwrap();
        assert_eq!((u.sha256.as_str(), u.size), (sha.as_str(), 14));
        let log = m.log();
        assert_eq!(log.iter().filter(|r| r.starts_with("POST /v1/uploads?single=1")).count(), 1);
        assert!(log[0].contains("idem=k1"));
        assert!(log[0].contains("auth=Bearer t0ken"));
    }

    #[test]
    fn large_file_resumes_with_missing_parts_only() {
        let m = Mock::start();
        let dir = std::env::temp_dir().join(format!("cc-large-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("big.bin");
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&f, &data).unwrap();
        let sha = sha256_file(&f).unwrap();
        let mut c = client(&m);
        c.single_limit = 1000;
        c.part_size = 3000; // 4 parts
        // First attempt dies after part 2.
        m.fail_put_after(2);
        let mut opened = String::new();
        let e = c.upload(&f, &sha, "k2", None, &mut |id| opened = id.to_string()).unwrap_err();
        assert!(matches!(e, Error::Infra(_)), "{e:?}");
        assert!(!opened.is_empty());
        m.fail_put_after(u32::MAX);
        let u = c.upload(&f, &sha, "k2", Some(&opened), &mut |_| panic!("must not reopen")).unwrap();
        assert_eq!((u.id.as_str(), u.size), (opened.as_str(), 10_000));
        let puts: Vec<String> = m.log().into_iter().filter(|r| r.starts_with("PUT")).collect();
        // parts 1, 2 once; part 3 failed RETRIES times; then 3 and 4 once more.
        assert_eq!(puts.iter().filter(|r| r.contains("/parts/1 ")).count(), 1);
        assert_eq!(puts.iter().filter(|r| r.contains("/parts/2 ")).count(), 1);
        assert_eq!(puts.iter().filter(|r| r.contains("/parts/4 ")).count(), 1);
        assert_eq!(m.assembled(&opened), data);
    }

    #[test]
    fn replay_is_success_and_refusal_is_final() {
        let m = Mock::start();
        let c = client(&m);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"d1"}"#, true);
        let r = c.module_op("dms", "import", &json!({"upload": "u"}), "k", None).unwrap();
        assert!(r.replay);
        assert_eq!(r.body["id"], "d1");
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.duplicate","description":"x"}"#, false);
        let e = c.module_op("dms", "import", &json!({}), "k", None).unwrap_err();
        assert_eq!(e.error_id(), "dms.duplicate");
        // A refusal is not retried.
        assert_eq!(m.log().iter().filter(|r| r.starts_with("POST /v1/modules/dms/ops/import")).count(), 2);
    }

    #[test]
    fn infra_is_retried_then_given_up() {
        let m = Mock::start();
        let c = client(&m);
        m.answer("POST /v1/modules/mail/ops/import", 503, r#"{"error_id":"server.busy"}"#, false);
        let e = c.module_op("mail", "import", &json!({}), "k", None).unwrap_err();
        assert!(matches!(e, Error::Infra(_)));
        assert_eq!(m.log().len(), RETRIES as usize);
    }

    #[test]
    fn lock_header_and_grants() {
        let m = Mock::start();
        let c = client(&m);
        m.answer("POST /v1/locks", 200, r#"{"lock":"lk_1","mode":"write","objects":["o1"],"expires":"t"}"#, false);
        let g = c.lock_by_filter("@dms:needsMdOcr", 3, 600).unwrap();
        assert_eq!(g.len(), 1, "an object granted again ends the round");
        assert_eq!((g[0].object.as_str(), g[0].lock.as_str(), g[0].expires_at.as_str()), ("o1", "lk_1", "t"));
        let body: Value = serde_json::from_slice(&m.bodies("POST /v1/locks")[0]).unwrap();
        assert_eq!(body["limit"], 1, "one lock per object");
        m.answer("POST /v1/locks", 200, r#"{"lock":"","mode":"write","objects":[],"expires":"t"}"#, false);
        assert!(c.lock_by_filter("@dms:needsMdOcr", 3, 600).unwrap().is_empty());
        c.release_lock("lk_1").ok();
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk_1")));
        m.answer("POST /v1/modules/dms/ops/render", 200, r#"{"id":"o1","tries":1}"#, false);
        c.module_op("dms", "render", &json!({}), "k", Some(("lck_1", true))).unwrap();
        let last = m.log().pop().unwrap();
        assert!(last.contains("lock=lck_1") && last.contains("release=true"), "{last}");
    }

    #[test]
    fn events_long_poll() {
        let m = Mock::start();
        let c = client(&m);
        m.answer("GET /v1/filters/dms:needsMdOcr/events", 200, r#"{"events":[{"seq":41,"kind":"enter","id":"o1","filter":"dms:needsMdOcr"}],"next":42}"#, false);
        let e = c.wait_events("@dms:needsMdOcr", Some("40"), 90).unwrap();
        assert_eq!(e.next.as_deref(), Some("42"));
        assert_eq!((e.events[0].seq.as_str(), e.events[0].object.as_str(), e.events[0].kind.as_str()), ("41", "o1", "enter"));
        let last = m.log().pop().unwrap();
        assert!(last.contains("wait=60") && last.contains("after=40"), "{last}");
        m.answer("GET /v1/filters/dms:needsMdOcr/events", 400, r#"{"error_id":"events.gone"}"#, false);
        assert_eq!(c.wait_events("@dms:needsMdOcr", Some("1"), 5).unwrap_err().error_id(), "events.gone");
    }

    #[test]
    fn drone_me_and_worker_package() {
        let m = Mock::start();
        let c = client(&m);
        m.answer("GET /v1/drones/me", 200, r#"{"name":"ocr-1","config":{"filters":["dms:needsMdOcr"],"worker":"ocrmypdf"}}"#, false);
        assert_eq!(c.drone_me().unwrap()["config"]["filters"][0], "dms:needsMdOcr");
        m.answer("GET /v1/workers/mdplain/package", 200, "PKGBYTES", false);
        let p = c.worker_package("mdplain").unwrap();
        assert_eq!((p.bytes.as_slice(), p.signature.as_deref()), (b"PKGBYTES".as_slice(), None));
        m.answer("GET /v1/workers/nope/package", 404, r#"{"error_id":"worker.not_found"}"#, false);
        assert_eq!(c.worker_package("nope").unwrap_err().error_id(), "worker.not_found");
        m.answer("GET /v1/drones/me", 404, r#"{"error_id":"drone.not_a_drone"}"#, false);
        assert_eq!(c.drone_me().unwrap_err().error_id(), "drone.not_a_drone");
    }
}
