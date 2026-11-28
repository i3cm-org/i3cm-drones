//! i3cm-imap: an IMAP importer drone, first version.
//!
//! Opens one folder of one mailbox **read-only** (EXAMINE, BODY.PEEK: no
//! flags are set, nothing is moved or deleted), and hands every message to
//! the operation `mail:import` of an i3cm instance. It remembers per
//! folder the UIDVALIDITY and every UID it handled, so a second run (after
//! an abort as well) skips what is done.
//!
//! The password is read from a secrets file by reference and never printed.
//!
//! usage: i3cm-imap --mailboxes FILE --secrets FILE --mailbox NAME [--folder INBOX]
//!                  --server URL --token-file FILE --room ROOM_ID
//!                  --state FILE [--max N] [--batch 20] [--max-bytes BYTES] [--dry-run]

use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// mail 0.2 refuses originals above 25 MiB.
const MAIL_MAX_BYTES: u64 = 25 << 20;
const HTTP_RETRIES: u32 = 3;

#[derive(Deserialize)]
struct MailboxDef {
    name: String,
    server: String,
    port: u16,
    account: String,
    #[serde(rename = "secretRef")]
    secret_ref: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Imported,
    Duplicate,
    Skipped,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    status: Status,
    #[serde(default)]
    mail: Option<String>,
    #[serde(default)]
    attachments: usize,
    bytes: u64,
    ms: u64,
    #[serde(default)]
    note: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    mailbox: String,
    folder: String,
    uid_validity: u32,
    done: BTreeMap<u32, Entry>,
}

impl State {
    fn load(path: &Path) -> State {
        std::fs::read(path).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
    }

    fn save(&self, path: &Path) -> std::io::Result<()> {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(tmp, path)
    }
}

/// One importer per mailbox folder (mail §4.6 no. 5: check and write are not
/// atomic). A lock file next to the state file holds the owner's pid; a lock
/// whose process is gone is taken over.
struct StateLock(PathBuf);

impl StateLock {
    fn take(state: &Path) -> Result<StateLock, String> {
        let p = state.with_extension("lock");
        for _ in 0..2 {
            match std::fs::OpenOptions::new().write(true).create_new(true).open(&p) {
                Ok(mut f) => {
                    use std::io::Write;
                    let _ = write!(f, "{}", std::process::id());
                    return Ok(StateLock(p));
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let pid: u32 = std::fs::read_to_string(&p).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
                    if pid != 0 && Path::new(&format!("/proc/{pid}")).exists() {
                        return Err(format!("another importer (pid {pid}) works on this state file"));
                    }
                    let _ = std::fs::remove_file(&p);
                }
                Err(e) => return Err(format!("lock {}: {e}", p.display())),
            }
        }
        Err("cannot take the lock".into())
    }
}

impl Drop for StateLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct Args {
    mailboxes: PathBuf,
    secrets: PathBuf,
    mailbox: String,
    folder: String,
    server: String,
    token_file: PathBuf,
    room: String,
    state: PathBuf,
    max: usize,
    batch: usize,
    max_bytes: u64,
    dry_run: bool,
}

fn die(msg: &str) -> ! {
    eprintln!("i3cm-imap: {msg}");
    std::process::exit(2)
}

fn parse_args() -> Args {
    let mut a = Args {
        mailboxes: PathBuf::new(),
        secrets: PathBuf::new(),
        mailbox: String::new(),
        folder: "INBOX".into(),
        server: String::new(),
        token_file: PathBuf::new(),
        room: String::new(),
        state: PathBuf::new(),
        max: usize::MAX,
        batch: 20,
        max_bytes: u64::MAX,
        dry_run: false,
    };
    let v: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).cloned().unwrap_or_default();
        let mut step = 2;
        match v[i].as_str() {
            "--mailboxes" => a.mailboxes = val.into(),
            "--secrets" => a.secrets = val.into(),
            "--mailbox" => a.mailbox = val,
            "--folder" => a.folder = val,
            "--server" => a.server = val.trim_end_matches('/').into(),
            "--token-file" => a.token_file = val.into(),
            "--room" => a.room = val,
            "--state" => a.state = val.into(),
            "--max" => a.max = val.parse().unwrap_or_else(|_| die("--max N")),
            "--batch" => a.batch = val.parse().unwrap_or_else(|_| die("--batch N")),
            "--max-bytes" => a.max_bytes = val.parse().unwrap_or_else(|_| die("--max-bytes N")),
            "--dry-run" => {
                a.dry_run = true;
                step = 1;
            }
            o => die(&format!("unknown argument {o}")),
        }
        i += step;
    }
    if a.mailbox.is_empty() || a.state.as_os_str().is_empty() {
        die("--mailbox and --state are required");
    }
    if !a.dry_run && (a.server.is_empty() || a.room.is_empty() || a.token_file.as_os_str().is_empty()) {
        die("--server, --room and --token-file are required unless --dry-run");
    }
    a
}

/// Stable key per message: retries after a network break never import twice.
fn idempotency_key(mailbox: &str, folder: &str, uid_validity: u32, uid: u32) -> String {
    let h = Sha256::digest(format!("i3cm-imap\0{mailbox}\0{folder}\0{uid_validity}\0{uid}"));
    h.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

/// UIDs not yet handled (failed ones are tried again), ascending, at most `max`.
fn pending(all: &[u32], done: &BTreeMap<u32, Entry>, max: usize) -> Vec<u32> {
    all.iter()
        .copied()
        .filter(|u| done.get(u).map(|e| e.status == Status::Failed).unwrap_or(true))
        .take(max)
        .collect()
}

/// `error_id` and the error object of a refusal, flat or under `error`.
fn error_of(body: &str) -> Option<(String, serde_json::Value)> {
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    let err = v.get("error").filter(|e| e.is_object()).cloned().unwrap_or(v);
    let id = err.get("error_id")?.as_str()?.to_string();
    Some((id, err))
}

/// The existing mail's id if the answer is `mail.duplicate` (whatever the
/// HTTP status: the core sends module errors as 400 today).
fn duplicate_of(body: &str) -> Option<String> {
    let (id, err) = error_of(body)?;
    (id == "mail.duplicate").then(|| err.pointer("/params/existing").and_then(|e| e.as_str()).unwrap_or("").to_string())
}

/// After this many messages failing with the same error in a row the cause
/// is not the message (module inactive, wrong room): stop.
const SAME_FAILURE_STOP: u32 = 5;

/// What identifies a failure for the streak: the `error_id` if the note
/// carries one, else the HTTP status part.
fn failure_id(note: &str) -> String {
    let body = note.splitn(2, ": ").nth(1).unwrap_or("");
    error_of(body).map(|(id, _)| id).unwrap_or_else(|| note.split(':').next().unwrap_or("").to_string())
}

/// Refusals that are final for this message: book as skipped, never retry.
fn is_final_refusal(body: &str) -> Option<String> {
    let (id, _) = error_of(body)?;
    matches!(id.as_str(), "mail.too_many_parts" | "mail.too_large").then_some(id)
}

enum Import {
    Done(Entry),
    /// Network or server trouble: stop the run, nothing recorded.
    Infra(String),
    /// Refused for reasons that hold for every message (token, rights).
    Stop(String),
}

fn import(agent: &ureq::Agent, a: &Args, token: &str, raw: &[u8], received: Option<String>, key: &str) -> Import {
    let t0 = Instant::now();
    let mut body = serde_json::json!({
        "room": a.room,
        "base64": base64::engine::general_purpose::STANDARD.encode(raw),
    });
    if let Some(r) = received {
        body["receivedAt"] = serde_json::Value::String(r);
    }
    let url = format!("{}/v1/modules/mail/ops/import", a.server);
    let mut last = String::new();
    for attempt in 0..HTTP_RETRIES {
        if attempt > 0 {
            std::thread::sleep(Duration::from_secs(2 << attempt));
        }
        let r = agent
            .post(&url)
            .set("Authorization", &format!("Bearer {token}"))
            .set("Idempotency-Key", key)
            .timeout(Duration::from_secs(300))
            .send_json(&body);
        let ms = t0.elapsed().as_millis() as u64;
        match r {
            Ok(resp) => {
                let v: serde_json::Value = resp.into_json().unwrap_or_default();
                let res = v.get("result").unwrap_or(&v);
                let dup = res.get("duplicate").and_then(|d| d.as_bool()).unwrap_or(false);
                return Import::Done(Entry {
                    status: if dup { Status::Duplicate } else { Status::Imported },
                    mail: res.get("mail").and_then(|m| m.as_str()).map(String::from),
                    attachments: res.get("attachments").and_then(|x| x.as_array()).map(|x| x.len()).unwrap_or(0),
                    bytes: raw.len() as u64,
                    ms,
                    note: String::new(),
                });
            }
            Err(ureq::Error::Status(code, resp)) if code == 401 || code == 403 => {
                // Token or rights: the same for every message; stop instead of
                // booking the whole mailbox as failed.
                let text: String = resp.into_string().unwrap_or_default().chars().take(300).collect();
                return Import::Stop(format!("HTTP {code}: {text}"));
            }
            Err(ureq::Error::Status(code, resp)) if (400..500).contains(&code) && code != 408 && code != 429 => {
                let full = resp.into_string().unwrap_or_default();
                // mail 0.3: a duplicate in the same mailbox is 409 `mail.duplicate`
                // with `params.existing`; for the importer that means "already there".
                if let Some(existing) = duplicate_of(&full) {
                    return Import::Done(Entry {
                        status: Status::Duplicate,
                        mail: Some(existing),
                        attachments: 0,
                        bytes: raw.len() as u64,
                        ms,
                        note: "mail.duplicate".into(),
                    });
                }
                if let Some(id) = is_final_refusal(&full) {
                    return Import::Done(Entry {
                        status: Status::Skipped,
                        mail: None,
                        attachments: 0,
                        bytes: raw.len() as u64,
                        ms,
                        note: id,
                    });
                }
                let text: String = full.chars().take(400).collect();
                return Import::Done(Entry {
                    status: Status::Failed,
                    mail: None,
                    attachments: 0,
                    bytes: raw.len() as u64,
                    ms,
                    note: format!("HTTP {code}: {text}"),
                });
            }
            Err(e) => last = e.to_string().chars().take(300).collect(),
        }
    }
    Import::Infra(last)
}

fn main() {
    let a = parse_args();
    let defs: Vec<MailboxDef> = serde_json::from_slice(&std::fs::read(&a.mailboxes).unwrap_or_else(|e| die(&format!("mailboxes: {e}"))))
        .unwrap_or_else(|e| die(&format!("mailboxes: {e}")));
    let def = defs.into_iter().find(|d| d.name == a.mailbox).unwrap_or_else(|| die("mailbox not found"));
    let secrets: BTreeMap<String, String> = serde_json::from_slice(&std::fs::read(&a.secrets).unwrap_or_else(|_| die("secrets unreadable")))
        .unwrap_or_else(|_| die("secrets malformed"));
    let password = secrets.get(&def.secret_ref).cloned().unwrap_or_else(|| die("secretRef not found"));
    drop(secrets);
    let token = if a.dry_run {
        String::new()
    } else {
        std::fs::read_to_string(&a.token_file).unwrap_or_else(|_| die("token file unreadable")).trim().to_string()
    };

    let _lock = StateLock::take(&a.state).unwrap_or_else(|e| die(&e));
    let mut state = State::load(&a.state);
    let client = imap::ClientBuilder::new(def.server.as_str(), def.port)
        .tls_kind(imap::TlsKind::Rust)
        .connect()
        .unwrap_or_else(|e| die(&format!("connect {}: {e}", def.server)));
    let mut session = client.login(&def.account, &password).map_err(|(e, _)| e).unwrap_or_else(|e| die(&format!("login: {e}")));
    drop(password);
    let mb = session.examine(&a.folder).unwrap_or_else(|e| die(&format!("examine {}: {e}", a.folder)));
    let uv = mb.uid_validity.unwrap_or(0);
    if state.uid_validity != 0 && (state.uid_validity != uv || state.mailbox != def.name || state.folder != a.folder) {
        die("state file belongs to another folder or UIDVALIDITY changed; use a new state file");
    }
    state.mailbox = def.name.clone();
    state.folder = a.folder.clone();
    state.uid_validity = uv;

    let mut all: Vec<u32> = session.uid_search("ALL").unwrap_or_else(|e| die(&format!("search: {e}"))).into_iter().collect();
    all.sort_unstable();
    let todo = pending(&all, &state.done, a.max);
    eprintln!(
        "i3cm-imap: {} / {}: {} messages, {} handled before, {} to do now{}",
        def.name,
        a.folder,
        all.len(),
        state.done.len(),
        todo.len(),
        if a.dry_run { " (dry run)" } else { "" }
    );

    let agent = ureq::AgentBuilder::new().timeout_connect(Duration::from_secs(10)).build();
    let started = Instant::now();
    let (mut n, mut bytes_total) = (0u64, 0u64);
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    let (mut last_failure, mut streak, mut stopped): (Option<String>, u32, bool) = (None, 0, false);
    'outer: for chunk in todo.chunks(a.batch.max(1)) {
        let set: Vec<String> = chunk.iter().map(|u| u.to_string()).collect();
        let fetched = match session.uid_fetch(set.join(","), "(UID RFC822.SIZE INTERNALDATE BODY.PEEK[])") {
            Ok(f) => f,
            Err(e) => {
                eprintln!("i3cm-imap: fetch failed ({e}); stopping, state is saved");
                break;
            }
        };
        let mut by_uid: BTreeMap<u32, (Vec<u8>, Option<String>)> = BTreeMap::new();
        for f in fetched.iter() {
            if let (Some(uid), Some(body)) = (f.uid, f.body()) {
                by_uid.insert(uid, (body.to_vec(), f.internal_date().map(|d| d.to_rfc3339())));
            }
        }
        for uid in chunk {
            let Some((raw, received)) = by_uid.remove(uid) else {
                eprintln!("uid {uid}: not returned by the server");
                continue;
            };
            if bytes_total + raw.len() as u64 > a.max_bytes {
                eprintln!("i3cm-imap: byte limit reached; stopping");
                break 'outer;
            }
            let t0 = Instant::now();
            let entry = if raw.len() as u64 > MAIL_MAX_BYTES {
                Entry { status: Status::Skipped, mail: None, attachments: 0, bytes: raw.len() as u64, ms: 0, note: "larger than 25 MiB (mail 0.2 limit)".into() }
            } else if a.dry_run {
                Entry { status: Status::Skipped, mail: None, attachments: 0, bytes: raw.len() as u64, ms: 0, note: "dry run".into() }
            } else {
                let key = idempotency_key(&def.name, &a.folder, uv, *uid);
                match import(&agent, &a, &token, &raw, received, &key) {
                    Import::Done(e) => e,
                    Import::Infra(msg) => {
                        eprintln!("i3cm-imap: uid {uid}: server unreachable ({msg}); stopping, state is saved");
                        break 'outer;
                    }
                    Import::Stop(msg) => {
                        eprintln!("i3cm-imap: uid {uid}: refused ({msg}); stopping, state is saved");
                        stopped = true;
                        break 'outer;
                    }
                }
            };
            n += 1;
            bytes_total += raw.len() as u64;
            *counts.entry(format!("{:?}", entry.status).to_lowercase()).or_default() += 1;
            eprintln!(
                "uid {uid}: {:?} {} bytes, {} attachments, {:.2}s {}",
                entry.status,
                entry.bytes,
                entry.attachments,
                t0.elapsed().as_secs_f64(),
                entry.note
            );
            let failed_id = (entry.status == Status::Failed).then(|| failure_id(&entry.note));
            let same_failure = failed_id.is_some() && failed_id == last_failure;
            last_failure = failed_id;
            streak = if same_failure { streak + 1 } else if last_failure.is_some() { 1 } else { 0 };
            if !a.dry_run {
                state.done.insert(*uid, entry);
                if let Err(e) = state.save(&a.state) {
                    die(&format!("cannot save state: {e}"));
                }
            }
            if streak >= SAME_FAILURE_STOP {
                eprintln!("i3cm-imap: {streak} messages in a row failed the same way; stopping, state is saved");
                stopped = true;
                break 'outer;
            }
        }
    }
    let _ = session.logout();
    let secs = started.elapsed().as_secs_f64().max(0.001);
    println!(
        "{}",
        serde_json::json!({
            "mailbox": def.name, "folder": a.folder, "messages": all.len(), "handled_now": n,
            "bytes": bytes_total, "seconds": (secs * 10.0).round() / 10.0,
            "per_minute": ((n as f64 / secs * 60.0) * 10.0).round() / 10.0,
            "counts": counts, "handled_total": state.done.len(), "stopped": stopped,
        })
    );
    if stopped {
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(s: Status) -> Entry {
        Entry { status: s, mail: None, attachments: 0, bytes: 0, ms: 0, note: String::new() }
    }

    #[test]
    fn pending_skips_done_and_retries_failed() {
        let mut done = BTreeMap::new();
        done.insert(2, e(Status::Imported));
        done.insert(3, e(Status::Failed));
        done.insert(4, e(Status::Duplicate));
        done.insert(5, e(Status::Skipped));
        assert_eq!(pending(&[1, 2, 3, 4, 5, 6, 7], &done, 10), vec![1, 3, 6, 7]);
        assert_eq!(pending(&[1, 2, 3, 4, 5, 6, 7], &done, 2), vec![1, 3]);
    }

    #[test]
    fn idempotency_key_is_stable_and_distinct() {
        let k = idempotency_key("m", "INBOX", 7, 42);
        assert_eq!(k, idempotency_key("m", "INBOX", 7, 42));
        assert_ne!(k, idempotency_key("m", "INBOX", 7, 43));
        assert_ne!(k, idempotency_key("m", "INBOX", 8, 42));
        assert_eq!(k.len(), 32);
    }

    #[test]
    fn recognises_duplicate_answer() {
        let b = r#"{"error_id":"mail.duplicate","description":"…","params":{"existing":"obj_1"},"hint":"…"}"#;
        assert_eq!(duplicate_of(b).as_deref(), Some("obj_1"));
        let wrapped = r#"{"error":{"error_id":"mail.duplicate","params":{"existing":"obj_2"}}}"#;
        assert_eq!(duplicate_of(wrapped).as_deref(), Some("obj_2"));
        assert!(duplicate_of(r#"{"error_id":"lock.held"}"#).is_none());
        assert!(duplicate_of("not json").is_none());
        assert_eq!(is_final_refusal(r#"{"error_id":"mail.too_many_parts"}"#).as_deref(), Some("mail.too_many_parts"));
        assert!(is_final_refusal(r#"{"error_id":"mail.unparsable"}"#).is_none());
    }

    #[test]
    fn lock_is_exclusive_and_stale_lock_is_taken_over() {
        let p = std::env::temp_dir().join(format!("i3cm-imap-lock-{}.json", std::process::id()));
        let l = StateLock::take(&p).unwrap();
        assert!(StateLock::take(&p).is_err(), "second importer must be refused");
        drop(l);
        std::fs::write(p.with_extension("lock"), "999999999").unwrap();
        let l2 = StateLock::take(&p).unwrap();
        drop(l2);
        assert!(!p.with_extension("lock").exists());
    }

    #[test]
    fn failure_id_prefers_error_id() {
        assert_eq!(failure_id(r#"HTTP 400: {"error_id":"module.inactive","params":{}}"#), "module.inactive");
        assert_eq!(failure_id("HTTP 404: not found"), "HTTP 404");
    }

    #[test]
    fn state_roundtrip() {
        let p = std::env::temp_dir().join(format!("i3cm-imap-state-{}.json", std::process::id()));
        let mut s = State { mailbox: "m".into(), folder: "INBOX".into(), uid_validity: 9, ..Default::default() };
        s.done.insert(5, e(Status::Imported));
        s.save(&p).unwrap();
        let t = State::load(&p);
        assert_eq!(t.uid_validity, 9);
        assert_eq!(t.done.get(&5).unwrap().status, Status::Imported);
        let _ = std::fs::remove_file(p);
    }
}
