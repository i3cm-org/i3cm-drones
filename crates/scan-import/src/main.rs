//! i3cm-scan: the scan folder importer drone.
//!
//! Walks a folder, waits until a file has settled, uploads it and hands it to
//! `dms:import` with the scan source. By default the folder is never changed
//! (`--readonly`): a state file remembers what was taken. With `--receipt DIR`
//! an imported file is moved there instead.
//!
//! usage: i3cm-scan --dir D --source ID --server URL --token-file F --state S
//!                  [--receipt DIR] [--watch SECONDS] [--settle SECONDS]
//!                  [--max N] [--dry-run]
//!
//! Exit 0 when a run ended normally, 1 when it stopped on a refusal that holds
//! for every file (token, rights, five equal failures in a row), 2 on bad
//! arguments or an unusable state.

use i3cm_core_client::{idempotency_key, sha256_file, write_private, Client, Error, StateLock};
use i3cm_tickets::redact;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Five failures in a row with the same error: the cause is not the file.
const SAME_FAILURE_STOP: u32 = 5;
/// Refusals that will not change on a retry: booked as skipped.
const FINAL_IDS: &[&str] = &["upload.too_large", "dms.bad_params", "dms.unsupported_media_type", "content.bad_media_type"];
/// The core's limit for one file.
const MAX_FILE: u64 = 16 << 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Imported,
    Duplicate,
    Skipped,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    size: u64,
    mtime: i64,
    sha256: String,
    status: Status,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    duplicate_of: Option<String>,
    /// An upload opened but not assigned yet: resumed on the next try.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upload: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    note: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    source: String,
    /// Relative path → what happened to it.
    files: BTreeMap<String, Entry>,
}

impl State {
    fn load(p: &Path) -> State {
        std::fs::read(p).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
    }
    fn save(&self, p: &Path) -> std::io::Result<()> {
        write_private(p, &serde_json::to_vec_pretty(self)?)
    }
}

struct Args {
    dir: PathBuf,
    source: String,
    server: String,
    token_file: PathBuf,
    state: PathBuf,
    receipt: Option<PathBuf>,
    watch: Option<u64>,
    settle: u64,
    max: usize,
    dry_run: bool,
}

fn die(msg: &str) -> ! {
    eprintln!("i3cm-scan: {msg}");
    std::process::exit(2)
}

fn parse_args(v: &[String]) -> Result<Args, String> {
    let mut a = Args {
        dir: PathBuf::new(),
        source: String::new(),
        server: String::new(),
        token_file: PathBuf::new(),
        state: PathBuf::new(),
        receipt: None,
        watch: None,
        settle: 30,
        max: usize::MAX,
        dry_run: false,
    };
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).cloned().unwrap_or_default();
        let num = |s: &str| s.parse::<u64>().map_err(|_| format!("{} needs a number", v[i]));
        let mut step = 2;
        match v[i].as_str() {
            "--dir" => a.dir = val.into(),
            "--source" => a.source = val,
            "--server" => a.server = val.trim_end_matches('/').into(),
            "--token-file" => a.token_file = val.into(),
            "--state" => a.state = val.into(),
            "--receipt" => a.receipt = Some(val.into()),
            "--readonly" => {
                a.receipt = None;
                step = 1;
            }
            "--watch" => a.watch = Some(num(&val)?.max(5)),
            "--settle" => a.settle = num(&val)?,
            "--max" => a.max = num(&val)? as usize,
            "--dry-run" => {
                a.dry_run = true;
                step = 1;
            }
            o => return Err(format!("unknown argument {o}")),
        }
        i += step;
    }
    if a.dir.as_os_str().is_empty() || a.state.as_os_str().is_empty() || a.source.is_empty() {
        return Err("--dir, --source and --state are required".into());
    }
    if !a.dry_run && (a.server.is_empty() || a.token_file.as_os_str().is_empty()) {
        return Err("--server and --token-file are required unless --dry-run".into());
    }
    if let Some(r) = &a.receipt {
        if r.starts_with(&a.dir) {
            return Err("--receipt must lie outside --dir".into());
        }
    }
    Ok(a)
}

/// Files the scanner is still writing or that are not documents.
fn ignored(name: &str) -> bool {
    let l = name.to_ascii_lowercase();
    l.starts_with('.') || l.starts_with('~') || l.ends_with(".tmp") || l.ends_with(".part") || l.ends_with(".crdownload") || l == "thumbs.db"
}

/// Media type from the first bytes, else from the extension; `None` when
/// neither is known. Content wins over a wrong extension.
fn media_type(name: &str, head: &[u8]) -> Option<&'static str> {
    if head.starts_with(b"%PDF") {
        return Some("application/pdf");
    }
    if head.starts_with(b"II*\0") || head.starts_with(b"MM\0*") {
        return Some("image/tiff");
    }
    if head.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if head.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("image/png");
    }
    if head.len() >= 12 && &head[..4] == b"RIFF" && &head[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if head.starts_with(b"GIF8") {
        return Some("image/gif");
    }
    if head.starts_with(b"BM") && name.to_ascii_lowercase().ends_with(".bmp") {
        return Some("image/bmp");
    }
    let ext = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase()).unwrap_or_default();
    let zip = head.starts_with(b"PK\x03\x04");
    let ole = head.starts_with(&[0xD0, 0xCF, 0x11, 0xE0]);
    Some(match ext.as_str() {
        "docx" if zip => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" if zip => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" if zip => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "odt" if zip => "application/vnd.oasis.opendocument.text",
        "ods" if zip => "application/vnd.oasis.opendocument.spreadsheet",
        "odp" if zip => "application/vnd.oasis.opendocument.presentation",
        "doc" if ole => "application/msword",
        "xls" if ole => "application/vnd.ms-excel",
        "ppt" if ole => "application/vnd.ms-powerpoint",
        "rtf" if head.starts_with(b"{\\rtf") => "application/rtf",
        "txt" => "text/plain",
        "md" => "text/markdown",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        _ => return None,
    })
}

fn mtime_of(m: &std::fs::Metadata) -> i64 {
    m.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs() as i64).unwrap_or(0)
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// All files under `dir`, relative paths, sorted; hidden and temporary ones
/// and their directories left out. Symlinks are not followed.
fn walk(dir: &Path) -> Vec<String> {
    fn go(base: &Path, d: &Path, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(d) else { return };
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if ignored(&name) {
                continue;
            }
            let Ok(ft) = e.file_type() else { continue };
            let p = e.path();
            if ft.is_dir() {
                go(base, &p, out);
            } else if ft.is_file() {
                if let Ok(rel) = p.strip_prefix(base) {
                    out.push(rel.to_string_lossy().into_owned());
                }
            }
        }
    }
    let mut out = Vec::new();
    go(dir, dir, &mut out);
    out.sort();
    out
}

/// Whether a file needs work now: new, changed, or failed before. A file
/// whose last change is younger than `settle` seconds waits.
fn due(prev: Option<&Entry>, size: u64, mtime: i64, now: i64, settle: u64) -> bool {
    if now - mtime < settle as i64 {
        return false;
    }
    match prev {
        None => true,
        Some(e) => e.status == Status::Failed || e.size != size || e.mtime != mtime,
    }
}

enum Outcome {
    Done(Entry),
    /// Network or server: stop this round. Nothing is booked as done; an
    /// opened upload is kept so the next round resumes it.
    Infra(String, Option<String>),
    /// Token or rights: stop the drone.
    Stop(String),
}

fn import_one(c: &Client, a: &Args, path: &Path, size: u64, mtime: i64, prev: Option<&Entry>) -> Outcome {
    let mut head = [0u8; 16];
    let n = std::fs::File::open(path).and_then(|mut f| f.read(&mut head)).unwrap_or(0);
    let name = path.file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
    let base = Entry { size, mtime, sha256: String::new(), status: Status::Skipped, document: None, duplicate_of: None, upload: None, note: String::new() };
    if size == 0 {
        return Outcome::Done(Entry { note: "empty file".into(), ..base });
    }
    if size > MAX_FILE {
        return Outcome::Done(Entry { note: "larger than 16 GiB".into(), ..base });
    }
    let Some(mt) = media_type(&name, &head[..n]) else {
        return Outcome::Done(Entry { note: "unknown media type".into(), ..base });
    };
    let sha = match sha256_file(path) {
        Ok(s) => s,
        Err(e) => return Outcome::Done(Entry { status: Status::Failed, note: format!("read: {e}"), ..base }),
    };
    let base = Entry { sha256: sha.clone(), ..base };
    if a.dry_run {
        return Outcome::Done(Entry { note: format!("dry run ({mt})"), ..base });
    }
    // Resume an upload only for the same content.
    let resume = prev.filter(|e| e.sha256 == sha).and_then(|e| e.upload.clone());
    let mut opened: Option<String> = None;
    let up = match c.upload(path, &sha, Some(mt), Some(&name), resume.as_deref(), &mut |id| opened = Some(id.to_string())) {
        Ok(u) => u,
        Err(Error::Infra(m)) => {
            i3cm_tickets::interrupted("i3cm-scan", &m, size);
            return Outcome::Infra(redact(&m), opened.or(resume));
        }
        Err(e @ Error::Auth { .. }) => return Outcome::Stop(redact(&e.to_string())),
        Err(e) if FINAL_IDS.contains(&e.error_id()) => return Outcome::Done(Entry { status: Status::Skipped, note: redact(&e.to_string()), ..base }),
        Err(e) => return Outcome::Done(Entry { status: Status::Failed, note: redact(&e.to_string()), ..base }),
    };
    let body = json!({"ticket": up.ticket, "mediaType": mt, "filename": name, "source": a.source});
    let key = idempotency_key(&["i3cm-scan", "v1", &a.source, &sha]);
    let entry = match c.module_op("dms", "import", &body, &key, None) {
        Ok(r) => Entry {
            status: Status::Imported,
            document: r.body.get("id").and_then(|x| x.as_str()).map(String::from),
            duplicate_of: r.body.get("duplicateOf").and_then(|x| x.as_str()).map(String::from),
            note: if r.replay { "replay".into() } else { String::new() },
            ..base
        },
        // The upload is complete; a new round uploads again (cheap: single or replay).
        Err(Error::Infra(m)) => return Outcome::Infra(redact(&m), None),
        Err(e @ Error::Auth { .. }) => return Outcome::Stop(redact(&e.to_string())),
        Err(Error::Refused { error_id, params, .. }) if error_id == "dms.duplicate" => {
            i3cm_tickets::forgotten("i3cm-scan", "dms.duplicate", up.size);
            Entry { status: Status::Duplicate, document: params.get("existing").and_then(|x| x.as_str()).map(String::from), note: "dms.duplicate".into(), ..base }
        }
        Err(e) if FINAL_IDS.contains(&e.error_id()) => Entry { status: Status::Skipped, note: redact(&e.to_string()).chars().take(400).collect(), ..base },
        Err(e) => Entry { status: Status::Failed, note: redact(&e.to_string()).chars().take(400).collect(), ..base },
    };
    Outcome::Done(entry)
}

/// Moves an imported file into the receipt folder, keeping its relative path.
/// An existing file there is never overwritten: the name gets a suffix.
fn receipt(dir: &Path, rel: &str, to: &Path) -> std::io::Result<PathBuf> {
    let mut dst = to.join(rel);
    if let Some(p) = dst.parent() {
        std::fs::create_dir_all(p)?;
    }
    let mut n = 1;
    while dst.exists() {
        let stem = Path::new(rel).file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
        let ext = Path::new(rel).extension().map(|e| format!(".{}", e.to_string_lossy())).unwrap_or_default();
        dst = to.join(rel).with_file_name(format!("{stem}.{n}{ext}"));
        n += 1;
    }
    std::fs::rename(dir.join(rel), &dst)?;
    Ok(dst)
}

/// `rename` only works within one file system; checked at start.
fn same_filesystem(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(x), Ok(y)) => x.dev() == y.dev(),
        _ => false,
    }
}

struct RoundResult {
    counts: BTreeMap<String, u64>,
    stopped: Option<String>,
    infra: Option<String>,
}

fn round(c: Option<&Client>, a: &Args, state: &mut State) -> RoundResult {
    let mut res = RoundResult { counts: BTreeMap::new(), stopped: None, infra: None };
    let (mut last_failure, mut streak): (Option<String>, u32) = (None, 0);
    let t = now();
    let mut done = 0usize;
    for rel in walk(&a.dir) {
        if done >= a.max {
            break;
        }
        let path = a.dir.join(&rel);
        let Ok(m) = std::fs::metadata(&path) else { continue };
        let (size, mtime) = (m.len(), mtime_of(&m));
        let prev = state.files.get(&rel).cloned();
        if !due(prev.as_ref(), size, mtime, t, a.settle) {
            continue;
        }
        let client = match c {
            Some(c) => c,
            None => {
                // Dry run without a server.
                static DUMMY: std::sync::OnceLock<Client> = std::sync::OnceLock::new();
                DUMMY.get_or_init(|| Client::new("http://127.0.0.1:9", ""))
            }
        };
        let out = import_one(client, a, &path, size, mtime, prev.as_ref());
        let entry = match out {
            Outcome::Done(e) => e,
            Outcome::Infra(m, upload) => {
                eprintln!("i3cm-scan: {rel}: server unreachable ({m}); round ends, state is saved");
                if upload.is_some() && !a.dry_run {
                    let sha = sha256_file(&path).unwrap_or_default();
                    let e = Entry { size, mtime, sha256: sha, status: Status::Failed, document: None, duplicate_of: None, upload, note: "infrastructure; upload open".into() };
                    state.files.insert(rel.clone(), e);
                    let _ = state.save(&a.state);
                }
                res.infra = Some(m);
                break;
            }
            Outcome::Stop(m) => {
                eprintln!("i3cm-scan: {rel}: refused ({m}); stopping, state is saved");
                res.stopped = Some(m);
                break;
            }
        };
        done += 1;
        eprintln!("{rel}: {:?} {} bytes {}", entry.status, entry.size, entry.note);
        *res.counts.entry(format!("{:?}", entry.status).to_lowercase()).or_default() += 1;
        let failed = (entry.status == Status::Failed).then(|| entry.note.split(':').take(2).collect::<Vec<_>>().join(":"));
        streak = if failed.is_some() && failed == last_failure { streak + 1 } else if failed.is_some() { 1 } else { 0 };
        last_failure = failed;
        let finished = matches!(entry.status, Status::Imported | Status::Duplicate);
        if a.dry_run {
            continue;
        }
        if finished {
            if let Some(r) = &a.receipt {
                if let Err(e) = receipt(&a.dir, &rel, r) {
                    eprintln!("i3cm-scan: {rel}: imported, but cannot move to the receipt folder: {e}");
                }
            }
        }
        state.files.insert(rel, entry);
        if let Err(e) = state.save(&a.state) {
            die(&format!("cannot save state: {e}"));
        }
        if streak >= SAME_FAILURE_STOP {
            let m = format!("{streak} files in a row failed the same way");
            eprintln!("i3cm-scan: {m}; stopping, state is saved");
            res.stopped = Some(m);
            break;
        }
    }
    res
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let a = parse_args(&argv).unwrap_or_else(|e| die(&e));
    if !a.dir.is_dir() {
        die(&format!("{} is not a directory", a.dir.display()));
    }
    if let Some(r) = &a.receipt {
        std::fs::create_dir_all(r).unwrap_or_else(|e| die(&format!("receipt folder: {e}")));
        if !same_filesystem(&a.dir, r) {
            die("--receipt must be on the same file system as --dir (files are moved by rename)");
        }
    }
    let client = if a.dry_run {
        None
    } else {
        Some(Client::from_token_file(&a.server, &a.token_file).unwrap_or_else(|e| die(&format!("token file: {e}"))))
    };
    let _lock = StateLock::take(&a.state).unwrap_or_else(|e| die(&e));
    let mut state = State::load(&a.state);
    if !state.source.is_empty() && state.source != a.source {
        die("state file belongs to another scan source; use a new state file");
    }
    state.source = a.source.clone();
    loop {
        let r = round(client.as_ref(), &a, &mut state);
        println!(
            "{}",
            json!({"dir": a.dir, "source": a.source, "counts": r.counts, "files_known": state.files.len(),
                   "stopped": r.stopped.is_some(), "infra": r.infra})
        );
        if r.stopped.is_some() {
            std::process::exit(1);
        }
        match a.watch {
            Some(s) => std::thread::sleep(Duration::from_secs(s)),
            None => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("scan-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn args(dir: &Path, state: &Path, server: &str) -> Args {
        parse_args(&[
            "--dir".into(), dir.to_string_lossy().into(),
            "--source".into(), "src1".into(),
            "--server".into(), server.into(),
            "--token-file".into(), "/dev/null".into(),
            "--state".into(), state.to_string_lossy().into(),
            "--settle".into(), "0".into(),
        ])
        .unwrap()
    }

    fn client(m: &Mock) -> Client {
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        c
    }

    #[test]
    fn media_type_prefers_content() {
        assert_eq!(media_type("scan.jpg", b"%PDF-1.7"), Some("application/pdf"));
        assert_eq!(media_type("a.tif", b"II*\0rest"), Some("image/tiff"));
        assert_eq!(media_type("a.docx", b"PK\x03\x04xx"), Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document"));
        assert_eq!(media_type("a.docx", b"not a zip"), None);
        assert_eq!(media_type("notes.txt", b"hello"), Some("text/plain"));
        assert_eq!(media_type("blob.bin", b"\0\0\0"), None);
    }

    #[test]
    fn temp_and_hidden_files_are_ignored() {
        for n in [".DS_Store", "~$doc.docx", "scan.pdf.part", "x.tmp", "Thumbs.db"] {
            assert!(ignored(n), "{n}");
        }
        assert!(!ignored("Scan 001.pdf"));
    }

    #[test]
    fn due_waits_for_settle_and_retries_failed() {
        let e = |status| Entry { size: 10, mtime: 100, sha256: String::new(), status, document: None, duplicate_of: None, upload: None, note: String::new() };
        assert!(!due(None, 10, 100, 110, 30), "still being written");
        assert!(due(None, 10, 100, 200, 30));
        assert!(!due(Some(&e(Status::Imported)), 10, 100, 200, 30));
        assert!(due(Some(&e(Status::Failed)), 10, 100, 200, 30));
        assert!(due(Some(&e(Status::Imported)), 11, 100, 200, 30), "changed file");
    }

    #[test]
    fn receipt_must_be_outside() {
        let r = parse_args(&["--dir".into(), "/in".into(), "--source".into(), "s".into(), "--state".into(), "/s".into(), "--receipt".into(), "/in/done".into(), "--dry-run".into()]);
        assert!(r.is_err());
    }

    #[test]
    fn imports_then_skips_and_books_duplicates() {
        let m = Mock::start();
        let dir = tmp("run");
        let st = tmp("run-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
        std::fs::write(dir.join("c.bin"), b"\0\0\0").unwrap();
        std::fs::write(dir.join(".hidden.pdf"), b"%PDF").unwrap();
        let a = args(&dir, &st, &m.base());
        let c = client(&m);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&2));
        assert_eq!(r.counts.get("skipped"), Some(&1));
        assert_eq!(state.files["a.pdf"].document.as_deref(), Some("doc1"));
        // The import call carries media type, file name and source.
        let imports: Vec<String> = m.log().into_iter().filter(|l| l.contains("/ops/import")).collect();
        assert_eq!(imports.len(), 2);
        let b: serde_json::Value = serde_json::from_slice(&m.bodies("POST /v1/modules/dms/ops/import")[0]).unwrap();
        assert_eq!((b["mediaType"].as_str(), b["filename"].as_str(), b["source"].as_str()), (Some("application/pdf"), Some("a.pdf"), Some("src1")));
        assert!(b.get("upload").is_none());
        assert_eq!(m.assembled(b["ticket"].as_str().unwrap()), b"%PDF-1.4 a");
        // Second round: nothing new.
        let r = round(Some(&c), &a, &mut State::load(&st));
        assert!(r.counts.is_empty(), "{:?}", r.counts);
        // A fresh state: the module says duplicate; booked as done.
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.duplicate","params":{}}"#, false);
        let mut fresh = State::default();
        let (r, said) = i3cm_tickets::capture(|| round(Some(&c), &a, &mut fresh));
        assert_eq!(r.counts.get("duplicate"), Some(&2));
        assert_eq!(said, ["i3cm-scan: ticket forgotten: dms.duplicate; 10 bytes", "i3cm-scan: ticket forgotten: dms.duplicate; 10 bytes"]);
        assert!(dir.join("a.pdf").exists(), "read-only: the folder is untouched");
    }

    #[test]
    fn receipt_mode_moves_imported_files() {
        let m = Mock::start();
        let dir = tmp("rcpt");
        let done = tmp("rcpt-done");
        let st = tmp("rcpt-state").join("state.json");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("sub/a.pdf"), b"%PDF-1.4 a").unwrap();
        let mut a = args(&dir, &st, &m.base());
        a.receipt = Some(done.clone());
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        round(Some(&client(&m)), &a, &mut State::default());
        assert!(!dir.join("sub/a.pdf").exists());
        assert!(done.join("sub/a.pdf").exists());
    }

    #[test]
    fn auth_error_stops_and_books_nothing() {
        let m = Mock::start();
        let dir = tmp("auth");
        let st = tmp("auth-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        m.answer("POST /v1/upload-tokens", 401, r#"{"error_id":"auth.invalid_token"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.is_some());
        assert!(state.files.is_empty());
    }

    #[test]
    fn same_failure_five_times_stops() {
        let m = Mock::start();
        let dir = tmp("streak");
        let st = tmp("streak-state").join("state.json");
        for i in 0..8 {
            std::fs::write(dir.join(format!("{i}.pdf")), format!("%PDF-1.4 {i}")).unwrap();
        }
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.source_unknown","description":"no such scan source"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.is_some());
        assert_eq!(r.counts.get("failed"), Some(&5));
    }

    #[test]
    fn interrupted_upload_resumes_next_round() {
        let m = Mock::start();
        let dir = tmp("resume");
        let st = tmp("resume-state").join("state.json");
        let data: Vec<u8> = b"%PDF-1.4 ".iter().copied().chain((0..9000u32).map(|i| (i % 250) as u8)).collect();
        std::fs::write(dir.join("big.pdf"), &data).unwrap();
        let mut c = client(&m);
        c.single_limit = 1000;
        c.part_size = 3000;
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc9"}"#, false);
        m.fail_put_after(1);
        let mut state = State::default();
        let r = round(Some(&c), &a, &mut state);
        assert!(r.infra.is_some());
        assert!(state.files["big.pdf"].upload.is_some(), "open session kept");
        m.fail_put_after(u32::MAX);
        let before = m.log().len();
        let mut state = State::load(&st);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1));
        assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /upload/t1/sessions ")).count(), 1, "opened once");
        let puts: Vec<String> = m.log()[before..].iter().filter(|l| l.starts_with("PUT /upload/t1/sessions/")).cloned().collect();
        assert_eq!(puts.len(), 3, "only the missing parts again: {puts:?}");
        assert!(!puts.iter().any(|l| l.contains("/parts/1 ")), "{puts:?}");
        let b: serde_json::Value = serde_json::from_slice(&m.bodies("POST /v1/modules/dms/ops/import")[0]).unwrap();
        assert_eq!(m.assembled(b["ticket"].as_str().unwrap()), data);
    }

    #[test]
    fn receipt_never_overwrites() {
        let dir = tmp("coll");
        let done = tmp("coll-done");
        std::fs::write(dir.join("a.pdf"), b"new").unwrap();
        std::fs::write(done.join("a.pdf"), b"old").unwrap();
        let dst = receipt(&dir, "a.pdf", &done).unwrap();
        assert_eq!(dst, done.join("a.1.pdf"));
        assert_eq!(std::fs::read(done.join("a.pdf")).unwrap(), b"old");
        assert!(same_filesystem(&dir, &done));
    }

    #[test]
    fn final_refusals_and_empty_files_are_skipped() {
        let m = Mock::start();
        let dir = tmp("final");
        let st = tmp("final-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        std::fs::write(dir.join("empty.pdf"), b"").unwrap();
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.bad_params"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert_eq!(r.counts.get("skipped"), Some(&2));
        assert_eq!(state.files["empty.pdf"].note, "empty file");
    }

    #[test]
    fn rights_denied_stops() {
        let m = Mock::start();
        let dir = tmp("denied");
        let st = tmp("denied-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        m.answer("POST /v1/modules/dms/ops/import", 404, r#"{"error_id":"rights.denied"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.is_some());
        assert!(state.files.is_empty());
    }
}
