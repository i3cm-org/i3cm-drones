//! i3cm-imap: the IMAP importer drone.
//!
//! Opens the folders of one mailbox **read-only** (EXAMINE, BODY.PEEK: no
//! flags are set, nothing is moved or deleted) and hands every message to the
//! operation `mail:import` of an i3cm instance. It remembers per folder the
//! UIDVALIDITY and every UID it handled, so a second run (after an abort as
//! well) skips what is done. One importer per state file (lock file).
//!
//! Target: `--target-mailbox ID` (mail 0.3c: `{mailbox, ticket, receivedAt,
//! folder, flags}`; above 16 MiB also `stripped` and `parts`, see [`big`]) or
//! `--room ID` (mail 0.2: `{room, base64, receivedAt}`). Messages above the
//! limit of the target wait as `deferred` and are tried again on every run.
//!
//! The connection (IMAP server, account, credential reference) comes from the
//! `mail:Mailbox` named by `--target-mailbox`; `server` is `host` or
//! `host:port` (IMAPS, port 993 by default). Without a target mailbox (mail
//! 0.2 `--room`, or a dry run without `--server` and `--token-file`) a local `--mailboxes` file with `--mailbox
//! NAME` names it instead. The password is read from the secrets file by
//! reference and never printed.
//!
//! usage: i3cm-imap --secrets FILE [--mailboxes FILE --mailbox NAME]
//!                  [--folder F]... | [--folders all [--include-trash]]
//!                  --server URL --token-file FILE (--target-mailbox ID | --room ID)
//!                  --state FILE [--max N] [--batch 20] [--max-bytes BYTES] [--dry-run] [--new-only]
//!
//! `--new-only` leaves alone what a folder held when the first such run saw
//! it and takes only messages that arrived later (for a standing run next to
//! a mailbox that was imported only in part).

mod big;

use base64::Engine;
use i3cm_core_client::{idempotency_key, sha256_file, write_private, Client, Error, StateLock};
use i3cm_tickets::redact;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// mail 0.2 refuses originals above 25 MiB; mail 0.3c takes uploads, larger
/// mails cut into `stripped` and `parts`. The importer holds one message in
/// memory, so it stops somewhere.
const LIMIT_V02: u64 = 25 << 20;
const LIMIT_V03: u64 = 512 << 20;
/// Messages fetched together hold at most this many bytes (one larger
/// message is fetched alone).
const FETCH_BYTES: u64 = 64 << 20;
/// Five failures in a row with the same error: the cause is not the message.
const SAME_FAILURE_STOP: u32 = 5;

#[derive(Deserialize)]
struct MailboxDef {
    name: String,
    server: String,
    port: u16,
    account: String,
    #[serde(rename = "secretRef")]
    secret_ref: String,
    /// IMAPS only; a definition with `"tls": false` is refused.
    #[serde(default = "yes")]
    tls: bool,
}

/// The IMAP access of a `mail:Mailbox` (attributes of its part).
fn mailbox_def_of(id: &str, a: &serde_json::Value) -> Result<MailboxDef, String> {
    let s = |k: &str| a[k].as_str().unwrap_or("").trim().to_string();
    match s("access").as_str() {
        "" | "imap-password" => {}
        x => return Err(format!("mailbox {id}: access {x:?} is not reached by this importer")),
    }
    if !s("connection").is_empty() {
        return Err(format!("mailbox {id}: reached through a connection, not by this importer"));
    }
    let server = s("server");
    let (host, port) = match server.split_once(':') {
        Some((h, p)) => (h.to_string(), p.parse::<u16>().ok().filter(|p| *p > 0).ok_or_else(|| format!("mailbox {id}: server {server:?} (host or host:port; IPv6 literals are not supported)"))?),
        None => (server.clone(), 993),
    };
    if host.contains(['[', ']', '/']) || host.contains(char::is_whitespace) {
        return Err(format!("mailbox {id}: server {server:?} (host or host:port; IPv6 literals are not supported)"));
    }
    let (account, secret_ref) = (s("account"), s("credentialRef"));
    if host.is_empty() || account.is_empty() || secret_ref.is_empty() {
        return Err(format!("mailbox {id}: server, account and credentialRef are needed"));
    }
    // The id, not the name: a rename in the core keeps the state file and
    // the keys of what was imported.
    Ok(MailboxDef { name: id.to_string(), server: host, port, account, secret_ref, tls: true })
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Imported,
    Duplicate,
    Skipped,
    /// Too large for the target today; tried again on every run.
    Deferred,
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
struct FolderState {
    uid_validity: u32,
    done: BTreeMap<u32, Entry>,
    /// With `--new-only`: messages up to this UID are left alone (the
    /// highest UID when the first such run saw the folder).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    new_after: Option<u32>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    #[serde(default)]
    version: u32,
    mailbox: String,
    /// `mailbox:<id>` or `room:<id>`; part of every idempotency key.
    target: String,
    folders: BTreeMap<String, FolderState>,
}

impl State {
    fn load(path: &Path) -> Result<State, String> {
        let Ok(b) = std::fs::read(path) else { return Ok(State { version: 2, ..Default::default() }) };
        let v: serde_json::Value = serde_json::from_slice(&b).map_err(|e| format!("state file: {e}"))?;
        if v.get("done").is_some() {
            return Err("state file has the format of the first version (one folder); use a new state file".into());
        }
        serde_json::from_value(v).map_err(|e| format!("state file: {e}"))
    }

    fn save(&self, path: &Path) -> std::io::Result<()> {
        write_private(path, &serde_json::to_vec_pretty(self)?)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Target {
    Mailbox(String),
    Room(String),
}

impl Target {
    fn key_part(&self) -> String {
        match self {
            Target::Mailbox(id) => format!("mailbox:{id}"),
            Target::Room(id) => format!("room:{id}"),
        }
    }
    fn limit(&self) -> u64 {
        match self {
            Target::Mailbox(_) => LIMIT_V03,
            Target::Room(_) => LIMIT_V02,
        }
    }
}

struct Args {
    mailboxes: PathBuf,
    secrets: PathBuf,
    mailbox: String,
    folders: Vec<String>,
    all_folders: bool,
    include_trash: bool,
    server: String,
    token_file: PathBuf,
    target: Option<Target>,
    state: PathBuf,
    max: usize,
    batch: usize,
    max_bytes: u64,
    dry_run: bool,
    new_only: bool,
}

fn die(msg: &str) -> ! {
    eprintln!("i3cm-imap: {msg}");
    std::process::exit(2)
}

fn parse_args(v: &[String]) -> Result<Args, String> {
    let mut a = Args {
        mailboxes: PathBuf::new(),
        secrets: PathBuf::new(),
        mailbox: String::new(),
        folders: Vec::new(),
        all_folders: false,
        include_trash: false,
        server: String::new(),
        token_file: PathBuf::new(),
        target: None,
        state: PathBuf::new(),
        max: usize::MAX,
        batch: 20,
        max_bytes: u64::MAX,
        dry_run: false,
        new_only: false,
    };
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).cloned().unwrap_or_default();
        let num = |s: &str| s.parse::<u64>().map_err(|_| format!("{} needs a number", v[i]));
        let mut step = 2;
        match v[i].as_str() {
            "--mailboxes" => a.mailboxes = val.into(),
            "--secrets" => a.secrets = val.into(),
            "--mailbox" => a.mailbox = val,
            "--folder" => a.folders.push(val),
            "--folders" if val == "all" => a.all_folders = true,
            "--include-trash" => {
                a.include_trash = true;
                step = 1;
            }
            "--server" => a.server = val.trim_end_matches('/').into(),
            "--token-file" => a.token_file = val.into(),
            "--target-mailbox" => a.target = Some(Target::Mailbox(val)),
            "--room" => a.target = Some(Target::Room(val)),
            "--state" => a.state = val.into(),
            "--max" => a.max = num(&val)? as usize,
            "--batch" => a.batch = num(&val)?.max(1) as usize,
            "--max-bytes" => a.max_bytes = num(&val)?,
            "--dry-run" => {
                a.dry_run = true;
                step = 1;
            }
            "--new-only" => {
                a.new_only = true;
                step = 1;
            }
            o => return Err(format!("unknown argument {o}")),
        }
        i += step;
    }
    if a.state.as_os_str().is_empty() || a.secrets.as_os_str().is_empty() {
        return Err("--state and --secrets are required".into());
    }
    let from_object = matches!(a.target, Some(Target::Mailbox(_))) && a.mailboxes.as_os_str().is_empty() && !a.server.is_empty() && !a.token_file.as_os_str().is_empty();
    if !from_object && (a.mailboxes.as_os_str().is_empty() || a.mailbox.is_empty()) {
        return Err("--mailboxes and --mailbox are needed unless --target-mailbox (with --server and --token-file) names the mailbox in the core".into());
    }
    if a.folders.is_empty() && !a.all_folders {
        a.folders.push("INBOX".into());
    }
    if !a.dry_run && (a.server.is_empty() || a.target.is_none() || a.token_file.as_os_str().is_empty()) {
        return Err("--server, --token-file and --target-mailbox or --room are required unless --dry-run".into());
    }
    Ok(a)
}

/// Stable key per message and target: a retry after a network break never
/// imports twice, and a new target (0.2 room → 0.3 mailbox) gets new keys
/// instead of `idempotency.conflict`.
fn message_key(target: &str, mailbox: &str, folder: &str, uid_validity: u32, uid: u32) -> String {
    // v3: mail 0.3c takes the original as an upload (another request body).
    idempotency_key(&["i3cm-imap", "v3", target, mailbox, folder, &uid_validity.to_string(), &uid.to_string()])
}

/// `--new-only`: keeps the UIDs above the folder's baseline; the first such
/// run sets the baseline to the highest UID it sees (`all` is ascending).
fn keep_new(all: &mut Vec<u32>, fs: &mut FolderState) {
    let after = *fs.new_after.get_or_insert(all.last().copied().unwrap_or(0));
    all.retain(|u| *u > after);
}

/// UIDs not yet handled (failed and deferred ones are tried again), ascending.
fn pending(all: &[u32], done: &BTreeMap<u32, Entry>) -> Vec<u32> {
    all.iter()
        .copied()
        .filter(|u| done.get(u).map(|e| matches!(e.status, Status::Failed | Status::Deferred)).unwrap_or(true))
        .collect()
}

/// IMAP modified UTF-7 (RFC 3501 §5.1.3) to UTF-8; the hierarchy delimiter
/// becomes `/` (contract with mail: folder names decoded, separator `/`).
fn folder_name(raw: &str, delimiter: Option<&str>) -> String {
    let mut out = String::new();
    let mut rest = raw;
    while let Some(p) = rest.find('&') {
        out.push_str(&rest[..p]);
        rest = &rest[p + 1..];
        let end = rest.find('-').unwrap_or(rest.len());
        let chunk = &rest[..end];
        if chunk.is_empty() {
            out.push('&');
        } else {
            let b64 = chunk.replace(',', "/");
            let bytes = base64::engine::general_purpose::STANDARD_NO_PAD.decode(b64.trim_end_matches('=')).unwrap_or_default();
            let units: Vec<u16> = bytes.as_chunks::<2>().0.iter().map(|c| u16::from_be_bytes(*c)).collect();
            out.push_str(&String::from_utf16_lossy(&units));
        }
        rest = rest.get(end + 1..).unwrap_or("");
    }
    out.push_str(rest);
    match delimiter {
        Some(d) if d != "/" && !d.is_empty() => out.replace(d, "/"),
        _ => out,
    }
}

/// Folders a full run leaves out unless asked: not selectable, trash, junk,
/// and everything below them (`special_parents`: decoded names of folders
/// the server marks as trash or junk).
fn skip_folder(attrs: &[imap_proto::NameAttribute], name: &str, include_trash: bool, special_parents: &[String]) -> bool {
    use imap_proto::NameAttribute as A;
    if attrs.iter().any(|a| matches!(a, A::NoSelect)) {
        return true;
    }
    if include_trash {
        return false;
    }
    let special = attrs.iter().any(|a| matches!(a, A::Trash | A::Junk));
    let below_special = special_parents.iter().any(|p| name.starts_with(&format!("{p}/")));
    let named = name.split('/').any(|seg| matches!(seg.to_lowercase().as_str(), "trash" | "papierkorb" | "spam" | "junk" | "junk-e-mail" | "deleted items" | "gelöschte elemente"));
    special || below_special || named
}

/// The body of `mail:import`. For a mailbox the original goes as pickup
/// ticket `ticket` (and `stripped`/`parts` for a large one, filled by
/// [`upload_message`]); for a room of mail 0.2 as base64.
fn import_body(target: &Target, raw: &[u8], received: Option<String>, folder: &str, flags: &[String]) -> serde_json::Value {
    let mut body = match target {
        Target::Mailbox(id) => json!({"mailbox": id, "folder": folder, "flags": flags}),
        Target::Room(id) => json!({"room": id, "base64": base64::engine::general_purpose::STANDARD.encode(raw)}),
    };
    if let Some(r) = received {
        body["receivedAt"] = serde_json::Value::String(r);
    }
    body
}

/// Uploads one file of a message from memory through a private temporary
/// file next to the state; returns the ticket and the SHA-256.
fn upload_bytes(c: &Client, tmp: &Path, bytes: &[u8], media_type: Option<&str>) -> Result<(String, String), Error> {
    write_private(tmp, bytes).map_err(|e| Error::Infra(format!("{}: {e}", tmp.display())))?;
    let r = sha256_file(tmp).map_err(|e| Error::Infra(e.to_string())).and_then(|sha| c.upload(tmp, &sha, media_type, None, None, &mut |_| {}).map(|u| (u.ticket, sha)));
    let _ = std::fs::remove_file(tmp);
    if let Err(Error::Infra(m)) = &r {
        i3cm_tickets::interrupted("i3cm-imap", m, bytes.len() as u64);
    }
    r
}

/// Sizes of the tickets a body of `mail:import` names: the original, and
/// for a large mail the stripped copy and the parts.
#[derive(Debug, Default, PartialEq)]
struct Sizes {
    original: u64,
    stripped: Option<u64>,
    parts: Vec<u64>,
}

impl Sizes {
    fn all(&self) -> impl Iterator<Item = u64> + '_ {
        std::iter::once(self.original).chain(self.stripped).chain(self.parts.iter().copied())
    }
}

/// Uploads the original (and for a mail above 16 MiB the stripped copy and
/// its large parts) and puts the tickets into `body`. When one upload fails,
/// the tickets got so far are forgotten.
fn upload_message(c: &Client, tmp: &Path, raw: &[u8], body: &mut serde_json::Value) -> Result<Sizes, Error> {
    let mut sizes = Sizes::default();
    let r = (|| {
        let (ticket, _) = upload_bytes(c, tmp, raw, Some("message/rfc822"))?;
        body["ticket"] = json!(ticket);
        sizes.original = raw.len() as u64;
        if raw.len() <= big::ORIGINAL_LIMIT {
            return Ok(());
        }
        let cut = big::cut(raw, big::PART_LIMIT);
        if cut.parts.is_empty() {
            return Ok(()); // nothing to cut: mail answers mail.too_large
        }
        let (st, _) = upload_bytes(c, tmp, &cut.stripped, Some("message/rfc822"))?;
        body["stripped"] = json!(st);
        sizes.stripped = Some(cut.stripped.len() as u64);
        let mut parts = Vec::new();
        for p in &cut.parts {
            let (pt, sha) = upload_bytes(c, tmp, &p.decoded, None)?;
            parts.push(json!({"part": p.path, "ticket": pt, "size": p.decoded.len(), "sha256": sha}));
            sizes.parts.push(p.decoded.len() as u64);
        }
        body["parts"] = json!(parts);
        Ok(())
    })();
    match r {
        Ok(()) => Ok(sizes),
        Err(e) => {
            for size in sizes.all().filter(|s| *s > 0) {
                i3cm_tickets::forgotten("i3cm-imap", "another upload of the same mail failed", size);
            }
            Err(e)
        }
    }
}

/// Forgets the tickets of a body after `mail:import` answered: all of them
/// when the mail was not taken (duplicate, refusal), else only the stripped
/// copy, which mail reads without consuming it.
fn forget_after(entry: &Entry, sizes: &Sizes) {
    match entry.status {
        Status::Imported => {
            if let Some(s) = sizes.stripped {
                i3cm_tickets::forgotten("i3cm-imap", "stripped copy, read by mail without consuming", s);
            }
        }
        Status::Duplicate => sizes.all().for_each(|s| i3cm_tickets::forgotten("i3cm-imap", "duplicate", s)),
        _ => sizes.all().for_each(|s| i3cm_tickets::forgotten("i3cm-imap", "mail:import refused", s)),
    }
}

/// Groups UIDs (ascending) so that one fetch holds at most [`FETCH_BYTES`]
/// and at most `batch` messages.
fn fetch_groups(uids: &[u32], sizes: &BTreeMap<u32, u64>, batch: usize) -> Vec<Vec<u32>> {
    let mut out: Vec<Vec<u32>> = Vec::new();
    let mut sum = 0;
    for &u in uids {
        let s = sizes.get(&u).copied().unwrap_or(0);
        match out.last_mut() {
            Some(g) if g.len() < batch.max(1) && sum + s <= FETCH_BYTES => {
                g.push(u);
                sum += s;
            }
            _ => {
                out.push(vec![u]);
                sum = s;
            }
        }
    }
    out
}

enum Import {
    Done(Entry),
    /// Network or server trouble: stop the run, nothing recorded.
    Infra(String),
    /// Refused for reasons that hold for every message (token, rights).
    Stop(String),
}

/// Refusals that are final for this message: booked as skipped.
fn final_refusal(error_id: &str) -> bool {
    matches!(error_id, "mail.too_many_parts" | "mail.too_large")
}

fn import(c: &Client, body: &serde_json::Value, key: &str, bytes: u64) -> Import {
    let t0 = Instant::now();
    let r = c.module_op("mail", "import", body, key, None);
    let ms = t0.elapsed().as_millis() as u64;
    let entry = |status, mail: Option<String>, attachments, note: String| Import::Done(Entry { status, mail, attachments, bytes, ms, note });
    match r {
        Ok(rep) => {
            let v = rep.body.get("result").unwrap_or(&rep.body);
            let dup = v.get("duplicate").and_then(|d| d.as_bool()).unwrap_or(false);
            entry(
                if dup { Status::Duplicate } else { Status::Imported },
                v.get("mail").and_then(|m| m.as_str()).map(String::from),
                v.get("attachments").and_then(|x| x.as_array()).map(|x| x.len()).unwrap_or(0),
                if rep.replay { "replay".into() } else { String::new() },
            )
        }
        Err(Error::Infra(m)) => Import::Infra(redact(&m)),
        Err(e @ Error::Auth { .. }) => Import::Stop(redact(&e.to_string())),
        // Two imports of the same mail at once: the core's uniqueness check
        // answers the later one (mail 0.4.1); the mail is stored once.
        Err(Error::Refused { error_id, params, .. })
            if error_id == "integrity.not_unique" && params.get("type").and_then(|t| t.as_str()) == Some("mail:Mail") && params.get("attribute").and_then(|t| t.as_str()) == Some("contentHash") =>
        {
            entry(Status::Duplicate, params.get("existing").and_then(|e| e.as_str()).map(String::from), 0, error_id)
        }
        Err(Error::Refused { error_id, params, .. }) if error_id == "mail.duplicate" => {
            entry(Status::Duplicate, params.get("existing").and_then(|e| e.as_str()).map(String::from), 0, error_id)
        }
        Err(Error::Refused { ref error_id, .. }) if final_refusal(error_id) => entry(Status::Skipped, None, 0, error_id.clone()),
        Err(e) => entry(Status::Failed, None, 0, redact(&e.to_string()).chars().take(400).collect()),
    }
}

#[derive(Default)]
struct Totals {
    n: u64,
    bytes: u64,
    counts: BTreeMap<String, u64>,
    stopped: bool,
    infra: bool,
    last_failure: Option<String>,
    streak: u32,
}

type ImapSession = imap::Session<imap::Connection>;
/// A fetched message: raw bytes, INTERNALDATE, flags.
type Fetched = (Vec<u8>, Option<String>, Vec<String>);

/// What every folder of a run shares.
struct Run<'a> {
    client: Option<&'a Client>,
    args: &'a Args,
    def: &'a MailboxDef,
}

fn run_folder(session: &mut ImapSession, run: &Run, folder_raw: &str, folder: &str, state: &mut State, t: &mut Totals) {
    let (c, a, def) = (run.client, run.args, run.def);
    let mb = match session.examine(folder_raw) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("i3cm-imap: examine {folder}: {e}; folder left out");
            return;
        }
    };
    let uv = mb.uid_validity.unwrap_or(0);
    let fs = state.folders.entry(folder.to_string()).or_default();
    if fs.uid_validity != 0 && fs.uid_validity != uv {
        eprintln!("i3cm-imap: {folder}: UIDVALIDITY changed ({} → {uv}); the folder starts again", fs.uid_validity);
        fs.done.clear();
        fs.new_after = None;
    }
    fs.uid_validity = uv;
    let mut all: Vec<u32> = match session.uid_search("ALL") {
        Ok(s) => s.into_iter().collect(),
        Err(e) => {
            eprintln!("i3cm-imap: search {folder}: {e}; folder left out");
            return;
        }
    };
    all.sort_unstable();
    if a.new_only {
        keep_new(&mut all, fs);
    }
    let todo: Vec<u32> = pending(&all, &fs.done).into_iter().take(a.max.saturating_sub(t.n as usize)).collect();
    eprintln!("i3cm-imap: {} / {folder}: {} messages, {} handled before, {} to do now{}", def.name, all.len(), fs.done.len(), todo.len(), if a.dry_run { " (dry run)" } else { "" });
    let target = a.target.clone().unwrap_or(Target::Mailbox(String::new()));
    let limit = target.limit();
    let tkey = target.key_part();
    for chunk in todo.chunks(a.batch) {
        let set: Vec<String> = chunk.iter().map(|u| u.to_string()).collect();
        // Sizes first: oversized messages are not downloaded at all.
        let sizes: BTreeMap<u32, u64> = match session.uid_fetch(set.join(","), "(UID RFC822.SIZE)") {
            Ok(f) => f.iter().filter_map(|m| Some((m.uid?, m.size? as u64))).collect(),
            Err(e) => {
                eprintln!("i3cm-imap: fetch sizes failed ({e}); stopping, state is saved");
                t.infra = true;
                return;
            }
        };
        let (fit, big): (Vec<u32>, Vec<u32>) = chunk.iter().partition(|u| sizes.get(u).copied().unwrap_or(0) <= limit);
        for uid in big {
            let size = sizes.get(&uid).copied().unwrap_or(0);
            book(state, folder, uid, Entry { status: Status::Deferred, mail: None, attachments: 0, bytes: size, ms: 0, note: format!("larger than {} MiB; more than the importer holds", limit >> 20) }, a, t);
        }
        for group in fetch_groups(&fit, &sizes, a.batch) {
            let set: Vec<String> = group.iter().map(|u| u.to_string()).collect();
            let fetched = match session.uid_fetch(set.join(","), "(UID INTERNALDATE FLAGS BODY.PEEK[])") {
                Ok(f) => f,
                Err(e) => {
                    eprintln!("i3cm-imap: fetch failed ({e}); stopping, state is saved");
                    t.infra = true;
                    return;
                }
            };
            let mut by_uid: BTreeMap<u32, Fetched> = BTreeMap::new();
            for f in fetched.iter() {
                if let (Some(uid), Some(body)) = (f.uid, f.body()) {
                    let flags = f.flags().iter().map(|fl| fl.to_string()).collect();
                    by_uid.insert(uid, (body.to_vec(), f.internal_date().map(|d| d.to_rfc3339()), flags));
                }
            }
            drop(fetched);
            for uid in group {
                let Some((raw, received, flags)) = by_uid.remove(&uid) else {
                    eprintln!("{folder} uid {uid}: not returned by the server");
                    continue;
                };
                if t.bytes + raw.len() as u64 > a.max_bytes {
                    eprintln!("i3cm-imap: byte limit reached; stopping");
                    t.stopped = true;
                    return;
                }
                let entry = match c {
                    None => Entry { status: Status::Skipped, mail: None, attachments: 0, bytes: raw.len() as u64, ms: 0, note: "dry run".into() },
                    Some(c) => {
                        let mkey = message_key(&tkey, &def.name, folder, uv, uid);
                        let mut body = import_body(&target, &raw, received, folder, &flags);
                        let up = match target {
                            Target::Mailbox(_) => upload_message(c, &a.state.with_extension("upload.tmp"), &raw, &mut body).map(Some),
                            Target::Room(_) => Ok(None),
                        };
                        let done = match up {
                            Ok(sizes) => {
                                let done = import(c, &body, &mkey, raw.len() as u64);
                                if let (Import::Done(e), Some(sizes)) = (&done, &sizes) {
                                    forget_after(e, sizes);
                                }
                                done
                            }
                            Err(Error::Infra(m)) => Import::Infra(redact(&m)),
                            Err(e @ Error::Auth { .. }) => Import::Stop(redact(&e.to_string())),
                            Err(e) => Import::Done(Entry { status: Status::Failed, mail: None, attachments: 0, bytes: raw.len() as u64, ms: 0, note: format!("upload: {}", redact(&e.to_string()).chars().take(380).collect::<String>()) }),
                        };
                        match done {
                            Import::Done(e) => e,
                            Import::Infra(m) => {
                                eprintln!("i3cm-imap: {folder} uid {uid}: server unreachable or account's upload limit reached ({m}); stopping, state is saved");
                                t.infra = true;
                                return;
                            }
                            Import::Stop(m) => {
                                eprintln!("i3cm-imap: {folder} uid {uid}: refused ({m}); stopping, state is saved");
                                t.stopped = true;
                                return;
                            }
                        }
                    }
                };
                t.bytes += raw.len() as u64;
                book(state, folder, uid, entry, a, t);
                if t.stopped {
                    return;
                }
            }
        }
    }
}

fn book(state: &mut State, folder: &str, uid: u32, entry: Entry, a: &Args, t: &mut Totals) {
    eprintln!("{folder} uid {uid}: {:?} {} bytes, {} attachments, {} ms {}", entry.status, entry.bytes, entry.attachments, entry.ms, entry.note);
    t.n += 1;
    *t.counts.entry(format!("{:?}", entry.status).to_lowercase()).or_default() += 1;
    let failed = (entry.status == Status::Failed).then(|| entry.note.split(':').next().unwrap_or("").to_string());
    t.streak = if failed.is_some() && failed == t.last_failure { t.streak + 1 } else if failed.is_some() { 1 } else { 0 };
    t.last_failure = failed;
    if a.dry_run {
        return;
    }
    state.folders.entry(folder.to_string()).or_default().done.insert(uid, entry);
    if let Err(e) = state.save(&a.state) {
        die(&format!("cannot save state: {e}"));
    }
    if t.streak >= SAME_FAILURE_STOP {
        eprintln!("i3cm-imap: {} messages in a row failed the same way; stopping, state is saved", t.streak);
        t.stopped = true;
    }
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let a = parse_args(&argv).unwrap_or_else(|e| die(&e));
    let core = (!a.server.is_empty() && !a.token_file.as_os_str().is_empty()).then(|| Client::from_token_file(&a.server, &a.token_file).unwrap_or_else(|e| die(&format!("token file: {e}"))));
    let def = match (&a.target, &core) {
        (Some(Target::Mailbox(id)), Some(c)) if a.mailboxes.as_os_str().is_empty() => {
            let o = c.get(&format!("/v1/objects/{id}")).unwrap_or_else(|e| die(&format!("mailbox {id}: {e}")));
            let parts = o.body["parts"].as_array().cloned().unwrap_or_default();
            let attrs = parts.iter().find(|p| p["type"] == "mail:Mailbox").map(|p| p["attributes"].clone()).unwrap_or_else(|| die(&format!("{id} is no mail:Mailbox")));
            mailbox_def_of(id, &attrs).unwrap_or_else(|e| die(&e))
        }
        _ => {
            let defs: Vec<MailboxDef> = serde_json::from_slice(&std::fs::read(&a.mailboxes).unwrap_or_else(|e| die(&format!("mailboxes: {e}"))))
                .unwrap_or_else(|e| die(&format!("mailboxes: {e}")));
            defs.into_iter().find(|d| d.name == a.mailbox).unwrap_or_else(|| die("mailbox not found"))
        }
    };
    if !def.tls {
        die("mailbox without TLS refused: only IMAPS with certificate check is supported");
    }
    let secrets = i3cm_core_client::load_secrets(&a.secrets).unwrap_or_else(|e| die(&e));
    let password = i3cm_core_client::password_for(&secrets, &def.secret_ref, &def.server, a.mailboxes.as_os_str().is_empty()).unwrap_or_else(|e| die(&e));
    drop(secrets);
    // The import goes on with a client only outside a dry run.
    let client = if a.dry_run { None } else { core };

    let _lock = StateLock::take(&a.state).unwrap_or_else(|e| die(&e));
    let mut state = State::load(&a.state).unwrap_or_else(|e| die(&e));
    let tkey = a.target.as_ref().map(|t| t.key_part()).unwrap_or_default();
    if !state.mailbox.is_empty() && (state.mailbox != def.name || (!a.dry_run && state.target != tkey)) {
        die("state file belongs to another mailbox or target; use a new state file");
    }
    state.version = 2;
    state.mailbox = def.name.clone();
    if !a.dry_run {
        state.target = tkey;
    }

    let client_imap = imap::ClientBuilder::new(def.server.as_str(), def.port)
        .tls_kind(imap::TlsKind::Rust)
        .connect()
        .unwrap_or_else(|e| die(&format!("connect {}: {e}", def.server)));
    let mut session = client_imap.login(&def.account, &password).map_err(|(e, _)| e).unwrap_or_else(|e| die(&format!("login: {e}")));
    drop(password);

    // (raw name for EXAMINE, decoded name for state and mail)
    let folders: Vec<(String, String)> = if a.all_folders {
        let names = session.list(Some(""), Some("*")).unwrap_or_else(|e| die(&format!("list: {e}")));
        let special_parents: Vec<String> = names
            .iter()
            .filter(|n| n.attributes().iter().any(|a| matches!(a, imap_proto::NameAttribute::Trash | imap_proto::NameAttribute::Junk)))
            .map(|n| folder_name(n.name(), n.delimiter()))
            .collect();
        let mut v: Vec<(String, String)> = names
            .iter()
            .filter_map(|n| {
                let dec = folder_name(n.name(), n.delimiter());
                (!skip_folder(n.attributes(), &dec, a.include_trash, &special_parents)).then(|| (n.name().to_string(), dec))
            })
            .collect();
        // INBOX first, then by name.
        v.sort_by_key(|(_, d)| (d != "INBOX", d.clone()));
        v
    } else {
        a.folders.iter().map(|f| (f.clone(), f.clone())).collect()
    };

    let started = Instant::now();
    let mut t = Totals::default();
    let run = Run { client: client.as_ref(), args: &a, def: &def };
    for (raw, dec) in &folders {
        if t.stopped || t.infra || t.n as usize >= a.max {
            break;
        }
        run_folder(&mut session, &run, raw, dec, &mut state, &mut t);
    }
    let _ = session.logout();
    let secs = started.elapsed().as_secs_f64().max(0.001);
    println!(
        "{}",
        json!({
            "mailbox": def.name, "folders": folders.iter().map(|(_, d)| d).collect::<Vec<_>>(), "handled_now": t.n,
            "bytes": t.bytes, "seconds": (secs * 10.0).round() / 10.0,
            "per_minute": ((t.n as f64 / secs * 60.0) * 10.0).round() / 10.0,
            "counts": t.counts, "stopped": t.stopped, "infra": t.infra,
        })
    );
    if t.stopped {
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use std::time::Duration;

    fn e(s: Status) -> Entry {
        Entry { status: s, mail: None, attachments: 0, bytes: 0, ms: 0, note: String::new() }
    }

    #[test]
    fn pending_skips_done_and_retries_failed_and_deferred() {
        let mut done = BTreeMap::new();
        done.insert(1, e(Status::Imported));
        done.insert(2, e(Status::Failed));
        done.insert(3, e(Status::Duplicate));
        done.insert(4, e(Status::Skipped));
        done.insert(5, e(Status::Deferred));
        assert_eq!(pending(&[1, 2, 3, 4, 5, 6], &done), vec![2, 5, 6]);
    }

    #[test]
    fn message_key_depends_on_target_and_is_stable() {
        let k = message_key("mailbox:m1", "a@b", "INBOX", 7, 1);
        assert_eq!(k.len(), 32);
        assert_eq!(k, message_key("mailbox:m1", "a@b", "INBOX", 7, 1));
        assert_ne!(k, message_key("room:r1", "a@b", "INBOX", 7, 1));
        assert_ne!(k, message_key("mailbox:m1", "a@b", "INBOX", 8, 1));
    }

    #[test]
    fn folder_names_are_decoded() {
        assert_eq!(folder_name("INBOX", Some("/")), "INBOX");
        assert_eq!(folder_name("Entw&APw-rfe", Some("/")), "Entwürfe");
        assert_eq!(folder_name("INBOX.Gel&APY-scht", Some(".")), "INBOX/Gelöscht");
        assert_eq!(folder_name("A&-B", None), "A&B");
        assert_eq!(folder_name("&ZeVnLIqe-", Some("/")), "日本語");
    }

    #[test]
    fn trash_and_noselect_are_left_out() {
        use imap_proto::NameAttribute as A;
        assert!(skip_folder(&[A::NoSelect], "x", true, &[]));
        assert!(skip_folder(&[A::Trash], "Deleted", false, &[]));
        assert!(!skip_folder(&[A::Trash], "Deleted", true, &[]));
        assert!(skip_folder(&[], "INBOX/Spam", false, &[]));
        assert!(!skip_folder(&[], "INBOX/Rechnungen", false, &[]));
        // below trash: by name, or below a folder the server marks as trash
        assert!(skip_folder(&[], "Papierkorb/RECHNUNGEN 1", false, &[]));
        assert!(skip_folder(&[], "Deleted/2024", false, &["Deleted".into()]));
        assert!(!skip_folder(&[], "Deletedx/2024", false, &["Deleted".into()]));
    }

    #[test]
    fn body_follows_target() {
        let b = import_body(&Target::Mailbox("m1".into()), b"x", Some("2026-01-01T00:00:00+00:00".into()), "INBOX/Rechnungen", &["\\Seen".into()]);
        assert_eq!(b["mailbox"], "m1");
        assert_eq!(b["folder"], "INBOX/Rechnungen");
        assert_eq!(b["flags"][0], "\\Seen");
        assert!(b.get("base64").is_none(), "mail 0.3c: the original goes as a ticket");
        let b = import_body(&Target::Room("r1".into()), b"x", None, "INBOX", &[]);
        assert_eq!(b["room"], "r1");
        assert_eq!(b["base64"], "eA==");
        assert!(b.get("folder").is_none() && b.get("flags").is_none(), "mail 0.2 shape");
    }

    #[test]
    fn import_outcomes() {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let body = json!({});
        m.answer("POST /v1/modules/mail/ops/import", 200, r#"{"mail":"m1","attachments":[{"id":"a"}]}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Imported, attachments: 1, .. })));
        m.answer("POST /v1/modules/mail/ops/import", 200, r#"{"mail":"m1","duplicate":true}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Duplicate, .. })));
        m.answer("POST /v1/modules/mail/ops/import", 400, r#"{"error_id":"mail.duplicate","params":{"existing":"m0"}}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Duplicate, mail: Some(ref x), .. }) if x == "m0"));
        m.answer("POST /v1/modules/mail/ops/import", 409, r#"{"error_id":"integrity.not_unique","params":{"type":"mail:Mail","attribute":"contentHash","existing":"m9"}}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Duplicate, mail: Some(ref x), .. }) if x == "m9"));
        m.answer("POST /v1/modules/mail/ops/import", 409, r#"{"error_id":"integrity.not_unique","params":{"type":"base:Person","attribute":"email"}}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Failed, .. })), "other uniqueness is no duplicate");
        m.answer("POST /v1/modules/mail/ops/import", 400, r#"{"error_id":"mail.too_many_parts"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Skipped, .. })));
        m.answer("POST /v1/modules/mail/ops/import", 400, r#"{"error_id":"mail.bad_message"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Failed, .. })));
        m.answer("POST /v1/modules/mail/ops/import", 401, r#"{"error_id":"auth.invalid_token"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Stop(_)));
        m.answer("POST /v1/modules/mail/ops/import", 503, "", false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Infra(_)));
    }

    #[test]
    fn old_state_format_is_refused() {
        let p = std::env::temp_dir().join(format!("imap-old-{}.json", std::process::id()));
        std::fs::write(&p, r#"{"mailbox":"x","folder":"INBOX","uid_validity":1,"done":{}}"#).unwrap();
        assert!(State::load(&p).is_err());
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn state_roundtrip() {
        let p = std::env::temp_dir().join(format!("imap-state-{}.json", std::process::id()));
        let mut s = State { version: 2, mailbox: "m".into(), target: "mailbox:x".into(), ..Default::default() };
        s.folders.entry("INBOX".into()).or_default().done.insert(5, e(Status::Imported));
        s.save(&p).unwrap();
        let l = State::load(&p).unwrap();
        assert_eq!(l.folders["INBOX"].done[&5].status, Status::Imported);
        let _ = std::fs::remove_file(&p);
    }

    #[test]
    fn plain_imap_is_refused_by_default_definition() {
        let d: MailboxDef = serde_json::from_str(r#"{"name":"n","server":"s","port":993,"account":"a","secretRef":"r"}"#).unwrap();
        assert!(d.tls, "TLS unless the definition says otherwise");
        let d: MailboxDef = serde_json::from_str(r#"{"name":"n","server":"s","port":143,"account":"a","secretRef":"r","tls":false}"#).unwrap();
        assert!(!d.tls);
    }

    #[test]
    fn the_connection_comes_from_the_mailbox_object() {
        let d = mailbox_def_of("m1", &json!({"name": "Info", "server": "imap.example.org", "account": "info@example.org", "credentialRef": "info"})).unwrap();
        assert_eq!((d.name.as_str(), d.server.as_str(), d.port, d.account.as_str(), d.secret_ref.as_str(), d.tls), ("m1", "imap.example.org", 993, "info@example.org", "info", true));
        let d = mailbox_def_of("m1", &json!({"server": "imap.example.org:1993", "account": "a", "credentialRef": "r", "access": "imap-password"})).unwrap();
        assert_eq!((d.name.as_str(), d.port), ("m1", 1993));
        assert!(mailbox_def_of("m1", &json!({"server": "s", "account": "a", "credentialRef": "r", "access": "davmail"})).is_err());
        assert!(mailbox_def_of("m1", &json!({"server": "s", "account": "a", "credentialRef": "r", "connection": "c1"})).is_err());
        for bad in ["::1", "[::1]:993", "2001:db8::1", "s:0", ":993", "s:", "imaps://s"] {
            assert!(mailbox_def_of("m1", &json!({"server": bad, "account": "a", "credentialRef": "r"})).is_err(), "{bad}");
        }
        assert!(mailbox_def_of("m1", &json!({"server": "s", "account": "a"})).is_err(), "no credentialRef");
        assert!(mailbox_def_of("m1", &json!({"server": "s:x", "account": "a", "credentialRef": "r"})).is_err());
    }

    #[test]
    fn mailbox_file_is_needed_only_without_a_target_mailbox() {
        let v = |s: &str| s.split(' ').map(String::from).collect::<Vec<_>>();
        assert!(parse_args(&v("--secrets s --state st --server http://c --token-file t --target-mailbox m1")).is_ok());
        assert!(parse_args(&v("--secrets s --state st --server http://c --token-file t --room r1")).is_err());
        assert!(parse_args(&v("--secrets s --state st --server http://c --token-file t --room r1 --mailboxes f --mailbox n")).is_ok());
        assert!(parse_args(&v("--secrets s --state st --dry-run")).is_err());
        assert!(parse_args(&v("--secrets s --state st --dry-run --server http://c --token-file t --target-mailbox m1")).is_ok());
        assert!(parse_args(&v("--secrets s --state st --dry-run --target-mailbox m1")).is_err());
    }

    #[test]
    fn fetch_groups_bound_bytes_and_count() {
        let sizes: BTreeMap<u32, u64> = [(1, 10 << 20), (2, 50 << 20), (3, 100 << 20), (4, 1), (5, 1), (6, 1)].into_iter().collect();
        let g = fetch_groups(&[1, 2, 3, 4, 5, 6], &sizes, 2);
        assert_eq!(g, vec![vec![1, 2], vec![3], vec![4, 5], vec![6]]);
    }

    #[test]
    fn small_message_goes_as_one_upload() {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let tmp = std::env::temp_dir().join(format!("imap-up-{}.tmp", std::process::id()));
        let mut body = import_body(&Target::Mailbox("mb".into()), b"", None, "INBOX", &[]);
        let sizes = upload_message(&c, &tmp, b"Subject: x\r\n\r\nhi", &mut body).unwrap();
        assert_eq!(sizes, Sizes { original: 16, stripped: None, parts: vec![] });
        assert!(body["ticket"].as_str().unwrap().starts_with("tk_"));
        assert!(body.get("upload").is_none() && body.get("base64").is_none());
        assert!(body.get("stripped").is_none() && body.get("parts").is_none());
        assert!(!tmp.exists(), "temporary file removed");
    }

    #[test]
    fn large_message_goes_with_stripped_and_parts() {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let tmp = std::env::temp_dir().join(format!("imap-big-{}.tmp", std::process::id()));
        let data: Vec<u8> = (0..(13usize << 20)).map(|i| (i % 253) as u8).collect();
        let enc = base64::engine::general_purpose::STANDARD.encode(&data);
        let raw = format!("Subject: big\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Type: text/plain\r\n\r\nsee attachment\r\n--b\r\nContent-Type: application/zip\r\nContent-Transfer-Encoding: base64\r\n\r\n{enc}\r\n--b--\r\n");
        assert!(raw.len() > big::ORIGINAL_LIMIT);
        let mut body = import_body(&Target::Mailbox("mb".into()), b"", None, "INBOX", &[]);
        let sizes = upload_message(&c, &tmp, raw.as_bytes(), &mut body).unwrap();
        assert_eq!((sizes.stripped.is_some(), sizes.parts.len()), (true, 1));
        assert!(body["ticket"].as_str().unwrap().starts_with("tk_") && body["stripped"].as_str().unwrap().starts_with("tk_"));
        let parts = body["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 1);
        assert_eq!(parts[0]["part"], "2");
        assert_eq!(parts[0]["size"], data.len());
        let sid = body["stripped"].as_str().unwrap();
        let stripped = m.assembled(sid);
        assert!(stripped.len() < 200, "stripped keeps headers only: {}", stripped.len());
        assert_eq!(m.assembled(parts[0]["ticket"].as_str().unwrap()), data);
        assert!(parts[0].get("upload").is_none() && parts[0]["sha256"].as_str().unwrap().len() == 64);
        assert_eq!(m.assembled(body["ticket"].as_str().unwrap()).len(), raw.len());
        // after the import: the stripped copy is forgotten; a duplicate forgets all three
        let e = |status| Entry { status, mail: None, attachments: 0, bytes: 0, ms: 0, note: String::new() };
        let ((), said) = i3cm_tickets::capture(|| forget_after(&e(Status::Imported), &sizes));
        assert_eq!(said, [format!("i3cm-imap: ticket forgotten: stripped copy, read by mail without consuming; {} bytes", sizes.stripped.unwrap())]);
        let ((), said) = i3cm_tickets::capture(|| forget_after(&e(Status::Duplicate), &sizes));
        assert_eq!(said.len(), 3);
        assert!(said.iter().all(|l| l.contains("duplicate") && !l.contains("tk_")));
    }

    #[test]
    fn new_only_state_survives_and_old_states_load() {
        let old = r#"{"uid_validity":7,"done":{}}"#;
        let f: FolderState = serde_json::from_str(old).unwrap();
        assert_eq!(f.new_after, None);
        let f = FolderState { uid_validity: 7, done: BTreeMap::new(), new_after: Some(42) };
        let back: FolderState = serde_json::from_str(&serde_json::to_string(&f).unwrap()).unwrap();
        assert_eq!(back.new_after, Some(42));
        let mut fs = FolderState::default();
        let mut all = vec![3, 5, 9];
        keep_new(&mut all, &mut fs);
        assert!(all.is_empty(), "first run: baseline only");
        assert_eq!(fs.new_after, Some(9));
        let mut all = vec![3, 5, 9, 10, 12];
        keep_new(&mut all, &mut fs);
        assert_eq!(all, vec![10, 12], "later: only what arrived");
        let mut empty = FolderState::default();
        let mut none: Vec<u32> = vec![];
        keep_new(&mut none, &mut empty);
        assert_eq!(empty.new_after, Some(0), "an empty folder takes everything that comes");
    }
}
