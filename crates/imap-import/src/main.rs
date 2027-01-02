//! i3cm-imap: the IMAP importer drone.
//!
//! Opens the folders of one mailbox **read-only** (EXAMINE, BODY.PEEK: no
//! flags are set, nothing is moved or deleted) and hands every message to the
//! operation `mail:import` of an i3cm instance. It remembers per folder the
//! UIDVALIDITY and every UID it handled, so a second run (after an abort as
//! well) skips what is done. One importer per state file (lock file).
//!
//! Target: `--target-mailbox ID` (mail 0.3c: `{mailbox, ticket, receivedAt,
//! folder, flags, messageId}`; `folderUse` from mail 0.27) or `--room ID` (mail 0.2: `{room, base64,
//! receivedAt}`). Messages above the limit of the target wait as `deferred`
//! and are tried again on every run.
//!
//! The original goes alone, whatever its size: mail cuts a large one with the
//! cutting drone and answers `cut: "pending"`. A mail that does not take
//! originals above 16 MiB yet answers `mail.too_large`: the message is booked
//! `deferred`, tried again after a day, and the run goes on. `messageId` is
//! the message's `Message-ID` without angle brackets, read from the fetched
//! message; mail uses it only to find a message. Messages an earlier version
//! booked as skipped with `mail.too_large` or `mail.too_many_parts` are tried
//! again, at most 20 a run.
//!
//! The connection (IMAP server, account, credential reference) comes from the
//! `mail:Mailbox` named by `--target-mailbox`; `server` is `host` or
//! `host:port` (993 by default). `imapSecurity` (`"tls"` or `"starttls"`,
//! mail 0.16) chooses implicit TLS or STARTTLS on any port; without it
//! `starttls: true` asks for STARTTLS, and otherwise port 143 uses STARTTLS
//! and every other port implicit TLS. Any other `imapSecurity` refuses the
//! mailbox; plain text is never used. Without a target mailbox (mail
//! 0.2 `--room`, or a dry run without `--server` and `--token-file`) a local `--mailboxes` file with `--mailbox
//! NAME` names it instead. The password is read from the secrets file by
//! reference and never printed. A target mailbox whose switch `fetch` is
//! `false` (mail 0.24) ends the run at once, before any IMAP login, with exit
//! code 0; a missing switch or `true` means fetch.
//!
//! usage: i3cm-imap --secrets FILE [--mailboxes FILE --mailbox NAME]
//!                  [--folder F]... | [--folders all [--include-trash] [--skip-junk]]
//!                  --server URL --token-file FILE (--target-mailbox ID | --room ID)
//!                  --state FILE [--max N] [--batch 20] [--max-bytes BYTES] [--max-uploads 3]
//!                  [--dry-run] [--new-only]
//!
//! Special folders go to mail under fixed names: `Trash`, `Drafts`, `Junk`,
//! by their attribute (RFC 6154) or, without one, by a short list of common
//! names; folders below them keep their path under the fixed name. The state
//! stays at the server's names. `--folders all` leaves trash out (unless
//! `--include-trash`) and takes junk and drafts (junk not with `--skip-junk`).
//!
//! `folderUse` (mail 0.27) goes with `import` and `addSource` only when the
//! server names the folder's role: the folder INBOX is always `inbox`;
//! otherwise its own attribute (`\Sent`, `\Drafts`, `\Trash`, `\Junk`,
//! `\Archive`, `\All`, in that priority whatever the order in LIST); never
//! from a name alone, never for `\Flagged`. `direction` is never sent: a folder
//! proves no direction.
//!
//! `--new-only` leaves alone what a folder held when the first such run saw
//! it and takes only messages that arrived later (for a standing run next to
//! a mailbox that was imported only in part).
//!
//! Into a mailbox, every file goes as a pickup ticket. Each ticket is kept in
//! the message's entry of the state file (mode 600) from the moment its
//! upload gave it, with `folder`, `flags`, `receivedAt` and `folderUse` as
//! first sent: a
//! repeat after a break sends the same body under the same key and uploads
//! only what is missing. The key never changes: the first
//! `idempotency.conflict` books nothing, the message waits 15 minutes and
//! the same body goes again under the same key; the second books it as a
//! duplicate. After `mail.duplicate` the importer records where it found the
//! message as well (`mail:addSource`, origin `imap`). A message is uploaded
//! anew at most `--max-uploads` times (default 3) in 24 hours, a failed one
//! as well.
//!
//! The token file is read again every 60 s and after a refused token; the
//! first request of the run (`GET /v1/drones/me`) acknowledges the token, and
//! a new one is confirmed the same way (see `i3cm-token`). With no token
//! accepted the importer waits up to 120 s for a new token file, saves its
//! state and ends with exit code 4.

use base64::Engine;
use i3cm_core_client::{idempotency_key, sha256_file, write_private, Error, StateLock};
use i3cm_token::Client;
use i3cm_tickets::{redact, Ticket};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// mail 0.2 refuses originals above 25 MiB; mail 0.3c takes uploads. The
/// importer holds one message in memory, so it stops somewhere.
const LIMIT_V02: u64 = 25 << 20;
const LIMIT_V03: u64 = 512 << 20;
/// Messages fetched together hold at most this many bytes (one larger
/// message is fetched alone).
const FETCH_BYTES: u64 = 64 << 20;
/// Five failures in a row with the same error: the cause is not the message.
const SAME_FAILURE_STOP: u32 = 5;
/// New uploads of one message in a day, by default.
const MAX_UPLOADS: usize = 3;
const DAY: i64 = 24 * 3600;
/// `idempotency.conflict`: a call with another body holds the message's key
/// (the core keeps the answers of successful calls only), or still runs.
/// The first conflict waits this long and sends the same body once more
/// under the same key; the second books the message as a duplicate. A new
/// key would only risk a second mail.
const CONFLICT_WAIT: i64 = 15 * 60;

/// How the importer names itself to mail (`origin` of `import` and
/// `addSource`; mail reads it at `import` since 0.16, an older one ignores
/// it).
const ORIGIN: &str = "imap";
/// Answers that hold for every message of the target (mail's delivery
/// contract, class `stop`): the run stops, the message keeps its tickets.
const STOP_IDS: &[&str] = &["mail.not_importer", "mail.not_a_mailbox", "dms.channel_retired", "mail.no_room"];
/// Class `wait` for the whole target (a paused channel, a module waiting for
/// its upgrade): the run ends without a failure, the message keeps its
/// tickets and goes again with the same body under the same key after
/// [`PAUSE_WAIT`].
const PAUSE_IDS: &[&str] = &["dms.channel_paused", "module.upgrade_pending"];
const PAUSE_WAIT: i64 = 10 * 60;
/// `mail.not_importer` on `addSource` may be a protected room (a later mail
/// answers `room.protected` there): tried this often on the ladder of
/// [`later`] before the duplicate is booked without its source.
const SOURCE_TRIES: u32 = 24;
/// Passing answers (classes `retry` and `wait` for one message): nothing
/// stored, the key free again. Never final: the tickets stay, the same body
/// goes again under the same key after [`later`].
const AGAIN_IDS: &[&str] = &["order.aborted", "order.retry", "tenant.busy", "version.changed", "idempotency.in_progress", "lock.held"];
/// Refusals of the ticket itself: a new upload, the same key (as
/// `ticket.invalid`).
const REUPLOAD_IDS: &[&str] = &["upload.not_found", "upload.consumed"];

/// The wait after the `n`-th passing answer in a row: 2, 4, 8, … minutes,
/// at most an hour (a lock holds up to an hour).
fn later(n: u32) -> i64 {
    (120 << n.saturating_sub(1).min(5)).min(3600)
}
/// The kernel's refusal of a write into a protected room (kernel
/// 0.13.0-beta.6): temporary. The message is neither failed nor uploaded
/// again: its tickets stay and it goes again after [`protected_wait`]. A
/// ticket that expires during a long protection is answered
/// `ticket.invalid`: then the same message is uploaded once more and goes
/// under the same key.
const PROTECTED: &str = "room.protected";
/// The first wait of a message refused with [`PROTECTED`].
const PROTECTED_WAIT: i64 = 15 * 60;

/// The wait after the `n`-th [`PROTECTED`] in a row: 15, 30, then 60
/// minutes.
fn protected_wait(n: u32) -> i64 {
    (PROTECTED_WAIT << n.saturating_sub(1).min(2)).min(3600)
}
/// Messages an earlier version booked as skipped for their size or parts,
/// tried again in one run at most.
const REQUEUE_PER_RUN: usize = 20;
/// The notes of those entries.
const REQUEUED_NOTES: &[&str] = &["mail.too_large", "mail.too_many_parts"];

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
    /// STARTTLS instead of implicit TLS on any port (`"starttls": true`);
    /// port 143 uses it anyway; plain text is never used. `imap_security`
    /// comes first.
    #[serde(default, deserialize_with = "flag_of")]
    starttls: bool,
    /// `"tls"` (implicit TLS) or `"starttls"`, on any port; comes before
    /// `starttls` and the port. Any other value refuses the mailbox.
    #[serde(rename = "imapSecurity", default, deserialize_with = "security_of")]
    imap_security: Option<String>,
}

/// `starttls` as it is written: `true` or `"true"` ask for STARTTLS;
/// anything else (absent, `false`, other text) does not, and never makes the
/// whole file unreadable.
fn flag_of<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    let v = serde_json::Value::deserialize(d)?;
    Ok(v.as_bool() == Some(true) || v.as_str().map(str::trim) == Some("true"))
}

/// `imapSecurity` as it is written: a string (absent when empty), or the
/// JSON of anything else, refused later as an unknown value.
fn security_of<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(security_value(&serde_json::Value::deserialize(d)?))
}

fn security_value(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) if s.trim().is_empty() => None,
        serde_json::Value::String(s) => Some(s.trim().to_string()),
        other => Some(other.to_string()),
    }
}

/// Whether the mailbox's switch `fetch` stops fetching: only `false` does;
/// a missing switch or `true` means fetch.
fn fetch_switched_off(a: &serde_json::Value) -> bool {
    a["fetch"].as_bool() == Some(false)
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
    let starttls = a["starttls"].as_bool() == Some(true) || s("starttls") == "true";
    let imap_security = security_value(&a["imapSecurity"]);
    Ok(MailboxDef { name: id.to_string(), server: host, port, account, secret_ref, tls: true, starttls, imap_security })
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Imported,
    Duplicate,
    Skipped,
    /// Too large for the target today; tried again on every run.
    Deferred,
    Failed,
    /// Neither imported nor failed: tickets wait for their call, or the
    /// message waits until its `retry_at`.
    Pending,
}

/// What an entry holds for a call of `mail:import` that is not settled: the
/// tickets and the parts of the body that may change between rounds.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Held {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ticket: Option<Ticket>,
    /// A stripped copy and large parts, as earlier versions sent them with
    /// a large message: read from an old state file only, never sent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stripped: Option<Ticket>,
    #[serde(default, skip_serializing_if = "is_zero")]
    stripped_size: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    parts: Vec<HeldPart>,
    #[serde(default)]
    folder: String,
    #[serde(default)]
    flags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    received_at: Option<String>,
    /// `folderUse` as first sent (mail 0.27); none in entries of earlier
    /// versions, which go again without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    folder_use: Option<String>,
    /// When the uploads of the last 24 hours started (seconds since 1970).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    uploads: Vec<i64>,
    /// Not before this time (seconds since 1970).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_at: Option<i64>,
    /// Set by i3cm-imap 0.8 and earlier after `idempotency.conflict` (the
    /// next call went under a second key). Still read, so such a state file
    /// loads; never used for a key and not written again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    second_key: bool,
    /// [`PROTECTED`] refusals in a row: the wait grows.
    #[serde(default, skip_serializing_if = "no_protected")]
    protected: u32,
    /// `idempotency.conflict` answers so far (see [`CONFLICT_WAIT`]).
    #[serde(default, skip_serializing_if = "no_protected")]
    conflicts: u32,
    /// Passing answers in a row ([`AGAIN_IDS`]): the wait grows.
    #[serde(default, skip_serializing_if = "no_protected")]
    again: u32,
    /// The mail that `mail.duplicate` named, while its `addSource` is still
    /// to be called (an earlier call got a passing answer).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_of: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct HeldPart {
    part: String,
    ticket: Ticket,
    size: u64,
    sha256: String,
}

fn no_protected(n: &u32) -> bool {
    *n == 0
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl Held {
    /// Sizes of the tickets held: the original (`raw` bytes), the stripped
    /// copy, the parts.
    fn sizes(&self, raw: u64) -> Vec<u64> {
        let mut v = Vec::new();
        if self.ticket.is_some() {
            v.push(raw);
        }
        if self.stripped.is_some() {
            v.push(self.stripped_size);
        }
        v.extend(self.parts.iter().map(|p| p.size));
        v
    }

    /// Forgets a stripped copy and parts an earlier version held: the
    /// original goes alone now.
    fn drop_cut(&mut self) {
        if self.stripped.is_some() {
            i3cm_tickets::forgotten("i3cm-imap", "stripped copy of an earlier version, no longer sent", self.stripped_size);
        }
        for p in &self.parts {
            i3cm_tickets::forgotten("i3cm-imap", "part of an earlier version, no longer sent", p.size);
        }
        self.stripped = None;
        self.stripped_size = 0;
        self.parts.clear();
    }

    /// Forgets every ticket held, with a line each.
    fn forget(&mut self, why: &str, raw: u64) {
        for size in self.sizes(raw) {
            i3cm_tickets::forgotten("i3cm-imap", why, size);
        }
        self.ticket = None;
        self.stripped = None;
        self.stripped_size = 0;
        self.parts.clear();
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    held: Option<Held>,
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
    /// The target took nothing for now ([`PAUSE_IDS`]): no run logs in to
    /// the IMAP server before this time (seconds since 1970); after it, a
    /// run sends only messages that hold a ticket until one goes in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    paused_until: Option<i64>,
    /// Why, for the JSON line.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    paused_why: String,
}

impl State {
    /// Whether the pause still holds at `now`.
    fn pause_holds(&self, now: i64) -> bool {
        self.paused_until.is_some_and(|t| now < t)
    }

    /// After a pause: whether the run sends only messages that hold a
    /// ticket (the probe). Without any such message the pause is over.
    fn probe_only(&self) -> bool {
        self.paused_until.is_some() && self.folders.values().any(|f| f.done.values().any(holds_ticket))
    }
}

/// A pending entry that holds the ticket of its original.
fn holds_ticket(e: &Entry) -> bool {
    e.status == Status::Pending && e.held.as_ref().is_some_and(|h| h.ticket.is_some())
}

impl State {
    fn load(path: &Path) -> Result<State, String> {
        // No file: a fresh state. A file that cannot be read is an error
        // (exit code 2), not a new start that would import everything again.
        let b = match std::fs::read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(State { version: 2, ..Default::default() }),
            Err(e) => return Err(format!("state file {}: {e}", path.display())),
        };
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
    skip_junk: bool,
    server: String,
    token_file: PathBuf,
    target: Option<Target>,
    state: PathBuf,
    max: usize,
    batch: usize,
    max_bytes: u64,
    max_uploads: usize,
    dry_run: bool,
    new_only: bool,
    /// Seconds to open the TCP connection.
    connect_timeout: u64,
    /// Seconds a read or write on the socket may stall (TLS handshake
    /// included) before it fails.
    io_timeout: u64,
}

/// Defaults of `--connect-timeout` and `--io-timeout`.
const CONNECT_TIMEOUT: u64 = 30;
const IO_TIMEOUT: u64 = 120;

/// Implicit TLS (IMAPS) or STARTTLS: `imapSecurity` first (`"tls"` even on
/// port 143), then `starttls: true`, then the port (143 STARTTLS, every other
/// implicit TLS). An unknown `imapSecurity` is an error, never plain text.
fn implicit_tls(def: &MailboxDef) -> Result<bool, String> {
    match def.imap_security.as_deref() {
        Some("tls") => Ok(true),
        Some("starttls") => Ok(false),
        Some(x) => Err(format!("mailbox {}: imapSecurity {x:?} refused: only \"tls\" or \"starttls\" (never plain text)", def.name)),
        None => Ok(def.port != 143 && !def.starttls),
    }
}

/// The TLS connector with the system's root certificates (or those of
/// `SSL_CERT_FILE` / `SSL_CERT_DIR`), as the imap crate builds it; a store
/// that cannot be read is an error, not a panic.
fn tls_connector() -> Result<rustls_connector::RustlsConnector, String> {
    use rustls_connector::rustls::{ClientConfig, RootCertStore};
    let certs = rustls_connector::rustls_native_certs::load_native_certs().map_err(|e| format!("root certificates (system store, SSL_CERT_FILE, SSL_CERT_DIR): {e}"))?;
    let mut roots = RootCertStore::empty();
    for c in certs {
        let _ = roots.add(c);
    }
    if roots.is_empty() {
        return Err("no root certificates: the system store is empty; set SSL_CERT_FILE or SSL_CERT_DIR".into());
    }
    Ok(ClientConfig::builder().with_root_certificates(roots).with_no_client_auth().into())
}

/// Opens the IMAP connection with timeouts: a stalled connect, TLS handshake
/// or answer becomes an error instead of a hang. Implicit TLS, STARTTLS on
/// port 143 or when the mailbox asks for it ([`implicit_tls`]); never plain
/// text; the certificate is
/// checked against the system's roots (`SSL_CERT_FILE` / `SSL_CERT_DIR`
/// replace them).
fn connect_imap(host: &str, port: u16, implicit_tls: bool, connect: Duration, io: Duration) -> Result<imap::Client<imap::Connection>, String> {
    use std::net::{TcpStream, ToSocketAddrs};
    eprintln!("i3cm-imap: connecting to {host}:{port} ({})", if implicit_tls { "IMAPS" } else { "STARTTLS" });
    let addrs: Vec<_> = (host, port).to_socket_addrs().map_err(|e| format!("resolve {host}: {e}"))?.collect();
    let mut last = format!("resolve {host}: no address");
    let mut tcp = None;
    for a in &addrs {
        match TcpStream::connect_timeout(a, connect) {
            Ok(t) => {
                tcp = Some(t);
                break;
            }
            Err(e) => last = format!("connect {host}:{port}: {e}"),
        }
    }
    let tcp = tcp.ok_or(last)?;
    tcp.set_read_timeout(Some(io)).and_then(|_| tcp.set_write_timeout(Some(io))).map_err(|e| format!("socket timeouts: {e}"))?;
    let tls = |tcp: TcpStream| -> Result<imap::Connection, String> {
        let connector = tls_connector()?;
        match connector.connect(host, tcp) {
            Ok(s) => Ok(Box::new(s)),
            // a read that timed out in the middle of the handshake
            Err(rustls_connector::HandshakeError::WouldBlock(_)) => Err(silent(host, port, io, "TLS handshake")),
            Err(rustls_connector::HandshakeError::Failure(e)) => Err(io_error(host, port, io, "TLS handshake", &e)),
        }
    };
    if implicit_tls {
        let mut c = imap::Client::new(tls(tcp)?);
        c.read_greeting().map_err(|e| match e {
            imap::Error::Io(e) => io_error(host, port, io, "greeting", &e),
            e => format!("greeting of {host}:{port}: {e}"),
        })?;
        return Ok(c);
    }
    // STARTTLS by hand: the imap crate has no command before login.
    let mut tcp = tcp;
    let greeting = read_line(&mut tcp).map_err(|e| io_error(host, port, io, "greeting", &e))?;
    if !greeting_ok(&greeting) {
        return Err(format!("greeting of {host}:{port}: not OK"));
    }
    std::io::Write::write_all(&mut tcp, b"a0 STARTTLS\r\n").map_err(|e| io_error(host, port, io, "STARTTLS", &e))?;
    for _ in 0..100 {
        let line = read_line(&mut tcp).map_err(|e| io_error(host, port, io, "STARTTLS", &e))?;
        if let Some(rest) = line.strip_prefix("a0 ") {
            if !status_ok(rest) {
                return Err(format!("{host}:{port} refuses STARTTLS"));
            }
            let mut c = imap::Client::new(tls(tcp)?);
            // the greeting came before the upgrade
            c.greeting_read = true;
            return Ok(c);
        }
    }
    Err(format!("STARTTLS at {host}:{port}: no answer"))
}

/// A server that did not answer within the socket's time.
fn silent(host: &str, port: u16, io: Duration, step: &str) -> String {
    format!("no answer from {host}:{port} within {} s ({step})", io.as_secs())
}

/// An I/O error of one step of opening the connection; a timed-out read or
/// write (os error 11 and the like) reads as no answer.
fn io_error(host: &str, port: u16, io: Duration, step: &str, e: &std::io::Error) -> String {
    match e.kind() {
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut => silent(host, port, io, step),
        _ => format!("{step} at {host}:{port}: {e}"),
    }
}

/// The first whitespace token of `s` is `word`, in any case.
fn first_is(s: &str, word: &str) -> bool {
    s.split_whitespace().next().is_some_and(|t| t.eq_ignore_ascii_case(word))
}

/// A greeting that lets STARTTLS follow: `* OK …` in any case (not
/// `* PREAUTH`, not `* BYE`).
fn greeting_ok(line: &str) -> bool {
    line.strip_prefix('*').is_some_and(|rest| rest.starts_with(' ') && first_is(rest, "OK"))
}

/// The status of a tagged response, after the tag: `OK` as a whole word,
/// in any case (`OKAY` is no OK).
fn status_ok(rest: &str) -> bool {
    first_is(rest, "OK")
}

/// One line of the server before TLS (at most 8 KiB), read byte by byte so
/// nothing of the TLS stream after it is taken.
fn read_line(s: &mut std::net::TcpStream) -> std::io::Result<String> {
    use std::io::Read;
    let mut line = Vec::new();
    let mut b = [0u8; 1];
    while line.len() < 8192 {
        if s.read(&mut b)? == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "connection closed"));
        }
        if b[0] == b'\n' {
            return Ok(String::from_utf8_lossy(&line).trim_end_matches('\r').to_string());
        }
        line.push(b[0]);
    }
    Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "line too long"))
}

fn die(msg: &str) -> ! {
    eprintln!("i3cm-imap: {msg}");
    std::process::exit(if i3cm_token::no_token() { i3cm_token::EXIT_NO_TOKEN } else { 2 })
}

/// The client for the core: the timer reads the token file again while the
/// run lasts, and the run's first request acknowledges the token. Ends with
/// exit code 4 when no token is accepted.
fn start_client(server: &str, token_file: &Path) -> Client {
    let c = Client::from_token_file(server, token_file).unwrap_or_else(|e| die(&format!("token file: {e}")));
    c.acknowledge();
    if c.no_token_left() {
        std::process::exit(i3cm_token::EXIT_NO_TOKEN);
    }
    c
}

fn parse_args(v: &[String]) -> Result<Args, String> {
    let mut a = Args {
        mailboxes: PathBuf::new(),
        secrets: PathBuf::new(),
        mailbox: String::new(),
        folders: Vec::new(),
        all_folders: false,
        include_trash: false,
        skip_junk: false,
        server: String::new(),
        token_file: PathBuf::new(),
        target: None,
        state: PathBuf::new(),
        max: usize::MAX,
        batch: 20,
        max_bytes: u64::MAX,
        max_uploads: MAX_UPLOADS,
        dry_run: false,
        new_only: false,
        connect_timeout: CONNECT_TIMEOUT,
        io_timeout: IO_TIMEOUT,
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
            "--skip-junk" => {
                a.skip_junk = true;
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
            "--max-uploads" => a.max_uploads = num(&val)?.max(1) as usize,
            "--connect-timeout" => a.connect_timeout = num(&val)?.max(1),
            "--io-timeout" => a.io_timeout = num(&val)?.max(1),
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
fn keep_new(all: &mut Vec<u32>, fs: &mut FolderState, probe: bool) {
    let after = *fs.new_after.get_or_insert(all.last().copied().unwrap_or(0));
    // after a pause a message that holds a ticket stays, whatever its UID:
    // it is the probe
    all.retain(|u| *u > after || (probe && fs.done.get(u).is_some_and(holds_ticket)));
}

/// The messages of a folder to take now, from those due (`due`,
/// ascending): after a pause (`probe`) only the ones that hold a ticket,
/// picked before the budget is applied, so due messages without one in
/// front cannot crowd the probe out.
fn select(due: Vec<u32>, done: &BTreeMap<u32, Entry>, budget: usize, probe: bool) -> Vec<u32> {
    due.into_iter().filter(|u| !probe || done.get(u).is_some_and(holds_ticket)).take(budget).collect()
}

/// After a run that began in the probe: whether the pause is over because
/// no probe could go (the message left its folder, its folder is not in
/// the run). A run that ended early (infrastructure, a stop, a pause)
/// leaves it. At worst one upload sets the pause again.
fn pause_over_after_run(probe_at_start: bool, attempted: bool, ended_early: bool) -> bool {
    probe_at_start && !attempted && !ended_early
}

/// An entry an earlier version skipped for its size or its parts.
fn requeued(e: &Entry) -> bool {
    e.status == Status::Skipped && REQUEUED_NOTES.contains(&e.note.as_str())
}

/// UIDs not yet handled (deferred, failed and pending ones once their time
/// has come), ascending. Of the entries an earlier version skipped for their
/// size or parts, at most `requeue` come again; the caller counts those it
/// takes against its budget.
fn pending(all: &[u32], done: &BTreeMap<u32, Entry>, now: i64, requeue: usize) -> Vec<u32> {
    let mut left = requeue;
    all.iter()
        .copied()
        .filter(|u| {
            done.get(u)
                .map(|e| match e.status {
                    Status::Deferred | Status::Failed | Status::Pending => e.held.as_ref().and_then(|h| h.retry_at).is_none_or(|t| now >= t),
                    _ if requeued(e) && left > 0 => {
                        left -= 1;
                        true
                    }
                    _ => false,
                })
                .unwrap_or(true)
        })
        .collect()
}

/// The `Message-ID` of a message without angle brackets, from its header
/// block (folded lines joined); `None` when there is none or it is not a
/// plain one (printable ASCII without spaces, at most 995 bytes).
fn message_id(raw: &[u8]) -> Option<String> {
    let head = &raw[..raw.len().min(256 << 10)];
    let mut value: Option<String> = None;
    for line in head.split(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            break;
        }
        if line[0] == b' ' || line[0] == b'\t' {
            if let Some(v) = value.as_mut() {
                v.push_str(&String::from_utf8_lossy(line));
            }
            continue;
        }
        if value.is_some() {
            break;
        }
        if line.len() >= 11 && line[..11].eq_ignore_ascii_case(b"message-id:") {
            value = Some(String::from_utf8_lossy(&line[11..]).into_owned());
        }
    }
    let v = value?;
    let v = v.trim();
    let id = match (v.find('<'), v.find('>')) {
        (Some(a), Some(b)) if a < b => &v[a + 1..b],
        _ => v,
    };
    let id = id.trim();
    (!id.is_empty() && id.len() <= 995 && id.bytes().all(|b| b.is_ascii_graphic() && b != b'<' && b != b'>')).then(|| id.to_string())
}

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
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

/// A special folder (RFC 6154) that mail knows under a fixed name.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Special {
    Trash,
    Drafts,
    Junk,
}

impl Special {
    /// The name mail gets for it.
    fn name(self) -> &'static str {
        match self {
            Special::Trash => "Trash",
            Special::Drafts => "Drafts",
            Special::Junk => "Junk",
        }
    }

    /// By the folder's own attribute.
    fn of_attrs(attrs: &[imap_proto::NameAttribute]) -> Option<Special> {
        use imap_proto::NameAttribute as A;
        attrs.iter().find_map(|a| match a {
            A::Trash => Some(Special::Trash),
            A::Drafts => Some(Special::Drafts),
            A::Junk => Some(Special::Junk),
            _ => None,
        })
    }

    /// By the name of one level, for a folder without attribute: only these
    /// names, case ignored.
    fn of_name(level: &str) -> Option<Special> {
        match level.trim().to_lowercase().as_str() {
            "trash" | "deleted items" | "gelöschte elemente" | "papierkorb" => Some(Special::Trash),
            "drafts" | "entwürfe" => Some(Special::Drafts),
            "junk" | "spam" | "junk-e-mail" => Some(Special::Junk),
            _ => None,
        }
    }
}

/// `folderUse` of mail 0.27: the role the server names for the folder
/// itself, a fact rather than a guess. The folder INBOX (fixed by the IMAP
/// protocol, case ignored) is always `inbox`, whatever attributes it has.
/// Otherwise only the folder's own attribute (RFC 6154) counts, by a fixed
/// priority whatever the order in LIST: sent, drafts, trash, junk,
/// archives, all. Never a name from the list of common names, never
/// `\Flagged`, never the attribute of a folder above.
fn folder_use(name: &str, attrs: &[imap_proto::NameAttribute]) -> Option<&'static str> {
    use imap_proto::NameAttribute as A;
    if name.eq_ignore_ascii_case("INBOX") {
        return Some("inbox");
    }
    const ORDER: [&str; 6] = ["sent", "drafts", "trash", "junk", "archives", "all"];
    attrs
        .iter()
        .filter_map(|a| match a {
            A::Sent => Some("sent"),
            A::Drafts => Some("drafts"),
            A::Trash => Some("trash"),
            A::Junk => Some("junk"),
            A::Archive => Some("archives"),
            A::All => Some("all"),
            _ => None,
        })
        .min_by_key(|u| ORDER.iter().position(|o| o == u))
}

/// A folder as LIST shows it: the raw name (for EXAMINE), the decoded one.
struct Listed {
    raw: String,
    name: String,
    noselect: bool,
    special: Option<Special>,
    /// [`folder_use`] from its own attributes.
    folder_use: Option<&'static str>,
}

/// The name a folder goes to mail under: a special folder and everything
/// below it under the fixed name (`INBOX/Spam` → `Junk`, `Junk/Alt` →
/// `Junk/Alt`), any other folder under the server's name. A level is special
/// by its own attribute (at any depth), or, without one, by its name; the
/// outermost special level counts. By name, trash and junk count at any
/// depth, drafts only at the top or right below INBOX (`Projects/Drafts`
/// may be anything).
fn mail_folder(name: &str, listed: &[Listed]) -> (String, Option<Special>) {
    let levels: Vec<&str> = name.split('/').collect();
    for k in 1..=levels.len() {
        let path = levels[..k].join("/");
        let top = k == 1 || (k == 2 && levels[0].eq_ignore_ascii_case("INBOX"));
        let by_name = Special::of_name(levels[k - 1]).filter(|s| *s != Special::Drafts || top);
        let special = listed.iter().find(|l| l.name == path).and_then(|l| l.special).or(by_name);
        if let Some(s) = special {
            let rest = &levels[k..];
            return (if rest.is_empty() { s.name().to_string() } else { format!("{}/{}", s.name(), rest.join("/")) }, Some(s));
        }
    }
    (name.to_string(), None)
}

/// One folder of a run: the raw name for EXAMINE, the name the state and the
/// keys use (the server's), and the name mail gets.
#[derive(Debug, PartialEq)]
struct Planned {
    raw: String,
    name: String,
    mail: String,
    /// `folderUse` for mail, when the server names the folder's role.
    folder_use: Option<&'static str>,
}

/// The folders of `--folders all`: the selectable ones, INBOX first, then by
/// name. Trash and what lies below it only with `include_trash`; junk and
/// what lies below it not with `skip_junk`; drafts always.
fn plan_all(listed: &[Listed], include_trash: bool, skip_junk: bool) -> Vec<Planned> {
    let mut v: Vec<Planned> = listed
        .iter()
        .filter(|l| !l.noselect)
        .filter_map(|l| {
            let (mail, special) = mail_folder(&l.name, listed);
            let skip = match special {
                Some(Special::Trash) => !include_trash,
                Some(Special::Junk) => skip_junk,
                _ => false,
            };
            (!skip).then(|| Planned { raw: l.raw.clone(), name: l.name.clone(), mail, folder_use: l.folder_use })
        })
        .collect();
    v.sort_by_key(|p| (p.name != "INBOX", p.name.clone()));
    v
}

/// Folders named with `--folder`: taken as asked, under the name given for
/// the state; mail gets the fixed name of a special folder.
fn plan_named(folders: &[String], listed: &[Listed]) -> Vec<Planned> {
    folders
        .iter()
        .map(|f| {
            let found = listed.iter().find(|l| &l.raw == f || &l.name == f);
            let decoded = found.map_or(f.as_str(), |l| l.name.as_str());
            // the attribute from LIST; INBOX also when LIST did not answer
            let role = found.map_or_else(|| folder_use(decoded, &[]), |l| l.folder_use);
            Planned { raw: f.clone(), name: f.clone(), mail: mail_folder(decoded, listed).0, folder_use: role }
        })
        .collect()
}

/// The body of `mail:import`. For a mailbox the original goes as pickup
/// ticket `ticket` (filled by [`upload_message`]) with its `messageId`; for a
/// room of mail 0.2 as base64. `folderUse` (mail 0.27) only into a mailbox
/// and only when known; `direction` is never sent (a folder proves no
/// direction: mails can be moved there).
fn import_body(target: &Target, raw: &[u8], received: Option<String>, folder: &str, flags: &[String], folder_use: Option<&str>) -> serde_json::Value {
    let mut body = match target {
        Target::Mailbox(id) => json!({"mailbox": id, "folder": folder, "flags": flags, "origin": ORIGIN}),
        Target::Room(id) => json!({"room": id, "base64": base64::engine::general_purpose::STANDARD.encode(raw)}),
    };
    if let (Target::Mailbox(_), Some(u)) = (target, folder_use) {
        body["folderUse"] = json!(u);
    }
    if let (Target::Mailbox(_), Some(m)) = (target, message_id(raw)) {
        body["messageId"] = json!(m);
    }
    if let Some(r) = received {
        body["receivedAt"] = serde_json::Value::String(r);
    }
    body
}

/// Uploads one file of a message from memory through a private temporary
/// file next to the state; returns the ticket and the SHA-256.
/// `opened` is set when the upload opened a session (a large file): from
/// then on an error may come after the core took parts of it.
fn upload_bytes(c: &Client, tmp: &Path, bytes: &[u8], media_type: Option<&str>, opened: &mut bool) -> Result<(String, String), Error> {
    write_private(tmp, bytes).map_err(|e| Error::Infra(format!("{}: {e}", tmp.display())))?;
    let r = sha256_file(tmp).map_err(|e| Error::Infra(e.to_string())).and_then(|sha| c.upload(tmp, &sha, media_type, None, None, &mut |_| *opened = true).map(|u| (u.ticket, sha)));
    let _ = std::fs::remove_file(tmp);
    if let Err(Error::Infra(m)) = &r {
        i3cm_tickets::interrupted("i3cm-imap", m, bytes.len() as u64);
    }
    r
}

/// Uploads the original when `held` has no ticket for it, whatever its size.
/// `keep` hears the new ticket at once, so the state file names it before
/// the call. `opened` tells whether the upload opened a session.
fn upload_message(c: &Client, tmp: &Path, raw: &[u8], held: &mut Held, opened: &mut bool, keep: &mut dyn FnMut(&Held)) -> Result<(), Error> {
    if held.ticket.is_none() {
        let (t, _) = upload_bytes(c, tmp, raw, Some("message/rfc822"), opened)?;
        held.ticket = Some(t.into());
        keep(held);
    }
    Ok(())
}

/// The ticket of `held` in a body of `mail:import`.
fn put_tickets(body: &mut serde_json::Value, held: &Held) {
    if let Some(t) = &held.ticket {
        body["ticket"] = json!(t.as_str());
    }
}

/// One message into a mailbox: its tickets, the call, and what an answer
/// means for the tickets. `prev` is its entry from an earlier round; `keep`
/// saves an entry before a call that may not come back.
struct Message<'a> {
    target: &'a Target,
    key: &'a str,
    raw: &'a [u8],
    received: Option<String>,
    folder: &'a str,
    flags: &'a [String],
    /// `folderUse` for mail, when the server names the folder's role.
    folder_use: Option<&'a str>,
    /// The mailbox's IMAP account, the `account` of `addSource`.
    account: &'a str,
}

#[allow(clippy::too_many_arguments)]
fn import_message(c: &Client, tmp: &Path, max_uploads: usize, msg: &Message, prev: Option<&Entry>, now: i64, keep: &mut dyn FnMut(&Entry)) -> Import {
    let bytes = msg.raw.len() as u64;
    // A first try takes the body's changing parts from now; later tries the
    // ones first sent, so the body stays the same.
    let mut h = prev.and_then(|e| e.held.clone()).unwrap_or_else(|| Held { folder: msg.folder.to_string(), flags: msg.flags.to_vec(), received_at: msg.received.clone(), folder_use: msg.folder_use.map(String::from), ..Held::default() });
    h.retry_at = None;
    // a flag of an earlier version: the key stays the message's own
    h.second_key = false;
    let protected = std::mem::take(&mut h.protected);
    let again = std::mem::take(&mut h.again);
    // mail.duplicate came before; only the source is left to record
    if let Some(mail) = h.source_of.clone() {
        return add_source(c, msg, mail, Entry { status: Status::Duplicate, mail: None, attachments: 0, bytes, ms: 0, note: "mail.duplicate".into(), held: None }, h, again, now);
    }
    h.uploads.retain(|t| now - t < DAY);
    h.drop_cut();
    let pend = |h: &Held, note: &str| Entry { status: Status::Pending, mail: None, attachments: 0, bytes, ms: 0, note: note.into(), held: Some(h.clone()) };
    let mut renewed = false;
    loop {
        let counted = h.ticket.is_none();
        if counted {
            if h.uploads.len() >= max_uploads {
                h.retry_at = Some(h.uploads[0] + DAY);
                return Import::Done(pend(&h, &format!("{} uploads in 24 hours; deferred", h.uploads.len())));
            }
            // Counted and saved before the upload starts: a crash loop
            // cannot leave an upload per start behind.
            h.uploads.push(now);
            keep(&pend(&h, "uploading"));
        }
        let mut opened = false;
        let up = {
            let mut k = |h: &Held| keep(&pend(h, "uploading"));
            upload_message(c, tmp, msg.raw, &mut h, &mut opened, &mut k)
        };
        // The original's upload left nothing in the core (no connection, or
        // the core said it did not take it, or a stop) and opened no
        // session: the try is taken back, so an outage does not use up the
        // day's uploads. After a session opened, the error may have come on
        // a later part: the try counts.
        let take_back = |h: &mut Held| {
            if counted && h.ticket.is_none() && !opened {
                h.uploads.pop();
            }
        };
        match up {
            Ok(()) => {}
            Err(Error::Infra(m)) => {
                if i3cm_tickets::nothing_stored(&m) {
                    take_back(&mut h);
                }
                return Import::Infra(redact(&m), Some(pend(&h, "upload interrupted")));
            }
            Err(e @ Error::Auth { .. }) => {
                take_back(&mut h);
                return Import::Stop(redact(&e.to_string()), Some(pend(&h, "stopped")));
            }
            Err(e) => {
                h.forget("an upload of the same mail was refused", bytes);
                let note = format!("upload: {}", redact(&e.to_string()).chars().take(380).collect::<String>());
                return Import::Done(Entry { status: Status::Failed, mail: None, attachments: 0, bytes, ms: 0, note, held: failed_held(h, max_uploads) });
            }
        }
        let mut body = import_body(msg.target, msg.raw, h.received_at.clone(), &h.folder, &h.flags, h.folder_use.as_deref());
        put_tickets(&mut body, &h);
        keep(&pend(&h, "sent"));
        let key = msg.key.to_string();
        return match import(c, &body, &key, bytes) {
            // mail knows the message: record where it was found as well
            Import::Done(e) if e.status == Status::Duplicate && matches!(e.note.as_str(), "mail.duplicate" | "integrity.not_unique") && e.mail.is_some() => {
                h.forget("duplicate", bytes);
                let mail = e.mail.clone().unwrap_or_default();
                add_source(c, msg, mail, e, h, 0, now)
            }
            Import::Done(mut e) => {
                match e.status {
                    Status::Imported => {}
                    Status::Duplicate => h.forget("duplicate", bytes),
                    _ => h.forget("mail:import refused", bytes),
                }
                e.held = match e.status {
                    Status::Failed => failed_held(h, max_uploads),
                    // mail does not take it yet: again after a day
                    Status::Deferred => Some(Held { retry_at: Some(now + DAY), ..failed_held(h, max_uploads).unwrap_or_default() }),
                    _ => None,
                };
                Import::Done(e)
            }
            Import::Infra(m, _) => Import::Infra(m, Some(pend(&h, "sent; answer lost"))),
            Import::Stop(m, _) => Import::Stop(m, Some(pend(&h, "stopped"))),
            Import::Pause(m, _) => {
                h.retry_at = Some(now + PAUSE_WAIT);
                Import::Pause(m.clone(), Some(pend(&h, &format!("{}; the same import again later", pause_id(&m)))))
            }
            // The call failed and left its key free: the tickets go (the
            // kernel does not say which one failed), a new upload, the same
            // key, once per round.
            Import::Again(e) if i3cm_core_client::is_ticket_invalid(&e) || REUPLOAD_IDS.contains(&e.error_id()) => {
                h.forget(&format!("{} on the same mail", e.error_id()), bytes);
                if renewed {
                    return Import::Done(pend(&h, &format!("{} twice; next round", e.error_id())));
                }
                renewed = true;
                continue;
            }
            // A protected room: nothing booked, nothing counted; the tickets
            // stay, the same body goes again after a wait.
            Import::Again(e) if e.error_id() == PROTECTED => {
                h.protected = protected + 1;
                h.retry_at = Some(now + protected_wait(h.protected));
                Import::Done(pend(&h, "room.protected; the same import again later"))
            }
            // Passing: nothing stored, the key free; never final.
            Import::Again(e) if AGAIN_IDS.contains(&e.error_id()) => {
                h.again = again + 1;
                h.retry_at = Some(now + later(h.again));
                Import::Done(pend(&h, &format!("{}; the same import again later", e.error_id())))
            }
            // Another body under the key succeeded, or still runs: nothing
            // is booked. The first time the same body once more after a
            // wait; the second time the message is a duplicate (see
            // [`CONFLICT_WAIT`]).
            Import::Again(_) => {
                if h.conflicts == 0 {
                    h.conflicts = 1;
                    h.retry_at = Some(now + CONFLICT_WAIT);
                    Import::Done(pend(&h, "idempotency.conflict; once more after a wait"))
                } else {
                    h.forget("idempotency.conflict twice, the message is in mail under its key", bytes);
                    Import::Done(Entry { status: Status::Duplicate, mail: None, attachments: 0, bytes, ms: 0, note: "idempotency.conflict twice: the message is in mail under its key".into(), held: None })
                }
            }
        };
    }
}

/// What a failed message keeps (its tickets are gone): the uploads of the
/// last 24 hours and the body's changing parts. A message that used up its
/// uploads waits until the oldest is a day old, so a refusal that lasts
/// cannot upload it every round.
fn failed_held(h: Held, max_uploads: usize) -> Option<Held> {
    let retry_at = (h.uploads.len() >= max_uploads).then(|| h.uploads.first().map(|t| t + DAY)).flatten();
    Some(Held { ticket: None, stripped: None, stripped_size: 0, parts: Vec::new(), retry_at, second_key: false, conflicts: 0, again: 0, source_of: None, ..h })
}

/// `mail:addSource {mail, origin, account, path, folder, folderUse?}` after `mail.duplicate`:
/// where the message was found as well. `dup` is the duplicate's entry,
/// `h` what the message holds (its tickets are gone). A passing answer
/// keeps the message pending with the mail named, so only `addSource`
/// goes again; a refusal books the duplicate without the source, with a
/// warning. The key is the message's own, for this operation.
fn add_source(c: &Client, msg: &Message, mail: String, dup: Entry, mut h: Held, again: u32, now: i64) -> Import {
    // `folder` as well (mail 0.27 fills a missing folder from it, never from `path`; an
    // older mail ignores it).
    let mut body = json!({"mail": mail, "origin": ORIGIN, "account": msg.account, "path": h.folder, "folder": h.folder});
    if let Some(u) = &h.folder_use {
        body["folderUse"] = json!(u);
    }
    let key = idempotency_key(&[msg.key, "addSource"]);
    let booked = |note: String| Import::Done(Entry { mail: Some(mail.clone()), note, held: None, ..dup.clone() });
    let pending = |h: &mut Held, why: &str| {
        h.source_of = Some(mail.clone());
        Entry { status: Status::Pending, mail: Some(mail.clone()), attachments: 0, bytes: dup.bytes, ms: dup.ms, note: format!("duplicate; addSource: {why}"), held: Some(Held { ticket: None, stripped: None, stripped_size: 0, parts: Vec::new(), ..h.clone() }) }
    };
    match c.module_op("mail", "addSource", &body, &key, None) {
        Ok(r) => {
            let created = r.body.get("result").unwrap_or(&r.body).get("created").and_then(|x| x.as_bool()).unwrap_or(false);
            booked(format!("{}; source {}", dup.note, if created { "recorded" } else { "known" }))
        }
        Err(Error::Infra(m)) => {
            let e = pending(&mut h, "answer lost");
            Import::Infra(redact(&m), Some(e))
        }
        // By its id first: the core client takes every 403 for a refusal
        // of rights, and the kernel answers a protected room with 403.
        // Passing (a protected room, a lock, a concurrent write, the call
        // still running): only addSource goes again later, on the ladder.
        // `mail.not_importer` may be a protected room too (a later mail
        // answers `room.protected` there): the same, for a while.
        Err(e) if AGAIN_IDS.contains(&e.error_id()) || matches!(e.error_id(), "mail.ambiguous_mailbox" | PROTECTED) || (e.error_id() == "mail.not_importer" && again + 1 < SOURCE_TRIES) => {
            h.again = again + 1;
            h.retry_at = Some(now + later(h.again));
            Import::Done(pending(&mut h, &format!("{}; again later", e.error_id())))
        }
        // the target takes nothing for now: the run ends, addSource later
        Err(e) if PAUSE_IDS.contains(&e.error_id()) => {
            h.retry_at = Some(now + PAUSE_WAIT);
            let p = pending(&mut h, &format!("{}; again later", e.error_id()));
            Import::Pause(redact(&e.to_string()), Some(p))
        }
        // The core keeps only successes under a key: a conflict on this
        // key means an earlier addSource for this message (another body,
        // an earlier version) went through and its answer was lost. The
        // source is there; booked without a warning.
        Err(e) if e.error_id() == "idempotency.conflict" => booked(format!("{}; source recorded by an earlier call", dup.note)),
        // an older mail without the operation: booked at once, see below
        Err(e) if e.error_id() == "module.unknown_operation" => {
            eprintln!("i3cm-imap: WARNING: addSource for mail {mail} refused ({}); the duplicate is booked without the source", redact(&e.to_string()));
            booked(format!("{}; addSource: {}", dup.note, e.error_id()))
        }
        Err(e @ Error::Auth { .. }) => {
            let p = pending(&mut h, "stopped");
            Import::Stop(redact(&e.to_string()), Some(p))
        }
        // refused (`mail.not_importer` after its tries, `mail.bad_params`,
        // `mail.not_a_mail`): the duplicate stands, only the note of the
        // further origin is lost
        Err(e) => {
            eprintln!("i3cm-imap: WARNING: addSource for mail {mail} refused ({}); the duplicate is booked without the source", redact(&e.to_string()));
            booked(format!("{}; addSource: {}", dup.note, e.error_id()))
        }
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
    /// Network or server trouble: stop the run; the entry keeps what it holds.
    Infra(String, Option<Entry>),
    /// Refused for reasons that hold for every message (token, rights).
    Stop(String, Option<Entry>),
    /// `ticket.invalid`, `idempotency.conflict` or a passing answer: the
    /// caller decides.
    Again(Error),
    /// The target takes nothing for now (a paused channel, a module waiting
    /// for its upgrade): the run ends without a failure; the entry keeps
    /// what it holds.
    Pause(String, Option<Entry>),
}

/// The note of a message mail does not take yet for its size.
const TOO_LARGE: &str = "mail.too_large: mail takes no original of this size yet; tried again in a day";

fn import(c: &Client, body: &serde_json::Value, key: &str, bytes: u64) -> Import {
    let t0 = Instant::now();
    let r = c.module_op("mail", "import", body, key, None);
    let ms = t0.elapsed().as_millis() as u64;
    let entry = |status, mail: Option<String>, attachments, note: String| Import::Done(Entry { status, mail, attachments, bytes, ms, note, held: None });
    match r {
        Ok(rep) => {
            let v = rep.body.get("result").unwrap_or(&rep.body);
            let dup = v.get("duplicate").and_then(|d| d.as_bool()).unwrap_or(false);
            // A large mail waits for the cutting drone.
            let cut = v.get("cut").and_then(|c| c.as_str()).map(|c| format!("cut {c}"));
            let note = [rep.replay.then(|| "replay".to_string()), cut].into_iter().flatten().collect::<Vec<_>>().join("; ");
            entry(
                if dup { Status::Duplicate } else { Status::Imported },
                v.get("mail").and_then(|m| m.as_str()).map(String::from),
                v.get("attachments").and_then(|x| x.as_array()).map(|x| x.len()).unwrap_or(0),
                note,
            )
        }
        Err(Error::Infra(m)) => Import::Infra(redact(&m), None),
        // a protected room (400 up to kernel 0.13.0-beta.6, 403 from beta.7):
        // never a refusal of rights
        Err(e) if e.error_id() == PROTECTED => Import::Again(e),
        // the target takes nothing: stop, or wait as a whole
        Err(e) if STOP_IDS.contains(&e.error_id()) => Import::Stop(redact(&e.to_string()), None),
        Err(e) if PAUSE_IDS.contains(&e.error_id()) => Import::Pause(redact(&e.to_string()), None),
        Err(e @ Error::Auth { .. }) => Import::Stop(redact(&e.to_string()), None),
        // Passing (the call under the key still running after the client's
        // own repeats, a lock, a busy kernel): the same body again later.
        Err(e) if i3cm_core_client::is_ticket_invalid(&e) || e.error_id() == "idempotency.conflict" || AGAIN_IDS.contains(&e.error_id()) || REUPLOAD_IDS.contains(&e.error_id()) => Import::Again(e),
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
        // A mail before the cutting path: the message waits, the run goes on.
        Err(Error::Refused { ref error_id, .. }) if error_id == "mail.too_large" => entry(Status::Deferred, None, 0, TOO_LARGE.into()),
        // Final for this message; not the note of an earlier version, so it
        // is not tried again.
        Err(Error::Refused { ref error_id, .. }) if error_id == "mail.too_many_parts" => entry(Status::Skipped, None, 0, format!("{error_id}: final")),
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
    /// The target takes nothing for now (`dms.channel_paused`,
    /// `module.upgrade_pending`).
    paused: Option<String>,
    /// After a pause: only messages that hold a ticket go, until one is
    /// answered.
    probe: bool,
    /// A probe message got an answer in this run.
    attempted: bool,
    last_failure: Option<String>,
    streak: u32,
    /// Entries of an earlier version still to try again in this run.
    requeue: usize,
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

/// One folder: its server's name keys the state and the messages, its mail
/// name and `folderUse` go to mail.
fn run_folder(session: &mut ImapSession, run: &Run, plan: &Planned, state: &mut State, t: &mut Totals) {
    let (folder_raw, folder, mail_folder, role) = (plan.raw.as_str(), plan.name.as_str(), plan.mail.as_str(), plan.folder_use);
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
        keep_new(&mut all, fs, t.probe);
    }
    // after a pause: only messages with a ticket until one answers
    let todo = select(pending(&all, &fs.done, now(), t.requeue), &fs.done, a.max.saturating_sub(t.n as usize), t.probe);
    // Only the entries taken now count against the budget of the run.
    t.requeue -= todo.iter().filter(|u| fs.done.get(u).is_some_and(requeued)).count().min(t.requeue);
    let as_mail = if mail_folder != folder { format!(" (to mail as {mail_folder})") } else { String::new() };
    eprintln!("i3cm-imap: {} / {folder}{as_mail}: {} messages, {} handled before, {} to do now{}", def.name, all.len(), fs.done.len(), todo.len(), if a.dry_run { " (dry run)" } else { "" });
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
            book(state, folder, uid, Entry { status: Status::Deferred, mail: None, attachments: 0, bytes: size, ms: 0, note: format!("larger than {} MiB; more than the importer holds", limit >> 20), held: None }, a, t);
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
                    None => Entry { status: Status::Skipped, mail: None, attachments: 0, bytes: raw.len() as u64, ms: 0, note: "dry run".into(), held: None },
                    Some(c) => {
                        let mkey = message_key(&tkey, &def.name, folder, uv, uid);
                        let done = match target {
                            Target::Mailbox(_) => {
                                let prev = state.folders.get(folder).and_then(|f| f.done.get(&uid)).cloned();
                                let msg = Message { target: &target, key: &mkey, raw: &raw, received, folder: mail_folder, flags: &flags, folder_use: role, account: &def.account };
                                let mut keep = |e: &Entry| {
                                    state.folders.entry(folder.to_string()).or_default().done.insert(uid, e.clone());
                                    if let Err(err) = state.save(&a.state) {
                                        die(&format!("cannot save state: {err}"));
                                    }
                                };
                                import_message(c, &a.state.with_extension("upload.tmp"), a.max_uploads, &msg, prev.as_ref(), now(), &mut keep)
                            }
                            Target::Room(_) => import(c, &import_body(&target, &raw, received, mail_folder, &flags, None), &mkey, raw.len() as u64),
                        };
                        match outcome(done, state, folder, uid, raw.len() as u64, a, t, now()) {
                            Some(e) => e,
                            None => return,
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

/// What an import's outcome means for the run: the entry to book, or
/// `None` when the run ends (the entry is saved then). A pause is kept in
/// the state file; a message that goes in ends a pause.
#[allow(clippy::too_many_arguments)]
fn outcome(done: Import, state: &mut State, folder: &str, uid: u32, bytes: u64, a: &Args, t: &mut Totals, now: i64) -> Option<Entry> {
    let e = match done {
        Import::Done(e) => e,
        Import::Infra(m, held) => {
            eprintln!("i3cm-imap: {folder} uid {uid}: server unreachable or account's upload limit reached ({m}); stopping, state is saved");
            keep_held(state, folder, uid, held, a);
            t.infra = true;
            return None;
        }
        Import::Stop(m, held) => {
            eprintln!("i3cm-imap: {folder} uid {uid}: refused ({m}); stopping, state is saved");
            keep_held(state, folder, uid, held, a);
            t.stopped = true;
            return None;
        }
        Import::Pause(m, held) => {
            eprintln!("i3cm-imap: {folder} uid {uid}: the target takes nothing for now ({m}); the run ends, no run logs in before {} minutes have passed, state is saved", PAUSE_WAIT / 60);
            state.paused_until = Some(now + PAUSE_WAIT);
            state.paused_why = pause_id(&m);
            if held.is_none() && !a.dry_run {
                if let Err(err) = state.save(&a.state) {
                    die(&format!("cannot save state: {err}"));
                }
            }
            keep_held(state, folder, uid, held, a);
            t.paused = Some(pause_id(&m));
            return None;
        }
        Import::Again(e) if e.error_id() == PROTECTED => {
            let n = state.folders.get(folder).and_then(|f| f.done.get(&uid)).and_then(|e| e.held.as_ref()).map_or(0, |h| h.protected) + 1;
            Entry {
                status: Status::Pending,
                mail: None,
                attachments: 0,
                bytes,
                ms: 0,
                note: "room.protected; the same import again later".into(),
                held: Some(Held { retry_at: Some(now + protected_wait(n)), protected: n, ..Held::default() }),
            }
        }
        // passing, with the older room contract (no tickets): again later
        Import::Again(e) if AGAIN_IDS.contains(&e.error_id()) => Entry {
            status: Status::Pending,
            mail: None,
            attachments: 0,
            bytes,
            ms: 0,
            note: format!("{}; the same import again later", e.error_id()),
            held: Some(Held { retry_at: Some(now + later(1)), ..Held::default() }),
        },
        Import::Again(e) => Entry { status: Status::Failed, mail: None, attachments: 0, bytes, ms: 0, note: format!("mail:import: {}", redact(&e.to_string()).chars().take(380).collect::<String>()), held: None },
    };
    if t.probe {
        t.attempted = true;
    }
    if state.paused_until.is_some() {
        // the target answered for this message (not paused): the pause is over
        state.paused_until = None;
        state.paused_why.clear();
        t.probe = false;
    }
    Some(e)
}

/// Saves the entry of a message that stopped the run, if it holds tickets.
fn keep_held(state: &mut State, folder: &str, uid: u32, entry: Option<Entry>, a: &Args) {
    let Some(e) = entry else { return };
    state.folders.entry(folder.to_string()).or_default().done.insert(uid, e);
    if let Err(err) = state.save(&a.state) {
        die(&format!("cannot save state: {err}"));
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

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Exit code of a lock held by another run on the state file: try later
/// (as `EX_TEMPFAIL`), unlike a state file that is not usable (2).
const EXIT_LOCKED: i32 = 75;

/// The exit code of a failed [`StateLock::take`].
fn lock_exit(msg: &str) -> i32 {
    if msg.starts_with("another importer works on") {
        EXIT_LOCKED
    } else {
        2
    }
}

/// The error id of a pause message (`HTTP 409 dms.channel_paused: …` →
/// `dms.channel_paused`), for the state and the JSON line.
fn pause_id(m: &str) -> String {
    m.split(':').next().and_then(|h| h.split_whitespace().last()).unwrap_or("").to_string()
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.first().map(String::as_str) == Some("--version") {
        println!("i3cm-imap {VERSION}");
        return;
    }
    let a = parse_args(&argv).unwrap_or_else(|e| die(&e));
    eprintln!("i3cm-imap {VERSION}");
    let core = (!a.server.is_empty() && !a.token_file.as_os_str().is_empty()).then(|| start_client(&a.server, &a.token_file));
    // The target mailbox in the core: the source of the connection without a
    // --mailboxes file, and of the switch `fetch` in either case.
    let from_file = !a.mailboxes.as_os_str().is_empty();
    let target = match (&a.target, &core) {
        (Some(Target::Mailbox(id)), Some(c)) => {
            let read = c.get(&format!("/v1/objects/{id}")).map_err(|e| format!("mailbox {id}: {e}")).and_then(|o| {
                let parts = o.body["parts"].as_array().cloned().unwrap_or_default();
                parts.iter().find(|p| p["type"] == "mail:Mailbox").map(|p| p["attributes"].clone()).ok_or_else(|| format!("{id} is no mail:Mailbox"))
            });
            match read {
                Ok(attrs) => Some((id.clone(), attrs)),
                Err(e) if !from_file => die(&e),
                Err(e) => {
                    eprintln!("i3cm-imap: {e}; its switch fetch is not known, the connection comes from the mailboxes file");
                    None
                }
            }
        }
        _ => None,
    };
    if let Some((id, attrs)) = &target {
        if fetch_switched_off(attrs) {
            // switched off by the mailbox's administrator: no IMAP login, no state touched
            eprintln!("i3cm-imap: mailbox {id}: fetch is switched off (fetch: false); nothing fetched");
            println!("{}", json!({"mailbox": id, "fetch": false, "handled_now": 0}));
            std::process::exit(0);
        }
    }
    let def = match &target {
        Some((id, attrs)) if !from_file => mailbox_def_of(id, attrs).unwrap_or_else(|e| die(&e)),
        _ => {
            let defs: Vec<MailboxDef> = serde_json::from_slice(&std::fs::read(&a.mailboxes).unwrap_or_else(|e| die(&format!("mailboxes: {e}"))))
                .unwrap_or_else(|e| die(&format!("mailboxes: {e}")));
            defs.into_iter().find(|d| d.name == a.mailbox).unwrap_or_else(|| die("mailbox not found"))
        }
    };
    if !def.tls {
        die("mailbox without TLS refused: only IMAPS with certificate check is supported");
    }
    let implicit = implicit_tls(&def).unwrap_or_else(|e| die(&e));
    let secrets = i3cm_core_client::load_secrets(&a.secrets).unwrap_or_else(|e| die(&e));
    let password = i3cm_core_client::password_for(&secrets, &def.secret_ref, &def.server, a.mailboxes.as_os_str().is_empty()).unwrap_or_else(|e| die(&e));
    drop(secrets);
    // The import goes on with a client only outside a dry run.
    let client = if a.dry_run { None } else { core };

    let _lock = StateLock::take(&a.state).unwrap_or_else(|e| {
        eprintln!("i3cm-imap: {e}");
        std::process::exit(lock_exit(&e))
    });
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
    if !a.dry_run && state.pause_holds(now()) {
        // the target took nothing: no IMAP login, no upload before the wait is over
        let until = state.paused_until.unwrap_or(0);
        eprintln!("i3cm-imap: mailbox {}: the target takes nothing for now ({}); no run before {} s have passed", def.name, state.paused_why, until - now());
        println!("{}", json!({"mailbox": def.name, "paused": state.paused_why, "handled_now": 0}));
        std::process::exit(0);
    }

    let client_imap = connect_imap(&def.server, def.port, implicit, Duration::from_secs(a.connect_timeout), Duration::from_secs(a.io_timeout)).unwrap_or_else(|e| die(&e));
    let mut session = client_imap.login(&def.account, &password).map_err(|(e, _)| e).unwrap_or_else(|e| die(&format!("login: {e}")));
    drop(password);

    // Attributes and decoded names from LIST; needed for `--folders all`, and
    // for the fixed names of special folders named with `--folder`.
    let listed: Vec<Listed> = match session.list(Some(""), Some("*")) {
        Ok(names) => names
            .iter()
            .map(|n| Listed {
                raw: n.name().to_string(),
                name: folder_name(n.name(), n.delimiter()),
                noselect: n.attributes().iter().any(|a| matches!(a, imap_proto::NameAttribute::NoSelect)),
                special: Special::of_attrs(n.attributes()),
                folder_use: folder_use(&folder_name(n.name(), n.delimiter()), n.attributes()),
            })
            .collect(),
        Err(e) if !a.all_folders => {
            eprintln!("i3cm-imap: list: {e}; special folders known by their names only");
            Vec::new()
        }
        Err(e) => die(&format!("list: {e}")),
    };
    let folders = if a.all_folders { plan_all(&listed, a.include_trash, a.skip_junk) } else { plan_named(&a.folders, &listed) };

    let started = Instant::now();
    let mut t = Totals { requeue: REQUEUE_PER_RUN, probe: !a.dry_run && state.probe_only(), ..Totals::default() };
    let probe_at_start = t.probe;
    if state.paused_until.is_some() && !t.probe {
        // a pause ended and no message holds a ticket to probe with
        state.paused_until = None;
        state.paused_why.clear();
    }
    let run = Run { client: client.as_ref(), args: &a, def: &def };
    for f in &folders {
        if t.stopped || t.infra || t.paused.is_some() || t.n as usize >= a.max {
            break;
        }
        run_folder(&mut session, &run, f, &mut state, &mut t);
    }
    if pause_over_after_run(probe_at_start, t.attempted, t.stopped || t.infra || t.paused.is_some()) && state.paused_until.is_some() {
        eprintln!("i3cm-imap: no message that holds a ticket came in this run; the pause ends");
        state.paused_until = None;
        state.paused_why.clear();
        if let Err(e) = state.save(&a.state) {
            die(&format!("cannot save state: {e}"));
        }
    }
    let _ = session.logout();
    let secs = started.elapsed().as_secs_f64().max(0.001);
    println!(
        "{}",
        json!({
            "mailbox": def.name, "folders": folders.iter().map(|f| &f.name).collect::<Vec<_>>(), "handled_now": t.n,
            "bytes": t.bytes, "seconds": (secs * 10.0).round() / 10.0,
            "per_minute": ((t.n as f64 / secs * 60.0) * 10.0).round() / 10.0,
            "counts": t.counts, "stopped": t.stopped, "infra": t.infra, "paused": t.paused,
        })
    );
    if t.stopped {
        // the state is saved; 4 when no token is accepted any more
        std::process::exit(if i3cm_token::no_token() { i3cm_token::EXIT_NO_TOKEN } else { 1 });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use std::time::Duration;

    fn e(s: Status) -> Entry {
        Entry { status: s, mail: None, attachments: 0, bytes: 0, ms: 0, note: String::new(), held: None }
    }

    /// A server that accepts and never answers: each step fails within the
    /// I/O timeout instead of hanging.
    #[test]
    fn a_silent_server_times_out_on_the_greeting_and_the_tls_handshake() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let held = std::thread::spawn(move || {
            let mut keep = Vec::new();
            for c in l.incoming().take(2) {
                keep.push(c.unwrap());
            }
            std::thread::sleep(Duration::from_secs(5));
        });
        for implicit in [false, true] {
            let t = Instant::now();
            let Err(e) = connect_imap("127.0.0.1", port, implicit, Duration::from_secs(2), Duration::from_secs(1)) else { panic!("an error, not a hang") };
            assert!(t.elapsed() < Duration::from_secs(4), "{implicit}: {:?}", t.elapsed());
            let want = if implicit { "(TLS handshake)" } else { "(greeting)" };
            assert!(e.starts_with(&format!("no answer from 127.0.0.1:{port} within 1 s")) && e.ends_with(want), "{implicit}: {e}");
        }
        held.join().unwrap();
        // nothing listening: an error at once
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let Err(e) = connect_imap("127.0.0.1", free, true, Duration::from_secs(2), Duration::from_secs(1)) else { panic!("nothing listens") };
        assert!(e.starts_with("connect 127.0.0.1"), "{e}");
    }

    #[test]
    fn implicit_tls_except_port_143_or_when_starttls_is_asked_for() {
        let def = |server: &str, extra: serde_json::Value| {
            let mut a = json!({"server": server, "account": "a", "credentialRef": "r"});
            if let (Some(o), Some(e)) = (a.as_object_mut(), extra.as_object()) {
                o.extend(e.clone());
            }
            mailbox_def_of("m1", &a).unwrap()
        };
        let tls = |d: &MailboxDef| implicit_tls(d).unwrap();
        for server in ["imap.example.org", "imap.example.org:993", "imap.example.org:1993"] {
            assert!(tls(&def(server, json!({}))), "{server}: Tls");
        }
        assert!(!tls(&def("imap.example.org:143", json!({}))), "143: StartTls");
        assert!(!tls(&def("imap.example.org:1993", json!({"starttls": true}))), "override: StartTls");
        assert!(!tls(&def("imap.example.org:1993", json!({"starttls": "true"}))), "override as text");
        let f: Vec<MailboxDef> = serde_json::from_str(r#"[{"name": "a", "server": "s", "port": 993, "account": "x", "secretRef": "r"}, {"name": "b", "server": "s", "port": 143, "account": "x", "secretRef": "r"}, {"name": "c", "server": "s", "port": 993, "account": "x", "secretRef": "r", "starttls": true}]"#).unwrap();
        assert!(tls(&f[0]) && !tls(&f[1]) && !tls(&f[2]));
    }

    #[test]
    fn imap_security_comes_before_starttls_and_the_port() {
        let def = |server: &str, extra: serde_json::Value| {
            let mut a = json!({"server": server, "account": "a", "credentialRef": "r"});
            if let (Some(o), Some(e)) = (a.as_object_mut(), extra.as_object()) {
                o.extend(e.clone());
            }
            mailbox_def_of("m1", &a).unwrap()
        };
        // explicit tls wins even on 143 and over starttls: true
        assert_eq!(implicit_tls(&def("h:143", json!({"imapSecurity": "tls"}))), Ok(true));
        assert_eq!(implicit_tls(&def("h:1993", json!({"imapSecurity": "tls", "starttls": true}))), Ok(true));
        assert_eq!(implicit_tls(&def("h:993", json!({"imapSecurity": "starttls"}))), Ok(false));
        assert_eq!(implicit_tls(&def("h", json!({"imapSecurity": " starttls "}))), Ok(false));
        // empty is absent: the fallbacks
        assert_eq!(implicit_tls(&def("h:143", json!({"imapSecurity": ""}))), Ok(false));
        assert_eq!(implicit_tls(&def("h:993", json!({"imapSecurity": null}))), Ok(true));
        // anything else refuses the mailbox
        for bad in [json!("none"), json!("plain"), json!("TLS"), json!("ssl"), json!(true), json!(1)] {
            let e = implicit_tls(&def("h:993", json!({"imapSecurity": bad.clone()}))).unwrap_err();
            assert!(e.starts_with("mailbox m1: imapSecurity ") && e.contains("refused") && e.contains("never plain text"), "{bad}: {e}");
        }
        // the same in a --mailboxes file
        let f: Vec<MailboxDef> = serde_json::from_str(
            r#"[{"name": "a", "server": "s", "port": 143, "account": "x", "secretRef": "r", "imapSecurity": "tls"},
                {"name": "b", "server": "s", "port": 993, "account": "x", "secretRef": "r", "imapSecurity": "starttls"},
                {"name": "c", "server": "s", "port": 993, "account": "x", "secretRef": "r", "imapSecurity": "plain", "starttls": true},
                {"name": "d", "server": "s", "port": 143, "account": "x", "secretRef": "r", "imapSecurity": false},
                {"name": "e", "server": "s", "port": 143, "account": "x", "secretRef": "r", "imapSecurity": ""}]"#,
        )
        .unwrap();
        assert_eq!(implicit_tls(&f[0]), Ok(true));
        assert_eq!(implicit_tls(&f[1]), Ok(false));
        assert!(implicit_tls(&f[2]).unwrap_err().starts_with("mailbox c: imapSecurity \"plain\" refused"));
        assert!(implicit_tls(&f[3]).unwrap_err().starts_with("mailbox d: imapSecurity \"false\" refused"));
        assert_eq!(implicit_tls(&f[4]), Ok(false));
        // `starttls` as text in a --mailboxes file: read, not a broken file
        let g: Vec<MailboxDef> = serde_json::from_str(
            r#"[{"name": "a", "server": "s", "port": 1993, "account": "x", "secretRef": "r", "starttls": "true"},
                {"name": "b", "server": "s", "port": 1993, "account": "x", "secretRef": "r", "starttls": "no"},
                {"name": "c", "server": "s", "port": 1993, "account": "x", "secretRef": "r", "starttls": true}]"#,
        )
        .unwrap();
        assert_eq!(g.iter().map(|d| d.starttls).collect::<Vec<_>>(), [true, false, true]);
        assert_eq!(implicit_tls(&g[0]), Ok(false));
        assert_eq!(implicit_tls(&g[1]), Ok(true));
    }

    #[test]
    fn imap_responses_match_whole_words_in_any_case() {
        for g in ["* OK ready", "* ok IMAP4rev1", "* Ok", "* OK [CAPABILITY IMAP4rev1 STARTTLS] hi"] {
            assert!(greeting_ok(g), "{g}");
        }
        for g in ["* PREAUTH logged in", "* BYE go away", "* OKAY", "*OK", "OK", "", "+ OK"] {
            assert!(!greeting_ok(g), "{g}");
        }
        for r in ["OK Begin TLS", "ok begin", "OK", "Ok [x]"] {
            assert!(status_ok(r), "{r}");
        }
        for r in ["OKAY", "NO no TLS", "BAD", "", "OK-ish"] {
            assert!(!status_ok(r), "{r}");
        }
    }

    #[test]
    fn the_timeouts_are_flags() {
        let base = ["--state", "s", "--secrets", "x", "--dry-run", "--mailboxes", "m", "--mailbox", "n"];
        let a = parse_args(&base.map(String::from)).unwrap();
        assert_eq!((a.connect_timeout, a.io_timeout), (CONNECT_TIMEOUT, IO_TIMEOUT));
        let mut v: Vec<String> = base.iter().map(|s| s.to_string()).collect();
        v.extend(["--connect-timeout", "5", "--io-timeout", "60"].map(String::from));
        let a = parse_args(&v).unwrap();
        assert_eq!((a.connect_timeout, a.io_timeout), (5, 60));
    }

    #[test]
    fn pending_skips_done_and_retries_failed_and_deferred() {
        let mut done = BTreeMap::new();
        done.insert(1, e(Status::Imported));
        done.insert(2, e(Status::Failed));
        done.insert(3, e(Status::Duplicate));
        done.insert(4, e(Status::Skipped));
        done.insert(5, e(Status::Deferred));
        let mut waiting = e(Status::Pending);
        waiting.held = Some(Held { retry_at: Some(100), ..Held::default() });
        done.insert(7, waiting);
        done.insert(8, e(Status::Pending));
        let mut failed_waiting = e(Status::Failed);
        failed_waiting.held = Some(Held { retry_at: Some(100), ..Held::default() });
        done.insert(9, failed_waiting);
        assert_eq!(pending(&[1, 2, 3, 4, 5, 6, 7, 8, 9], &done, 99, 0), vec![2, 5, 6, 8]);
        assert_eq!(pending(&[7, 9], &done, 100, 0), vec![7, 9]);
    }

    #[test]
    fn entries_skipped_by_an_earlier_version_for_their_size_come_again_twenty_a_run() {
        let mut done = BTreeMap::new();
        for u in 1..=30u32 {
            let mut s = e(Status::Skipped);
            s.note = if u % 2 == 0 { "mail.too_large".into() } else { "mail.too_many_parts".into() };
            done.insert(u, s);
        }
        let mut final_now = e(Status::Skipped);
        final_now.note = "mail.too_many_parts: final".into();
        done.insert(31, final_now);
        let mut dry = e(Status::Skipped);
        dry.note = "dry run".into();
        done.insert(32, dry);
        let all: Vec<u32> = (1..=32).collect();
        let first = pending(&all, &done, 0, REQUEUE_PER_RUN);
        assert_eq!(first, (1..=20).collect::<Vec<u32>>());
        assert!(pending(&all, &done, 0, 0).is_empty(), "the budget holds for the run");
        assert_eq!(pending(&all, &done, 0, 5), (1..=5).collect::<Vec<u32>>());
        // refused for its parts now: final, not tried again
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        m.answer("POST /v1/modules/mail/ops/import", 400, r#"{"error_id":"mail.too_many_parts"}"#, false);
        let Import::Done(again) = import(&c, &json!({}), "k", 1) else { panic!() };
        assert_eq!((again.status, again.note.as_str()), (Status::Skipped, "mail.too_many_parts: final"));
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

    fn l(name: &str, special: Option<Special>) -> Listed {
        Listed { raw: name.into(), name: name.into(), noselect: false, special, folder_use: folder_use(name, &[]) }
    }

    fn mails(p: &[Planned]) -> Vec<(&str, &str)> {
        p.iter().map(|p| (p.name.as_str(), p.mail.as_str())).collect()
    }

    #[test]
    fn special_folders_by_attribute_get_fixed_names() {
        use imap_proto::NameAttribute as A;
        assert_eq!(Special::of_attrs(&[A::Marked, A::Junk]), Some(Special::Junk));
        assert_eq!(Special::of_attrs(&[A::Drafts]), Some(Special::Drafts));
        assert_eq!(Special::of_attrs(&[A::Trash]), Some(Special::Trash));
        assert_eq!(Special::of_attrs(&[A::Sent]), None);
        let listed = [l("INBOX", None), l("Spam-Ordner", Some(Special::Junk)), l("Entwürfe", Some(Special::Drafts)), l("Weg", Some(Special::Trash)), l("Weg/2024", None)];
        assert_eq!(mails(&plan_all(&listed, false, false)), [("INBOX", "INBOX"), ("Entwürfe", "Drafts"), ("Spam-Ordner", "Junk")]);
        assert_eq!(mails(&plan_all(&listed, true, false)), [("INBOX", "INBOX"), ("Entwürfe", "Drafts"), ("Spam-Ordner", "Junk"), ("Weg", "Trash"), ("Weg/2024", "Trash/2024")]);
        // whatever the server calls it
        let listed = [l("Papierkorb", Some(Special::Junk))];
        assert_eq!(mail_folder("Papierkorb", &listed), ("Junk".to_string(), Some(Special::Junk)));
        // not selectable: left out
        let listed = [Listed { noselect: true, ..l("Archiv", None) }, l("Archiv/2024", None)];
        assert_eq!(mails(&plan_all(&listed, true, false)), [("Archiv/2024", "Archiv/2024")]);
    }

    #[test]
    fn special_folders_without_attribute_go_by_their_names() {
        let listed = [l("INBOX", None), l("INBOX/Spam", None), l("Gelöschte Elemente", None), l("Papierkorb", None), l("Papierkorb/Alt", None), l("Rechnungen", None), l("Junk", None), l("Junk/Alt", None), l("DRAFTS", None), l("Junk-E-Mail", None), l("Deleted Items", None)];
        assert_eq!(mails(&plan_all(&listed, false, false)), [("INBOX", "INBOX"), ("DRAFTS", "Drafts"), ("INBOX/Spam", "Junk"), ("Junk", "Junk"), ("Junk-E-Mail", "Junk"), ("Junk/Alt", "Junk/Alt"), ("Rechnungen", "Rechnungen")]);
        assert_eq!(mail_folder("INBOX/Spam/Alt", &listed).0, "Junk/Alt");
        assert_eq!(mail_folder("Papierkorb/Alt", &listed), ("Trash/Alt".to_string(), Some(Special::Trash)));
        assert_eq!(mail_folder("Gelöschte Elemente", &[]).0, "Trash");
        assert_eq!(mail_folder("Entwürfe", &[]).0, "Drafts");
        // drafts by name only at the top or right below INBOX; trash and junk at any depth
        assert_eq!(mail_folder("INBOX/Drafts", &[]).0, "Drafts");
        assert_eq!(folder_name("INBOX.Entw&APw-rfe", Some(".")), "INBOX/Entwürfe");
        assert_eq!(mail_folder("INBOX/Entwürfe", &[]).0, "Drafts");
        assert_eq!(mail_folder("inbox/Drafts/Alt", &[]).0, "Drafts/Alt");
        assert_eq!(mail_folder("Projekte/Entwürfe", &[]), ("Projekte/Entwürfe".to_string(), None));
        assert_eq!(mail_folder("INBOX/Projekte/Drafts", &[]).0, "INBOX/Projekte/Drafts");
        assert_eq!(mail_folder("Projekte/Alt/Papierkorb", &[]).0, "Trash");
        assert_eq!(mail_folder("Projekte/Spam/2024", &[]).0, "Junk/2024");
        // with the attribute at any depth
        let deep = [l("Projekte", None), l("Projekte/Entwürfe", Some(Special::Drafts))];
        assert_eq!(mail_folder("Projekte/Entwürfe", &deep).0, "Drafts");
        assert_eq!(mails(&plan_all(&deep, false, false)), [("Projekte", "Projekte"), ("Projekte/Entwürfe", "Drafts")]);
        // names outside the list stay
        for n in ["Rechnungen", "INBOX/Spamfilter", "Deleted", "Gesendet", "INBOX"] {
            assert_eq!(mail_folder(n, &[]), (n.to_string(), None), "{n}");
        }
        // folders named with --folder are taken as asked, mail gets the fixed name
        let listed = [l("INBOX", None), Listed { raw: "Entw&APw-rfe".into(), name: "Entwürfe".into(), noselect: false, special: None, folder_use: None }];
        let p = plan_named(&["Entw&APw-rfe".into(), "Papierkorb".into(), "INBOX".into()], &listed);
        assert_eq!(mails(&p), [("Entw&APw-rfe", "Drafts"), ("Papierkorb", "Trash"), ("INBOX", "INBOX")]);
        assert_eq!(p[0].raw, "Entw&APw-rfe");
    }

    #[test]
    fn junk_can_be_left_out() {
        let listed = [l("INBOX", None), l("Spam-Ordner", Some(Special::Junk)), l("Spam-Ordner/Alt", None), l("INBOX/Spam", None), l("Entwürfe", None)];
        assert_eq!(mails(&plan_all(&listed, false, true)), [("INBOX", "INBOX"), ("Entwürfe", "Drafts")]);
        let a = parse_args(&["--state", "s", "--secrets", "x", "--dry-run", "--mailboxes", "m", "--mailbox", "n", "--folders", "all", "--skip-junk"].map(String::from)).unwrap();
        assert!(a.skip_junk && a.all_folders && !a.include_trash);
        // a folder named with --folder is fetched all the same
        assert_eq!(mails(&plan_named(&["Spam-Ordner".into(), "Junk".into()], &listed)), [("Spam-Ordner", "Junk"), ("Junk", "Junk")]);
    }

    #[test]
    fn named_folders_go_by_their_names_when_list_fails() {
        // no LIST: no attributes, the names alone
        let p = plan_named(&["INBOX".into(), "Spam-Ordner".into(), "INBOX/Spam".into(), "Entwürfe".into(), "Projekte/Entwürfe".into()], &[]);
        assert_eq!(mails(&p), [("INBOX", "INBOX"), ("Spam-Ordner", "Spam-Ordner"), ("INBOX/Spam", "Junk"), ("Entwürfe", "Drafts"), ("Projekte/Entwürfe", "Projekte/Entwürfe")]);
        assert!(p.iter().all(|p| p.raw == p.name));
    }

    #[test]
    fn the_state_stays_at_the_servers_name() {
        let (m, c, tmp) = setup("junk-state");
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let listed = [l("INBOX", None), l("Spam-Ordner", Some(Special::Junk))];
        let p = plan_all(&listed, false, false).into_iter().find(|p| p.name == "Spam-Ordner").unwrap();
        assert_eq!(p.mail, "Junk");
        let path = std::env::temp_dir().join(format!("imap-junk-state-{}.json", std::process::id()));
        let mut state = State { version: 2, mailbox: "n".into(), target: "mailbox:mb".into(), ..Default::default() };
        let key = message_key("mailbox:mb", "n", &p.name, 7, 1);
        let msg = Message { target: &Target::Mailbox("mb".into()), key: &key, raw: RAW, received: None, folder: &p.mail, flags: &[], folder_use: p.folder_use, account: "info@example.org" };
        let Import::Done(e) = import_message(&c, &tmp, 3, &msg, None, 0, &mut |_| {}) else { panic!("imported") };
        let fs = state.folders.entry(p.name.clone()).or_default();
        fs.uid_validity = 7;
        fs.done.insert(1, e);
        state.save(&path).unwrap();
        assert_eq!(bodies(&m)[0]["folder"], "Junk");
        let loaded = State::load(&path).unwrap();
        assert_eq!(loaded.folders.keys().collect::<Vec<_>>(), ["Spam-Ordner"]);
        // a second run finds nothing to do in the folder
        assert!(pending(&[1], &loaded.folders["Spam-Ordner"].done, 0, 0).is_empty());
        assert_eq!(key, message_key("mailbox:mb", "n", "Spam-Ordner", 7, 1), "the key keeps the server's name");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn folder_use_comes_only_from_the_servers_attribute_or_inbox() {
        use imap_proto::NameAttribute as A;
        for (attr, want) in [(A::Sent, "sent"), (A::Drafts, "drafts"), (A::Trash, "trash"), (A::Junk, "junk"), (A::Archive, "archives"), (A::All, "all")] {
            assert_eq!(folder_use("Whatever", &[A::NoInferiors, attr]), Some(want), "{want}");
        }
        assert_eq!(folder_use("INBOX", &[]), Some("inbox"));
        assert_eq!(folder_use("inbox", &[A::Marked]), Some("inbox"), "INBOX in any case");
        assert_eq!(folder_use("INBOX", &[A::All]), Some("inbox"), "INBOX beats any attribute");
        // a fixed priority, whatever the order in LIST
        assert_eq!(folder_use("Archiv", &[A::All, A::Archive]), Some("archives"));
        assert_eq!(folder_use("Archiv", &[A::Archive, A::All]), Some("archives"));
        assert_eq!(folder_use("X", &[A::Junk, A::Sent]), Some("sent"));
        assert_eq!(folder_use("X", &[A::Trash, A::Drafts]), Some("drafts"));
        assert_eq!(folder_use("X", &[A::Archive, A::Junk, A::Flagged]), Some("junk"));
        assert_eq!(folder_use("INBOX/Rechnungen", &[]), None, "below INBOX: none");
        assert_eq!(folder_use("Starred", &[A::Flagged]), None, "\\Flagged: none");
        for n in ["Papierkorb", "Trash", "Spam", "Entwürfe", "Sent", "Archive"] {
            assert_eq!(folder_use(n, &[]), None, "{n}: a name alone is no fact");
        }
        // a special folder below another: only its own attribute counts
        let listed = [
            l("INBOX", None),
            Listed { folder_use: Some("sent"), ..l("Gesendet", None) },
            l("Gesendet/2024", None),
            Listed { folder_use: Some("junk"), ..l("Spam-Ordner", Some(Special::Junk)) },
            l("Papierkorb", None),
        ];
        let uses: Vec<(String, Option<&str>)> = plan_all(&listed, true, false).into_iter().map(|p| (p.name, p.folder_use)).collect();
        assert_eq!(
            uses,
            [("INBOX".into(), Some("inbox")), ("Gesendet".into(), Some("sent")), ("Gesendet/2024".into(), None), ("Papierkorb".into(), None), ("Spam-Ordner".into(), Some("junk"))]
        );
        // --folder F: the attribute from LIST; INBOX also without LIST
        let named = plan_named(&["Gesendet".into(), "Papierkorb".into(), "INBOX".into()], &listed);
        assert_eq!(named.iter().map(|p| p.folder_use).collect::<Vec<_>>(), [Some("sent"), None, Some("inbox")]);
        let named = plan_named(&["INBOX".into(), "Sent".into()], &[]);
        assert_eq!(named.iter().map(|p| p.folder_use).collect::<Vec<_>>(), [Some("inbox"), None]);
    }

    #[test]
    fn folder_use_stays_as_first_sent_and_old_entries_go_without() {
        let (m, c, tmp) = setup("fuse");
        for _ in 0..3 {
            m.queue(IMPORT, 503, r#"{"error_id":"server.busy"}"#);
        }
        let Import::Infra(_, Some(e)) = import_message(&c, &tmp, 3, &small(&[], "2026-01-01T00:00:00+00:00"), None, 0, &mut |_| {}) else { panic!("infra") };
        assert_eq!(e.held.as_ref().unwrap().folder_use.as_deref(), Some("inbox"));
        // the state round trip keeps it
        let text = serde_json::to_string(&e).unwrap();
        assert!(text.contains(r#""folder_use":"inbox""#), "{text}");
        let back: Entry = serde_json::from_str(&text).unwrap();
        // the folder lost its role meanwhile: the repeat sends what went first
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, true);
        let msg = Message { folder_use: None, ..small(&[], "2026-01-01T00:00:00+00:00") };
        assert!(matches!(import_message(&c, &tmp, 3, &msg, Some(&back), 10, &mut |_| {}), Import::Done(Entry { status: Status::Imported, .. })));
        let b = bodies(&m);
        assert_eq!(b.first(), b.last(), "the same body");
        assert_eq!(b.last().unwrap()["folderUse"], "inbox");
        // an entry of an earlier version, without the field: again without it
        let mut old = back.clone();
        old.held.as_mut().unwrap().folder_use = None;
        let old_text = serde_json::to_string(&old).unwrap();
        assert!(!old_text.contains("folder_use"), "not written when none");
        let old: Entry = serde_json::from_str(&old_text).unwrap();
        let (m, c, tmp) = setup("fuse-old");
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        import_message(&c, &tmp, 3, &small(&[], "2026-01-01T00:00:00+00:00"), Some(&old), 10, &mut |_| {});
        assert!(bodies(&m)[0].get("folderUse").is_none(), "{:?}", bodies(&m)[0]);
    }

    #[test]
    fn a_held_lock_ends_with_exit_code_75() {
        let dir = std::env::temp_dir().join(format!("imap-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = dir.join("state.json");
        let _held = StateLock::take(&st).unwrap();
        let e = StateLock::take(&st).err().unwrap();
        assert_eq!(lock_exit(&e), EXIT_LOCKED, "{e}");
        assert_eq!(lock_exit("lock /x/state.lock: Permission denied"), 2);
    }

    #[test]
    fn body_follows_target() {
        let b = import_body(&Target::Mailbox("m1".into()), b"x", Some("2026-01-01T00:00:00+00:00".into()), "INBOX/Rechnungen", &["\\Seen".into()], None);
        assert!(b.get("folderUse").is_none() && b.get("direction").is_none(), "none when the server names no role");
        assert_eq!(b["mailbox"], "m1");
        assert_eq!(b["folder"], "INBOX/Rechnungen");
        assert_eq!(b["flags"][0], "\\Seen");
        assert_eq!(b["origin"], "imap");
        assert!(b.get("base64").is_none(), "mail 0.3c: the original goes as a ticket");
        let b = import_body(&Target::Mailbox("m1".into()), b"x", None, "Gesendet", &[], Some("sent"));
        assert_eq!((b["folder"].as_str(), b["folderUse"].as_str()), (Some("Gesendet"), Some("sent")));
        assert!(b.get("direction").is_none(), "a folder proves no direction");
        let b = import_body(&Target::Room("r1".into()), b"x", None, "INBOX", &[], Some("inbox"));
        assert!(b.get("folderUse").is_none(), "mail 0.2 shape");
        assert_eq!(b["room"], "r1");
        assert_eq!(b["base64"], "eA==");
        assert!(b.get("folder").is_none() && b.get("flags").is_none() && b.get("origin").is_none(), "mail 0.2 shape");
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
        m.answer("POST /v1/modules/mail/ops/import", 400, r#"{"error_id":"mail.too_large"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Deferred, .. })));
        m.answer("POST /v1/modules/mail/ops/import", 400, r#"{"error_id":"mail.bad_message"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Done(Entry { status: Status::Failed, .. })));
        m.answer("POST /v1/modules/mail/ops/import", 401, r#"{"error_id":"auth.invalid_token"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Stop(_, None)));
        m.answer("POST /v1/modules/mail/ops/import", 503, "", false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Infra(_, None)));
        m.answer("POST /v1/modules/mail/ops/import", 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Again(_)));
        m.answer("POST /v1/modules/mail/ops/import", 409, r#"{"error_id":"ticket.invalid"}"#, false);
        assert!(matches!(import(&c, &body, "k", 1), Import::Again(_)));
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
    fn only_fetch_false_switches_fetching_off() {
        assert!(fetch_switched_off(&serde_json::json!({"fetch": false, "server": "imap.example.org"})));
        assert!(!fetch_switched_off(&serde_json::json!({"fetch": true})));
        assert!(!fetch_switched_off(&serde_json::json!({})));
        assert!(!fetch_switched_off(&serde_json::json!({"fetch": null})));
        assert!(!fetch_switched_off(&serde_json::json!({"fetch": "false"})));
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
        let mut body = import_body(&Target::Mailbox("mb".into()), b"", None, "INBOX", &[], None);
        let mut held = Held::default();
        let mut kept = 0;
        upload_message(&c, &tmp, b"Subject: x\r\n\r\nhi", &mut held, &mut false, &mut |_| kept += 1).unwrap();
        assert_eq!((kept, held.sizes(16)), (1, vec![16]));
        put_tickets(&mut body, &held);
        assert!(body["ticket"].as_str().unwrap().starts_with("tk_"));
        assert!(body.get("upload").is_none() && body.get("base64").is_none());
        assert!(body.get("stripped").is_none() && body.get("parts").is_none());
        assert!(!tmp.exists(), "temporary file removed");
    }

    #[test]
    fn a_large_message_goes_as_its_original_alone_with_its_message_id() {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let tmp = std::env::temp_dir().join(format!("imap-big-{}.tmp", std::process::id()));
        let data: Vec<u8> = (0..(13usize << 20)).map(|i| (i % 253) as u8).collect();
        let enc = base64::engine::general_purpose::STANDARD.encode(&data);
        let raw = format!("Subject: big\r\nMessage-ID:\r\n <big.1@example.org>\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\nContent-Type: text/plain\r\n\r\nsee attachment\r\n--b\r\nContent-Type: application/zip\r\nContent-Transfer-Encoding: base64\r\n\r\n{enc}\r\n--b--\r\n");
        assert!(raw.len() > 16 << 20);
        let target = Target::Mailbox("mb".into());
        let msg = Message { target: &target, key: "k", raw: raw.as_bytes(), received: None, folder: "INBOX", flags: &[], folder_use: None, account: "info@example.org" };
        // a mail with the cutting path: the original alone, the cut pending
        m.answer("POST /v1/modules/mail/ops/import", 200, r#"{"result": {"mail": "m1", "cut": "pending"}}"#, false);
        let r = import_message(&c, &tmp, 3, &msg, None, 0, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, held: None, ref mail, ref note, .. }) if mail.as_deref() == Some("m1") && note == "cut pending"));
        let b: serde_json::Value = serde_json::from_slice(&m.bodies("POST /v1/modules/mail/ops/import")[0]).unwrap();
        assert_eq!(b["messageId"], "big.1@example.org");
        assert_eq!(m.assembled(b["ticket"].as_str().unwrap()).len(), raw.len(), "the original");
        assert!(b.get("stripped").is_none() && b.get("parts").is_none(), "{b}");
        assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /upload/")).count(), 1, "one upload");
        // a mail before the cutting path: deferred for a day, the run goes on
        m.answer("POST /v1/modules/mail/ops/import", 400, r#"{"error_id":"mail.too_large"}"#, false);
        let (r, said) = i3cm_tickets::capture(|| import_message(&c, &tmp, 3, &msg, None, 1000, &mut |_| {}));
        let Import::Done(e) = r else { panic!("the run goes on") };
        assert_eq!(e.status, Status::Deferred);
        assert!(e.note.starts_with("mail.too_large"));
        let h = e.held.clone().unwrap();
        assert_eq!((h.retry_at, h.ticket.is_none(), h.uploads.len()), (Some(1000 + DAY), true, 1));
        assert_eq!(said.len(), 1, "the original's ticket forgotten: {said:?}");
        let mut done = BTreeMap::new();
        done.insert(7, e);
        assert!(pending(&[7], &done, 1000 + DAY - 1, 0).is_empty());
        assert_eq!(pending(&[7], &done, 1000 + DAY, 0), [7]);
    }

    #[test]
    fn message_ids_are_read_from_the_header_block() {
        assert_eq!(message_id(b"Subject: x\r\nMessage-Id: <a.b@c>\r\n\r\nbody").as_deref(), Some("a.b@c"));
        assert_eq!(message_id(b"MESSAGE-ID:\n\t<folded@x>\n\n").as_deref(), Some("folded@x"));
        assert_eq!(message_id(b"Message-ID: bare@x\r\n\r\n").as_deref(), Some("bare@x"));
        assert_eq!(message_id(b"Subject: x\r\n\r\nMessage-ID: <in-body@x>\r\n"), None, "only the header block");
        assert_eq!(message_id(b"Message-ID: <a b@x>\r\n\r\n"), None, "with a space");
        assert_eq!(message_id(b"Message-ID: <>\r\n\r\n"), None);
        assert_eq!(message_id(b"Subject: x\r\n\r\n"), None);
        // a room of mail 0.2 takes no messageId
        let b = import_body(&Target::Room("r".into()), b"Message-ID: <a@b>\r\n\r\nx", None, "INBOX", &[], None);
        assert!(b.get("messageId").is_none());
    }
    const IMPORT: &str = "POST /v1/modules/mail/ops/import";
    const RAW: &[u8] = b"Subject: x\r\n\r\nhi";

    fn setup(name: &str) -> (Mock, Client, PathBuf) {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = Duration::ZERO;
        let tmp = std::env::temp_dir().join(format!("imap-{name}-{}.tmp", std::process::id()));
        (m, c, tmp)
    }

    fn uploads(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("POST /upload/t1")).count()
    }

    fn bodies(m: &Mock) -> Vec<serde_json::Value> {
        m.bodies(IMPORT).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    fn keys(m: &Mock) -> Vec<String> {
        m.log().iter().filter(|l| l.contains("/ops/import")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect()
    }

    fn small<'a>(flags: &'a [String], received: &str) -> Message<'a> {
        static T: std::sync::OnceLock<Target> = std::sync::OnceLock::new();
        Message { target: T.get_or_init(|| Target::Mailbox("mb".into())), key: "key-1", raw: RAW, received: Some(received.into()), folder: "INBOX", flags, folder_use: Some("inbox"), account: "info@example.org" }
    }

    fn held_of(r: &Import) -> Entry {
        match r {
            Import::Done(e) | Import::Infra(_, Some(e)) | Import::Stop(_, Some(e)) | Import::Pause(_, Some(e)) => e.clone(),
            _ => panic!("no entry"),
        }
    }

    #[test]
    fn a_lost_answer_resends_the_same_body_without_a_new_upload() {
        let (m, c, tmp) = setup("lost");
        for _ in 0..3 {
            m.queue(IMPORT, 503, r#"{"error_id":"server.busy"}"#);
        }
        let first = ["\\Seen".to_string()];
        let mut saved = Vec::new();
        let r = import_message(&c, &tmp, 3, &small(&first, "2026-01-01T00:00:00+00:00"), None, 0, &mut |e| saved.push(e.clone()));
        let Import::Infra(m1, Some(e)) = r else { panic!("infra") };
        assert!(!m1.contains("tk_"));
        assert_eq!(e.status, Status::Pending);
        assert!(saved[0].held.as_ref().unwrap().ticket.is_none(), "first the count of the upload");
        assert!(saved[1..].iter().all(|s| s.held.as_ref().unwrap().ticket.is_some()), "the ticket is saved before the call");
        // flags changed in the meantime: the body stays as first sent
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, true);
        let now_flags = ["\\Seen".to_string(), "\\Answered".to_string()];
        let r = import_message(&c, &tmp, 3, &small(&now_flags, "2026-02-02T00:00:00+00:00"), Some(&e), 10, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, held: None, .. })));
        assert_eq!(uploads(&m), 1, "no new upload");
        let b = bodies(&m);
        assert_eq!(b.first(), b.last(), "the same body");
        let k = keys(&m);
        assert!(k.iter().all(|x| *x == k[0]), "the same key");
    }

    #[test]
    fn a_lasting_refusal_uploads_a_message_at_most_three_times_a_day() {
        let (m, c, tmp) = setup("failcap");
        m.answer(IMPORT, 422, r#"{"error_id":"mail.bad_message"}"#, false);
        let flags = ["\\Seen".to_string()];
        let mut done = BTreeMap::new();
        let t = 1_000_000;
        for round in 0..6 {
            if pending(&[1], &done, t + round, 0).is_empty() {
                continue;
            }
            let prev = done.get(&1).cloned();
            let r = import_message(&c, &tmp, 3, &small(&flags, "2026-01-01T00:00:00+00:00"), prev.as_ref(), t + round, &mut |_| {});
            let Import::Done(e) = r else { panic!("done") };
            assert_eq!(e.status, Status::Failed);
            done.insert(1, e);
        }
        assert_eq!(uploads(&m), 3, "the limit holds for a failed message");
        let h = done[&1].held.clone().unwrap();
        assert!(h.ticket.is_none() && h.uploads.len() == 3 && h.retry_at == Some(t + DAY));
        assert_eq!((h.folder.as_str(), h.flags.as_slice()), ("INBOX", flags.as_slice()), "the body's parts stay");
        assert_eq!(pending(&[1], &done, t + DAY, 0), vec![1], "a day later it goes again");
        // an upload refused as such counts as well
        let (m, c, tmp) = setup("failcap2");
        m.answer("POST /upload/t1", 422, r#"{"error_id":"upload.bad_request"}"#, false);
        let mut prev: Option<Entry> = None;
        for round in 0..5 {
            if prev.as_ref().is_some_and(|e| pending(&[1], &BTreeMap::from([(1, e.clone())]), t + round, 0).is_empty()) {
                continue;
            }
            let r = import_message(&c, &tmp, 3, &small(&flags, "2026-01-01T00:00:00+00:00"), prev.as_ref(), t + round, &mut |_| {});
            prev = Some(held_of(&r));
        }
        assert_eq!(uploads(&m), 3);
    }

    #[test]
    fn a_protected_room_keeps_the_message_pending_without_new_uploads() {
        let (m, c, tmp) = setup("protected");
        m.queue(IMPORT, 400, r#"{"error_id":"room.protected","description":"the room is protected"}"#);
        // 403 from kernel 0.13.0-beta.7: never a refusal of rights
        m.queue(IMPORT, 403, r#"{"error_id":"room.protected","description":"the room is protected"}"#);
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let flags = ["\\Seen".to_string()];
        let mut done = BTreeMap::new();
        let t = 1_000_000;
        // refused twice: pending, not failed, its ticket kept, waiting
        let mut at = t;
        for round in 0..2 {
            assert_eq!(pending(&[1], &done, at, 0), vec![1], "round {round}");
            let r = import_message(&c, &tmp, 3, &small(&flags, "2026-01-01T00:00:00+00:00"), done.get(&1), at, &mut |_| {});
            let Import::Done(e) = r else { panic!("done") };
            assert_eq!(e.status, Status::Pending, "round {round}");
            let h = e.held.clone().unwrap();
            let wait = protected_wait(round as u32 + 1);
            assert!(h.ticket.is_some() && h.protected == round as u32 + 1 && h.retry_at == Some(at + wait), "round {round}: the wait grows");
            assert!(pending(&[1], &BTreeMap::from([(1, e.clone())]), at + 1, 0).is_empty(), "it waits");
            done.insert(1, e);
            at += wait;
        }
        assert_eq!((protected_wait(1), protected_wait(2), protected_wait(3), protected_wait(9)), (900, 1800, 3600, 3600));
        // the room open again: the same body, the same ticket, imported
        let r = import_message(&c, &tmp, 3, &small(&flags, "2026-01-01T00:00:00+00:00"), done.get(&1), at, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, held: None, .. })));
        assert_eq!(uploads(&m), 1, "uploaded once: no upload counted for the refusals");
        let b = bodies(&m);
        assert_eq!(b.len(), 3);
        assert!(b[0] == b[1] && b[1] == b[2], "the same body each time");
    }

    #[test]
    fn a_stripped_copy_and_parts_of_an_earlier_version_are_forgotten_not_sent() {
        let (m, c, tmp) = setup("partial");
        let flags = Vec::new();
        let msg = small(&flags, "2026-01-01T00:00:00+00:00");
        let held: Held = serde_json::from_value(json!({"ticket": "tk_old1", "stripped": "tk_old2", "stripped_size": 7, "parts": [{"part": "2", "ticket": "tk_old3", "size": 9, "sha256": "00"}], "folder": "INBOX", "uploads": [5]})).unwrap();
        let prev = Entry { status: Status::Pending, mail: None, attachments: 0, bytes: RAW.len() as u64, ms: 0, note: "sent".into(), held: Some(held) };
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let (r, said) = i3cm_tickets::capture(|| import_message(&c, &tmp, 3, &msg, Some(&prev), 10, &mut |_| {}));
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })));
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(said.iter().all(|l| l.contains("earlier version") && !l.contains("tk_")));
        let b = &bodies(&m)[0];
        assert_eq!(b["ticket"], "tk_old1", "the saved original");
        assert!(b.get("stripped").is_none() && b.get("parts").is_none(), "{b}");
        assert_eq!(uploads(&m), 0);
    }
    #[test]
    fn an_outage_does_not_use_up_the_uploads() {
        let flags = ["\\Seen".to_string()];
        let msg = small(&flags, "2026-01-01T00:00:00+00:00");
        for (route, status, answer) in [("POST /upload/t1", 507, r#"{"error_id":"upload.staging_full"}"#), ("POST /v1/upload-tokens", 503, r#"{"error_id":"server.busy"}"#), ("POST /v1/upload-tokens", 401, r#"{"error_id":"auth.invalid_token"}"#)] {
            let (m, c, tmp) = setup("outage");
            m.answer(route, status, answer, false);
            let mut saved = Vec::new();
            let (r, said) = i3cm_tickets::capture(|| import_message(&c, &tmp, 3, &msg, None, 0, &mut |e| saved.push(e.clone())));
            assert!(matches!(r, Import::Infra(..) | Import::Stop(..)), "{route}");
            assert!(held_of(&r).held.unwrap().uploads.is_empty(), "{route}: taken back");
            assert_eq!(saved[0].held.as_ref().unwrap().uploads.len(), 1, "counted before the upload");
            assert!(said.is_empty(), "{said:?}");
        }
        let mut far = Client::new("http://127.0.0.1:9", "t");
        far.backoff = Duration::ZERO;
        let tmp = std::env::temp_dir().join(format!("imap-far-{}.tmp", std::process::id()));
        let r = import_message(&far, &tmp, 3, &msg, None, 0, &mut |_| {});
        assert!(held_of(&r).held.unwrap().uploads.is_empty());
        // busy on a later part, once a session is open: the try counts
        let (m, mut c, tmp) = setup("outage-session");
        c.single_limit = 4;
        c.part_size = 4;
        m.fail_put_after(0); // 503 server.busy on every part
        let r = import_message(&c, &tmp, 3, &msg, None, 0, &mut |_| {});
        assert!(matches!(r, Import::Infra(..)));
        assert_eq!(held_of(&r).held.unwrap().uploads.len(), 1, "a session was opened");
        // an answer lost after the request went out still counts
        let (m, c, tmp) = setup("outage-lost");
        m.queue("POST /upload/t1", 502, "");
        let r = import_message(&c, &tmp, 3, &msg, None, 0, &mut |_| {});
        assert_eq!(held_of(&r).held.unwrap().uploads.len(), 1);
    }

    #[test]
    fn an_interrupted_upload_is_said_and_the_next_round_uploads_once() {
        let (m, c, tmp) = setup("abort");
        let flags = Vec::new();
        let msg = small(&flags, "2026-01-01T00:00:00+00:00");
        m.queue("POST /upload/t1", 502, "");
        let (r, said) = i3cm_tickets::capture(|| import_message(&c, &tmp, 3, &msg, None, 0, &mut |_| {}));
        let Import::Infra(_, Some(e)) = r else { panic!("infra") };
        assert!(e.held.as_ref().unwrap().ticket.is_none());
        assert_eq!(said.len(), 1, "one interrupted upload: {said:?}");
        assert!(said[0].contains("interrupted") && !said[0].contains("tk_"));
        let before = uploads(&m);
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let r = import_message(&c, &tmp, 3, &msg, Some(&e), 10, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })));
        assert_eq!(uploads(&m) - before, 1);
    }
    #[test]
    fn an_invalid_ticket_is_replaced_and_sent_under_the_same_key() {
        let (m, c, tmp) = setup("invalid");
        m.queue(IMPORT, 409, r#"{"error_id":"ticket.invalid"}"#);
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let (r, said) = i3cm_tickets::capture(|| import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })));
        assert_eq!(uploads(&m), 2);
        let b = bodies(&m);
        assert_ne!(b[0]["ticket"], b[1]["ticket"]);
        let k = keys(&m);
        assert_eq!(k[0], k[1]);
        assert_eq!(said, ["i3cm-imap: ticket forgotten: ticket.invalid on the same mail; 16 bytes"]);
        // twice in one call: pending, for the next round
        m.answer(IMPORT, 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
        let e = held_of(&r);
        assert_eq!((e.status, e.held.unwrap().retry_at), (Status::Pending, None));
        assert_eq!(bodies(&m).len(), 4);
    }

    #[test]
    fn a_conflict_waits_once_under_the_same_key_then_books_a_duplicate() {
        let (m, c, tmp) = setup("conflict");
        m.answer(IMPORT, 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 1000, &mut |_| {}));
        let h = e.held.clone().unwrap();
        assert_eq!((e.status, h.conflicts, h.retry_at, h.ticket.is_some(), h.second_key), (Status::Pending, 1, Some(1000 + CONFLICT_WAIT), true, false));
        // a success the second time: imported
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 1000 + CONFLICT_WAIT, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })));
        // a second conflict: a duplicate, the ticket goes; one key, one body, one upload
        m.answer(IMPORT, 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        let (r, said) = i3cm_tickets::capture(|| import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 1000 + CONFLICT_WAIT, &mut |_| {}));
        let d = held_of(&r);
        assert_eq!((d.status, d.held.is_none()), (Status::Duplicate, true));
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(uploads(&m), 1, "the kept ticket");
        let k = keys(&m);
        assert!(k.iter().all(|x| *x == k[0]), "never a second key: {k:?}");
        let b = bodies(&m);
        assert!(b.iter().all(|x| *x == b[0]));
        // an entry of an earlier version on its second key goes under the first
        let (m, c, tmp) = setup("conflict-old");
        let old = Entry { held: Some(Held { second_key: true, conflicts: 0, ..e.held.clone().unwrap() }), ..e.clone() };
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), Some(&old), 1000 + CONFLICT_WAIT, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })));
        assert_eq!(keys(&m), ["key-1"]);
    }

    #[test]
    fn a_duplicate_records_its_source_once() {
        const SRC: &str = "POST /v1/modules/mail/ops/addSource";
        let (m, c, tmp) = setup("source");
        m.answer(IMPORT, 400, r#"{"error_id":"mail.duplicate","params":{"existing":"m0"}}"#, false);
        m.answer(SRC, 200, r#"{"mail":"m0","source":"s1","created":true}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        assert_eq!((e.status, e.mail.as_deref(), e.held.is_none()), (Status::Duplicate, Some("m0"), true));
        assert!(e.note.contains("source recorded"), "{}", e.note);
        let b: Vec<serde_json::Value> = m.bodies(SRC).iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert_eq!(b, [json!({"mail": "m0", "origin": "imap", "account": "info@example.org", "path": "INBOX", "folder": "INBOX", "folderUse": "inbox"})]);
        let key_of = |m: &Mock| m.log().iter().filter(|l| l.contains("/ops/addSource")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect::<Vec<_>>();
        assert_eq!(key_of(&m), [idempotency_key(&["key-1", "addSource"])]);
        // known already: fine
        let (m, c, tmp) = setup("source-known");
        m.answer(IMPORT, 400, r#"{"error_id":"mail.duplicate","params":{"existing":"m0"}}"#, false);
        m.answer(SRC, 200, r#"{"mail":"m0","source":null,"created":false}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        assert!(e.status == Status::Duplicate && e.note.contains("source known"), "{}", e.note);
        // a passing answer: pending with the mail named; next time only addSource, under its key
        let (m, c, tmp) = setup("source-later");
        m.answer(IMPORT, 409, r#"{"error_id":"integrity.not_unique","params":{"type":"mail:Mail","attribute":"contentHash","existing":"m9"}}"#, false);
        m.answer(SRC, 409, r#"{"error_id":"lock.held"}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        let h = e.held.clone().unwrap();
        assert_eq!((e.status, h.source_of.as_deref(), h.ticket.is_none(), h.retry_at), (Status::Pending, Some("m9"), true, Some(later(1))));
        m.answer(SRC, 200, r#"{"mail":"m9","source":"s2","created":true}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), later(1), &mut |_| {}));
        assert_eq!((e.status, e.mail.as_deref(), e.held.is_none()), (Status::Duplicate, Some("m9"), true));
        assert_eq!(bodies(&m).len(), 1, "no second import");
        let k = key_of(&m);
        assert_eq!((k.len(), k[0] == k[1]), (2, true));
        // refused (a mail without addSource): the duplicate stands
        let (m, c, tmp) = setup("source-refused");
        m.answer(IMPORT, 400, r#"{"error_id":"mail.duplicate","params":{"existing":"m0"}}"#, false);
        m.answer(SRC, 404, r#"{"error_id":"module.unknown_operation"}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        assert!(e.status == Status::Duplicate && e.note.contains("addSource: module.unknown_operation") && e.held.is_none(), "{e:?}");
        // a conflict on the addSource key: an earlier call went through, the source is there
        let (m, c, tmp) = setup("source-conflict");
        m.answer(IMPORT, 400, r#"{"error_id":"mail.duplicate","params":{"existing":"m0"}}"#, false);
        m.answer(SRC, 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        assert!(e.status == Status::Duplicate && e.note.contains("source recorded by an earlier call") && e.held.is_none(), "{e:?}");
        assert_eq!(m.bodies(SRC).len(), 1, "no second addSource");
    }

    #[test]
    fn add_source_answers_by_class() {
        const SRC: &str = "POST /v1/modules/mail/ops/addSource";
        let dup = |m: &Mock| m.answer(IMPORT, 400, r#"{"error_id":"mail.duplicate","params":{"existing":"m0"}}"#, false);
        // a protected room, 403 (taken for rights by the client) and 400: passing, no stop
        for status in [403, 400] {
            let (m, c, tmp) = setup("src-protected");
            dup(&m);
            m.answer(SRC, status, r#"{"error_id":"room.protected"}"#, false);
            let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
            let Import::Done(e) = r else { panic!("{status}: no stop") };
            let h = e.held.unwrap();
            assert_eq!((e.status, h.source_of.as_deref(), h.retry_at), (Status::Pending, Some("m0"), Some(later(1))), "{status}");
        }
        // mail.not_importer: passing for SOURCE_TRIES tries, then booked without the source
        let (m, c, tmp) = setup("src-not-importer");
        dup(&m);
        m.answer(SRC, 404, r#"{"error_id":"mail.not_importer"}"#, false);
        let mut e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        for n in 1..SOURCE_TRIES {
            assert_eq!((e.status, e.held.as_ref().unwrap().again), (Status::Pending, n), "try {n}");
            e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 0, &mut |_| {}));
        }
        assert!(e.status == Status::Duplicate && e.held.is_none() && e.note.contains("addSource: mail.not_importer"), "{e:?}");
        assert_eq!(bodies(&m).len(), 1, "one import");
        assert_eq!(m.bodies(SRC).len(), SOURCE_TRIES as usize);
        // a refusal of rights: stop, the mail stays named
        let (m, c, tmp) = setup("src-stop");
        dup(&m);
        m.answer(SRC, 404, r#"{"error_id":"rights.denied"}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
        let Import::Stop(_, Some(e)) = r else { panic!("stop") };
        assert_eq!(e.held.unwrap().source_of.as_deref(), Some("m0"));
        // the kernel's trouble: infrastructure; next time only addSource
        let (m, c, tmp) = setup("src-infra");
        dup(&m);
        for _ in 0..3 {
            m.queue(SRC, 503, r#"{"error_id":"server.busy"}"#);
        }
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
        let Import::Infra(_, Some(e)) = r else { panic!("infra") };
        assert_eq!(e.held.as_ref().unwrap().source_of.as_deref(), Some("m0"));
        m.answer(SRC, 200, r#"{"mail":"m0","source":"s1","created":true}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 10, &mut |_| {}));
        assert_eq!((e.status, e.mail.as_deref()), (Status::Duplicate, Some("m0")));
        assert_eq!(bodies(&m).len(), 1, "no second import");
        // a paused channel: the run ends, addSource later
        let (m, c, tmp) = setup("src-pause");
        dup(&m);
        m.answer(SRC, 409, r#"{"error_id":"dms.channel_paused"}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
        let Import::Pause(_, Some(e)) = r else { panic!("pause") };
        let h = e.held.unwrap();
        assert_eq!((h.source_of.as_deref(), h.retry_at), (Some("m0"), Some(PAUSE_WAIT)));
    }

    #[test]
    fn the_probe_cannot_hold_a_pause_forever() {
        let ticketed = || Entry { status: Status::Pending, mail: None, attachments: 0, bytes: 5, ms: 0, note: String::new(), held: Some(Held { ticket: Some("tk_1".to_string().into()), ..Held::default() }) };
        let mut done = BTreeMap::new();
        done.insert(9, ticketed());
        // --max smaller than the due messages in front: the probe is picked first
        assert_eq!(select(vec![1, 2, 3, 9], &done, 1, true), [9]);
        assert_eq!(select(vec![1, 2, 3, 9], &done, 1, false), [1]);
        // the ticketed message left the folder (or its folder is not in the run): nothing to
        // take, no probe attempted, the pause is over after the run
        assert!(select(vec![1, 2, 3], &done, 10, true).is_empty());
        assert!(pause_over_after_run(true, false, false), "nothing attempted");
        assert!(!pause_over_after_run(true, true, false), "a probe was answered");
        assert!(!pause_over_after_run(true, false, true), "ended early: infrastructure, a stop, a pause");
        assert!(!pause_over_after_run(false, false, false), "no pause");
        // --new-only keeps the probe below its baseline
        let mut fs = FolderState { uid_validity: 1, done, new_after: Some(50) };
        let mut all = vec![9, 60];
        keep_new(&mut all, &mut fs, true);
        assert_eq!(all, [9, 60]);
        let mut all = vec![9, 60];
        keep_new(&mut all, &mut fs, false);
        assert_eq!(all, [60]);
    }

    #[test]
    fn a_pause_is_kept_in_the_state_and_ends_with_the_first_message_in() {
        let dir = std::env::temp_dir().join(format!("imap-pause-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let st = dir.join("state.json");
        let argv: Vec<String> = ["--state", st.to_str().unwrap(), "--secrets", "x", "--server", "http://127.0.0.1:9", "--token-file", "t", "--target-mailbox", "mb"].map(String::from).to_vec();
        let a = parse_args(&argv).unwrap();
        let mut state = State { version: 2, mailbox: "n".into(), target: "mailbox:mb".into(), ..Default::default() };
        let mut t = Totals::default();
        let held = Held { ticket: Some("tk_1".to_string().into()), folder: "INBOX".into(), ..Held::default() };
        let e = Entry { status: Status::Pending, mail: None, attachments: 0, bytes: 5, ms: 0, note: String::new(), held: Some(held) };
        // the client error's form: status, id, description
        assert!(outcome(Import::Pause("HTTP 409 dms.channel_paused: paused".into(), Some(e)), &mut state, "INBOX", 1, 5, &a, &mut t, 1000).is_none());
        assert_eq!(t.paused.as_deref(), Some("dms.channel_paused"), "the bare error id");
        assert_eq!(pause_id("HTTP 409 module.upgrade_pending: later"), "module.upgrade_pending");
        let saved = State::load(&st).unwrap();
        assert_eq!((saved.paused_until, saved.paused_why.as_str()), (Some(1000 + PAUSE_WAIT), "dms.channel_paused"));
        assert!(saved.pause_holds(1000) && !saved.pause_holds(1000 + PAUSE_WAIT));
        assert!(saved.probe_only(), "a message holds a ticket");
        // after the wait: a message that goes in ends the pause
        let mut state = saved;
        let mut t = Totals { probe: true, ..Totals::default() };
        let done = Entry { status: Status::Imported, mail: Some("m1".into()), attachments: 0, bytes: 5, ms: 0, note: String::new(), held: None };
        assert!(outcome(Import::Done(done), &mut state, "INBOX", 1, 5, &a, &mut t, 2000).is_some());
        assert_eq!((state.paused_until, t.probe), (None, false));
        // any answer for a probe message but a pause ends it too (here: a protected room)
        let mut paused = State { paused_until: Some(1), paused_why: "dms.channel_paused".into(), ..Default::default() };
        let mut t = Totals { probe: true, ..Totals::default() };
        let protected = Error::Refused { status: 403, error_id: PROTECTED.into(), description: String::new(), params: json!({}), hint: String::new() };
        let e = outcome(Import::Again(protected), &mut paused, "INBOX", 3, 5, &a, &mut t, 2000).unwrap();
        assert_eq!((e.status, paused.paused_until, t.probe, t.attempted), (Status::Pending, None, false, true));
        // infrastructure leaves it
        let mut paused = State { paused_until: Some(1), ..Default::default() };
        let mut t = Totals { probe: true, ..Totals::default() };
        assert!(outcome(Import::Infra("down".into(), None), &mut paused, "INBOX", 3, 5, &a, &mut t, 2000).is_none());
        assert_eq!((paused.paused_until, t.attempted), (Some(1), false));
        // no message with a ticket: nothing to probe with
        let lone = State { paused_until: Some(1), ..Default::default() };
        assert!(!lone.probe_only());
        // the older room contract: a passing answer waits, never failed
        let mut t = Totals::default();
        let again = Error::Refused { status: 409, error_id: "lock.held".into(), description: String::new(), params: json!({}), hint: String::new() };
        let e = outcome(Import::Again(again), &mut state, "INBOX", 2, 5, &a, &mut t, 3000).unwrap();
        assert_eq!((e.status, e.held.unwrap().retry_at), (Status::Pending, Some(3000 + later(1))));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn answers_follow_the_delivery_contract() {
        // stop: the run stops, the message keeps its ticket
        for id in ["mail.not_importer", "mail.not_a_mailbox", "dms.channel_retired", "mail.no_room"] {
            let (m, c, tmp) = setup("stop");
            m.answer(IMPORT, 404, &format!(r#"{{"error_id":"{id}"}}"#), false);
            let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
            let Import::Stop(msg, Some(e)) = r else { panic!("{id}: stop") };
            assert!(msg.contains(id), "{msg}");
            assert!(e.status == Status::Pending && e.held.unwrap().ticket.is_some(), "{id}");
        }
        // wait for the whole target: the run ends, the same body later
        for id in ["dms.channel_paused", "module.upgrade_pending"] {
            let (m, c, tmp) = setup("pause");
            m.answer(IMPORT, 409, &format!(r#"{{"error_id":"{id}"}}"#), false);
            let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 100, &mut |_| {});
            let Import::Pause(msg, Some(e)) = r else { panic!("{id}: pause") };
            // the message as the client gives it; the note and the JSON line take the bare id
            assert_eq!(pause_id(&msg), id, "{msg}");
            assert_eq!(e.note, format!("{id}; the same import again later"));
            let h = e.held.unwrap();
            assert_eq!((e.status, h.ticket.is_some(), h.retry_at), (Status::Pending, true, Some(100 + PAUSE_WAIT)), "{id}");
        }
        // passing: never final; the same key and body after a growing wait
        assert_eq!((later(1), later(2), later(3), later(9)), (120, 240, 480, 3600));
        for id in ["order.aborted", "order.retry", "tenant.busy", "version.changed", "idempotency.in_progress", "lock.held"] {
            let (m, c, tmp) = setup("again");
            m.answer(IMPORT, 409, &format!(r#"{{"error_id":"{id}"}}"#), false);
            let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
            let e = held_of(&r);
            let h = e.held.clone().unwrap();
            assert_eq!((e.status, h.ticket.is_some()), (Status::Pending, true), "{id}");
            // what the client already repeats as the kernel's trouble ends the run as
            // infrastructure (the same body next run); the others wait per message
            let e = if matches!(r, Import::Infra(..)) {
                e
            } else {
                assert_eq!((h.again, h.retry_at), (1, Some(later(1))), "{id}");
                let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), later(1), &mut |_| {}));
                assert_eq!((e.status, e.held.as_ref().unwrap().again), (Status::Pending, 2), "{id}: the wait grows");
                e
            };
            m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
            let r = import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 10_000, &mut |_| {});
            assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })), "{id}");
            assert_eq!(uploads(&m), 1, "{id}");
            let k = keys(&m);
            assert!(k.iter().all(|x| *x == k[0]), "{id}");
            let b = bodies(&m);
            assert!(b.iter().all(|x| *x == b[0]), "{id}");
        }
        // the ticket itself refused: a new upload, the same key
        let (m, c, tmp) = setup("reupload");
        m.queue(IMPORT, 404, r#"{"error_id":"upload.not_found"}"#);
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })));
        assert_eq!(uploads(&m), 2);
        let k = keys(&m);
        assert_eq!(k[0], k[1]);
    }

    #[test]
    fn a_duplicate_under_another_key_forgets_the_tickets() {
        let (m, c, tmp) = setup("dup");
        m.answer(IMPORT, 409, r#"{"error_id":"integrity.not_unique","params":{"type":"mail:Mail","attribute":"contentHash","existing":"m9"}}"#, false);
        let (r, said) = i3cm_tickets::capture(|| import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        let e = held_of(&r);
        assert_eq!((e.status, e.mail.as_deref(), e.held.is_none()), (Status::Duplicate, Some("m9"), true));
        assert_eq!(said, ["i3cm-imap: ticket forgotten: duplicate; 16 bytes"]);
    }

    #[test]
    fn new_uploads_are_limited_per_day() {
        let (m, c, tmp) = setup("limit");
        m.answer(IMPORT, 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {}));
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 10, &mut |_| {}));
        assert_eq!(uploads(&m), 3);
        assert_eq!((e.status, e.held.as_ref().unwrap().retry_at), (Status::Pending, Some(DAY)), "deferred: {e:?}");
        let e = held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 20, &mut |_| {}));
        assert_eq!(uploads(&m), 3, "no fourth upload");
        // a day after the first two uploads, two more (the third is younger)
        held_of(&import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), DAY, &mut |_| {}));
        assert_eq!(uploads(&m), 5);
    }

    #[test]
    fn in_progress_after_the_clients_repeats_keeps_the_tickets() {
        let (m, c, tmp) = setup("inprog");
        m.answer(IMPORT, 409, r#"{"error_id":"idempotency.in_progress"}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
        let Import::Done(e) = r else { panic!("pending") };
        assert!(e.status == Status::Pending && e.held.as_ref().unwrap().ticket.is_some());
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, true);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), Some(&e), 10, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, .. })));
        assert_eq!(uploads(&m), 1, "the stored body again");
        let b = bodies(&m);
        assert_eq!(b.first(), b.last());
    }

    #[test]
    fn the_upload_count_is_saved_before_the_upload() {
        let (m, c, tmp) = setup("count");
        m.queue("POST /upload/t1", 502, "");
        let mut seen = Vec::new();
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |e| {
            let h = e.held.as_ref().unwrap();
            seen.push((h.uploads.len(), h.ticket.is_some()));
        });
        assert_eq!(seen.first(), Some(&(1, false)), "counted and saved before the upload");
        let Import::Infra(_, Some(e)) = r else { panic!("infrastructure") };
        assert_eq!(e.held.unwrap().uploads.len(), 1, "a lost upload counts");
    }

    #[test]
    fn an_old_kernel_stops_the_run() {
        let (m, c, tmp) = setup("old");
        m.answer("POST /v1/upload-tokens", 404, r#"{"error_id":"route.not_found"}"#, false);
        let r = import_message(&c, &tmp, 3, &small(&[], "x"), None, 0, &mut |_| {});
        let Import::Stop(msg, _) = r else { panic!("stop") };
        assert!(msg.contains("upload.kernel_too_old"), "{msg}");
        assert!(bodies(&m).is_empty());
    }

    #[test]
    fn held_tickets_survive_the_state_file_and_hide_in_debug() {
        let h = Held { ticket: Some("tk_secret1".to_string().into()), folder: "INBOX".into(), uploads: vec![5], ..Held::default() };
        let e = Entry { status: Status::Pending, mail: None, attachments: 0, bytes: 1, ms: 0, note: String::new(), held: Some(h.clone()) };
        let back: Entry = serde_json::from_str(&serde_json::to_string(&e).unwrap()).unwrap();
        assert_eq!(back.held, Some(h));
        assert!(!format!("{e:?}").contains("tk_secret1"));
        let old: Entry = serde_json::from_str(r#"{"status":"imported","mail":null,"attachments":0,"bytes":1,"ms":0,"note":""}"#).unwrap();
        assert!(old.held.is_none());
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
        keep_new(&mut all, &mut fs, false);
        assert!(all.is_empty(), "first run: baseline only");
        assert_eq!(fs.new_after, Some(9));
        let mut all = vec![3, 5, 9, 10, 12];
        keep_new(&mut all, &mut fs, false);
        assert_eq!(all, vec![10, 12], "later: only what arrived");
        let mut empty = FolderState::default();
        let mut none: Vec<u32> = vec![];
        keep_new(&mut none, &mut empty, false);
        assert_eq!(empty.new_after, Some(0), "an empty folder takes everything that comes");
    }

    #[test]
    fn a_state_file_that_cannot_be_read_is_an_error_not_a_new_start() {
        let d = std::env::temp_dir().join(format!("imap-state-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        assert!(State::load(&d.join("none.json")).is_ok_and(|s| s.folders.is_empty() && s.version == 2), "no file: fresh");
        // a directory where the file should be: not readable
        assert!(State::load(&d).is_err());
        std::fs::write(d.join("bad.json"), b"{not json").unwrap();
        assert!(State::load(&d.join("bad.json")).is_err());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A client that reads `token` from a file of its own, with a short tick and wait.
    fn watching(m: &Mock, name: &str, token: &str) -> (Client, PathBuf) {
        let p = std::env::temp_dir().join(format!("imap-token-{name}-{}", std::process::id()));
        write_private(&p, token.as_bytes()).unwrap();
        let set = i3cm_token::Settings { tick: Duration::from_millis(30), wait: Duration::from_millis(300), pause: Duration::from_millis(20), who: "test".into() };
        let mut c = Client::watching(&m.base(), &p, set).unwrap();
        c.backoff = Duration::ZERO;
        (c, p)
    }

    fn carried(m: &Mock, route: &str, token: &str) -> usize {
        m.log().iter().filter(|l| l.starts_with(route) && l.contains(&format!(" auth=Bearer {token} "))).count()
    }

    #[test]
    fn a_new_token_file_is_taken_during_the_run_without_a_refusal() {
        let (m, _, tmp) = setup("token-timer");
        m.answer("GET /v1/drones/me", 200, r#"{"id":"drn_1"}"#, false);
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let (c, p) = watching(&m, "token-timer", "tok-a");
        c.start_timer();
        write_private(&p, b"tok-b").unwrap();
        let t0 = std::time::Instant::now();
        while c.token_pending() || carried(&m, "GET /v1/drones/me", "tok-b") == 0 {
            assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", m.log());
            std::thread::sleep(Duration::from_millis(10));
        }
        let flags = ["\\Seen".to_string()];
        let r = import_message(&c, &tmp, 3, &small(&flags, "2026-01-01T00:00:00+00:00"), None, 0, &mut |_| {});
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, held: None, .. })));
        assert_eq!(carried(&m, IMPORT, "tok-b"), 1);
    }

    #[test]
    fn a_revoked_token_with_a_new_file_repeats_the_call_once() {
        let (m, _, tmp) = setup("token-revoked");
        m.answer("GET /v1/drones/me", 200, r#"{"id":"drn_1"}"#, false);
        m.answer(IMPORT, 200, r#"{"mail":"m1","attachments":[]}"#, false);
        let (c, p) = watching(&m, "token-revoked", "tok-a");
        // the first request of the run acknowledges the token
        c.acknowledge();
        assert!(m.log()[0].starts_with("GET /v1/drones/me "), "{:?}", m.log());
        m.revoke_bearer("tok-a");
        write_private(&p, b"tok-b").unwrap();
        let flags = ["\\Seen".to_string()];
        let mut saved = Vec::new();
        let r = import_message(&c, &tmp, 3, &small(&flags, "2026-01-01T00:00:00+00:00"), None, 0, &mut |e| saved.push(e.clone()));
        assert!(matches!(r, Import::Done(Entry { status: Status::Imported, held: None, .. })));
        assert_eq!(uploads(&m), 1);
        assert_eq!(bodies(&m).len(), 1);
        assert!(saved.iter().all(|e| e.status == Status::Pending), "only the entry of this one upload");
        assert!(!c.no_token_left());
    }

    #[test]
    fn no_token_accepted_stops_after_the_wait() {
        let (m, _, tmp) = setup("token-dead");
        let (c, _) = watching(&m, "token-dead", "tok-a");
        m.expire_bearer("tok-a");
        let flags = ["\\Seen".to_string()];
        let r = import_message(&c, &tmp, 3, &small(&flags, "2026-01-01T00:00:00+00:00"), None, 0, &mut |_| {});
        assert!(matches!(r, Import::Stop(..)));
        assert!(c.no_token_left());
        assert_eq!(uploads(&m), 0);
    }
}
