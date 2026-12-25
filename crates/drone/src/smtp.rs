//! The built-in `smtp` executor of the job mode: hands a finished mail
//! (`.eml`, unchanged) to the SMTP server of its mailbox. The envelope sender
//! is the mailbox's `smtpAccount` (else `account`), the recipients come from
//! the job, never from the headers. The password is resolved locally through
//! `smtpCredentialRef` (else `credentialRef`) in a secrets file (mode 0600)
//! and never leaves this process.
//!
//! Exactly once: a journal entry per job records the Message-ID before the
//! send and `accepted` once the server took the mail. Finding `accepted` for
//! the same Message-ID again (the report was lost), the drone reports without
//! sending a second time.

use i3cm_core_client::Error;
use i3cm_token::Client;
use lettre::address::Envelope;
use lettre::transport::smtp::authentication::Credentials;
use lettre::transport::smtp::authentication::DEFAULT_MECHANISMS;
use lettre::transport::smtp::client::{Certificate, SmtpConnection, TlsParameters};
use lettre::transport::smtp::commands::{Data, Mail, Rcpt};
use lettre::transport::smtp::extension::{ClientId, Extension, MailBodyParameter, MailParameter};
use lettre::transport::smtp::response::{Response, Severity};
use lettre::Address;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq)]
pub enum Security {
    Tls,
    StartTls,
    /// Plain SMTP, only for hosts named with `--smtp-plain-hosts` (a test
    /// catcher on an internal network).
    None,
}

#[derive(Debug, Clone)]
pub struct Mailbox {
    pub id: String,
    pub host: String,
    pub port: u16,
    pub security: Security,
    /// The SMTP login.
    pub account: String,
    /// The envelope sender: the login for mail's `mail:sendJob` before the
    /// order contract, the job's `sendFrom` with it.
    pub from: String,
    pub credential_ref: String,
    /// Mails per minute through this mailbox (`sendRate`), if it sets one;
    /// otherwise the drone's `--smtp-rate` applies.
    pub rate: Option<f64>,
}

impl Mailbox {
    /// A mailbox's SMTP access from its settings: `server` is `host` or
    /// `host:port`, `security` `tls` (the default), `starttls` or `none`.
    pub(crate) fn build(id: &str, server: &str, security: &str, account: String, from: String, credential_ref: String, rate: Option<f64>) -> Result<Mailbox, String> {
        if server.is_empty() {
            return Err(format!("mailbox {id} has no smtpServer"));
        }
        let security = match security {
            "starttls" => Security::StartTls,
            "tls" | "" => Security::Tls,
            "none" => Security::None,
            x => return Err(format!("smtpSecurity {x:?}")),
        };
        let (host, port) = split_server(server, match security {
            Security::Tls => 465,
            Security::StartTls => 587,
            Security::None => 25,
        })
        .ok_or_else(|| format!("smtpServer {server:?} (host or host:port; IPv6 literals are not supported)"))?;
        Ok(Mailbox { id: id.into(), host, port, security, account, from, credential_ref, rate })
    }

    /// The mailbox as the order contract's `mail:sendJob` names it: `{id,
    /// smtpServer, smtpSecurity, account, secretRef, sendFrom, rate}`; the
    /// envelope sender is `sendFrom`, else the login.
    pub(crate) fn from_job(m: &serde_json::Value) -> Result<Mailbox, String> {
        let s = |k: &str| m[k].as_str().unwrap_or("").trim().to_string();
        let id = s("id");
        if id.is_empty() {
            return Err("the job's mailbox has no id".into());
        }
        let account = s("account");
        let from = if s("sendFrom").is_empty() { account.clone() } else { s("sendFrom") };
        if account.is_empty() || s("secretRef").is_empty() {
            return Err(format!("mailbox {id}: the job names no account or secretRef"));
        }
        Mailbox::build(&id, &s("smtpServer"), &s("smtpSecurity"), account, from, s("secretRef"), rate(&m["rate"]))
    }
}

pub enum MailboxError {
    Core(Error),
    Bad(String),
}

pub enum Sent {
    /// The server accepted the mail; its answer.
    Accepted(String),
    /// 4xx or no connection: try again later.
    Transient(String),
    /// 5xx: the server will not take this mail.
    Permanent(String),
    /// The server refused the login (AUTH, or a 530/534/535 before the
    /// message), or offers none: stop for this mailbox, the job stays.
    Login(String),
    /// No usable password for the mailbox (missing, or not bound to the
    /// host): nothing was asked of the server.
    Secret(String),
    /// This server cannot take the mail as it is, before MAIL: the error id
    /// (`send.no_smtputf8`: addresses beyond ASCII, no SMTPUTF8 offered;
    /// `send.no_8bitmime`: 8-bit content, no 8BITMIME offered) and why.
    Unsendable(&'static str, String),
    /// No usable connection to the server (connect, DNS, TLS or STARTTLS,
    /// the greeting and EHLO): it says nothing about the mail.
    Connect(String),
    /// The journal could not note the send: nothing was sent.
    Journal(String),
    /// The connection broke after the message was on the wire, without an
    /// answer: whether the server took the mail is not known.
    Unclear(String),
}

/// A journal entry of one job: the Message-ID, its state (`begun`: the
/// attempt was noted, nothing talked to a server yet; `taken`: the SMTP
/// dialogue started; `accepted`: the server took the mail), the server's
/// answer, and with the order contract the attempt's number and the outcome
/// of the copy into the sent folder.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub(crate) message_id: String,
    pub(crate) state: String,
    #[serde(default)]
    pub(crate) response: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) attempt: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) copy: Option<String>,
    /// When the server took the mail (RFC 3339).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) at: Option<String>,
    /// Why the drone itself found the mail unsendable (`failed` without a
    /// server's refusal), e.g. `send.no_smtputf8`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error_id: Option<String>,
}

pub struct SmtpSender {
    secrets: BTreeMap<String, i3cm_core_client::Secret>,
    plain_hosts: Vec<String>,
    /// A further root certificate (PEM) to trust, e.g. a test CA.
    ca: Option<Vec<u8>>,
    journal: PathBuf,
    /// Least time between two sends through one mailbox.
    gap: Duration,
    /// Least gap a mailbox's own rate may set (`--smtp-rate-max`).
    min_gap: Duration,
    /// Per mailbox: when its next send may start.
    next: Mutex<HashMap<String, Instant>>,
    /// SMTP connections open now, and at most (`--smtp-connections`).
    open: Mutex<usize>,
    closed: std::sync::Condvar,
    max_open: usize,
}

/// One of the sender's SMTP connections in use.
struct Connection<'a>(&'a SmtpSender);

impl Drop for Connection<'_> {
    fn drop(&mut self) {
        *self.0.open.lock().unwrap() -= 1;
        self.0.closed.notify_one();
    }
}

/// Longest gap a mailbox's rate may set, in seconds (a rate of 1/min).
const MAX_GAP_S: f64 = 60.0;

/// A send rate (mails per minute) as the mail module gives it; none for
/// anything but a positive finite number.
pub fn rate(v: &serde_json::Value) -> Option<f64> {
    v.as_f64().filter(|n| n.is_finite() && *n > 0.0)
}

/// A header of the mail's header section (case-insensitive name), unfolded.
pub fn header(eml: &[u8], name: &str) -> Option<String> {
    let text = String::from_utf8_lossy(eml);
    let head = text.split("\r\n\r\n").next().unwrap_or("").split("\n\n").next().unwrap_or("");
    let mut found: Option<String> = None;
    for line in head.lines() {
        if line.starts_with([' ', '\t']) {
            if let Some(f) = found.as_mut() {
                f.push(' ');
                f.push_str(line.trim());
            }
            continue;
        }
        if found.is_some() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case(name) {
                found = Some(v.trim().to_string());
            }
        }
    }
    found
}

/// `host` or `host:port` (port above 0); IPv6 literals, schemes and
/// whitespace give `None`.
pub fn split_server(server: &str, default_port: u16) -> Option<(String, u16)> {
    if server.contains(['[', ']', '/']) || server.contains(char::is_whitespace) {
        return None;
    }
    match server.split_once(':') {
        Some((h, p)) if !h.is_empty() => p.parse::<u16>().ok().filter(|p| *p > 0).map(|p| (h.to_string(), p)),
        Some(_) => None,
        None if server.is_empty() => None,
        None => Some((server.to_string(), default_port)),
    }
}

pub fn now_rfc3339() -> String {
    crate::now_utc()
}

impl SmtpSender {
    pub fn new(secrets: &Path, journal: &Path, plain_hosts: Vec<String>, per_minute: u32, max_per_minute: u32, ca: Option<&Path>) -> Result<SmtpSender, String> {
        let ca = match ca {
            Some(p) => {
                let pem = std::fs::read(p).map_err(|e| format!("{}: {e}", p.display()))?;
                Certificate::from_pem(&pem).map_err(|e| format!("{}: {e}", p.display()))?;
                Some(pem)
            }
            None => None,
        };
        let secrets = i3cm_core_client::load_secrets(secrets)?;
        std::fs::create_dir_all(journal).map_err(|e| format!("journal: {e}"))?;
        Ok(SmtpSender {
            secrets,
            plain_hosts,
            ca,
            journal: journal.to_path_buf(),
            gap: Duration::from_secs_f64(60.0 / per_minute.max(1) as f64),
            min_gap: Duration::from_secs_f64(60.0 / max_per_minute.max(1) as f64),
            next: Mutex::new(HashMap::new()),
            open: Mutex::new(0),
            closed: std::sync::Condvar::new(),
            max_open: 4,
        })
    }

    /// At most `n` SMTP connections at once (at least one).
    pub fn with_connections(mut self, n: usize) -> SmtpSender {
        self.max_open = n.max(1);
        self
    }

    /// Waits for a free connection; it is free again when the guard drops.
    /// True when it had to wait.
    fn connection(&self) -> (Connection<'_>, bool) {
        let mut open = self.open.lock().unwrap();
        let waited = *open >= self.max_open;
        while *open >= self.max_open {
            open = self.closed.wait(open).unwrap();
        }
        *open += 1;
        (Connection(self), waited)
    }

    /// Time between two sends through a mailbox: from its rate, at least
    /// `--smtp-rate-max` apart and at most one minute (the job loop is
    /// sequential, a longer wait would hold up every other mailbox and the
    /// drone's stop); without a rate, `--smtp-rate`.
    fn gap_for(&self, mb: &Mailbox) -> Duration {
        mb.rate.map_or(self.gap, |r| Duration::from_secs_f64((60.0 / r).min(MAX_GAP_S)).max(self.min_gap))
    }

    /// The SMTP access of a `mail:Mailbox`.
    pub fn mailbox(&self, client: &Client, id: &str) -> Result<Mailbox, MailboxError> {
        let o = client.get(&format!("/v1/objects/{id}")).map_err(MailboxError::Core)?;
        let parts = o.body["parts"].as_array().cloned().unwrap_or_default();
        let a = parts.iter().find(|p| p["type"] == "mail:Mailbox").map(|p| p["attributes"].clone()).ok_or_else(|| MailboxError::Bad(format!("{id} is no mail:Mailbox")))?;
        let s = |k: &str| a[k].as_str().unwrap_or("").to_string();
        let pick = |a: String, b: String| if a.is_empty() { b } else { a };
        let account = pick(s("smtpAccount"), s("account"));
        Mailbox::build(id, &s("smtpServer"), &s("smtpSecurity"), account.clone(), account, pick(s("smtpCredentialRef"), s("credentialRef")), rate(&a["sendRate"])).map_err(MailboxError::Bad)
    }

    fn entry_path(&self, job: &str) -> PathBuf {
        self.journal.join(format!("{}.json", job.replace(['/', '.'], "_")))
    }

    fn write_entry(&self, job: &str, e: &Entry) -> Result<(), String> {
        i3cm_core_client::write_private(&self.entry_path(job), &serde_json::to_vec(e).unwrap_or_default()).map_err(|err| format!("journal {}: {err}", self.entry_path(job).display()))
    }

    /// The job's journal entry, if it has one that can be read.
    pub(crate) fn noted(&self, job: &str) -> Option<Entry> {
        std::fs::read(self.entry_path(job)).ok().and_then(|b| serde_json::from_slice(&b).ok())
    }

    /// Writes the job's journal entry.
    pub(crate) fn note(&self, job: &str, e: &Entry) -> Result<(), String> {
        self.write_entry(job, e)
    }

    /// The password of a credential reference for a host the core named.
    pub(crate) fn password(&self, reference: &str, host: &str) -> Result<String, String> {
        i3cm_core_client::password_for(&self.secrets, reference, host, true)
    }

    /// Whether plain text is allowed to this host (`--smtp-plain-hosts`).
    pub(crate) fn plain_allowed(&self, host: &str) -> bool {
        self.plain_hosts.iter().any(|h| h == host)
    }

    /// The further root certificate (PEM), if one is set.
    pub(crate) fn ca(&self) -> Option<&[u8]> {
        self.ca.as_deref()
    }

    /// What a send needs before any server is asked: plain text allowed,
    /// the password, the envelope. `Secret` without a usable password,
    /// `Permanent` for the rest.
    pub(crate) fn prepare(&self, mb: &Mailbox, rcpt: &[String]) -> Result<(String, Envelope), Sent> {
        if mb.security == Security::None && !self.plain_allowed(&mb.host) {
            return Err(Sent::Permanent(format!("plain SMTP to {} is not allowed (only --smtp-plain-hosts)", mb.host)));
        }
        let password = self.password(&mb.credential_ref, &mb.host).map_err(Sent::Secret)?;
        let from: Option<Address> = mb.from.parse().ok();
        let to: Result<Vec<Address>, _> = rcpt.iter().map(|r| r.parse::<Address>()).collect();
        let envelope = match (from, to) {
            (Some(f), Ok(t)) => Envelope::new(Some(f), t).map_err(|e| Sent::Permanent(format!("envelope: {e}")))?,
            _ => return Err(Sent::Permanent("sender or recipient is no address".into())),
        };
        Ok((password, envelope))
    }

    /// Removes the journal entry once the job is reported.
    pub fn forget(&self, job: &str) {
        let _ = std::fs::remove_file(self.entry_path(job));
    }

    pub fn send(&self, job: &str, mb: &Mailbox, rcpt: &[String], eml: &[u8], message_id: &str) -> Sent {
        self.send_attempt(job, mb, rcpt, eml, message_id, None)
    }

    /// [`SmtpSender::send`], the journal entry carrying the attempt's
    /// number (order contract).
    pub(crate) fn send_attempt(&self, job: &str, mb: &Mailbox, rcpt: &[String], eml: &[u8], message_id: &str, attempt: Option<i64>) -> Sent {
        if let Some(e) = self.noted(job) {
            if e.state == "accepted" && e.message_id == message_id {
                return Sent::Accepted(e.response);
            }
        }
        let (password, envelope) = match self.prepare(mb, rcpt) {
            Ok(p) => p,
            Err(s) => return s,
        };
        // Pace per mailbox: its own rate (at most --smtp-rate-max), else the
        // drone's. The slot is taken under the lock, the wait is outside it,
        // so one slow mailbox does not hold up the others.
        {
            let gap = self.gap_for(mb);
            let now = Instant::now();
            let slot = {
                let mut next = self.next.lock().unwrap();
                let slot = next.get(&mb.id).copied().filter(|t| *t > now).unwrap_or(now);
                next.insert(mb.id.clone(), slot + gap);
                slot
            };
            let wait = slot.saturating_duration_since(Instant::now());
            if !wait.is_zero() {
                std::thread::sleep(wait);
            }
        }
        // Only then a connection: waiting for a slot holds none. A send that
        // had to wait for one moves the mailbox's next slot on, so the
        // mailbox does not catch up in a burst.
        let (_connection, waited) = self.connection();
        if waited {
            let after = Instant::now() + self.gap_for(mb);
            let mut next = self.next.lock().unwrap();
            let e = next.entry(mb.id.clone()).or_insert(after);
            if *e < after {
                *e = after;
            }
        }
        let tls = match mb.security {
            Security::None => None,
            _ => {
                let mut b = TlsParameters::builder(mb.host.clone());
                if let Some(pem) = &self.ca {
                    match Certificate::from_pem(pem) {
                        Ok(c) => b = b.add_root_certificate(c),
                        Err(e) => return Sent::Connect(format!("TLS: {e}")),
                    }
                }
                // the drone's TLS setup, not the mail's
                match b.build_rustls() {
                    Ok(p) => Some(p),
                    Err(e) => return Sent::Connect(format!("TLS: {e}")),
                }
            }
        };
        // Without a note of the send it does not go: a later holder could
        // not tell it went.
        if let Err(e) = self.write_entry(job, &Entry { message_id: message_id.into(), state: "taken".into(), attempt, ..Default::default() }) {
            return Sent::Journal(e);
        }
        match dialogue(mb, tls.as_ref(), &password, &envelope, &crlf(eml)) {
            Ok(r) => {
                let response = format!("{} {}", r.code(), r.message().collect::<Vec<_>>().join(" "));
                if let Err(e) = self.write_entry(job, &Entry { message_id: message_id.into(), state: "accepted".into(), response: response.clone(), attempt, copy: None, at: Some(now_rfc3339()), error_id: None }) {
                    eprintln!("smtp: WARNING: {job}: the server took {message_id}, but the journal could not note it ({e}); reported from this process only");
                }
                // Test hook for the acceptance test "crash between SMTP and the report".
                if std::env::var_os("I3CM_DRONE_TEST_ABORT_AFTER_SMTP").is_some() {
                    eprintln!("smtp: test hook: aborting after the server accepted {message_id}");
                    std::process::abort();
                }
                Sent::Accepted(response)
            }
            Err(f) => f.sent(),
        }
    }
}

/// The mail with CRLF line endings, the canonical form of SMTP and IMAP:
/// a bare LF or a bare CR becomes CRLF (stored originals may have either).
/// A mail in CRLF already comes back unchanged.
pub(crate) fn crlf(eml: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    let canonical = eml.iter().enumerate().all(|(i, b)| match b {
        b'\r' => eml.get(i + 1) == Some(&b'\n'),
        b'\n' => i > 0 && eml[i - 1] == b'\r',
        _ => true,
    });
    if canonical {
        return std::borrow::Cow::Borrowed(eml);
    }
    let mut out = Vec::with_capacity(eml.len() + eml.len() / 32);
    let mut i = 0;
    while i < eml.len() {
        match eml[i] {
            b'\r' => {
                out.extend_from_slice(b"\r\n");
                if eml.get(i + 1) == Some(&b'\n') {
                    i += 1;
                }
            }
            b'\n' => out.extend_from_slice(b"\r\n"),
            b => out.push(b),
        }
        i += 1;
    }
    std::borrow::Cow::Owned(out)
}

/// The step of the SMTP dialogue an error came in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Connect, greeting, EHLO, STARTTLS.
    Connect,
    /// AUTH.
    Auth,
    /// MAIL, RCPT, DATA: the message is not on the wire yet.
    Envelope,
    /// The message and its end: the server may have taken it.
    Message,
}

/// An error of the SMTP dialogue and the step it came in.
#[derive(Debug)]
struct Fault {
    phase: Phase,
    text: String,
    /// The server's status, if it answered with one.
    code: Option<String>,
    permanent: bool,
    /// The client's own error (no AUTH offered, no common mechanism).
    client: bool,
    /// This server cannot take the mail as it is: the error id.
    unsendable: Option<&'static str>,
}

impl Fault {
    fn at(phase: Phase) -> impl Fn(lettre::transport::smtp::Error) -> Fault + Copy {
        move |e| Fault { phase, text: e.to_string(), code: e.status().map(|c| c.to_string()), permanent: e.is_permanent(), client: e.is_client(), unsendable: None }
    }

    /// A positive answer of the wrong kind: out of step with the server.
    fn unexpected(phase: Phase, r: &Response) -> Fault {
        Fault { phase, text: format!("unexpected reply code {}", r.code()), code: None, permanent: false, client: false, unsendable: None }
    }

    /// The server cannot take the mail as it is (found before MAIL).
    fn unsendable(id: &'static str, text: &str) -> Fault {
        Fault { phase: Phase::Envelope, text: text.into(), code: None, permanent: true, client: true, unsendable: Some(id) }
    }

    fn sent(self) -> Sent {
        match self.phase {
            _ if self.unsendable.is_some() => Sent::Unsendable(self.unsendable.unwrap_or("send.rejected"), self.text),
            // refused for good at the login, or no login possible (no AUTH
            // offered, no common mechanism): the mailbox's setup
            Phase::Auth if self.permanent || self.client => Sent::Login(self.text),
            // authentication or STARTTLS asked for at MAIL or RCPT: the login's
            Phase::Envelope if matches!(self.code.as_deref(), Some("530" | "534" | "535")) => Sent::Login(self.text),
            // no usable connection (a 4xx greeting stays a retry)
            Phase::Connect if !self.code.as_deref().is_some_and(|c| c.starts_with('4')) => Sent::Connect(self.text),
            // the message went over the wire, no status came back: the
            // server may have taken it
            Phase::Message if self.code.is_none() => Sent::Unclear(self.text),
            _ if self.permanent => Sent::Permanent(self.text),
            // before the message, a break without a status is a retry:
            // the server cannot have taken the mail
            _ => Sent::Transient(self.text),
        }
    }
}

/// The SMTP dialogue, step by step, so an error tells whether the message
/// was on the wire.
fn dialogue(mb: &Mailbox, tls: Option<&TlsParameters>, password: &str, envelope: &Envelope, eml: &[u8]) -> Result<Response, Fault> {
    let timeout = Some(Duration::from_secs(60));
    let hello = ClientId::default();
    let wrapper = if mb.security == Security::Tls { tls } else { None };
    let mut conn = SmtpConnection::connect((mb.host.as_str(), mb.port), timeout, &hello, wrapper, None).map_err(Fault::at(Phase::Connect))?;
    let r = (|| {
        if mb.security == Security::StartTls {
            let Some(p) = tls else {
                return Err(Fault { phase: Phase::Connect, text: "STARTTLS required, but no TLS parameters".into(), code: None, permanent: false, client: true, unsendable: None });
            };
            conn.starttls(p, &hello).map_err(Fault::at(Phase::Connect))?;
        }
        conn.auth(DEFAULT_MECHANISMS, &Credentials::new(mb.account.clone(), password.to_string())).map_err(Fault::at(Phase::Auth))?;
        let mut options = vec![];
        if envelope.from().into_iter().chain(envelope.to()).any(|a| !AsRef::<str>::as_ref(a).is_ascii()) {
            if !conn.server_info().supports_feature(Extension::SmtpUtfEight) {
                return Err(Fault::unsendable("send.no_smtputf8", "the envelope has addresses beyond ASCII, and the server offers no SMTPUTF8"));
            }
            options.push(MailParameter::SmtpUtfEight);
        }
        if !eml.is_ascii() {
            if !conn.server_info().supports_feature(Extension::EightBitMime) {
                return Err(Fault::unsendable("send.no_8bitmime", "the mail has 8-bit content, and the server offers no 8BITMIME"));
            }
            options.push(MailParameter::Body(MailBodyParameter::EightBitMime));
        }
        let env = Fault::at(Phase::Envelope);
        conn.command(Mail::new(envelope.from().cloned(), options)).map_err(env)?;
        for to in envelope.to() {
            conn.command(Rcpt::new(to.clone(), vec![])).map_err(env)?;
        }
        let go = conn.command(Data).map_err(env)?;
        if go.code().severity != Severity::PositiveIntermediate {
            return Err(Fault::unexpected(Phase::Envelope, &go));
        }
        let done = conn.message(eml).map_err(Fault::at(Phase::Message))?;
        if done.code().severity != Severity::PositiveCompletion {
            return Err(Fault::unexpected(Phase::Message, &done));
        }
        Ok(done)
    })();
    conn.abort();
    r
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::Arc;

    /// Envelope sender, envelope recipients, data of each caught mail.
    pub type Caught = Arc<Mutex<Vec<(String, Vec<String>, Vec<u8>)>>>;

    /// A tiny SMTP catcher: AUTH PLAIN accepted, DATA stored; `reject` gives
    /// this code to RCPT TO (`535`: to AUTH; `drop`: the connection breaks
    /// after the data, before its answer).
    pub struct Catcher {
        pub port: u16,
        pub mails: Caught,
        stop: Arc<std::sync::atomic::AtomicBool>,
    }

    /// The catcher's thread ends with it, and its socket closes: the tests
    /// of one process open many.
    impl Drop for Catcher {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = std::net::TcpStream::connect(("127.0.0.1", self.port));
        }
    }

    pub fn catcher(reject: Option<&'static str>) -> Catcher {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let mails: Caught = Arc::default();
        let m = mails.clone();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped = stop.clone();
        std::thread::spawn(move || {
            for c in l.incoming().flatten() {
                if stopped.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                let mut w = c.try_clone().unwrap();
                let mut r = BufReader::new(c);
                if reject == Some("drop-greeting") {
                    continue;
                }
                let _ = write!(w, "220 catcher\r\n");
                let (mut from, mut to) = (String::new(), Vec::new());
                loop {
                    let mut line = String::new();
                    if r.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let up = line.to_ascii_uppercase();
                    if up.starts_with("EHLO") {
                        match reject {
                            Some("no-auth") => {
                                let _ = write!(w, "250 catcher\r\n");
                            }
                            Some("no-utf8" | "drop-auth") => {
                                let _ = write!(w, "250-catcher\r\n250-8BITMIME\r\n250 AUTH PLAIN LOGIN\r\n");
                            }
                            Some("no-8bit") => {
                                let _ = write!(w, "250-catcher\r\n250-SMTPUTF8\r\n250 AUTH PLAIN LOGIN\r\n");
                            }
                            _ => {
                                let _ = write!(w, "250-catcher\r\n250-SMTPUTF8\r\n250-8BITMIME\r\n250 AUTH PLAIN LOGIN\r\n");
                            }
                        }
                    } else if up.starts_with("AUTH") {
                        if reject == Some("drop-auth") {
                            break;
                        }
                        if let Some(code) = reject.filter(|c| ["530", "534", "535", "504", "538"].contains(c)) {
                            let _ = write!(w, "{code} 5.7.8 authentication failed\r\n");
                        } else {
                            let _ = write!(w, "235 ok\r\n");
                        }
                    } else if up.starts_with("MAIL FROM") && reject == Some("530-mail") {
                        let _ = write!(w, "530 5.7.0 authentication required\r\n");
                    } else if up.starts_with("MAIL FROM") {
                        from = line[10..].trim().to_string();
                        let _ = write!(w, "250 ok\r\n");
                    } else if up.starts_with("RCPT TO") {
                        if reject == Some("drop-rcpt") {
                            break;
                        }
                        match reject.filter(|c| c.len() == 3 && !["530", "534", "535", "504", "538"].contains(c)) {
                            Some(code) => {
                                let _ = write!(w, "{code} no\r\n");
                            }
                            None => {
                                to.push(line[8..].trim().to_string());
                                let _ = write!(w, "250 ok\r\n");
                            }
                        }
                    } else if up.starts_with("DATA") {
                        let _ = write!(w, "354 go\r\n");
                        let mut data = Vec::new();
                        loop {
                            let mut l = String::new();
                            r.read_line(&mut l).unwrap();
                            if l == ".\r\n" {
                                break;
                            }
                            data.extend_from_slice(l.as_bytes());
                        }
                        m.lock().unwrap().push((from.clone(), to.clone(), data));
                        if reject == Some("drop") {
                            // the connection breaks before the answer to the data
                            break;
                        }
                        let _ = write!(w, "250 queued as Q1\r\n");
                    } else if up.starts_with("QUIT") {
                        let _ = write!(w, "221 bye\r\n");
                        break;
                    } else {
                        let _ = write!(w, "250 ok\r\n");
                    }
                }
            }
        });
        Catcher { port, mails, stop }
    }

    fn sender(dir: &Path) -> SmtpSender {
        std::fs::create_dir_all(dir).unwrap();
        let s = dir.join("secrets.json");
        i3cm_core_client::write_private(&s, br#"{"mb-1": "pw"}"#).unwrap();
        SmtpSender::new(&s, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap()
    }

    fn mb(port: u16) -> Mailbox {
        Mailbox { id: "m1".into(), host: "127.0.0.1".into(), port, security: Security::None, account: "kasse@example.org".into(), from: "kasse@example.org".into(), credential_ref: "mb-1".into(), rate: None }
    }

    const EML: &[u8] = b"From: kasse@example.org\r\nTo: a@example.org\r\nMessage-ID: <m1@example.org>\r\nSubject: Test\r\n\r\nHallo\r\n";

    #[test]
    fn the_mailbox_rate_paces_its_sends() {
        let dir = std::env::temp_dir().join(format!("smtp-rate-{}", std::process::id()));
        let c = catcher(None);
        let s = sender(&dir);
        let rcpt = vec!["a@example.org".to_string()];
        // 300 per minute: 0.2 s between two mails of this mailbox
        let m = Mailbox { rate: Some(300.0), ..mb(c.port) };
        let t = Instant::now();
        for i in 0..3 {
            let id = format!("<r{i}@example.org>");
            assert!(matches!(s.send(&format!("r{i}"), &m, &rcpt, EML, &id), Sent::Accepted(_)));
        }
        assert!(t.elapsed() >= Duration::from_millis(400), "{:?}", t.elapsed());
        // While one mailbox waits for its slot in another thread, a second
        // mailbox is not held up.
        let slow = Mailbox { rate: Some(6.0), ..mb(c.port) }; // 10 s apart
        assert!(matches!(s.send("s0", &slow, &rcpt, EML, "<s0@example.org>"), Sent::Accepted(_)));
        std::thread::scope(|sc| {
            sc.spawn(|| s.send("s1", &slow, &rcpt, EML, "<s1@example.org>"));
            std::thread::sleep(Duration::from_millis(100));
            let other = Mailbox { id: "m2".into(), ..mb(c.port) };
            let t = Instant::now();
            assert!(matches!(s.send("o1", &other, &rcpt, EML, "<o1@example.org>"), Sent::Accepted(_)));
            assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
        });
        assert_eq!(rate(&serde_json::json!(30)), Some(30.0));
        assert_eq!(rate(&serde_json::json!(0.5)), Some(0.5));
        assert_eq!(rate(&serde_json::json!(0)), None);
        assert_eq!(rate(&serde_json::json!(-3)), None);
        assert_eq!(rate(&serde_json::json!("30")), None);
        assert_eq!(rate(&serde_json::Value::Null), None);
    }

    #[test]
    fn a_tiny_rate_waits_at_most_a_minute() {
        let dir = std::env::temp_dir().join(format!("smtp-tiny-{}", std::process::id()));
        let s = sender(&dir);
        let c = catcher(None);
        let m = Mailbox { rate: Some(0.001), ..mb(c.port) };
        let rcpt = vec!["a@example.org".to_string()];
        let t = Instant::now();
        assert!(matches!(s.send("t0", &m, &rcpt, EML, "<t0@example.org>"), Sent::Accepted(_)));
        // the next slot reserved by the send is one minute on, not 1000 minutes
        let next = *s.next.lock().unwrap().get("m1").unwrap();
        let ahead = next.duration_since(t);
        assert!(ahead >= Duration::from_secs(60) && ahead < Duration::from_secs(65), "{ahead:?}");
        assert_eq!(s.gap_for(&Mailbox { rate: None, ..mb(1) }), s.gap);
    }

    #[test]
    fn connections_are_bounded() {
        let dir = std::env::temp_dir().join(format!("smtp-conn-{}", std::process::id()));
        let s = sender(&dir).with_connections(1);
        let (first, waited) = s.connection();
        assert!(!waited);
        let got = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|sc| {
            let h = sc.spawn(|| {
                let (_c, waited) = s.connection();
                assert!(waited);
                got.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            std::thread::sleep(Duration::from_millis(300));
            assert!(!got.load(std::sync::atomic::Ordering::SeqCst), "a second connection while the first is open");
            drop(first);
            h.join().unwrap();
            assert!(got.load(std::sync::atomic::Ordering::SeqCst));
        });
        assert_eq!(*s.open.lock().unwrap(), 0);
    }

    #[test]
    fn the_operator_ceiling_bounds_a_mailbox_rate() {
        let dir = std::env::temp_dir().join(format!("smtp-cap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sp = dir.join("secrets.json");
        i3cm_core_client::write_private(&sp, br#"{"mb-1": "pw"}"#).unwrap();
        // at most 300 per minute, whatever the mailbox says
        let s = SmtpSender::new(&sp, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 300, None).unwrap();
        let c = catcher(None);
        let m = Mailbox { rate: Some(1e9), ..mb(c.port) };
        let rcpt = vec!["a@example.org".to_string()];
        let t = Instant::now();
        for i in 0..3 {
            assert!(matches!(s.send(&format!("c{i}"), &m, &rcpt, EML, &format!("<c{i}@example.org>")), Sent::Accepted(_)));
        }
        assert!(t.elapsed() >= Duration::from_millis(400), "{:?}", t.elapsed());
    }

    #[test]
    fn sends_once_and_keeps_bcc_in_the_envelope() {
        let dir = std::env::temp_dir().join(format!("smtp-t1-{}", std::process::id()));
        let c = catcher(None);
        let s = sender(&dir);
        let rcpt = vec!["a@example.org".to_string(), "hidden@example.org".to_string()];
        let r = s.send("j1", &mb(c.port), &rcpt, EML, "<m1@example.org>");
        assert!(matches!(r, Sent::Accepted(ref x) if x.contains("250")), "accepted");
        // the report was lost: the same job again sends nothing
        assert!(matches!(s.send("j1", &mb(c.port), &rcpt, EML, "<m1@example.org>"), Sent::Accepted(_)));
        let mails = c.mails.lock().unwrap();
        assert_eq!(mails.len(), 1, "exactly once");
        assert_eq!(mails[0].1.len(), 2, "both recipients in the envelope");
        assert!(mails[0].1.iter().any(|t| t.contains("hidden@example.org")));
        assert!(!String::from_utf8_lossy(&mails[0].2).to_ascii_lowercase().contains("hidden"), "not in the mail itself");
        drop(mails);
        s.forget("j1");
        assert!(!s.entry_path("j1").exists());
    }

    #[test]
    fn refusals_and_plain_hosts() {
        let dir = std::env::temp_dir().join(format!("smtp-t2-{}", std::process::id()));
        let s = sender(&dir);
        let rcpt = vec!["a@example.org".to_string()];
        assert!(matches!(s.send("j2", &mb(catcher(Some("550")).port), &rcpt, EML, "<m2@x>"), Sent::Permanent(_)));
        assert!(matches!(s.send("j3", &mb(catcher(Some("451")).port), &rcpt, EML, "<m3@x>"), Sent::Transient(_)));
        let mut other = mb(catcher(None).port);
        other.host = "localhost".into();
        assert!(matches!(s.send("j4", &other, &rcpt, EML, "<m4@x>"), Sent::Permanent(ref d) if d.contains("plain")), "plain only for named hosts");
        let mut nocred = mb(catcher(None).port);
        nocred.credential_ref = "missing".into();
        assert!(matches!(s.send("j5", &nocred, &rcpt, EML, "<m5@x>"), Sent::Secret(_)));
    }

    #[test]
    fn a_break_is_unclear_only_once_the_message_was_on_the_wire() {
        let dir = std::env::temp_dir().join(format!("smtp-t3-{}", std::process::id()));
        let s = sender(&dir);
        let rcpt = vec!["a@example.org".to_string()];
        // no connection, a break at the greeting: the connection's
        assert!(matches!(s.send("j1", &mb(catcher(Some("drop-greeting")).port), &rcpt, EML, "<m1@x>"), Sent::Connect(_)));
        // port 1: nothing listens there, and no test binds it
        assert!(matches!(s.send("j0", &mb(1), &rcpt, EML, "<m0@x>"), Sent::Connect(_)));
        // a break after the greeting, before the message: retry
        assert!(matches!(s.send("j2", &mb(catcher(Some("drop-rcpt")).port), &rcpt, EML, "<m2@x>"), Sent::Transient(_)));
        // after the message: it may have it
        let c = catcher(Some("drop"));
        assert!(matches!(s.send("j3", &mb(c.port), &rcpt, EML, "<m3@x>"), Sent::Unclear(_)));
        assert_eq!(c.mails.lock().unwrap().len(), 1);
        // every refusal of the login for good is the login's
        for code in ["535", "530", "504", "538"] {
            assert!(matches!(s.send("j4", &mb(catcher(Some(code)).port), &rcpt, EML, "<m4@x>"), Sent::Login(ref d) if d.contains(code)), "{code}");
        }
        // no login possible (no AUTH offered): the login's; a break at AUTH: retry
        assert!(matches!(s.send("j6", &mb(catcher(Some("no-auth")).port), &rcpt, EML, "<m6@x>"), Sent::Login(_)));
        assert!(matches!(s.send("j7", &mb(catcher(Some("drop-auth")).port), &rcpt, EML, "<m7@x>"), Sent::Transient(_)));
        // addresses beyond ASCII: SMTPUTF8 when offered, else refused before MAIL
        let utf8 = vec!["jörg@example.org".to_string()];
        let offered = catcher(None);
        assert!(matches!(s.send("j8", &mb(offered.port), &utf8, EML, "<m8@x>"), Sent::Accepted(_)));
        assert_eq!(offered.mails.lock().unwrap().len(), 1);
        let none = catcher(Some("no-utf8"));
        assert!(matches!(s.send("j9", &mb(none.port), &utf8, EML, "<m9@x>"), Sent::Unsendable("send.no_smtputf8", _)));
        assert!(none.mails.lock().unwrap().is_empty());
        // 8-bit content: BODY=8BITMIME when offered, else refused before MAIL
        let eight = b"From: kasse@example.org\r\nMessage-ID: <e@x>\r\n\r\nGr\xc3\xbc\xc3\x9fe\r\n";
        assert!(matches!(s.send("j10", &mb(offered.port), &rcpt, eight, "<e@x>"), Sent::Accepted(_)));
        let no8 = catcher(Some("no-8bit"));
        assert!(matches!(s.send("j11", &mb(no8.port), &rcpt, eight, "<e2@x>"), Sent::Unsendable("send.no_8bitmime", _)));
        assert!(no8.mails.lock().unwrap().is_empty());
        // authentication asked for at MAIL: the login's
        assert!(matches!(s.send("j12", &mb(catcher(Some("530-mail")).port), &rcpt, EML, "<m12@x>"), Sent::Login(ref d) if d.contains("530")));
        // a server without STARTTLS when it is required: the connection's
        let plain = catcher(None);
        let mut starttls = mb(plain.port);
        starttls.security = Security::StartTls;
        match s.send("j5", &starttls, &rcpt, EML, "<m5@x>") {
            Sent::Connect(d) => assert!(d.contains("STARTTLS"), "{d}"),
            Sent::Transient(d) | Sent::Permanent(d) | Sent::Login(d) | Sent::Unclear(d) | Sent::Journal(d) | Sent::Accepted(d) | Sent::Secret(d) | Sent::Unsendable(_, d) => panic!("not the connection's: {d}"),
        }
    }

    #[test]
    fn line_endings_become_crlf() {
        assert!(matches!(crlf(b"a\r\nb\r\n"), std::borrow::Cow::Borrowed(_)), "CRLF unchanged");
        assert_eq!(&*crlf(b"a\nb\n"), b"a\r\nb\r\n");
        assert_eq!(&*crlf(b"a\rb\r"), b"a\r\nb\r\n");
        assert_eq!(&*crlf(b"a\r\nb\nc\rd\n\re"), b"a\r\nb\r\nc\r\nd\r\n\r\ne");
        assert_eq!(&*crlf(b"\n\n"), b"\r\n\r\n");
        assert_eq!(&*crlf(b""), b"");
        // sent so: a dot at a line's start is doubled, the mail ends in CRLF.CRLF
        let dir = std::env::temp_dir().join(format!("smtp-t4-{}", std::process::id()));
        let s = sender(&dir);
        let c = catcher(None);
        let eml = b"From: kasse@example.org\nMessage-ID: <m1@example.org>\nSubject: x\n\nfirst\n.\n.dot\rlast";
        assert!(matches!(s.send("j1", &mb(c.port), &["a@example.org".to_string()], eml, "<m1@example.org>"), Sent::Accepted(_)));
        let mails = c.mails.lock().unwrap();
        assert_eq!(mails[0].2, b"From: kasse@example.org\r\nMessage-ID: <m1@example.org>\r\nSubject: x\r\n\r\nfirst\r\n..\r\n..dot\r\nlast\r\n".to_vec());
    }

    #[test]
    fn smtp_server_is_host_or_host_port() {
        assert_eq!(split_server("smtp.example.org", 465), Some(("smtp.example.org".into(), 465)));
        assert_eq!(split_server("smtp.example.org:2525", 465), Some(("smtp.example.org".into(), 2525)));
        for bad in ["::1", "[::1]:465", "h:0", ":25", "h:", "a b", "smtps://h", "h:1:2", ""] {
            assert_eq!(split_server(bad, 465), None, "{bad}");
        }
    }

    #[test]
    fn headers_of_the_header_section_only() {
        let eml = b"Subject: a\r\n folded\r\nBcc: x@y\r\n\r\nBcc: not a header\r\n";
        assert_eq!(header(eml, "subject").as_deref(), Some("a folded"));
        assert_eq!(header(eml, "BCC").as_deref(), Some("x@y"));
        assert_eq!(header(EML, "bcc"), None);
        assert_eq!(header(EML, "message-id").as_deref(), Some("<m1@example.org>"));
    }
}
