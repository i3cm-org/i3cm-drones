//! The copy of a sent mail in the mailbox's IMAP folder of sent mails
//! (`sentCopy` of the order contract): one `APPEND` of the message as it
//! was sent, flagged `\Seen`.
//!
//! The IMAP access comes from the `mail:Mailbox`: `server` (`host` or
//! `host:port`, 993 by default), `account`, `credentialRef`. Port 143 uses
//! STARTTLS, every other port implicit TLS. mail has no `imapSecurity`
//! yet; should it add one, `tls` and `starttls` choose on any port and
//! `none` (plain text) is allowed only for hosts in `--smtp-plain-hosts`.
//! A mailbox reached otherwise (`access` other than `imap-password`) gets no
//! copy. The password is looked up in
//! the drone's secrets file as for SMTP and never leaves the process; the
//! certificate is checked against the system's roots and `--smtp-ca`.
//!
//! The folder is the one the job names; without one the folder the server
//! marks `\Sent` (RFC 6154), else one with a usual name (`Sent`, `Sent
//! Items`, `Sent Messages`, `Sent Mail`, `Gesendet`, `Gesendete Elemente`,
//! `Gesendete Objekte`), a top-level one first; never a `\Noselect` one.
//! No folder is created.

use crate::smtp::SmtpSender;
use i3cm_token::Client;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const IO_TIMEOUT: Duration = Duration::from_secs(60);

/// Folder names taken as the sent folder when none is marked `\Sent`.
const SENT_NAMES: &[&str] = &["sent", "sent items", "sent messages", "sent mail", "gesendet", "gesendete elemente", "gesendete objekte"];

/// How the IMAP server of a mailbox is reached.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ImapSecurity {
    Implicit,
    StartTls,
    Plain,
}

/// The IMAP access of a mailbox.
#[derive(Debug, Clone)]
pub(crate) struct Access {
    pub host: String,
    pub port: u16,
    pub tls: ImapSecurity,
    pub account: String,
    pub credential_ref: String,
}

/// Why no copy was made.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum NoCopy {
    /// The mailbox is not reached over IMAP with a password: nothing tried.
    NotImap(String),
    /// Tried, and it failed.
    Failed(String),
}

/// The IMAP access of the mailbox `id`, read from the core.
pub(crate) fn access_of(client: &Client, sender: &SmtpSender, id: &str) -> Result<Access, NoCopy> {
    let o = client.get(&format!("/v1/objects/{id}")).map_err(|e| NoCopy::Failed(format!("mailbox {id}: {}", e.error_id())))?;
    let parts = o.body["parts"].as_array().cloned().unwrap_or_default();
    let a = parts.iter().find(|p| p["type"] == "mail:Mailbox").map(|p| p["attributes"].clone()).ok_or_else(|| NoCopy::Failed(format!("{id} is no mail:Mailbox")))?;
    access_from(id, &a, sender)
}

/// The IMAP access from a mailbox's attributes.
pub(crate) fn access_from(id: &str, a: &serde_json::Value, sender: &SmtpSender) -> Result<Access, NoCopy> {
    let s = |k: &str| a[k].as_str().unwrap_or("").trim().to_string();
    match s("access").as_str() {
        "" | "imap-password" => {}
        x => return Err(NoCopy::NotImap(format!("mailbox {id} is reached by {x:?}, not over IMAP with a password"))),
    }
    let server = s("server");
    let (host, port) = crate::smtp::split_server(&server, 993).ok_or_else(|| NoCopy::Failed(format!("mailbox {id}: server {server:?} (host or host:port)")))?;
    let tls = match s("imapSecurity").as_str() {
        "tls" => ImapSecurity::Implicit,
        "starttls" => ImapSecurity::StartTls,
        "none" if sender.plain_allowed(&host) => ImapSecurity::Plain,
        "none" => return Err(NoCopy::Failed(format!("plain IMAP to {host} is not allowed (only --smtp-plain-hosts)"))),
        "" if port == 143 => ImapSecurity::StartTls,
        "" => ImapSecurity::Implicit,
        x => return Err(NoCopy::Failed(format!("mailbox {id}: imapSecurity {x:?}"))),
    };
    let account = s("account");
    let credential_ref = s("credentialRef");
    if account.is_empty() || credential_ref.is_empty() {
        return Err(NoCopy::Failed(format!("mailbox {id} has no account or credentialRef")));
    }
    Ok(Access { host, port, tls, account, credential_ref })
}

/// A folder name the drone can put into `APPEND` as it is: printable
/// ASCII without `"` and `\` (a name from `LIST` is ASCII already).
fn plain_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| (0x20..0x7f).contains(&b) && b != b'"' && b != b'\\')
}

/// A folder of the server: its name, whether it is marked `\Sent`,
/// whether it can be selected, its delimiter.
pub(crate) struct Folder {
    pub name: String,
    pub sent: bool,
    pub selectable: bool,
    pub delimiter: Option<String>,
}

/// The sent folder among the server's folders: the one marked `\Sent`,
/// else one with a usual name, a top-level one first; never one that
/// cannot be selected (`\Noselect`).
fn sent_folder(names: &[Folder]) -> Option<String> {
    let usable: Vec<&Folder> = names.iter().filter(|f| f.selectable).collect();
    if let Some(f) = usable.iter().find(|f| f.sent) {
        return Some(f.name.clone());
    }
    let last = |f: &Folder| -> String {
        match &f.delimiter {
            Some(d) if !d.is_empty() => f.name.rsplit(d.as_str()).next().unwrap_or(&f.name).to_string(),
            _ => f.name.clone(),
        }
    };
    let named: Vec<&&Folder> = usable.iter().filter(|f| SENT_NAMES.contains(&last(f).to_lowercase().as_str())).collect();
    named.iter().find(|f| last(f) == f.name).or(named.first()).map(|f| f.name.clone())
}

/// Appends `eml` to `folder` (none: the server's sent folder). Gives the
/// folder it went to.
pub(crate) fn append(sender: &SmtpSender, acc: &Access, folder: Option<&str>, eml: &[u8]) -> Result<String, String> {
    let password = sender.password(&acc.credential_ref, &acc.host)?;
    let client = connect(acc, sender.ca())?;
    let mut session = client.login(&acc.account, &password).map_err(|(e, _)| format!("IMAP login at {}: {}", acc.host, one_line(&e.to_string())))?;
    let r = (|| {
        let folder = match folder.map(str::trim).filter(|f| !f.is_empty()) {
            Some(f) => f.to_string(),
            None => {
                let names = session.list(Some(""), Some("*")).map_err(|e| format!("LIST: {}", one_line(&e.to_string())))?;
                let names: Vec<Folder> = names
                    .iter()
                    .map(|n| Folder {
                        name: n.name().to_string(),
                        sent: n.attributes().iter().any(|a| matches!(a, imap_proto::NameAttribute::Sent)),
                        selectable: !n.attributes().iter().any(|a| matches!(a, imap_proto::NameAttribute::NoSelect)),
                        delimiter: n.delimiter().map(String::from),
                    })
                    .collect();
                sent_folder(&names).ok_or_else(|| "the server has no folder of sent mails (none marked \\Sent, none called Sent)".to_string())?
            }
        };
        if !plain_name(&folder) {
            return Err(format!("folder {folder:?}: only printable ASCII without quotes and backslashes"));
        }
        // in CRLF, as IMAP wants it (the stored original may have bare LF)
        session.append(&folder, &crate::smtp::crlf(eml)).flag(imap::types::Flag::Seen).finish().map_err(|e| format!("APPEND to {folder}: {}", one_line(&e.to_string())))?;
        Ok(folder)
    })();
    let _ = session.logout();
    r
}

fn one_line(s: &str) -> String {
    s.chars().map(|c| if c.is_control() { ' ' } else { c }).take(300).collect()
}

/// The TLS connector with the system's roots and the further one.
fn tls_connector(ca: Option<&[u8]>) -> Result<rustls_connector::RustlsConnector, String> {
    use rustls_connector::rustls::pki_types::pem::PemObject;
    use rustls_connector::rustls::pki_types::CertificateDer;
    use rustls_connector::rustls::{ClientConfig, RootCertStore};
    let mut roots = RootCertStore::empty();
    if let Ok(certs) = rustls_connector::rustls_native_certs::load_native_certs() {
        for c in certs {
            let _ = roots.add(c);
        }
    }
    if let Some(pem) = ca {
        for c in CertificateDer::pem_slice_iter(pem) {
            let c = c.map_err(|e| format!("--smtp-ca: {e}"))?;
            roots.add(c).map_err(|e| format!("--smtp-ca: {e}"))?;
        }
    }
    if roots.is_empty() {
        return Err("no root certificates: the system store is empty; set SSL_CERT_FILE or SSL_CERT_DIR".into());
    }
    Ok(ClientConfig::builder().with_root_certificates(roots).with_no_client_auth().into())
}

/// One line of the server before TLS (at most 8 KiB), byte by byte so
/// nothing of the TLS stream after it is taken.
fn read_line(s: &mut TcpStream) -> std::io::Result<String> {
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

fn first_is(s: &str, word: &str) -> bool {
    s.split_whitespace().next().is_some_and(|t| t.eq_ignore_ascii_case(word))
}

/// Opens the connection with timeouts: implicit TLS, STARTTLS, or plain
/// text for a host in `--smtp-plain-hosts`.
fn connect(acc: &Access, ca: Option<&[u8]>) -> Result<imap::Client<imap::Connection>, String> {
    let (host, port) = (acc.host.as_str(), acc.port);
    let addrs: Vec<_> = (host, port).to_socket_addrs().map_err(|e| format!("resolve {host}: {e}"))?.collect();
    let mut last = format!("resolve {host}: no address");
    let mut tcp = None;
    for a in &addrs {
        match TcpStream::connect_timeout(a, CONNECT_TIMEOUT) {
            Ok(t) => {
                tcp = Some(t);
                break;
            }
            Err(e) => last = format!("connect {host}:{port}: {e}"),
        }
    }
    let mut tcp = tcp.ok_or(last)?;
    tcp.set_read_timeout(Some(IO_TIMEOUT)).and_then(|_| tcp.set_write_timeout(Some(IO_TIMEOUT))).map_err(|e| format!("socket timeouts: {e}"))?;
    let tls = |tcp: TcpStream| -> Result<imap::Connection, String> {
        match tls_connector(ca)?.connect(host, tcp) {
            Ok(s) => Ok(Box::new(s)),
            Err(rustls_connector::HandshakeError::WouldBlock(_)) => Err(format!("TLS handshake with {host}:{port}: no answer")),
            Err(rustls_connector::HandshakeError::Failure(e)) => Err(format!("TLS handshake with {host}:{port}: {e}")),
        }
    };
    let greeting = |c: &mut imap::Client<imap::Connection>| c.read_greeting().map(|_| ()).map_err(|e| format!("greeting of {host}:{port}: {}", one_line(&e.to_string())));
    match acc.tls {
        ImapSecurity::Implicit => {
            let mut c = imap::Client::new(tls(tcp)?);
            greeting(&mut c)?;
            Ok(c)
        }
        ImapSecurity::Plain => {
            let mut c = imap::Client::new(Box::new(tcp) as imap::Connection);
            greeting(&mut c)?;
            Ok(c)
        }
        ImapSecurity::StartTls => {
            let g = read_line(&mut tcp).map_err(|e| format!("greeting of {host}:{port}: {e}"))?;
            if !g.strip_prefix('*').is_some_and(|r| r.starts_with(' ') && first_is(r, "OK")) {
                return Err(format!("greeting of {host}:{port}: not OK"));
            }
            tcp.write_all(b"a0 STARTTLS\r\n").map_err(|e| format!("STARTTLS at {host}:{port}: {e}"))?;
            for _ in 0..100 {
                let line = read_line(&mut tcp).map_err(|e| format!("STARTTLS at {host}:{port}: {e}"))?;
                if let Some(rest) = line.strip_prefix("a0 ") {
                    if !first_is(rest, "OK") {
                        return Err(format!("{host}:{port} refuses STARTTLS"));
                    }
                    let mut c = imap::Client::new(tls(tcp)?);
                    c.greeting_read = true;
                    return Ok(c);
                }
            }
            Err(format!("STARTTLS at {host}:{port}: no answer"))
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    /// A plain IMAP server for one folder list: takes `LOGIN`, `LIST`,
    /// `APPEND` (literal) and `LOGOUT`; keeps what was appended, by folder.
    /// `refuse_append`: every `APPEND` is answered `NO`.
    /// Folder and message of each `APPEND`.
    pub type Appended = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

    pub struct FakeImap {
        pub port: u16,
        pub appended: Appended,
        pub logins: Arc<Mutex<Vec<String>>>,
    }

    pub fn fake_imap(folders: &'static [(&'static str, &'static str)], refuse_append: bool) -> FakeImap {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let appended: Appended = Arc::default();
        let logins = Arc::new(Mutex::new(Vec::new()));
        let (ap, lg) = (appended.clone(), logins.clone());
        std::thread::spawn(move || {
            for c in l.incoming().flatten() {
                let (ap, lg) = (ap.clone(), lg.clone());
                std::thread::spawn(move || {
                    let mut w = c.try_clone().unwrap();
                    let mut r = BufReader::new(c);
                    let _ = w.write_all(b"* OK fake IMAP ready\r\n");
                    let mut line = String::new();
                    while r.read_line(&mut line).unwrap_or(0) > 0 {
                        let l = line.trim_end().to_string();
                        line.clear();
                        let (tag, rest) = l.split_once(' ').unwrap_or((&l, ""));
                        let cmd = rest.split_whitespace().next().unwrap_or("").to_ascii_uppercase();
                        match cmd.as_str() {
                            "LOGIN" => {
                                lg.lock().unwrap().push(rest.to_string());
                                let _ = w.write_all(format!("{tag} OK logged in\r\n").as_bytes());
                            }
                            "LIST" => {
                                for (attrs, name) in folders {
                                    let _ = w.write_all(format!("* LIST ({attrs}) \"/\" \"{name}\"\r\n").as_bytes());
                                }
                                let _ = w.write_all(format!("{tag} OK LIST done\r\n").as_bytes());
                            }
                            "APPEND" => {
                                let folder = rest.split('"').nth(1).unwrap_or("").to_string();
                                let n: usize = rest.rsplit('{').next().and_then(|x| x.trim_end_matches('}').parse().ok()).unwrap_or(0);
                                let _ = w.write_all(b"+ go ahead\r\n");
                                let mut buf = vec![0u8; n + 2];
                                if r.read_exact(&mut buf).is_err() {
                                    return;
                                }
                                buf.truncate(n);
                                if refuse_append {
                                    let _ = w.write_all(format!("{tag} NO [TRYCREATE] no such folder\r\n").as_bytes());
                                } else {
                                    ap.lock().unwrap().push((folder, buf));
                                    let _ = w.write_all(format!("{tag} OK APPEND done\r\n").as_bytes());
                                }
                            }
                            "LOGOUT" => {
                                let _ = w.write_all(format!("* BYE\r\n{tag} OK bye\r\n").as_bytes());
                                return;
                            }
                            _ => {
                                let _ = w.write_all(format!("{tag} BAD unknown\r\n").as_bytes());
                            }
                        }
                    }
                });
            }
        });
        FakeImap { port, appended, logins }
    }

    pub fn sender(dir: &std::path::Path) -> SmtpSender {
        std::fs::create_dir_all(dir).unwrap();
        let secrets = dir.join("secrets.json");
        i3cm_core_client::write_private(&secrets, br#"{"kasse": "pw"}"#).unwrap();
        SmtpSender::new(&secrets, &dir.join("journal"), vec!["127.0.0.1".into()], 6000, 6000, None).unwrap()
    }

    fn dir(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("sentcopy-{name}-{}", std::process::id()))
    }

    #[test]
    fn the_access_comes_from_the_mailbox() {
        let s = sender(&dir("access"));
        let a = access_from("mb1", &json!({"server": "imap.example.org", "account": "k@example.org", "credentialRef": "kasse"}), &s).unwrap();
        assert_eq!((a.host.as_str(), a.port, a.tls), ("imap.example.org", 993, ImapSecurity::Implicit));
        let a = access_from("mb1", &json!({"server": "imap.example.org:143", "account": "k", "credentialRef": "kasse"}), &s).unwrap();
        assert_eq!(a.tls, ImapSecurity::StartTls);
        let a = access_from("mb1", &json!({"server": "imap.example.org:143", "imapSecurity": "tls", "account": "k", "credentialRef": "kasse"}), &s).unwrap();
        assert_eq!(a.tls, ImapSecurity::Implicit);
        assert!(matches!(access_from("mb1", &json!({"server": "imap.example.org", "imapSecurity": "none", "account": "k", "credentialRef": "kasse"}), &s), Err(NoCopy::Failed(m)) if m.contains("not allowed")));
        assert_eq!(access_from("mb1", &json!({"server": "127.0.0.1:1430", "imapSecurity": "none", "account": "k", "credentialRef": "kasse"}), &s).unwrap().tls, ImapSecurity::Plain);
        assert!(matches!(access_from("mb1", &json!({"server": "x", "access": "graph", "account": "k"}), &s), Err(NoCopy::NotImap(_))));
        assert!(matches!(access_from("mb1", &json!({"server": "x", "account": "k"}), &s), Err(NoCopy::Failed(_))));
    }

    #[test]
    fn the_sent_folder_is_the_marked_one_else_a_usual_name() {
        let n = |v: &[(&str, bool, bool)]| v.iter().map(|(n, s, sel)| Folder { name: n.to_string(), sent: *s, selectable: *sel, delimiter: Some("/".to_string()) }).collect::<Vec<_>>();
        assert_eq!(sent_folder(&n(&[("INBOX", false, true), ("Sent", false, true), ("Outbox", true, true)])), Some("Outbox".into()));
        assert_eq!(sent_folder(&n(&[("INBOX", false, true), ("INBOX/Sent Items", false, true)])), Some("INBOX/Sent Items".into()));
        assert_eq!(sent_folder(&n(&[("INBOX", false, true), ("Archive", false, true)])), None);
        // a top-level one first, never one that cannot be selected
        assert_eq!(sent_folder(&n(&[("INBOX/Sent", false, true), ("Sent", false, true)])), Some("Sent".into()));
        assert_eq!(sent_folder(&n(&[("Sent", true, false), ("Gesendete Elemente", false, true)])), Some("Gesendete Elemente".into()));
        assert_eq!(sent_folder(&n(&[("Gesendet", false, false)])), None);
        assert!(plain_name("Sent Items") && !plain_name("a\"b") && !plain_name("Gesendete Elemente\u{e4}") && !plain_name(""));
    }

    #[test]
    fn appends_to_the_folder_marked_sent() {
        let f = fake_imap(&[("\\HasNoChildren", "INBOX"), ("\\HasNoChildren \\Sent", "Sent Items")], false);
        let s = sender(&dir("append"));
        let acc = Access { host: "127.0.0.1".into(), port: f.port, tls: ImapSecurity::Plain, account: "k@example.org".into(), credential_ref: "kasse".into() };
        let eml = b"Message-ID: <a@x>\r\n\r\nHallo\r\n";
        assert_eq!(append(&s, &acc, None, eml).unwrap(), "Sent Items");
        assert_eq!(f.appended.lock().unwrap().as_slice(), &[("Sent Items".to_string(), eml.to_vec())]);
        assert!(f.logins.lock().unwrap()[0].contains("k@example.org"));
        // a folder the job names wins; bare LF goes as CRLF
        assert_eq!(append(&s, &acc, Some("Archive/Out"), b"Message-ID: <a@x>\n\nHallo\n").unwrap(), "Archive/Out");
        assert_eq!(f.appended.lock().unwrap()[1], ("Archive/Out".to_string(), eml.to_vec()));
        // no sent folder: an error, nothing appended
        let f = fake_imap(&[("\\HasNoChildren", "INBOX")], false);
        let acc = Access { port: f.port, ..acc };
        assert!(append(&s, &acc, None, eml).unwrap_err().contains("no folder of sent mails"));
        assert!(f.appended.lock().unwrap().is_empty());
        // refused
        let f = fake_imap(&[("\\Sent", "Sent")], true);
        let acc = Access { port: f.port, ..acc };
        assert!(append(&s, &acc, None, eml).unwrap_err().starts_with("APPEND to Sent"));
        // no password for the reference
        let acc = Access { credential_ref: "other".into(), ..acc };
        assert!(append(&s, &acc, None, eml).is_err());
    }
}
