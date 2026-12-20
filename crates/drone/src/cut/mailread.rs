//! The mail module's parsing library `mail-read` as the cutting drone's
//! reader: [`mail_read::parse::read_streaming`] hands every entry to the
//! callback with its bytes, and the result names the headers and texts of
//! the mail and of each nested mail. Paths, names, media types, the inline
//! flag, Content-IDs and the key come out exactly as the module reads them.
//! For a re-check, [`mail_read::stored::Stored::of_streamed`] gives the
//! values the module stored, built the module's way.

use super::reader::{Header, Item, Limits, MailReader, NestedItem, NestedMail, PartItem, ReadError, StoredLimits, Texts, Top, Warning};
use chrono::{DateTime, SecondsFormat, Utc};
use mail_read::parse::{self, EntryKind, StreamOptions, StreamedMail};

/// The pinned revision of `mail-read` (as in `Cargo.toml`); part of the
/// cutting drone's `toolVersion`.
pub const REVISION: &str = "49d2dfacb2614bd5bfd348b82d2d7a9b39a8a8a8";

/// The reader over `mail-read`.
pub struct MailRead;

/// Marks an error that the callback gave, not the library.
const STOPPED: &str = "\u{0}cut.stopped";

impl MailReader for MailRead {
    fn revision(&self) -> String {
        format!("mail-read@{}", &REVISION[..7])
    }

    fn read(&self, raw: &[u8], received_at: Option<&str>, limits: &Limits, each: &mut dyn FnMut(Item<'_>) -> Result<(), String>) -> Result<Top, ReadError> {
        let received = received_at.and_then(|r| DateTime::parse_from_rfc3339(r).ok()).map(|d| d.with_timezone(&Utc));
        // `level` stays the module's: it decides which nested mails become
        // mails, and with them the key.
        // The cutting drone's limits of the library (the same as
        // `Limits::DRONE`, whose counts the child checks again).
        let r = parse::read_streaming(raw, received, mail_read::Limits::CUT, StreamOptions { markdown: limits.markdown }, |e, bytes| {
            let item = match e.kind {
                EntryKind::Part => Item::Part(PartItem { path: &e.path, filename: &e.name, media_type: &e.media_type, inline: e.inline, content_id: e.content_id.as_deref(), data: bytes }),
                EntryKind::Mail => Item::Nested(NestedItem { path: &e.path, filename: &e.name, raw: bytes }),
            };
            each(item).map_err(|_| STOPPED.to_string())
        });
        let s = match r {
            Ok(s) => s,
            Err(m) if m == STOPPED => return Err(ReadError::Stopped),
            Err(m) => return Err(ReadError::Mail(library_error(&m))),
        };
        let mut header = header(&s.mail);
        header.received_at = Some(time(&s.mail.received_at));
        let mut nested = Vec::new();
        collect(&s.mail, &mut nested);
        let warnings = s.warnings.iter().map(|w| Warning::new(w.id, w.detail.clone())).collect();
        Ok(Top { header, texts: texts(&s.mail), warnings, nested })
    }

    fn stored(&self, raw: &[u8], limits: StoredLimits) -> Result<serde_json::Value, ReadError> {
        let lim = match limits {
            StoredLimits::Module => mail_read::Limits::MODULE,
            StoredLimits::Cut => mail_read::Limits::CUT,
        };
        // The values need no Markdown and no bytes of the entries.
        let s = parse::read_streaming(raw, None, lim, StreamOptions { markdown: false }, |_, _| Ok(())).map_err(|m| ReadError::Mail(library_error(&m)))?;
        Ok(mail_read::stored::Stored::of_streamed(&s.mail).to_json())
    }
}

/// An error of the library: JSON as the module answers it, else plain text.
fn library_error(m: &str) -> Warning {
    match serde_json::from_str::<serde_json::Value>(m) {
        Ok(v) if v["error_id"].is_string() => Warning::new(v["error_id"].as_str().unwrap_or_default(), v["description"].as_str().unwrap_or_default()),
        _ => Warning::new("mail.unparsable", m.chars().take(500).collect::<String>()),
    }
}

fn time(t: &DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn header(m: &StreamedMail) -> Header {
    let h = &m.header;
    Header {
        message_id: h.message_id.clone(),
        subject: h.subject.clone(),
        from: h.from.clone(),
        from_name: h.from_name.clone(),
        to: h.to.clone(),
        cc: h.cc.clone(),
        bcc: h.bcc.clone(),
        reply_to: h.reply_to.clone(),
        sent_at: h.sent_at.as_ref().map(time),
        date_as_written: h.date_as_written.clone(),
        received_at: None,
        in_reply_to: h.in_reply_to.clone(),
        references: h.references.clone(),
        content_type: h.content_type.clone(),
    }
}

fn texts(m: &StreamedMail) -> Texts {
    Texts { txt: m.txt.clone(), html: m.html.clone() }
}

/// The headers and texts of every nested mail, at every level.
fn collect(m: &StreamedMail, out: &mut Vec<NestedMail>) {
    for e in &m.embedded {
        out.push(NestedMail { path: e.entry.path.clone(), header: header(&e.mail), texts: texts(&e.mail) });
        collect(&e.mail, out);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Path, name and bytes of each entry handed out.
    type Seen = Vec<(String, String, Vec<u8>)>;

    fn read(raw: &str) -> (Result<Top, ReadError>, Seen) {
        let mut seen = Vec::new();
        let r = MailRead.read(raw.as_bytes(), Some("2026-12-02T00:00:00Z"), &Limits::DRONE, &mut |i| {
            match i {
                Item::Part(p) => seen.push((p.path.to_string(), p.filename.to_string(), p.data.to_vec())),
                Item::Nested(n) => seen.push((n.path.to_string(), n.filename.to_string(), n.raw.to_vec())),
            }
            Ok(())
        });
        (r, seen)
    }

    const MAIL: &str = "From: A <a@example.org>\r\nTo: b@example.org\r\nSubject: Hallo\r\nDate: Tue, 1 Dec 2026 10:00:00 +0000\r\nMessage-ID: <m1@example.org>\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b1\"\r\n\r\n--b1\r\nContent-Type: text/plain; charset=utf-8\r\n\r\nHallo Welt\r\n--b1\r\nContent-Type: application/pdf\r\nContent-Disposition: attachment; filename=\"a.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\nUERG\r\n--b1\r\nContent-Type: message/rfc822\r\nContent-Disposition: attachment; filename=\"inner.eml\"\r\n\r\nFrom: c@example.org\r\nSubject: inner\r\nDate: Mon, 30 Nov 2026 09:00:00 +0000\r\n\r\ninner text\r\n--b1--\r\n";

    #[test]
    fn reads_parts_nested_mails_and_headers_as_the_module() {
        let (r, seen) = read(MAIL);
        let top = r.expect("read");
        assert_eq!(top.header.subject.as_deref(), Some("Hallo"));
        assert_eq!(top.header.sent_at.as_deref(), Some("2026-12-01T10:00:00Z"));
        assert_eq!(top.header.received_at.as_deref(), Some("2026-12-02T00:00:00Z"));
        assert!(top.texts.txt.as_deref().unwrap_or("").contains("Hallo Welt"));
        let pdf = seen.iter().find(|(_, n, _)| n == "a.pdf").expect("the pdf");
        assert_eq!(pdf.2, b"PDF");
        let inner = seen.iter().find(|(_, _, d)| d.starts_with(b"From: c@")).expect("the nested mail");
        let n = top.nested.iter().find(|n| n.path == inner.0).expect("its headers");
        assert_eq!(n.header.subject.as_deref(), Some("inner"));
        assert!(n.texts.txt.as_deref().unwrap_or("").contains("inner text"));
    }

    #[test]
    fn a_stopped_callback_and_an_unreadable_mail() {
        let r = MailRead.read(MAIL.as_bytes(), None, &Limits::DRONE, &mut |_| Err("cut.write: full".into()));
        assert_eq!(r.err(), Some(ReadError::Stopped));
        let r = MailRead.read(b"no headers at all", None, &Limits::DRONE, &mut |_| Ok(()));
        match r {
            Err(ReadError::Mail(w)) => assert!(w.error_id.starts_with("mail."), "{w:?}"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_stored_values_are_those_of_the_module_reading() {
        let s = MailRead.stored(MAIL.as_bytes(), StoredLimits::Module).expect("read");
        assert_eq!(MailRead.stored(MAIL.as_bytes(), StoredLimits::Cut).expect("read"), s, "within the module's limits both read alike");
        let p = parse::parse(MAIL.as_bytes(), None).expect("parse");
        assert_eq!(s, mail_read::stored::Stored::of_mail(&p.mail).to_json());
        assert_eq!(s["subject"], "Hallo");
        assert_eq!(s["sentAt"], "2026-12-01T10:00:00Z");
        assert_eq!(s["attachments"], 1, "the nested mail does not count");
        assert!(s["contentHash"].as_str().unwrap().starts_with("mailv2:"));
        assert!(matches!(MailRead.stored(b"no headers at all", StoredLimits::Module), Err(ReadError::Mail(_))));
        // more objects than the module's limits: refused there, read under the cut's
        let mut many = String::from("From: a@example.org\r\nDate: Tue, 1 Dec 2026 10:00:00 +0000\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"b\"\r\n\r\n");
        for i in 0..=mail_read::Limits::MODULE.objects {
            many.push_str(&format!("--b\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"f{i}.bin\"\r\n\r\nx\r\n"));
        }
        many.push_str("--b--\r\n");
        match MailRead.stored(many.as_bytes(), StoredLimits::Module) {
            Err(ReadError::Mail(w)) => assert_eq!(w.error_id, "mail.too_many_parts"),
            other => panic!("{other:?}"),
        }
        assert_eq!(MailRead.stored(many.as_bytes(), StoredLimits::Cut).expect("read")["attachments"], mail_read::Limits::MODULE.objects + 1);
    }

    #[test]
    fn the_revision_is_the_pinned_one() {
        assert!(include_str!("../../Cargo.toml").contains(REVISION), "Cargo.toml pins another mail-read revision");
        assert_eq!(MailRead.revision(), format!("mail-read@{}", &REVISION[..7]));
    }
}
