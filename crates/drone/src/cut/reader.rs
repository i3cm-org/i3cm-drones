//! The mail reader of the cutting drone: what it is given and what it gives.
//!
//! The reader runs in the cutting child (see [`super::child`]), never in the
//! drone's own process. It reads one original with limits given as
//! parameters and hands every entry to a callback, one after the other:
//! each part decoded, each nested mail with its raw bytes. It never keeps
//! the data of all entries at once. The headers and texts of the topmost
//! mail come back at the end.
//!
//! The reader must cut exactly as the mail module does when it cuts a mail
//! itself: paths, file names (of nested mails as well), media types, the
//! inline flag, the cleaning of the headers and the depth limit come from the
//! module's own parsing library, `mail-read` (see [`super::mailread`] and
//! [`built_in`]).

use serde::{Deserialize, Serialize};

/// Parts of one mail read at most (the module's own reading takes fewer):
/// `mail_read::Limits::CUT`.
pub const MAX_PARTS: usize = mail_read::Limits::CUT.objects;
/// Nested mails of one mail read at most.
pub const MAX_NESTED: usize = mail_read::Limits::CUT.embedded;
/// Levels of nested mails; a deeper one stays a part. The module's own
/// value: it decides which nested mails become mails, and with them the key.
pub const MAX_LEVEL: usize = mail_read::Limits::CUT.level;

/// The limits a re-check reads with: those the stored values were read
/// with (`task.limits` of `recheckJob`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredLimits {
    /// `"module"`: `mail_read::Limits::MODULE`, the module's own reading.
    Module,
    /// `"cut"`: `mail_read::Limits::CUT`, a mail the cutting drone cut.
    Cut,
}

impl StoredLimits {
    pub fn parse(s: &str) -> Option<StoredLimits> {
        match s {
            "module" => Some(StoredLimits::Module),
            "cut" => Some(StoredLimits::Cut),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            StoredLimits::Module => "module",
            StoredLimits::Cut => "cut",
        }
    }
}

/// The limits a reader is given.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Limits {
    pub max_parts: usize,
    pub max_nested: usize,
    pub max_level: usize,
    /// Make Markdown of the bodies. The drone never asks for it: the module
    /// makes `md` itself.
    pub markdown: bool,
}

impl Limits {
    pub const DRONE: Limits = Limits { max_parts: MAX_PARTS, max_nested: MAX_NESTED, max_level: MAX_LEVEL, markdown: false };
}

/// The headers of one mail, cleaned, as the module keeps them. `sent_at` is
/// RFC 3339 in UTC; `date_as_written` only goes out without `sent_at`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_name: Option<String>,
    #[serde(default)]
    pub to: Vec<String>,
    #[serde(default)]
    pub cc: Vec<String>,
    #[serde(default)]
    pub bcc: Vec<String>,
    #[serde(default)]
    pub reply_to: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_as_written: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    #[serde(default)]
    pub references: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

impl Header {
    /// As it goes to the module: the date as written only without `sentAt`.
    pub fn normalized(mut self) -> Header {
        if self.sent_at.is_some() {
            self.date_as_written = None;
        }
        self
    }
}

/// The plain and the HTML body of one mail.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Texts {
    pub txt: Option<String>,
    pub html: Option<String>,
}

/// A warning of the reader or the drone; the cut still succeeds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Warning {
    pub error_id: String,
    #[serde(default)]
    pub detail: String,
    /// The MIME path of the entry it concerns; it goes with that entry's
    /// report (none: the first).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

impl Warning {
    pub fn new(id: &str, detail: impl Into<String>) -> Warning {
        Warning { error_id: id.into(), detail: detail.into(), path: None }
    }
}

/// What the reader gives back once all entries went to the callback: the
/// topmost mail's headers (`received_at` from the parameter, else the
/// `Received` header, else the date) and texts, its warnings, and the
/// headers and texts of every nested mail handed out.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Top {
    pub header: Header,
    pub texts: Texts,
    pub warnings: Vec<Warning>,
    pub nested: Vec<NestedMail>,
}

/// The headers and texts of one nested mail, by its MIME path; the reader
/// knows them only once the whole message is read.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct NestedMail {
    pub path: String,
    pub header: Header,
    pub texts: Texts,
}

/// A part of the mail or of a nested mail, decoded.
pub struct PartItem<'a> {
    /// MIME path in IMAP style (`1`, `2.1`).
    pub path: &'a str,
    /// Cleaned and unique within its mail (else `attachment-N`).
    pub filename: &'a str,
    pub media_type: &'a str,
    pub inline: bool,
    pub content_id: Option<&'a str>,
    /// The decoded bytes.
    pub data: &'a [u8],
}

/// A nested mail (`message/rfc822`); its headers and texts come with
/// [`Top::nested`].
pub struct NestedItem<'a> {
    pub path: &'a str,
    /// The name it had as a part, cleaned, else `attachment-N.eml`.
    pub filename: &'a str,
    /// Its raw bytes (for a transfer-encoded one, decoded).
    pub raw: &'a [u8],
}

/// One entry handed to the callback.
pub enum Item<'a> {
    Part(PartItem<'a>),
    Nested(NestedItem<'a>),
}

/// Why a reading ended without a result.
#[derive(Debug, PartialEq)]
pub enum ReadError {
    /// The mail cannot be cut: `mail.unparsable`, `mail.no_date`,
    /// `mail.too_many_parts` (over the limits given).
    Mail(Warning),
    /// The callback refused an entry; its reason is the caller's.
    Stopped,
}

/// A mail reader. `read` hands every part and nested mail to `each`, in any
/// order, and stops with [`ReadError::Stopped`] once `each` refuses one.
pub trait MailReader: Send + Sync {
    /// Name and revision of the library, for `toolVersion`
    /// (`<library>@<revision>`).
    fn revision(&self) -> String;

    fn read(&self, raw: &[u8], received_at: Option<&str>, limits: &Limits, each: &mut dyn FnMut(Item<'_>) -> Result<(), String>) -> Result<Top, ReadError>;

    /// For a re-check: the values the module keeps of the mail, as
    /// `recheckJob` names them (`{contentHash, messageId, subject, from, to,
    /// sentAt, attachments, texts: {txt, html}}`, `null` for none).
    fn stored(&self, _raw: &[u8], _limits: StoredLimits) -> Result<serde_json::Value, ReadError> {
        Err(ReadError::Mail(Warning::new("mail.unparsable", "this reader gives no stored values")))
    }
}

/// The reader built into this drone: the mail module's parsing library
/// `mail-read`, pinned to one revision (see [`super::mailread`]).
pub fn built_in() -> Option<&'static dyn MailReader> {
    Some(&super::mailread::MailRead)
}

/// A reader for the unit tests: it ignores the bytes it is given and hands
/// out what it was built with.
#[cfg(test)]
pub mod fake {
    use super::*;

    #[derive(Clone)]
    #[allow(clippy::large_enum_variant)]
    pub enum Entry {
        Part { path: String, filename: String, media_type: String, inline: bool, content_id: Option<String>, data: Vec<u8> },
        Nested { path: String, filename: String, header: Header, texts: Texts, raw: Vec<u8> },
    }

    #[derive(Clone, Default)]
    pub struct Fake {
        pub top: Top,
        pub entries: Vec<Entry>,
        pub error: Option<Warning>,
        pub rev: String,
    }

    impl Fake {
        pub fn new() -> Fake {
            let header = Header { message_id: Some("m1@example.org".into()), subject: Some("Hallo".into()), from: Some("a@example.org".into()), sent_at: Some("2026-12-01T10:00:00Z".into()), received_at: Some("2026-12-01T10:00:05Z".into()), ..Header::default() };
            Fake { top: Top { header, texts: Texts { txt: Some("Hallo Welt".into()), html: None }, warnings: vec![], nested: vec![] }, entries: vec![], error: None, rev: "mail-logic@0000000".into() }
        }

        pub fn part(mut self, path: &str, data: &[u8]) -> Fake {
            self.entries.push(Entry::Part { path: path.into(), filename: format!("file-{path}.bin"), media_type: "application/octet-stream".into(), inline: false, content_id: None, data: data.to_vec() });
            self
        }

        pub fn nested(mut self, path: &str, raw: &[u8]) -> Fake {
            let header = Header { subject: Some(format!("nested {path}")), ..Header::default() };
            self.entries.push(Entry::Nested { path: path.into(), filename: format!("attachment-{path}.eml"), header, texts: Texts { txt: Some(format!("text of {path}")), html: None }, raw: raw.to_vec() });
            self
        }
    }

    impl MailReader for Fake {
        fn revision(&self) -> String {
            self.rev.clone()
        }

        fn read(&self, _raw: &[u8], received_at: Option<&str>, limits: &Limits, each: &mut dyn FnMut(Item<'_>) -> Result<(), String>) -> Result<Top, ReadError> {
            if let Some(e) = &self.error {
                return Err(ReadError::Mail(e.clone()));
            }
            let parts = self.entries.iter().filter(|e| matches!(e, Entry::Part { .. })).count();
            let nested = self.entries.len() - parts;
            if parts > limits.max_parts || nested > limits.max_nested {
                return Err(ReadError::Mail(Warning::new("mail.too_many_parts", format!("{parts} parts, {nested} nested mails"))));
            }
            let mut top = self.top.clone();
            for e in &self.entries {
                let item = match e {
                    Entry::Part { path, filename, media_type, inline, content_id, data } => Item::Part(PartItem { path, filename, media_type, inline: *inline, content_id: content_id.as_deref(), data }),
                    Entry::Nested { path, filename, header, texts, raw } => {
                        top.nested.push(NestedMail { path: path.clone(), header: header.clone(), texts: texts.clone() });
                        Item::Nested(NestedItem { path, filename, raw })
                    }
                };
                each(item).map_err(|_| ReadError::Stopped)?;
            }
            if let Some(r) = received_at {
                top.header.received_at = Some(r.to_string());
            }
            Ok(top)
        }
    }
}
