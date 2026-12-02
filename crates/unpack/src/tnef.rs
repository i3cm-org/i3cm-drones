//! TNEF (`winmail.dat`, `application/ms-tnef`), as in [MS-OXTNEF]: the
//! attachments Outlook packed, and the message body (RTF, HTML or text).
//!
//! An attachment that is itself a message (`PR_ATTACH_METHOD` 5) carries a
//! TNEF stream of its own; it becomes one part with the TNEF media type,
//! not unpacked here (the module decides whether it goes round again).

use crate::{sniff, Body, Entry, EntryStatus, Limits, Out, Report, Stop};
use std::path::Path;

pub const SIGNATURE: u32 = 0x223e_9f78;

// Attribute tags (low 16 bits of the attribute id).
const ATT_SUBJECT: u16 = 0x8004;
const ATT_BODY: u16 = 0x800c;
const ATT_ATTACH_DATA: u16 = 0x800f;
const ATT_ATTACH_TITLE: u16 = 0x8010;
const ATT_ATTACH_REND_DATA: u16 = 0x9002;
const ATT_MAPI_PROPS: u16 = 0x9003;
const ATT_ATTACHMENT: u16 = 0x9005;
const ATT_OEM_CODEPAGE: u16 = 0x9007;

// MAPI property ids.
const PR_SUBJECT: u16 = 0x0037;
const PR_BODY: u16 = 0x1000;
const PR_RTF_COMPRESSED: u16 = 0x1009;
const PR_HTML: u16 = 0x1013;
const PR_DISPLAY_NAME: u16 = 0x3001;
const PR_ATTACH_DATA: u16 = 0x3701;
const PR_ATTACH_FILENAME: u16 = 0x3704;
const PR_ATTACH_METHOD: u16 = 0x3705;
const PR_ATTACH_LONG_FILENAME: u16 = 0x3707;
const PR_ATTACH_MIME_TAG: u16 = 0x370e;

/// Attribute records read at most (headers).
const MAX_ATTRIBUTES: usize = 100_000;
/// MAPI properties per attribute at most.
const MAX_PROPS: u32 = 10_000;
/// Body text kept at most.
pub const MAX_BODY: usize = 1 << 20;

#[derive(Debug, Default, Clone)]
pub struct Attachment<'a> {
    pub title: Option<String>,
    pub long_name: Option<String>,
    pub display_name: Option<String>,
    pub mime: Option<String>,
    /// A slice of the stream: nothing is copied while parsing.
    pub data: Option<&'a [u8]>,
    /// `PR_ATTACH_METHOD`: 5 an embedded message, 6 OLE.
    pub method: Option<u32>,
}

impl Attachment<'_> {
    pub fn name(&self) -> Option<&str> {
        [&self.long_name, &self.title, &self.display_name].into_iter().flatten().map(|s| s.trim()).find(|s| !s.is_empty())
    }
}

#[derive(Debug, Default)]
pub struct Tnef<'a> {
    pub attachments: Vec<Attachment<'a>>,
    pub subject: Option<String>,
    pub body_text: Option<String>,
    pub body_html: Option<&'a [u8]>,
    pub body_rtf: Option<Vec<u8>>,
    pub notes: Vec<String>,
    /// The stream ended inside an attribute, or junk followed the last one:
    /// what was read before is kept.
    pub cut: bool,
}

#[derive(Debug, PartialEq)]
pub enum Error {
    NotTnef,
    Truncated,
    TooLarge,
}

struct Cursor<'a> {
    b: &'a [u8],
    p: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.p.checked_add(n)?;
        let s = self.b.get(self.p..end)?;
        self.p = end;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|s| s[0])
    }
    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|s| u16::from_le_bytes([s[0], s[1]]))
    }
    fn u32(&mut self) -> Option<u32> {
        self.take(4).map(|s| u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }
    fn pad4(&mut self, n: usize) -> Option<()> {
        let pad = (4 - n % 4) % 4;
        self.take(pad).map(|_| ())
    }
    fn left(&self) -> usize {
        self.b.len().saturating_sub(self.p)
    }
}

/// A MAPI value as read.
enum Value<'a> {
    Int(u32),
    Bytes(u16, &'a [u8]),
    Other,
}

/// Reads a MAPI property list; calls `f(id, value)` for each first value.
fn props<'a>(b: &'a [u8], mut f: impl FnMut(u16, Value<'a>)) -> Option<()> {
    let mut c = Cursor { b, p: 0 };
    let count = c.u32()?;
    if count > MAX_PROPS {
        return None;
    }
    for _ in 0..count {
        let ptype = c.u16()?;
        let id = c.u16()?;
        if id >= 0x8000 {
            c.take(16)?;
            let kind = c.u32()?;
            if kind == 0 {
                c.u32()?;
            } else {
                let n = c.u32()? as usize;
                c.take(n)?;
                c.pad4(n)?;
            }
        }
        let multi = ptype & 0x1000 != 0;
        let base = ptype & 0x0fff;
        let variable = matches!(base, 0x001e | 0x001f | 0x0102 | 0x000d);
        let n = if multi || variable { c.u32()? } else { 1 };
        if n as usize > c.left() {
            return None;
        }
        for i in 0..n {
            let v = match base {
                0x0002 | 0x0003 | 0x0004 | 0x000a | 0x000b => {
                    let v = c.u32()?;
                    if base == 0x0003 {
                        Value::Int(v)
                    } else {
                        Value::Other
                    }
                }
                0x0005 | 0x0006 | 0x0007 | 0x0014 | 0x0040 => {
                    c.take(8)?;
                    Value::Other
                }
                0x0048 => {
                    c.take(16)?;
                    Value::Other
                }
                0x001e | 0x001f | 0x0102 | 0x000d => {
                    let len = c.u32()? as usize;
                    let s = c.take(len)?;
                    c.pad4(len)?;
                    Value::Bytes(base, s)
                }
                _ => return None,
            };
            if i == 0 {
                f(id, v);
            }
        }
    }
    Some(())
}

/// A NUL-terminated string in the given code page, or UTF-16LE for type 0x1f.
fn string(ptype: u16, b: &[u8], enc: &'static encoding_rs::Encoding) -> String {
    if ptype == 0x001f {
        let units: Vec<u16> = b.as_chunks::<2>().0.iter().map(|c| u16::from_le_bytes(*c)).take_while(|&u| u != 0).collect();
        String::from_utf16_lossy(&units)
    } else {
        let end = b.iter().position(|&x| x == 0).unwrap_or(b.len());
        enc.decode(&b[..end]).0.into_owned()
    }
}

fn codepage(n: u32) -> &'static encoding_rs::Encoding {
    use encoding_rs::*;
    match n {
        1250 => WINDOWS_1250,
        1251 => WINDOWS_1251,
        1253 => WINDOWS_1253,
        1254 => WINDOWS_1254,
        1257 => WINDOWS_1257,
        932 => SHIFT_JIS,
        936 => GBK,
        949 => EUC_KR,
        950 => BIG5,
        65001 => UTF_8,
        _ => WINDOWS_1252,
    }
}

/// Parses a TNEF stream. Attachment data larger than `max_entry` is dropped
/// with a note (the attachment stays, marked too large).
pub fn parse(data: &[u8], max_entry: u64) -> Result<Tnef<'_>, Error> {
    let mut c = Cursor { b: data, p: 0 };
    if c.u32() != Some(SIGNATURE) || data.len() < 22 {
        return Err(Error::NotTnef);
    }
    c.u16().ok_or(Error::Truncated)?;
    let mut t = Tnef::default();
    let mut enc = encoding_rs::WINDOWS_1252;
    let mut cur: Option<Attachment> = None;
    let mut too_large = 0usize;
    let mut n = 0usize;
    while c.left() > 0 {
        n += 1;
        if n > MAX_ATTRIBUTES {
            return Err(Error::TooLarge);
        }
        let at = c.p;
        let head = (|| Some((c.u8()?, c.u32()?, c.u32()? as usize)))();
        let attr = head.and_then(|(level, id, len)| Some((level, id, c.take(len)?, c.u16()?)));
        let Some((level, id, body, sum)) = attr else {
            // Cut off, or junk after the last attribute: keep what was read
            // (mail clients do too); nothing at all read is broken.
            if n == 1 {
                return Err(Error::Truncated);
            }
            // Less than an attribute's header: junk after the end, nothing lost.
            if data.len() - at < 9 {
                t.notes.push(format!("{} bytes of junk after the last attribute", data.len() - at));
                break;
            }
            t.cut = true;
            t.notes.push(format!("the TNEF stream ends inside an attribute ({} bytes not read)", data.len() - at));
            break;
        };
        let calc = body.iter().fold(0u16, |a, &b| a.wrapping_add(b as u16));
        if sum != calc && t.notes.len() < 20 {
            t.notes.push(format!("checksum mismatch in attribute {id:#010x}"));
        }
        let tag = (id & 0xffff) as u16;
        match (level, tag) {
            (_, ATT_OEM_CODEPAGE) if body.len() >= 4 => enc = codepage(u32::from_le_bytes([body[0], body[1], body[2], body[3]])),
            (1, ATT_SUBJECT) => t.subject = Some(string(0x1e, body, enc)),
            (1, ATT_BODY) => t.body_text = Some(string(0x1e, body, enc)),
            (1, ATT_MAPI_PROPS) => {
                let ok = props(body, |pid, v| match (pid, v) {
                    (PR_SUBJECT, Value::Bytes(pt, b)) if t.subject.is_none() => t.subject = Some(string(pt, b, enc)),
                    (PR_BODY, Value::Bytes(pt, b)) if t.body_text.is_none() => t.body_text = Some(string(pt, b, enc)),
                    (PR_HTML, Value::Bytes(_, b)) => t.body_html = Some(b),
                    (PR_RTF_COMPRESSED, Value::Bytes(_, b)) => match crate::lzfu::decompress(b, MAX_BODY * 4) {
                        Ok(r) => t.body_rtf = Some(r),
                        Err(e) => t.notes.push(format!("compressed RTF body not readable: {e:?}")),
                    },
                    _ => {}
                });
                if ok.is_none() {
                    t.notes.push("message properties not fully readable".into());
                }
            }
            (2, ATT_ATTACH_REND_DATA) => {
                if let Some(a) = cur.take() {
                    t.attachments.push(a);
                }
                cur = Some(Attachment::default());
            }
            (2, ATT_ATTACH_TITLE) => cur.get_or_insert_with(Attachment::default).title = Some(string(0x1e, body, enc)),
            (2, ATT_ATTACH_DATA) => {
                let a = cur.get_or_insert_with(Attachment::default);
                if body.len() as u64 > max_entry {
                    too_large += 1;
                    a.data = None;
                    a.method = Some(u32::MAX);
                } else {
                    a.data = Some(body);
                }
            }
            (2, ATT_ATTACHMENT) => {
                let a = cur.get_or_insert_with(Attachment::default);
                let mut big = false;
                let ok = props(body, |pid, v| match (pid, v) {
                    (PR_ATTACH_LONG_FILENAME, Value::Bytes(pt, b)) => a.long_name = Some(string(pt, b, enc)),
                    (PR_ATTACH_FILENAME, Value::Bytes(pt, b)) if a.title.is_none() => a.title = Some(string(pt, b, enc)),
                    (PR_DISPLAY_NAME, Value::Bytes(pt, b)) => a.display_name = Some(string(pt, b, enc)),
                    (PR_ATTACH_MIME_TAG, Value::Bytes(pt, b)) => a.mime = Some(string(pt, b, enc)),
                    (PR_ATTACH_METHOD, Value::Int(m)) if a.method != Some(u32::MAX) => a.method = Some(m),
                    (PR_ATTACH_DATA, Value::Bytes(pt, b)) => {
                        // An object starts with its interface id.
                        let d = if pt == 0x000d { b.get(16..).unwrap_or(&[]) } else { b };
                        if d.len() as u64 > max_entry {
                            big = true;
                        } else if a.data.is_none() || pt == 0x000d {
                            a.data = Some(d);
                        }
                    }
                    _ => {}
                });
                if big {
                    too_large += 1;
                    a.data = None;
                    a.method = Some(u32::MAX);
                }
                if ok.is_none() {
                    t.notes.push("attachment properties not fully readable".into());
                }
            }
            _ => {}
        }
    }
    if let Some(a) = cur.take() {
        t.attachments.push(a);
    }
    if too_large > 0 {
        t.notes.push(format!("{too_large} attachment(s) over the size limit"));
    }
    Ok(t)
}

/// Extracts the attachments of `input` into `out`.
pub fn extract(input: &Path, out: &Path, limits: Limits) -> Report {
    let data = match std::fs::read(input) {
        Ok(d) => d,
        Err(e) => return Report::failed("tnef", "unpack.read", format!("input not readable: {e}")),
    };
    let t = match parse(&data, limits.max_entry) {
        Ok(t) => t,
        Err(Error::NotTnef) => return Report::skipped("tnef", "tnef.invalid", "no TNEF signature"),
        Err(Error::Truncated) => return Report::failed("tnef", "tnef.broken", "the TNEF stream is truncated"),
        Err(Error::TooLarge) => return Report::skipped("tnef", "tnef.limit", "too many attributes"),
    };
    // Cut off before any attachment or body: nothing worth keeping.
    if t.cut && t.attachments.is_empty() && t.body_text.is_none() && t.body_html.is_none() && t.body_rtf.is_none() {
        return Report::failed("tnef", "tnef.broken", t.notes.join("; "));
    }
    let mut r = Report::new("tnef");
    r.notes = t.notes.clone();
    r.body = body(&t);
    let mut o = Out::new(out, limits);
    for (i, a) in t.attachments.iter().enumerate() {
        // Past the limit, list a few more, then only count them.
        if r.entries.len() as u64 >= limits.max_entries + 100 {
            r.notes.push(format!("{} more attachments not listed", t.attachments.len() - i));
            break;
        }
        let embedded = a.method == Some(5);
        let mut fallback = format!("attachment-{}", i + 1);
        let raw = match a.name() {
            Some(n) => n.to_string(),
            None if embedded => {
                fallback = format!("message-{}", i + 1);
                String::new()
            }
            None => String::new(),
        };
        let mut name = crate::paths::last(&crate::paths::clean(&raw, &fallback)).to_string();
        // A MIME tag is the sender's word: short and plain, or not used.
        let mut given = a.mime.as_deref().filter(|m| m.len() <= 127);
        if embedded {
            given = Some("application/vnd.ms-tnef");
            crate::paths::truncate(&mut name, crate::paths::MAX_PATH - 5);
            name.push_str(".tnef");
        }
        let name = o.unique(name);
        let head = a.data.map(|d| &d[..d.len().min(512)]).unwrap_or(&[]);
        let mut e = Entry { path: crate::cap_raw(&raw), name, file: None, size: 0, sha256: None, modified: None, media_type: sniff::media_type(given, "", head), status: EntryStatus::Ok };
        if e.media_type == "application/octet-stream" {
            e.media_type = sniff::media_type(None, &e.name, head);
        }
        if embedded && !head.starts_with(&SIGNATURE.to_le_bytes()) {
            // An embedded message stored some other way (OLE): kept as it is.
            e.media_type = "application/octet-stream".into();
        }
        match &a.data {
            _ if a.method == Some(u32::MAX) => e.status = EntryStatus::TooLarge,
            None => e.status = EntryStatus::Broken,
            Some(_) if !o.room_for_file() => {
                if r.reason.is_none() {
                    r.outcome = crate::Outcome::Partial;
                    r.reason = Some("tnef.limit".into());
                    r.notes.push(format!("limit reached after {} parts", o.files));
                }
                r.entries.push(Entry { status: EntryStatus::Limit, ..e });
                continue;
            }
            Some(d) => match o.write_bytes(d) {
                Ok((f, n, sha)) => {
                    e.file = Some(f);
                    e.size = n;
                    e.sha256 = Some(sha);
                }
                Err(Stop::EntryTooLarge) | Err(Stop::Total) => e.status = EntryStatus::TooLarge,
                Err(Stop::Read(_)) => e.status = EntryStatus::Broken,
                Err(Stop::Write(err)) => return Report::failed("tnef", "unpack.write", format!("output not writable: {err}")),
            },
        }
        if e.status == EntryStatus::Ok {
            r.bytes += e.size;
        }
        r.entries.push(e);
    }
    r.settle();
    // A cut stream may have lost attachments: never complete.
    if t.cut && r.outcome == crate::Outcome::Ok {
        r.outcome = crate::Outcome::Partial;
    }
    r
}

/// The body for the module: RTF (often encapsulated HTML), else HTML, else text.
fn body(t: &Tnef) -> Option<Body> {
    let cut = |s: String| -> String {
        if s.len() <= MAX_BODY {
            return s;
        }
        let mut n = MAX_BODY;
        while !s.is_char_boundary(n) {
            n -= 1;
        }
        s[..n].to_string()
    };
    let b = if let Some(rtf) = &t.body_rtf {
        crate::rtf::to_body(rtf, MAX_BODY)
    } else if let Some(h) = &t.body_html {
        Body::Html(String::from_utf8_lossy(h).into_owned())
    } else {
        Body::Text(t.body_text.clone()?)
    };
    let b = match b {
        Body::Text(s) => Body::Text(cut(s)),
        Body::Html(s) => Body::Html(cut(s)),
    };
    match &b {
        Body::Text(s) | Body::Html(s) if s.trim().is_empty() => None,
        _ => Some(b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testdata::sample;

    fn tmp(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("i3cm-unpack-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("out")).unwrap();
        d
    }

    #[test]
    fn a_cut_stream_keeps_what_was_read() {
        let s = sample();
        let d = std::env::temp_dir().join(format!("i3cm-tnef-cut-{}", std::process::id()));
        // A few bytes of junk after the end: complete.
        std::fs::create_dir_all(d.join("out")).unwrap();
        std::fs::write(d.join("in"), [s.clone(), vec![0x00]].concat()).unwrap();
        let r = extract(&d.join("in"), &d.join("out"), Limits::TNEF);
        assert_eq!(r.outcome, crate::Outcome::Ok, "{r:?}");
        assert!(r.notes.iter().any(|n| n.contains("junk")));
        for (name, data) in [("junk", [s.clone(), vec![0x02; 20]].concat()), ("cut", s[..s.len() - 3].to_vec())] {
            let _ = std::fs::remove_dir_all(&d);
            std::fs::create_dir_all(d.join("out")).unwrap();
            std::fs::write(d.join("in"), &data).unwrap();
            let r = extract(&d.join("in"), &d.join("out"), Limits::TNEF);
            assert_eq!(r.outcome, crate::Outcome::Partial, "{name}: {r:?}");
            assert!(r.files() >= 2, "{name}: {r:?}");
            assert!(r.notes.iter().any(|n| n.contains("ends inside an attribute")), "{name}");
        }
        // Nothing readable at all stays broken.
        std::fs::write(d.join("in"), &s[..40]).unwrap();
        assert_eq!(extract(&d.join("in"), &d.join("out"), Limits::TNEF).reason.as_deref(), Some("tnef.broken"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn parses_sample() {
        let s = sample();
        let t = parse(&s, 1 << 20).unwrap();
        assert_eq!(t.subject.as_deref(), Some("Grüße"));
        assert_eq!(t.attachments.len(), 3);
        assert_eq!(t.attachments[0].name(), Some("Report März.pdf"));
        assert_eq!(t.attachments[0].mime.as_deref(), Some("application/pdf"));
        assert_eq!(t.attachments[1].name(), Some("..\\..\\evil.txt"));
        assert_eq!(t.attachments[2].method, Some(5));
        assert!(t.attachments[2].data.as_ref().unwrap().starts_with(&SIGNATURE.to_le_bytes()));
        assert!(t.notes.is_empty(), "{:?}", t.notes);
    }

    #[test]
    fn extracts_sample() {
        let d = tmp("tnef");
        std::fs::write(d.join("in"), sample()).unwrap();
        let r = extract(&d.join("in"), &d.join("out"), Limits::TNEF);
        assert_eq!(r.outcome, crate::Outcome::Ok, "{r:?}");
        let names: Vec<_> = r.entries.iter().map(|e| (e.name.as_str(), e.media_type.as_str())).collect();
        assert_eq!(names, [("Report März.pdf", "application/pdf"), ("evil.txt", "text/plain"), ("Weitergeleitet.tnef", "application/vnd.ms-tnef")]);
        assert_eq!(std::fs::read(d.join("out").join(r.entries[1].file.as_ref().unwrap())).unwrap(), b"plain text");
        assert_eq!(r.body, Some(Body::Text("Hallo ä\nWelt".into())));
        // Only numbered files in the output directory.
        let mut files: Vec<_> = std::fs::read_dir(d.join("out")).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        files.sort();
        assert_eq!(files, ["e-000001", "e-000002", "e-000003"]);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn limits_and_garbage() {
        let d = tmp("tnef-lim");
        std::fs::write(d.join("in"), sample()).unwrap();
        let r = extract(&d.join("in"), &d.join("out"), Limits { max_entries: 1, ..Limits::TNEF });
        assert_eq!((r.outcome, r.reason.as_deref(), r.files()), (crate::Outcome::Partial, Some("tnef.limit"), 1));
        std::fs::create_dir_all(d.join("out2")).unwrap();
        let r = extract(&d.join("in"), &d.join("out2"), Limits { max_entry: 5, ..Limits::TNEF });
        assert_eq!(r.files(), 0);
        assert!(r.entries.iter().take(2).all(|e| e.status == EntryStatus::TooLarge));
        std::fs::write(d.join("bad"), b"not a tnef stream at all").unwrap();
        assert_eq!(extract(&d.join("bad"), &d.join("out"), Limits::TNEF).reason.as_deref(), Some("tnef.invalid"));
        let mut cut = sample();
        cut.truncate(cut.len() - 30);
        std::fs::write(d.join("cut"), &cut).unwrap();
        assert_eq!(extract(&d.join("cut"), &d.join("out"), Limits::TNEF).outcome, crate::Outcome::Partial);
        // Every prefix and a few corruptions parse or fail, never panic.
        let s = sample();
        for n in 0..s.len() {
            let _ = parse(&s[..n], 1 << 20);
        }
        for i in (0..s.len()).step_by(3) {
            let mut m = s.clone();
            m[i] ^= 0xff;
            let _ = parse(&m, 1 << 20);
        }
        let _ = std::fs::remove_dir_all(&d);
    }
}
