//! Large mails for `mail:import` (mail 3c): a mail above [`ORIGINAL_LIMIT`]
//! goes as three kinds of uploads: the complete original, a `stripped` copy
//! in which the bodies of the large leaf parts are empty, and those parts,
//! decoded, by their MIME path in IMAP style (`1`, `1.2`, `2.1.3`).
//!
//! Numbering as the module mail counts: the children of a multipart are
//! numbered from 1 below the multipart's own number (the top multipart has
//! none); a message without multipart has `1`; the message inside a
//! `message/rfc822` part numbered N is numbered below N (`N.1`, … if it is a
//! multipart, else `N.1` for its single part).
//!
//! In `stripped` every header stays as it is (with its
//! `Content-Transfer-Encoding`); a cut body is empty: the blank line after the
//! part's headers is followed directly by the line break before the boundary.
//!
//! A large part inside an attached mail (`message/rfc822`) cuts the whole
//! attached mail: mail stores an attached mail only from complete bytes.

use base64::Engine;

/// Above this size a mail is cut (mail reads at most 16 MiB).
pub const ORIGINAL_LIMIT: usize = 16 << 20;
/// Leaf parts whose encoded body is larger than this are cut.
pub const PART_LIMIT: usize = 4 << 20;
/// Nesting deeper than this is left as it is.
const MAX_DEPTH: usize = 32;

#[derive(Debug, PartialEq)]
pub struct CutPart {
    pub path: String,
    pub decoded: Vec<u8>,
}

#[derive(Debug)]
pub struct Cut {
    pub stripped: Vec<u8>,
    pub parts: Vec<CutPart>,
}

/// Cuts every leaf part whose encoded body exceeds `part_limit`.
pub fn cut(raw: &[u8], part_limit: usize) -> Cut {
    let mut found = Vec::new();
    walk(raw, 0, raw.len(), String::new(), part_limit, &mut found, 0);
    found.sort_by_key(|f| f.0);
    let mut stripped = Vec::with_capacity(raw.len());
    let mut last = 0;
    let mut parts = Vec::new();
    for (s, e, path, cte) in found {
        if s < last {
            continue; // cannot happen for leaves; be safe
        }
        stripped.extend_from_slice(&raw[last..s]);
        parts.push(CutPart { path, decoded: decode(&raw[s..e], &cte) });
        last = e;
    }
    stripped.extend_from_slice(&raw[last..]);
    Cut { stripped, parts }
}

struct Head {
    ctype: String,
    boundary: Option<String>,
    cte: String,
    body: usize,
}

fn find(hay: &[u8], needle: &[u8], from: usize, to: usize) -> Option<usize> {
    if to < from || to - from < needle.len() {
        return None;
    }
    hay[from..to].windows(needle.len()).position(|w| w == needle).map(|p| p + from)
}

/// Headers of the entity in `raw[start..end]` and where its body starts.
fn head(raw: &[u8], start: usize, end: usize) -> Head {
    let body = if raw[start..end].starts_with(b"\r\n") {
        start + 2
    } else if raw[start..end].starts_with(b"\n") {
        start + 1
    } else {
        match (find(raw, b"\r\n\r\n", start, end), find(raw, b"\n\n", start, end)) {
            (Some(a), Some(b)) if b + 1 < a => b + 2,
            (Some(a), _) => a + 4,
            (None, Some(b)) => b + 2,
            (None, None) => end,
        }
    };
    let text = String::from_utf8_lossy(&raw[start..body]);
    // Unfold: a line starting with white space continues the previous one.
    let mut fields: Vec<String> = Vec::new();
    for line in text.lines() {
        if line.starts_with([' ', '\t']) {
            if let Some(l) = fields.last_mut() {
                l.push(' ');
                l.push_str(line.trim());
            }
        } else if !line.is_empty() {
            fields.push(line.to_string());
        }
    }
    let get = |name: &str| {
        fields.iter().find_map(|f| {
            let (k, v) = f.split_once(':')?;
            k.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
        })
    };
    let ct = get("content-type").unwrap_or_default();
    let ctype = ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    let ctype = if ctype.is_empty() { "text/plain".to_string() } else { ctype };
    let boundary = param(&ct, "boundary");
    let cte = get("content-transfer-encoding").unwrap_or_default().to_ascii_lowercase();
    Head { ctype, boundary, cte, body }
}

/// A parameter of a header value, quoted or not.
fn param(value: &str, name: &str) -> Option<String> {
    for p in value.split(';').skip(1) {
        let (k, v) = p.split_once('=')?;
        if k.trim().eq_ignore_ascii_case(name) {
            let v = v.trim();
            let v = v.strip_prefix('"').and_then(|x| x.split('"').next()).unwrap_or(v);
            return (!v.is_empty()).then(|| v.to_string());
        }
    }
    None
}

/// Ranges `(start, end)` of the children of a multipart body.
fn children(raw: &[u8], start: usize, end: usize, boundary: &str) -> Vec<(usize, usize)> {
    let delim = format!("--{boundary}");
    let d = delim.as_bytes();
    let mut marks = Vec::new(); // (line start, after the line, closing)
    let mut i = start;
    while let Some(p) = find(raw, d, i, end) {
        let at_line_start = p == start || raw[p - 1] == b'\n';
        if at_line_start {
            let closing = raw[p + d.len()..end].starts_with(b"--");
            let after = find(raw, b"\n", p, end).map(|n| n + 1).unwrap_or(end);
            marks.push((p, after, closing));
            if closing {
                break;
            }
            i = after;
        } else {
            i = p + 1;
        }
    }
    let mut out = Vec::new();
    for w in marks.windows(2) {
        let (_, from, closing) = w[0];
        if closing {
            break;
        }
        // The line break before the next delimiter belongs to the delimiter.
        let mut to = w[1].0;
        if to > from && raw[to - 1] == b'\n' {
            to -= 1;
            if to > from && raw[to - 1] == b'\r' {
                to -= 1;
            }
        }
        out.push((from, to.max(from)));
    }
    out
}

fn walk(raw: &[u8], start: usize, end: usize, n: String, limit: usize, out: &mut Vec<(usize, usize, String, String)>, depth: usize) {
    if depth > MAX_DEPTH || start >= end {
        return;
    }
    let h = head(raw, start, end);
    if h.ctype.starts_with("multipart/") {
        if let Some(b) = &h.boundary {
            for (i, (s, e)) in children(raw, h.body, end, b).into_iter().enumerate() {
                let c = if n.is_empty() { format!("{}", i + 1) } else { format!("{n}.{}", i + 1) };
                walk(raw, s, e, c, limit, out, depth + 1);
            }
            return;
        }
    }
    let own = if n.is_empty() { "1".to_string() } else { n };
    let identity = matches!(h.cte.as_str(), "" | "7bit" | "8bit" | "binary");
    if h.ctype == "message/rfc822" && identity && h.body < end {
        let inner = head(raw, h.body, end);
        let mp = inner.ctype.starts_with("multipart/") && inner.boundary.is_some();
        let mut found = Vec::new();
        walk(raw, h.body, end, if mp { own.clone() } else { format!("{own}.1") }, limit, &mut found, depth + 1);
        if !found.is_empty() {
            out.push((h.body, end, own, h.cte));
        }
        return;
    }
    if end - h.body > limit {
        out.push((h.body, end, own, h.cte));
    }
}

/// The decoded bytes of a body in transfer encoding `cte`.
pub fn decode(body: &[u8], cte: &str) -> Vec<u8> {
    match cte {
        "base64" => {
            let clean: Vec<u8> = body.iter().copied().filter(|c| c.is_ascii_alphanumeric() || *c == b'+' || *c == b'/').collect();
            let engine = base64::engine::GeneralPurpose::new(
                &base64::alphabet::STANDARD,
                base64::engine::GeneralPurposeConfig::new().with_decode_padding_mode(base64::engine::DecodePaddingMode::RequireNone).with_decode_allow_trailing_bits(true),
            );
            // A dangling single character cannot be decoded: drop it.
            let usable = clean.len() - if clean.len() % 4 == 1 { 1 } else { 0 };
            engine.decode(&clean[..usable]).unwrap_or_default()
        }
        "quoted-printable" => {
            let mut out = Vec::with_capacity(body.len());
            let mut i = 0;
            while i < body.len() {
                if body[i] == b'=' {
                    if body[i + 1..].starts_with(b"\r\n") {
                        i += 3;
                        continue;
                    }
                    if body[i + 1..].starts_with(b"\n") {
                        i += 2;
                        continue;
                    }
                    let hex = |c: u8| (c as char).to_digit(16);
                    if i + 2 < body.len() {
                        if let (Some(a), Some(b)) = (hex(body[i + 1]), hex(body[i + 2])) {
                            out.push((a * 16 + b) as u8);
                            i += 3;
                            continue;
                        }
                    }
                }
                out.push(body[i]);
                i += 1;
            }
            out
        }
        _ => body.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b64(n: usize) -> (Vec<u8>, String) {
        let data: Vec<u8> = (0..n).map(|i| (i * 7 % 251) as u8).collect();
        let enc = base64::engine::general_purpose::STANDARD.encode(&data);
        let lines: Vec<&str> = enc.as_bytes().chunks(76).map(|c| std::str::from_utf8(c).unwrap()).collect();
        (data, lines.join("\r\n"))
    }

    /// Paths as mail's own table: text, a multipart/alternative, an attached
    /// mail with two parts, a large attachment.
    #[test]
    fn paths_and_cut_follow_imap_numbering() {
        let (pdf, pdf64) = b64(3000);
        let (img, img64) = b64(2000);
        let raw = format!(
            "From: a@b\r\nSubject: s\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"outer\"\r\n\r\npreamble\r\n\
--outer\r\nContent-Type: text/plain\r\n\r\nhello\r\n\
--outer\r\nContent-Type: multipart/alternative; boundary=alt\r\n\r\n--alt\r\nContent-Type: text/plain\r\n\r\nplain\r\n--alt\r\nContent-Type: text/html\r\n\r\n<p>x</p>\r\n--alt--\r\n\
--outer\r\nContent-Type: message/rfc822\r\n\r\nSubject: inner\r\nContent-Type: multipart/mixed; boundary=in\r\n\r\n--in\r\nContent-Type: text/plain\r\n\r\ninner text\r\n--in\r\nContent-Type: image/png\r\nContent-Transfer-Encoding: base64\r\n\r\n{img64}\r\n--in--\r\n\
--outer\r\nContent-Type: application/pdf; name=\"a.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\n{pdf64}\r\n\
--outer--\r\n"
        );
        let c = cut(raw.as_bytes(), 1000);
        let paths: Vec<&str> = c.parts.iter().map(|p| p.path.as_str()).collect();
        assert_eq!(paths, ["3", "4"], "a large part inside an attached mail cuts the whole mail");
        let inner = String::from_utf8(c.parts[0].decoded.clone()).unwrap();
        assert!(inner.starts_with("Subject: inner\r\n") && inner.contains(&img64) && inner.ends_with("--in--"));
        assert_eq!(c.parts[1].decoded, pdf);
        let s = String::from_utf8(c.stripped).unwrap();
        assert!(s.contains("Content-Transfer-Encoding: base64\r\n\r\n\r\n--outer--"), "empty body before the boundary");
        assert!(s.contains("message/rfc822\r\n\r\n\r\n--outer\r\n"));
        assert!(s.contains("hello") && !s.contains("inner text") && s.contains("<p>x</p>"), "small parts stay");
        let _ = img;
    }

    #[test]
    fn single_part_mail_is_path_1_and_attached_mail_is_cut_whole() {
        let (data, enc) = b64(900);
        let raw = format!("Subject: x\r\nContent-Type: application/pdf\r\nContent-Transfer-Encoding: base64\r\n\r\n{enc}");
        let c = cut(raw.as_bytes(), 100);
        assert_eq!(c.parts, vec![CutPart { path: "1".into(), decoded: data.clone() }]);
        assert!(c.stripped.ends_with(b"base64\r\n\r\n"));
        let raw = format!("Content-Type: multipart/mixed; boundary=b\n\n--b\nContent-Type: text/plain\n\nhi\n--b\nContent-Type: message/rfc822\n\nSubject: in\nContent-Type: application/pdf\nContent-Transfer-Encoding: base64\n\n{enc}\n--b--\n");
        let c = cut(raw.as_bytes(), 100);
        assert_eq!(c.parts[0].path, "2");
        assert!(c.parts[0].decoded.starts_with(b"Subject: in\n"));
    }

    #[test]
    fn small_mail_is_left_whole() {
        let raw = b"Subject: x\r\n\r\nhello";
        let c = cut(raw, PART_LIMIT);
        assert!(c.parts.is_empty());
        assert_eq!(c.stripped, raw);
    }

    #[test]
    fn quoted_printable_decodes() {
        assert_eq!(decode(b"a=3Db=\r\nc =C3=A4", "quoted-printable"), "a=bc ä".as_bytes());
        assert_eq!(decode(b"aGVs\r\nbG8=", "base64"), b"hello");
    }
}
