//! A mail (`.eml`) as one HTML page, the input for an archive PDF: the header
//! as a table, the body (its HTML part, else the plain text), the inline
//! images it refers to by `cid:` as files next to the page, and the list of
//! attachments. Nothing outside the mail is ever loaded: scripts, frames,
//! `<base>`, refresh and remote references are taken out; an image that is not
//! in the mail becomes a placeholder and a warning, never a failure.

use mail_parser::{AddressList, MessageParser};

pub struct Page {
    pub html: String,
    /// Inline images of the mail the page shows (`img-NNN.<ext>`, bytes).
    /// They are in the page as `data:` URIs as well: LibreOffice does not
    /// load linked files when it converts headless.
    pub files: Vec<(String, Vec<u8>)>,
    pub warnings: Vec<String>,
    pub subject: String,
    pub attachments: usize,
}

fn esc(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => o.push_str("&amp;"),
            '<' => o.push_str("&lt;"),
            '>' => o.push_str("&gt;"),
            '"' => o.push_str("&quot;"),
            _ => o.push(c),
        }
    }
    o
}

fn addresses(a: Option<AddressList>) -> String {
    let Some(a) = a else { return String::new() };
    a.mailboxes()
        .map(|x| match (x.name(), x.address()) {
            (Some(n), Some(m)) => format!("{n} <{m}>"),
            (None, Some(m)) => m.to_string(),
            (Some(n), None) => n.to_string(),
            (None, None) => String::new(),
        })
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(", ")
}

fn base64(b: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut o = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            if i <= c.len() {
                o.push(T[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                o.push('=');
            }
        }
    }
    o
}

fn ext_of(mime: &str) -> &'static str {
    match mime {
        "image/png" => "png",
        "image/jpeg" | "image/jpg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "image/svg+xml" => "svg",
        "image/bmp" => "bmp",
        _ => "bin",
    }
}

/// Removes elements whose content must go (script, style is kept), and
/// elements without content that load or redirect.
fn strip_elements(html: &str) -> String {
    let mut s = html.to_string();
    for tag in ["script", "iframe", "object", "embed", "noscript", "frameset", "applet"] {
        loop {
            let low = s.to_ascii_lowercase();
            let Some(a) = low.find(&format!("<{tag}")) else { break };
            let end = low[a..].find(&format!("</{tag}>")).map(|e| a + e + tag.len() + 3).or_else(|| low[a..].find('>').map(|e| a + e + 1)).unwrap_or(s.len());
            s.replace_range(a..end, "");
        }
    }
    for tag in ["<base", "<link", "<meta http-equiv=\"refresh\"", "<meta http-equiv=refresh", "<frame"] {
        loop {
            let low = s.to_ascii_lowercase();
            let Some(a) = low.find(tag) else { break };
            let end = low[a..].find('>').map(|e| a + e + 1).unwrap_or(s.len());
            s.replace_range(a..end, "");
        }
    }
    s
}

/// The part between `<body …>` and `</body>`, or all of it.
fn inner_body(html: &str) -> &str {
    let low = html.to_ascii_lowercase();
    let start = low.find("<body").and_then(|b| low[b..].find('>').map(|e| b + e + 1)).unwrap_or(0);
    let end = low.rfind("</body>").filter(|&e| e >= start).unwrap_or(html.len());
    &html[start..end]
}

/// The styles of the mail's own `<head>` (they shape its layout).
fn head_styles(html: &str) -> String {
    let low = html.to_ascii_lowercase();
    let mut out = String::new();
    let mut pos = 0;
    let body = low.find("<body").unwrap_or(low.len());
    while let Some(a) = low[pos..body].find("<style").map(|a| a + pos) {
        let Some(e) = low[a..].find("</style>").map(|e| a + e + 8) else { break };
        out.push_str(&html[a..e]);
        pos = e;
    }
    out
}

/// Rewrites `src`/`background` values: `cid:` to the image file, remote
/// ones to nothing (with a warning). Answers the new HTML.
fn rewrite_refs(html: &str, cid: &mut dyn FnMut(&str) -> Option<String>, warnings: &mut Vec<String>) -> String {
    let low = html.to_ascii_lowercase();
    let mut out = String::with_capacity(html.len());
    let mut pos = 0;
    let attrs = ["src=", "background=", "srcset="];
    loop {
        let next = attrs.iter().filter_map(|a| low[pos..].find(a).map(|i| (i + pos, a.len()))).min();
        let Some((i, alen)) = next else { break };
        // only as an attribute (after whitespace)
        if i > 0 && !low.as_bytes()[i - 1].is_ascii_whitespace() {
            out.push_str(&html[pos..i + alen]);
            pos = i + alen;
            continue;
        }
        let vstart = i + alen;
        let (q, vs) = match html.as_bytes().get(vstart) {
            Some(b'"') => (Some('"'), vstart + 1),
            Some(b'\'') => (Some('\''), vstart + 1),
            _ => (None, vstart),
        };
        let vend = match q {
            Some(c) => html[vs..].find(c).map(|e| vs + e).unwrap_or(html.len()),
            None => html[vs..].find(|c: char| c.is_ascii_whitespace() || c == '>').map(|e| vs + e).unwrap_or(html.len()),
        };
        let value = html[vs..vend].trim();
        out.push_str(&html[pos..vs]);
        let lv = value.to_ascii_lowercase();
        let new = if let Some(id) = lv.strip_prefix("cid:").map(|_| &value[4..]) {
            match cid(id) {
                Some(f) => f,
                None => {
                    warnings.push(format!("inline image cid:{id} is not in the mail"));
                    BLANK.to_string()
                }
            }
        } else if lv.starts_with("data:") {
            value.to_string()
        } else if lv.is_empty() {
            BLANK.to_string()
        } else {
            warnings.push("a remote reference was left out".into());
            BLANK.to_string()
        };
        out.push_str(&esc(&new));
        pos = vend;
    }
    out.push_str(&html[pos..]);
    // CSS url(...) to remote places
    let mut s = out;
    let mut from = 0;
    while let Some(i) = s.to_ascii_lowercase()[from..].find("url(").map(|i| i + from) {
        let end = s[i..].find(')').map(|e| i + e + 1).unwrap_or(s.len());
        let inner = s[i + 4..end.saturating_sub(1).max(i + 4)].trim_matches(|c| c == '"' || c == '\'' || c == ' ').to_ascii_lowercase();
        if inner.starts_with("http") || inner.starts_with("//") {
            s.replace_range(i..end, "none");
            warnings.push("a remote reference was left out".into());
            from = i + 4;
        } else {
            from = end;
        }
    }
    s
}

/// A 1×1 transparent GIF in place of an image that is not loaded: an empty
/// `src` would make the converter load the page itself.
const BLANK: &str = "data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7";

/// `@import` rules go entirely (they only ever load from elsewhere).
fn drop_imports(css: &str) -> String {
    let mut s = css.to_string();
    loop {
        let low = s.to_ascii_lowercase();
        let Some(a) = low.find("@import") else { break };
        let end = low[a..].find(';').map(|e| a + e + 1).or_else(|| low[a..].find('}').map(|e| a + e)).unwrap_or(s.len());
        s.replace_range(a..end, "");
    }
    s
}

const STYLE: &str = "body{font-family:sans-serif;font-size:10pt;margin:1.5cm}table.hdr{border-collapse:collapse;margin-bottom:1em}table.hdr td{padding:2px 8px;vertical-align:top}table.hdr td.k{font-weight:bold;white-space:nowrap}pre{white-space:pre-wrap;font-family:monospace}ul.att{font-size:9pt}hr{border:0;border-top:1px solid #888}";

pub fn render(eml: &[u8]) -> Result<Page, String> {
    let m = MessageParser::default().parse(eml).ok_or("not a mail")?;
    let subject = m.subject().unwrap_or("").to_string();
    let mut warnings = Vec::new();
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    let mut used: Vec<usize> = Vec::new();
    let mut by_cid = |id: &str| -> Option<String> {
        let want = id.trim().trim_matches(|c| c == '<' || c == '>');
        let (n, p) = m.parts().enumerate().find(|(_, p)| p.content_id().map(|c| c.trim_matches(|c| c == '<' || c == '>').eq_ignore_ascii_case(want)).unwrap_or(false))?;
        let mime = p.content_type().map(|t| format!("{}/{}", t.ctype(), t.subtype().unwrap_or(""))).unwrap_or_default().to_ascii_lowercase();
        if !mime.starts_with("image/") {
            return None;
        }
        if let Some((_, b)) = files.iter().find(|(f, _)| f.starts_with(&format!("img-{n:03}."))) {
            return Some(format!("data:{mime};base64,{}", base64(b)));
        }
        let name = format!("img-{n:03}.{}", ext_of(&mime));
        let bytes = p.decoded().to_vec();
        let uri = format!("data:{mime};base64,{}", base64(&bytes));
        files.push((name, bytes));
        used.push(n);
        Some(uri)
    };
    let html_part = m.html_body().find(|p| p.is_content_type("text", "html")).and_then(|p| p.text());
    let text_part = m.text_body().find(|p| p.is_content_type("text", "plain")).and_then(|p| p.text()).or_else(|| m.body_text(0));
    let body = match html_part {
        Some(h) => {
            let cleaned = strip_elements(&h);
            let styles = rewrite_refs(&drop_imports(&head_styles(&cleaned)), &mut by_cid, &mut warnings);
            let inner = rewrite_refs(&drop_imports(inner_body(&cleaned)), &mut by_cid, &mut warnings);
            format!("{styles}<div class=\"body\">{inner}</div>")
        }
        None => match text_part {
            Some(t) => format!("<pre>{}</pre>", esc(&t)),
            None => "<p><em>(no text)</em></p>".to_string(),
        },
    };
    drop(by_cid);
    // One line per kind: "3 remote references were left out".
    let remote = warnings.iter().filter(|w| w.starts_with("a remote reference")).count();
    warnings.retain(|w| !w.starts_with("a remote reference"));
    if remote > 0 {
        warnings.push(format!("{remote} remote reference{} left out (never loaded)", if remote == 1 { " was" } else { "s were" }));
    }
    let date = m.date().map(|d| d.to_rfc3339()).unwrap_or_default();
    let mut head = String::from("<table class=\"hdr\">");
    for (k, v) in [("From", addresses(m.from())), ("To", addresses(m.to())), ("Cc", addresses(m.cc())), ("Date", date), ("Subject", subject.clone())] {
        if !v.is_empty() {
            head.push_str(&format!("<tr><td class=\"k\">{k}</td><td>{}</td></tr>", esc(&v)));
        }
    }
    head.push_str("</table>");
    let mut list = String::new();
    let mut attachments = 0;
    let used_ids: Vec<_> = m.parts().enumerate().filter(|(i, _)| used.contains(i)).map(|(_, p)| p.id()).collect();
    for a in m.attachments() {
        if used_ids.contains(&a.id()) {
            continue;
        }
        let mime = a.content_type().map(|t| format!("{}/{}", t.ctype(), t.subtype().unwrap_or(""))).unwrap_or_default();
        attachments += 1;
        list.push_str(&format!("<li>{} ({}, {} bytes)</li>", esc(a.attachment_name().unwrap_or("(no name)")), esc(&mime), a.decoded_len()));
    }
    let att = if attachments > 0 { format!("<hr><p><b>Attachments</b></p><ul class=\"att\">{list}</ul>") } else { String::new() };
    let html = format!(
        "<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>{}</title><style>{STYLE}</style></head><body>{head}<hr>{body}{att}</body></html>",
        esc(&subject)
    );
    Ok(Page { html, files, warnings, subject, attachments })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_as_usual() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"\x89PNG\r\n\x1a\n"), "iVBORw0KGgo=");
    }

    const MAIL: &str = "From: Kasse <kasse@example.org>\r\nTo: a@example.org\r\nSubject: =?utf-8?q?R=C3=BCckfrage?=\r\nDate: Sun, 29 Nov 2026 10:00:00 +0100\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"M\"\r\n\r\n--M\r\nContent-Type: multipart/related; boundary=\"R\"\r\n\r\n--R\r\nContent-Type: text/html; charset=utf-8\r\n\r\n<html><head><style>@import url(\"https://fonts.example/x.css\"); p{color:red} body{background:url(http://t.example/bg.png)}</style><script>alert(1)</script><base href=\"http://x\"></head><body><p>Hallo <img src=\"cid:logo@x\"> und <img src=\"http://tracker.example/p.gif\"> und <img src=\"cid:fehlt@x\"></p></body></html>\r\n--R\r\nContent-Type: image/png\r\nContent-ID: <logo@x>\r\nContent-Transfer-Encoding: base64\r\n\r\niVBORw0KGgo=\r\n--R--\r\n--M\r\nContent-Type: application/pdf; name=\"rechnung.pdf\"\r\nContent-Disposition: attachment; filename=\"rechnung.pdf\"\r\nContent-Transfer-Encoding: base64\r\n\r\nJVBERi0xLjQ=\r\n--M--\r\n";

    #[test]
    fn a_mail_becomes_one_page() {
        let p = render(MAIL.as_bytes()).unwrap();
        assert_eq!(p.subject, "Rückfrage");
        assert!(p.html.contains("Kasse &lt;kasse@example.org&gt;"), "{}", p.html);
        assert!(p.html.contains("src=\"data:image/png;base64,iVBORw0KGgo="), "cid resolved: {}", p.html);
        assert_eq!(p.files.len(), 1);
        assert_eq!(&p.files[0].1[..4], b"\x89PNG");
        assert!(!p.html.contains("tracker.example"), "remote left out");
        assert!(!p.html.to_ascii_lowercase().contains("<script"), "no script");
        assert!(!p.html.to_ascii_lowercase().contains("<base"), "no base");
        assert!(p.html.contains("p{color:red}"), "mail styles kept");
        assert!(!p.html.contains("@import") && !p.html.contains("fonts.example") && !p.html.contains("t.example"), "no remote CSS: {}", p.html);
        assert!(!p.html.contains("src=\"\""), "no empty src: {}", p.html);
        assert!(p.warnings.iter().any(|w| w.contains("fehlt@x")), "{:?}", p.warnings);
        assert!(p.warnings.iter().any(|w| w.ends_with("left out (never loaded)")), "{:?}", p.warnings);
        assert!(p.html.contains("rechnung.pdf") && p.attachments == 1, "{}", p.html);
    }

    #[test]
    fn plain_text_goes_into_pre() {
        let p = render(b"From: a@b\r\nSubject: x\r\n\r\n<b>kein HTML</b> & mehr\r\n").unwrap();
        assert!(p.html.contains("<pre>&lt;b&gt;kein HTML&lt;/b&gt; &amp; mehr"), "{}", p.html);
        assert!(p.files.is_empty() && p.warnings.is_empty());
    }
}
