//! Text from RTF: plain text, or the HTML an RTF body encapsulates
//! (`\fromhtml1`, [MS-OXRTFEX]). Not a renderer: formatting is dropped,
//! paragraphs and tabs stay.

use crate::Body;

/// Destinations whose content is not text.
const SKIP: &[&str] = &[
    "fonttbl", "colortbl", "stylesheet", "info", "pict", "object", "objdata", "header", "footer", "headerl", "headerr", "headerf", "footerl", "footerr", "footerf", "listtable",
    "listoverridetable", "rsidtbl", "generator", "xmlnstbl", "themedata", "colorschememapping", "datastore", "latentstyles", "fldinst", "filetbl", "revtbl", "mmathPr", "pgdsctbl",
    "bkmkstart", "bkmkend", "nonshppict", "shpinst", "userprops", "docvar", "xe", "tc", "pntext", "listtext",
];

#[derive(Clone, Copy)]
struct Group {
    skip: bool,
    uc: u32,
    htmltag: bool,
    /// `\htmlrtf`: RTF-only content of an encapsulated HTML body.
    htmlrtf: bool,
}

struct State<'a> {
    src: &'a [u8],
    pos: usize,
    out: Vec<u8>,
    /// Bytes from `\'hh` waiting to be decoded in the document's code page.
    pending: Vec<u8>,
    enc: &'static encoding_rs::Encoding,
    html: bool,
    max: usize,
}

impl State<'_> {
    fn flush(&mut self) {
        if !self.pending.is_empty() {
            let (s, _, _) = self.enc.decode(&self.pending);
            self.out.extend_from_slice(s.as_bytes());
            self.pending.clear();
        }
    }

    fn emit(&mut self, g: &Group, s: &str) {
        if self.visible(g) {
            self.flush();
            self.out.extend_from_slice(s.as_bytes());
        }
    }

    fn emit_byte(&mut self, g: &Group, b: u8) {
        if self.visible(g) {
            self.pending.push(b);
        }
    }

    fn visible(&self, g: &Group) -> bool {
        if self.html {
            g.htmltag || (!g.skip && !g.htmlrtf)
        } else {
            !g.skip
        }
    }
}

fn codepage(n: i64) -> &'static encoding_rs::Encoding {
    use encoding_rs::*;
    match n {
        1250 => WINDOWS_1250,
        1251 => WINDOWS_1251,
        1253 => WINDOWS_1253,
        1254 => WINDOWS_1254,
        1255 => WINDOWS_1255,
        1256 => WINDOWS_1256,
        1257 => WINDOWS_1257,
        1258 => WINDOWS_1258,
        874 => WINDOWS_874,
        932 => SHIFT_JIS,
        936 => GBK,
        949 => EUC_KR,
        950 => BIG5,
        65001 => UTF_8,
        28591 => WINDOWS_1252,
        _ => WINDOWS_1252,
    }
}

/// The text of `rtf`, at most about `max` bytes.
pub fn to_body(rtf: &[u8], max: usize) -> Body {
    let mut st = State { src: rtf, pos: 0, out: Vec::new(), pending: Vec::new(), enc: encoding_rs::WINDOWS_1252, html: false, max };
    let mut stack: Vec<Group> = Vec::new();
    let mut g = Group { skip: false, uc: 1, htmltag: false, htmlrtf: false };
    // Characters still to skip after \uN.
    let mut skip_chars = 0u32;
    // A high surrogate from \uN waiting for its low half.
    let mut high: Option<u32> = None;
    // The next control word opens a destination (after `{` or `{\*`).
    let mut group_start = false;
    let mut star = false;
    while st.pos < st.src.len() && st.out.len() + st.pending.len() < st.max {
        let c = st.src[st.pos];
        match c {
            b'{' => {
                st.pos += 1;
                if stack.len() < 512 {
                    stack.push(g);
                }
                group_start = true;
                star = false;
                skip_chars = 0;
                continue;
            }
            b'}' => {
                st.pos += 1;
                g = stack.pop().unwrap_or(g);
                group_start = false;
                skip_chars = 0;
                continue;
            }
            b'\\' => {
                st.pos += 1;
                let Some(&n) = st.src.get(st.pos) else { break };
                if n.is_ascii_alphabetic() {
                    let ws = st.pos;
                    while st.pos < st.src.len() && st.src[st.pos].is_ascii_alphabetic() && st.pos - ws < 32 {
                        st.pos += 1;
                    }
                    let word = std::str::from_utf8(&st.src[ws..st.pos]).unwrap_or("");
                    let ns = st.pos;
                    if st.pos < st.src.len() && (st.src[st.pos] == b'-' || st.src[st.pos].is_ascii_digit()) {
                        st.pos += 1;
                        while st.pos < st.src.len() && st.src[st.pos].is_ascii_digit() && st.pos - ns < 12 {
                            st.pos += 1;
                        }
                    }
                    let param: Option<i64> = std::str::from_utf8(&st.src[ns..st.pos]).ok().and_then(|s| s.parse().ok());
                    if st.src.get(st.pos) == Some(&b' ') {
                        st.pos += 1;
                    }
                    let opening = group_start;
                    group_start = false;
                    if opening && (star || SKIP.contains(&word)) {
                        // `{\*\htmltag …}` carries the HTML of an encapsulated body:
                        // hidden as RTF, shown as HTML.
                        g.skip = true;
                        g.htmltag = star && word == "htmltag";
                        star = false;
                        continue;
                    }
                    star = false;
                    if skip_chars > 0 && word != "u" {
                        skip_chars -= 1;
                        continue;
                    }
                    match word {
                        "par" | "line" | "sect" | "page" => st.emit(&g, "\n"),
                        "row" => st.emit(&g, "\n"),
                        "cell" | "tab" => st.emit(&g, "\t"),
                        "emdash" => st.emit(&g, "\u{2014}"),
                        "endash" => st.emit(&g, "\u{2013}"),
                        "lquote" => st.emit(&g, "\u{2018}"),
                        "rquote" => st.emit(&g, "\u{2019}"),
                        "ldblquote" => st.emit(&g, "\u{201c}"),
                        "rdblquote" => st.emit(&g, "\u{201d}"),
                        "bullet" => st.emit(&g, "\u{2022}"),
                        "uc" => g.uc = param.unwrap_or(1).clamp(0, 10) as u32,
                        "u" => {
                            if let Some(p) = param {
                                let v = (if p < 0 { p + 65536 } else { p } as u32) & 0xffff;
                                let ch = match (high.take(), v) {
                                    (_, 0xd800..=0xdbff) => {
                                        high = Some(v);
                                        None
                                    }
                                    (Some(h), 0xdc00..=0xdfff) => char::from_u32(0x10000 + ((h - 0xd800) << 10) + (v - 0xdc00)),
                                    _ => char::from_u32(v),
                                };
                                if let Some(ch) = ch {
                                    let mut b = [0u8; 4];
                                    st.emit(&g, ch.encode_utf8(&mut b));
                                }
                                skip_chars = g.uc;
                            }
                        }
                        // Raw binary data follows: never text, never braces.
                        "bin" => {
                            let n = param.unwrap_or(0).max(0) as usize;
                            st.pos = st.pos.saturating_add(n).min(st.src.len());
                        }
                        "ansicpg" => {
                            st.flush();
                            st.enc = codepage(param.unwrap_or(1252));
                        }
                        "fromhtml" => st.html = param.unwrap_or(1) != 0,
                        "htmlrtf" => {
                            st.flush();
                            g.htmlrtf = param.unwrap_or(1) != 0;
                        }
                        _ => {}
                    }
                } else {
                    st.pos += 1;
                    match n {
                        b'*' => {
                            star = group_start;
                            continue;
                        }
                        b'\'' => {
                            let hx = st.src.get(st.pos..st.pos + 2).and_then(|h| std::str::from_utf8(h).ok()).and_then(|h| u8::from_str_radix(h, 16).ok());
                            if let Some(b) = hx {
                                st.pos += 2;
                                if skip_chars > 0 {
                                    skip_chars -= 1;
                                } else {
                                    st.emit_byte(&g, b);
                                }
                            }
                        }
                        b'\\' | b'{' | b'}' => {
                            if skip_chars > 0 {
                                skip_chars -= 1;
                            } else {
                                st.emit(&g, (n as char).encode_utf8(&mut [0u8; 4]));
                            }
                        }
                        b'~' => st.emit(&g, "\u{a0}"),
                        b'_' => st.emit(&g, "-"),
                        b'\r' | b'\n' => st.emit(&g, "\n"),
                        _ => {}
                    }
                    group_start = false;
                    star = false;
                }
            }
            b'\r' | b'\n' => {
                st.pos += 1;
            }
            _ => {
                st.pos += 1;
                group_start = false;
                if skip_chars > 0 {
                    skip_chars -= 1;
                } else {
                    st.emit_byte(&g, c);
                }
            }
        }
    }
    st.flush();
    let text = String::from_utf8_lossy(&st.out).into_owned();
    if st.html {
        Body::Html(text)
    } else {
        Body::Text(tidy(&text))
    }
}

/// Trims lines and keeps at most one empty line in a row.
fn tidy(s: &str) -> String {
    let mut out = String::new();
    let mut blank = 0;
    for line in s.lines() {
        let l = line.trim_end();
        if l.trim().is_empty() {
            blank += 1;
            if blank > 1 {
                continue;
            }
        } else {
            blank = 0;
        }
        out.push_str(l);
        out.push('\n');
    }
    out.trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(b: Body) -> String {
        match b {
            Body::Text(t) | Body::Html(t) => t,
        }
    }

    #[test]
    fn plain_rtf() {
        let rtf = br"{\rtf1\ansi\ansicpg1252\deff0{\fonttbl{\f0 Arial;}}{\colortbl;\red0\green0\blue0;}{\*\generator Riched20;}\pard\f0\fs20 Gr\'fc\'dfe aus K\'f6ln\par Zweite \b Zeile\b0\tab mit Tab\par {\*\unknown hidden}\u8364?uro \{x\}}";
        let b = to_body(rtf, 1 << 20);
        assert!(matches!(b, Body::Text(_)));
        assert_eq!(text(b), "Grüße aus Köln\nZweite Zeile\tmit Tab\n€uro {x}");
    }

    #[test]
    fn unicode_skips_its_fallback() {
        let rtf = br"{\rtf1\uc2 a\u8212\'97\'97b\uc1\u252 ?c}";
        assert_eq!(text(to_body(rtf, 1000)), "a\u{2014}b\u{fc}c");
    }

    #[test]
    fn surrogate_pairs_and_binary_data() {
        let rtf = b"{\\rtf1 a\\u-10179?\\u-8704?b{\\pict\\bin4 {}{}x}c}";
        assert_eq!(text(to_body(rtf, 1000)), "a\u{1f600}bc");
        // \\bin in visible text: its bytes are dropped, braces in it ignored.
        assert_eq!(text(to_body(b"{\\rtf1 x\\bin3 }}}y}", 1000)), "xy");
    }

    #[test]
    fn code_page_1251() {
        let rtf = br"{\rtf1\ansi\ansicpg1251 \'cf\'f0\'e8\'e2\'e5\'f2}";
        assert_eq!(text(to_body(rtf, 1000)), "Привет");
    }

    #[test]
    fn encapsulated_html() {
        let rtf = br"{\rtf1\ansi\fbidis\ansicpg1252\deff0\fromhtml1{\fonttbl{\f0\fswiss Arial;}}{\*\htmltag19 <html>}{\*\htmltag34 <body>}\htmlrtf {\htmlrtf0 {\*\htmltag64 <p>}Hallo \'e4\htmlrtf\par\htmlrtf0{\*\htmltag72 </p>}\htmlrtf }\htmlrtf0 {\*\htmltag0 </body></html>}}";
        let b = to_body(rtf, 1 << 20);
        match b {
            Body::Html(h) => assert_eq!(h, "<html><body><p>Hallo ä</p></body></html>"),
            b => panic!("{b:?}"),
        }
    }

    #[test]
    fn bounded_and_unbalanced() {
        let mut rtf = b"{\\rtf1 ".to_vec();
        rtf.extend(std::iter::repeat_n(b'x', 10_000));
        assert!(text(to_body(&rtf, 100)).len() <= 104);
        // Deep nesting and stray braces neither panic nor loop.
        let deep: Vec<u8> = std::iter::repeat_n(b'{', 100_000).chain(b"a".iter().copied()).chain(std::iter::repeat_n(b'}', 200_000)).collect();
        assert_eq!(text(to_body(&deep, 1000)), "a");
        assert_eq!(text(to_body(b"\\", 10)), "");
        assert_eq!(text(to_body(b"\\'", 10)), "");
        assert_eq!(text(to_body(b"\\u", 10)), "");
    }
}
