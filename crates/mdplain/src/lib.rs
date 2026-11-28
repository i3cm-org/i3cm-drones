//! `md` → `mdplain` and the verdict on a rendition.
//!
//! `mdplain` is cut from `md`, never produced anew: images, image
//! placeholders, HTML comments and raw HTML tags are removed, links keep
//! their text, control characters other than newline and tab are dropped
//! (as the core requires for this text type), everything else (headings, lists, tables) stays.
//!
//! The verdict looks only at the produced text, never at a tool's exit
//! code: characters per page, share of replacement characters, empty.

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

/// Cuts `mdplain` out of `md`.
pub fn to_mdplain(md: &str) -> String {
    let no_comments = strip_html_comments(md);
    let mut out = String::with_capacity(no_comments.len());
    for line in no_comments.lines() {
        let l: String = strip_inline(line).chars().filter(|c| !c.is_control() || *c == '\t').collect();
        out.push_str(l.trim_end());
        out.push('\n');
    }
    collapse_blank_lines(&out)
}

fn strip_html_comments(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("<!--") {
        out.push_str(&rest[..i]);
        match rest[i..].find("-->") {
            Some(j) => rest = &rest[i + j + 3..],
            None => {
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out
}

/// Removes `![alt](url)` and raw tags, turns `[text](url)` into `text`.
fn strip_inline(line: &str) -> String {
    let b = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'!' && i + 1 < b.len() && b[i + 1] == b'[' {
            if let Some(end) = link_end(line, i + 1) {
                i = end;
                continue;
            }
        }
        if b[i] == b'[' {
            if let Some(end) = link_end(line, i) {
                let close = line[i..].find("](").map(|k| i + k).unwrap();
                out.push_str(&line[i + 1..close]);
                i = end;
                continue;
            }
        }
        if b[i] == b'<' {
            if let Some(k) = line[i..].find('>') {
                let tag = &line[i + 1..i + k];
                if looks_like_tag(tag) {
                    i += k + 1;
                    continue;
                }
            }
        }
        let ch = line[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// `tag` is the text between `<` and `>`: `/?name( attrs)?/?`, no URL, no mail address.
fn looks_like_tag(tag: &str) -> bool {
    if tag.contains("://") || tag.contains('@') || tag.contains('<') {
        return false;
    }
    let t = tag.strip_prefix('/').unwrap_or(tag);
    let name: String = t.chars().take_while(|c| c.is_ascii_alphanumeric()).collect();
    if name.is_empty() || !name.as_bytes()[0].is_ascii_alphabetic() {
        return false;
    }
    let rest = &t[name.len()..];
    rest.is_empty() || rest == "/" || rest.starts_with(' ')
}

/// For `[text](url)` starting at `open` ('['), the index after ')'.
fn link_end(line: &str, open: usize) -> Option<usize> {
    let rest = &line[open..];
    let mid = rest.find("](")?;
    if rest[1..mid].contains('[') && !rest[1..mid].contains(']') {
        return None;
    }
    let close = rest[mid + 2..].find(')')?;
    Some(open + mid + 2 + close + 1)
}

fn collapse_blank_lines(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut blanks = 0;
    for line in s.lines() {
        if line.trim().is_empty() {
            blanks += 1;
            if blanks > 1 {
                continue;
            }
        } else {
            blanks = 0;
        }
        out.push_str(line);
        out.push('\n');
    }
    out.trim_matches('\n').to_string() + "\n"
}

/// Thresholds of the verdict. The defaults are starting values; set them per deployment.
#[derive(Debug, Clone, Copy)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct Thresholds {
    /// Below this many visible characters per page the result is `poor`.
    pub min_chars_per_page: f64,
    /// Above this share of replacement characters the result is `poor`.
    pub max_replacement_ratio: f64,
    /// Below this many visible characters in total the result is `empty`.
    pub min_chars_total: usize,
}

impl Default for Thresholds {
    fn default() -> Self {
        Thresholds { min_chars_per_page: 100.0, max_replacement_ratio: 0.01, min_chars_total: 20 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize), serde(rename_all = "lowercase"))]
pub enum Grade {
    Ok,
    Poor,
    Empty,
}

#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct Verdict {
    pub grade: Grade,
    pub pages: u32,
    pub chars: usize,
    pub chars_per_page: f64,
    pub replacement_chars: usize,
    pub replacement_ratio: f64,
    pub tables: usize,
}

/// Is this a character a reader sees as damage? U+FFFD, controls, private use.
fn is_replacement(c: char) -> bool {
    c == '\u{FFFD}'
        || (c.is_control() && c != '\n' && c != '\t' && c != '\r' && c != '\u{0C}')
        || ('\u{E000}'..='\u{F8FF}').contains(&c)
}

/// Counts Markdown tables (a header separator line like `|---|---|`).
pub fn count_tables(md: &str) -> usize {
    md.lines()
        .filter(|l| {
            let t = l.trim();
            t.starts_with('|') && t.contains("--") && t.chars().all(|c| matches!(c, '|' | '-' | ':' | ' '))
        })
        .count()
}

pub fn verdict(text: &str, pages: u32, th: &Thresholds) -> Verdict {
    let visible: Vec<char> = text.chars().filter(|c| !c.is_whitespace()).collect();
    let chars = visible.len();
    let repl = visible.iter().filter(|c| is_replacement(**c)).count();
    let pages_n = pages.max(1);
    let cpp = chars as f64 / pages_n as f64;
    let ratio = if chars == 0 { 0.0 } else { repl as f64 / chars as f64 };
    let grade = if chars < th.min_chars_total {
        Grade::Empty
    } else if cpp < th.min_chars_per_page || ratio > th.max_replacement_ratio {
        Grade::Poor
    } else {
        Grade::Ok
    };
    Verdict {
        grade,
        pages: pages_n,
        chars,
        chars_per_page: (cpp * 10.0).round() / 10.0,
        replacement_chars: repl,
        replacement_ratio: (ratio * 10000.0).round() / 10000.0,
        tables: count_tables(text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cuts_images_and_comments() {
        let md = "# Title\n\n![figure](img/a.png)\n\n<!-- image -->\n\nSee [the docs](https://x.y/z) now.\n\n\n\n| a | b |\n|---|---|\n| 1 | 2 |\n";
        let p = to_mdplain(md);
        assert_eq!(p, "# Title\n\nSee the docs now.\n\n| a | b |\n|---|---|\n| 1 | 2 |\n");
    }

    #[test]
    fn keeps_angle_brackets_that_are_not_tags() {
        let p = to_mdplain("a < b and c > d, mail <info@example.org>, <https://e.org>\n");
        assert!(p.contains("a < b and c > d"));
        assert!(p.contains("info@example.org"));
        assert!(p.contains("https://e.org"));
    }

    #[test]
    fn removes_simple_tags() {
        assert_eq!(to_mdplain("x<br>y <span class=\"q\">z</span>\n"), "xy z\n");
    }

    #[test]
    fn drops_control_characters_but_keeps_tab() {
        assert_eq!(to_mdplain("a\u{0C}b\tc\u{7}d\r\ne\u{1B}[0m\n"), "ab\tcd\ne[0m\n");
    }

    #[test]
    fn unterminated_comment_drops_rest() {
        assert_eq!(to_mdplain("a\n<!-- never closed\nb\n"), "a\n");
    }

    #[test]
    fn verdict_grades() {
        let th = Thresholds::default();
        assert_eq!(verdict("", 1, &th).grade, Grade::Empty);
        assert_eq!(verdict("short text here, two pages of nothing", 2, &th).grade, Grade::Poor);
        let good = "Sehr geehrte Damen und Herren, ".repeat(10);
        assert_eq!(verdict(&good, 1, &th).grade, Grade::Ok);
        let bad = format!("{}{}", good, "\u{FFFD}".repeat(20));
        let v = verdict(&bad, 1, &th);
        assert_eq!(v.grade, Grade::Poor);
        assert_eq!(v.replacement_chars, 20);
    }

    #[test]
    fn counts_tables() {
        assert_eq!(count_tables("| a |\n|---|\n|1|\n\n| b | c |\n| :-- | --: |\n"), 2);
        assert_eq!(count_tables("--- not a table\n"), 0);
    }
}
