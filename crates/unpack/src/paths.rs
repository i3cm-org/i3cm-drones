//! Paths of entries as names, never as places on a file system.
//!
//! A cleaned path uses `/`, has no leading `/`, no drive or UNC prefix, no
//! empty or `.` segments, `..` replaced by `_`, no control characters, and
//! at most [`MAX_PATH`] bytes. It is a label for the document (dms takes the
//! last segment as its name); the original path stays in the table of
//! contents.

use std::collections::{HashMap, HashSet};

pub const MAX_PATH: usize = 1024;

/// The cleaned form of `raw`; `fallback` when nothing is left.
pub fn clean(raw: &str, fallback: &str) -> String {
    let s: String = raw.chars().map(|c| if c == '\\' { '/' } else { c }).filter(|c| !c.is_control() && !is_bidi(*c)).collect();
    let mut segs: Vec<String> = Vec::new();
    for (i, seg) in s.split('/').enumerate() {
        let seg = seg.trim();
        // `C:` as the first segment is a drive, not a name.
        if i == 0 && seg.len() == 2 && seg.ends_with(':') && seg.as_bytes()[0].is_ascii_alphabetic() {
            continue;
        }
        match seg {
            "" | "." => continue,
            ".." => segs.push("_".into()),
            s => segs.push(s.into()),
        }
    }
    let mut out = segs.join("/");
    if out.is_empty() {
        out = fallback.into();
    }
    truncate(&mut out, MAX_PATH);
    out
}

/// Bidirectional controls: they make a name read differently than it is.
fn is_bidi(c: char) -> bool {
    matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

/// The last segment of a cleaned path.
pub fn last(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

/// Cuts `s` to at most `max` bytes on a character boundary.
pub(crate) fn truncate(s: &mut String, max: usize) {
    if s.len() > max {
        let mut cut = max;
        while !s.is_char_boundary(cut) {
            cut -= 1;
        }
        s.truncate(cut);
        // A cut never leaves `.` or `..` as the last segment, nor an empty one.
        loop {
            while s.ends_with('/') {
                s.pop();
            }
            let last = s.rsplit('/').next().unwrap_or("");
            if last == "." || last == ".." {
                let keep = s.len() - last.len();
                s.truncate(keep);
                continue;
            }
            break;
        }
        if s.is_empty() {
            s.push('_');
        }
    }
}

/// Makes cleaned paths unique within one container: the second `a/b.txt`
/// becomes `a/b (2).txt`. Compared without case, as most file systems of
/// the people who open them do.
#[derive(Debug, Default)]
pub struct Unique {
    seen: HashSet<String>,
    /// Next number to try per name, so many equal names stay linear.
    next: HashMap<String, u32>,
}

impl Unique {
    pub fn take(&mut self, path: String) -> String {
        if self.seen.insert(path.to_lowercase()) {
            return path;
        }
        let (dir, file) = match path.rfind('/') {
            Some(i) => (&path[..=i], &path[i + 1..]),
            None => ("", path.as_str()),
        };
        // An extension is short; a long "extension" is part of the name.
        let (stem, ext) = match file.rfind('.') {
            Some(i) if i > 0 && file.len() - i <= 32 => (&file[..i], &file[i..]),
            _ => (file, ""),
        };
        let key = path.to_lowercase();
        let start = self.next.get(&key).copied().unwrap_or(2);
        for n in start.. {
            let mut stem = stem.to_string();
            let suffix = format!(" ({n}){ext}");
            // Keep the whole path within MAX_PATH: the directory gives way
            // first if it leaves no room for a name.
            let mut dir = dir.to_string();
            if dir.len() + suffix.len() + 1 > MAX_PATH {
                truncate(&mut dir, MAX_PATH.saturating_sub(suffix.len() + 2));
                if !dir.is_empty() && !dir.ends_with('/') {
                    dir.push('/');
                }
            }
            let room = MAX_PATH.saturating_sub(dir.len() + suffix.len());
            truncate(&mut stem, room);
            let mut cand = format!("{dir}{stem}{suffix}");
            truncate(&mut cand, MAX_PATH);
            if self.seen.insert(cand.to_lowercase()) {
                self.next.insert(key, n + 1);
                return cand;
            }
        }
        unreachable!("u32 names exhausted")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleans_hostile_paths() {
        assert_eq!(clean("../../etc/passwd", "x"), "_/_/etc/passwd");
        assert_eq!(clean("/abs/path.txt", "x"), "abs/path.txt");
        assert_eq!(clean("C:\\Windows\\win.ini", "x"), "Windows/win.ini");
        assert_eq!(clean("\\\\server\\share\\f.doc", "x"), "server/share/f.doc");
        assert_eq!(clean("a/./b//c", "x"), "a/b/c");
        assert_eq!(clean("a\u{0}b\nc.txt", "x"), "abc.txt");
        assert_eq!(clean("", "entry-1"), "entry-1");
        assert_eq!(clean("/./", "entry-2"), "entry-2");
        assert_eq!(clean("dir/", "x"), "dir");
        assert_eq!(clean("rechnung\u{202e}fdp.exe", "x"), "rechnungfdp.exe");
        let long = "ä".repeat(600);
        let c = clean(&long, "x");
        assert!(c.len() <= MAX_PATH && c.chars().all(|c| c == 'ä'));
        assert_eq!(last("a/b/c.pdf"), "c.pdf");
        // a cut that would end in `.` or `..`
        for (seg, keep) in [("..xyz", 2), (".xyz", 1), ("..xyz", 1)] {
            let mut s = format!("{}/{seg}", "d".repeat(10));
            truncate(&mut s, 11 + keep);
            assert_eq!(s, "d".repeat(10), "{seg} {keep}");
        }
        let mut s = "..abc".to_string();
        truncate(&mut s, 2);
        assert_eq!(s, "_");
        assert_eq!(last("c.pdf"), "c.pdf");
    }

    #[test]
    fn many_equal_names_stay_fast() {
        let mut u = Unique::default();
        let t = std::time::Instant::now();
        for _ in 0..20_000 {
            u.take("same.txt".into());
        }
        assert_eq!(u.take("same.txt".into()), "same (20001).txt");
        assert!(t.elapsed().as_secs() < 5);
    }

    #[test]
    fn makes_unique() {
        let mut u = Unique::default();
        assert_eq!(u.take("a/b.txt".into()), "a/b.txt");
        assert_eq!(u.take("a/B.txt".into()), "a/B (2).txt");
        assert_eq!(u.take("a/b.txt".into()), "a/b (3).txt");
        assert_eq!(u.take("noext".into()), "noext");
        assert_eq!(u.take("noext".into()), "noext (2)");
        assert_eq!(u.take(".hidden".into()), ".hidden");
        assert_eq!(u.take(".hidden".into()), ".hidden (2)");
        let long = format!("d/{}.txt", "x".repeat(1100));
        let first = clean(&long, "x");
        assert_eq!(u.take(first.clone()), first);
        let second = u.take(first.clone());
        assert!(second.len() <= MAX_PATH && second.ends_with(" (2)") && second != first);
        let deep = format!("{}/a", "d".repeat(1020));
        let deep = clean(&deep, "x");
        u.take(deep.clone());
        for _ in 0..3 {
            assert!(u.take(deep.clone()).len() <= MAX_PATH);
        }
        let long_ext = clean(&format!("a.{}", "x".repeat(1022)), "x");
        u.take(long_ext.clone());
        let second = u.take(long_ext.clone());
        assert!(second.len() <= MAX_PATH && second != long_ext, "{}", second.len());
    }
}
