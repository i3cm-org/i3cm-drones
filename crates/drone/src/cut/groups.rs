//! The groups of a cut: one report each, filled in the order of the MIME
//! paths. The limits are fixed, so the same reading always gives the same
//! groups, and a later run can go on after the groups the module has.

use super::child::{Desc, Kind};
use std::cmp::Ordering;

/// Parts in one report at most.
pub const MAX_PARTS: usize = 100;
/// Nested mails in one report at most.
pub const MAX_NESTED: usize = 20;
/// Bytes of texts sent as tickets in one report at most.
pub const MAX_TEXT: u64 = 32 << 20;

/// MIME paths in order: numbers compared as numbers (`1.10` after `1.9`), a
/// path before the paths below it (`2` before `2.1`).
pub fn path_cmp(a: &str, b: &str) -> Ordering {
    let num = |s: &str| s.parse::<u64>().ok();
    let (mut x, mut y) = (a.split('.'), b.split('.'));
    loop {
        match (x.next(), y.next()) {
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some(p), Some(q)) => {
                let o = match (num(p), num(q)) {
                    (Some(m), Some(n)) => m.cmp(&n),
                    _ => p.cmp(q),
                };
                if o != Ordering::Equal {
                    return o;
                }
            }
        }
    }
}

/// Sorts the entries by their MIME paths.
pub fn sort(entries: &mut [Desc]) {
    entries.sort_by(|a, b| path_cmp(&a.path, &b.path));
}

/// The groups of `entries` (sorted), as ranges of indices. Group 1 starts
/// with the topmost mail's texts that go as tickets (`top_text` bytes) and
/// may stay without entries; a mail without entries is one group.
pub fn plan(entries: &[Desc], top_text: u64) -> Vec<std::ops::Range<usize>> {
    let mut groups = Vec::new();
    let (mut start, mut parts, mut nested, mut text) = (0, 0, 0, top_text);
    for (i, e) in entries.iter().enumerate() {
        let (p, n) = match e.kind {
            Kind::Part => (1, 0),
            Kind::Nested => (0, 1),
        };
        let t = e.texts.ticket_bytes();
        if parts + p > MAX_PARTS || nested + n > MAX_NESTED || text + t > MAX_TEXT {
            groups.push(start..i);
            (start, parts, nested, text) = (i, 0, 0, 0);
        }
        parts += p;
        nested += n;
        text += t;
    }
    groups.push(start..entries.len());
    groups
}

#[cfg(test)]
mod tests {
    use super::super::child::{FileRef, TextFiles};
    use super::*;

    fn d(kind: Kind, path: &str) -> Desc {
        Desc { kind, path: path.into(), filename: "f".into(), file: FileRef { file: "e-000001".into(), size: 1, sha256: "0".repeat(64) }, media_type: "x/y".into(), inline: false, content_id: None, header: None, texts: TextFiles::default() }
    }

    #[test]
    fn paths_go_by_number_and_a_mail_before_its_parts() {
        let mut v = vec!["10", "2.1", "1.10", "2", "1.9", "1", "2.1.3", "2.1.10"];
        v.sort_by(|a, b| path_cmp(a, b));
        assert_eq!(v, ["1", "1.9", "1.10", "2", "2.1", "2.1.3", "2.1.10", "10"]);
    }

    #[test]
    fn groups_keep_to_all_three_limits() {
        // only parts
        let e: Vec<Desc> = (1..=250).map(|i| d(Kind::Part, &i.to_string())).collect();
        assert_eq!(plan(&e, 0), [0..100, 100..200, 200..250]);
        // nested mails count apart from parts
        let e: Vec<Desc> = (1..=45).map(|i| d(Kind::Nested, &i.to_string())).collect();
        assert_eq!(plan(&e, 0), [0..20, 20..40, 40..45]);
        // nothing: one group
        let g = plan(&[], 0);
        assert_eq!((g.len(), g[0].clone()), (1, 0..0));
        // the topmost texts fill group 1: it stays empty
        let mut big = d(Kind::Nested, "2");
        big.texts.txt = Some(FileRef { file: "e-000002".into(), size: 16 << 20, sha256: String::new() });
        assert_eq!(plan(std::slice::from_ref(&big), 32 << 20), [0..0, 0..1]);
        // texts up to 64 KiB go inline and do not count
        let mut small = d(Kind::Nested, "2");
        small.texts.txt = Some(FileRef { file: "e-000002".into(), size: 64 << 10, sha256: String::new() });
        let g = plan(&[small], 32 << 20);
        assert_eq!((g.len(), g[0].clone()), (1, 0..1));
        // three nested mails with 16 MiB of text each: two fit in a report
        let e: Vec<Desc> = (1..=3).map(|_| big.clone()).collect();
        assert_eq!(plan(&e, 0), [0..2, 2..3]);
    }
}
