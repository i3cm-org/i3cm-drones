//! i3cm-unpack: reads containers (TNEF, ZIP, 7z, tar, gzip) entry by entry,
//! within limits counted while reading.
//!
//! No path from a container ever reaches the file system: every entry is
//! written to `OUT/e-NNNNNN` under a running number, and the report names
//! the file next to the entry's original and cleaned path. Nothing is
//! executed. Sizes in a container's own directory are not believed; the
//! limits count the bytes actually read.
//!
//! The caller runs this in a process of its own with limits on CPU time,
//! memory and file size (see the drone's `--extract`): a parser that runs
//! away or aborts takes only that process with it.

pub mod archive;
pub mod lzfu;
pub mod paths;
pub mod rtf;
pub mod sniff;
#[cfg(any(test, feature = "testdata"))]
#[doc(hidden)]
pub mod testdata;
pub mod tnef;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::path::Path;

/// Limits of one extraction.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Limits {
    /// Files taken out at most.
    pub max_entries: u64,
    /// Headers read at most (files, directories, links, all together).
    pub max_headers: u64,
    /// Bytes read out at most, all entries together (an entry that turned
    /// out too large counts with what was read of it).
    pub max_total: u64,
    /// Bytes of one entry at most.
    pub max_entry: u64,
    /// A ZIP that is a document (OOXML, ODF, EPUB) or a program (JAR) is
    /// unpacked like any ZIP instead of being skipped as such (the caller's
    /// list of work decides what is an archive).
    #[serde(default)]
    pub documents_as_archives: bool,
}

impl Limits {
    /// Archives (one level; the caller subtracts what the levels above used).
    pub const ARCHIVE: Limits = Limits { max_entries: 1000, max_headers: 10_000, max_total: 1 << 30, max_entry: 512 << 20, documents_as_archives: false };
    /// TNEF: parts of one mail attachment.
    pub const TNEF: Limits = Limits { max_entries: 50, max_headers: 10_000, max_total: 256 << 20, max_entry: 64 << 20, documents_as_archives: false };
}

/// The outcome of one extraction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    /// Everything readable was taken out.
    Ok,
    /// A valid container without files.
    Empty,
    /// Taken out what could be read; some entries could not (see their status).
    Partial,
    /// Not unpacked (or not completely, for `*.limit`): `reason` says why.
    Skipped,
    /// The container is broken.
    Failed,
}

/// What became of one entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryStatus {
    /// Written to `file`.
    Ok,
    /// Encrypted: listed only.
    Encrypted,
    /// Compression method or entry kind not supported: listed only.
    Unsupported,
    /// A link, device or other non-file: listed only.
    NotAFile,
    /// Larger than the limit for one entry: listed only.
    TooLarge,
    /// Could not be read (broken data): listed only.
    Broken,
    /// Not taken: a limit of the whole container was reached before it.
    Limit,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entry {
    /// Path as the container gives it (lossy UTF-8), for the table of contents.
    pub path: String,
    /// Cleaned path, unique within the container (see [`paths`]).
    pub name: String,
    /// File under the output directory, for `Ok` entries.
    pub file: Option<String>,
    pub size: u64,
    pub sha256: Option<String>,
    /// `YYYY-MM-DDTHH:MM:SS` as the container gives it (no time zone).
    pub modified: Option<String>,
    pub media_type: String,
    pub status: EntryStatus,
}

/// A body found in the container (TNEF: the message's RTF, decoded).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", tag = "kind", content = "text")]
pub enum Body {
    Text(String),
    Html(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    /// `zip`, `7z`, `tar`, `tar.gz`, `gzip`, `tnef`, or what was recognised instead.
    pub format: String,
    pub outcome: Outcome,
    /// Error id for `skipped`, `failed` and `partial` (`archive.limit`, …).
    pub reason: Option<String>,
    /// Short remarks, one per line of the table of contents' footer.
    pub notes: Vec<String>,
    pub entries: Vec<Entry>,
    /// Bytes written out.
    pub bytes: u64,
    pub body: Option<Body>,
}

impl Report {
    pub fn new(format: &str) -> Report {
        Report { format: format.into(), outcome: Outcome::Ok, reason: None, notes: vec![], entries: vec![], bytes: 0, body: None }
    }

    pub fn skipped(format: &str, reason: &str, note: impl Into<String>) -> Report {
        let mut r = Report::new(format);
        r.outcome = Outcome::Skipped;
        r.reason = Some(reason.into());
        r.notes.push(note.into());
        r
    }

    pub fn failed(format: &str, reason: &str, note: impl Into<String>) -> Report {
        let mut r = Report::skipped(format, reason, note);
        r.outcome = Outcome::Failed;
        r
    }

    /// Files written out.
    pub fn files(&self) -> usize {
        self.entries.iter().filter(|e| e.status == EntryStatus::Ok).count()
    }

    /// Sets the outcome from the entries unless a reason was set already.
    pub(crate) fn settle(&mut self) {
        if self.reason.is_some() {
            return;
        }
        let ok = self.files();
        let other = self.entries.iter().filter(|e| !matches!(e.status, EntryStatus::Ok | EntryStatus::NotAFile)).count();
        self.outcome = match (ok, other) {
            (0, 0) => Outcome::Empty,
            (_, 0) => Outcome::Ok,
            (0, _) if self.entries.iter().all(|e| matches!(e.status, EntryStatus::Encrypted | EntryStatus::NotAFile)) => {
                self.reason = Some(format!("{}.encrypted", self.family()));
                Outcome::Skipped
            }
            _ => Outcome::Partial,
        };
    }

    pub(crate) fn family(&self) -> &'static str {
        if self.format == "tnef" {
            "tnef"
        } else {
            "archive"
        }
    }
}

/// Why a package as a whole is not unpacked, for a caller that stores all of
/// a package or nothing ([`Report::package_failure`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageFailure {
    /// `archive.too_large`, `archive.encrypted`, `archive.unknown_method`,
    /// `archive.damaged`, `archive.unsupported`, `archive.document`, or the
    /// report's own reason when it is none of these.
    pub code: String,
    /// One line of fixed text and counts, without any name or other text
    /// from the package.
    pub summary: String,
    /// The cleaned paths of the entries concerned, at most 20.
    pub entries: Vec<String>,
    /// The report's notes (they may quote the package: names in a gzip
    /// header, a mimetype, a reader's error): for a log, never a message.
    pub detail: Vec<String>,
}

/// Entries named in a [`PackageFailure`] at most.
pub const FAILURE_ENTRIES: usize = 20;

/// The note of an input read as an empty tar from zero blocks only.
pub const ZERO_BLOCKS: &str = "only zero blocks, read as an empty tar";

impl Report {
    /// All or nothing: why this package is not to be stored at all, or
    /// `None` when every file in it was taken out. Links and other non-files
    /// do not count (they are no files; a caller notes them). A report that
    /// a caller would take in part (`partial`, `skipped`) is a failure here:
    /// a limit reached ([`Outcome::Skipped`] with `*.limit`, an entry
    /// [`EntryStatus::TooLarge`] or [`EntryStatus::Limit`]), an encrypted
    /// entry, an unknown method, a damaged entry or archive, a format that
    /// is not read, a document or program in archive form. The reasons of
    /// the reading itself (`unpack.read`, `unpack.write`) come back as they
    /// are: the caller decides whether they are the package's fault.
    pub fn package_failure(&self) -> Option<PackageFailure> {
        let fam = self.family();
        let named = |s: EntryStatus| -> Vec<String> { self.entries.iter().filter(|e| e.status == s).map(|e| e.name.clone()).take(FAILURE_ENTRIES).collect() };
        let count = |s: EntryStatus| self.entries.iter().filter(|e| e.status == s).count();
        let fail = |code: &str, summary: String, entries: Vec<String>| Some(PackageFailure { code: code.into(), summary, entries, detail: self.notes.clone() });
        // Entries first: they say more than the reason a run settled on.
        for (s, code, what) in [
            (EntryStatus::Encrypted, "archive.encrypted", "encrypted"),
            (EntryStatus::Unsupported, "archive.unknown_method", "packed with a method or as a kind this unpacker does not read"),
            (EntryStatus::Broken, "archive.damaged", "damaged"),
            (EntryStatus::TooLarge, "archive.too_large", "larger than one file may be"),
            (EntryStatus::Limit, "archive.too_large", "beyond the limits of the whole package"),
        ] {
            let n = count(s);
            if n > 0 {
                let summary = if code == "archive.too_large" { format!("too large for this unpacker: {n} of {} entries {what}", self.entries.len()) } else { format!("{n} of {} entries {what}", self.entries.len()) };
                return fail(code, summary, named(s));
            }
        }
        match (self.outcome, self.reason.as_deref()) {
            (Outcome::Ok | Outcome::Empty, None) => None,
            (_, Some(r)) if r == format!("{fam}.limit") => fail("archive.too_large", "too large for this unpacker: a limit of the package was reached".into(), vec![]),
            (_, Some(r)) if r == format!("{fam}.encrypted") => fail("archive.encrypted", "the package is encrypted".into(), vec![]),
            (_, Some(r)) if r == format!("{fam}.broken") => fail("archive.damaged", "the package is damaged".into(), vec![]),
            (_, Some(r)) if r == format!("{fam}.unsupported") => fail("archive.unsupported", "a format this unpacker does not read".into(), vec![]),
            (_, Some("archive.office" | "archive.program")) => fail("archive.document", "a document or program in archive form, not a package".into(), vec![]),
            (_, Some(r)) => fail(r, "the package could not be read".into(), vec![]),
            // Partial without a reason and without an entry to blame cannot
            // be told from the entries: as a whole.
            (o, None) => fail(&format!("{fam}.incomplete"), format!("not read completely ({o:?})"), vec![]),
        }
    }
}

/// Why writing an entry stopped.
#[derive(Debug)]
pub(crate) enum Stop {
    /// The entry is larger than `max_entry`.
    EntryTooLarge,
    /// All entries together reached `max_total`.
    Total,
    /// Reading the entry failed (broken data, unsupported method).
    Read(std::io::Error),
    /// Writing the output failed: the extraction cannot go on.
    Write(std::io::Error),
}

/// Writes entries to `OUT/e-NNNNNN` and counts them against the limits.
pub(crate) struct Out<'a> {
    dir: &'a Path,
    pub limits: Limits,
    pub written: u64,
    pub files: u64,
    pub headers: u64,
    names: paths::Unique,
}

impl<'a> Out<'a> {
    pub fn new(dir: &'a Path, limits: Limits) -> Out<'a> {
        Out { dir, limits, written: 0, files: 0, headers: 0, names: paths::Unique::default() }
    }

    /// Counts a header; false when there are too many.
    pub fn header(&mut self) -> bool {
        self.headers += 1;
        self.headers <= self.limits.max_headers
    }

    /// Whether one more file may be taken out.
    pub fn room_for_file(&self) -> bool {
        self.files < self.limits.max_entries && self.written < self.limits.max_total
    }

    /// Counts bytes read past without writing them (a skipped entry).
    pub fn consume(&mut self, n: u64) {
        self.written = self.written.saturating_add(n);
    }

    pub fn unique(&mut self, clean: String) -> String {
        self.names.take(clean)
    }

    /// Copies one entry to the next numbered file; returns (file, size, sha256).
    pub fn write(&mut self, r: &mut dyn Read) -> Result<(String, u64, String), Stop> {
        let name = format!("e-{:06}", self.files + 1);
        let path = self.dir.join(&name);
        let mut f = std::fs::File::create(&path).map_err(Stop::Write)?;
        let left = self.limits.max_total.saturating_sub(self.written);
        let mut h = Sha256::new();
        let mut n = 0u64;
        let mut buf = vec![0u8; 64 * 1024];
        let res = loop {
            let k = match r.read(&mut buf) {
                Ok(0) => break Ok(()),
                Ok(k) => k,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => break Err(Stop::Read(e)),
            };
            if n + k as u64 > self.limits.max_entry {
                break Err(Stop::EntryTooLarge);
            }
            if n + k as u64 > left {
                break Err(Stop::Total);
            }
            if let Err(e) = f.write_all(&buf[..k]) {
                break Err(Stop::Write(e));
            }
            h.update(&buf[..k]);
            n += k as u64;
        };
        if let Err(e) = res {
            drop(f);
            let _ = std::fs::remove_file(&path);
            // What was read counts: a bomb must not get a fresh allowance per entry.
            // Also a broken entry (a wrong CRC shows only at its end).
            match e {
                Stop::Total => self.written = self.limits.max_total,
                _ => self.written = self.written.saturating_add(n),
            }
            return Err(e);
        }
        self.written += n;
        self.files += 1;
        Ok((name, n, hex(&h.finalize())))
    }

    /// Writes bytes held in memory (TNEF) the same way.
    pub fn write_bytes(&mut self, b: &[u8]) -> Result<(String, u64, String), Stop> {
        self.write(&mut &b[..])
    }
}

/// Longest original path kept for the table of contents (the report of
/// 10,000 entries stays far below the 64 MiB the drone reads).
pub const MAX_RAW_PATH: usize = 1024;

/// `raw` without control characters, cut to [`MAX_RAW_PATH`] bytes on a
/// character boundary.
pub(crate) fn cap_raw(raw: &str) -> String {
    let mut s: String = raw.chars().filter(|c| !c.is_control()).collect();
    let mut n = s.len().min(MAX_RAW_PATH);
    while !s.is_char_boundary(n) {
        n -= 1;
    }
    s.truncate(n);
    s
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// What to extract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Tnef,
    Archive,
}

/// Extracts `input` into `out` (which must exist and be empty).
pub fn extract(kind: Kind, input: &Path, out: &Path, limits: Limits) -> Report {
    match kind {
        Kind::Tnef => tnef::extract(input, out, limits),
        Kind::Archive => archive::extract(input, out, limits),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn out_counts_and_stops() {
        let d = std::env::temp_dir().join(format!("i3cm-unpack-out-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let mut o = Out::new(&d, Limits { max_entries: 3, max_headers: 10, max_total: 10, max_entry: 6, ..Limits::ARCHIVE });
        let (f, n, sha) = o.write_bytes(b"hello").unwrap();
        assert_eq!((f.as_str(), n), ("e-000001", 5));
        assert_eq!(sha, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
        assert!(matches!(o.write_bytes(b"1234567"), Err(Stop::EntryTooLarge)));
        assert!(!d.join("e-000002").exists());
        // 5 written, room 5 now: the total stops it, and nothing more fits.
        assert!(matches!(o.write_bytes(b"123456"), Err(Stop::Total)));
        assert!(!o.room_for_file());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn package_failures() {
        let e = |n: &str, s| Entry { path: n.into(), name: n.into(), file: None, size: 0, sha256: None, modified: None, media_type: "x".into(), status: s };
        let mut r = Report::new("zip");
        r.entries = vec![e("a", EntryStatus::Ok), e("l", EntryStatus::NotAFile)];
        r.settle();
        assert_eq!(r.package_failure(), None);
        assert_eq!(Report::new("zip").package_failure(), None);
        for (s, code) in [(EntryStatus::Encrypted, "archive.encrypted"), (EntryStatus::Unsupported, "archive.unknown_method"), (EntryStatus::Broken, "archive.damaged"), (EntryStatus::TooLarge, "archive.too_large"), (EntryStatus::Limit, "archive.too_large")] {
            let mut r = Report::new("zip");
            r.entries = vec![e("a", EntryStatus::Ok), e("secret-name", s)];
            r.settle();
            let f = r.package_failure().unwrap();
            assert_eq!((f.code.as_str(), f.entries.as_slice()), (code, &["secret-name".to_string()][..]), "{s:?}");
            assert!(!f.summary.contains("secret-name"), "{}", f.summary);
        }
        for (reason, code) in [("archive.limit", "archive.too_large"), ("archive.encrypted", "archive.encrypted"), ("archive.broken", "archive.damaged"), ("archive.unsupported", "archive.unsupported"), ("archive.office", "archive.document"), ("archive.program", "archive.document"), ("unpack.write", "unpack.write")] {
            let f = Report::skipped("zip", reason, "n").package_failure().unwrap();
            assert_eq!(f.code, code, "{reason}");
        }
        assert!(Report::skipped("zip", "archive.limit", "n").package_failure().unwrap().summary.starts_with("too large for this unpacker"));
        // notes go to the detail, never to the summary
        for reason in ["archive.limit", "archive.broken", "archive.unsupported", "archive.office", "unpack.crashed"] {
            let f = Report::skipped("zip", reason, "secret-name.txt: bad").package_failure().unwrap();
            assert!(!f.summary.contains("secret-name"), "{reason}: {}", f.summary);
            assert_eq!(f.detail, ["secret-name.txt: bad"]);
        }
        let mut r = Report::new("zip");
        r.outcome = Outcome::Partial;
        assert_eq!(r.package_failure().unwrap().code, "archive.incomplete");
    }

    #[test]
    fn settle_outcomes() {
        let e = |s| Entry { path: "a".into(), name: "a".into(), file: None, size: 0, sha256: None, modified: None, media_type: "x".into(), status: s };
        let mut r = Report::new("zip");
        r.settle();
        assert_eq!(r.outcome, Outcome::Empty);
        let mut r = Report::new("zip");
        r.entries = vec![e(EntryStatus::Encrypted), e(EntryStatus::NotAFile)];
        r.settle();
        assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Skipped, Some("archive.encrypted")));
        let mut r = Report::new("zip");
        r.entries = vec![e(EntryStatus::Ok), e(EntryStatus::Encrypted)];
        r.settle();
        assert_eq!(r.outcome, Outcome::Partial);
        let mut r = Report::new("tar");
        r.entries = vec![e(EntryStatus::Ok), e(EntryStatus::NotAFile)];
        r.settle();
        assert_eq!(r.outcome, Outcome::Ok);
    }
}
