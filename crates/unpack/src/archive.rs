//! Archives: ZIP (with ZIP64, deflate and deflate64), tar, tar.gz, and gzip
//! as one packed file. 7z and RAR are recognised and skipped
//! (`archive.unsupported`). ZIPs that are documents (OOXML, ODF, EPUB) or
//! programs (JAR) are skipped as such: they belong to the renderers.

use crate::{paths, sniff, Entry, EntryStatus, Limits, Out, Outcome, Report, Stop};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;

/// Reads up to `buf.len()` bytes.
fn read_full(r: &mut dyn Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// Extracts the archive `input` into `out`.
pub fn extract(input: &Path, out: &Path, limits: Limits) -> Report {
    let mut head = [0u8; 512];
    let n = match File::open(input).and_then(|mut f| read_full(&mut f, &mut head)) {
        Ok(n) => n,
        Err(e) => return Report::failed("archive", "unpack.read", format!("input not readable: {e}")),
    };
    let head = &head[..n];
    match sniff::by_content(head) {
        Some("application/zip") => zip(input, out, limits),
        Some("application/gzip") => gzip(input, out, limits),
        Some("application/x-tar") => match File::open(input) {
            Ok(f) => tar(BufReader::new(f), "tar", out, limits),
            Err(e) => Report::failed("tar", "unpack.read", format!("input not readable: {e}")),
        },
        Some("application/x-7z-compressed") => Report::skipped("7z", "archive.unsupported", "7z is not unpacked"),
        Some("application/vnd.rar") => Report::skipped("rar", "archive.unsupported", "RAR is not unpacked"),
        Some(other) => Report::skipped("other", "archive.unsupported", format!("the content is {other}, not an archive")),
        None if head.starts_with(b"BZh") || head.starts_with(b"\xfd7zXZ\0") => Report::skipped("compressed", "archive.unsupported", "bzip2 and xz are not unpacked"),
        None => Report::skipped("unknown", "archive.unsupported", "not a known archive format"),
    }
}

/// `YYYY-MM-DDTHH:MM:SS` of a Unix time (UTC).
pub fn unix_time(secs: u64) -> Option<String> {
    if secs > 253_402_300_799 {
        return None;
    }
    let secs = secs as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    Some(format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}", rem / 3600, rem % 3600 / 60, rem % 60))
}

/// Common handling of one entry that may be written.
struct Run<'a> {
    r: Report,
    o: Out<'a>,
    out: &'a Path,
    /// Set when a limit of the whole archive stopped the run.
    stopped: bool,
}

impl<'a> Run<'a> {
    fn new(format: &str, out: &'a Path, limits: Limits) -> Run<'a> {
        Run { r: Report::new(format), o: Out::new(out, limits), out, stopped: false }
    }

    fn limit(&mut self, why: &str) {
        if !self.stopped {
            self.stopped = true;
            self.r.outcome = Outcome::Skipped;
            self.r.reason = Some("archive.limit".into());
            self.r.notes.push(format!("{why}; {} files taken out, further entries not read", self.o.files));
        }
    }

    fn entry(&mut self, raw: &str, modified: Option<String>, status: EntryStatus) -> Entry {
        let fallback = format!("entry-{}", self.r.entries.len() + 1);
        let name = self.o.unique(paths::clean(raw, &fallback));
        Entry { path: crate::cap_raw(raw), name, file: None, size: 0, sha256: None, modified, media_type: "application/octet-stream".into(), status }
    }

    fn push(&mut self, mut e: Entry) {
        if e.status != EntryStatus::Ok {
            e.media_type = sniff::by_name(&e.name).unwrap_or("application/octet-stream").into();
        }
        self.r.entries.push(e);
    }

    /// Writes one entry's data; false when the run cannot go on.
    fn write(&mut self, mut e: Entry, data: &mut dyn Read) -> bool {
        if !self.o.room_for_file() {
            self.limit(if self.o.files >= self.o.limits.max_entries { "too many files" } else { "too many bytes" });
            return false;
        }
        match self.o.write(data) {
            Ok((f, n, sha)) => {
                let mut head = [0u8; 512];
                let k = File::open(self.out.join(&f)).and_then(|mut h| read_full(&mut h, &mut head)).unwrap_or(0);
                e.media_type = sniff::media_type(None, &e.name, &head[..k]);
                e.file = Some(f);
                e.size = n;
                e.sha256 = Some(sha);
                self.r.bytes += n;
                self.push(e);
                true
            }
            Err(Stop::EntryTooLarge) => {
                e.status = EntryStatus::TooLarge;
                self.push(e);
                true
            }
            Err(Stop::Total) => {
                e.status = EntryStatus::Limit;
                self.push(e);
                self.limit("too many bytes");
                false
            }
            Err(Stop::Read(err)) => {
                e.status = EntryStatus::Broken;
                if self.r.notes.len() < 20 {
                    self.r.notes.push(format!("{}: {err}", e.name));
                }
                self.push(e);
                true
            }
            Err(Stop::Write(err)) => {
                self.r = Report::failed(&self.r.format, "unpack.write", format!("output not writable: {err}"));
                self.stopped = true;
                false
            }
        }
    }

    fn finish(mut self) -> Report {
        self.r.settle();
        self.r
    }
}

fn zip(input: &Path, out: &Path, limits: Limits) -> Report {
    let f = match File::open(input) {
        Ok(f) => f,
        Err(e) => return Report::failed("zip", "unpack.read", format!("input not readable: {e}")),
    };
    let mut za = match zip::ZipArchive::new(BufReader::new(f)) {
        Ok(z) => z,
        Err(e) => return Report::failed("zip", "archive.broken", format!("not a readable ZIP: {e}")),
    };
    if za.len() as u64 > limits.max_headers {
        return Report::skipped("zip", "archive.limit", format!("{} entries, at most {} are read", za.len(), limits.max_headers));
    }
    if za.index_for_name("[Content_Types].xml").is_some() && za.index_for_name("_rels/.rels").is_some() {
        return Report::skipped("zip", "archive.office", "an Office Open XML document");
    }
    if !za.is_empty() {
        let first_is_mimetype = za.by_index_raw(0).map(|f| f.name() == "mimetype").unwrap_or(false);
        if first_is_mimetype {
            let mut mt = [0u8; 80];
            let k = za.by_index(0).ok().and_then(|mut f| read_full(&mut f, &mut mt).ok()).unwrap_or(0);
            let mt = String::from_utf8_lossy(&mt[..k]);
            if mt.starts_with("application/vnd.oasis.opendocument") || mt.starts_with("application/epub+zip") {
                return Report::skipped("zip", "archive.office", format!("a document ({mt})"));
            }
        }
    }
    if za.index_for_name("META-INF/MANIFEST.MF").is_some() {
        return Report::skipped("zip", "archive.program", "a Java archive");
    }
    let mut run = Run::new("zip", out, limits);
    for i in 0..za.len() {
        if !run.o.header() {
            run.limit("too many entries");
            break;
        }
        let (raw, dir, encrypted, link, modified, declared) = match za.by_index_raw(i) {
            Ok(f) => (
                f.name().to_string(),
                f.is_dir(),
                f.encrypted(),
                f.unix_mode().map(|m| m & 0o170000 == 0o120000).unwrap_or(false),
                f.last_modified().map(|d| format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}", d.year(), d.month(), d.day(), d.hour(), d.minute(), d.second())),
                f.size(),
            ),
            Err(e) => {
                let e2 = run.entry(&format!("entry-{}", i + 1), None, EntryStatus::Broken);
                run.r.notes.push(format!("entry {}: {e}", i + 1));
                run.push(e2);
                continue;
            }
        };
        if dir {
            continue;
        }
        let status = if link {
            EntryStatus::NotAFile
        } else if encrypted {
            EntryStatus::Encrypted
        } else if declared > limits.max_entry {
            EntryStatus::TooLarge
        } else {
            EntryStatus::Ok
        };
        let e = run.entry(&raw, modified, status);
        if status != EntryStatus::Ok {
            run.push(e);
            continue;
        }
        let go_on = match za.by_index(i) {
            Ok(mut zf) => run.write(e, &mut zf),
            Err(zip::result::ZipError::UnsupportedArchive(m)) => {
                run.r.notes.push(format!("{}: {m}", e.name));
                run.push(Entry { status: EntryStatus::Unsupported, ..e });
                true
            }
            Err(err) => {
                run.r.notes.push(format!("{}: {err}", e.name));
                run.push(Entry { status: EntryStatus::Broken, ..e });
                true
            }
        };
        if !go_on {
            break;
        }
    }
    run.finish()
}

/// Bytes of a tar stream read at most: the entries' limit and room for
/// headers (long names and pax records are read whole by the tar reader).
fn tar_cap(limits: Limits) -> u64 {
    limits.max_total.saturating_add(limits.max_headers.saturating_mul(4096)).saturating_add(64 << 20)
}

fn tar<R: Read>(r: R, format: &str, out: &Path, limits: Limits) -> Report {
    let mut a = tar::Archive::new(r.take(tar_cap(limits)));
    let entries = match a.entries() {
        Ok(e) => e,
        Err(e) => return Report::failed(format, "archive.broken", format!("not a readable tar: {e}")),
    };
    let mut run = Run::new(format, out, limits);
    for ent in entries {
        if !run.o.header() {
            run.limit("too many entries");
            break;
        }
        let mut ent = match ent {
            Ok(e) => e,
            Err(e) => {
                if run.r.entries.is_empty() {
                    return Report::failed(format, "archive.broken", format!("not a readable tar: {e}"));
                }
                // The rest of the stream is lost; what was taken out stays.
                run.r.notes.push(format!("the archive breaks off after {} entries: {e}", run.r.entries.len()));
                run.r.outcome = Outcome::Partial;
                run.r.reason = Some("archive.broken".into());
                break;
            }
        };
        let et = ent.header().entry_type();
        if et.is_dir() || et.is_pax_global_extensions() || et.is_pax_local_extensions() || et.is_gnu_longname() || et.is_gnu_longlink() {
            continue;
        }
        let raw = String::from_utf8_lossy(&ent.path_bytes()).into_owned();
        let modified = ent.header().mtime().ok().and_then(unix_time);
        // The entry's size after pax and GNU extensions, not the bare header field.
        let declared = ent.size();
        let status = if !(et.is_file() || et.is_contiguous()) {
            EntryStatus::NotAFile
        } else if declared > limits.max_entry {
            EntryStatus::TooLarge
        } else {
            EntryStatus::Ok
        };
        let e = run.entry(&raw, modified, status);
        if status != EntryStatus::Ok {
            // Skipping an entry still reads it (the stream goes on behind it).
            run.o.consume(declared);
            run.push(e);
            if run.o.written >= limits.max_total {
                run.limit("too many bytes");
                break;
            }
            continue;
        }
        if !run.write(e, &mut ent) {
            break;
        }
    }
    run.finish()
}

/// All members of a gzip stream, one after the other. Whatever follows the
/// last member and does not start like another one (zero padding, junk)
/// ends the stream instead of breaking it.
struct Members<R: std::io::BufRead + std::io::Seek> {
    cur: Option<flate2::bufread::GzDecoder<R>>,
    first: Option<flate2::GzHeader>,
}

impl<R: std::io::BufRead + std::io::Seek> Members<R> {
    fn new(r: R) -> Self {
        Members { cur: Some(flate2::bufread::GzDecoder::new(r)), first: None }
    }
    /// The header of the first member.
    fn header(&self) -> Option<&flate2::GzHeader> {
        self.first.as_ref().or_else(|| self.cur.as_ref().and_then(|d| d.header()))
    }
}

impl<R: std::io::BufRead + std::io::Seek> Read for Members<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let Some(d) = self.cur.as_mut() else { return Ok(0) };
            let n = d.read(buf)?;
            if n > 0 || buf.is_empty() {
                return Ok(n);
            }
            let d = self.cur.take().expect("a member");
            if self.first.is_none() {
                self.first = d.header().cloned();
            }
            let mut r = d.into_inner();
            // Two bytes are needed to see a next member; at a buffer's edge
            // only one may show: start the buffer anew at the same place.
            if r.fill_buf()?.len() == 1 {
                let at = r.stream_position()?;
                r.seek(std::io::SeekFrom::Start(at))?;
            }
            if r.fill_buf()?.starts_with(&[0x1f, 0x8b]) {
                self.cur = Some(flate2::bufread::GzDecoder::new(r));
            }
        }
    }
}

fn gzip(input: &Path, out: &Path, limits: Limits) -> Report {
    // All members: a .gz may be several concatenated.
    let open = || File::open(input).map(|f| Members::new(BufReader::new(f)));
    let mut d = match open() {
        Ok(d) => d,
        Err(e) => return Report::failed("gzip", "unpack.read", format!("input not readable: {e}")),
    };
    let mut head = [0u8; 512];
    let k = match read_full(&mut d, &mut head) {
        Ok(k) => k,
        Err(e) => return Report::failed("gzip", "archive.broken", format!("not readable gzip: {e}")),
    };
    if k > 262 && &head[257..262] == b"ustar" {
        return match open() {
            Ok(d) => tar(d, "tar.gz", out, limits),
            Err(e) => Report::failed("tar.gz", "unpack.read", format!("input not readable: {e}")),
        };
    }
    // One packed file: its name from the gzip header, else the archive's.
    let raw = d.header().and_then(|h| h.filename()).map(|b| String::from_utf8_lossy(b).into_owned()).unwrap_or_default();
    let modified = d.header().map(|h| h.mtime() as u64).filter(|&t| t > 0).and_then(unix_time);
    let mut run = Run::new("gzip", out, limits);
    let e = run.entry(&raw, modified, EntryStatus::Ok);
    let mut data = (&head[..k]).chain(d);
    run.write(e, &mut data);
    if run.r.entries.first().map(|e| e.status) == Some(EntryStatus::TooLarge) {
        run.limit("the packed file is too large");
    }
    if run.r.entries.first().map(|e| e.status) == Some(EntryStatus::Broken) {
        let note = run.r.notes.join("; ");
        return Report::failed("gzip", "archive.broken", note);
    }
    run.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use zip::write::SimpleFileOptions;

    fn tmp(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("i3cm-archive-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("out")).unwrap();
        d
    }

    fn zip_of(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (n, d) in files {
            if n.ends_with('/') {
                w.add_directory(*n, SimpleFileOptions::default()).unwrap();
            } else {
                w.start_file(*n, SimpleFileOptions::default()).unwrap();
                w.write_all(d).unwrap();
            }
        }
        w.finish().unwrap().into_inner()
    }

    fn run(name: &str, data: &[u8], limits: Limits) -> (Report, std::path::PathBuf) {
        let d = tmp(name);
        std::fs::write(d.join("in"), data).unwrap();
        (extract(&d.join("in"), &d.join("out"), limits), d)
    }

    #[test]
    fn zip_with_hostile_names() {
        let z = zip_of(&[("docs/", b""), ("docs/a.pdf", b"%PDF-1.4 x"), ("../../etc/passwd", b"root"), ("/abs/b.txt", b"b"), ("docs/A.pdf", b"%PDF-1.4 y"), ("noext", b"\x89PNG\r\n\x1a\nxx")]);
        let (r, d) = run("zip", &z, Limits::ARCHIVE);
        assert_eq!(r.outcome, Outcome::Ok, "{r:?}");
        let got: Vec<_> = r.entries.iter().map(|e| (e.path.as_str(), e.name.as_str(), e.media_type.as_str())).collect();
        assert_eq!(
            got,
            [
                ("docs/a.pdf", "docs/a.pdf", "application/pdf"),
                ("../../etc/passwd", "_/_/etc/passwd", "application/octet-stream"),
                ("/abs/b.txt", "abs/b.txt", "text/plain"),
                ("docs/A.pdf", "docs/A (2).pdf", "application/pdf"),
                ("noext", "noext", "image/png"),
            ]
        );
        assert_eq!(r.bytes, 10 + 4 + 1 + 10 + 10);
        let mut files: Vec<_> = std::fs::read_dir(d.join("out")).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        files.sort();
        assert_eq!(files, ["e-000001", "e-000002", "e-000003", "e-000004", "e-000005"]);
        assert!(!d.join("etc").exists() && !std::path::Path::new("/abs/b.txt").exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn office_and_programs_are_not_unpacked() {
        let docx = zip_of(&[("[Content_Types].xml", b"<Types/>"), ("_rels/.rels", b"<Relationships/>"), ("word/document.xml", b"<w/>")]);
        assert_eq!(run("docx", &docx, Limits::ARCHIVE).0.reason.as_deref(), Some("archive.office"));
        let odt = zip_of(&[("mimetype", b"application/vnd.oasis.opendocument.text"), ("content.xml", b"<x/>")]);
        assert_eq!(run("odt", &odt, Limits::ARCHIVE).0.reason.as_deref(), Some("archive.office"));
        let jar = zip_of(&[("META-INF/MANIFEST.MF", b"Manifest-Version: 1.0"), ("a.class", b"\xca\xfe")]);
        assert_eq!(run("jar", &jar, Limits::ARCHIVE).0.reason.as_deref(), Some("archive.program"));
        // Only one of the OOXML marks: an ordinary archive.
        let half = zip_of(&[("[Content_Types].xml", b"<Types/>"), ("a.txt", b"a")]);
        assert_eq!(run("half", &half, Limits::ARCHIVE).0.outcome, Outcome::Ok);
    }

    #[test]
    fn bombs_hit_the_limits() {
        // 8 MiB of zeros compress to a few KiB.
        let zeros = vec![0u8; 8 << 20];
        let z = zip_of(&[("a.bin", &zeros), ("b.bin", &zeros), ("c.bin", &zeros)]);
        assert!(z.len() < 200_000);
        let lim = Limits { max_entries: 100, max_headers: 1000, max_total: 12 << 20, max_entry: 10 << 20 };
        let (r, d) = run("bomb", &z, lim);
        assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Skipped, Some("archive.limit")), "{r:?}");
        assert_eq!(r.files(), 1);
        assert!(r.bytes <= 12 << 20);
        let _ = std::fs::remove_dir_all(&d);
        // One entry over the entry limit is listed, not taken; the rest goes on.
        let lim = Limits { max_entry: 1 << 20, ..Limits::ARCHIVE };
        let z = zip_of(&[("big.bin", &zeros), ("small.txt", b"ok")]);
        let (r, d) = run("big", &z, lim);
        assert_eq!(r.outcome, Outcome::Partial);
        assert_eq!(r.entries.iter().map(|e| e.status).collect::<Vec<_>>(), [EntryStatus::TooLarge, EntryStatus::Ok]);
        let _ = std::fs::remove_dir_all(&d);
        // Too many entries.
        let many: Vec<(String, Vec<u8>)> = (0..30).map(|i| (format!("f{i}.txt"), vec![b'x'])).collect();
        let refs: Vec<(&str, &[u8])> = many.iter().map(|(n, d)| (n.as_str(), d.as_slice())).collect();
        let z = zip_of(&refs);
        let (r, d) = run("many", &z, Limits { max_entries: 10, ..Limits::ARCHIVE });
        assert_eq!((r.reason.as_deref(), r.files()), (Some("archive.limit"), 10));
        let _ = std::fs::remove_dir_all(&d);
        let (r, d) = run("headers", &z, Limits { max_headers: 20, ..Limits::ARCHIVE });
        assert_eq!(r.reason.as_deref(), Some("archive.limit"));
        assert_eq!(r.files(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Marks the entry `name` as encrypted (flag bit 0 in its local and
    /// central header); the reader must not try to read it then.
    fn encrypt(mut z: Vec<u8>, name: &str) -> Vec<u8> {
        let n = name.as_bytes();
        for i in 0..z.len().saturating_sub(46) {
            if z[i..].starts_with(b"PK\x03\x04") && z[i + 30..].starts_with(n) {
                z[i + 6] |= 1;
            }
            if z[i..].starts_with(b"PK\x01\x02") && z[i + 46..].starts_with(n) {
                z[i + 8] |= 1;
            }
        }
        z
    }

    #[test]
    fn encrypted_entries_are_listed() {
        let z = encrypt(zip_of(&[("secret.txt", b"secret"), ("open.txt", b"open")]), "secret.txt");
        let (r, d) = run("enc", &z, Limits::ARCHIVE);
        assert_eq!(r.outcome, Outcome::Partial);
        assert_eq!(r.entries[0].status, EntryStatus::Encrypted);
        let _ = std::fs::remove_dir_all(&d);
        let z = encrypt(zip_of(&[("secret.txt", b"secret")]), "secret.txt");
        let (r, d) = run("enc2", &z, Limits::ARCHIVE);
        assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Skipped, Some("archive.encrypted")));
        let _ = std::fs::remove_dir_all(&d);
    }

    fn tar_of(files: &[(&str, &[u8])], link: Option<(&str, &str)>) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        for (n, d) in files {
            let mut h = tar::Header::new_gnu();
            h.set_size(d.len() as u64);
            h.set_mode(0o644);
            h.set_mtime(1_700_000_000);
            h.set_entry_type(tar::EntryType::Regular);
            // Paths as they are, even hostile ones (set_path refuses `..`).
            let name = h.as_old_mut().name.as_mut();
            name[..n.len()].copy_from_slice(n.as_bytes());
            h.set_cksum();
            b.append(&h, *d).unwrap();
        }
        if let Some((n, target)) = link {
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(tar::EntryType::Symlink);
            h.set_size(0);
            h.set_path(n).unwrap();
            h.set_link_name(target).unwrap();
            h.set_cksum();
            b.append(&h, &[][..]).unwrap();
        }
        b.into_inner().unwrap()
    }

    #[test]
    fn tar_and_tar_gz() {
        let t = tar_of(&[("a/../../x.txt", b"x"), ("b.pdf", b"%PDF-1.5")], Some(("link", "/etc/passwd")));
        let (r, d) = run("tar", &t, Limits::ARCHIVE);
        assert_eq!(r.format, "tar");
        assert_eq!(r.outcome, Outcome::Ok, "{r:?}");
        let got: Vec<_> = r.entries.iter().map(|e| (e.name.as_str(), e.status)).collect();
        assert_eq!(got, [("a/_/_/x.txt", EntryStatus::Ok), ("b.pdf", EntryStatus::Ok), ("link", EntryStatus::NotAFile)]);
        assert_eq!(r.entries[0].modified.as_deref(), Some("2023-11-14T22:13:20"));
        let _ = std::fs::remove_dir_all(&d);
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&t).unwrap();
        let (r, d) = run("tgz", &gz.finish().unwrap(), Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.files()), ("tar.gz", 2));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn single_gzip() {
        let mut gz = flate2::GzBuilder::new().filename("Bericht.pdf").write(Vec::new(), flate2::Compression::default());
        gz.write_all(b"%PDF-1.7 hello").unwrap();
        let (r, d) = run("gz", &gz.finish().unwrap(), Limits::ARCHIVE);
        assert_eq!(r.outcome, Outcome::Ok, "{r:?}");
        assert_eq!((r.entries[0].name.as_str(), r.entries[0].media_type.as_str(), r.entries[0].size), ("Bericht.pdf", "application/pdf", 14));
        let _ = std::fs::remove_dir_all(&d);
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        gz.write_all(&vec![0u8; 4 << 20]).unwrap();
        let (r, d) = run("gzbomb", &gz.finish().unwrap(), Limits { max_entry: 1 << 20, ..Limits::ARCHIVE });
        assert_eq!(r.reason.as_deref(), Some("archive.limit"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn broken_and_foreign_input() {
        let z = zip_of(&[("a.txt", b"hello hello hello")]);
        let (r, d) = run("cut", &z[..z.len() / 2], Limits::ARCHIVE);
        assert_eq!(r.outcome, Outcome::Failed);
        let _ = std::fs::remove_dir_all(&d);
        let (r, d) = run("pdf", b"%PDF-1.4", Limits::ARCHIVE);
        assert_eq!(r.reason.as_deref(), Some("archive.unsupported"));
        let _ = std::fs::remove_dir_all(&d);
        let (r, d) = run("7z", b"7z\xbc\xaf\x27\x1c\0\x04", Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.reason.as_deref()), ("7z", Some("archive.unsupported")));
        let _ = std::fs::remove_dir_all(&d);
        // Corrupted bytes in every place: a report, never a panic.
        let z = zip_of(&[("a.txt", b"hello hello hello"), ("b/c.txt", b"more")]);
        for i in (0..z.len()).step_by(7) {
            let mut m = z.clone();
            m[i] ^= 0x5a;
            let (_, d) = run(&format!("fz{i}"), &m, Limits::ARCHIVE);
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    #[test]
    fn broken_entries_count_against_the_total() {
        // Entries whose CRC is wrong: inflated in full, then refused; their
        // bytes count, so a run of them ends at the limit.
        let zeros = vec![0u8; 2 << 20];
        let mut z = zip_of(&[("a", &zeros), ("b", &zeros), ("c", &zeros), ("d", &zeros)]);
        for i in 0..z.len() - 4 {
            if z[i..].starts_with(b"PK\x01\x02") {
                z[i + 16] ^= 0xff; // CRC in the central header
            }
        }
        let (r, d) = run("crc", &z, Limits { max_total: 5 << 20, ..Limits::ARCHIVE });
        assert_eq!(r.reason.as_deref(), Some("archive.limit"), "{r:?}");
        assert_eq!(r.files(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn tar_links_with_sizes_count() {
        let mut b = tar::Builder::new(Vec::new());
        for i in 0..5 {
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(tar::EntryType::Symlink);
            h.set_size(1 << 20);
            h.set_path(format!("l{i}")).unwrap();
            h.set_link_name("x").unwrap();
            h.set_cksum();
            b.append(&h, &vec![0u8; 1 << 20][..]).unwrap();
        }
        let t = b.into_inner().unwrap();
        let (r, d) = run("links", &t, Limits { max_total: 3 << 20, ..Limits::ARCHIVE });
        assert_eq!(r.reason.as_deref(), Some("archive.limit"), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn multi_member_gzip_is_read_whole() {
        let part = |s: &[u8]| {
            let mut g = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            g.write_all(s).unwrap();
            g.finish().unwrap()
        };
        let mut gz = part(b"first ");
        gz.extend(part(b"second"));
        let (r, d) = run("multi", &gz, Limits::ARCHIVE);
        assert_eq!(r.entries[0].size, 12, "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // A member ending one byte before the reader's buffer ends (8 KiB).
        let stored = |b: &[u8]| {
            let mut g = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::none());
            g.write_all(b).unwrap();
            g.finish().unwrap()
        };
        let mut payload = vec![b'y'; 20_000];
        let n = stored(&payload).len();
        payload.extend(std::iter::repeat_n(b'z', (8191 + 8192 * 4 - n) % 8192));
        let g1 = stored(&payload);
        assert_eq!(g1.len() % 8192, 8191);
        let mut edge = g1.clone();
        edge.extend(part(b"tail"));
        let (r, d) = run("edge", &edge, Limits::ARCHIVE);
        assert_eq!(r.entries[0].size, payload.len() as u64 + 4, "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // Zero padding after the last member (tape blocks): still the same.
        gz.extend([0u8; 512]);
        let (r, d) = run("padded", &gz, Limits::ARCHIVE);
        assert_eq!((r.entries[0].size, r.outcome), (12, Outcome::Ok), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn unix_times() {
        assert_eq!(unix_time(0).as_deref(), Some("1970-01-01T00:00:00"));
        assert_eq!(unix_time(951_782_400).as_deref(), Some("2000-02-29T00:00:00"));
        assert_eq!(unix_time(u64::MAX), None);
    }
}
