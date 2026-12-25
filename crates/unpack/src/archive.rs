//! Archives: ZIP (with ZIP64, deflate and deflate64), 7z (LZMA, LZMA2,
//! copy, and the BCJ, BCJ2 and delta filters), tar, tar.gz, and gzip as one packed
//! file. RAR is recognised and skipped (`archive.unsupported`). ZIPs that are
//! documents (OOXML, ODF, EPUB) or programs (JAR) are skipped as such: they
//! belong to the renderers. An encrypted 7z (content or header) is skipped
//! as a whole (`archive.encrypted`): nothing of it is taken out.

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
    let mut head = [0u8; 1024];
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
        Some("application/x-7z-compressed") => sevenz(input, out, limits),
        Some("application/vnd.rar") => Report::skipped("rar", "archive.unsupported", "RAR is not unpacked"),
        Some(other) => Report::skipped("other", "archive.unsupported", format!("the content is {other}, not an archive")),
        None if sniff::is_empty_tar(head) && File::open(input).is_ok_and(only_zero_blocks) => match File::open(input) {
            Ok(f) => zero_tar(tar(BufReader::new(f), "tar", out, limits)),
            Err(e) => Report::failed("tar", "unpack.read", format!("input not readable: {e}")),
        },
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
    if !limits.documents_as_archives && za.index_for_name("[Content_Types].xml").is_some() && za.index_for_name("_rels/.rels").is_some() {
        return Report::skipped("zip", "archive.office", "an Office Open XML document");
    }
    if !limits.documents_as_archives && !za.is_empty() {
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
    if !limits.documents_as_archives && za.index_for_name("META-INF/MANIFEST.MF").is_some() {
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

/// A report of an input read as an empty tar says so.
fn zero_tar(mut r: Report) -> Report {
    r.notes.push(crate::ZERO_BLOCKS.into());
    r
}

/// An empty tar: zero blocks only (the end of the archive and its padding
/// to a record), at most 1 MiB. Larger runs of zeros are a file of zeros.
fn only_zero_blocks<R: Read>(r: R) -> bool {
    const MAX: u64 = 1 << 20;
    let mut buf = [0u8; 8192];
    let mut r = r.take(MAX + 1);
    let mut n = 0u64;
    loop {
        match r.read(&mut buf) {
            Ok(0) => break,
            Ok(k) if buf[..k].iter().all(|&x| x == 0) => n += k as u64,
            Ok(_) => return false,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
    (1024..=MAX).contains(&n) && n.is_multiple_of(512)
}

fn gzip(input: &Path, out: &Path, limits: Limits) -> Report {
    // All members: a .gz may be several concatenated.
    let open = || File::open(input).map(|f| Members::new(BufReader::new(f)));
    let mut d = match open() {
        Ok(d) => d,
        Err(e) => return Report::failed("gzip", "unpack.read", format!("input not readable: {e}")),
    };
    let mut head = [0u8; 1024];
    let k = match read_full(&mut d, &mut head) {
        Ok(k) => k,
        Err(e) => return Report::failed("gzip", "archive.broken", format!("not readable gzip: {e}")),
    };
    let zeros = !sniff::is_tar(&head[..k]) && sniff::is_empty_tar(&head[..k]) && open().is_ok_and(only_zero_blocks);
    if sniff::is_tar(&head[..k]) || zeros {
        return match open() {
            Ok(d) if zeros => zero_tar(tar(d, "tar.gz", out, limits)),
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

/// Memory one 7z decoder may take for its dictionary or model, and the
/// header with its entries, in KiB: a dictionary of 256 MiB (7-Zip 24.09
/// and later at -mx8 and -mx9 on 64 bit) and the decoder's own buffers.
/// The reader lets the decoders of one block take four times this
/// together; with the header that is about 1.3 GiB, below the 2 GiB of
/// address space of the child process.
const SEVENZ_MEMORY_KB: usize = (256 + 16) * 1024;

/// Whether a 7z entry is a link: a Unix symlink in the high word of the
/// attributes. A Windows reparse point is not taken as a link: the bit is
/// also on files with content (deduplicated, cloud placeholders), and the
/// header carries no reparse tag to tell them apart.
fn sevenz_link(f: &sevenz_rust2::ArchiveEntry) -> bool {
    let a = f.windows_attributes();
    f.has_windows_attributes && a & 0x8000 != 0 && (a >> 16) & 0o170000 == 0o120000
}

/// Whether a 7z error means encryption: the reader has no AES, so an
/// encrypted header shows as an unsupported method.
fn sevenz_encrypted(e: &sevenz_rust2::Error) -> bool {
    use sevenz_rust2::Error as E;
    match e {
        E::PasswordRequired | E::MaybeBadPassword(_) => true,
        E::UnsupportedCompressionMethod(m) => m == sevenz_rust2::EncoderMethod::AES256_SHA256.name(),
        _ => false,
    }
}

/// An error's text for a note, at most 300 characters.
fn short(e: &dyn std::fmt::Display) -> String {
    e.to_string().chars().take(300).collect()
}

/// `YYYY-MM-DDTHH:MM:SS` of a 7z time (100 ns since 1601, UTC).
fn nt_time(t: sevenz_rust2::NtTime) -> Option<String> {
    (u64::from(t) / 10_000_000).checked_sub(11_644_473_600).and_then(unix_time)
}

/// How a 7z block goes on after an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flow {
    /// On to the next entry.
    Next,
    /// Nothing more of this block is read (the run stopped at a limit, or
    /// the rest of the block holds no data).
    Done,
    /// The block's stream cannot be trusted any more: its remaining
    /// entries are broken.
    Lost,
}

fn sevenz(input: &Path, out: &Path, limits: Limits) -> Report {
    use sevenz_rust2::{Archive, EncoderMethod, Password};
    let mut src = match File::open(input) {
        Ok(f) => BufReader::new(f),
        Err(e) => return Report::failed("7z", "unpack.read", format!("input not readable: {e}")),
    };
    let pw = Password::empty();
    // The header's sizes and counts are not believed: they only bound what
    // is allocated; the limits count what the decoder hands out.
    let a = match Archive::read_with_memory_limit(&mut src, &pw, SEVENZ_MEMORY_KB) {
        Ok(a) => a,
        Err(e) if sevenz_encrypted(&e) => return Report::skipped("7z", "archive.encrypted", "the header is encrypted; nothing taken out"),
        Err(sevenz_rust2::Error::MaxMemLimited { actaul_kb, .. }) => {
            return Report::skipped("7z", "archive.limit", format!("the header needs {actaul_kb} KiB, at most {SEVENZ_MEMORY_KB} KiB are allowed"))
        }
        Err(e) => return Report::failed("7z", "archive.broken", format!("not a readable 7z: {}", short(&e))),
    };
    let mut run = Run::new("7z", out, limits);
    // Encrypted content anywhere: the whole archive is refused, nothing is
    // taken out; the encrypted files are listed.
    let aes = |b: usize| a.blocks.get(b).is_some_and(|b| b.coders.iter().any(|c| c.encoder_method_id() == EncoderMethod::ID_AES256_SHA256));
    if (0..a.blocks.len()).any(aes) {
        let mut n = 0u64;
        for (i, f) in a.files.iter().enumerate() {
            if !f.is_directory() && a.stream_map.file_block_index.get(i).copied().flatten().is_some_and(aes) {
                n += 1;
                // Listed up to the header limit: the report stays bounded.
                if n <= limits.max_headers {
                    let e = run.entry(f.name(), None, EntryStatus::Encrypted);
                    run.push(e);
                }
            }
        }
        run.r.outcome = Outcome::Skipped;
        run.r.reason = Some("archive.encrypted".into());
        run.r.notes.push(format!("{n} of {} entries are encrypted; nothing taken out", a.files.len()));
        return run.r;
    }
    // After the encryption: an encrypted archive is that, however large.
    if a.files.len() as u64 > limits.max_headers {
        return Report::skipped("7z", "archive.limit", format!("{} entries, at most {} are read", a.files.len(), limits.max_headers));
    }
    let n = a.files.len();
    let mut seen = vec![false; n];
    let mut block_done = vec![false; a.blocks.len()];
    for i in 0..n {
        if run.stopped {
            break;
        }
        if seen[i] {
            continue;
        }
        match a.stream_map.file_block_index.get(i).copied().flatten() {
            Some(b) if b < block_done.len() && !block_done[b] => {
                block_done[b] = true;
                sevenz_block(&mut run, &a, b, &pw, &mut src, &mut seen);
            }
            _ => {
                seen[i] = true;
                let f = &a.files[i];
                if f.has_stream() {
                    // Data in no block it could be read from.
                    if run.o.header() {
                        let e = run.entry(f.name(), None, EntryStatus::Broken);
                        run.push(e);
                    } else {
                        run.limit("too many entries");
                    }
                } else {
                    // No data: a directory, an anti-item or an empty file.
                    sevenz_entry(&mut run, f, &mut std::io::empty(), true);
                }
            }
        }
    }
    run.finish()
}

/// Reads one block of a 7z, entry by entry; marks its entries as seen.
fn sevenz_block<R: Read + std::io::Seek>(run: &mut Run<'_>, a: &sevenz_rust2::Archive, b: usize, pw: &sevenz_rust2::Password, src: &mut R, seen: &mut [bool]) {
    // One thread: the child process may not start any.
    let dec = sevenz_rust2::BlockDecoder::new_with_memory_limit(1, SEVENZ_MEMORY_KB, b, a, pw, src);
    let first = a.stream_map.block_first_file_index.get(b).copied().unwrap_or(usize::MAX);
    let end = first.saturating_add(dec.entry_count()).min(a.files.len());
    if first >= end {
        return;
    }
    let last = (first..end).rev().find(|&i| a.files[i].has_stream());
    let mut next = first;
    let mut flow = Flow::Next;
    let res = dec.for_each_entries(&mut |file, data| {
        let i = next;
        next += 1;
        flow = sevenz_entry(run, file, data, Some(i) == last);
        Ok(flow == Flow::Next)
    });
    for s in &mut seen[first..end] {
        *s = true;
    }
    if run.stopped {
        return;
    }
    if let Err(e) = &res {
        if run.r.notes.len() < 20 {
            run.r.notes.push(format!("block {}: {}", b + 1, short(e)));
        }
        flow = Flow::Lost;
    }
    // Entries not reached: unreadable with the block, or without data after
    // the last one that had some.
    let status = match &res {
        Err(e) if next == first && sevenz_encrypted(e) => EntryStatus::Encrypted,
        Err(sevenz_rust2::Error::UnsupportedCompressionMethod(_) | sevenz_rust2::Error::Unsupported(_) | sevenz_rust2::Error::MaxMemLimited { .. }) if next == first => EntryStatus::Unsupported,
        _ => EntryStatus::Broken,
    };
    for f in &a.files[next..end] {
        if run.stopped {
            return;
        }
        if flow == Flow::Lost || f.has_stream() {
            if f.is_directory() || f.is_anti_item() {
                continue;
            }
            if !run.o.header() {
                run.limit("too many entries");
                return;
            }
            let modified = if f.has_last_modified_date { nt_time(f.last_modified_date()) } else { None };
            let e = run.entry(f.name(), modified, status);
            run.push(e);
        } else {
            sevenz_entry(run, f, &mut std::io::empty(), true);
        }
    }
}

/// Takes out one 7z entry; `last` when no entry after it in its block has data.
fn sevenz_entry(run: &mut Run<'_>, f: &sevenz_rust2::ArchiveEntry, data: &mut dyn Read, last: bool) -> Flow {
    if !run.o.header() {
        run.limit("too many entries");
        return Flow::Done;
    }
    if f.is_directory() || f.is_anti_item() {
        return if f.has_stream() { skip(run, data, last) } else { Flow::Next };
    }
    let modified = if f.has_last_modified_date { nt_time(f.last_modified_date()) } else { None };
    let status = if sevenz_link(f) {
        EntryStatus::NotAFile
    } else if f.size() > run.o.limits.max_entry {
        EntryStatus::TooLarge
    } else {
        EntryStatus::Ok
    };
    let e = run.entry(f.name(), modified, status);
    if status != EntryStatus::Ok {
        run.push(e);
        return skip(run, data, last);
    }
    if !run.write(e, data) {
        return Flow::Done;
    }
    match run.r.entries.last().map(|e| e.status) {
        Some(EntryStatus::Broken) => Flow::Lost,
        Some(EntryStatus::TooLarge) => skip(run, data, last),
        _ => Flow::Next,
    }
}

/// Reads past the rest of an entry not taken out (a solid block goes on
/// behind it), counting its bytes against the total; nothing to read when
/// it is the block's last entry with data.
fn skip(run: &mut Run<'_>, data: &mut dyn Read, last: bool) -> Flow {
    if last {
        return Flow::Done;
    }
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        match data.read(&mut buf) {
            Ok(0) => return Flow::Next,
            Ok(k) => {
                run.o.consume(k as u64);
                if run.o.written >= run.o.limits.max_total {
                    run.limit("too many bytes");
                    return Flow::Done;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => {
                if run.r.notes.len() < 20 {
                    run.r.notes.push(short(&e));
                }
                return Flow::Lost;
            }
        }
    }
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
        // unpacked like any ZIP when the caller says so
        let all = Limits { documents_as_archives: true, ..Limits::ARCHIVE };
        for (n, z) in [("docx2", &docx), ("odt2", &odt), ("jar2", &jar)] {
            let (r, d) = run(n, z, all);
            assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Ok, None), "{n}: {r:?}");
            let _ = std::fs::remove_dir_all(&d);
        }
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
        let lim = Limits { max_entries: 100, max_headers: 1000, max_total: 12 << 20, max_entry: 10 << 20, ..Limits::ARCHIVE };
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

    fn gz(data: &[u8]) -> Vec<u8> {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(data).unwrap();
        gz.finish().unwrap()
    }

    fn one_file_tar(mut h: tar::Header) -> Vec<u8> {
        h.set_path("a.txt").unwrap();
        h.set_size(2);
        h.set_mode(0o644);
        h.set_cksum();
        let mut b = tar::Builder::new(Vec::new());
        b.append(&h, &b"hi"[..]).unwrap();
        b.into_inner().unwrap()
    }

    #[test]
    fn tar_by_its_checksum_and_empty_tars() {
        // v7 (no magic) and GNU headers, plain and inside gzip
        for (name, h) in [("v7", tar::Header::new_old()), ("gnu", tar::Header::new_gnu())] {
            let t = one_file_tar(h);
            for (fmt, data) in [("tar", t.clone()), ("tar.gz", gz(&t))] {
                let (r, d) = run(&format!("{name}-{fmt}"), &data, Limits::ARCHIVE);
                assert_eq!((r.format.as_str(), r.outcome, r.files()), (fmt, Outcome::Ok, 1), "{name} {fmt}: {r:?}");
                let _ = std::fs::remove_dir_all(&d);
            }
        }
        // a pax header and a GNU long name start the archive
        let mut b = tar::Builder::new(Vec::new());
        let rec = b"13 comment=x\n";
        let mut x = tar::Header::new_ustar();
        x.set_entry_type(tar::EntryType::XHeader);
        x.set_path("PaxHeader/p.txt").unwrap();
        x.set_size(rec.len() as u64);
        x.set_cksum();
        b.append(&x, &rec[..]).unwrap();
        let mut h = tar::Header::new_ustar();
        h.set_size(2);
        h.set_cksum();
        b.append_data(&mut h, "p.txt", &b"hi"[..]).unwrap();
        let long = format!("{}/l.txt", "d".repeat(120));
        let mut h = tar::Header::new_gnu();
        h.set_size(2);
        h.set_cksum();
        b.append_data(&mut h, &long, &b"hi"[..]).unwrap();
        let t = b.into_inner().unwrap();
        let (r, d) = run("pax", &t, Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.files()), ("tar", 2), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_size(2);
        h.set_cksum();
        b.append_data(&mut h, &long, &b"hi"[..]).unwrap();
        let t = b.into_inner().unwrap();
        assert!(t[156] == b'L', "starts with a GNU LongLink");
        let (r, d) = run("longlink", &t, Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.files()), ("tar", 1), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // zeros only: an empty tar from 1 KiB to 1 MiB, with a note
        for n in [1024usize, 10240, 1 << 20] {
            for (fmt, data) in [("tar", vec![0u8; n]), ("tar.gz", gz(&vec![0u8; n]))] {
                let (r, d) = run(&format!("zeros{n}{fmt}"), &data, Limits::ARCHIVE);
                assert_eq!((r.format.as_str(), r.outcome, r.entries.len()), (fmt, Outcome::Empty, 0), "{n} {fmt}: {r:?}");
                assert!(r.notes.iter().any(|x| x == crate::ZERO_BLOCKS), "{r:?}");
                let _ = std::fs::remove_dir_all(&d);
            }
        }
        // a header with the signed sum of old writers: sniffed as tar, refused by the reader
        let mut h = tar::Header::new_old();
        h.as_old_mut().name[..5].copy_from_slice("\u{e4}.txt".as_bytes().get(..5).unwrap());
        h.set_size(0);
        h.set_cksum();
        let mut block = h.as_bytes().to_vec();
        let signed: i64 = block.iter().enumerate().map(|(i, &x)| if (148..156).contains(&i) { 32 } else { x as i8 as i64 }).sum();
        block[148..156].copy_from_slice(format!("{signed:06o}\0 ").as_bytes());
        assert!(crate::sniff::is_tar(&block));
        block.extend_from_slice(&[0u8; 1024]);
        let (r, d) = run("signed", &block, Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.reason.as_deref()), ("tar", Some("archive.broken")), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // zeros that are no tar: one block, an odd length, more than 1 MiB
        for n in [512usize, 1025, (1 << 20) + 512] {
            let (r, d) = run(&format!("zeros{n}"), &vec![0u8; n], Limits::ARCHIVE);
            assert_eq!(r.reason.as_deref(), Some("archive.unsupported"), "{n}");
            let _ = std::fs::remove_dir_all(&d);
        }
        // gzipped, more than 1 MiB of zeros is one file (here over its limit)
        let (r, d) = run("zerosgz", &gz(&vec![0u8; (1 << 20) + 512]), Limits { max_entry: 1 << 20, ..Limits::ARCHIVE });
        assert_eq!((r.format.as_str(), r.reason.as_deref()), ("gzip", Some("archive.limit")));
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
        let (r, d) = run("rar", b"Rar!\x1a\x07\x01\0", Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.reason.as_deref()), ("rar", Some("archive.unsupported")));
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

    use crate::testdata::{
        sevenz_aes_block, sevenz_blocks, sevenz_content_encrypted, sevenz_copy_block, sevenz_header_encrypted, sevenz_lzma2_block, sevenz_of, sevenz_unix_mode, sevenz_with_attributes,
    };

    fn out_files(d: &std::path::Path) -> Vec<String> {
        let mut files: Vec<_> = std::fs::read_dir(d.join("out")).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
        files.sort();
        files
    }

    #[test]
    fn sevenz_with_dirs_files_and_hostile_names() {
        let files: &[(&str, &[u8])] = &[
            ("docs/", b""),
            ("docs/a.pdf", b"%PDF-1.4 x"),
            ("docs/empty.txt", b""),
            ("../../etc/passwd", b"root"),
            ("/abs/b.txt", b"b"),
            ("C:\\win\\evil.txt", b"evil"),
            ("docs/A.pdf", b"%PDF-1.4 y"),
            ("noext", b"\x89PNG\r\n\x1a\nxx"),
        ];
        for solid in [false, true] {
            let (r, d) = run(&format!("7z-{solid}"), &sevenz_of(files, solid), Limits::ARCHIVE);
            assert_eq!((r.format.as_str(), r.outcome, r.reason.as_deref()), ("7z", Outcome::Ok, None), "{r:?}");
            let mut got: Vec<_> = r.entries.iter().map(|e| (e.path.as_str(), e.name.as_str(), e.media_type.as_str(), e.size, e.status)).collect();
            got.sort_by_key(|g| g.0);
            assert_eq!(
                got,
                [
                    ("../../etc/passwd", "_/_/etc/passwd", "application/octet-stream", 4, EntryStatus::Ok),
                    ("/abs/b.txt", "abs/b.txt", "text/plain", 1, EntryStatus::Ok),
                    ("C:\\win\\evil.txt", "win/evil.txt", "text/plain", 4, EntryStatus::Ok),
                    ("docs/A.pdf", "docs/A (2).pdf", "application/pdf", 10, EntryStatus::Ok),
                    ("docs/a.pdf", "docs/a.pdf", "application/pdf", 10, EntryStatus::Ok),
                    ("docs/empty.txt", "docs/empty.txt", "text/plain", 0, EntryStatus::Ok),
                    ("noext", "noext", "image/png", 10, EntryStatus::Ok),
                ],
                "solid {solid}"
            );
            assert_eq!(r.bytes, 10 + 4 + 1 + 4 + 10 + 10, "solid {solid}");
            // Each file under its running number, with what the archive holds.
            assert_eq!(out_files(&d), (1..=7).map(|i| format!("e-{i:06}")).collect::<Vec<_>>());
            for e in &r.entries {
                let want = files.iter().find(|(n, _)| *n == e.path).unwrap().1;
                assert_eq!(std::fs::read(d.join("out").join(e.file.as_ref().unwrap())).unwrap(), want, "{}", e.path);
            }
            assert!(!d.join("etc").exists() && !d.join("out").join("docs").exists() && !std::path::Path::new("/abs/b.txt").exists());
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    #[test]
    fn sevenz_empty_and_nested() {
        // Directories only: a valid archive without files.
        let (r, d) = run("7z-dirs", &sevenz_of(&[("a/", b""), ("a/b/", b"")], false), Limits::ARCHIVE);
        assert_eq!((r.outcome, r.entries.len()), (Outcome::Empty, 0), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // One empty file: taken out with no bytes.
        let (r, d) = run("7z-empty", &sevenz_of(&[("e.txt", b"")], false), Limits::ARCHIVE);
        assert_eq!((r.outcome, r.files(), r.entries[0].size), (Outcome::Ok, 1, 0), "{r:?}");
        assert_eq!(r.entries[0].sha256.as_deref(), Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"));
        let _ = std::fs::remove_dir_all(&d);
        // A ZIP in a 7z and a 7z in a ZIP are parts like any other, typed
        // for the next level (also a 7z without a telling name).
        let inner_zip = zip_of(&[("x.txt", b"x")]);
        let inner_7z = sevenz_of(&[("y.txt", b"y")], false);
        let (r, d) = run("7z-nested", &sevenz_of(&[("in.zip", &inner_zip), ("in.7z", &inner_7z), ("blob", &inner_7z)], true), Limits::ARCHIVE);
        let types: Vec<_> = r.entries.iter().map(|e| (e.name.as_str(), e.media_type.as_str())).collect();
        assert_eq!(types, [("in.zip", "application/zip"), ("in.7z", "application/x-7z-compressed"), ("blob", "application/x-7z-compressed")], "{r:?}");
        let inner = d.join("out").join(r.entries[1].file.as_ref().unwrap());
        let o2 = d.join("out2");
        std::fs::create_dir_all(&o2).unwrap();
        let r2 = extract(&inner, &o2, Limits::ARCHIVE);
        assert_eq!((r2.format.as_str(), r2.outcome, r2.entries[0].name.as_str()), ("7z", Outcome::Ok, "y.txt"), "{r2:?}");
        let _ = std::fs::remove_dir_all(&d);
        let (r, d) = run("zip-7z", &zip_of(&[("in.7z", &inner_7z)]), Limits::ARCHIVE);
        assert_eq!(r.entries[0].media_type, "application/x-7z-compressed", "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn sevenz_magic_is_checked() {
        // Whatever the name or media type said: content that is not a 7z
        // is a format not supported.
        let (r, d) = run("7z-pdf", b"%PDF-1.4 not a 7z", Limits::ARCHIVE);
        assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Skipped, Some("archive.unsupported")), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        let mut z = sevenz_of(&[("a.txt", b"a")], false);
        z[5] ^= 0xff;
        let (r, d) = run("7z-magic", &z, Limits::ARCHIVE);
        assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Skipped, Some("archive.unsupported")), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // The magic, then nothing readable: broken.
        let (r, d) = run("7z-cut", b"7z\xbc\xaf\x27\x1c\0\x04", Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.outcome, r.reason.as_deref()), ("7z", Outcome::Failed, Some("archive.broken")), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn encrypted_sevenz_is_refused_whole() {
        let (r, d) = run("7z-enc", &sevenz_content_encrypted(), Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.outcome, r.reason.as_deref()), ("7z", Outcome::Skipped, Some("archive.encrypted")), "{r:?}");
        assert_eq!(r.entries.iter().map(|e| (e.name.as_str(), e.status)).collect::<Vec<_>>(), [("secret.txt", EntryStatus::Encrypted)]);
        assert_eq!((r.files(), r.bytes), (0, 0));
        assert!(out_files(&d).is_empty());
        let _ = std::fs::remove_dir_all(&d);
        let (r, d) = run("7z-henc", &sevenz_header_encrypted(), Limits::ARCHIVE);
        assert_eq!((r.format.as_str(), r.outcome, r.reason.as_deref()), ("7z", Outcome::Skipped, Some("archive.encrypted")), "{r:?}");
        assert!(r.entries.is_empty() && out_files(&d).is_empty());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn encrypted_blocks_refuse_the_whole_sevenz() {
        // A stored block in clear and an encrypted one: nothing is taken
        // out, not even the clear file; only the encrypted one is listed.
        for with_lzma2 in [false, true] {
            let z = sevenz_blocks(&[sevenz_copy_block(b"clear\n"), sevenz_aes_block(with_lzma2)], &["klar.txt", "secret.txt"]);
            let (r, d) = run(&format!("7z-mixed-{with_lzma2}"), &z, Limits::ARCHIVE);
            assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Skipped, Some("archive.encrypted")), "{r:?}");
            assert_eq!(r.entries.iter().map(|e| (e.name.as_str(), e.status)).collect::<Vec<_>>(), [("secret.txt", EntryStatus::Encrypted)]);
            assert!(out_files(&d).is_empty() && r.bytes == 0);
            let _ = std::fs::remove_dir_all(&d);
        }
        // The fixture without the encrypted block is read: its stored file is there.
        let (r, d) = run("7z-copy", &sevenz_blocks(&[sevenz_copy_block(b"clear\n")], &["klar.txt"]), Limits::ARCHIVE);
        assert_eq!((r.outcome, r.files(), r.bytes), (Outcome::Ok, 1, 6), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // Encrypted before too many entries: the reason is the encryption.
        let (r, d) = run("7z-enc-many", &sevenz_content_encrypted(), Limits { max_headers: 0, ..Limits::ARCHIVE });
        assert_eq!(r.reason.as_deref(), Some("archive.encrypted"), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn sevenz_dictionaries_up_to_256_mib_are_read() {
        // A valid LZMA2 block (one uncompressed chunk) with a 1 MiB dictionary.
        let (r, d) = run("7z-dict", &sevenz_blocks(&[sevenz_lzma2_block(20, b"hello", 5)], &["a.txt"]), Limits::ARCHIVE);
        assert_eq!((r.outcome, r.bytes), (Outcome::Ok, 5), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // 256 MiB declared and used (the block declares more data than
        // that): the decoder is built and reads; the stream is then short.
        let (r, d) = run("7z-dict256", &sevenz_blocks(&[sevenz_lzma2_block(28, b"hello", 300 << 20)], &["a.txt"]), Limits::ARCHIVE);
        assert_ne!(r.entries[0].status, EntryStatus::Unsupported, "{r:?}");
        assert!(!r.notes.iter().any(|n| n.contains("MaxMemLimited")), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // 512 MiB: more than a decoder may take.
        let (r, d) = run("7z-dict512", &sevenz_blocks(&[sevenz_lzma2_block(29, b"hello", 600 << 20)], &["a.txt"]), Limits::ARCHIVE);
        assert_eq!((r.outcome, r.entries[0].status), (Outcome::Partial, EntryStatus::Unsupported), "{r:?}");
        assert!(r.notes.iter().any(|n| n.contains("MaxMemLimited")), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn sevenz_links_are_listed_and_counted() {
        let link = sevenz_unix_mode(0o120777);
        for solid in [false, true] {
            let z = sevenz_with_attributes(&[("a.txt", b"a", 0), ("l", b"/etc/passwd", link), ("w", b"reparse", 0x400 | 0x20), ("b.txt", b"b", sevenz_unix_mode(0o100644))], solid);
            let (r, d) = run(&format!("7z-link-{solid}"), &z, Limits::ARCHIVE);
            assert_eq!(r.outcome, Outcome::Ok, "{r:?}");
            let got: Vec<_> = r.entries.iter().map(|e| (e.name.as_str(), e.status)).collect();
            assert_eq!(got, [("a.txt", EntryStatus::Ok), ("l", EntryStatus::NotAFile), ("w", EntryStatus::Ok), ("b.txt", EntryStatus::Ok)], "solid {solid}");
            assert_eq!(out_files(&d).len(), 3);
            let _ = std::fs::remove_dir_all(&d);
        }
        // In a solid block a link's bytes are read past and count.
        let zeros = vec![0u8; 2 << 20];
        let z = sevenz_with_attributes(&[("l", &zeros, link), ("b.txt", b"b", 0)], true);
        let (r, d) = run("7z-linkbomb", &z, Limits { max_total: 1 << 20, ..Limits::ARCHIVE });
        assert_eq!((r.reason.as_deref(), r.files()), (Some("archive.limit"), 0), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn sevenz_bombs_hit_the_limits() {
        // 2 MiB of zeros pack to a few hundred bytes.
        let zeros = vec![0u8; 2 << 20];
        for solid in [false, true] {
            // All together over the total: stopped while decoding.
            let z = sevenz_of(&[("a.bin", &zeros), ("b.bin", &zeros), ("c.bin", &zeros)], solid);
            assert!(z.len() < 20_000, "{}", z.len());
            let lim = Limits { max_entries: 100, max_headers: 1000, max_total: 3 << 20, max_entry: 3 << 20, ..Limits::ARCHIVE };
            let (r, d) = run(&format!("7z-bomb-{solid}"), &z, lim);
            assert_eq!((r.outcome, r.reason.as_deref()), (Outcome::Skipped, Some("archive.limit")), "{r:?}");
            assert_eq!((r.files(), r.bytes), (1, 2 << 20));
            assert_eq!(out_files(&d).len(), 1);
            let _ = std::fs::remove_dir_all(&d);
            // One entry over the entry limit is listed, not taken; the rest goes on.
            let z = sevenz_of(&[("big.bin", &zeros), ("small.txt", b"ok")], solid);
            let (r, d) = run(&format!("7z-big-{solid}"), &z, Limits { max_entry: 1 << 20, ..Limits::ARCHIVE });
            assert_eq!(r.outcome, Outcome::Partial, "{r:?}");
            assert_eq!(r.entries.iter().map(|e| (e.name.as_str(), e.status)).collect::<Vec<_>>(), [("big.bin", EntryStatus::TooLarge), ("small.txt", EntryStatus::Ok)]);
            assert_eq!(std::fs::read(d.join("out/e-000001")).unwrap(), b"ok");
            let _ = std::fs::remove_dir_all(&d);
            // Too many files, too many entries.
            let many: Vec<(String, Vec<u8>)> = (0..30).map(|i| (format!("f{i}.txt"), vec![b'x'])).collect();
            let refs: Vec<(&str, &[u8])> = many.iter().map(|(n, d)| (n.as_str(), d.as_slice())).collect();
            let z = sevenz_of(&refs, solid);
            let (r, d) = run(&format!("7z-many-{solid}"), &z, Limits { max_entries: 10, ..Limits::ARCHIVE });
            assert_eq!((r.reason.as_deref(), r.files()), (Some("archive.limit"), 10), "{r:?}");
            let _ = std::fs::remove_dir_all(&d);
            let (r, d) = run(&format!("7z-headers-{solid}"), &z, Limits { max_headers: 20, ..Limits::ARCHIVE });
            assert_eq!((r.reason.as_deref(), r.files()), (Some("archive.limit"), 0), "{r:?}");
            let _ = std::fs::remove_dir_all(&d);
        }
        // In a solid block an entry too large is still decoded to reach the
        // ones behind it: those bytes count, a bomb ends at the total.
        let z = sevenz_of(&[("big.bin", &zeros), ("small.txt", b"ok")], true);
        let (r, d) = run("7z-skipbomb", &z, Limits { max_entry: 1 << 20, max_total: 3 << 19, ..Limits::ARCHIVE });
        assert_eq!((r.outcome, r.reason.as_deref(), r.files()), (Outcome::Skipped, Some("archive.limit"), 0), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn broken_sevenz_is_a_report() {
        // The first block damaged (the size in its LZMA2 chunk header): its
        // entry is broken, the next block is read; the archive is partial.
        let mut z = sevenz_of(&[("a.txt", b"hello hello hello"), ("b.txt", b"more data here")], false);
        z[34] ^= 0x0f;
        let (r, d) = run("7z-lost", &z, Limits::ARCHIVE);
        assert_eq!(r.outcome, Outcome::Partial, "{r:?}");
        assert_eq!(r.entries.iter().map(|e| (e.name.as_str(), e.status)).collect::<Vec<_>>(), [("a.txt", EntryStatus::Broken), ("b.txt", EntryStatus::Ok)]);
        let _ = std::fs::remove_dir_all(&d);
        // In a solid block, what follows a broken entry is broken too.
        let mut z = sevenz_of(&[("a.txt", b"hello hello hello"), ("b.txt", b"more data here")], true);
        z[34] ^= 0x0f;
        let (r, d) = run("7z-lost-solid", &z, Limits::ARCHIVE);
        assert_eq!((r.outcome, r.entries.len()), (Outcome::Partial, 2), "{r:?}");
        let at = r.entries.iter().position(|e| e.status == EntryStatus::Broken).unwrap();
        assert!(r.entries[at..].iter().all(|e| e.status == EntryStatus::Broken), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
        // Corrupted bytes in every place: a report, never a panic.
        for solid in [false, true] {
            let z = sevenz_of(&[("a.txt", b"hello hello hello"), ("d/", b""), ("d/c.txt", b"more"), ("e", b"")], solid);
            for i in (8..z.len()).step_by(3) {
                let mut m = z.clone();
                m[i] ^= 0x5a;
                let (r, d) = run(&format!("7zf{solid}{i}"), &m, Limits::ARCHIVE);
                assert!(r.files() <= 3, "{r:?}");
                let _ = std::fs::remove_dir_all(&d);
            }
        }
    }

    #[test]
    fn unix_times() {
        assert_eq!(unix_time(0).as_deref(), Some("1970-01-01T00:00:00"));
        assert_eq!(unix_time(951_782_400).as_deref(), Some("2000-02-29T00:00:00"));
        assert_eq!(unix_time(u64::MAX), None);
    }
}
