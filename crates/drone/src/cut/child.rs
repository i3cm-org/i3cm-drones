//! The cutting child: one original read with limits in a process of its own.
//!
//! The drone starts itself again as `i3cm-drone --extract mail-cut IN OUT
//! CPU_S MEMORY FILE RECEIVED_AT` with limits on CPU time, address space,
//! the size of each file it writes, open files and processes. The child reads the original with the
//! built-in reader, writes every part decoded, every nested mail raw and every
//! text to `OUT/e-NNNNNN` (one file after the other) and prints one report as
//! JSON: the descriptors of what it wrote. The parent checks the report and
//! only uploads; it bounds the sum of all files itself (the file size limit
//! holds per file) and refuses files the report does not name. A child that dies (a signal, memory, time) is a crash the
//! drone reports itself; the drone goes on.

use super::reader::{Header, Item, Limits, MailReader, ReadError, Texts, Warning};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{Read as _, Write as _};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// The kind after `--extract` that runs [`child_main`].
pub const KIND: &str = "mail-cut";

/// Texts up to this size go inline; larger ones as a ticket.
pub const TEXT_INLINE: u64 = 64 << 10;
/// Longest text sent; a longer one is cut at a character boundary.
pub const TEXT_MAX: usize = 16 << 20;
/// Time of one reading, CPU and wall clock alike.
pub const TIME: Duration = Duration::from_secs(600);

/// Warnings of the reader the module makes itself (with `md`): not sent.
const MODULE_WARNINGS: &[&str] = &["mail.cid_unresolved", "mail.html_not_rendered"];
/// Warnings taken from one reading at most.
const MAX_WARNINGS: usize = 1000;

/// A file the child wrote.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FileRef {
    pub file: String,
    pub size: u64,
    pub sha256: String,
}

/// The texts of one mail as files.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TextFiles {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub txt: Option<FileRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub html: Option<FileRef>,
}

impl TextFiles {
    /// Bytes of the texts that go as tickets.
    pub fn ticket_bytes(&self) -> u64 {
        [&self.txt, &self.html].into_iter().flatten().filter(|f| f.size > TEXT_INLINE).map(|f| f.size).sum()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Part,
    Nested,
}

/// One part or nested mail as written.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Desc {
    pub kind: Kind,
    pub path: String,
    pub filename: String,
    #[serde(flatten)]
    pub file: FileRef,
    /// Parts only (a nested mail is `message/rfc822`).
    #[serde(default)]
    pub media_type: String,
    #[serde(default)]
    pub inline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_id: Option<String>,
    /// Nested mails only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<Header>,
    #[serde(default)]
    pub texts: TextFiles,
}

/// The child's report.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Report {
    /// Set when the mail could not be cut (`mail.*`), or the child could not
    /// write (`cut.write`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Warning>,
    #[serde(default)]
    pub revision: String,
    #[serde(default)]
    pub header: Header,
    #[serde(default)]
    pub texts: TextFiles,
    #[serde(default)]
    pub entries: Vec<Desc>,
    #[serde(default)]
    pub warnings: Vec<Warning>,
}

/// Writes the entries of one reading under running numbers.
struct Writer<'a> {
    out: &'a Path,
    next: u32,
    total: u64,
    max_total: u64,
    warnings: Vec<Warning>,
}

impl Writer<'_> {
    fn file(&mut self, bytes: &[u8]) -> Result<FileRef, String> {
        self.total += bytes.len() as u64;
        if self.total > self.max_total {
            return Err(format!("mail.too_many_parts: the entries exceed {} MiB in all", self.max_total >> 20));
        }
        self.next += 1;
        let name = format!("e-{:06}", self.next);
        let mut f = std::fs::OpenOptions::new().write(true).create_new(true).open(self.out.join(&name)).map_err(|e| format!("cut.write: {name}: {e}"))?;
        f.write_all(bytes).map_err(|e| format!("cut.write: {name}: {e}"))?;
        Ok(FileRef { file: name, size: bytes.len() as u64, sha256: hex(&Sha256::digest(bytes)) })
    }

    /// A text, cut at a character boundary at [`TEXT_MAX`] with a warning.
    fn text(&mut self, t: Option<&str>, whose: &str, which: &str, path: Option<&str>) -> Result<Option<FileRef>, String> {
        let Some(t) = t else { return Ok(None) };
        let t = if t.len() > TEXT_MAX {
            let mut end = TEXT_MAX;
            while !t.is_char_boundary(end) {
                end -= 1;
            }
            let mut w = Warning::new("cut.text_truncated", format!("{which} of {whose} cut from {} to {end} bytes", t.len()));
            w.path = path.map(String::from);
            self.warnings.push(w);
            &t[..end]
        } else {
            t
        };
        self.file(t.as_bytes()).map(Some)
    }

    fn texts(&mut self, t: &Texts, whose: &str, path: Option<&str>) -> Result<TextFiles, String> {
        Ok(TextFiles { txt: self.text(t.txt.as_deref(), whose, "txt", path)?, html: self.text(t.html.as_deref(), whose, "html", path)? })
    }
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// The error of a writer message `id: detail`.
fn split_error(m: &str) -> Warning {
    match m.split_once(": ") {
        Some((id, d)) if id.starts_with("mail.") || id.starts_with("cut.") => Warning::new(id, d),
        _ => Warning::new("cut.write", m),
    }
}

/// Gives every nested mail of `entries` its headers and texts, written as
/// files; a nested mail the reader named no headers for is an error.
fn nested_into(w: &mut Writer, nested: &[super::reader::NestedMail], entries: &mut [Desc]) -> Result<(), String> {
    let by_path: std::collections::HashMap<&str, &super::reader::NestedMail> = nested.iter().map(|n| (n.path.as_str(), n)).collect();
    for e in entries.iter_mut().filter(|e| e.kind == Kind::Nested) {
        let n = by_path.get(e.path.as_str()).ok_or_else(|| format!("mail.read_inconsistent: no headers for the nested mail {}", e.path))?;
        e.texts = w.texts(&n.texts, &format!("the nested mail {}", n.path), Some(&n.path))?;
        e.header = Some(n.header.clone().normalized());
    }
    Ok(())
}

/// Reads `input` with `reader` and writes its entries to `out`; the report.
/// Used by the child, and in process by the unit tests.
pub fn read_into(reader: &dyn MailReader, input: &Path, out: &Path, received_at: Option<&str>, limits: &Limits) -> Report {
    let mut report = Report { revision: reader.revision(), ..Report::default() };
    let raw = match std::fs::read(input) {
        Ok(r) => r,
        Err(e) => {
            report.error = Some(Warning::new("cut.write", format!("original: {e}")));
            return report;
        }
    };
    let max_total = max_output(raw.len() as u64, limits.max_level);
    let mut w = Writer { out, next: 0, total: 0, max_total, warnings: Vec::new() };
    let mut entries = Vec::new();
    let mut failed: Option<String> = None;
    let (mut parts, mut nested) = (0usize, 0usize);
    let r = reader.read(&raw, received_at, limits, &mut |item| {
        let r = (|| -> Result<Desc, String> {
            match item {
                Item::Part(p) => {
                    parts += 1;
                    if parts > limits.max_parts {
                        return Err(format!("mail.too_many_parts: more than {} parts", limits.max_parts));
                    }
                    let file = w.file(p.data)?;
                    Ok(Desc { kind: Kind::Part, path: p.path.into(), filename: p.filename.into(), file, media_type: p.media_type.into(), inline: p.inline, content_id: p.content_id.map(String::from), header: None, texts: TextFiles::default() })
                }
                Item::Nested(n) => {
                    nested += 1;
                    if nested > limits.max_nested {
                        return Err(format!("mail.too_many_parts: more than {} nested mails", limits.max_nested));
                    }
                    let file = w.file(n.raw)?;
                    // Headers and texts follow once the whole mail is read.
                    Ok(Desc { kind: Kind::Nested, path: n.path.into(), filename: n.filename.into(), file, media_type: "message/rfc822".into(), inline: false, content_id: None, header: Some(Header::default()), texts: TextFiles::default() })
                }
            }
        })();
        match r {
            Ok(d) => {
                entries.push(d);
                Ok(())
            }
            Err(m) => {
                failed = Some(m.clone());
                Err(m)
            }
        }
    });
    match r {
        Ok(top) => match w.texts(&top.texts, "the mail", None).and_then(|t| nested_into(&mut w, &top.nested, &mut entries).map(|()| t)) {
            Ok(texts) => {
                report.header = top.header.normalized();
                report.texts = texts;
                report.entries = entries;
                let mut warnings: Vec<Warning> = top.warnings.into_iter().filter(|x| !MODULE_WARNINGS.contains(&x.error_id.as_str())).collect();
                warnings.append(&mut w.warnings);
                if warnings.len() > MAX_WARNINGS {
                    let more = warnings.len() - MAX_WARNINGS;
                    warnings.truncate(MAX_WARNINGS);
                    warnings.push(Warning::new("cut.more_warnings", format!("{more} more warnings")));
                }
                report.warnings = warnings;
            }
            Err(m) => report.error = Some(split_error(&m)),
        },
        Err(ReadError::Mail(e)) => report.error = Some(e),
        Err(ReadError::Stopped) => report.error = Some(split_error(&failed.unwrap_or_else(|| "cut.write: the reader stopped".into()))),
    }
    report
}

/// What became of a reading in the child.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    Read(Box<Report>),
    /// The mail cannot be cut: `failed` with this id.
    Mail(Warning),
    /// The child died (a signal, memory, time): `retry` with `cut.crashed`.
    Crashed(String),
    /// The child did not start, or could not write: the machine's trouble.
    Infra(String),
}

/// The most the child may write for an original of `size` bytes, all files
/// together: every entry is at most as large as the original, and nested
/// mails repeat what they hold once per level.
pub fn max_output(size: u64, max_level: usize) -> u64 {
    size.saturating_mul(max_level as u64 + 1).saturating_add(64 << 20)
}

/// The size limit of each file the child writes: the original, or the
/// longest text, whichever is larger.
pub fn file_limit(size: u64) -> u64 {
    size.max(TEXT_MAX as u64).saturating_add(1 << 20)
}

/// Memory of the child for an original of `size` bytes: `mail-read` holds
/// the message, the decoded bytes of transfer-encoded nested mails and the
/// part being handed out, all at once.
pub fn memory_for(size: u64) -> u64 {
    size.saturating_mul(3).saturating_add(256 << 20)
}

/// Reads `input` in a child with limits; the files go to `out`.
pub fn run(input: &Path, out: &Path, received_at: Option<&str>, size: u64) -> Outcome {
    let args: Vec<std::ffi::OsString> = vec![KIND.into(), input.into(), out.into(), TIME.as_secs().to_string().into(), memory_for(size).to_string().into(), file_limit(size).to_string().into(), received_at.unwrap_or("-").into()];
    match spawn(args) {
        Ok((ended, stdout, stderr)) => judge(&ended, &stdout, &stderr, out, size),
        Err(m) => Outcome::Infra(m),
    }
}

/// Starts the drone's own executable as `--extract ARGS…` and waits for it,
/// at most [`TIME`]; how it ended, its first 256 MiB of stdout and its
/// stderr (shortened).
fn spawn(args: Vec<std::ffi::OsString>) -> Result<(Ended, String, String), String> {
    let exe = std::env::current_exe().map_err(|e| format!("own executable not found: {e}"))?;
    let mut c = Command::new(exe)
        .arg(crate::container::EXTRACT_ARG)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .env(crate::container::PARENT_ENV, std::process::id().to_string())
        .spawn()
        .map_err(|e| format!("the cutting child did not start: {e}"))?;
    let mut so = c.stdout.take();
    let mut se = c.stderr.take();
    let out_t = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(o) = so.as_mut() {
            let _ = o.take(256 << 20).read_to_string(&mut s);
        }
        s
    });
    let err_t = std::thread::spawn(move || {
        let mut s = Vec::new();
        if let Some(e) = se.as_mut() {
            let _ = e.take(1 << 20).read_to_end(&mut s);
        }
        String::from_utf8_lossy(&s).chars().take(500).collect::<String>()
    });
    let wall = Instant::now() + TIME;
    let mut timed_out = false;
    let status = loop {
        match c.try_wait() {
            Ok(Some(s)) => break Some(s),
            Ok(None) if Instant::now() >= wall => {
                let _ = c.kill();
                timed_out = true;
                break c.wait().ok();
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(50)),
            Err(_) => break None,
        }
    };
    let stdout = out_t.join().unwrap_or_default();
    let stderr = err_t.join().unwrap_or_default();
    let signal = {
        use std::os::unix::process::ExitStatusExt;
        status.and_then(|s| s.signal())
    };
    Ok((Ended { timed_out, success: status.is_some_and(|s| s.success()), code: status.and_then(|s| s.code()), signal, awaited: status.is_some() }, stdout, stderr))
}

/// How the child ended.
#[derive(Debug, Clone, Copy, Default)]
pub struct Ended {
    pub timed_out: bool,
    pub success: bool,
    pub code: Option<i32>,
    pub signal: Option<i32>,
    pub awaited: bool,
}

/// The outcome of a child from how it ended and what it printed.
pub fn judge(e: &Ended, stdout: &str, stderr: &str, out: &Path, size: u64) -> Outcome {
    if let Some(o) = ended_short(e, stderr) {
        return o;
    }
    let Ok(r) = serde_json::from_str::<Report>(stdout.lines().next().unwrap_or("")) else {
        return Outcome::Crashed("no usable report from the cutting child".into());
    };
    of_report(r, out, size)
}

/// A child that did not end well: a crash, or one that did not start.
fn ended_short(e: &Ended, stderr: &str) -> Option<Outcome> {
    let detail = if stderr.trim().is_empty() { String::new() } else { format!(": {}", stderr.trim()) };
    if e.timed_out {
        return Some(Outcome::Crashed(format!("timeout: the reading took more than {} minutes", TIME.as_secs() / 60)));
    }
    if e.success {
        return None;
    }
    Some(match (e.signal, e.code) {
        (Some(24), _) => Outcome::Crashed(format!("timeout: the reading ran out of {} s of CPU time", TIME.as_secs())),
        // SIGTERM or SIGINT with the drone's own stop: its group was
        // stopped, not the mail's fault; without it a crash as any other.
        (Some(sig @ (2 | 15)), _) if crate::held::stopped_with_the_drone(Some(sig)) => Outcome::Infra(format!("the cutting child was stopped by signal {sig}")),
        (Some(sig), _) => Outcome::Crashed(format!("the cutting child ended on signal {sig} (out of memory or a parser fault){detail}")),
        // 2: usage or limits not set; 3: the drone was gone before the limits held.
        (None, Some(2 | 3)) => Outcome::Infra(format!("the cutting child did not start{detail}")),
        (None, Some(c)) => Outcome::Crashed(format!("the cutting child ended with code {c}{detail}")),
        (None, None) if !e.awaited => Outcome::Crashed("the cutting child could not be awaited".into()),
        (None, None) => Outcome::Crashed(format!("the cutting child ended{detail}")),
    })
}

/// The kind after `--extract` that runs [`recheck_main`].
pub const RECHECK_KIND: &str = "mail-recheck";

/// What became of a re-reading in the child.
#[derive(Debug, PartialEq)]
pub enum Reread {
    /// The values of the mail as `recheckJob` names them.
    Stored(serde_json::Value),
    /// The original cannot be read: `failed` with this id.
    Mail(Warning),
    /// The child died (a signal, memory, time): `retry`.
    Crashed(String),
    /// The child did not start: the machine's trouble.
    Infra(String),
}

/// Reads `input` in a child with limits for a re-check; nothing is written.
pub fn reread(input: &Path, size: u64, limits: super::reader::StoredLimits) -> Reread {
    let args: Vec<std::ffi::OsString> = vec![RECHECK_KIND.into(), input.into(), TIME.as_secs().to_string().into(), memory_for(size).to_string().into(), limits.as_str().into()];
    match spawn(args) {
        Ok((ended, stdout, stderr)) => judge_reread(&ended, &stdout, &stderr),
        Err(m) => Reread::Infra(m),
    }
}

pub fn judge_reread(e: &Ended, stdout: &str, stderr: &str) -> Reread {
    match ended_short(e, stderr) {
        Some(Outcome::Infra(m)) => Reread::Infra(m),
        Some(Outcome::Crashed(m)) => Reread::Crashed(m),
        Some(o) => Reread::Crashed(format!("{o:?}")),
        None => match serde_json::from_str::<serde_json::Value>(stdout.lines().next().unwrap_or("")) {
            Ok(v) => of_reread(v),
            Err(_) => Reread::Crashed("no usable answer from the re-reading child".into()),
        },
    }
}

/// The child's answer: `{"stored": {…}}` or `{"error": {errorId, detail}}`.
pub fn of_reread(v: serde_json::Value) -> Reread {
    if let Some(e) = v.get("error") {
        let Ok(w) = serde_json::from_value::<Warning>(e.clone()) else { return Reread::Crashed("the re-reading child's error is not usable".into()) };
        if !plain_id(&w.error_id) {
            return Reread::Crashed("the re-reading child's error id is not usable".into());
        }
        let detail: String = w.detail.chars().take(2000).collect();
        return match w.error_id.as_str() {
            "cut.write" => Reread::Infra(format!("the re-reading child could not read the original: {detail}")),
            id if id.starts_with("mail.") => Reread::Mail(Warning::new(id, detail)),
            id => Reread::Crashed(format!("{id}: {detail}")),
        };
    }
    match v.get("stored") {
        Some(s) if s.is_object() => Reread::Stored(s.clone()),
        _ => Reread::Crashed("the re-reading child gave no values".into()),
    }
}

/// The re-reading itself (in the child, or in process in the tests).
pub fn reread_in(reader: &dyn MailReader, input: &Path, limits: super::reader::StoredLimits) -> serde_json::Value {
    let raw = match std::fs::read(input) {
        Ok(r) => r,
        Err(e) => return serde_json::json!({"error": Warning::new("cut.write", format!("original: {e}"))}),
    };
    match reader.stored(&raw, limits) {
        Ok(s) => serde_json::json!({"stored": s}),
        Err(ReadError::Mail(w)) => serde_json::json!({"error": w}),
        Err(ReadError::Stopped) => serde_json::json!({"error": Warning::new("cut.stopped", "the reading stopped")}),
    }
}

/// `i3cm-drone --extract mail-recheck IN CPU_S MEMORY LIMITS`: the
/// re-reading child (`LIMITS`: `module` or `cut`). Sets its limits (it writes no files), reads with the built-in
/// reader and prints the values.
pub fn recheck_main(args: &[String]) -> ! {
    let fail = |m: &str| -> ! {
        eprintln!("i3cm-drone --extract mail-recheck: {m}");
        std::process::exit(2)
    };
    let [input, cpu, memory, limits] = args else { fail("usage: --extract mail-recheck IN CPU_S MEMORY module|cut") };
    let Some(limits) = super::reader::StoredLimits::parse(limits) else { fail("limits: module or cut") };
    let num = |s: &str, what: &str| -> u64 { s.parse().unwrap_or_else(|_| fail(what)) };
    let (cpu, memory) = (num(cpu, "CPU seconds"), num(memory, "memory bytes"));
    let Some(reader) = super::reader::built_in() else { fail("this build carries no mail reader") };
    if let Err(e) = crate::container::restrict_self(cpu, memory, 1 << 20) {
        fail(&format!("limits not set: {e}"));
    }
    let v = reread_in(reader, Path::new(input), limits);
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{v}");
    let _ = o.flush();
    std::process::exit(0)
}

/// The outcome of a report, checked against the output directory and the
/// size of the original.
pub fn of_report(r: Report, out: &Path, size: u64) -> Outcome {
    if let Some(e) = &r.error {
        if !plain_id(&e.error_id) {
            return Outcome::Crashed("the cutting child's report is not usable: error id".into());
        }
        let detail: String = e.detail.chars().take(2000).collect();
        return match e.error_id.as_str() {
            "cut.write" => Outcome::Infra(format!("the cutting child could not write: {detail}")),
            id if id.starts_with("mail.") => Outcome::Mail(Warning::new(id, detail)),
            id => Outcome::Crashed(format!("{id}: {detail}")),
        };
    }
    match sane(&r, out, size) {
        Ok(()) => Outcome::Read(Box::new(r)),
        Err(why) => Outcome::Crashed(format!("the cutting child's report is not usable: {why}")),
    }
}

fn plain_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_')
}

/// A MIME path: numbers joined by dots.
pub fn plain_path(p: &str) -> bool {
    !p.is_empty() && p.len() <= 200 && p.split('.').all(|s| !s.is_empty() && s.len() <= 9 && s.bytes().all(|b| b.is_ascii_digit()))
}

/// One file of a report: `e-NNNNNN`, a plain file of the size named, once.
fn check_file(f: &FileRef, out: &Path, files: &mut std::collections::HashSet<String>) -> Result<(), String> {
    let ok = f.file.len() == 8 && f.file.starts_with("e-") && f.file[2..].bytes().all(|b| b.is_ascii_digit());
    let meta = std::fs::symlink_metadata(out.join(&f.file)).ok().filter(|_| ok);
    let plain = meta.as_ref().is_some_and(|m| m.file_type().is_file() && m.len() == f.size);
    if !ok || !plain || !files.insert(f.file.clone()) {
        return Err(format!("file {:?}", f.file.chars().take(40).collect::<String>()));
    }
    if f.sha256.len() != 64 || !f.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("sha256".into());
    }
    Ok(())
}

/// The texts of a report: no longer than [`TEXT_MAX`], UTF-8 where inline.
fn check_texts(t: &TextFiles, out: &Path, files: &mut std::collections::HashSet<String>) -> Result<(), String> {
    for f in [&t.txt, &t.html].into_iter().flatten() {
        check_file(f, out, files)?;
        if f.size > TEXT_MAX as u64 {
            return Err("text length".into());
        }
        if f.size <= TEXT_INLINE && std::fs::read(out.join(&f.file)).ok().and_then(|b| String::from_utf8(b).ok()).is_none() {
            return Err("text not UTF-8".into());
        }
    }
    Ok(())
}

/// The child's report is checked before anything in it is used: files only as
/// `e-NNNNNN`, plain and of the size named, each once; paths, names, media
/// types and counts within bounds; texts no longer than [`TEXT_MAX`] and
/// UTF-8 where they go inline; all files together no larger than
/// [`max_output`] of the original's `size`, and no file in `out` the report
/// does not name.
///
/// These checks protect the drone's resources (disk, memory, uploads), not
/// confidentiality: the child runs under the drone's own user, held by
/// resource limits only.
pub fn sane(r: &Report, out: &Path, size: u64) -> Result<(), String> {
    let mut files = std::collections::HashSet::new();
    if r.revision.is_empty() || r.revision.len() > 128 || !r.revision.bytes().all(|b| b.is_ascii_graphic()) {
        return Err("revision".into());
    }
    check_texts(&r.texts, out, &mut files)?;
    let (mut parts, mut nested) = (0, 0);
    let mut paths = std::collections::HashSet::new();
    for e in &r.entries {
        match e.kind {
            Kind::Part => parts += 1,
            Kind::Nested => nested += 1,
        }
        if !plain_path(&e.path) || !paths.insert(e.path.as_str()) {
            return Err(format!("path {:?}", e.path.chars().take(40).collect::<String>()));
        }
        if e.filename.trim().is_empty() || e.filename.len() > 1024 {
            return Err("file name".into());
        }
        let mt_ok = e.media_type.len() <= 255 && e.media_type.contains('/') && e.media_type.bytes().all(|b| b.is_ascii_graphic());
        if e.kind == Kind::Part && !mt_ok {
            return Err(format!("media type {:?}", e.media_type.chars().take(80).collect::<String>()));
        }
        if e.content_id.as_deref().is_some_and(|c| c.len() > 998) {
            return Err("content id".into());
        }
        if (e.kind == Kind::Nested) != e.header.is_some() {
            return Err("headers".into());
        }
        check_file(&e.file, out, &mut files)?;
        check_texts(&e.texts, out, &mut files)?;
    }
    if parts > super::reader::MAX_PARTS || nested > super::reader::MAX_NESTED || r.warnings.len() > MAX_WARNINGS + 1 {
        return Err("counts".into());
    }
    if r.warnings.iter().any(|w| !plain_id(&w.error_id) || w.detail.len() > 4000 || w.path.as_deref().is_some_and(|p| !plain_path(p))) {
        return Err("warnings".into());
    }
    let mut total = 0u64;
    let mut sizes = |t: &TextFiles| {
        for f in [&t.txt, &t.html].into_iter().flatten() {
            total = total.saturating_add(f.size);
        }
    };
    sizes(&r.texts);
    for e in &r.entries {
        sizes(&e.texts);
    }
    total = r.entries.iter().fold(total, |n, e| n.saturating_add(e.file.size));
    if total > max_output(size, super::reader::MAX_LEVEL) {
        return Err(format!("the files hold {total} bytes, more than an original of {size} bytes can give"));
    }
    let listed = std::fs::read_dir(out).map_err(|e| format!("output directory: {e}"))?;
    for f in listed {
        let name = f.map_err(|e| format!("output directory: {e}"))?.file_name();
        if !name.to_str().is_some_and(|n| files.contains(n)) {
            return Err(format!("a file the report does not name: {:?}", name.to_string_lossy().chars().take(40).collect::<String>()));
        }
    }
    Ok(())
}

/// `i3cm-drone --extract mail-cut IN OUT CPU_S MEMORY FILE RECEIVED_AT`:
/// the child. Sets its limits, reads with the built-in reader and prints the
/// report.
pub fn child_main(args: &[String]) -> ! {
    let fail = |m: &str| -> ! {
        eprintln!("i3cm-drone --extract mail-cut: {m}");
        std::process::exit(2)
    };
    let [input, out, cpu, memory, file, received_at] = args else { fail("usage: --extract mail-cut IN OUT CPU_S MEMORY FILE RECEIVED_AT") };
    let num = |s: &str, what: &str| -> u64 { s.parse().unwrap_or_else(|_| fail(what)) };
    let (cpu, memory, file) = (num(cpu, "CPU seconds"), num(memory, "memory bytes"), num(file, "file bytes"));
    let Some(reader) = super::reader::built_in() else { fail("this build carries no mail reader") };
    if let Err(e) = crate::container::restrict_self(cpu, memory, file) {
        fail(&format!("limits not set: {e}"));
    }
    let received_at = Some(received_at.as_str()).filter(|r| *r != "-" && !r.is_empty());
    let r = read_into(reader, Path::new(input), Path::new(out), received_at, &Limits::DRONE);
    let s = serde_json::to_string(&r).unwrap_or_else(|e| fail(&format!("report: {e}")));
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{s}");
    let _ = o.flush();
    std::process::exit(0)
}

#[cfg(test)]
mod tests {
    use super::super::reader::fake::Fake;
    use super::*;

    /// The size of the original `dir` writes.
    const S: u64 = 12;

    fn dir(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("cut-child-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("out")).unwrap();
        std::fs::write(d.join("eml"), b"From: a\r\n\r\nx").unwrap();
        d
    }

    #[test]
    fn a_reading_writes_numbered_files_and_a_sane_report() {
        let d = dir("ok");
        let f = Fake::new().part("2", b"PDF").nested("3", b"Subject: n\r\n\r\nn").part("3.2", b"inner");
        let r = read_into(&f, &d.join("eml"), &d.join("out"), Some("2026-12-02T00:00:00Z"), &Limits::DRONE);
        assert_eq!(r.error, None);
        assert_eq!(r.entries.len(), 3);
        assert_eq!(r.header.received_at.as_deref(), Some("2026-12-02T00:00:00Z"));
        assert_eq!(r.entries[0].file.file, "e-000001");
        assert_eq!(r.entries[0].file.sha256, hex(&Sha256::digest(b"PDF")));
        assert!(r.entries[1].texts.txt.is_some() && r.entries[1].header.is_some());
        assert!(sane(&r, &d.join("out"), S).is_ok());
        // the report survives the pipe
        let back: Report = serde_json::from_str(&serde_json::to_string(&r).unwrap()).unwrap();
        assert_eq!(back, r);
        assert!(matches!(of_report(back, &d.join("out"), S), Outcome::Read(_)));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_report_that_lies_is_a_crash() {
        let d = dir("lies");
        let f = Fake::new().part("2", b"PDF");
        let good = read_into(&f, &d.join("eml"), &d.join("out"), None, &Limits::DRONE);
        let mut r = good.clone();
        r.entries[0].file.file = "../eml".into();
        assert!(sane(&r, &d.join("out"), S).is_err());
        let mut r = good.clone();
        r.entries[0].file.size += 1;
        assert!(sane(&r, &d.join("out"), S).is_err(), "size differs from the file");
        let mut r = good.clone();
        r.entries[0].path = "2/../x".into();
        assert!(sane(&r, &d.join("out"), S).is_err());
        let mut r = good.clone();
        r.entries.push(r.entries[0].clone());
        assert!(sane(&r, &d.join("out"), S).is_err(), "the same file twice");
        let mut r = good.clone();
        r.entries[0].kind = Kind::Nested;
        assert!(sane(&r, &d.join("out"), S).is_err(), "a nested mail without headers");
        std::os::unix::fs::symlink("/etc/hostname", d.join("out/e-000009")).unwrap();
        let mut r = good.clone();
        r.entries[0].file.file = "e-000009".into();
        assert!(sane(&r, &d.join("out"), S).is_err(), "a link");
        assert!(matches!(of_report(r, &d.join("out"), S), Outcome::Crashed(_)));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn the_parent_bounds_what_the_child_wrote_in_all() {
        let d = dir("bound");
        let out = d.join("out");
        let good = read_into(&Fake::new().part("2", b"PDF"), &d.join("eml"), &out, None, &Limits::DRONE);
        assert!(sane(&good, &out, S).is_ok());
        // a file the report does not name
        std::fs::write(out.join("e-000077"), b"hidden").unwrap();
        assert!(sane(&good, &out, S).unwrap_err().contains("does not name"));
        std::fs::remove_file(out.join("e-000077")).unwrap();
        // more than an original of this size can give (a sparse file each
        // smaller than the per-file limit, together too much)
        let mut r = good.clone();
        for n in 0..5u32 {
            let name = format!("e-1000{n:02}");
            std::fs::File::create(out.join(&name)).unwrap().set_len(16 << 20).unwrap();
            let mut e = r.entries[0].clone();
            e.path = format!("{}", 10 + n);
            e.file = FileRef { file: name, size: 16 << 20, sha256: "0".repeat(64) };
            r.entries.push(e);
        }
        assert!(sane(&r, &out, S).unwrap_err().contains("more than an original"));
        assert!(sane(&r, &out, 8 << 20).is_ok(), "within four times the original plus 64 MiB");
        assert_eq!(file_limit(1), (16 << 20) + (1 << 20), "a text may be longer than a small original");
        assert_eq!(file_limit(100 << 20), 101 << 20);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn errors_of_the_reader_and_of_the_writer() {
        let d = dir("err");
        let mut f = Fake::new();
        f.error = Some(Warning::new("mail.unparsable", "no headers"));
        let r = read_into(&f, &d.join("eml"), &d.join("out"), None, &Limits::DRONE);
        assert_eq!(of_report(r, &d.join("out"), S), Outcome::Mail(Warning::new("mail.unparsable", "no headers")));
        // over the limits given
        let f = Fake::new().part("2", b"a").part("3", b"b");
        let limits = Limits { max_parts: 1, ..Limits::DRONE };
        let r = read_into(&f, &d.join("eml"), &d.join("out"), None, &limits);
        assert!(matches!(of_report(r, &d.join("out"), S), Outcome::Mail(w) if w.error_id == "mail.too_many_parts"));
        // a file already there: the child cannot write
        let d2 = dir("err2");
        std::fs::write(d2.join("out/e-000001"), b"x").unwrap();
        let r = read_into(&Fake::new().part("2", b"a"), &d2.join("eml"), &d2.join("out"), None, &Limits::DRONE);
        assert!(matches!(of_report(r, &d2.join("out"), S), Outcome::Infra(_)));
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_dir_all(&d2);
    }

    #[test]
    fn module_warnings_stay_out_and_long_texts_are_cut() {
        let d = dir("warn");
        let mut f = Fake::new();
        f.top.warnings = vec![Warning::new("mail.cid_unresolved", "x"), Warning::new("mail.html_not_rendered", "y"), Warning::new("mail.bad_date", "z")];
        // a multi-byte character across the limit
        let mut long = "a".repeat(TEXT_MAX - 1);
        long.push('ä');
        long.push_str("tail");
        f.top.texts.html = Some(long);
        let r = read_into(&f, &d.join("eml"), &d.join("out"), None, &Limits::DRONE);
        assert_eq!(r.warnings.iter().map(|w| w.error_id.as_str()).collect::<Vec<_>>(), ["mail.bad_date", "cut.text_truncated"]);
        assert_eq!(r.texts.html.as_ref().unwrap().size, (TEXT_MAX - 1) as u64, "cut before the character");
        assert!(sane(&r, &d.join("out"), S).is_ok());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn how_the_child_ended() {
        let d = dir("judge");
        let out = d.join("out");
        let e = |signal, code, success| Ended { timed_out: false, success, code, signal, awaited: true };
        assert!(matches!(judge(&Ended { timed_out: true, ..e(Some(9), None, false) }, "", "", &out, S), Outcome::Crashed(m) if m.starts_with("timeout")));
        assert!(matches!(judge(&e(Some(24), None, false), "", "", &out, S), Outcome::Crashed(m) if m.starts_with("timeout")));
        assert!(matches!(judge(&e(Some(9), None, false), "", "", &out, S), Outcome::Crashed(m) if m.contains("signal 9")));
        // SIGTERM without a stop of the drone (an operator, a userspace OOM
        // killer): a crash, so a poison mail is counted
        assert!(matches!(judge(&e(Some(15), None, false), "", "", &out, S), Outcome::Crashed(m) if m.contains("signal 15")));
        // the drone's group was stopped (SIGTERM, SIGINT): the machine's matter
        crate::held::stopping_in_this_thread(true);
        let stopped = (judge(&e(Some(15), None, false), "", "", &out, S), judge(&e(Some(2), None, false), "", "", &out, S));
        crate::held::stopping_in_this_thread(false);
        assert!(matches!(&stopped.0, Outcome::Infra(m) if m.contains("stopped by signal 15")), "{:?}", stopped.0);
        assert!(matches!(stopped.1, Outcome::Infra(_)));
        assert!(matches!(judge(&e(None, Some(2), false), "", "no reader", &out, S), Outcome::Infra(_)));
        assert!(matches!(judge(&e(None, Some(101), false), "", "panic", &out, S), Outcome::Crashed(_)));
        assert!(matches!(judge(&e(None, Some(0), true), "not json", "", &out, S), Outcome::Crashed(_)));
        let r = Report { revision: "x@1".into(), ..Report::default() };
        assert!(matches!(judge(&e(None, Some(0), true), &serde_json::to_string(&r).unwrap(), "", &out, S), Outcome::Read(_)));
        let _ = std::fs::remove_dir_all(&d);
    }
}
