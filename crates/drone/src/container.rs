//! Containers (TNEF, archives): extraction in a child process.
//!
//! The drone starts itself again as `i3cm-drone --extract KIND IN OUT
//! LIMITS` with limits on CPU time, address space, file size, open files
//! and processes. The child reads the container with `i3cm-unpack`, writes
//! the entries to `OUT/e-NNNNNN` and prints its report as JSON. A child that
//! runs out of CPU time or file size is a container over the limits; one
//! that dies otherwise (out of memory, a parser fault) failed. Either way
//! the drone itself goes on.

use i3cm_unpack::{Kind, Limits, Report};
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const EXTRACT_ARG: &str = "--extract";

/// The version of the unpacking code, for `toolVersion`.
pub const TOOL: &str = "i3cm-unpack";
pub const TOOL_VERSION: &str = env!("CARGO_PKG_VERSION");

/// How the drone extracts.
#[derive(Debug, Clone, Copy)]
pub enum Extractor {
    /// In a child process with limits (the drone's own executable).
    /// `precise`: a child that ran past its wall time (`unpack.timeout`),
    /// was killed from outside (`unpack.killed`) or ran out of its address
    /// space (`<family>.limit`) is reported as such instead of as a limit
    /// or a crash.
    Child { cpu: Duration, memory: u64, precise: bool },
    /// In this process (unit tests: the test binary is no drone).
    #[allow(dead_code)]
    InProcess,
}

impl Extractor {
    pub fn child(kind: Kind) -> Extractor {
        let cpu = Duration::from_secs(if kind == Kind::Tnef { 60 } else { 600 });
        Extractor::Child { cpu, memory: 2 << 30, precise: false }
    }

    pub fn run(&self, kind: Kind, input: &Path, out: &Path, limits: Limits) -> Report {
        match *self {
            Extractor::InProcess => i3cm_unpack::extract(kind, input, out, limits),
            Extractor::Child { cpu, memory, precise } => child(kind, input, out, limits, cpu, memory, precise),
        }
    }
}

fn family(kind: Kind) -> &'static str {
    match kind {
        Kind::Tnef => "tnef",
        Kind::Archive => "archive",
    }
}

/// Whether the child's error output says an allocation failed (Rust's
/// message before it aborts when the address space is used up).
pub fn out_of_memory(stderr: &str) -> bool {
    stderr.contains("memory allocation of") && stderr.contains("failed")
}

fn child(kind: Kind, input: &Path, out: &Path, limits: Limits, cpu: Duration, memory: u64, precise: bool) -> Report {
    let fam = family(kind);
    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => return Report::failed(fam, "unpack.start", format!("own executable not found: {e}")),
    };
    let limits_json = serde_json::to_string(&limits).unwrap_or_default();
    let mut c = match Command::new(exe)
        .arg(EXTRACT_ARG)
        .arg(fam)
        .arg(input)
        .arg(out)
        .arg(&limits_json)
        .arg(cpu.as_secs().to_string())
        .arg(memory.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .env(PARENT_ENV, std::process::id().to_string())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => return Report::failed(fam, "unpack.start", format!("extraction not started: {e}")),
    };
    // Read both pipes aside, so a chatty child never blocks on a full pipe.
    let mut so = c.stdout.take();
    let mut se = c.stderr.take();
    let cap = report_cap(&limits);
    let out_t = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(o) = so.as_mut() {
            let _ = o.take(cap).read_to_string(&mut s);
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
    // The CPU limit ends a busy child; a sleeping or blocked one ends here.
    let wall = Instant::now() + cpu * 2 + Duration::from_secs(10);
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
    let detail = if stderr.trim().is_empty() { String::new() } else { format!(": {}", stderr.trim()) };
    #[cfg(unix)]
    let signal = {
        use std::os::unix::process::ExitStatusExt;
        status.and_then(|s| s.signal())
    };
    #[cfg(not(unix))]
    let signal: Option<i32> = None;
    if timed_out && precise {
        return Report::failed(fam, "unpack.timeout", "the extraction ran past its wall time (blocked, or the machine too busy)");
    }
    if timed_out {
        return Report::skipped(fam, &format!("{fam}.limit"), "the extraction ran out of time");
    }
    // Line 1 is the report, line 2 (optional) the body as Markdown. The
    // report stands once it is complete, even if the body's conversion
    // after it ended the child.
    let mut lines = stdout.splitn(2, '\n');
    let first = lines.next().unwrap_or("");
    if let Ok(mut r) = serde_json::from_str::<Report>(first) {
        // Many notes are honest (one per unreadable entry): kept short here.
        if r.notes.len() > MAX_NOTES {
            let more = r.notes.len() - MAX_NOTES;
            r.notes.truncate(MAX_NOTES);
            r.notes.push(format!("{more} more notes"));
        }
        for n in &mut r.notes {
            if n.len() > 2000 {
                *n = n.chars().take(500).collect();
            }
        }
        if let Err(why) = sane(&r, out) {
            return Report::failed(fam, "unpack.crashed", format!("the extraction's report is not usable: {why}"));
        }
        let ended_well = status.is_some_and(|s| s.success());
        let md = lines.next().and_then(|l| serde_json::from_str::<serde_json::Value>(l.trim()).ok()).and_then(|v| v["md"].as_str().map(String::from));
        match md {
            Some(m) if ended_well && m.len() <= MAX_BODY_MD && !m.trim().is_empty() => r.body = Some(i3cm_unpack::Body::Text(m)),
            Some(_) | None if r.body.is_none() && !ended_well => r.notes.push("the body could not be converted".into()),
            _ => {}
        }
        return r;
    }
    match (status, signal) {
        (Some(s), _) if s.success() => Report::failed(fam, "unpack.crashed", "no report from the extraction"),
        (_, Some(24)) => Report::skipped(fam, &format!("{fam}.limit"), "the extraction ran out of CPU time"),
        (_, Some(25)) => Report::skipped(fam, &format!("{fam}.limit"), "an entry exceeded the file size limit"),
        // SIGTERM or SIGINT with the drone's own stop: its group was
        // stopped; the machine's matter (`unpack.start`), never the
        // package's. Without a stop of the drone it stays a crash.
        (_, Some(sig @ (2 | 15))) if crate::held::stopped_with_the_drone(Some(sig)) => Report::failed(fam, "unpack.start", format!("the extraction was stopped by signal {sig}")),
        (_, Some(9)) if precise => Report::failed(fam, "unpack.killed", format!("the extraction was killed (signal 9: the machine's OOM killer or an operator){detail}")),
        (_, Some(_)) if precise && out_of_memory(&stderr) => Report::skipped(fam, &format!("{fam}.limit"), format!("the extraction needs more than {} MiB of memory{detail}", memory >> 20)),
        (_, Some(sig)) => Report::failed(fam, "unpack.crashed", format!("the extraction ended on signal {sig} (out of memory or a parser fault){detail}")),
        // 3: the drone was gone before the child's limits held (or a usage error, 2).
        (Some(s), None) if matches!(s.code(), Some(2 | 3)) => Report::failed(fam, "unpack.start", format!("the extraction did not start: {s}{detail}")),
        (Some(s), None) => Report::failed(fam, "unpack.crashed", format!("the extraction ended with {s}{detail}")),
        (None, None) => Report::failed(fam, "unpack.crashed", "the extraction could not be awaited"),
    }
}

/// Bytes of the child's report read at most: 64 MiB, more for limits that
/// allow more entries (an entry takes up to about 2.5 KiB with both its
/// paths at their longest), at most 1 GiB.
pub fn report_cap(limits: &Limits) -> u64 {
    limits.max_headers.saturating_mul(2600).clamp(64 << 20, 1 << 30)
}

/// The child's report is checked before anything in it is used: files only
/// as `e-NNNNNN` inside the output directory, plain media types, names of
/// bounded length.
pub fn sane(r: &Report, out: &Path) -> Result<(), String> {
    use i3cm_unpack::EntryStatus as S;
    if r.format.is_empty() || r.format.len() > 64 || !r.format.bytes().all(|b| b.is_ascii_alphanumeric() || b"./+-_".contains(&b)) {
        return Err("format".into());
    }
    if r.reason.as_deref().is_some_and(|x| x.len() > 64 || !x.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_')) {
        return Err("reason".into());
    }
    if r.notes.len() > MAX_NOTES + 1 || r.notes.iter().any(|n| n.len() > 2000) {
        return Err("notes".into());
    }
    // The body comes as Markdown on its own line, never as HTML in the report.
    match &r.body {
        Some(i3cm_unpack::Body::Html(_)) => return Err("HTML body".into()),
        Some(i3cm_unpack::Body::Text(t)) if t.len() > MAX_BODY_MD => return Err("body length".into()),
        _ => {}
    }
    let mut files = std::collections::HashSet::new();
    for e in &r.entries {
        if let Some(f) = &e.file {
            let ok = f.len() == 8 && f.starts_with("e-") && f[2..].bytes().all(|b| b.is_ascii_digit());
            // A plain file of its own, not a link the child could have set to
            // anything the drone may read.
            let plain = std::fs::symlink_metadata(out.join(f)).is_ok_and(|m| m.file_type().is_file());
            if !ok || !plain || e.status != S::Ok || !files.insert(f.as_str()) {
                return Err(format!("file {f:?}"));
            }
        }
        if e.modified.as_deref().is_some_and(|m| m.len() > 32 || !m.bytes().all(|b| b.is_ascii_digit() || b"-:T Z".contains(&b))) {
            return Err("modified".into());
        }
        let mt_ok = e.media_type.len() <= 255 && e.media_type.contains('/') && e.media_type.bytes().all(|b| b.is_ascii_graphic());
        if !mt_ok {
            return Err(format!("media type {:?}", e.media_type.chars().take(80).collect::<String>()));
        }
        if e.name.is_empty() || e.name.len() > i3cm_unpack::paths::MAX_PATH || e.path.len() > i3cm_unpack::MAX_RAW_PATH {
            return Err("name length".into());
        }
        if e.sha256.as_deref().is_some_and(|s| s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit())) {
            return Err("sha256".into());
        }
    }
    Ok(())
}

/// The drone's process id, for the child to see whether it is still there.
pub(crate) const PARENT_ENV: &str = "I3CM_DRONE_PID";

/// Notes taken from a report; more are counted.
pub const MAX_NOTES: usize = 200;

/// Longest Markdown body taken from the child.
pub const MAX_BODY_MD: usize = 2 << 20;

/// `i3cm-drone --extract tnef|archive IN OUT LIMITS_JSON CPU_S MEMORY`: the
/// child. Sets its own limits first, then extracts and prints the report.
pub fn child_main(args: &[String]) -> ! {
    if args.first().map(String::as_str) == Some(crate::einvoice::child::KIND) {
        crate::einvoice::child::child_main(&args[1..]);
    }
    if args.first().map(String::as_str) == Some(crate::flatten::KIND) {
        crate::flatten::child_main(&args[1..]);
    }
    if args.first().map(String::as_str) == Some(crate::cut::child::KIND) {
        crate::cut::child::child_main(&args[1..]);
    }
    if args.first().map(String::as_str) == Some(crate::cut::child::RECHECK_KIND) {
        crate::cut::child::recheck_main(&args[1..]);
    }
    let fail = |m: &str| -> ! {
        eprintln!("i3cm-drone --extract: {m}");
        std::process::exit(2)
    };
    let [kind, input, out, limits, cpu, memory] = args else { fail("usage: --extract tnef|archive IN OUT LIMITS_JSON CPU_S MEMORY") };
    let kind = match kind.as_str() {
        "tnef" => Kind::Tnef,
        "archive" => Kind::Archive,
        k => fail(&format!("unknown kind {k}")),
    };
    let limits: Limits = serde_json::from_str(limits).unwrap_or_else(|e| fail(&format!("limits: {e}")));
    let cpu: u64 = cpu.parse().unwrap_or_else(|_| fail("CPU seconds"));
    let memory: u64 = memory.parse().unwrap_or_else(|_| fail("memory bytes"));
    if let Err(e) = restrict_self(cpu, memory, limits.max_entry + (1 << 20)) {
        fail(&format!("limits not set: {e}"));
    }
    let mut r = i3cm_unpack::extract(kind, Path::new(input), Path::new(out), limits);
    // The report first, without an HTML body: should the conversion below
    // fail hard, the entries are out already.
    let html = match r.body.take() {
        Some(i3cm_unpack::Body::Html(h)) => Some(h),
        b => {
            r.body = b;
            None
        }
    };
    let s = serde_json::to_string(&r).unwrap_or_else(|e| fail(&format!("report: {e}")));
    {
        use std::io::Write;
        let mut o = std::io::stdout().lock();
        let _ = writeln!(o, "{s}");
        let _ = o.flush();
    }
    // HTML of a body becomes Markdown here, inside the limits, not in the drone.
    if let Some(h) = html {
        if let Some(md) = i3cm_text::html_to_md(&h).ok().filter(|m| !m.trim().is_empty()) {
            println!("{}", serde_json::json!({ "md": md }));
        }
    }
    std::process::exit(0)
}

/// Sets the limits of a child the drone started (CPU seconds, address
/// space, largest file) and ends it with the drone.
pub(crate) fn restrict_self(cpu_s: u64, memory: u64, file: u64) -> std::io::Result<()> {
    // The parent we were started by (the drone may itself be PID 1).
    // SAFETY: getppid has no arguments and cannot fail.
    let parent = std::env::var(PARENT_ENV).ok().and_then(|p| p.parse::<i32>().ok()).unwrap_or_else(|| unsafe { libc::getppid() });
    restrict(cpu_s, memory, file, parent)
}

#[cfg(target_os = "linux")]
fn restrict(cpu_s: u64, memory: u64, file: u64, parent: i32) -> std::io::Result<()> {
    // Ends with the drone; a killed drone leaves no extraction behind.
    // SAFETY: prctl with a plain integer argument.
    unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL as libc::c_ulong) };
    // The drone may have died before that took hold: then the parent is
    // another process (init or a subreaper).
    // SAFETY: getppid has no arguments and cannot fail.
    if unsafe { libc::getppid() } != parent {
        std::process::exit(3);
    }
    let set_soft_hard = |res, soft: u64, hard: u64| {
        let l = libc::rlimit { rlim_cur: soft as libc::rlim_t, rlim_max: hard as libc::rlim_t };
        // SAFETY: setrlimit with a valid pointer to a local struct.
        if unsafe { libc::setrlimit(res, &l) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    };
    let set = |res, v: u64| set_soft_hard(res, v, v);
    // Soft below hard: the soft limit sends SIGXCPU (a container over the
    // limit); only the hard one would kill outright (SIGKILL, a crash).
    set_soft_hard(libc::RLIMIT_CPU, cpu_s.max(1), cpu_s.max(1) + 5)?;
    set(libc::RLIMIT_AS, memory)?;
    set(libc::RLIMIT_FSIZE, file)?;
    set(libc::RLIMIT_NOFILE, 64)?;
    set(libc::RLIMIT_CORE, 0)?;
    // No new processes (ignored for root, which a drone should not be).
    set(libc::RLIMIT_NPROC, 0)?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn restrict(_cpu_s: u64, _memory: u64, _file: u64, _parent: i32) -> std::io::Result<()> {
    Ok(())
}

/// One line for the module: reason, notes, and what was not taken.
pub fn note(r: &Report) -> String {
    use i3cm_unpack::EntryStatus as S;
    let mut parts: Vec<String> = Vec::new();
    if let Some(reason) = &r.reason {
        parts.push(reason.clone());
    }
    parts.extend(r.notes.iter().cloned());
    let left: Vec<String> = r
        .entries
        .iter()
        .filter(|e| e.status != S::Ok)
        .map(|e| {
            let why = match e.status {
                S::Encrypted => "encrypted",
                S::Unsupported => "unsupported",
                S::NotAFile => "not a file",
                S::TooLarge => "too large",
                S::Broken => "broken",
                S::Limit => "over the limit",
                S::Ok => "",
            };
            format!("{} ({why})", e.name)
        })
        .collect();
    if !left.is_empty() {
        let shown: Vec<String> = left.iter().take(20).cloned().collect();
        let more = if left.len() > 20 { format!(" and {} more", left.len() - 20) } else { String::new() };
        parts.push(format!("not taken: {}{more}", shown.join(", ")));
    }
    let s = parts.join("; ");
    s.chars().take(2000).collect()
}

/// Human size.
fn size(n: u64) -> String {
    match n {
        n if n < 1024 => format!("{n} B"),
        n if n < 1 << 20 => format!("{:.1} KiB", n as f64 / 1024.0),
        n if n < 1 << 30 => format!("{:.1} MiB", n as f64 / (1u64 << 20) as f64),
        n => format!("{:.1} GiB", n as f64 / (1u64 << 30) as f64),
    }
}

/// A table cell of text from the container: Markdown's special characters
/// escaped, so a name never becomes a link, an image or HTML.
fn cell(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars().filter(|c| !c.is_control()) {
        if "\\`*_{}[]()<>#+-.!|~&\"'".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// The table of contents keeps at most this many bytes; rows beyond are counted.
pub const MAX_TOC: usize = 1 << 20;

/// The table of contents of an archive as Markdown; `part` gives the id of
/// the part made from an entry.
pub fn toc(r: &Report, part: &dyn Fn(&str) -> Option<String>) -> String {
    use i3cm_unpack::EntryStatus as S;
    let mut md = String::from("# Contents\n\n| Path | Size | Modified | Part |\n|---|---:|---|---|\n");
    for (n, e) in r.entries.iter().enumerate() {
        if md.len() > MAX_TOC {
            md.push_str(&format!("\n{} more entries not listed.\n", r.entries.len() - n));
            break;
        }
        let what = match e.status {
            S::Ok => part(&e.name).map(|id| format!("`{id}`")).unwrap_or_else(|| "—".into()),
            S::Encrypted => "encrypted, not unpacked".into(),
            S::Unsupported => "method not supported".into(),
            S::NotAFile => "link or special file".into(),
            S::TooLarge => "too large, not unpacked".into(),
            S::Broken => "not readable".into(),
            S::Limit => "over the limit, not unpacked".into(),
        };
        let sz = if e.status == S::Ok { size(e.size) } else { "—".into() };
        let path = if e.path == e.name || e.path.is_empty() { cell(&e.name) } else { format!("{} (as {})", cell(&e.path), cell(&e.name)) };
        md.push_str(&format!("| {path} | {sz} | {} | {what} |\n", e.modified.as_deref().map(|m| m.replace('T', " ")).unwrap_or_default()));
    }
    md.push_str(&format!("\n{} files, {} in total ({}).\n", r.files(), size(r.bytes), r.format));
    md
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_unpack::{Entry, EntryStatus};

    #[test]
    fn toc_and_note() {
        let mut r = Report::new("zip");
        let e = |p: &str, n: &str, s| Entry { path: p.into(), name: n.into(), file: None, size: 2048, sha256: None, modified: Some("2024-01-02T03:04:05".into()), media_type: "x".into(), status: s };
        r.entries = vec![e("a|b.txt", "a|b.txt", EntryStatus::Ok), e("../x", "_/x", EntryStatus::Ok), e("s.pdf", "s.pdf", EntryStatus::Encrypted)];
        r.bytes = 4096;
        let md = toc(&r, &|n| (n == "a|b.txt").then(|| "id-1".to_string()));
        assert!(md.contains("| a\\|b\\.txt | 2.0 KiB | 2024-01-02 03:04:05 | `id-1` |"), "{md}");
        assert!(md.contains("| \\.\\./x (as \\_/x) | 2.0 KiB |"), "{md}");
        assert!(md.contains("| s\\.pdf | — | 2024-01-02 03:04:05 | encrypted, not unpacked |"), "{md}");
        assert!(md.contains("2 files, 4.0 KiB in total (zip)."));
        assert_eq!(note(&r), "not taken: s.pdf (encrypted)");
        assert_eq!(cell("[x](javascript:1) ![i](http://t) <img>"), "\\[x\\]\\(javascript:1\\) \\!\\[i\\]\\(http://t\\) \\<img\\>");
    }

    #[test]
    fn reports_are_checked() {
        let d = std::env::temp_dir().join(format!("i3cm-sane-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("e-000001"), b"x").unwrap();
        let e = |f: &str, mt: &str| Entry { path: "a".into(), name: "a".into(), file: Some(f.into()), size: 1, sha256: Some("0".repeat(64)), modified: None, media_type: mt.into(), status: EntryStatus::Ok };
        let mut r = Report::new("zip");
        r.entries = vec![e("e-000001", "text/plain")];
        assert!(sane(&r, &d).is_ok());
        for (f, mt) in [("../../etc/passwd", "text/plain"), ("e-000002", "text/plain"), ("/etc/passwd", "text/plain"), ("e-000001", "text plain"), ("e-000001", "x")] {
            r.entries = vec![e(f, mt)];
            assert!(sane(&r, &d).is_err(), "{f} {mt}");
        }
        // A link instead of a file, the same file twice, an HTML body.
        std::os::unix::fs::symlink("/etc/hostname", d.join("e-000003")).unwrap();
        r.entries = vec![e("e-000003", "text/plain")];
        assert!(sane(&r, &d).is_err());
        r.entries = vec![e("e-000001", "text/plain"), e("e-000001", "text/plain")];
        assert!(sane(&r, &d).is_err());
        r.entries = vec![e("e-000001", "text/plain")];
        r.body = Some(i3cm_unpack::Body::Html("<p>x</p>".into()));
        assert!(sane(&r, &d).is_err());
        r.body = None;
        assert!(sane(&r, &d).is_ok());
        // Not an archive at all: a plain skipped report passes.
        std::fs::write(d.join("pdf"), b"%PDF-1.7\n%\xe2\xe3\n1 0 obj\n").unwrap();
        let o = d.join("o");
        std::fs::create_dir_all(&o).unwrap();
        let r = i3cm_unpack::extract(Kind::Archive, &d.join("pdf"), &o, Limits::ARCHIVE);
        assert_eq!(r.reason.as_deref(), Some("archive.unsupported"), "{r:?}");
        assert!(sane(&r, &o).is_ok(), "{r:?}");
        let _ = std::fs::remove_dir_all(&d);
    }
}
