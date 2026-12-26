//! The reading in a child process: the drone starts itself again as
//! `i3cm-drone --extract einvoice MEDIA XML INFLATE TIME_MS CPU_S MEMORY`
//! with limits on CPU time, address space, file size, open files and
//! processes, hands it the content on standard input and takes one line
//! of JSON back. A panic, an exhausted address space or a hang ends the
//! child, not the drone: each becomes the outcome of that one document.

use super::read::{self, Media, Read};
use std::io::{Read as _, Write as _};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// The kind after `--extract` that runs [`child_main`].
pub const KIND: &str = "einvoice";

/// The answer of the child read at most: its invoice fits
/// [`read::ANSWER_BUDGET`], the notes and the frame a little more.
const MAX_ANSWER: u64 = (read::ANSWER_BUDGET as u64) + (1 << 20);

/// Standard input taken by the child at most (the content's bound is
/// lower; this only stops a runaway parent).
const MAX_INPUT: u64 = 256 << 20;

/// Where the reading runs.
#[derive(Debug, Clone, Copy)]
pub enum Reader {
    /// In a child process (the drone's own executable) with an address
    /// space of `memory` bytes.
    Child { memory: u64 },
    /// In this process (unit tests: the test binary is no drone).
    InProcess,
    /// Tests: how the child would have ended.
    #[cfg(test)]
    Fake(fn() -> Ended),
}

impl Reader {
    /// The child, with the address space of the unpacker's reading child.
    pub fn child() -> Reader {
        Reader::Child { memory: 2 << 30 }
    }
}

/// How a reading ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Ended {
    /// The reader's own result.
    Read(Read),
    /// The child died otherwise (a panic, a signal, no usable answer): a
    /// fixed text of how, never its output.
    Crashed(String),
    /// Past its CPU time or its wall time.
    Timeout,
    /// The address space ran out.
    OutOfMemory,
    /// Stopped with the drone.
    Stopped,
    /// The child could not be started: the machine's matter.
    NotStarted(String),
}

/// Reads `content` with `lim`, in the child or here.
pub fn run(reader: Reader, content: &[u8], media: Media, xml: usize, inflate: usize, time: Duration) -> Ended {
    match reader {
        Reader::InProcess => Ended::Read(read::read(content, media, &read::Limits::with_deadline(xml, inflate, Instant::now() + time))),
        Reader::Child { memory } => in_child(content, media, xml, inflate, time, memory),
        #[cfg(test)]
        Reader::Fake(f) => f(),
    }
}

fn media_arg(m: Media) -> &'static str {
    match m {
        Media::Xml => "xml",
        Media::Pdf => "pdf",
    }
}

fn in_child(content: &[u8], media: Media, xml: usize, inflate: usize, time: Duration, memory: u64) -> Ended {
    let exe = match std::env::current_exe() {
        Ok(e) => e,
        Err(e) => return Ended::NotStarted(format!("own executable not found: {e}")),
    };
    let cpu = time.as_secs() + 5;
    let mut c = match Command::new(exe)
        .arg(crate::container::EXTRACT_ARG)
        .arg(KIND)
        .arg(media_arg(media))
        .arg(xml.to_string())
        .arg(inflate.to_string())
        .arg(time.as_millis().to_string())
        .arg(cpu.to_string())
        .arg(memory.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env_clear()
        .env(crate::container::PARENT_ENV, std::process::id().to_string())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => return Ended::NotStarted(format!("the reading did not start: {e}")),
    };
    // all three pipes aside: a child that stops reading or writes much
    // never blocks the drone
    let input = content.to_vec();
    let mut si = c.stdin.take();
    let in_t = std::thread::spawn(move || {
        if let Some(i) = si.as_mut() {
            // a child that died early: a broken pipe, no matter
            let _ = i.write_all(&input);
        }
    });
    let mut so = c.stdout.take();
    let out_t = std::thread::spawn(move || {
        let mut s = String::new();
        if let Some(o) = so.as_mut() {
            let _ = o.take(MAX_ANSWER).read_to_string(&mut s);
        }
        s
    });
    let mut se = c.stderr.take();
    let err_t = std::thread::spawn(move || {
        let mut s = Vec::new();
        if let Some(e) = se.as_mut() {
            let _ = e.take(64 << 10).read_to_end(&mut s);
        }
        String::from_utf8_lossy(&s).into_owned()
    });
    let wall = Instant::now() + time + Duration::from_secs(10);
    let mut timed_out = false;
    let status = loop {
        match c.try_wait() {
            Ok(Some(s)) => break Some(s),
            Ok(None) if Instant::now() >= wall => {
                let _ = c.kill();
                timed_out = true;
                break c.wait().ok();
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(_) => {
                // not awaitable: it must not linger
                let _ = c.kill();
                let _ = c.wait();
                break None;
            }
        }
    };
    let _ = in_t.join();
    let stdout = out_t.join().unwrap_or_default();
    let stderr = err_t.join().unwrap_or_default();
    use std::os::unix::process::ExitStatusExt;
    let signal = status.and_then(|s| s.signal());
    let code = status.and_then(|s| s.code());
    let stopped = signal.is_some_and(|s| crate::held::stopped_with_the_drone(Some(s)));
    classify(timed_out, code, signal, stopped, &stdout, &stderr)
}

/// How the child ended, from what it left: the wall time, its exit code or
/// signal, whether the drone stops, its answer and its error output.
pub fn classify(timed_out: bool, code: Option<i32>, signal: Option<i32>, stopped: bool, stdout: &str, stderr: &str) -> Ended {
    if timed_out {
        return Ended::Timeout;
    }
    if code == Some(0) {
        let line = stdout.lines().next().unwrap_or("");
        return match serde_json::from_str::<serde_json::Value>(line).ok().as_ref().and_then(read::from_answer) {
            Some(r) => Ended::Read(r),
            None => Ended::Crashed("no usable answer from the reading".into()),
        };
    }
    match signal {
        // SIGXCPU: the soft CPU limit
        Some(24) => Ended::Timeout,
        Some(2 | 15) if stopped => Ended::Stopped,
        // an allocation that failed aborts (SIGABRT); a panic that names
        // the same words is a crash
        Some(6) if crate::container::out_of_memory(stderr) && !stderr.contains("panicked at") => Ended::OutOfMemory,
        Some(sig) => Ended::Crashed(format!("the reading ended on signal {sig}")),
        // 2: a usage error, 3: the drone was gone before the limits held
        None if matches!(code, Some(2 | 3)) => Ended::NotStarted(format!("the reading did not start (exit code {})", code.unwrap_or(-1))),
        None => match code {
            Some(c) => Ended::Crashed(format!("the reading ended with exit code {c}")),
            None => Ended::Crashed("the reading could not be awaited".into()),
        },
    }
}

/// `i3cm-drone --extract einvoice MEDIA XML INFLATE TIME_MS CPU_S MEMORY`:
/// the child. Sets its limits, reads the content from standard input and
/// prints the reading as one line of JSON.
pub fn child_main(args: &[String]) -> ! {
    let fail = |m: &str| -> ! {
        eprintln!("i3cm-drone --extract einvoice: {m}");
        std::process::exit(2)
    };
    let [media, xml, inflate, time, cpu, memory] = args else { fail("usage: --extract einvoice xml|pdf XML_BYTES INFLATE_BYTES TIME_MS CPU_S MEMORY") };
    let media = match media.as_str() {
        "xml" => Media::Xml,
        "pdf" => Media::Pdf,
        m => fail(&format!("unknown media {m}")),
    };
    let num = |s: &str, what: &str| -> u64 { s.parse().unwrap_or_else(|_| fail(what)) };
    let (xml, inflate, time, cpu, memory) = (num(xml, "XML bytes"), num(inflate, "inflate bytes"), num(time, "time"), num(cpu, "CPU seconds"), num(memory, "memory bytes"));
    if let Err(e) = crate::container::restrict_self(cpu, memory, 1 << 20) {
        fail(&format!("limits not set: {e}"));
    }
    let deadline = Instant::now() + Duration::from_millis(time);
    let mut content = Vec::new();
    if let Err(e) = std::io::stdin().lock().take(MAX_INPUT).read_to_end(&mut content) {
        fail(&format!("content not read: {e}"));
    }
    let lim = read::Limits::with_deadline(xml as usize, inflate as usize, deadline);
    let r = read::read(&content, media, &lim);
    drop(content);
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{}", read::answer(&r));
    let _ = o.flush();
    std::process::exit(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use read::Note;

    #[test]
    fn how_a_child_ends_becomes_the_outcome_of_one_document() {
        let ok = read::answer(&Read::None(vec![Note::code("einvoice.none")])).to_string();
        assert_eq!(classify(false, Some(0), None, false, &ok, ""), Ended::Read(Read::None(vec![Note::code("einvoice.none")])));
        assert!(matches!(classify(false, Some(0), None, false, "garbage", ""), Ended::Crashed(_)));
        assert_eq!(classify(true, None, Some(9), false, "", ""), Ended::Timeout);
        assert_eq!(classify(false, None, Some(24), false, "", ""), Ended::Timeout);
        assert_eq!(classify(false, None, Some(6), false, "", "memory allocation of 1073741824 bytes failed\n"), Ended::OutOfMemory);
        assert_eq!(classify(false, None, Some(6), false, "", "thread 'main' panicked at src/x.rs:1:1"), Ended::Crashed("the reading ended on signal 6".into()));
        // the allocation line alone is not enough: by SIGABRT, and no panic
        let oom = "memory allocation of 1073741824 bytes failed\n";
        assert!(matches!(classify(false, None, Some(11), false, "", oom), Ended::Crashed(_)));
        assert!(matches!(classify(false, Some(101), None, false, "", oom), Ended::Crashed(_)));
        let panic = "thread 'main' panicked at src/x.rs:1:1:\nmemory allocation of 8 bytes failed\n";
        assert!(matches!(classify(false, None, Some(6), false, "", panic), Ended::Crashed(_)));
        assert_eq!(classify(false, None, Some(11), false, "", ""), Ended::Crashed("the reading ended on signal 11".into()));
        assert_eq!(classify(false, Some(101), None, false, "", "panicked"), Ended::Crashed("the reading ended with exit code 101".into()));
        assert_eq!(classify(false, None, Some(15), true, "", ""), Ended::Stopped);
        assert!(matches!(classify(false, None, Some(15), false, "", ""), Ended::Crashed(_)));
        assert!(matches!(classify(false, Some(3), None, false, "", ""), Ended::NotStarted(_)));
        // the crash text names no output of the child
        match classify(false, Some(1), None, false, "Seller GmbH", "Seller GmbH") {
            Ended::Crashed(m) => assert!(!m.contains("Seller")),
            other => panic!("{other:?}"),
        }
    }
}
