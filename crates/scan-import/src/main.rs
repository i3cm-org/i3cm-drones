//! i3cm-scan: the scan folder importer drone.
//!
//! Walks a folder, waits until a file has settled, uploads it and hands it to
//! `dms:import` into the scanner's channel. By default the folder is never changed
//! (`--readonly`): a state file remembers what was taken. With `--receipt DIR`
//! an imported file is moved there instead.
//!
//! usage: i3cm-scan --dir D --channel ID --server URL --token-file F --state S
//!                  [--receipt DIR] [--watch SECONDS] [--settle SECONDS]
//!                  [--max N] [--max-uploads N] [--dry-run]
//!
//! Files go as pickup tickets. A ticket is kept in the file's entry of the
//! state file (mode 600) from the moment the upload gave it, so a repeat after
//! a break sends the same body under the same key, and a ticket the kernel
//! still holds is not uploaded again. The key follows the content: a new
//! key comes only with new content. The first `idempotency.conflict` books
//! nothing: the file waits 15 minutes and goes once more with the same body
//! under the same key; the second books it as a duplicate (of the document
//! of another file with the same content, when the state knows it); a file is
//! uploaded at most `--max-uploads` times (default 3) in 24 hours, a failed
//! file as well.
//!
//! The channel goes as `channel` to dms 0.7.0-alpha.3 and later (which
//! refuses the former name), as `source` to an older dms (which may not
//! know `channel`), by the version of dms read at start and every 10
//! minutes; a version not read sends `channel`. `--source ID` is the
//! former name of `--channel ID`. The idempotency keys and the state file
//! do not depend on the name sent.
//!
//! The token file is read again every 60 s and after a refused token; the
//! first request of the run (`GET /v1/drones/me`) acknowledges the token, and
//! a new one is confirmed the same way (see `i3cm-token`).
//!
//! Exit 0 when a run ended normally, 1 when it stopped on a refusal that holds
//! for every file (token, rights, five equal failures in a row), 2 on bad
//! arguments or an unusable state, 4 when no token is accepted any more (after
//! waiting up to 120 s for a new token file; the state is saved).

use i3cm_core_client::{idempotency_key, sha256_file, write_private, Error, StateLock};
use i3cm_dms_version::{at_least, Reading, Watch};
use i3cm_token::Client;
use i3cm_tickets::{redact, Ticket};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The first dms whose `import` takes the scanner as `channel` only and
/// refuses the former name `source` (`dms.bad_params`, `param: "source"`):
/// there a scan source became a channel with the same id. An older dms
/// gets `source`.
pub const CHANNEL_DMS: &str = "0.7.0-alpha.3";

/// The name under which the scanner's channel goes to `dms:import` with
/// the dms read: `source` before [`CHANNEL_DMS`]; `channel` from it on,
/// and also while the version is not read or dms names none (the current
/// line: a dms that refuses `source` would make every file `skipped`).
/// With a line for the log.
fn channel_param(r: &Reading) -> (&'static str, String) {
    match r {
        Reading::Version(v) if !at_least(v, CHANNEL_DMS) => ("source", format!("{}, before {CHANNEL_DMS}", r.line())),
        Reading::Version(_) => ("channel", r.line()),
        _ => ("channel", format!("{}; the current line is assumed", r.line())),
    }
}

/// The parameter name for this call: by the version of dms as watched
/// (read again every 10 minutes, and before each import while no version
/// is known); a change is logged once.
fn param(c: &Client, a: &Args) -> &'static str {
    let Some(w) = &a.dms else { return "channel" };
    let r = match w.last() {
        Reading::Version(_) => w.now(c),
        _ => w.reread(c),
    };
    let (name, why) = channel_param(&r);
    if a.said.replace(name) != name {
        eprintln!("i3cm-scan: the channel goes as `{name}` now ({why})");
    }
    name
}

/// The other name of the channel's parameter.
fn other_name(name: &str) -> &'static str {
    if name == "channel" {
        "source"
    } else {
        "channel"
    }
}

/// Whether dms refused the very name sent for the channel
/// (`dms.bad_params` with `params.param` that name).
fn name_refused(res: &Result<i3cm_core_client::Reply, Error>, sent: &str) -> bool {
    matches!(res, Err(Error::Refused { error_id, params, .. }) if error_id == "dms.bad_params" && params["param"].as_str() == Some(sent))
}

/// The kernel's refusal of a write into a protected room (kernel
/// 0.13.0-beta.6): temporary. The file is neither failed nor uploaded
/// again: its ticket stays and it goes again after [`protected_wait`]. A
/// ticket that expires during a long protection is answered
/// `ticket.invalid`: then the same body is uploaded once more and goes
/// under the same key.
const PROTECTED: &str = "room.protected";
/// The first wait of a file refused with [`PROTECTED`].
const PROTECTED_WAIT: i64 = 15 * 60;

/// The wait after the `n`-th [`PROTECTED`] in a row: 15, 30, then 60
/// minutes.
fn protected_wait(n: u32) -> i64 {
    (PROTECTED_WAIT << n.saturating_sub(1).min(2)).min(3600)
}

/// An administrator paused the channel (`409 dms.channel_paused`, class
/// `wait`): nothing is booked and no attempt counts. The file keeps its
/// ticket and goes again with the same body under the same key after this
/// wait. The round ends, and until the wait is over no round starts a new
/// upload: at most one file that holds a ticket goes per round, as the
/// probe whether the pause is over.
const PAUSED: &str = "dms.channel_paused";
const PAUSED_WAIT: i64 = 10 * 60;

/// Refusals of the configured channel (class `stop`): no file can go in,
/// the importer stops at once; the file keeps what it holds.
const CHANNEL_STOP: &[&str] = &["dms.bad_channel", "dms.channel_retired", "dms.reserved_room"];

/// Five failures in a row with the same error: the cause is not the file.
const SAME_FAILURE_STOP: u32 = 5;
/// Refusals that will not change on a retry: booked as skipped.
const FINAL_IDS: &[&str] = &["upload.too_large", "dms.bad_params", "dms.unsupported_media_type", "content.bad_media_type"];
/// The core's limit for one file.
const MAX_FILE: u64 = 16 << 30;
/// Uploads of one file in a day, by default.
const MAX_UPLOADS: usize = 3;
const DAY: i64 = 24 * 3600;
/// `idempotency.conflict` proves that a call with another body holds the
/// content's key: the core keeps the answers of successful calls only. The
/// first conflict waits this long (the other call may still be settling)
/// and sends the same body once more; the second books the file as a
/// duplicate. Never more: once the key's answer is gone (24 hours) dms
/// would take the same body again and store a second document, as it would
/// under a new key for the same content.
const CONFLICT_WAIT: i64 = 15 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Status {
    Imported,
    Duplicate,
    Skipped,
    Failed,
    /// Neither imported nor failed: a ticket waits for its call, or the file
    /// waits until `retry_at` (after a conflict or at the upload limit).
    Pending,
    /// Older than `--baseline-before` in the baseline pass: booked as already
    /// known elsewhere with its SHA-256, not sent; taken again only when
    /// size or mtime change (and then only with new content).
    Baseline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    size: u64,
    mtime: i64,
    sha256: String,
    status: Status,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    duplicate_of: Option<String>,
    /// The session of an interrupted upload: resumed on the next try (the
    /// name stays, so older state files stay readable).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upload: Option<String>,
    /// The pickup ticket of this content, until an answer of `dms:import`
    /// settles it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ticket: Option<Ticket>,
    /// When the uploads of the last 24 hours started (seconds since 1970).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    uploads: Vec<i64>,
    /// Not before this time (seconds since 1970).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_at: Option<i64>,
    /// Set by i3cm-scan 0.8 and earlier after `idempotency.conflict` (the
    /// next call went under a second key). Still read, so such a state file
    /// loads, but never used for a key: such an entry follows the conflict
    /// rule of [`CONFLICT_WAIT`]. Not written again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    second_key: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    note: String,
    /// [`PROTECTED`] refusals in a row: the wait grows.
    #[serde(default, skip_serializing_if = "is_zero")]
    protected: u32,
    /// `idempotency.conflict` refusals in a row: the wait grows.
    #[serde(default, skip_serializing_if = "is_zero")]
    conflicts: u32,
    /// When imports under a kept ticket were refused in the last 24 hours
    /// (seconds since 1970): at `--max-uploads` of them the file waits
    /// until the oldest is a day old, as for the uploads.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    refused: Vec<i64>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl Entry {
    fn new(size: u64, mtime: i64, status: Status) -> Entry {
        Entry {
            size,
            mtime,
            sha256: String::new(),
            status,
            document: None,
            duplicate_of: None,
            upload: None,
            ticket: None,
            uploads: Vec::new(),
            retry_at: None,
            second_key: false,
            note: String::new(),
            protected: 0,
            conflicts: 0,
            refused: Vec::new(),
        }
    }

    /// Settled (imported, duplicate, skipped): what was held for the call
    /// goes.
    fn settle(mut self, status: Status, note: impl Into<String>) -> Entry {
        self.status = status;
        self.note = note.into();
        self.ticket = None;
        self.upload = None;
        self.retry_at = None;
        self.second_key = false;
        self.conflicts = 0;
        self.uploads.clear();
        self.refused.clear();
        self
    }

    /// Failed: the session goes; the ticket and the uploads of the last 24
    /// hours stay. A refused call leaves its ticket valid, so the next try
    /// sends it again without a new upload (a ticket that expired meanwhile
    /// is answered `ticket.invalid` and uploaded once more). A file that used
    /// up its uploads waits until the oldest is a day old, so a refusal that
    /// lasts cannot upload it every round.
    fn fail(self, note: impl Into<String>, max_uploads: usize) -> Entry {
        let uploads = self.uploads.clone();
        let ticket = self.ticket.clone();
        let refused = self.refused.clone();
        let mut e = self.settle(Status::Failed, note);
        e.uploads = uploads;
        e.ticket = ticket;
        e.refused = refused;
        if e.uploads.len() >= max_uploads {
            e.retry_at = e.uploads.first().map(|t| t + DAY);
        }
        e
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct State {
    /// The channel the state belongs to (the field keeps its former name,
    /// so a state file of an earlier version goes on).
    source: String,
    /// Relative path → what happened to it.
    files: BTreeMap<String, Entry>,
    /// The channel took nothing for now (`dms.channel_paused`): no round
    /// sends a file before this time (seconds since 1970); after it, a
    /// round sends first only a file that holds a ticket, until the channel
    /// answers otherwise. Kept in the state, so single runs from a timer
    /// keep the pause too.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    paused_until: Option<i64>,
    /// Why, for the JSON line.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    paused_why: String,
    /// `--baseline-before` of the run that created the state (seconds since
    /// 1970): later runs must give the same value or none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline_before: Option<i64>,
    /// The baseline pass ran (the first round): later files go the normal
    /// way, whatever their mtime.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    baseline_done: bool,
    /// Files the baseline pass booked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline_count: Option<u64>,
}

impl State {
    /// The state in `p`: empty when there is no file; an error when the file
    /// cannot be read or is not a state (the importer ends with exit code 2
    /// rather than start over and upload everything again).
    fn read(p: &Path) -> Result<State, String> {
        match std::fs::read(p) {
            Ok(b) => serde_json::from_slice(&b).map_err(|e| format!("state file {}: {e}", p.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(State::default()),
            Err(e) => Err(format!("state file {}: {e}", p.display())),
        }
    }

    /// Whether the pause still holds at `now`.
    fn pause_holds(&self, now: i64) -> bool {
        self.paused_until.is_some_and(|t| now < t)
    }

    fn end_pause(&mut self) {
        self.paused_until = None;
        self.paused_why.clear();
    }

    #[cfg(test)]
    fn load(p: &Path) -> State {
        State::read(p).unwrap()
    }
    fn save(&self, p: &Path) -> std::io::Result<()> {
        write_private(p, &serde_json::to_vec_pretty(self)?)
    }
}

struct Args {
    dir: PathBuf,
    /// The scanner's channel (`--channel`, formerly `--source`).
    channel: String,
    server: String,
    token_file: PathBuf,
    state: PathBuf,
    receipt: Option<PathBuf>,
    watch: Option<u64>,
    settle: u64,
    max: usize,
    max_uploads: usize,
    dry_run: bool,
    /// The version of dms, which names the channel's parameter; none in a
    /// dry run (and in tests that send `channel`).
    dms: Option<Watch>,
    /// The parameter name last logged.
    said: std::cell::Cell<&'static str>,
    /// `--baseline-before` (seconds since 1970).
    baseline_before: Option<i64>,
    /// `--no-names`: stderr names a file by a token, not by its path.
    no_names: bool,
}

impl Args {
    /// How stderr names the file at `rel` (relative to `--dir`): its path,
    /// or with `--no-names` `f:` and the first 12 hex digits of the SHA-256
    /// of the path (stable, and the same for the same path).
    fn label(&self, rel: &str) -> String {
        if self.no_names {
            format!("f:{}", &idempotency_key(&[rel])[..12])
        } else {
            rel.to_string()
        }
    }

    /// A text from dms or the system about the file at `rel` (a note, an
    /// error), with `--no-names` its relative path and its file name
    /// replaced by [`Args::label`]; a file name shorter than four
    /// characters stays (it would match too much).
    fn scrub(&self, rel: &str, text: &str) -> String {
        if !self.no_names {
            return text.to_string();
        }
        let label = self.label(rel);
        let mut out = if rel.chars().count() >= 4 { text.replace(rel, &label) } else { text.to_string() };
        if let Some(name) = Path::new(rel).file_name().map(|n| n.to_string_lossy().into_owned()).filter(|n| n.chars().count() >= 4 && n != rel) {
            out = out.replace(&name, &label);
        }
        out
    }
}

/// The log line of a handled file.
fn file_line(a: &Args, rel: &str, e: &Entry) -> String {
    format!("{}: {:?} {} bytes {}", a.label(rel), e.status, e.size, a.scrub(rel, &e.note))
}

/// Exit code of a lock held by another run on the state file: try later
/// (as `EX_TEMPFAIL`), unlike a state file that is not usable (2).
const EXIT_LOCKED: i32 = 75;

/// The exit code of a failed [`StateLock::take`].
fn lock_exit(msg: &str) -> i32 {
    if msg.starts_with("another importer works on") {
        EXIT_LOCKED
    } else {
        2
    }
}

/// Days since 1970-01-01 of a date of the proleptic Gregorian calendar.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `YYYY-MM-DD` (00:00 UTC) or RFC 3339 (`YYYY-MM-DDTHH:MM:SS[.frac](Z|±HH:MM)`)
/// as seconds since 1970.
fn parse_date(v: &str) -> Option<i64> {
    let b = v.trim().as_bytes();
    let num = |r: std::ops::Range<usize>| -> Option<i64> { b.get(r).filter(|d| d.iter().all(u8::is_ascii_digit))?.iter().try_fold(0i64, |n, d| Some(n * 10 + i64::from(d - b'0'))) };
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let (y, m, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let days_in = [31, if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 { 29 } else { 28 }, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if !(1..=12).contains(&m) || d < 1 || d > days_in[(m - 1) as usize] {
        return None;
    }
    let day = days_from_civil(y, m, d) * 86_400;
    if b.len() == 10 {
        return Some(day);
    }
    if !matches!(b[10], b'T' | b't' | b' ') || b.len() < 20 || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (hh, mi, ss) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if hh > 23 || mi > 59 || ss > 60 {
        return None;
    }
    let mut i = 19;
    if b[i] == b'.' {
        i += 1;
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return None;
        }
    }
    let offset = match b.get(i..)? {
        [b'Z' | b'z'] => 0,
        [sign @ (b'+' | b'-'), _, _, b':', _, _] => {
            let (oh, om) = (num(i + 1..i + 3)?, num(i + 4..i + 6)?);
            if oh > 23 || om > 59 {
                return None;
            }
            (oh * 3600 + om * 60) * if *sign == b'+' { 1 } else { -1 }
        }
        _ => return None,
    };
    Some(day + hh * 3600 + mi * 60 + ss - offset)
}

/// Seconds since 1970 as `YYYY-MM-DDTHH:MM:SSZ`.
fn fmt_utc(t: i64) -> String {
    let (days, secs) = (t.div_euclid(86_400), t.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", secs / 3600, secs % 3600 / 60, secs % 60)
}

/// The baseline of a run: `--baseline-before` counts only for a new state
/// file and is kept there; with an existing state file the flag must name
/// the same time or be left out (a timer keeps one command line).
fn baseline_of(state_exists: bool, stored: Option<i64>, flag: Option<i64>, now: i64) -> Result<Option<i64>, String> {
    if !state_exists {
        if let Some(f) = flag.filter(|f| *f > now) {
            return Err(format!("--baseline-before {} lies in the future; give a time up to now", fmt_utc(f)));
        }
        return Ok(flag);
    }
    match (stored, flag) {
        (_, None) => Ok(stored),
        (Some(s), Some(f)) if s == f => Ok(stored),
        (Some(s), Some(f)) => Err(format!("--baseline-before {} differs from {} the state file was started with; give the same value or none", fmt_utc(f), fmt_utc(s))),
        (None, Some(_)) => Err("--baseline-before counts only for a new state file, and this one was started without it; leave the flag out or use a new state file".into()),
    }
}

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The error id of a pause message (`HTTP 409 dms.channel_paused: …` →
/// `dms.channel_paused`), for the state and the JSON line.
fn pause_id(m: &str) -> String {
    m.split(':').next().and_then(|h| h.split_whitespace().last()).unwrap_or("").to_string()
}

/// After a round that began with a probe due: whether the pause is over
/// because no probe could go (the file left the folder or changed in the
/// meantime, or `--max 0`), so that a pause never holds forever.
fn pause_over_after_round(probe_at_start: bool, attempted: bool, ended_early: bool) -> bool {
    probe_at_start && !attempted && !ended_early
}

fn die(msg: &str) -> ! {
    eprintln!("i3cm-scan: {msg}");
    std::process::exit(if i3cm_token::no_token() { i3cm_token::EXIT_NO_TOKEN } else { 2 })
}

/// The client for the core: the timer reads the token file again while the
/// run lasts, and the run's first request acknowledges the token. Ends with
/// exit code 4 when no token is accepted.
fn start_client(server: &str, token_file: &Path) -> Client {
    let c = Client::from_token_file(server, token_file).unwrap_or_else(|e| die(&format!("token file: {e}")));
    c.acknowledge();
    if c.no_token_left() {
        std::process::exit(i3cm_token::EXIT_NO_TOKEN);
    }
    c
}

fn parse_args(v: &[String]) -> Result<Args, String> {
    let mut a = Args {
        dir: PathBuf::new(),
        channel: String::new(),
        server: String::new(),
        token_file: PathBuf::new(),
        state: PathBuf::new(),
        receipt: None,
        watch: None,
        settle: 30,
        max: usize::MAX,
        max_uploads: MAX_UPLOADS,
        dry_run: false,
        dms: None,
        said: std::cell::Cell::new(""),
        baseline_before: None,
        no_names: false,
    };
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).cloned().unwrap_or_default();
        let num = |s: &str| s.parse::<u64>().map_err(|_| format!("{} needs a number", v[i]));
        let mut step = 2;
        match v[i].as_str() {
            "--dir" => a.dir = val.into(),
            "--channel" | "--source" => {
                if v[i] == "--source" {
                    eprintln!("i3cm-scan: --source is the former name of --channel; use --channel");
                }
                if !a.channel.is_empty() && a.channel != val {
                    return Err(format!("--channel and --source name different channels ({} and {val}); give one", a.channel));
                }
                a.channel = val;
            }
            "--server" => a.server = val.trim_end_matches('/').into(),
            "--token-file" => a.token_file = val.into(),
            "--state" => a.state = val.into(),
            "--receipt" => a.receipt = Some(val.into()),
            "--readonly" => {
                a.receipt = None;
                step = 1;
            }
            "--watch" => a.watch = Some(num(&val)?.max(5)),
            "--settle" => a.settle = num(&val)?,
            "--max" => a.max = num(&val)? as usize,
            "--max-uploads" => a.max_uploads = num(&val)?.max(1) as usize,
            "--dry-run" => {
                a.dry_run = true;
                step = 1;
            }
            "--no-names" => {
                a.no_names = true;
                step = 1;
            }
            "--baseline-before" => a.baseline_before = Some(parse_date(&val).ok_or_else(|| format!("--baseline-before needs YYYY-MM-DD or an RFC 3339 time, not {val:?}"))?),
            o => return Err(format!("unknown argument {o}")),
        }
        i += step;
    }
    if a.dir.as_os_str().is_empty() || a.state.as_os_str().is_empty() || a.channel.is_empty() {
        return Err("--dir, --channel and --state are required".into());
    }
    if !a.dry_run && (a.server.is_empty() || a.token_file.as_os_str().is_empty()) {
        return Err("--server and --token-file are required unless --dry-run".into());
    }
    if let Some(r) = &a.receipt {
        if r.starts_with(&a.dir) {
            return Err("--receipt must lie outside --dir".into());
        }
    }
    Ok(a)
}

/// Files the scanner is still writing or that are not documents.
fn ignored(name: &str) -> bool {
    let l = name.to_ascii_lowercase();
    l.starts_with('.') || l.starts_with('~') || l.ends_with(".tmp") || l.ends_with(".part") || l.ends_with(".crdownload") || l == "thumbs.db"
}

/// Media type from the first bytes, else from the extension; `None` when
/// neither is known. Content wins over a wrong extension.
fn media_type(name: &str, head: &[u8]) -> Option<&'static str> {
    if head.starts_with(b"%PDF") {
        return Some("application/pdf");
    }
    if head.starts_with(b"II*\0") || head.starts_with(b"MM\0*") {
        return Some("image/tiff");
    }
    if head.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Some("image/jpeg");
    }
    if head.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Some("image/png");
    }
    if head.len() >= 12 && &head[..4] == b"RIFF" && &head[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    if head.starts_with(b"GIF8") {
        return Some("image/gif");
    }
    if head.starts_with(b"BM") && name.to_ascii_lowercase().ends_with(".bmp") {
        return Some("image/bmp");
    }
    let ext = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase()).unwrap_or_default();
    let zip = head.starts_with(b"PK\x03\x04");
    let ole = head.starts_with(&[0xD0, 0xCF, 0x11, 0xE0]);
    Some(match ext.as_str() {
        "docx" if zip => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" if zip => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" if zip => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "odt" if zip => "application/vnd.oasis.opendocument.text",
        "ods" if zip => "application/vnd.oasis.opendocument.spreadsheet",
        "odp" if zip => "application/vnd.oasis.opendocument.presentation",
        "doc" if ole => "application/msword",
        "xls" if ole => "application/vnd.ms-excel",
        "ppt" if ole => "application/vnd.ms-powerpoint",
        "rtf" if head.starts_with(b"{\\rtf") => "application/rtf",
        "txt" => "text/plain",
        "md" => "text/markdown",
        "csv" => "text/csv",
        "html" | "htm" => "text/html",
        _ => return None,
    })
}

fn mtime_of(m: &std::fs::Metadata) -> i64 {
    m.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_secs() as i64).unwrap_or(0)
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

/// All files under `dir`, relative paths, sorted; hidden and temporary ones
/// and their directories left out. Symlinks are not followed.
fn walk(dir: &Path) -> Vec<String> {
    fn go(base: &Path, d: &Path, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(d) else { return };
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if ignored(&name) {
                continue;
            }
            let Ok(ft) = e.file_type() else { continue };
            let p = e.path();
            if ft.is_dir() {
                go(base, &p, out);
            } else if ft.is_file() {
                if let Ok(rel) = p.strip_prefix(base) {
                    out.push(rel.to_string_lossy().into_owned());
                }
            }
        }
    }
    let mut out = Vec::new();
    go(dir, dir, &mut out);
    out.sort();
    out
}

/// Whether a file needs work now: new, changed, or failed before. A file
/// whose last change is younger than `settle` seconds waits.
/// A due file whose entry settled with content (imported, duplicate,
/// baseline) and whose size or mtime changed: when its SHA-256 is the one
/// stored, it was only touched.
fn touched_candidate(p: &Entry, size: u64, mtime: i64) -> bool {
    (p.size != size || p.mtime != mtime) && matches!(p.status, Status::Imported | Status::Duplicate | Status::Baseline) && !p.sha256.is_empty()
}

fn due(prev: Option<&Entry>, size: u64, mtime: i64, now: i64, settle: u64) -> bool {
    if now - mtime < settle as i64 {
        return false;
    }
    match prev {
        None => true,
        Some(e) if e.size != size || e.mtime != mtime => true,
        Some(e) => matches!(e.status, Status::Failed | Status::Pending) && e.retry_at.is_none_or(|t| now >= t),
    }
}

enum Outcome {
    Done(Entry),
    /// Network or server, or the account's staging space is full: stop this
    /// round. The entry keeps its ticket or its open session for the next.
    Infra(String, Entry),
    /// Token or rights: stop the drone; the entry keeps what it holds.
    Stop(String, Entry),
    /// The channel is paused: this round ends, the entry waits with its
    /// ticket.
    Wait(String, Entry),
}

/// The key of the map of documents by content: channel and SHA-256, so a
/// document of another channel never matches.
fn twin_key(channel: &str, sha: &str) -> String {
    format!("{channel}\n{sha}")
}

/// Imports one file. `keep` saves an entry before the call that may not
/// come back: a ticket is in the state file as soon as the upload gave it.
#[allow(clippy::too_many_arguments)]
fn import_one(c: &Client, a: &Args, path: &Path, size: u64, mtime: i64, prev: Option<&Entry>, now: i64, twins: &BTreeMap<String, String>, keep: &mut dyn FnMut(&Entry)) -> Outcome {
    let mut head = [0u8; 16];
    let n = std::fs::File::open(path).and_then(|mut f| f.read(&mut head)).unwrap_or(0);
    let name = path.file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
    let base = Entry::new(size, mtime, Status::Skipped);
    if size == 0 {
        return Outcome::Done(Entry { note: "empty file".into(), ..base });
    }
    if size > MAX_FILE {
        return Outcome::Done(Entry { note: "larger than 16 GiB".into(), ..base });
    }
    let Some(mt) = media_type(&name, &head[..n]) else {
        return Outcome::Done(Entry { note: "unknown media type".into(), ..base });
    };
    let sha = match sha256_file(path) {
        Ok(s) => s,
        Err(e) => return Outcome::Done(Entry { status: Status::Failed, note: format!("read: {e}"), ..base }),
    };
    if a.dry_run {
        return Outcome::Done(Entry { sha256: sha, note: format!("dry run ({mt})"), ..base });
    }
    let mut e = Entry { sha256: sha.clone(), status: Status::Pending, ..base };
    match prev {
        // The same content: what the last try holds goes on.
        Some(p) if p.sha256 == sha => {
            e.ticket = p.ticket.clone();
            e.upload = p.upload.clone();
            e.uploads = p.uploads.clone();
            e.protected = p.protected;
            e.conflicts = p.conflicts;
            e.refused = p.refused.clone();
        }
        Some(p) if p.ticket.is_some() => i3cm_tickets::forgotten("i3cm-scan", "the file changed", p.size),
        _ => {}
    }
    e.uploads.retain(|t| now - t < DAY);
    e.refused.retain(|t| now - t < DAY);
    // a document of the same content from another file of this state
    let twin = twins.get(&twin_key(&a.channel, &sha)).map(String::as_str);
    // one key per channel and content, whatever an earlier version noted
    let key = idempotency_key(&["i3cm-scan", "v1", &a.channel, &sha]);
    let mut renewed = false;
    loop {
        if e.ticket.is_none() {
            if e.uploads.len() >= a.max_uploads {
                e.retry_at = Some(e.uploads[0] + DAY);
                e.note = format!("{} uploads in 24 hours; deferred", e.uploads.len());
                return Outcome::Done(e);
            }
            let mut opened: Option<String> = None;
            let resume = e.upload.clone();
            // Every new upload counts, also one whose answer is lost, and the
            // count is saved before it starts: a crash loop cannot leave an
            // upload per start behind. Resuming a session adds no upload.
            if resume.is_none() {
                e.uploads.push(now);
                e.note = "uploading".into();
                keep(&e);
            }
            match c.upload(path, &sha, Some(mt), Some(&name), resume.as_deref(), &mut |id| opened = Some(id.to_string())) {
                Ok(u) => {
                    e.ticket = Some(u.ticket.into());
                    e.upload = None;
                    e.note.clear();
                    keep(&e);
                }
                Err(Error::Infra(m)) => {
                    i3cm_tickets::interrupted("i3cm-scan", &m, size);
                    // Nothing reached the core's store (no connection, or
                    // the core said it did not take it) and no session was
                    // opened: the try is taken back, so an outage does not
                    // use up the day's uploads. With a session open, the
                    // error may have come on a later part: the try counts.
                    if resume.is_none() && opened.is_none() && i3cm_tickets::nothing_stored(&m) {
                        e.uploads.pop();
                    }
                    e.upload = opened.or(resume);
                    e.note = "upload interrupted".into();
                    return Outcome::Infra(redact(&m), e);
                }
                Err(err @ Error::Auth { .. }) => {
                    if resume.is_none() {
                        e.uploads.pop();
                    }
                    return Outcome::Stop(redact(&err.to_string()), e);
                }
                Err(err) if FINAL_IDS.contains(&err.error_id()) => return Outcome::Done(e.settle(Status::Skipped, redact(&err.to_string()))),
                Err(err) => return Outcome::Done(e.fail(redact(&err.to_string()), a.max_uploads)),
            }
        }
        let ticket = e.ticket.clone().unwrap_or_default();
        let mut body = json!({"ticket": ticket.as_str(), "mediaType": mt, "filename": name});
        let sent = param(c, a);
        body[sent] = json!(a.channel);
        let refused = |e: Entry, status, err: &Error| {
            let note = redact(&err.to_string()).chars().take(400).collect::<String>();
            if status != Status::Failed {
                i3cm_tickets::forgotten("i3cm-scan", &format!("dms:import refused ({})", err.error_id()), size);
                return Outcome::Done(e.settle(status, note));
            }
            // a failed file keeps its ticket for the next try; a lasting
            // refusal is tried `--max-uploads` times a day, as an upload
            let mut f = e.fail(note, a.max_uploads);
            f.refused.push(now);
            if f.refused.len() >= a.max_uploads {
                f.retry_at = Some(f.retry_at.unwrap_or(0).max(f.refused[0] + DAY));
            }
            Outcome::Done(f)
        };
        let mut res = c.module_op("dms", "import", &body, &key, None);
        // dms refused the name of the channel's parameter (a version not
        // known, or one that does not say what it takes): the version is
        // read again, and the call goes once more with the other name under
        // the same key (the refused call left it free). Refused again, as
        // any refusal.
        if name_refused(&res, sent) {
            let other = other_name(sent);
            let line = a.dms.as_ref().map_or_else(|| "dms version not watched".to_string(), |w| w.reread(c).line());
            let shown = path.strip_prefix(&a.dir).map_or_else(|_| a.label(&name), |r| a.label(&r.to_string_lossy()));
            eprintln!("i3cm-scan: {shown}: dms refused the channel as `{sent}` (dms.bad_params, {line}); once more as `{other}`");
            if let Some(o) = body.as_object_mut() {
                o.remove(sent);
            }
            body[other] = json!(a.channel);
            res = c.module_op("dms", "import", &body, &key, None);
        }
        let protected = std::mem::take(&mut e.protected);
        return match res {
            Ok(r) => {
                let mut done = e.settle(Status::Imported, if r.replay { "replay" } else { "" });
                done.document = r.body.get("id").and_then(|x| x.as_str()).map(String::from);
                done.duplicate_of = r.body.get("duplicateOf").and_then(|x| x.as_str()).map(String::from);
                Outcome::Done(done)
            }
            // A protected room (400 up to kernel 0.13.0-beta.6, 403 from
            // beta.7; never a refusal of rights): nothing booked, nothing counted; the ticket
            // stays, the same body goes again after a wait.
            Err(err) if err.error_id() == PROTECTED => {
                e.protected = protected + 1;
                e.retry_at = Some(now + protected_wait(e.protected));
                e.note = "room.protected; the same import again later".into();
                Outcome::Done(e)
            }
            // A paused channel (class `wait`): no attempt, the same body
            // under the same key after a wait; the round ends.
            Err(err) if err.error_id() == PAUSED => {
                e.protected = protected;
                e.retry_at = Some(now + PAUSED_WAIT);
                e.note = format!("{PAUSED}; the same import again later");
                Outcome::Wait(redact(&err.to_string()), e)
            }
            // The configured channel cannot take anything (class `stop`).
            Err(err) if CHANNEL_STOP.contains(&err.error_id()) => Outcome::Stop(redact(&err.to_string()), e),
            // Maybe running, maybe done: the same body comes again. So after
            // idempotency.in_progress, which the client gives back once its
            // own repeats are used up.
            Err(Error::Infra(m)) => Outcome::Infra(redact(&m), e),
            Err(err) if err.error_id() == "idempotency.in_progress" => Outcome::Infra(redact(&err.to_string()), e),
            Err(err @ Error::Auth { .. }) => Outcome::Stop(redact(&err.to_string()), e),
            Err(Error::Refused { error_id, params, .. }) if error_id == "dms.duplicate" => {
                i3cm_tickets::forgotten("i3cm-scan", "dms.duplicate", size);
                let mut done = e.settle(Status::Duplicate, "dms.duplicate");
                done.document = params.get("existing").and_then(|x| x.as_str()).map(String::from);
                Outcome::Done(done)
            }
            // The call failed and left its key free: a new upload, the same
            // key, once per round.
            Err(err) if i3cm_core_client::is_ticket_invalid(&err) => {
                i3cm_tickets::forgotten("i3cm-scan", "ticket.invalid", size);
                e.ticket = None;
                if renewed {
                    e.note = "ticket.invalid twice; next round".into();
                    return Outcome::Done(e);
                }
                renewed = true;
                continue;
            }
            // Another body under the key (the same content sent with another
            // ticket or name) succeeded, or still runs: the content is in
            // dms. The first time the same body goes once more after a short
            // wait; the second time the file is a duplicate (of the
            // document of another file of the state with this content, when
            // known) and its ticket goes. Never sent beyond that, see
            // [`CONFLICT_WAIT`].
            Err(err) if err.error_id() == "idempotency.conflict" => {
                if e.conflicts == 0 {
                    e.conflicts = 1;
                    e.retry_at = Some(now + CONFLICT_WAIT);
                    e.note = "idempotency.conflict; once more after a wait".into();
                    return Outcome::Done(e);
                }
                i3cm_tickets::forgotten("i3cm-scan", "idempotency.conflict twice, the content is in dms already", size);
                let mut done = e.settle(Status::Duplicate, "idempotency.conflict twice: the content is in dms under its key");
                done.document = twin.map(String::from);
                Outcome::Done(done)
            }
            Err(err) if FINAL_IDS.contains(&err.error_id()) => refused(e, Status::Skipped, &err),
            Err(err) => refused(e, Status::Failed, &err),
        };
    }
}

/// Moves an imported file into the receipt folder, keeping its relative path.
/// An existing file there is never overwritten: the name gets a suffix. See
/// [`move_noreplace`] for how a name that appears during the move is kept.
fn receipt(dir: &Path, rel: &str, to: &Path) -> std::io::Result<PathBuf> {
    let src = dir.join(rel);
    let first = to.join(rel);
    if let Some(p) = first.parent() {
        std::fs::create_dir_all(p)?;
    }
    let stem = Path::new(rel).file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
    let ext = Path::new(rel).extension().map(|e| format!(".{}", e.to_string_lossy())).unwrap_or_default();
    let mut dst = first.clone();
    let mut n = 1;
    loop {
        // `symlink_metadata`, not `exists`: a dangling link is a taken name too.
        if dst.symlink_metadata().is_err() {
            match move_noreplace(&src, &dst) {
                Ok(()) => return Ok(dst),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        dst = first.with_file_name(format!("{stem}.{n}{ext}"));
        n += 1;
    }
}

/// Renames `src` to `dst` unless `dst` exists (error `AlreadyExists`).
///
/// On Linux this is one atomic `renameat2` with `RENAME_NOREPLACE`, which needs
/// no rights on the file itself. Where the kernel or the file system does not
/// offer it, the file is linked under the new name (which fails if the name is
/// taken) and the old name removed. Where links are refused as well (a file
/// system without links, or a file of another owner under
/// `fs.protected_hardlinks`), it is renamed after the caller's name check; a
/// file appearing in that short moment could be replaced, and a log line says
/// so once.
fn move_noreplace(src: &Path, dst: &Path) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        match renameat2_noreplace(src, dst) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Err(e),
            Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL) | Some(libc::ENOSYS) | Some(libc::ENOTSUP)) => {}
            Err(e) => return Err(e),
        }
    }
    match std::fs::hard_link(src, dst) {
        Ok(()) => {
            if let Err(e) = std::fs::remove_file(src) {
                // Leave no second copy behind: the move failed as a whole.
                let _ = std::fs::remove_file(dst);
                return Err(e);
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(e),
        Err(_) => {
            static SAID: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
            if !SAID.swap(true, std::sync::atomic::Ordering::Relaxed) {
                eprintln!("i3cm-scan: the receipt folder takes no atomic move here; files are renamed after a name check");
            }
            std::fs::rename(src, dst)
        }
    }
}

#[cfg(target_os = "linux")]
fn renameat2_noreplace(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    const RENAME_NOREPLACE: libc::c_uint = 1;
    let c = |p: &Path| std::ffi::CString::new(p.as_os_str().as_bytes()).map_err(|_| std::io::Error::from(std::io::ErrorKind::InvalidInput));
    let (s, d) = (c(src)?, c(dst)?);
    // SAFETY: both strings are valid and NUL-terminated for the whole call.
    let r = unsafe { libc::syscall(libc::SYS_renameat2, libc::AT_FDCWD, s.as_ptr(), libc::AT_FDCWD, d.as_ptr(), RENAME_NOREPLACE) };
    if r == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// `rename` only works within one file system; checked at start.
fn same_filesystem(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(x), Ok(y)) => x.dev() == y.dev(),
        _ => false,
    }
}

struct RoundResult {
    counts: BTreeMap<String, u64>,
    stopped: Option<String>,
    infra: Option<String>,
    /// The channel is paused (`dms.channel_paused`).
    paused: Option<String>,
    /// The baseline pass of this round: still open, and the old files it
    /// could not read.
    baseline: Option<(bool, u64)>,
}

/// SHA-256 of a file for the baseline pass (tests can make a file
/// unreadable here).
fn baseline_hash(p: &Path) -> std::io::Result<String> {
    #[cfg(test)]
    if tests::UNREADABLE.with(|u| u.borrow().iter().any(|n| p.ends_with(n))) {
        return Err(std::io::Error::other("unreadable (test)"));
    }
    sha256_file(p)
}

/// The baseline pass of a state started with `--baseline-before`, at the
/// start of each round while it is open: every file not in the state yet
/// whose mtime lies before the baseline is booked `baseline` with its
/// size, mtime and SHA-256 (read once, so a later touch without new
/// content is known), nothing sent. The state is saved every 1,000 files,
/// so a run that is killed goes on where it stopped. A file that cannot
/// be read, or has not settled, keeps the pass open for the next run (and
/// is not imported meanwhile, see [`round`]); otherwise the pass closes,
/// and files that come later go the normal way, also with an older mtime
/// (a copy that kept it). A dry run books in memory only. The count of
/// this run, when the pass ran.
fn baseline_pass(a: &Args, state: &mut State, files: &[String], t: i64) -> Option<BaselineRun> {
    let before = state.baseline_before.filter(|_| !state.baseline_done)?;
    let save = |state: &State| {
        if !a.dry_run {
            if let Err(e) = state.save(&a.state) {
                die(&format!("cannot save state: {e}"));
            }
        }
    };
    let (mut n, mut unreadable, mut unsettled) = (0u64, Vec::new(), 0u64);
    for rel in files {
        if state.files.contains_key(rel) {
            continue;
        }
        let path = a.dir.join(rel);
        let Ok(m) = std::fs::metadata(&path) else {
            unreadable.push(rel.as_str());
            continue;
        };
        let (size, mtime) = (m.len(), mtime_of(&m));
        if mtime >= before {
            continue;
        }
        if !due(None, size, mtime, t, a.settle) {
            unsettled += 1;
            continue;
        }
        let Ok(sha) = baseline_hash(&path) else {
            unreadable.push(rel.as_str());
            continue;
        };
        state.files.insert(rel.clone(), Entry { sha256: sha, note: format!("before {}", fmt_utc(before)), ..Entry::new(size, mtime, Status::Baseline) });
        n += 1;
        state.baseline_count = Some(state.baseline_count.unwrap_or(0) + 1);
        if n.is_multiple_of(1000) {
            eprintln!("i3cm-scan: baseline: {n} files booked so far");
            save(state);
        }
    }
    let dry = if a.dry_run { " (dry run: nothing written)" } else { "" };
    eprintln!("i3cm-scan: baseline pass: {n} files modified before {} booked as baseline, not uploaded{dry}", fmt_utc(before));
    if !unreadable.is_empty() {
        eprintln!("i3cm-scan: WARNING: {}; the baseline pass stays open and tries them again next run (repair or remove them to close it)", unreadable_line(a, &unreadable));
    }
    if unsettled > 0 {
        eprintln!("i3cm-scan: {unsettled} old files are still changing; the baseline pass stays open and takes them next run");
    }
    state.baseline_done = unreadable.is_empty() && unsettled == 0;
    if state.baseline_done {
        eprintln!("i3cm-scan: the baseline pass is done: {} files in all", state.baseline_count.unwrap_or(0));
    }
    save(state);
    Some(BaselineRun { booked: n, open: !state.baseline_done, unreadable: unreadable.len() as u64 })
}

/// What a baseline pass came to in a round.
struct BaselineRun {
    booked: u64,
    open: bool,
    unreadable: u64,
}

/// The old files the baseline pass could not read, by [`Args::label`]: at
/// most ten, then how many more.
fn unreadable_line(a: &Args, rels: &[&str]) -> String {
    let shown: Vec<String> = rels.iter().take(10).map(|r| a.label(r)).collect();
    let more = if rels.len() > 10 { format!(" and {} more", rels.len() - 10) } else { String::new() };
    format!("{} old files could not be read: {}{more}", rels.len(), shown.join(", "))
}

fn round(c: Option<&Client>, a: &Args, state: &mut State) -> RoundResult {
    let mut res = RoundResult { counts: BTreeMap::new(), stopped: None, infra: None, paused: None, baseline: None };
    let (mut last_failure, mut streak): (Option<String>, u32) = (None, 0);
    let t = now();
    let mut done = 0usize;
    // content → document, of the files imported before (a conflict under
    // the content's key from another file ends as its duplicate)
    let mut twins: BTreeMap<String, String> = state.files.values().filter(|e| matches!(e.status, Status::Imported | Status::Duplicate) && !e.sha256.is_empty()).filter_map(|e| e.document.clone().map(|d| (twin_key(if state.source.is_empty() { &a.channel } else { &state.source }, &e.sha256), d))).collect();
    // A pause (kept in the state) holds until its wait is over: no file at
    // all. After it, only a file that holds a ticket goes first (the probe);
    // any answer to it other than a new pause ends the pause. Without such a
    // file the pause is over. A dry run ignores it.
    let files = walk(&a.dir);
    if let Some(b) = baseline_pass(a, state, &files, t) {
        res.counts.insert("baseline".into(), b.booked);
        res.baseline = Some((b.open, b.unreadable));
    }
    let mut paused = !a.dry_run && state.paused_until.is_some();
    if paused && state.pause_holds(t) {
        let left = state.paused_until.unwrap_or(t) - t;
        eprintln!("i3cm-scan: the channel takes nothing for now ({}); no file goes before {left} s have passed", state.paused_why);
        res.paused = Some(state.paused_why.clone());
        return res;
    }
    let holds = |rel: &str| -> Option<bool> {
        let m = std::fs::metadata(a.dir.join(rel)).ok()?;
        let (size, mtime) = (m.len(), mtime_of(&m));
        let prev = state.files.get(rel);
        due(prev, size, mtime, t, a.settle).then(|| prev.is_some_and(|p| p.ticket.is_some() && p.size == size && p.mtime == mtime))
    };
    let probe_at_start = paused && files.iter().any(|r| holds(r) == Some(true));
    if paused && !probe_at_start {
        eprintln!("i3cm-scan: the wait of the pause is over and no file holds a ticket; the pause ends");
        state.end_pause();
        paused = false;
        if let Err(e) = state.save(&a.state) {
            die(&format!("cannot save state: {e}"));
        }
    }
    let mut attempted = false;
    for rel in files {
        if done >= a.max {
            break;
        }
        let path = a.dir.join(&rel);
        let Ok(m) = std::fs::metadata(&path) else { continue };
        let (size, mtime) = (m.len(), mtime_of(&m));
        let prev = state.files.get(&rel).cloned();
        if !due(prev.as_ref(), size, mtime, t, a.settle) {
            continue;
        }
        // the baseline pass is still open: an old file it did not book yet
        // waits for it, so no duplicate slips in
        if prev.is_none() && state.baseline_before.is_some_and(|b| !state.baseline_done && mtime < b) {
            continue;
        }
        // Touched, content unchanged (a new mtime, say): only size and mtime
        // change; sending it again would, after the key's 24 hours, store a
        // second document. No call, so also while paused.
        if let Some(p) = prev.as_ref().filter(|p| touched_candidate(p, size, mtime)) {
            if sha256_file(&path).is_ok_and(|sha| sha == p.sha256) {
                eprintln!("{}: touched, the content is unchanged; not sent again", a.label(&rel));
                state.files.insert(rel.clone(), Entry { size, mtime, ..p.clone() });
                if !a.dry_run {
                    if let Err(e) = state.save(&a.state) {
                        die(&format!("cannot save state: {e}"));
                    }
                }
                *res.counts.entry("touched".into()).or_default() += 1;
                continue;
            }
        }
        // while paused, files without a ticket are passed over before they
        // count against --max: the limit cannot crowd the probe out
        if paused && !prev.as_ref().is_some_and(|p| p.ticket.is_some() && p.size == size && p.mtime == mtime) {
            continue;
        }
        attempted |= paused;
        let client = match c {
            Some(c) => c,
            None => {
                // Dry run without a server.
                static DUMMY: std::sync::OnceLock<Client> = std::sync::OnceLock::new();
                DUMMY.get_or_init(|| Client::new("http://127.0.0.1:9", ""))
            }
        };
        let save = |state: &mut State, e: Entry| {
            state.files.insert(rel.clone(), e);
            if let Err(err) = state.save(&a.state) {
                die(&format!("cannot save state: {err}"));
            }
        };
        let out = {
            let mut keep = |e: &Entry| {
                if !a.dry_run {
                    save(state, e.clone());
                }
            };
            import_one(client, a, &path, size, mtime, prev.as_ref(), t, &twins, &mut keep)
        };
        let entry = match out {
            Outcome::Done(e) => e,
            Outcome::Infra(m, e) => {
                eprintln!("i3cm-scan: {}: server unreachable or the account's staging space full ({m}); round ends, state is saved", a.label(&rel), m = a.scrub(&rel, &m));
                save(state, e);
                res.infra = Some(a.scrub(&rel, &m));
                break;
            }
            Outcome::Stop(m, e) => {
                eprintln!("i3cm-scan: {}: refused ({m}); stopping, state is saved", a.label(&rel), m = a.scrub(&rel, &m));
                save(state, e);
                res.stopped = Some(m);
                break;
            }
            Outcome::Wait(m, e) => {
                eprintln!("i3cm-scan: {}: the channel is paused ({m}); round ends, the file goes again in {} minutes with the same ticket", a.label(&rel), PAUSED_WAIT / 60, m = a.scrub(&rel, &m));
                *res.counts.entry("pending".into()).or_default() += 1;
                state.paused_until = Some(t + PAUSED_WAIT);
                state.paused_why = pause_id(&m);
                save(state, e);
                res.paused = Some(state.paused_why.clone());
                break;
            }
        };
        done += 1;
        eprintln!("{}", file_line(a, &rel, &entry));
        *res.counts.entry(format!("{:?}", entry.status).to_lowercase()).or_default() += 1;
        let failed = (entry.status == Status::Failed).then(|| entry.note.split(':').take(2).collect::<Vec<_>>().join(":"));
        streak = if failed.is_some() && failed == last_failure { streak + 1 } else if failed.is_some() { 1 } else { 0 };
        last_failure = failed;
        let finished = matches!(entry.status, Status::Imported | Status::Duplicate);
        if paused {
            // the channel answered for the probe (not paused): the pause is over
            state.end_pause();
            paused = false;
        }
        if a.dry_run {
            continue;
        }
        if finished {
            if let Some(r) = &a.receipt {
                if let Err(e) = receipt(&a.dir, &rel, r) {
                    eprintln!("i3cm-scan: {}: imported, but cannot move to the receipt folder: {e}", a.label(&rel), e = a.scrub(&rel, &e.to_string()));
                }
            }
        }
        if let (true, Some(d)) = (finished && !entry.sha256.is_empty(), &entry.document) {
            twins.entry(twin_key(&a.channel, &entry.sha256)).or_insert_with(|| d.clone());
        }
        state.files.insert(rel, entry);
        if let Err(e) = state.save(&a.state) {
            die(&format!("cannot save state: {e}"));
        }
        if streak >= SAME_FAILURE_STOP {
            let m = format!("{streak} files in a row failed the same way");
            eprintln!("i3cm-scan: {m}; stopping, state is saved");
            res.stopped = Some(m);
            break;
        }
    }
    if pause_over_after_round(probe_at_start, attempted, res.stopped.is_some() || res.infra.is_some() || res.paused.is_some()) && state.paused_until.is_some() {
        eprintln!("i3cm-scan: no file that holds a ticket went in this round; the pause ends");
        state.end_pause();
        if let Err(e) = state.save(&a.state) {
            die(&format!("cannot save state: {e}"));
        }
    }
    res
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.first().map(String::as_str) == Some("--version") {
        println!("i3cm-scan {VERSION}");
        return;
    }
    let a = parse_args(&argv).unwrap_or_else(|e| die(&e));
    eprintln!("i3cm-scan {VERSION}");
    if !a.dir.is_dir() {
        die(&format!("{} is not a directory", a.dir.display()));
    }
    if let Some(r) = &a.receipt {
        if a.dry_run && !r.exists() {
            eprintln!("i3cm-scan: dry run: the receipt folder {} does not exist; a real run creates it", r.display());
        } else {
            std::fs::create_dir_all(r).unwrap_or_else(|e| die(&format!("receipt folder: {e}")));
        }
        if r.exists() && !same_filesystem(&a.dir, r) {
            die("--receipt must be on the same file system as --dir (files are moved, not copied)");
        }
    }
    let _lock = StateLock::take(&a.state).unwrap_or_else(|e| {
        eprintln!("i3cm-scan: {e}");
        std::process::exit(lock_exit(&e))
    });
    let exists = a.state.exists();
    let mut state = State::read(&a.state).unwrap_or_else(|e| die(&e));
    if !state.source.is_empty() && state.source != a.channel {
        die("state file belongs to another channel; use a new state file");
    }
    match baseline_of(exists, state.baseline_before, a.baseline_before, now()) {
        Ok(b) => state.baseline_before = b,
        Err(e) => die(&e),
    }
    if !a.dry_run && a.watch.is_none() && state.pause_holds(now()) {
        // a single run while the channel takes nothing: no request, no upload
        let left = state.paused_until.unwrap_or(0) - now();
        eprintln!("i3cm-scan: channel {}: the channel takes nothing for now ({}); no file goes before {left} s have passed", a.channel, state.paused_why);
        println!(
            "{}",
            json!({"dir": a.dir, "channel": a.channel, "source": a.channel, "counts": {}, "files_known": state.files.len(),
                   "stopped": false, "infra": null, "paused": state.paused_why})
        );
        return;
    }
    let client = if a.dry_run {
        None
    } else {
        Some(start_client(&a.server, &a.token_file))
    };
    state.source = a.channel.clone();
    let mut a = a;
    if let Some(c) = &client {
        a.dms = Some(Watch::new(i3cm_dms_version::read_at_start(c, 4, Duration::from_secs(5))).named("i3cm-scan"));
    }
    let a = a;
    let sends = match &a.dms {
        Some(w) => {
            let (name, why) = channel_param(&w.last());
            a.said.set(name);
            format!("sends the channel as `{name}` ({why})")
        }
        None => "dry run".into(),
    };
    eprintln!("i3cm-scan: {} into channel {}; {sends}", a.dir.display(), a.channel);
    let mut first = true;
    loop {
        if let Some(c) = client.as_ref().filter(|_| !first) {
            // the acknowledgement of a later round: decide a pending token change
            c.acknowledge_pending();
        }
        first = false;
        let r = round(client.as_ref(), &a, &mut state);
        let mut line = json!({"dir": a.dir, "channel": a.channel, "source": a.channel, "counts": r.counts, "files_known": state.files.len(),
                   "stopped": r.stopped.is_some(), "infra": r.infra, "paused": r.paused});
        if let Some((open, unreadable)) = r.baseline.filter(|(open, n)| *open || *n > 0) {
            line["baseline_open"] = json!(open);
            line["unreadable"] = json!(unreadable);
        }
        println!("{line}");
        if r.stopped.is_some() {
            // the state is saved; 4 when no token is accepted any more
            std::process::exit(if i3cm_token::no_token() { i3cm_token::EXIT_NO_TOKEN } else { 1 });
        }
        match a.watch {
            Some(s) => std::thread::sleep(Duration::from_secs(s)),
            None => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        /// File names the baseline pass cannot read in this test thread.
        pub(super) static UNREADABLE: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    use i3cm_core_client::mock::Mock;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("scan-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn args(dir: &Path, state: &Path, server: &str) -> Args {
        parse_args(&[
            "--dir".into(), dir.to_string_lossy().into(),
            "--channel".into(), "src1".into(),
            "--server".into(), server.into(),
            "--token-file".into(), "/dev/null".into(),
            "--state".into(), state.to_string_lossy().into(),
            "--settle".into(), "0".into(),
        ])
        .unwrap()
    }

    fn client(m: &Mock) -> Client {
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        c
    }

    #[test]
    fn media_type_prefers_content() {
        assert_eq!(media_type("scan.jpg", b"%PDF-1.7"), Some("application/pdf"));
        assert_eq!(media_type("a.tif", b"II*\0rest"), Some("image/tiff"));
        assert_eq!(media_type("a.docx", b"PK\x03\x04xx"), Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document"));
        assert_eq!(media_type("a.docx", b"not a zip"), None);
        assert_eq!(media_type("notes.txt", b"hello"), Some("text/plain"));
        assert_eq!(media_type("blob.bin", b"\0\0\0"), None);
    }

    #[test]
    fn temp_and_hidden_files_are_ignored() {
        for n in [".DS_Store", "~$doc.docx", "scan.pdf.part", "x.tmp", "Thumbs.db"] {
            assert!(ignored(n), "{n}");
        }
        assert!(!ignored("Scan 001.pdf"));
    }

    #[test]
    fn due_waits_for_settle_and_retries_failed() {
        let e = |status| Entry::new(10, 100, status);
        assert!(!due(None, 10, 100, 110, 30), "still being written");
        assert!(due(None, 10, 100, 200, 30));
        assert!(!due(Some(&e(Status::Imported)), 10, 100, 200, 30));
        assert!(due(Some(&e(Status::Failed)), 10, 100, 200, 30));
        let failed_waiting = Entry { retry_at: Some(500), ..e(Status::Failed) };
        assert!(!due(Some(&failed_waiting), 10, 100, 499, 30) && due(Some(&failed_waiting), 10, 100, 500, 30), "failed waits at its limit");
        assert!(due(Some(&e(Status::Imported)), 11, 100, 200, 30), "changed file");
        let waiting = Entry { retry_at: Some(500), ..e(Status::Pending) };
        assert!(!due(Some(&waiting), 10, 100, 499, 30) && due(Some(&waiting), 10, 100, 500, 30), "pending waits for its time");
        assert!(due(Some(&e(Status::Pending)), 10, 100, 200, 30), "a pending ticket goes again");
    }

    #[test]
    fn receipt_must_be_outside() {
        let r = parse_args(&["--dir".into(), "/in".into(), "--source".into(), "s".into(), "--state".into(), "/s".into(), "--receipt".into(), "/in/done".into(), "--dry-run".into()]);
        assert!(r.is_err());
    }

    #[test]
    fn imports_then_skips_and_books_duplicates() {
        let m = Mock::start();
        let dir = tmp("run");
        let st = tmp("run-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
        std::fs::write(dir.join("c.bin"), b"\0\0\0").unwrap();
        std::fs::write(dir.join(".hidden.pdf"), b"%PDF").unwrap();
        let a = args(&dir, &st, &m.base());
        let c = client(&m);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&2));
        assert_eq!(r.counts.get("skipped"), Some(&1));
        assert_eq!(state.files["a.pdf"].document.as_deref(), Some("doc1"));
        // The import call carries media type, file name and channel.
        let imports: Vec<String> = m.log().into_iter().filter(|l| l.contains("/ops/import")).collect();
        assert_eq!(imports.len(), 2);
        let b: serde_json::Value = serde_json::from_slice(&m.bodies("POST /v1/modules/dms/ops/import")[0]).unwrap();
        assert_eq!((b["mediaType"].as_str(), b["filename"].as_str(), b["channel"].as_str()), (Some("application/pdf"), Some("a.pdf"), Some("src1")));
        assert!(b.get("source").is_none(), "never both names");
        assert!(b.get("upload").is_none());
        assert_eq!(m.assembled(b["ticket"].as_str().unwrap()), b"%PDF-1.4 a");
        // Second round: nothing new.
        let r = round(Some(&c), &a, &mut State::load(&st));
        assert!(r.counts.is_empty(), "{:?}", r.counts);
        // A fresh state: the module says duplicate; booked as done.
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.duplicate","params":{}}"#, false);
        let mut fresh = State::default();
        let (r, said) = i3cm_tickets::capture(|| round(Some(&c), &a, &mut fresh));
        assert_eq!(r.counts.get("duplicate"), Some(&2));
        assert_eq!(said, ["i3cm-scan: ticket forgotten: dms.duplicate; 10 bytes", "i3cm-scan: ticket forgotten: dms.duplicate; 10 bytes"]);
        assert!(dir.join("a.pdf").exists(), "read-only: the folder is untouched");
    }

    #[test]
    fn receipt_mode_moves_imported_files() {
        let m = Mock::start();
        let dir = tmp("rcpt");
        let done = tmp("rcpt-done");
        let st = tmp("rcpt-state").join("state.json");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("sub/a.pdf"), b"%PDF-1.4 a").unwrap();
        let mut a = args(&dir, &st, &m.base());
        a.receipt = Some(done.clone());
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        round(Some(&client(&m)), &a, &mut State::default());
        assert!(!dir.join("sub/a.pdf").exists());
        assert!(done.join("sub/a.pdf").exists());
    }

    #[test]
    fn auth_error_stops_and_books_nothing() {
        let m = Mock::start();
        let dir = tmp("auth");
        let st = tmp("auth-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        m.answer("POST /v1/upload-tokens", 401, r#"{"error_id":"auth.invalid_token"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.is_some());
        // the refused upload is not counted; nothing is booked
        assert!(state.files.values().all(|e| e.status == Status::Pending && e.uploads.is_empty() && e.ticket.is_none()));
        assert!(State::load(&st).files.values().all(|e| e.uploads.is_empty()), "the saved entry too");
    }

    #[test]
    fn same_failure_five_times_stops() {
        let m = Mock::start();
        let dir = tmp("streak");
        let st = tmp("streak-state").join("state.json");
        for i in 0..8 {
            std::fs::write(dir.join(format!("{i}.pdf")), format!("%PDF-1.4 {i}")).unwrap();
        }
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.source_unknown","description":"no such scan source"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.is_some());
        assert_eq!(r.counts.get("failed"), Some(&5));
    }

    #[test]
    fn interrupted_upload_resumes_next_round() {
        let m = Mock::start();
        let dir = tmp("resume");
        let st = tmp("resume-state").join("state.json");
        let data: Vec<u8> = b"%PDF-1.4 ".iter().copied().chain((0..9000u32).map(|i| (i % 250) as u8)).collect();
        std::fs::write(dir.join("big.pdf"), &data).unwrap();
        let mut c = client(&m);
        c.single_limit = 1000;
        c.part_size = 3000;
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc9"}"#, false);
        m.fail_put_after(1);
        let mut state = State::default();
        let r = round(Some(&c), &a, &mut state);
        assert!(r.infra.is_some());
        assert!(state.files["big.pdf"].upload.is_some(), "open session kept");
        m.fail_put_after(u32::MAX);
        let before = m.log().len();
        let mut state = State::load(&st);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1));
        assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /upload/t1/sessions ")).count(), 1, "opened once");
        let puts: Vec<String> = m.log()[before..].iter().filter(|l| l.starts_with("PUT /upload/t1/sessions/")).cloned().collect();
        assert_eq!(puts.len(), 3, "only the missing parts again: {puts:?}");
        assert!(!puts.iter().any(|l| l.contains("/parts/1 ")), "{puts:?}");
        let b: serde_json::Value = serde_json::from_slice(&m.bodies("POST /v1/modules/dms/ops/import")[0]).unwrap();
        assert_eq!(m.assembled(b["ticket"].as_str().unwrap()), data);
    }

    #[test]
    fn receipt_never_overwrites() {
        let dir = tmp("coll");
        let done = tmp("coll-done");
        std::fs::write(dir.join("a.pdf"), b"new").unwrap();
        std::fs::write(done.join("a.pdf"), b"old").unwrap();
        let dst = receipt(&dir, "a.pdf", &done).unwrap();
        assert_eq!(dst, done.join("a.1.pdf"));
        assert_eq!(std::fs::read(done.join("a.pdf")).unwrap(), b"old");
        assert!(same_filesystem(&dir, &done));
    }

    #[test]
    fn receipt_keeps_a_dangling_link_of_the_same_name() {
        let dir = tmp("coll3");
        let done = tmp("coll3-done");
        std::fs::write(dir.join("a.pdf"), b"new").unwrap();
        std::os::unix::fs::symlink(done.join("nowhere"), done.join("a.pdf")).unwrap();
        let dst = receipt(&dir, "a.pdf", &done).unwrap();
        assert_eq!(dst, done.join("a.1.pdf"));
        assert!(done.join("a.pdf").symlink_metadata().unwrap().file_type().is_symlink(), "the link stays");
        assert_eq!(std::fs::read(&dst).unwrap(), b"new");
    }

    #[test]
    fn move_noreplace_refuses_a_taken_name() {
        let dir = tmp("nr");
        std::fs::write(dir.join("a"), b"a").unwrap();
        std::fs::write(dir.join("b"), b"b").unwrap();
        let e = move_noreplace(&dir.join("a"), &dir.join("b")).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(dir.join("b")).unwrap(), b"b");
        assert!(dir.join("a").exists());
        move_noreplace(&dir.join("a"), &dir.join("c")).unwrap();
        assert!(!dir.join("a").exists());
        assert_eq!(std::fs::read(dir.join("c")).unwrap(), b"a");
    }

    #[test]
    fn receipt_counts_on_past_taken_names() {
        let dir = tmp("coll2");
        let done = tmp("coll2-done");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::create_dir_all(done.join("sub")).unwrap();
        std::fs::write(dir.join("sub/a.pdf"), b"third").unwrap();
        std::fs::write(done.join("sub/a.pdf"), b"first").unwrap();
        std::fs::write(done.join("sub/a.1.pdf"), b"second").unwrap();
        let dst = receipt(&dir, "sub/a.pdf", &done).unwrap();
        assert_eq!(dst, done.join("sub/a.2.pdf"));
        assert_eq!(std::fs::read(&dst).unwrap(), b"third");
        assert!(!dir.join("sub/a.pdf").exists(), "the old name is gone");
        assert_eq!(std::fs::read(done.join("sub/a.1.pdf")).unwrap(), b"second");
    }

    #[test]
    fn final_refusals_and_empty_files_are_skipped() {
        let m = Mock::start();
        let dir = tmp("final");
        let st = tmp("final-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        std::fs::write(dir.join("empty.pdf"), b"").unwrap();
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.bad_params"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert_eq!(r.counts.get("skipped"), Some(&2));
        assert_eq!(state.files["empty.pdf"].note, "empty file");
    }

    #[test]
    fn rights_denied_stops() {
        let m = Mock::start();
        let dir = tmp("denied");
        let st = tmp("denied-state").join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        m.answer("POST /v1/modules/dms/ops/import", 404, r#"{"error_id":"rights.denied"}"#, false);
        let mut state = State::default();
        let r = round(Some(&client(&m)), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.is_some());
        let e = &state.files["a.pdf"];
        assert_eq!(e.status, Status::Pending, "nothing booked; the ticket is kept for the next start");
        assert!(e.ticket.is_some());
    }

    fn one_file(name: &str) -> (Mock, PathBuf, PathBuf, Client) {
        let m = Mock::start();
        let dir = tmp(name);
        let st = tmp(&format!("{name}-state")).join("state.json");
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a").unwrap();
        let c = client(&m);
        (m, dir, st, c)
    }

    fn uploads(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("POST /upload/t1")).count()
    }

    fn import_bodies(m: &Mock) -> Vec<serde_json::Value> {
        m.bodies("POST /v1/modules/dms/ops/import").iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    fn keys(m: &Mock) -> Vec<String> {
        m.log().iter().filter(|l| l.contains("/ops/import")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect()
    }

    fn set_mtime(p: &Path, t: i64) {
        let f = std::fs::File::options().write(true).open(p).unwrap();
        f.set_modified(UNIX_EPOCH + Duration::from_secs(t as u64)).unwrap();
    }

    #[test]
    fn baseline_dates_parse_and_print() {
        assert_eq!(parse_date("2026-01-01"), Some(1_767_225_600));
        assert_eq!(parse_date("2026-01-01T00:00:00Z"), Some(1_767_225_600));
        assert_eq!(parse_date("2026-01-01T01:30:00+01:30"), Some(1_767_225_600));
        assert_eq!(parse_date("2025-12-31T23:00:00.5-01:00"), Some(1_767_225_600));
        assert_eq!(parse_date("2024-02-29"), Some(1_709_164_800));
        for bad in ["2026-02-29", "2026-13-01", "2026-1-01", "yesterday", "2026-01-01T00:00:00", "2026-01-01T25:00:00Z", ""] {
            assert_eq!(parse_date(bad), None, "{bad}");
        }
        assert_eq!(fmt_utc(1_767_225_600), "2026-01-01T00:00:00Z");
        assert_eq!(fmt_utc(1_709_164_800 + 3661), "2024-02-29T01:01:01Z");
        assert_eq!(fmt_utc(0), "1970-01-01T00:00:00Z");
        let e = parse_args(&["--dir".into(), "/in".into(), "--channel".into(), "c".into(), "--state".into(), "/s".into(), "--dry-run".into(), "--baseline-before".into(), "soon".into()]).err().unwrap();
        assert!(e.contains("--baseline-before"), "{e}");
    }

    #[test]
    fn the_baseline_counts_only_for_a_new_state_file() {
        // a new state file takes the flag
        assert_eq!(baseline_of(false, None, Some(5), 10), Ok(Some(5)));
        assert_eq!(baseline_of(false, None, None, 10), Ok(None));
        // a DATE later than now, for a new state file: refused (exit code 2)
        let e = baseline_of(false, None, Some(86_400), 10).unwrap_err();
        assert!(e.contains("future") && e.contains("1970-01-02T00:00:00Z"), "{e}");
        assert_eq!(baseline_of(false, None, Some(10), 10), Ok(Some(10)), "now itself is fine");
        // later: the same value, or none, keeps it
        assert_eq!(baseline_of(true, Some(5), Some(5), 10), Ok(Some(5)));
        assert_eq!(baseline_of(true, Some(5), None, 10), Ok(Some(5)));
        assert_eq!(baseline_of(true, None, None, 10), Ok(None));
        // another value, or one for a state started without: refused (exit code 2)
        let e = baseline_of(true, Some(0), Some(86_400), 10).unwrap_err();
        assert!(e.contains("1970-01-02T00:00:00Z") && e.contains("1970-01-01T00:00:00Z"), "{e}");
        assert!(baseline_of(true, None, Some(5), 10).is_err());
        // a state file of an earlier version loads, without a baseline
        let old: State = serde_json::from_str(r#"{"source":"c","files":{"a.pdf":{"size":1,"mtime":2,"sha256":"","status":"skipped"}}}"#).unwrap();
        assert_eq!((old.baseline_before, old.baseline_done, old.baseline_count), (None, false, None));
        let text = serde_json::to_string(&old).unwrap();
        assert!(!text.contains("baseline"), "{text}");
        let e = serde_json::to_string(&Entry::new(1, 2, Status::Baseline)).unwrap();
        assert!(e.contains(r#""status":"baseline""#), "{e}");
    }

    #[test]
    fn a_first_run_books_old_files_as_baseline_without_reading_them() {
        let (m, dir, st, c) = one_file("baseline");
        let before = now() - 1000;
        set_mtime(&dir.join("a.pdf"), before - 5000);
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
        set_mtime(&dir.join("b.pdf"), before + 10);
        let mut a = args(&dir, &st, &m.base());
        a.baseline_before = Some(before);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State { baseline_before: baseline_of(false, None, a.baseline_before, now()).unwrap(), ..State::default() };
        let r = round(Some(&c), &a, &mut state);
        assert_eq!((r.counts.get("baseline"), r.counts.get("imported")), (Some(&1), Some(&1)), "{:?}", r.counts);
        assert_eq!(uploads(&m), 1, "b.pdf only");
        let saved = State::load(&st);
        let e = &saved.files["a.pdf"];
        assert_eq!((e.status, e.size, e.mtime), (Status::Baseline, 10, before - 5000));
        assert_eq!(e.sha256, sha256_file(&dir.join("a.pdf")).unwrap(), "read once for its SHA-256");
        assert!(saved.baseline_done && saved.baseline_before == Some(before));
        assert_eq!(saved.baseline_count, Some(1), "the count is kept");
        // the next round: nothing to do, no second baseline pass
        let mut state = State::load(&st);
        assert!(round(Some(&c), &a, &mut state).counts.is_empty());
        // a copy that kept an old mtime, after the first run: imported
        std::fs::write(dir.join("c.pdf"), b"%PDF-1.4 c").unwrap();
        set_mtime(&dir.join("c.pdf"), before - 9000);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!((r.counts.get("imported"), r.counts.get("baseline")), (Some(&1), None), "{:?}", r.counts);
        // a baseline file touched, its content unchanged: nothing sent
        set_mtime(&dir.join("a.pdf"), before - 100);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!((r.counts.get("touched"), r.counts.len()), (Some(&1), 1), "{:?}", r.counts);
        let e = &State::load(&st).files["a.pdf"];
        assert_eq!((e.status, e.mtime), (Status::Baseline, before - 100), "only the mtime changes");
        assert_eq!(uploads(&m), 2);
        // a baseline file whose content changes is a new file
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 a, changed").unwrap();
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1), "{:?}", r.counts);
        assert_eq!(State::load(&st).files["a.pdf"].status, Status::Imported);
        assert_eq!(uploads(&m), 3);
    }

    #[test]
    fn a_touched_file_with_the_same_content_is_not_sent_again() {
        let (m, dir, st, c) = one_file("touched");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        assert_eq!(round(Some(&c), &a, &mut state).counts.get("imported"), Some(&1));
        // a new mtime, the same bytes: no upload, no call, size and mtime updated
        let touched_at = now() - 7200;
        set_mtime(&dir.join("a.pdf"), touched_at);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!((r.counts.get("touched"), r.counts.len()), (Some(&1), 1), "{:?}", r.counts);
        assert_eq!((uploads(&m), import_bodies(&m).len()), (1, 1));
        let e = &State::load(&st).files["a.pdf"];
        assert_eq!((e.status, e.mtime, e.document.as_deref()), (Status::Imported, touched_at, Some("doc1")));
        // a duplicate too
        let mut dup = state.files["a.pdf"].clone();
        dup.status = Status::Duplicate;
        state.files.insert("a.pdf".into(), dup);
        set_mtime(&dir.join("a.pdf"), now() - 3600);
        assert_eq!(round(Some(&c), &a, &mut state).counts.get("touched"), Some(&1));
        // skipped and failed keep their way: taken again
        let mut skipped = state.files["a.pdf"].clone();
        skipped.status = Status::Skipped;
        assert!(!touched_candidate(&skipped, 1, 1) && !touched_candidate(&Entry { status: Status::Failed, ..skipped.clone() }, 1, 1));
        // new content: imported as usual
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 new").unwrap();
        assert_eq!(round(Some(&c), &a, &mut state).counts.get("imported"), Some(&1));
        assert_eq!(uploads(&m), 2);
    }

    #[test]
    fn no_names_logs_a_token_instead_of_the_path() {
        let mut a = parse_args(&["--dir".into(), "/in".into(), "--channel".into(), "c".into(), "--state".into(), "/s".into(), "--dry-run".into()]).unwrap();
        let e = Entry { note: "x".into(), ..Entry::new(3, 0, Status::Imported) };
        assert_eq!(file_line(&a, "sub/b.pdf", &e), "sub/b.pdf: Imported 3 bytes x");
        a = parse_args(&["--dir".into(), "/in".into(), "--channel".into(), "c".into(), "--state".into(), "/s".into(), "--dry-run".into(), "--no-names".into()]).unwrap();
        assert_eq!(file_line(&a, "sub/b.pdf", &e), "f:46d5d904ddd0: Imported 3 bytes x");
        assert_eq!(a.label("a.pdf"), "f:a7949e623819", "the first 12 hex digits of the path's SHA-256");
        // texts from dms or the system: path and file name replaced
        assert_eq!(a.scrub("sub/b.pdf", "cannot read sub/b.pdf (b.pdf)"), "cannot read f:46d5d904ddd0 (f:46d5d904ddd0)");
        assert_eq!(a.scrub("sub/a", "a b a"), "a b a", "a short file name stays");
        assert_eq!(a.scrub("x", "x is 1 x"), "x is 1 x", "a short path stays");
        let rels: Vec<String> = (0..12).map(|i| format!("old/{i}.pdf")).collect();
        let refs: Vec<&str> = rels.iter().map(String::as_str).collect();
        let line = unreadable_line(&a, &refs);
        assert!(line.starts_with("12 old files could not be read: f:") && line.ends_with(" and 2 more") && !line.contains("old/"), "{line}");
        a.no_names = false;
        assert_eq!(unreadable_line(&a, &["a.pdf", "b.pdf"]), "2 old files could not be read: a.pdf, b.pdf");
        a.no_names = true;
        let e = Entry { note: "dms.bad_params: b.pdf".into(), ..e };
        assert_eq!(file_line(&a, "sub/b.pdf", &e), "f:46d5d904ddd0: Imported 3 bytes dms.bad_params: f:46d5d904ddd0");
    }

    #[test]
    fn a_held_lock_ends_with_exit_code_75() {
        let st = tmp("lock").join("state.json");
        let _held = StateLock::take(&st).unwrap();
        let e = StateLock::take(&st).err().unwrap();
        assert_eq!(lock_exit(&e), EXIT_LOCKED, "{e}");
        assert_eq!(lock_exit("lock /x/state.lock: Permission denied"), 2);
    }

    #[test]
    fn an_interrupted_baseline_pass_goes_on_without_reading_again() {
        let (m, dir, st, c) = one_file("baseline-resume");
        let before = now() - 1000;
        set_mtime(&dir.join("a.pdf"), before - 50);
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
        set_mtime(&dir.join("b.pdf"), before - 50);
        // a run killed after booking a.pdf: the pass is open
        let booked = Entry { sha256: "booked-before".into(), ..Entry::new(10, before - 50, Status::Baseline) };
        let mut state = State { baseline_before: Some(before), baseline_count: Some(1), ..State::default() };
        state.files.insert("a.pdf".into(), booked);
        state.save(&st).unwrap();
        // the next run, without the flag: the stored value goes on
        let mut state = State::load(&st);
        state.baseline_before = baseline_of(true, state.baseline_before, None, now()).unwrap();
        let a = args(&dir, &st, &m.base());
        let r = round(Some(&c), &a, &mut state);
        assert_eq!((r.counts.get("baseline"), r.counts.get("imported")), (Some(&1), None), "{:?}", r.counts);
        let saved = State::load(&st);
        assert_eq!(saved.files["a.pdf"].sha256, "booked-before", "a booked file is not read again");
        assert_eq!(saved.files["b.pdf"].status, Status::Baseline);
        assert_eq!((saved.baseline_done, saved.baseline_count), (true, Some(2)));
        assert_eq!(uploads(&m), 0);
    }

    #[test]
    fn an_unreadable_old_file_keeps_the_pass_open_and_is_not_imported() {
        let (m, dir, st, c) = one_file("baseline-unreadable");
        let before = now() - 1000;
        set_mtime(&dir.join("a.pdf"), before - 50);
        std::fs::write(dir.join("c.pdf"), b"%PDF-1.4 c").unwrap();
        set_mtime(&dir.join("c.pdf"), before - 50);
        std::fs::write(dir.join("new.pdf"), b"%PDF-1.4 new").unwrap();
        let mut a = args(&dir, &st, &m.base());
        a.baseline_before = Some(before);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        UNREADABLE.with(|u| u.borrow_mut().push("c.pdf".into()));
        let mut state = State { baseline_before: a.baseline_before, ..State::default() };
        let r = round(Some(&c), &a, &mut state);
        // a newer file goes in the same run; the unreadable old one waits
        assert_eq!((r.counts.get("baseline"), r.counts.get("imported")), (Some(&1), Some(&1)), "{:?}", r.counts);
        assert_eq!(r.baseline, Some((true, 1)), "open, one unreadable");
        let saved = State::load(&st);
        assert!(!saved.baseline_done && !saved.files.contains_key("c.pdf"), "the pass stays open");
        assert_eq!(uploads(&m), 1, "new.pdf only");
        // still unreadable: not imported in a later run either
        let r = round(Some(&c), &a, &mut state);
        assert_eq!((r.counts.get("baseline"), r.counts.get("imported")), (Some(&0), None), "{:?}", r.counts);
        assert_eq!(uploads(&m), 1);
        // readable again: booked, the pass closes
        UNREADABLE.with(|u| u.borrow_mut().clear());
        let r = round(Some(&c), &a, &mut state);
        assert_eq!((r.counts.get("baseline"), r.baseline), (Some(&1), Some((false, 0))), "{:?}", r.counts);
        let saved = State::load(&st);
        assert_eq!((saved.files["c.pdf"].status, saved.baseline_done, saved.baseline_count), (Status::Baseline, true, Some(2)));
        assert!(round(Some(&c), &a, &mut state).counts.is_empty(), "no pass once it is done");
        assert_eq!(uploads(&m), 1);
    }

    #[test]
    fn a_dry_run_counts_the_baseline_and_writes_nothing() {
        let (m, dir, st, _c) = one_file("baseline-dry");
        let before = now() - 1000;
        set_mtime(&dir.join("a.pdf"), before - 1);
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
        let mut a = args(&dir, &st, &m.base());
        a.dry_run = true;
        a.baseline_before = Some(before);
        let mut state = State { baseline_before: a.baseline_before, ..State::default() };
        let r = round(None, &a, &mut state);
        assert_eq!((r.counts.get("baseline"), r.counts.get("skipped")), (Some(&1), Some(&1)), "{:?}", r.counts);
        assert!(!st.exists(), "nothing written");
        assert_eq!(uploads(&m), 0);
    }

    #[test]
    fn the_channel_is_named_by_the_version_of_dms() {
        let v = |s: &str| channel_param(&Reading::Version(s.into())).0;
        assert_eq!((v("0.5.3"), v("0.6.0-alpha.1"), v("0.7.0-alpha.2")), ("source", "source", "source"));
        assert_eq!((v(CHANNEL_DMS), v("0.7.0-alpha.31"), v("0.7.0")), ("channel", "channel", "channel"));
        assert_eq!(channel_param(&Reading::Unanswered("502".into())).0, "channel", "not read: the current line");
        assert_eq!(channel_param(&Reading::NoVersion("dms names no version".into())).0, "channel", "listed without a version: the current line");
    }

    #[test]
    fn source_is_the_former_name_of_channel() {
        let with = |flag: &str| parse_args(&["--dir".into(), "/in".into(), flag.into(), "c1".into(), "--state".into(), "/s".into(), "--dry-run".into()]).unwrap().channel;
        assert_eq!((with("--channel"), with("--source")), ("c1".to_string(), "c1".to_string()));
        let e = parse_args(&["--dir".into(), "/in".into(), "--state".into(), "/s".into(), "--dry-run".into()]).err().unwrap();
        assert!(e.contains("--channel"), "{e}");
        let two = |s: &str| parse_args(&["--dir".into(), "/in".into(), "--channel".into(), "c1".into(), "--source".into(), s.into(), "--state".into(), "/s".into(), "--dry-run".into()]);
        assert_eq!(two("c1").unwrap().channel, "c1", "the same channel twice is fine");
        assert!(two("c2").err().unwrap().contains("different channels"));
    }

    #[test]
    fn old_dms_gets_source_new_dms_channel_and_the_state_goes_on_across_the_switch() {
        let (m, dir, st, c) = one_file("switch");
        let mut a = args(&dir, &st, &m.base());
        // dms 0.5.3: the call names `source`; the core is busy, the ticket stays
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms", "version": "0.5.3"}]"#, false);
        a.dms = Some(Watch::new(i3cm_dms_version::read(&c)).every(Duration::ZERO));
        for _ in 0..3 {
            m.queue("POST /v1/modules/dms/ops/import", 503, r#"{"error_id":"server.busy"}"#);
        }
        let r = round(Some(&c), &a, &mut State::default());
        assert!(r.infra.is_some());
        let b = import_bodies(&m);
        assert_eq!((b[0]["source"].as_str(), b[0].get("channel")), (Some("src1"), None));
        // dms updated meanwhile: the same file, the same ticket and key, now as `channel`
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms", "version": "0.7.0-alpha.31"}]"#, false);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::load(&st);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1));
        assert_eq!(uploads(&m), 1, "no new upload after the switch");
        let b = import_bodies(&m);
        let last = b.last().unwrap();
        assert_eq!((last["channel"].as_str(), last.get("source")), (Some("src1"), None));
        assert_eq!(last["ticket"], b[0]["ticket"], "the same ticket");
        let k = keys(&m);
        assert!(k.iter().all(|x| *x == k[0]), "the same key: {k:?}");
        let sha = sha256_file(&dir.join("a.pdf")).unwrap();
        assert_eq!(k[0], idempotency_key(&["i3cm-scan", "v1", "src1", &sha]), "the key of earlier versions");
        // the version not read: `channel`
        let (m, dir, st, c) = one_file("unread");
        let mut a = args(&dir, &st, &m.base());
        m.answer("GET /v1/modules", 503, r#"{"error_id":"server.busy"}"#, false);
        a.dms = Some(Watch::new(i3cm_dms_version::read(&c)));
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        round(Some(&c), &a, &mut State::default());
        assert_eq!(import_bodies(&m)[0]["channel"].as_str(), Some("src1"));
    }

    #[test]
    fn a_refused_name_goes_once_more_with_the_other_under_the_same_key() {
        let bad = |p: &str| format!(r#"{{"error_id":"dms.bad_params","params":{{"param":"{p}"}}}}"#);
        // a current dms whose version reads as older refuses `source`: once more as `channel`
        let (m, dir, st, c) = one_file("refused-source");
        let mut a = args(&dir, &st, &m.base());
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms", "version": "0.6.9"}]"#, false);
        a.dms = Some(Watch::new(i3cm_dms_version::read(&c)));
        m.queue("POST /v1/modules/dms/ops/import", 400, &bad("source"));
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let r = round(Some(&c), &a, &mut State::default());
        assert_eq!(r.counts.get("imported"), Some(&1));
        let b = import_bodies(&m);
        assert_eq!((b.len(), b[0]["source"].as_str(), b[1]["channel"].as_str(), b[1].get("source")), (2, Some("src1"), Some("src1"), None));
        let k = keys(&m);
        assert_eq!(k[0], k[1], "the same key");
        // an old dms not read refuses `channel`: once more as `source`
        let (m, dir, st, c) = one_file("refused-channel");
        let mut a = args(&dir, &st, &m.base());
        m.answer("GET /v1/modules", 503, r#"{"error_id":"server.busy"}"#, false);
        a.dms = Some(Watch::new(i3cm_dms_version::read(&c)));
        m.queue("POST /v1/modules/dms/ops/import", 400, &bad("channel"));
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let r = round(Some(&c), &a, &mut State::default());
        assert_eq!(r.counts.get("imported"), Some(&1));
        let b = import_bodies(&m);
        assert_eq!((b[0]["channel"].as_str(), b[1]["source"].as_str(), b[1].get("channel")), (Some("src1"), Some("src1"), None));
        assert!(m.log().iter().filter(|l| l.starts_with("GET /v1/modules")).count() >= 3, "read again before the import and after the refusal");
        // refused again: as before, skipped
        let (m, dir, st, c) = one_file("refused-twice");
        let a = args(&dir, &st, &m.base());
        m.queue("POST /v1/modules/dms/ops/import", 400, &bad("channel"));
        m.answer("POST /v1/modules/dms/ops/import", 400, &bad("source"), false);
        let r = round(Some(&c), &a, &mut State::default());
        assert_eq!(r.counts.get("skipped"), Some(&1));
        assert_eq!(import_bodies(&m).len(), 2, "one more call, not more");
        // another parameter refused: final at once, no second call
        let (m, dir, st, c) = one_file("refused-other");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 400, &bad("mediaType"), false);
        let r = round(Some(&c), &a, &mut State::default());
        assert_eq!(r.counts.get("skipped"), Some(&1));
        assert_eq!(import_bodies(&m).len(), 1);
    }

    #[test]
    fn a_protected_room_keeps_the_file_pending_without_new_uploads() {
        let (m, dir, st, c) = one_file("protected");
        let a = args(&dir, &st, &m.base());
        // 403 from kernel 0.13.0-beta.7: never a refusal of rights
        m.queue("POST /v1/modules/dms/ops/import", 403, r#"{"error_id":"room.protected","description":"the room is protected"}"#);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("pending"), Some(&1), "{:?}", r.counts);
        assert!(r.stopped.is_none() && r.infra.is_none());
        let e = &State::load(&st).files["a.pdf"];
        assert_eq!(e.status, Status::Pending);
        assert!(e.ticket.is_some(), "the ticket stays");
        assert_eq!(e.uploads.len(), 1);
        assert_eq!(e.protected, 1);
        assert_eq!((protected_wait(1), protected_wait(2), protected_wait(3), protected_wait(9)), (900, 1800, 3600, 3600));
        let wait = e.retry_at.unwrap();
        // it waits: the next round leaves it alone
        let mut state = State::load(&st);
        let r = round(Some(&c), &a, &mut state);
        assert!(r.counts.is_empty(), "{:?}", r.counts);
        assert_eq!(import_bodies(&m).len(), 1);
        // after the wait: the same body under the same key, no new upload
        let mut state = State::load(&st);
        state.files.get_mut("a.pdf").unwrap().retry_at = Some(wait - PROTECTED_WAIT - 1);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1), "{:?}", r.counts);
        assert_eq!(uploads(&m), 1, "uploaded once");
        let b = import_bodies(&m);
        assert_eq!(b[0], b[1]);
        let k = keys(&m);
        assert_eq!(k[0], k[1]);
    }

    #[test]
    fn a_paused_channel_waits_with_the_same_ticket_and_ends_the_round() {
        // conformance case import-channel-paused: wait, the same key, no attempt; then done
        let (m, dir, st, c) = one_file("paused");
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
        let a = args(&dir, &st, &m.base());
        m.queue("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"dms.channel_paused","description":"the channel is paused"}"#);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        let r = round(Some(&c), &a, &mut state);
        assert!(r.stopped.is_none() && r.infra.is_none());
        assert_eq!(r.paused.as_deref(), Some("dms.channel_paused"), "the bare error id");
        assert_eq!(pause_id("HTTP 409 dms.channel_paused: the channel is paused"), "dms.channel_paused");
        assert_eq!(pause_id("dms.channel_paused: paused"), "dms.channel_paused");
        assert_eq!(r.counts.get("pending"), Some(&1), "{:?}", r.counts);
        assert_eq!(uploads(&m), 1, "the round ended: b.pdf not uploaded");
        let e = &State::load(&st).files["a.pdf"];
        assert_eq!(e.status, Status::Pending);
        assert!(e.ticket.is_some(), "the ticket stays");
        assert_eq!(e.uploads.len(), 1);
        assert!(e.retry_at.unwrap() >= now() + PAUSED_WAIT - 5);
        assert!(!State::load(&st).files.contains_key("b.pdf"));
        // the pause is in the state file: a later run keeps it
        let kept = State::load(&st);
        assert!(kept.paused_until.unwrap() >= now() + PAUSED_WAIT - 5 && kept.pause_holds(now()));
        assert_eq!(kept.paused_why, "dms.channel_paused");
        // after the wait: the same body under the same key, no new upload of a.pdf
        let mut state = State::load(&st);
        state.files.get_mut("a.pdf").unwrap().retry_at = Some(now() - 1);
        state.paused_until = Some(now() - 1);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&2), "{:?}", r.counts);
        assert_eq!(uploads(&m), 2, "a.pdf once, b.pdf once");
        let b = import_bodies(&m);
        assert_eq!(b[0], b[1]);
        let k = keys(&m);
        assert_eq!(k[0], k[1]);
        let after = State::load(&st);
        assert_eq!((after.paused_until, after.paused_why.as_str()), (None, ""), "the probe went in: the pause is over");
    }

    #[test]
    fn a_paused_channel_costs_no_upload_in_the_next_rounds() {
        let (m, dir, st, c) = one_file("paused-rounds");
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
        std::fs::write(dir.join("c.pdf"), b"%PDF-1.4 c").unwrap();
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"dms.channel_paused"}"#, false);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        assert_eq!(uploads(&m), 1);
        // the next rounds, also of later runs: still paused, no new upload of b.pdf or c.pdf
        for _ in 0..2 {
            let mut state = State::load(&st);
            let r = round(Some(&c), &a, &mut state);
            assert!(r.counts.is_empty() && r.paused.is_some(), "{:?}", r.counts);
        }
        assert_eq!((uploads(&m), import_bodies(&m).len()), (1, 1));
        // a.pdf's wait is over while the pause holds: nothing at all
        state.files.get_mut("a.pdf").unwrap().retry_at = Some(now() - 1);
        let r = round(Some(&c), &a, &mut state);
        assert!(r.paused.is_some() && r.counts.is_empty());
        assert_eq!((uploads(&m), import_bodies(&m).len()), (1, 1));
        // the pause's wait over too: a.pdf goes as the one probe, nothing else
        state.paused_until = Some(now() - 1);
        let r = round(Some(&c), &a, &mut state);
        assert!(r.paused.is_some());
        assert_eq!((uploads(&m), import_bodies(&m).len()), (1, 2), "the probe, no upload");
        assert!(state.pause_holds(now()), "a new pause");
        // the pause over: the probe goes in, the others follow in the same round
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        state.files.get_mut("a.pdf").unwrap().retry_at = Some(now() - 1);
        state.paused_until = Some(now() - 1);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&3), "{:?}", r.counts);
        assert_eq!(uploads(&m), 3);
    }

    #[test]
    fn a_long_pause_costs_no_new_upload_after_each_wait() {
        let (m, dir, st, c) = one_file("paused-long");
        std::fs::rename(dir.join("a.pdf"), dir.join("b.pdf")).unwrap();
        let mut a = args(&dir, &st, &m.base());
        // the per-round limit counts no file passed over for the probe
        a.max = 1;
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"dms.channel_paused"}"#, false);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        assert_eq!(uploads(&m), 1);
        // a file without a ticket, earlier in the walk than the paused one
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 new").unwrap();
        for n in 2..5 {
            // the wait is over for both the file and the pause
            state.files.get_mut("b.pdf").unwrap().retry_at = Some(now() - 1);
            state.paused_until = Some(now() - 1);
            let r = round(Some(&c), &a, &mut state);
            assert!(r.paused.is_some(), "{n}");
            assert_eq!((uploads(&m), import_bodies(&m).len()), (1, n), "only the probe, no new upload");
            assert!(!state.files.contains_key("a.pdf"));
        }
        // the probe goes in: the pause is over; a.pdf, skipped earlier in the walk, follows
        // in the next round
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        state.files.get_mut("b.pdf").unwrap().retry_at = Some(now() - 1);
        state.paused_until = Some(now() - 1);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1), "{:?}", r.counts);
        assert_eq!((uploads(&m), state.paused_until), (1, None));
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1), "{:?}", r.counts);
        assert_eq!(uploads(&m), 2);
        // no file holds a ticket: after the wait the pause is over
        let (m, dir, st, c) = one_file("paused-none");
        let a = args(&dir, &st, &m.base());
        let mut state = State { paused_until: Some(now() + 60), paused_why: "dms.channel_paused".into(), ..State::default() };
        assert!(round(Some(&c), &a, &mut state).counts.is_empty(), "before the wait: nothing");
        assert_eq!(uploads(&m), 0);
        state.paused_until = Some(now() - 1);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        assert_eq!(round(Some(&c), &a, &mut state).counts.get("imported"), Some(&1));
        assert_eq!(State::load(&st).paused_until, None);
    }

    #[test]
    fn the_probe_cannot_hold_a_pause_forever() {
        assert!(pause_over_after_round(true, false, false), "nothing attempted");
        assert!(!pause_over_after_round(true, true, false), "a probe was answered");
        assert!(!pause_over_after_round(true, false, true), "the round ended early");
        assert!(!pause_over_after_round(false, false, false), "no probe was due");
        let s = State { paused_until: Some(100), ..State::default() };
        assert!(s.pause_holds(99) && !s.pause_holds(100));
        assert!(!State::default().pause_holds(0));
        // --max 0: the probe cannot go, the pause is over after the round
        let (m, dir, st, c) = one_file("paused-max0");
        let mut a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"dms.channel_paused"}"#, false);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        assert!(state.paused_until.is_some());
        state.files.get_mut("a.pdf").unwrap().retry_at = Some(now() - 1);
        state.paused_until = Some(now() - 1);
        a.max = 0;
        round(Some(&c), &a, &mut state);
        assert_eq!((import_bodies(&m).len(), State::load(&st).paused_until), (1, None));
    }

    #[test]
    fn a_dry_run_ignores_the_pause_and_old_states_load() {
        let old: State = serde_json::from_str(r#"{"source":"src1","files":{}}"#).unwrap();
        assert_eq!((old.paused_until, old.paused_why.as_str()), (None, ""));
        let text = String::from_utf8(serde_json::to_vec(&old).unwrap()).unwrap();
        assert!(!text.contains("paused"), "{text}");
        let (m, dir, st, _c) = one_file("paused-dry");
        let mut a = args(&dir, &st, &m.base());
        a.dry_run = true;
        let mut state = State { paused_until: Some(now() + 600), paused_why: "dms.channel_paused".into(), ..State::default() };
        let r = round(None, &a, &mut state);
        assert!(r.paused.is_none() && r.counts.values().sum::<u64>() == 1, "{:?}", r.counts);
        assert_eq!(uploads(&m), 0);
    }

    #[test]
    fn a_refused_channel_stops_at_once() {
        for (status, id) in [(404, "dms.bad_channel"), (409, "dms.channel_retired"), (400, "dms.reserved_room")] {
            let (m, dir, st, c) = one_file(&format!("stop-{id}"));
            std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 b").unwrap();
            let a = args(&dir, &st, &m.base());
            m.answer("POST /v1/modules/dms/ops/import", status, &format!(r#"{{"error_id":"{id}"}}"#), false);
            let r = round(Some(&c), &a, &mut State::default());
            assert!(r.stopped.as_deref().is_some_and(|s| s.contains(id)), "{id}: {:?}", r.stopped);
            assert_eq!(import_bodies(&m).len(), 1, "{id}: no second file");
            let e = &State::load(&st).files["a.pdf"];
            assert_eq!(e.status, Status::Pending, "{id}");
            assert!(e.ticket.is_some(), "{id}: the ticket stays");
        }
    }

    #[test]
    fn a_refused_import_keeps_its_ticket_for_the_next_try() {
        let (m, dir, st, c) = one_file("keep-ticket");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 422, r#"{"error_id":"dms.something_else"}"#, false);
        let mut state = State::default();
        let (_, said) = i3cm_tickets::capture(|| round(Some(&c), &a, &mut state));
        assert!(said.is_empty(), "no ticket forgotten: {said:?}");
        let e = &state.files["a.pdf"];
        assert_eq!(e.status, Status::Failed);
        assert!(e.ticket.is_some(), "the ticket stays");
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        round(Some(&c), &a, &mut state);
        assert_eq!(state.files["a.pdf"].status, Status::Imported);
        assert_eq!(uploads(&m), 1, "no new upload");
        let b = import_bodies(&m);
        assert_eq!(b[0], b[1]);
    }

    #[test]
    fn a_lost_answer_resends_the_same_body_without_a_new_upload() {
        let (m, dir, st, c) = one_file("lost");
        let a = args(&dir, &st, &m.base());
        m.queue("POST /v1/modules/dms/ops/import", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /v1/modules/dms/ops/import", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /v1/modules/dms/ops/import", 503, r#"{"error_id":"server.busy"}"#);
        let r = round(Some(&c), &a, &mut State::default());
        assert!(r.infra.is_some());
        let state = State::load(&st);
        let e = &state.files["a.pdf"];
        assert_eq!(e.status, Status::Pending);
        assert!(e.ticket.as_ref().is_some_and(|t| t.as_str().starts_with("tk_")), "the ticket is in the state file");
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&st).unwrap().permissions().mode() & 0o777, 0o600);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, true);
        let mut state = State::load(&st);
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1));
        assert_eq!(uploads(&m), 1, "no new upload");
        let b = import_bodies(&m);
        assert_eq!(b.first(), b.last(), "the same body");
        let k = keys(&m);
        assert!(k.iter().all(|x| *x == k[0]), "the same key");
        let e = &state.files["a.pdf"];
        assert_eq!((e.status, e.note.as_str(), e.ticket.is_none()), (Status::Imported, "replay", true));
    }

    #[test]
    fn an_invalid_ticket_is_replaced_and_sent_under_the_same_key() {
        let (m, dir, st, c) = one_file("invalid");
        m.queue("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"ticket.invalid"}"#);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        let r = round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1));
        assert_eq!(uploads(&m), 2);
        let b = import_bodies(&m);
        assert_ne!(b[0]["ticket"], b[1]["ticket"]);
        let k = keys(&m);
        assert_eq!(k[0], k[1]);
        // twice in one round: next round, nothing booked
        let (m, dir, st, c) = one_file("invalid2");
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let mut state = State::default();
        round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        assert_eq!(import_bodies(&m).len(), 2, "once more per round");
        assert_eq!(state.files["a.pdf"].status, Status::Pending);
    }

    #[test]
    fn a_conflict_waits_once_then_books_a_duplicate_without_a_second_key() {
        let (m, dir, st, c) = one_file("conflict");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        let e = state.files["a.pdf"].clone();
        assert_eq!((e.status, e.conflicts), (Status::Pending, 1));
        assert!(e.ticket.is_some());
        assert!(e.retry_at.unwrap() >= now() + CONFLICT_WAIT - 5);
        // before the wait is over: nothing for this file
        let before = m.log().len();
        round(Some(&c), &a, &mut state);
        assert_eq!(m.log().len(), before);
        // the second conflict: a duplicate without a document known, the ticket goes
        state.files.get_mut("a.pdf").unwrap().retry_at = Some(now() - 1);
        let (_, said) = i3cm_tickets::capture(|| round(Some(&c), &a, &mut state));
        let e = state.files["a.pdf"].clone();
        assert_eq!((e.status, e.document.as_deref(), e.ticket.is_none(), e.retry_at), (Status::Duplicate, None, true, None));
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("ticket forgotten"), "{said:?}");
        assert_eq!(uploads(&m), 1);
        let k = keys(&m);
        assert_eq!((k.len(), k[0] == k[1]), (2, true), "the same key: {k:?}");
        let b = import_bodies(&m);
        assert_eq!(b[0], b[1], "the same body");
        // settled: never sent again
        round(Some(&c), &a, &mut state);
        assert_eq!(import_bodies(&m).len(), 2);
        // new content: a new key
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc2"}"#, false);
        std::fs::write(dir.join("a.pdf"), b"%PDF-1.4 other").unwrap();
        round(Some(&c), &a, &mut state);
        assert_eq!(state.files["a.pdf"].status, Status::Imported);
        let k = keys(&m);
        assert_eq!(k.len(), 3);
        assert_ne!(k[2], k[0], "new content, new key");
    }

    #[test]
    fn a_second_conflict_names_the_document_of_a_twin() {
        let (m, dir, st, c) = one_file("twin");
        std::fs::write(dir.join("b.pdf"), b"%PDF-1.4 a").unwrap();
        let a = args(&dir, &st, &m.base());
        m.queue("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#);
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        assert_eq!(state.files["a.pdf"].status, Status::Imported);
        let e = &state.files["b.pdf"];
        assert_eq!((e.status, e.conflicts), (Status::Pending, 1), "the first conflict waits");
        state.files.get_mut("b.pdf").unwrap().retry_at = Some(now() - 1);
        round(Some(&c), &a, &mut state);
        let e = &state.files["b.pdf"];
        assert_eq!((e.status, e.document.as_deref(), e.ticket.is_none()), (Status::Duplicate, Some("doc1"), true));
        let k = keys(&m);
        assert_eq!(k.len(), 3);
        assert!(k.iter().all(|x| *x == k[0]), "one key for the content: {k:?}");
        // the map of twins is by channel: another channel's document never matches
        assert_ne!(twin_key("src1", "ab"), twin_key("src2", "ab"));
    }

    #[test]
    fn an_old_second_key_entry_goes_under_the_first_key() {
        let (m, dir, st, c) = one_file("old-second");
        let a = args(&dir, &st, &m.base());
        // upload once, then make the entry look like one of an earlier version
        m.queue("POST /v1/modules/dms/ops/import", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /v1/modules/dms/ops/import", 503, r#"{"error_id":"server.busy"}"#);
        m.queue("POST /v1/modules/dms/ops/import", 503, r#"{"error_id":"server.busy"}"#);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&st).unwrap()).unwrap();
        v["files"]["a.pdf"]["second_key"] = json!(true);
        std::fs::write(&st, serde_json::to_vec(&v).unwrap()).unwrap();
        let mut state = State::load(&st);
        assert!(state.files["a.pdf"].second_key, "still read");
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        round(Some(&c), &a, &mut state);
        assert_eq!(state.files["a.pdf"].status, Status::Imported);
        let k = keys(&m);
        assert!(k.iter().all(|x| *x == k[0]), "never a second key: {k:?}");
        assert!(!String::from_utf8(std::fs::read(&st).unwrap()).unwrap().contains("second_key"), "not written again");
    }

    #[test]
    fn new_uploads_are_limited_per_day() {
        let (m, dir, st, c) = one_file("limit");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        round(Some(&c), &a, &mut state);
        assert_eq!(uploads(&m), 3);
        let e = &state.files["a.pdf"];
        assert_eq!(e.status, Status::Pending);
        assert!(e.retry_at.is_some_and(|t| t > now()), "deferred: {e:?}");
        round(Some(&c), &a, &mut state);
        assert_eq!(uploads(&m), 3, "no fourth upload");
    }

    #[test]
    fn a_lasting_refusal_uploads_a_file_at_most_three_times_a_day() {
        let (m, dir, st, c) = one_file("failcap");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 422, r#"{"error_id":"dms.bad_file"}"#, false);
        let mut state = State::default();
        for _ in 0..6 {
            round(Some(&c), &a, &mut state);
        }
        // the ticket stays: one upload, three refused imports, then a day's wait
        assert_eq!(uploads(&m), 1, "the ticket is kept");
        assert_eq!(import_bodies(&m).len(), 3, "the limit holds for a refused import");
        let e = &state.files["a.pdf"];
        assert_eq!((e.status, e.uploads.len(), e.refused.len()), (Status::Failed, 1, 3));
        assert!(e.retry_at.is_some_and(|t| t > now()), "waits for a day: {e:?}");
        assert!(!due(Some(e), e.size, e.mtime, now(), 0));
        // a day later it goes again
        let later = e.retry_at.unwrap();
        assert!(due(Some(e), e.size, e.mtime, later, 0));
        // both caps at once: an expired ticket brings new uploads, each refused import counts;
        // whichever cap is reached first holds the file back for a day
        let (m, dir, st, c) = one_file("failcap3");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 422, r#"{"error_id":"dms.bad_file"}"#, false);
        let mut state = State::default();
        round(Some(&c), &a, &mut state);
        state.files.get_mut("a.pdf").unwrap().ticket = None;
        round(Some(&c), &a, &mut state);
        let e = &state.files["a.pdf"];
        assert_eq!((e.uploads.len(), e.refused.len(), e.retry_at), (2, 2, None));
        round(Some(&c), &a, &mut state);
        let e = &state.files["a.pdf"];
        assert_eq!((e.uploads.len(), e.refused.len()), (2, 3));
        assert!(e.retry_at.is_some_and(|t| t > now() + DAY - 60), "{e:?}");
        for _ in 0..3 {
            round(Some(&c), &a, &mut state);
        }
        assert_eq!((uploads(&m), import_bodies(&m).len()), (2, 3));
        // an upload refused as such counts as well
        let (m, dir, st, c) = one_file("failcap2");
        m.answer("POST /upload/t1", 422, r#"{"error_id":"upload.bad_request"}"#, false);
        let mut state = State::default();
        for _ in 0..5 {
            round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        }
        assert_eq!(uploads(&m), 3);
        // a settled file starts its count anew
        assert!(Entry { uploads: vec![1, 2], ..Entry::new(1, 1, Status::Pending) }.settle(Status::Imported, "").uploads.is_empty());
    }

    #[test]
    fn a_lost_upload_answer_leaves_the_file_due() {
        let (m, dir, st, c) = one_file("k2");
        let a = args(&dir, &st, &m.base());
        m.queue("POST /upload/t1", 502, "");
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        let (r, said) = i3cm_tickets::capture(|| round(Some(&c), &a, &mut state));
        assert!(r.infra.is_some() && r.counts.is_empty());
        assert_eq!(said.len(), 1);
        assert!(said[0].starts_with("i3cm-scan: upload interrupted: ") && said[0].ends_with("; 10 bytes"));
        assert_eq!(uploads(&m), 1, "not repeated by the client");
        let r = round(Some(&c), &a, &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1));
    }

    #[test]
    fn a_full_staging_space_ends_the_round_without_failure() {
        let (m, dir, st, c) = one_file("full");
        m.answer("POST /upload/t1", 507, r#"{"error_id":"upload.staging_full"}"#, false);
        let mut state = State::default();
        let (r, said) = i3cm_tickets::capture(|| round(Some(&c), &args(&dir, &st, &m.base()), &mut state));
        assert!(r.infra.is_some() && r.stopped.is_none());
        assert!(!state.files.values().any(|e| e.status == Status::Failed));
        assert!(state.files.values().all(|e| e.uploads.is_empty()), "nothing stored: the try is taken back");
        assert!(State::load(&st).files.values().all(|e| e.uploads.is_empty()));
        assert!(said.is_empty(), "no interrupted line: {said:?}");
    }

    #[test]
    fn an_outage_does_not_use_up_the_uploads() {
        // the core says it is busy when asked for an upload token
        let (m, dir, st, c) = one_file("busy");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/upload-tokens", 503, r#"{"error_id":"server.busy"}"#, false);
        let mut state = State::default();
        for _ in 0..5 {
            assert!(round(Some(&c), &a, &mut state).infra.is_some());
        }
        assert_eq!(state.files["a.pdf"].uploads.len(), 0);
        // no connection at all
        let mut far = Client::new("http://127.0.0.1:9", "tok");
        far.backoff = Duration::ZERO;
        let mut state = State::default();
        let (r, said) = i3cm_tickets::capture(|| round(Some(&far), &a, &mut state));
        assert!(r.infra.as_deref().is_some_and(|m| m.contains("Connection Failed")), "{:?}", r.infra);
        assert_eq!(state.files["a.pdf"].uploads.len(), 0);
        assert!(said.is_empty(), "{said:?}");
        // busy on a later part, once a session is open: the try counts
        let (m, dir, st, mut c) = one_file("midsession");
        c.single_limit = 4;
        c.part_size = 4;
        m.fail_put_after(0); // 503 server.busy on every part
        let mut state = State::default();
        assert!(round(Some(&c), &args(&dir, &st, &m.base()), &mut state).infra.is_some());
        let e = &state.files["a.pdf"];
        assert_eq!(e.uploads.len(), 1, "a session was opened");
        assert!(e.upload.is_some(), "and is kept to resume");
        // an answer lost after the request went out still counts
        let (m, dir, st, c) = one_file("lostcount");
        m.queue("POST /upload/t1", 502, "");
        let mut state = State::default();
        round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        assert_eq!(state.files["a.pdf"].uploads.len(), 1);
    }

    #[test]
    fn in_progress_after_the_clients_repeats_keeps_the_ticket() {
        let (m, dir, st, c) = one_file("inprog");
        let a = args(&dir, &st, &m.base());
        m.answer("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"idempotency.in_progress"}"#, false);
        let mut state = State::default();
        let r = round(Some(&c), &a, &mut state);
        assert!(r.infra.is_some(), "infrastructure, not a refusal");
        let e = State::load(&st).files["a.pdf"].clone();
        assert!(e.status == Status::Pending && e.ticket.is_some());
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, true);
        let mut state = State::load(&st);
        round(Some(&c), &a, &mut state);
        assert_eq!(state.files["a.pdf"].status, Status::Imported);
        assert_eq!(uploads(&m), 1, "the stored body again");
        let b = import_bodies(&m);
        assert_eq!(b.first(), b.last());
    }

    #[test]
    fn the_upload_count_is_saved_before_the_upload() {
        let (m, dir, st, c) = one_file("count");
        let a = args(&dir, &st, &m.base());
        // a single upload whose answer is lost counts as well
        m.queue("POST /upload/t1", 502, "");
        let mut state = State::default();
        let mut seen = Vec::new();
        let r = {
            let p = dir.join("a.pdf");
            let meta = std::fs::metadata(&p).unwrap();
            import_one(&c, &a, &p, meta.len(), mtime_of(&meta), None, now(), &BTreeMap::new(), &mut |e| seen.push((e.uploads.len(), e.ticket.is_some())))
        };
        assert_eq!(seen.first(), Some(&(1, false)), "counted and saved before the upload");
        let Outcome::Infra(_, e) = r else { panic!("infra") };
        assert_eq!(e.uploads.len(), 1);
        state.files.insert("a.pdf".into(), e);
        m.queue("POST /upload/t1", 502, "");
        round(Some(&c), &a, &mut state);
        assert!(state.files.values().all(|e| e.uploads.len() == 2), "the next try counts too");
    }

    #[test]
    fn an_invalid_ticket_is_logged_as_forgotten() {
        let (m, dir, st, c) = one_file("tinv-log");
        m.queue("POST /v1/modules/dms/ops/import", 409, r#"{"error_id":"ticket.invalid"}"#);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let mut state = State::default();
        let (_, said) = i3cm_tickets::capture(|| round(Some(&c), &args(&dir, &st, &m.base()), &mut state));
        assert_eq!(said, ["i3cm-scan: ticket forgotten: ticket.invalid; 10 bytes"]);
    }

    #[test]
    fn an_old_kernel_stops_the_importer() {
        let (m, dir, st, c) = one_file("old");
        m.answer("POST /v1/upload-tokens", 404, r#"{"error_id":"route.not_found"}"#, false);
        let mut state = State::default();
        let r = round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.as_deref().is_some_and(|s| s.contains("upload.kernel_too_old")), "{:?}", r.stopped);
        assert!(state.files.values().all(|e| e.status == Status::Pending && e.ticket.is_none()), "nothing booked");
    }

    #[test]
    fn no_ticket_in_notes_or_debug_output() {
        let (m, dir, st, c) = one_file("secret");
        m.answer("POST /v1/modules/dms/ops/import", 400, r#"{"error_id":"dms.bad_file","description":"cannot read tk_abc"}"#, false);
        let mut state = State::default();
        round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        let e = &state.files["a.pdf"];
        assert!(e.note.contains("tk_[redacted]") && !e.note.contains("tk_abc"), "{}", e.note);
        let e = Entry { ticket: Some(Ticket("tk_9".into())), ..Entry::new(1, 1, Status::Pending) };
        assert!(!format!("{e:?}").contains("tk_9"));
    }

    #[test]
    fn a_corrupt_state_file_is_an_error_not_a_new_start() {
        let d = tmp("corrupt");
        let p = d.join("state.json");
        assert!(State::read(&p).is_ok_and(|s| s.files.is_empty()), "no file: empty");
        std::fs::write(&p, b"{not json").unwrap();
        assert!(State::read(&p).is_err());
        std::fs::write(&p, br#"{"source":"s","files":{"a":{"size":"x"}}}"#).unwrap();
        assert!(State::read(&p).is_err());
    }

    /// A client that reads `token` from a file of its own, with a short tick and wait.
    fn watching(m: &Mock, name: &str, token: &str) -> (Client, PathBuf) {
        let p = tmp(&format!("{name}-token")).join("token");
        write_private(&p, token.as_bytes()).unwrap();
        let set = i3cm_token::Settings { tick: Duration::from_millis(30), wait: Duration::from_millis(300), pause: Duration::from_millis(20), who: "test".into() };
        let mut c = Client::watching(&m.base(), &p, set).unwrap();
        c.backoff = Duration::ZERO;
        (c, p)
    }

    fn carried(m: &Mock, route: &str, token: &str) -> usize {
        m.log().iter().filter(|l| l.starts_with(route) && l.contains(&format!(" auth=Bearer {token} "))).count()
    }

    #[test]
    fn a_new_token_file_is_taken_during_the_run_without_a_refusal() {
        let (m, dir, st, _) = one_file("token-timer");
        m.answer("GET /v1/drones/me", 200, r#"{"id":"drn_1"}"#, false);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let (c, p) = watching(&m, "token-timer", "tok-a");
        c.start_timer();
        write_private(&p, b"tok-b").unwrap();
        let t0 = std::time::Instant::now();
        while c.token_pending() || carried(&m, "GET /v1/drones/me", "tok-b") == 0 {
            assert!(t0.elapsed() < Duration::from_secs(2), "{:?}", m.log());
            std::thread::sleep(Duration::from_millis(10));
        }
        let mut state = State::default();
        let r = round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        assert_eq!(r.counts.get("imported"), Some(&1));
        assert_eq!(carried(&m, "POST /v1/modules/dms/ops/import", "tok-b"), 1);
        assert_eq!(State::load(&st).files["a.pdf"].status, Status::Imported);
    }

    #[test]
    fn a_revoked_token_with_a_new_file_repeats_the_call_once() {
        let (m, dir, st, _) = one_file("token-revoked");
        m.answer("GET /v1/drones/me", 200, r#"{"id":"drn_1"}"#, false);
        m.answer("POST /v1/modules/dms/ops/import", 200, r#"{"id":"doc1"}"#, false);
        let (c, p) = watching(&m, "token-revoked", "tok-a");
        // the first request of the run acknowledges the token
        c.acknowledge();
        assert!(m.log()[0].starts_with("GET /v1/drones/me "), "{:?}", m.log());
        m.revoke_bearer("tok-a");
        write_private(&p, b"tok-b").unwrap();
        let mut state = State::default();
        let r = round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.is_none() && r.infra.is_none());
        assert_eq!(r.counts.get("imported"), Some(&1));
        assert_eq!(uploads(&m), 1);
        assert_eq!(import_bodies(&m).len(), 1);
        let e = &State::load(&st).files["a.pdf"];
        assert_eq!((e.status, e.ticket.is_none()), (Status::Imported, true));
        assert!(!c.no_token_left());
    }

    #[test]
    fn no_token_accepted_stops_the_round_after_the_wait() {
        let (m, dir, st, _) = one_file("token-dead");
        let (c, _) = watching(&m, "token-dead", "tok-a");
        m.expire_bearer("tok-a");
        let mut state = State::default();
        let r = round(Some(&c), &args(&dir, &st, &m.base()), &mut state);
        assert!(r.stopped.as_deref().is_some_and(|s| s.contains("auth.expired_token")), "{:?}", r.stopped);
        assert!(c.no_token_left());
        assert_eq!(uploads(&m), 0);
    }
}
