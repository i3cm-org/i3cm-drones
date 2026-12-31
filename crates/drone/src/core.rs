//! The drone against the i3cm core and the module dms: the ladder.
//!
//! * [`CoreSource`] works through an ordered list of filters (the order is
//!   the priority). Each request starts at the first filter and asks the next
//!   one only when the earlier ones gave no lock to work on; a failed request
//!   is not "empty" and ends the request. From the first filter it takes the
//!   batch (one lock per runner), from each later one a single lock. The
//!   filters hand out work records (`dms:RenderRecord`): the record is
//!   locked, its `documentId` names the document whose content is downloaded
//!   (checked against `content.sha256`) into a work directory. The locks are
//!   kept alive while the workers run. With nothing to do it long-polls the
//!   first filter's events.
//! * [`CoreSink`] hands the result to `dms:render` for the document, with the
//!   record's lock, `I3cm-Lock-Release: true` and `contentHash`; images are
//!   uploaded first, only for `ok` (and `poor` on a stage whose `poor`
//!   carries text), and renamed (`images/<name>/<name>`). docling on a record
//!   whose document has `md` already is the pass after an earlier stage: only
//!   `ok` carries text there. Infrastructure trouble frees the lock and writes
//!   nothing, so the try never counts.
//! * Records on the [`SkipList`] of their filter are passed over; records
//!   reported `failed`, whose finished run was lost, or whose document was
//!   locked by someone else, rest for a while ([`FAILED_PAUSE`]).

use crate::images;
use crate::skip::{Reason, SkipList, MAX_LOCKS, TICKETS};
use crate::queue::{Item, Record, Sink, Source};
use crate::worker::{Rendition, RenditionOutcome};
use crate::job::Up;
use i3cm_core_client::{idempotency_key, Error};
use crate::held::HeldExt;
use i3cm_token::Client;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Locks held: record id → lock id.
pub type Held = Arc<Mutex<HashMap<String, String>>>;

/// Records left alone for a while, with the time they were put there: after
/// `failed` (the filter offers them again at once, and a quick retry of the
/// same failure helps nobody), after a finished run was lost before dms
/// counted it, and after `lock.held`. They rest for [`FAILED_PAUSE`].
pub type Cooling = Arc<Mutex<HashMap<String, Instant>>>;

/// How long a resting record is left alone.
pub const FAILED_PAUSE: Duration = Duration::from_secs(600);

/// Set when `dms:render` refused the worker's stage (`dms.bad_stage`): a
/// setup error, the process ends with exit code 2.
pub static BAD_SETUP: AtomicBool = AtomicBool::new(false);

/// Where the verdict's numbers go until dms has fields for them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Metrics {
    /// `pages`, `chars`, `tables` as fields of `dms:render` (dms 0.2.b).
    Fields,
    /// `pages=…; chars=…; tables=…` in the note (until then).
    Note,
}

thread_local! {
    static SAID: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

/// A log line of the ladder; tests read them with [`capture`].
fn say(line: String) {
    eprintln!("{line}");
    SAID.with(|c| {
        if let Some(v) = c.borrow_mut().as_mut() {
            v.push(line);
        }
    });
}

/// Runs `f` and gives back the ladder's log lines written on this thread.
#[cfg(test)]
pub fn capture<R>(f: impl FnOnce() -> R) -> (R, Vec<String>) {
    let before = SAID.with(|c| c.borrow_mut().replace(Vec::new()));
    let r = f();
    let lines = SAID.with(|c| std::mem::replace(&mut *c.borrow_mut(), before)).unwrap_or_default();
    (r, lines)
}

/// Pauses and waits of the ladder (shorter in tests).
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// A resting record (after `failed`, a lost run, `lock.held`).
    pub rest: Duration,
    /// Wait after a failed lock request, or when only resting or listed
    /// records came.
    pub retry: Duration,
    /// Longest wait for events of the first filter, in seconds.
    pub events: u32,
    /// A later filter that failed [`ERRORS_IN_A_ROW`] times in a row is not
    /// asked for this long (nor the filters after it).
    pub error_pause: Duration,
    /// A later filter that reported [`FAILED_IN_A_ROW`] times `failed` is not
    /// asked for this long (nor the filters after it).
    pub brake: Duration,
    /// A later filter that gave three full windows of records not to work
    /// on is not asked for this long; it counts as empty meanwhile.
    pub full_pause: Duration,
    /// No new work for this long after the account's limits refused an
    /// upload (`upload.staging_full`, `ticket.too_many`).
    pub lasting: Duration,
    /// At most one line per direction for a change to a later filter and back.
    pub switch_log: Duration,
    /// A line when full-window pauses follow each other this long.
    pub long_quiet: Duration,
    /// At most one line this often for `failed` in a row from the first filter.
    pub failed_log: Duration,
}

impl Default for Timing {
    fn default() -> Timing {
        Timing {
            rest: FAILED_PAUSE,
            retry: Duration::from_secs(30),
            events: 55,
            error_pause: Duration::from_secs(600),
            brake: Duration::from_secs(3600),
            full_pause: Duration::from_secs(3600),
            lasting: Duration::from_secs(60),
            switch_log: Duration::from_secs(60),
            long_quiet: Duration::from_secs(24 * 3600),
            failed_log: Duration::from_secs(3600),
        }
    }
}

/// Failed lock requests in a row at a later filter before it pauses.
pub const ERRORS_IN_A_ROW: u32 = 20;
/// `failed` reported in a row from a later filter before it pauses.
pub const FAILED_IN_A_ROW: u32 = 10;
/// Full windows in a row at a later filter before it pauses.
const FULL_IN_A_ROW: u32 = 3;
/// Changes of the content in a row on one record (a hash that differs, or
/// `dms.content_changed`/`version.changed`) before it is listed.
const CHANGES_IN_A_ROW: u32 = 3;

#[derive(Default)]
struct LaneState {
    /// Failed lock requests in a row (later filters).
    errors: u32,
    /// Not asked until then, nor the filters after it (errors, brake).
    blocked_until: Option<Instant>,
    /// `failed` reported in a row, and the last note.
    failed: u32,
    last_failed: String,
    failed_logged: Option<Instant>,
    /// Full windows in a row (later filters).
    full: u32,
    /// Not asked until then; counts as empty meanwhile.
    quiet_until: Option<Instant>,
    /// When the pauses for full windows began, and the last line about it.
    quiet_since: Option<Instant>,
    quiet_logged: Option<Instant>,
}

/// One filter of the ordered list.
struct Lane {
    filter: String,
    skip: Mutex<Arc<SkipList>>,
    st: Mutex<LaneState>,
}

/// What the source and the sink of the ladder share: the filters with their
/// skip lists, pauses and counts, and the records at rest.
pub struct Ladder {
    lanes: Vec<Lane>,
    cooling: Cooling,
    /// The filter (index) each record's last lock came from.
    origin: Mutex<HashMap<String, usize>>,
    /// Per record: hashes that differed and content changes, in a row.
    /// The third: refusals without a way of their own, and records that
    /// could not be prepared.
    changes: Mutex<HashMap<String, (u32, u32, u32)>>,
    /// No new work until then.
    hold_until: Mutex<Option<Instant>>,
    /// The filter the last work came from, and the last lines about changes
    /// to a later filter and back.
    switch: Mutex<(usize, Option<Instant>, Option<Instant>)>,
    /// Records refused for rights since the last success (source and sink):
    /// reaching the limit stops the drone; of them, refusals on `render`.
    denials: i3cm_core_client::Denials,
    render_denied: std::sync::atomic::AtomicUsize,
    /// Gone answers of `render` in a row (no success between).
    gone: crate::job::GoneStreak,
    pub timing: Timing,
}

impl Ladder {
    pub fn new(filters: &[String], timing: Timing) -> Arc<Ladder> {
        let filters: Vec<String> = if filters.is_empty() { vec![String::new()] } else { filters.to_vec() };
        Arc::new(Ladder {
            lanes: filters.into_iter().map(|filter| Lane { filter, skip: Mutex::new(Arc::new(SkipList::in_memory())), st: Mutex::default() }).collect(),
            cooling: Arc::default(),
            origin: Mutex::default(),
            changes: Mutex::default(),
            hold_until: Mutex::new(None),
            switch: Mutex::new((0, None, None)),
            denials: Default::default(),
            render_denied: Default::default(),
            gone: Default::default(),
            timing,
        })
    }

    /// Counts a refusal of rights on `record`; stops the drone at the limit.
    /// When the refusals came on `render`, the line names the likely cause.
    fn denied(&self, record: &str, stop: &AtomicBool, render: bool) {
        let f = if render { self.render_denied.fetch_add(1, Ordering::Relaxed) + 1 } else { self.render_denied.load(Ordering::Relaxed) };
        if self.denials.denied(record) {
            let n = i3cm_core_client::MAX_DENIED_IN_A_ROW;
            let why = if f >= n as usize { "; render was refused: the profile probably lacks derive on the documents or write on the records" } else { "" };
            say(format!("core: rights refused on {n} records since the last success{why}; stopping"));
            stop.store(true, Ordering::Relaxed);
        }
    }

    /// A success on `record`: the counts of refusals in a row start again.
    fn success(&self, record: &str) {
        self.denials.ok();
        self.render_denied.store(0, Ordering::Relaxed);
        self.gone.reset();
        TICKETS.ok(record);
    }

    fn lane(&self, i: usize) -> &Lane {
        &self.lanes[i.min(self.lanes.len() - 1)]
    }

    pub fn filter(&self, i: usize) -> &str {
        &self.lane(i).filter
    }

    pub fn skip(&self, i: usize) -> Arc<SkipList> {
        self.lane(i).skip.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub fn cooling(&self) -> Cooling {
        self.cooling.clone()
    }

    /// Records still within their rest; older entries are dropped.
    fn resting(&self) -> HashSet<String> {
        let mut c = self.cooling.lock().unwrap();
        c.retain(|_, at| at.elapsed() < self.timing.rest);
        c.keys().cloned().collect()
    }

    /// Lets a record rest.
    fn rest(&self, record: &str) {
        self.cooling.lock().unwrap().insert(record.to_string(), Instant::now());
    }

    /// No new work for a while (the account's limits).
    fn hold(&self) {
        *self.hold_until.lock().unwrap() = Some(Instant::now() + self.timing.lasting);
    }

    /// How long no new work is to be taken.
    pub fn held_for(&self) -> Duration {
        self.hold_until.lock().unwrap().map(|t| t.saturating_duration_since(Instant::now())).unwrap_or_default()
    }

    /// Whether filter `i` pauses after errors or `failed` in a row.
    #[cfg(test)]
    pub fn blocked(&self, i: usize) -> bool {
        self.lane(i).st.lock().unwrap().blocked_until.is_some_and(|t| Instant::now() < t)
    }

    /// Whether filter `i` pauses after full windows.
    #[cfg(test)]
    pub fn quiet(&self, i: usize) -> bool {
        self.lane(i).st.lock().unwrap().quiet_until.is_some_and(|t| Instant::now() < t)
    }

    /// A content change on `record` (`which` 0: the hash differed, 1: the
    /// module said so, 2: a refusal without a way of its own); true at the
    /// limit, when the counts start again.
    fn changed(&self, record: &str, which: usize) -> bool {
        let mut m = self.changes.lock().unwrap();
        if m.len() >= 10_000 {
            m.clear();
        }
        let e = m.entry(record.to_string()).or_default();
        let n = match which {
            0 => &mut e.0,
            1 => &mut e.1,
            _ => &mut e.2,
        };
        *n += 1;
        let at_limit = *n >= CHANGES_IN_A_ROW;
        if at_limit {
            m.remove(record);
        }
        at_limit
    }

    /// A refusal of `record` without a way of its own (or a record that
    /// could not be prepared): it rests, so it does not come back at once;
    /// three in a row list it for a day. The lock is freed by the caller.
    fn refused(&self, record: &str, lane: usize, why: &str) {
        self.rest(record);
        let why = i3cm_tickets::redact(why);
        if self.changed(record, 2) {
            say(format!("core: {record}: {why}; refused {CHANGES_IN_A_ROW} times in a row, left out for a day"));
            self.skip(lane).add(record, Reason::Refused);
        } else {
            say(format!("core: {record}: {why}; rests 10 minutes"));
        }
    }

    /// Any other end of a job on `record`: the counts of changes start again.
    /// dms says the content changed under the call (`dms.content_changed`,
    /// `version.changed`, or `done: "content_changed"`): no success, no
    /// report, no pause; on the third in a row the record is listed.
    fn content_changed(&self, record: &str, document: &str, skip: &SkipList) {
        if self.changed(record, 1) {
            say(format!("core: {record}: the content of {document} changed {CHANGES_IN_A_ROW} times in a row; left out for 4 hours"));
            skip.add(record, Reason::ContentChanging);
        }
    }

    fn settled(&self, record: &str) {
        self.changes.lock().unwrap().remove(record);
    }

    /// An outcome dms took from filter `i`: `failed` in a row pauses a later
    /// filter and the ones after it, and is only told for the first.
    fn reported(&self, i: usize, outcome: RenditionOutcome, note: &str) {
        let lane = self.lane(i);
        let mut st = lane.st.lock().unwrap();
        if outcome != RenditionOutcome::Failed {
            st.failed = 0;
            return;
        }
        st.failed += 1;
        st.last_failed = i3cm_tickets::redact(&note.chars().take(200).collect::<String>());
        if i > 0 {
            if st.failed >= FAILED_IN_A_ROW {
                say(format!("core: {} failed in a row from {} (last: {}); this filter and the ones after it rest for {} minutes", st.failed, lane.filter, st.last_failed, self.timing.brake.as_secs() / 60));
                st.blocked_until = Some(Instant::now() + self.timing.brake);
                st.failed = 0;
            }
        } else if st.failed >= FAILED_IN_A_ROW && st.failed_logged.is_none_or(|t| t.elapsed() >= self.timing.failed_log) {
            say(format!("core: {} failed in a row from {} (last: {})", st.failed, lane.filter, st.last_failed));
            st.failed_logged = Some(Instant::now());
        }
    }

    /// Work came from filter `i`: a line when the drone changes to a later
    /// filter or back to the first, at most one per direction a while.
    fn took_from(&self, i: usize) {
        let mut s = self.switch.lock().unwrap();
        let (last, to_later, back) = *s;
        if (i > 0) != (last > 0) {
            let at = if i > 0 { to_later } else { back };
            if at.is_none_or(|t| t.elapsed() >= self.timing.switch_log) {
                if i > 0 {
                    say(format!("core: the earlier filters are empty; working on {}", self.filter(i)));
                    s.1 = Some(Instant::now());
                } else {
                    say(format!("core: back to {}", self.filter(0)));
                    s.2 = Some(Instant::now());
                }
            }
        }
        s.0 = i;
    }
}

pub struct CoreSource {
    client: Arc<Client>,
    ladder: Arc<Ladder>,
    ttl: u32,
    batch: u32,
    work: PathBuf,
    until: Instant,
    stop: Arc<AtomicBool>,
    buf: Mutex<VecDeque<Item>>,
    fetching: Mutex<Waits>,
    held: Held,
    /// Larger contents are not downloaded; dms gets `skipped`.
    pub max_bytes: u64,
    /// Stage and tool for that `skipped` (the worker is not involved).
    stage: String,
    tool: String,
    /// Named records instead of the filters (`--objects`): taken one by one,
    /// then the source ends.
    objects: Mutex<Option<VecDeque<String>>>,
    /// `404 filter.unknown` in a row per filter (its lock and its events).
    filters: crate::job::FilterRefusals,
    /// The version of dms: from [`EVENT_LISTS_DMS`] on the drone follows
    /// the event lists; not set: the first filter's events as before.
    dms: std::sync::OnceLock<Arc<crate::dms_version::Watch>>,
    /// `--events-filter` (from dms 0.7.0-alpha.20 on).
    events_filter: std::sync::OnceLock<String>,
}

use crate::dms_version::{EVENT_LISTS_DMS, UNBINDABLE_LISTS_DMS};

/// The event list of documents with new content (dms 0.7.0-alpha.20).
pub const CONTENT_PENDING_EVENTS: &str = "dms:contentPendingEvents";

/// The longest single wait on one event list while several are followed;
/// they are asked in turn, each with its own cursor.
const EVENTS_SLICE: u32 = 5;

/// An event list the drone follows.
#[derive(Debug, Clone, PartialEq)]
struct Stream {
    name: String,
    kind: Listed,
    /// Its cursor.
    next: Option<String>,
}

/// The waits for events, held by the one thread that asks the core.
#[derive(Debug, Default)]
struct Waits {
    /// The cursor of the first filter's events (dms before 0.7.0-alpha.20).
    cursor: Option<String>,
    /// The event lists followed (dms 0.7.0-alpha.20 and later).
    streams: Vec<Stream>,
    /// Derived event lists that answered `filter.unknown`, and lists that
    /// answered `filter.not_bindable`: not asked again until the version
    /// of dms changes.
    dropped: HashSet<String>,
    /// The version of dms the lists were derived for.
    dms: Option<String>,
}

impl Waits {
    /// The version of dms now: a change asks the dropped lists again.
    fn seen(&mut self, dms: Option<&str>) {
        if self.dms.as_deref() != dms {
            self.dropped.clear();
            self.dms = dms.map(String::from);
        }
    }
}

/// What an event list stands for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Listed {
    /// `<list>Events` of a dms filter: only `enter` wakes; `filter.unknown`
    /// drops it (no event lists: the work lists in pauses).
    Derived,
    /// `--events-filter`, or the events of a filter of another module:
    /// only `enter` wakes; `filter.unknown` counts towards the stop.
    Named,
    /// `dms:contentPendingEvents`: any event wakes; `filter.unknown`
    /// drops it.
    Pending,
}

/// What a wait on the event lists gave.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Woken {
    /// Ask the work lists now.
    Work,
    /// The time ran out (or nothing is left to follow): ask them as after
    /// a pause.
    Quiet,
    /// The drone stops.
    Stop,
}

/// The event lists a renderer follows for these filters against dms
/// version `dms`: from [`EVENT_LISTS_DMS`] on `<list>Events` for each dms
/// filter (or `events`, `--events-filter`, when set, for all of them),
/// the events of each filter of another module, and
/// [`CONTENT_PENDING_EVENTS`]. Empty for an older dms, one not read, or no
/// dms filter: the first filter's events, as before (`events` ignored).
pub fn event_lists(filters: &[String], events: &str, dms: Option<&str>) -> Vec<(String, Listed)> {
    if !dms.is_some_and(|v| crate::dms_version::at_least(v, EVENT_LISTS_DMS)) || !filters.iter().any(|f| is_dms_filter(f)) {
        return Vec::new();
    }
    let mut lists: Vec<(String, Listed)> = Vec::new();
    for f in filters {
        let name = f.trim_start_matches('@');
        let (name, kind) = match (is_dms_filter(f), events.is_empty()) {
            (false, _) => (name.to_string(), Listed::Named),
            (true, true) => (format!("{name}Events"), Listed::Derived),
            (true, false) => (events.trim_start_matches('@').to_string(), Listed::Named),
        };
        if !lists.iter().any(|(n, _)| *n == name) {
            lists.push((name, kind));
        }
    }
    lists.push((CONTENT_PENDING_EVENTS.to_string(), Listed::Pending));
    lists
}

/// The events of the start line: the event lists followed, else the
/// first filter's events (`events` ignored), or `no events (pauses)` where dms carries none
/// for its work lists (0.6.0-alpha.5 up to 0.7.0-alpha.20).
pub fn events_line(filters: &[String], events: &str, dms: &crate::dms_version::Reading) -> String {
    let lists = event_lists(filters, events, dms.version());
    if !lists.is_empty() {
        return format!("events {}", lists.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>().join(", "));
    }
    let first = filters.first().map(String::as_str).unwrap_or("");
    let unbindable = is_dms_filter(first) && dms.version().is_some_and(|v| crate::dms_version::at_least(v, UNBINDABLE_LISTS_DMS));
    if unbindable {
        format!("no events (pauses): dms before {EVENT_LISTS_DMS} has no event lists")
    } else {
        format!("events {}", first.trim_start_matches('@'))
    }
}

/// Default limit for one content: the runner's scratch space is a tmpfs.
pub const MAX_BYTES: u64 = 2 << 30;

/// What one request for work gave.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct Round {
    /// Items put into the buffer.
    pub taken: usize,
    /// Locks passed over: resting or listed records.
    pub passed: usize,
    /// Records worked on (also those that ended without an item).
    pub tried: usize,
}

/// A stage dms does not know: a setup error; the drone stops with exit code 2.
/// `done: "content_changed"` (dms 0.6.0-alpha.5): settled like
/// `dms.content_changed`, not as a success.
fn is_content_changed(body: &Value) -> bool {
    body.get("done").and_then(Value::as_str) == Some("content_changed")
}

fn bad_stage(stage: &str, worker: &str, stop: &AtomicBool) {
    say(format!("core: dms refuses the stage {stage} of the worker {worker} (dms.bad_stage); this worker does not belong on the ladder; stopping with exit code 2"));
    BAD_SETUP.store(true, Ordering::Relaxed);
    stop.store(true, Ordering::Relaxed);
}

/// An attribute of a typed part of an object view (`parts[].attributes`).
pub fn part_attr<'v>(o: &'v Value, attr: &str) -> Option<&'v Value> {
    o["parts"].as_array().into_iter().flatten().map(|t| &t["attributes"][attr]).find(|v| !v.is_null())
}

fn version_of(o: &Value) -> String {
    o.get("_version").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default()
}

/// A content hash as dms takes it: 64 hex characters.
fn valid_sha256(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Whether a filter is one of the module dms (`@dms:…`): its objects must be
/// work records.
fn is_dms_filter(filter: &str) -> bool {
    filter.trim_start_matches('@').starts_with("dms:")
}

/// The filters in their order, each once (compared without a leading `@`):
/// an error names the first one given twice.
pub fn check_filters(filters: &[String]) -> Result<(), String> {
    let mut seen = HashSet::new();
    for f in filters {
        if !seen.insert(f.trim_start_matches('@')) {
            return Err(format!("filter {f} is named twice"));
        }
    }
    Ok(())
}

impl CoreSource {
    #[allow(clippy::too_many_arguments)]
    pub fn new(client: Arc<Client>, filters: &[String], worker: &str, ttl: u32, batch: u32, work: PathBuf, until: Instant, stop: Arc<AtomicBool>) -> std::io::Result<Arc<Self>> {
        Self::with_timing(client, filters, worker, ttl, batch, work, until, stop, Timing::default())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_timing(client: Arc<Client>, filters: &[String], worker: &str, ttl: u32, batch: u32, work: PathBuf, until: Instant, stop: Arc<AtomicBool>, timing: Timing) -> std::io::Result<Arc<Self>> {
        std::fs::create_dir_all(&work)?;
        let s = Arc::new(CoreSource {
            client,
            ladder: Ladder::new(filters, timing),
            ttl: ttl.clamp(10, 3600),
            batch: batch.max(1),
            work,
            until,
            stop,
            buf: Mutex::new(VecDeque::new()),
            fetching: Mutex::new(Waits::default()),
            held: Arc::new(Mutex::new(HashMap::new())),
            max_bytes: MAX_BYTES,
            stage: stage_of(worker).to_string(),
            tool: worker.to_string(),
            objects: Mutex::new(None),
            filters: Default::default(),
            dms: Default::default(),
            events_filter: Default::default(),
        });
        // Keep the locks alive at half their time.
        let me = Arc::downgrade(&s);
        std::thread::spawn(move || loop {
            let Some(s) = me.upgrade() else { break };
            let pause = Duration::from_secs((s.ttl / 2).max(5) as u64);
            if s.stop.load(Ordering::Relaxed) {
                break;
            }
            drop(s);
            std::thread::sleep(pause);
            let Some(s) = me.upgrade() else { break };
            s.refresh_all();
        });
        Ok(s)
    }

    pub fn held(&self) -> Held {
        self.held.clone()
    }

    /// What the sink shares with this source.
    pub fn ladder(&self) -> Arc<Ladder> {
        self.ladder.clone()
    }

    /// The skip lists of the filters, in their order. Without them: lists
    /// in memory.
    pub fn use_skips(&self, skips: Vec<Arc<SkipList>>) {
        for (lane, s) in self.ladder.lanes.iter().zip(skips) {
            *lane.skip.lock().unwrap() = s;
        }
    }

    /// The version of dms, watched: from [`EVENT_LISTS_DMS`] on the drone
    /// follows the event lists of its filters.
    pub fn use_dms(&self, dms: Arc<crate::dms_version::Watch>) {
        let _ = self.dms.set(dms);
    }

    /// `--events-filter`: from dms 0.7.0-alpha.20 on followed instead of
    /// the dms filters' event lists; ignored before, as in 0.7.0.
    pub fn use_events_filter(&self, f: &str) {
        if !f.is_empty() {
            let _ = self.events_filter.set(f.to_string());
        }
    }

    /// The records at rest; the sink adds to it.
    #[cfg(test)]
    pub fn cooling(&self) -> Cooling {
        self.ladder.cooling()
    }

    fn refresh_all(&self) {
        let locks: Vec<(String, String)> = self.held.lock().unwrap().iter().map(|(o, l)| (o.clone(), l.clone())).collect();
        for (obj, lock) in locks {
            match self.client.refresh_lock_held(&lock, self.ttl) {
                Ok(()) => {}
                Err(Error::Infra(m)) => eprintln!("core: refresh {lock} for {obj}: {m} (will retry)", m = i3cm_tickets::redact(&m)),
                Err(e) => {
                    // Expired or broken: the record is no longer ours.
                    eprintln!("core: lock {lock} for {obj} lost: {e}", e = i3cm_tickets::redact(&e.to_string()));
                    self.held.lock().unwrap().remove(&obj);
                }
            }
        }
    }

    /// Reads a granted record and its document and downloads the content
    /// into the work directory. `Ok(None)`: nothing to run, the lock is
    /// freed or answered (too large: `skipped`).
    fn prepare(&self, record: &str, lock: &str, lane: usize) -> Result<Option<Item>, Error> {
        let skip = self.ladder.skip(lane);
        let filter = self.ladder.filter(lane).to_string();
        let gone = |e: &Error| matches!(e, Error::Refused { status: 404, .. });
        let r = match self.client.get(&format!("/v1/objects/{record}")) {
            Ok(r) => r.body,
            Err(e) if gone(&e) => {
                self.free(record);
                say(format!("core: record {record} is gone ({}); lock released", e.error_id()));
                if crate::job::gone_404(&e, &[record]) {
                    self.gone_seen(record);
                }
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let Some(document) = part_attr(&r, "documentId").and_then(Value::as_str).filter(|d| !d.is_empty()).map(String::from) else {
            self.free(record);
            if is_dms_filter(&filter) || filter.is_empty() {
                say(format!("core: {record} from {filter} names no documentId: dms is older than 0.5.0, or the profile lacks the read right on the record; stopping"));
                self.stop.store(true, Ordering::Relaxed);
            } else {
                say(format!("core: {record} from {filter} names no documentId; left out for a day"));
                skip.add(record, Reason::NoRecord);
            }
            return Ok(None);
        };
        let has_md = part_attr(&r, "hasMd").and_then(Value::as_bool).unwrap_or(false);
        // The record's state when we took it: part of the render key, so each
        // new try gets a new key and a repeat of the same try the same one.
        let version = version_of(&r);
        if version.is_empty() {
            // No key without it: as if the core had not answered.
            self.free(record);
            self.ladder.rest(record);
            say(format!("core: record {record} has no _version; lock released, it rests"));
            return Ok(None);
        }
        let o = match self.client.get(&format!("/v1/objects/{document}")) {
            Ok(o) => o.body,
            Err(e) if gone(&e) => {
                self.free(record);
                say(format!("core: {record}: document {document} deleted or not readable (read right?); left out for a day"));
                skip.add(record, Reason::Unreadable);
                if crate::job::gone_404(&e, &[document.as_str(), record]) {
                    self.gone_seen(record);
                }
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let c = o.get("content").cloned().unwrap_or(Value::Null);
        let s = |k: &str| c.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();
        let (sha, mt, filename) = (s("sha256").to_ascii_lowercase(), s("mediaType"), s("filename"));
        if !valid_sha256(&sha) {
            self.free(record);
            say(format!("core: {record}: document {document} has no valid content.sha256; left out for a day"));
            skip.add(record, Reason::Unreadable);
            return Ok(None);
        }
        let content_hash = format!("sha256:{sha}");
        let size = c.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
        if size > self.max_bytes {
            let body = json!({"id": document, "stage": self.stage, "outcome": "skipped", "tool": self.tool, "contentHash": content_hash,
                              "note": format!("content of {size} bytes exceeds the drone's limit of {}", self.max_bytes)});
            let key = idempotency_key(&["i3cm-drone", &document, &sha, &self.stage, &version, "skipped-size"]);
            self.held.lock().unwrap().remove(record);
            match self.client.module_op_held("dms", "render", &body, &key, Some((lock, true))) {
                // dms 0.6.0-alpha.5: a record taken by the mark of new
                // content for another tool family; as dms.content_changed.
                Ok(rep) if is_content_changed(&rep.body) => {
                    let _ = self.client.release_lock_held(lock);
                    self.ladder.content_changed(record, &document, &skip);
                }
                Ok(rep) => {
                    self.ladder.success(record);
                    self.ladder.settled(record);
                    crate::job::protected_over(record);
                    if rep.body.get("done").is_some() {
                        let _ = self.client.release_lock_held(lock);
                    } else {
                        self.ladder.reported(lane, RenditionOutcome::Skipped, "");
                    }
                    eprintln!("core: {record}: {document} of {size} bytes, skipped");
                }
                Err(e) => {
                    let _ = self.client.release_lock_held(lock);
                    // a protected room (400 or 403): not counted, not a
                    // refusal of rights; the record rests, longer each time
                    if e.error_id() == crate::job::PROTECTED {
                        self.ladder.settled(record);
                        crate::job::rest_protected(&skip, record, &format!("skipped (too large) of {document}"));
                        return Ok(None);
                    }
                    if i3cm_core_client::stops_all(&e) {
                        return Err(e);
                    }
                    if e.error_id() == "dms.bad_stage" {
                        bad_stage(&self.stage, &self.tool, &self.stop);
                    } else if i3cm_core_client::is_denied(&e) {
                        eprintln!("core: {record}: skipped not recorded ({e})", e = i3cm_tickets::redact(&e.to_string()));
                        self.ladder.denied(record, &self.stop, false);
                    } else if matches!(e, Error::Refused { .. }) {
                        self.ladder.refused(record, lane, &format!("skipped (too large) refused: {}", e.error_id()));
                    } else {
                        self.ladder.rest(record);
                        eprintln!("core: {record}: skipped not recorded ({e}); it rests", e = i3cm_tickets::redact(&e.to_string()));
                    }
                }
            }
            return Ok(None);
        }
        // `text/html; charset=utf-8` and `TEXT/HTML` are text/html.
        let mt_norm = mt.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        // The name's extension only as letters and digits: never a path.
        let name_ext: String = filename.rsplit_once('.').map(|(_, e)| e).unwrap_or("").chars().filter(|c| c.is_ascii_alphanumeric()).take(10).collect::<String>().to_ascii_lowercase();
        let ext = match mt_norm.as_str() {
            "application/pdf" => "pdf",
            "image/tiff" => "tif",
            "image/jpeg" => "jpg",
            "image/png" => "png",
            "image/webp" => "webp",
            "image/bmp" => "bmp",
            "image/gif" => "gif",
            "text/plain" => "txt",
            "text/markdown" => "md",
            "text/html" => "html",
            "text/csv" => "csv",
            "application/vnd.oasis.opendocument.text" => "odt",
            "application/vnd.oasis.opendocument.spreadsheet" => "ods",
            "application/vnd.oasis.opendocument.presentation" => "odp",
            "application/msword" => "doc",
            "application/vnd.ms-excel" => "xls",
            "application/vnd.ms-powerpoint" => "ppt",
            "application/rtf" | "text/rtf" => "rtf",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document" => "docx",
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" => "xlsx",
            "application/vnd.openxmlformats-officedocument.presentationml.presentation" => "pptx",
            // Text parts of mails that are plain text for a reader: delivery
            // reports, headers, calendars; AMP is HTML.
            "message/delivery-status" | "text/rfc822-headers" | "text/calendar" | "application/ics" => "txt",
            "text/x-amp-html" => "html",
            "text/x-csv" | "text/comma-separated-values" => "csv",
            "text/x-markdown" => "md",
            _ if !name_ext.is_empty() => name_ext.as_str(),
            _ => "bin",
        };
        let path = self.work.join(format!("{record}.{ext}"));
        let mut f = std::fs::File::create(&path).map_err(|e| Error::Infra(format!("work file: {e}")))?;
        let got = self.client.download(&document, &mut f);
        drop(f);
        if let Err(e) = got {
            let _ = std::fs::remove_file(&path);
            // kernel 0.13.0-alpha.4: 404 naming the document for one the
            // account cannot see, as for one that is gone: done, no success
            if crate::job::gone_404(&e, &[document.as_str(), record]) {
                self.free(record);
                self.ladder.settled(record);
                skip.add(record, Reason::Gone);
                say(format!("core: {record}: the content of {document} is gone or not visible to this account (404 object.not_found); lock released, nothing run"));
                self.gone_seen(record);
                return Ok(None);
            }
            return Err(e);
        }
        // The content must be the one the hash names: it is sent back as
        // `contentHash`, and a run on other bytes would be stored for it.
        let now = i3cm_core_client::sha256_file(&path).unwrap_or_default();
        if now != sha {
            let _ = std::fs::remove_file(&path);
            self.free(record);
            if self.ladder.changed(record, 0) {
                say(format!("core: {record}: the content of {document} ({size} bytes) differed from its hash {CHANGES_IN_A_ROW} times in a row; left out for 4 hours"));
                skip.add(record, Reason::HashDiffers);
            } else {
                eprintln!("core: {record}: the content of {document} differs from its hash; lock released, nothing run");
            }
            return Ok(None);
        }
        // Without a usable media type the content decides: a PDF
        // or an image named .bin still goes to its rung.
        let path = if mt_norm == "application/octet-stream" || !KNOWN_EXTS.contains(&ext) {
            match sniff_ext(&path) {
                Some(real) if real != ext => {
                    let to = self.work.join(format!("{record}.{real}"));
                    if let Err(e) = std::fs::rename(&path, &to) {
                        let _ = std::fs::remove_file(&path);
                        return Err(Error::Infra(format!("work file: {e}")));
                    }
                    to
                }
                _ => path,
            }
        } else {
            path
        };
        let frozen = o.get("frozen").and_then(Value::as_bool).unwrap_or(false);
        let mut tags = serde_json::Map::new();
        tags.insert("lock".into(), json!(lock));
        tags.insert("documentId".into(), json!(document));
        tags.insert("sha256".into(), json!(sha));
        tags.insert("mediaType".into(), json!(mt));
        tags.insert("filename".into(), json!(filename));
        tags.insert("version".into(), json!(version));
        tags.insert("hasMd".into(), json!(has_md));
        tags.insert("frozen".into(), json!(frozen));
        tags.insert("lane".into(), json!(lane));
        Ok(Some(Item { key: record.to_string(), path, tags }))
    }

    /// Works on these records only, then ends (instead of the filters).
    pub fn only_objects(&self, ids: Vec<String>) {
        *self.objects.lock().unwrap() = Some(ids.into());
    }

    fn objects_mode(&self) -> bool {
        self.objects.lock().unwrap().is_some()
    }

    /// One request for work: the filters in their order until one gives
    /// locks to work on (see the module's description).
    pub fn take_more(&self) -> Result<Round, Error> {
        let named: Option<Vec<String>> = self.objects.lock().unwrap().as_mut().map(|q| (0..self.batch).filter_map(|_| q.pop_front()).collect());
        if let Some(ids) = named {
            // Named records are asked for on purpose: no rest, no list.
            let mut round = Round::default();
            let mut later = Vec::new();
            for id in ids {
                match self.client.lock_object_held(&id, self.ttl) {
                    Ok(g) => {
                        for g in g {
                            if self.stop.load(Ordering::Relaxed) {
                                later.push(g.lock);
                                continue;
                            }
                            round.tried += 1;
                            match self.work_on(&g.object, &g.lock, 0) {
                                Ok(n) => round.taken += n,
                                Err(e) => {
                                    self.release_all(&later);
                                    return Err(e);
                                }
                            }
                        }
                    }
                    Err(e) if i3cm_core_client::stops_all(&e) => return Err(e),
                    Err(e) => eprintln!("core: {id}: not locked ({e}); left out", e = i3cm_tickets::redact(&e.to_string())),
                }
            }
            self.release_all(&later);
            return Ok(round);
        }
        // Paused by the drone's configuration: no lock (the wait for events
        // after an empty round follows).
        if crate::dconfig::hold_while_paused(&self.stop, crate::run_until()) {
            return Ok(Round::default());
        }
        let resting = self.ladder.resting();
        let mut round = Round::default();
        // Locks on resting and listed records are held until the request
        // ends, so the filter hands out the records behind them; then they
        // are freed.
        let mut later = Vec::new();
        let out = self.take_lanes(&resting, &mut round, &mut later);
        self.release_all(&later);
        if out.is_ok() && round.tried == 0 && round.passed == 0 {
            // An empty lock is how a pause shows: read the configuration.
            crate::dconfig::noticed_empty();
        }
        out.map(|_| round)
    }

    fn take_lanes(&self, resting: &HashSet<String>, round: &mut Round, later: &mut Vec<String>) -> Result<(), Error> {
        let t = self.ladder.timing;
        for (i, lane) in self.ladder.lanes.iter().enumerate() {
            {
                let mut st = lane.st.lock().unwrap();
                if st.blocked_until.is_some_and(|u| Instant::now() < u) {
                    // A pause after errors or failures is not "empty": the
                    // filters after it are not asked either.
                    return Ok(());
                }
                st.blocked_until = None;
                if st.quiet_until.is_some_and(|u| Instant::now() < u) {
                    continue;
                }
            }
            let want = if i == 0 { self.batch } else { 1 };
            let skip = lane.skip.lock().unwrap().clone();
            let resting_here = {
                let origin = self.ladder.origin.lock().unwrap();
                resting.iter().filter(|r| origin.get(*r) == Some(&i)).count() as u32
            };
            let granted = match self.client.lock_by_filter_held(&lane.filter, skip.limit(want, resting_here), self.ttl) {
                Ok(g) => {
                    crate::job::lock_not_protected();
                    lane.st.lock().unwrap().errors = 0;
                    // an empty grant leaves the count of `filter.unknown` as it is
                    if !g.is_empty() {
                        self.filters.ok(&lane.filter);
                    }
                    g
                }
                // a protected area: this lane pauses, growing up to an hour
                Err(e) if crate::job::lock_protected(&e, &skip, "core", &lane.filter) => {
                    lane.st.lock().unwrap().blocked_until = Some(Instant::now() + crate::job::lock_protected_wait());
                    Vec::new()
                }
                Err(e) if self.filters.refused("core", &lane.filter, "lock", &e) => {
                    self.stop.store(true, Ordering::Relaxed);
                    return Err(e);
                }
                Err(e) => {
                    if i > 0 && !i3cm_core_client::stops_all(&e) {
                        let mut st = lane.st.lock().unwrap();
                        st.errors += 1;
                        if st.errors >= ERRORS_IN_A_ROW {
                            say(format!("core: {} failed {} times in a row ({}); not asked for {} minutes, nor the filters after it",
                                lane.filter, st.errors, if e.error_id().is_empty() { i3cm_tickets::redact(&e.to_string()) } else { e.error_id().to_string() }, t.error_pause.as_secs() / 60));
                            st.blocked_until = Some(Instant::now() + t.error_pause);
                            st.errors = 0;
                        }
                    }
                    return Err(e);
                }
            };
            let count = granted.len();
            let (mut tried, mut cooled, mut listed) = (0usize, 0usize, 0usize);
            {
                let mut origin = self.ladder.origin.lock().unwrap();
                if origin.len() >= 10_000 {
                    origin.retain(|r, _| resting.contains(r));
                }
                for g in &granted {
                    origin.insert(g.object.clone(), i);
                }
            }
            let mut granted = granted.into_iter();
            while let Some(g) = granted.next() {
                if self.stop.load(Ordering::Relaxed) {
                    later.push(g.lock);
                    continue;
                }
                if skip.reason(&g.object).is_some() {
                    listed += 1;
                    later.push(g.lock);
                    continue;
                }
                if resting.contains(&g.object) {
                    cooled += 1;
                    later.push(g.lock);
                    continue;
                }
                if tried >= want as usize {
                    later.push(g.lock);
                    continue;
                }
                eprintln!("core: {} locked from {}", g.object, lane.filter);
                tried += 1;
                match self.work_on(&g.object, &g.lock, i) {
                    Ok(n) => round.taken += n,
                    Err(e) => {
                        later.extend(granted.map(|g| g.lock));
                        return Err(e);
                    }
                }
            }
            round.passed += cooled + listed;
            round.tried += tried;
            if i == 0 {
                if skip.after_round("core", count, listed) {
                    self.stop.store(true, Ordering::Relaxed);
                }
            } else {
                let mut st = lane.st.lock().unwrap();
                if count >= MAX_LOCKS as usize && cooled + listed == count {
                    st.full += 1;
                    if st.full >= FULL_IN_A_ROW {
                        let now = Instant::now();
                        say(format!("core: {} gave {count} locks {} times in a row, none to work on ({listed} listed: {}; {cooled} resting); not asked for {} minutes",
                            lane.filter, st.full, skip.summary(), t.full_pause.as_secs() / 60));
                        st.full = 0;
                        st.quiet_until = Some(now + t.full_pause);
                        let since = *st.quiet_since.get_or_insert(now);
                        if now.duration_since(since) >= t.long_quiet && st.quiet_logged.is_none_or(|l| now.duration_since(l) >= t.long_quiet) {
                            say(format!("core: {} without work for {} hours despite a full window", lane.filter, t.long_quiet.as_secs() / 3600));
                            st.quiet_logged = Some(now);
                        }
                    }
                } else {
                    st.full = 0;
                    if tried > 0 {
                        st.quiet_since = None;
                        st.quiet_logged = None;
                    }
                }
            }
            if tried > 0 {
                self.ladder.took_from(i);
                return Ok(());
            }
        }
        Ok(())
    }

    /// Works on one granted record: 1 when an item went into the buffer.
    fn work_on(&self, record: &str, lock: &str, lane: usize) -> Result<usize, Error> {
        self.held.lock().unwrap().insert(record.to_string(), lock.to_string());
        match self.prepare(record, lock, lane) {
            Ok(Some(item)) => {
                self.buf.lock().unwrap().push_back(item);
                Ok(1)
            }
            Ok(None) => Ok(0),
            Err(e) => {
                eprintln!("core: {record}: cannot fetch ({e}); lock released", e = i3cm_tickets::redact(&e.to_string()));
                self.free(record);
                if i3cm_core_client::stops_all(&e) {
                    self.stop.store(true, Ordering::Relaxed);
                    return Err(e);
                }
                if i3cm_core_client::is_denied(&e) {
                    self.ladder.denied(record, &self.stop, false);
                } else if matches!(e, Error::Refused { .. }) {
                    self.ladder.refused(record, lane, &format!("not prepared: {}", e.error_id()));
                } else {
                    self.ladder.rest(record);
                }
                Ok(0)
            }
        }
    }

    fn release_all(&self, locks: &[String]) {
        for l in locks {
            if let Err(e) = self.client.release_lock_held(l) {
                eprintln!("core: release {l}: {e} (expires by itself)", e = i3cm_tickets::redact(&e.to_string()));
            }
        }
    }

    /// A gone answer for `record` (404 `object.not_found` naming it or
    /// its document, on a read): counted; at [`crate::job::MAX_GONE_IN_A_ROW`]
    /// different ones in a row the drone stops.
    fn gone_seen(&self, record: &str) {
        if self.ladder.gone.seen(record) {
            say(format!("core: {}; stopping", crate::job::gone_stop_line()));
            self.stop.store(true, Ordering::Relaxed);
        }
    }

    fn free(&self, record: &str) {
        let Some(lock) = self.held.lock().unwrap().remove(record) else { return };
        if let Err(e) = self.client.release_lock_held(&lock) {
            eprintln!("core: release {lock} for {record}: {e} (expires by itself)", e = i3cm_tickets::redact(&e.to_string()));
        }
    }

    fn pause(&self, d: Duration) -> bool {
        let left = self.until.saturating_duration_since(Instant::now()).min(d);
        if left.is_zero() {
            return false;
        }
        std::thread::sleep(left);
        true
    }

    /// The version of dms now (none: not watched or not read) and the
    /// event lists to follow for it (empty: the first filter's events).
    fn event_lists(&self) -> (Option<String>, Vec<(String, Listed)>) {
        let Some(w) = self.dms.get() else { return (None, Vec::new()) };
        let r = w.now(&self.client);
        let filters: Vec<String> = self.ladder.lanes.iter().map(|l| l.filter.clone()).collect();
        let lists = event_lists(&filters, self.events_filter.get().map(String::as_str).unwrap_or(""), r.version());
        (r.version().map(String::from), lists)
    }

    /// Follows these lists (without those dropped), keeping the cursors
    /// of lists followed before.
    fn follow(w: &mut Waits, lists: Vec<(String, Listed)>) {
        let lists: Vec<(String, Listed)> = lists.into_iter().filter(|(n, _)| !w.dropped.contains(n)).collect();
        if w.streams.iter().map(|s| (s.name.as_str(), s.kind)).eq(lists.iter().map(|(n, k)| (n.as_str(), *k))) {
            return;
        }
        let old = std::mem::take(&mut w.streams);
        w.streams = lists
            .into_iter()
            .map(|(name, kind)| {
                let next = old.iter().find(|s| s.name == name).and_then(|s| s.next.clone());
                Stream { name, kind, next }
            })
            .collect();
    }

    /// Waits on the event lists for at most `left` s, asking them in turn
    /// (at most [`EVENTS_SLICE`] s each while several are followed), each
    /// from its own cursor. `Work` on any event of
    /// `dms:contentPendingEvents`, on an `enter` of an own list (a `leave`
    /// does not wake), after the first answers without a cursor (the work
    /// lists are asked after them: no gap) and after `events.gone`.
    /// `filter.not_bindable` drops the list (one line), and so does `404
    /// filter.unknown` on a derived list or `dms:contentPendingEvents`
    /// (dms has no event lists); with none left the drone asks its work
    /// lists in pauses. `404 filter.unknown` on a named list
    /// (`--events-filter`, another module's filter) counts towards the
    /// stop as for the first filter's events.
    fn wait_lists(&self, w: &mut Waits, left: u32) -> Woken {
        let t = self.ladder.timing;
        let end = Instant::now() + Duration::from_secs(left as u64);
        let rest = || end.saturating_duration_since(Instant::now());
        loop {
            if w.streams.is_empty() {
                // nothing to follow: a pause, as for a list not bindable before
                std::thread::sleep(Duration::from_secs(left.min(30) as u64).min(t.retry).min(rest()));
                return Woken::Quiet;
            }
            let round = Instant::now();
            let mut heads = false;
            let mut i = 0;
            while i < w.streams.len() {
                if self.stop.load(Ordering::Relaxed) {
                    return Woken::Stop;
                }
                if rest().is_zero() {
                    return Woken::Quiet;
                }
                let mut wait = rest().as_secs().max(1) as u32;
                // after a drop a single list left gets one long wait
                if w.streams.len() > 1 {
                    wait = wait.min(EVENTS_SLICE);
                }
                let s = &mut w.streams[i];
                match self.client.wait_events(&s.name, s.next.as_deref(), wait) {
                    Ok(ev) => {
                        self.filters.ok(&s.name);
                        let first = s.next.is_none();
                        s.next = ev.next.or(s.next.take());
                        let woke = if s.kind == Listed::Pending { !ev.events.is_empty() } else { ev.events.iter().any(|e| e.kind == "enter") };
                        if woke {
                            // Let a burst of events settle; another drone may be quicker.
                            std::thread::sleep(Duration::from_secs(2).min(t.retry));
                            return Woken::Work;
                        }
                        if first && s.next.is_some() {
                            heads = true;
                        } else if s.next.is_none() {
                            // No cursor to go on with: do not spin.
                            std::thread::sleep(Duration::from_secs(wait as u64).min(t.retry).min(rest()));
                        }
                    }
                    // Cursor older than the core keeps events: start at the
                    // end again; the work lists are asked first.
                    Err(e) if e.error_id() == "events.gone" => {
                        s.next = None;
                        return Woken::Work;
                    }
                    Err(Error::Auth { .. }) => {
                        self.stop.store(true, Ordering::Relaxed);
                        return Woken::Stop;
                    }
                    Err(e) if e.error_id() == "filter.not_bindable" || (s.kind != Listed::Named && matches!(&e, Error::Refused { status: 404, error_id, .. } if error_id == "filter.unknown")) => {
                        say(format!("core: events {}: {}; not followed, the work lists are asked in pauses", s.name, i3cm_tickets::redact(&e.to_string())));
                        let gone = w.streams.remove(i);
                        w.dropped.insert(gone.name);
                        continue;
                    }
                    Err(e) if self.filters.refused("core", &s.name, "events", &e) => {
                        self.stop.store(true, Ordering::Relaxed);
                        return Woken::Stop;
                    }
                    // Events not there (yet): ask again after a pause.
                    Err(_) => std::thread::sleep(Duration::from_secs(wait.min(30) as u64).min(t.retry).min(rest())),
                }
                i += 1;
            }
            if heads {
                return Woken::Work;
            }
            // A server that answers at once with nothing new is not asked
            // faster than once a second.
            std::thread::sleep(Duration::from_secs(1).saturating_sub(round.elapsed()).min(rest()));
        }
    }
}

impl Source for CoreSource {
    fn next(&self) -> Option<Item> {
        let t = self.ladder.timing;
        loop {
            if self.stop.load(Ordering::Relaxed) || Instant::now() >= self.until {
                return None;
            }
            if let Some(i) = self.buf.lock().unwrap().pop_front() {
                return Some(i);
            }
            // After the account's limits refused an upload: no new work a while.
            let hold = self.ladder.held_for();
            if !hold.is_zero() {
                if !self.pause(hold) {
                    return None;
                }
                continue;
            }
            // One thread asks the core at a time; the others wait for its catch.
            let mut waits = self.fetching.lock().unwrap();
            if !self.buf.lock().unwrap().is_empty() {
                continue;
            }
            match self.take_more() {
                Ok(r) if r.taken > 0 => continue,
                Ok(_) if self.objects_mode() => {
                    if self.objects.lock().unwrap().as_ref().is_some_and(|q| q.is_empty()) {
                        return None;
                    }
                }
                // Only resting or listed records left, or records that ended
                // without a run: their own events would wake us at once, so
                // wait a while instead.
                Ok(r) if r.passed > 0 || r.tried > 0 => {
                    if !self.pause(t.retry) {
                        return None;
                    }
                }
                // Paused: the next round holds again; no wait for events.
                Ok(_) if crate::dconfig::paused() => continue,
                Ok(_) => {
                    let left = self.until.saturating_duration_since(Instant::now()).as_secs().min(t.events as u64) as u32;
                    if left == 0 {
                        return None;
                    }
                    // dms 0.7.0-alpha.20 and later: its event lists.
                    let (dms, lists) = self.event_lists();
                    waits.seen(dms.as_deref());
                    if !lists.is_empty() {
                        Self::follow(&mut waits, lists);
                        if self.wait_lists(&mut waits, left) == Woken::Stop {
                            return None;
                        }
                        continue;
                    }
                    let last_event = &mut waits.cursor;
                    match self.client.wait_events(self.ladder.filter(0), last_event.as_deref(), left) {
                        Ok(ev) => {
                            self.filters.ok(self.ladder.filter(0));
                            if ev.next.is_some() {
                                *last_event = ev.next;
                            }
                            if !ev.events.is_empty() {
                                // Let a burst of events settle; another drone may be quicker.
                                std::thread::sleep(Duration::from_secs(2).min(t.retry));
                            } else if last_event.is_none() {
                                // No cursor to go on with: do not spin.
                                std::thread::sleep(Duration::from_secs(left.min(30) as u64).min(t.retry));
                            }
                        }
                        // Cursor older than the core keeps events: start at the end
                        // again; the next round reads the filter anyway.
                        Err(e) if e.error_id() == "events.gone" => *last_event = None,
                        Err(Error::Auth { .. }) => {
                            self.stop.store(true, Ordering::Relaxed);
                            return None;
                        }
                        Err(e) if self.filters.refused("core", self.ladder.filter(0), "events", &e) => {
                            self.stop.store(true, Ordering::Relaxed);
                            return None;
                        }
                        // Events not there (yet): poll again after a pause.
                        Err(_) => std::thread::sleep(Duration::from_secs(left.min(30) as u64).min(t.retry)),
                    }
                }
                Err(e) if i3cm_core_client::stops_all(&e) => {
                    eprintln!("core: {e}; stopping", e = i3cm_tickets::redact(&e.to_string()));
                    self.stop.store(true, Ordering::Relaxed);
                    return None;
                }
                Err(e) => {
                    eprintln!("core: lock by filter: {e}; retry in {} s", t.retry.as_secs(), e = i3cm_tickets::redact(&e.to_string()));
                    if !self.pause(t.retry) {
                        return None;
                    }
                }
            }
        }
    }

    fn requeue(&self, item: Item) {
        // Infrastructure failure in the worker: free the record at once.
        self.free(&item.key);
        let _ = std::fs::remove_file(&item.path);
    }

    fn give_up(&self, item: Item) {
        // Its lock is freed, and it rests so it does not come back at once.
        self.free(&item.key);
        self.ladder.rest(&item.key);
        let _ = std::fs::remove_file(&item.path);
    }

    fn finish(&self) {
        let left: Vec<(String, String)> = self.held.lock().unwrap().drain().collect();
        for (record, lock) in left {
            if let Err(e) = self.client.release_lock_held(&lock) {
                eprintln!("core: release {lock} for {record}: {e} (expires by itself)", e = i3cm_tickets::redact(&e.to_string()));
            }
        }
        for item in self.buf.lock().unwrap().drain(..) {
            let _ = std::fs::remove_file(&item.path);
        }
    }

    fn remaining(&self) -> usize {
        self.buf.lock().unwrap().len()
    }
}

pub struct CoreSink {
    client: Arc<Client>,
    held: Held,
    metrics: Metrics,
    stop: Arc<AtomicBool>,
    ladder: Arc<Ladder>,
    /// Where image files wait for their upload: the drone's work directory
    /// (private to it); the system's temporary directory only in tests.
    work: PathBuf,
}

impl CoreSink {
    pub fn new(client: Arc<Client>, held: Held, metrics: Metrics, stop: Arc<AtomicBool>) -> Self {
        CoreSink { client, held, metrics, stop, ladder: Ladder::new(&[], Timing::default()), work: std::env::temp_dir() }
    }

    /// The drone's work directory, for image files before their upload.
    pub fn with_work(mut self, work: PathBuf) -> Self {
        self.work = work;
        self
    }

    /// The source's filters, skip lists and resting records: the sink adds to them.
    pub fn with_ladder(mut self, ladder: Arc<Ladder>) -> Self {
        self.ladder = ladder;
        self
    }

    /// A ladder of one filter with this skip list (tests).
    #[cfg(test)]
    pub fn with_skip(self, skip: Arc<SkipList>) -> Self {
        let l = Ladder::new(&[], Timing::default());
        *l.lanes[0].skip.lock().unwrap() = skip;
        self.with_ladder(l)
    }

    /// The record's version now, as `GET /v1/objects/{id}` gives it.
    fn version_now(&self, record: &str) -> Result<String, Error> {
        Ok(version_of(&self.client.get(&format!("/v1/objects/{record}"))?.body))
    }
}

/// Extensions some worker takes; any other one is checked by content.
const KNOWN_EXTS: &[&str] = &["pdf", "tif", "tiff", "jpg", "jpeg", "png", "webp", "bmp", "gif", "txt", "md", "markdown", "html", "htm", "csv",
    "odt", "ods", "odp", "doc", "xls", "ppt", "rtf", "docx", "xlsx", "pptx"];
// bmp is taken by OCR but not sniffed: it has no reliable short signature.

/// The extension a file's first bytes stand for, for the types the ladder
/// takes (PDF and images); `None` for anything else.
pub fn sniff_ext(path: &std::path::Path) -> Option<&'static str> {
    let mut head = [0u8; 16];
    let n = std::io::Read::read(&mut std::fs::File::open(path).ok()?, &mut head).ok()?;
    let h = &head[..n];
    let starts = |m: &[u8]| h.starts_with(m);
    if crate::worker::starts_pdf(h) {
        Some("pdf")
    } else if starts(b"\x89PNG\r\n\x1a\n") {
        Some("png")
    } else if starts(b"\xff\xd8\xff") {
        Some("jpg")
    } else if starts(b"GIF87a") || starts(b"GIF89a") {
        Some("gif")
    } else if starts(b"II*\0") || starts(b"MM\0*") {
        Some("tif")
    } else if n >= 12 && starts(b"RIFF") && &h[8..12] == b"WEBP" {
        Some("webp")
    } else {
        None
    }
}

/// The rung of the ladder a worker stands for, as dms records it (`stage`);
/// `None` for a worker the frame does not know (the core mode refuses it).
pub fn known_stage(worker: &str) -> Option<&'static str> {
    match worker {
        "docling" => Some("docling"),
        "ocrmypdf" => Some("ocr"),
        "convert" => Some("convert"),
        "text" => Some("text"),
        "textlayer" => Some("text"),
        _ => None,
    }
}

pub fn stage_of(worker: &str) -> &'static str {
    known_stage(worker).expect("the core mode checks the worker's stage before it starts")
}

fn outcome_str(o: RenditionOutcome) -> &'static str {
    match o {
        RenditionOutcome::Ok => "ok",
        RenditionOutcome::Poor => "poor",
        RenditionOutcome::Empty => "empty",
        RenditionOutcome::Skipped => "skipped",
        RenditionOutcome::Failed => "failed",
    }
}

/// The body of `dms:render` without images (they need uploads first) and
/// without `contentHash`. dms cuts `mdplain` from `md` itself and refuses
/// it in the body. The figures of docling always go as fields.
pub fn render_body(object: &str, worker: &str, r: &Rendition, md: Option<&str>, metrics: Metrics) -> Value {
    let stage = stage_of(worker);
    let metrics = if stage == "docling" { Metrics::Fields } else { metrics };
    let mut note = i3cm_tickets::redact(&r.note).chars().take(500).collect::<String>();
    let mut b = json!({
        "id": object, "stage": stage, "outcome": outcome_str(r.outcome),
        "tool": r.tool, "toolVersion": r.tool_version,
    });
    if let Some(v) = &r.verdict {
        match metrics {
            Metrics::Fields => {
                if !r.pages_unknown {
                    b["pages"] = json!(v.pages);
                }
                b["chars"] = json!(v.chars);
                b["tables"] = json!(v.tables);
            }
            Metrics::Note => {
                let pages = if r.pages_unknown { "?".to_string() } else { v.pages.to_string() };
                let m = format!("pages={pages}; chars={}; tables={}", v.chars, v.tables);
                note = if note.is_empty() { m } else { format!("{m}; {note}") };
            }
        }
    }
    if !note.is_empty() {
        b["note"] = json!(note);
    }
    if let Some(md) = md {
        b["md"] = json!(md);
    }
    b
}

/// Whether `poor` carries its text to dms, by stage and by whether the
/// record says the document has `md` already: the text family (text layer,
/// text formats) and `convert` always; docling as the first stage with text
/// (no `md` yet), never on the pass after an earlier stage, where the earlier
/// text stays unless docling gives `ok`; OCR never (dms 0.5 has no OCR stage).
pub fn poor_carries_text(stage: &str, has_md: bool) -> bool {
    match stage {
        "text" | "convert" => true,
        "docling" => !has_md,
        _ => false,
    }
}

impl Sink for CoreSink {
    fn is_done(&self, _key: &str) -> bool {
        false // the filter decides
    }

    fn write(&self, rec: &Record, r: &Rendition) -> std::io::Result<()> {
        let record = rec.key.as_str();
        let tag = |k: &str| rec.tags.get(k).and_then(|s| s.as_str()).unwrap_or("").to_string();
        let document = Some(tag("documentId")).filter(|d| !d.is_empty()).unwrap_or_else(|| record.to_string());
        let lane = rec.tags.get("lane").and_then(Value::as_u64).unwrap_or(0) as usize;
        let has_md = rec.tags.get("hasMd").and_then(Value::as_bool).unwrap_or(false);
        let skip = self.ladder.skip(lane);
        let stage = stage_of(&rec.worker);
        let ext = std::path::Path::new(&rec.path).extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
        let texts = r.outcome == RenditionOutcome::Ok
            || (r.outcome == RenditionOutcome::Poor && poor_carries_text(stage, has_md) && !r.md.trim().is_empty() && !r.mdplain.trim().is_empty());
        // docling may give back an image input itself as an image: its pages'
        // sizes are read before the work file goes.
        let originals = (texts && stage == "docling" && !r.image_data.is_empty() && crate::worker::DOCLING_IMAGE_EXTS.contains(&ext.as_str()))
            .then(|| images::page_dimensions(std::path::Path::new(&rec.path), &ext));
        let _ = std::fs::remove_file(&rec.path);
        let lock = self.held.lock().unwrap().remove(record).or_else(|| Some(tag("lock")).filter(|l| !l.is_empty()));
        let sha = tag("sha256");
        let version = tag("version");
        let free = |why: &str| {
            eprintln!("core: {record}: {}; lock released, nothing written", i3cm_tickets::redact(why));
            if let Some(l) = &lock {
                let _ = self.client.release_lock_held(l);
            }
        };
        // Tickets of the images uploaded for this call: whatever the render
        // surely did not take is forgotten (the core has no way to give a
        // ticket back; it expires).
        let mut uploaded: Vec<Up> = Vec::new();
        let drop_uploads = |why: &str, tickets: &mut Vec<Up>| {
            crate::job::drop_uploads("core", why, tickets.drain(..).map(|u| u.size));
        };
        // A finished run lost before dms counted it: the record rests, so
        // the same run does not go round again at once.
        let lost = |why: &str| {
            self.ladder.rest(record);
            free(why);
        };
        static CALLS: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        let call = format!("{nanos}-{}", CALLS.fetch_add(1, Ordering::Relaxed));
        let mut body;
        if texts {
            // Images go only with ok; a poor text goes alone.
            let mut data = if r.outcome == RenditionOutcome::Ok { r.image_data.clone() } else { Vec::new() };
            let mut md = images::strip_unsafe_links(&r.md);
            match originals {
                Some(Some(pages)) => {
                    let gone = images::drop_repeats(&mut data, &pages, images::DOCLING_IMAGE_SCALE);
                    if !gone.is_empty() {
                        eprintln!("core: {record}: {} image(s) repeating the original image {document} left out", gone.len());
                        md = images::drop_images(&md, |t| !images::names_one_of(t, &gone));
                    }
                }
                Some(None) => {
                    say(format!("core: {record}: the size of the original image {document} is not readable; no images sent"));
                    data.clear();
                }
                None => {}
            }
            let (md, named) = images::rename(&md, &data);
            // What does not go along is not named: no dead links in the text.
            let md = images::drop_images(&md, |t| images::is_sent(t) || images::is_remote(t));
            body = render_body(&document, &rec.worker, r, Some(&md), self.metrics);
            let mut list = Vec::new();
            for img in named {
                let tmp = self.work.join(format!("img-{record}-{call}-{}", img.name));
                if let Err(e) = std::fs::write(&tmp, &img.bytes) {
                    let _ = std::fs::remove_file(&tmp);
                    drop_uploads("image not written", &mut uploaded);
                    lost(&format!("image {}: {e}", img.name));
                    return Ok(());
                }
                let isha = i3cm_core_client::sha256_file(&tmp).unwrap_or_default();
                let up = self.client.upload(&tmp, &isha, Some(img.media_type), Some(&img.name), None, &mut |_| {});
                let _ = std::fs::remove_file(&tmp);
                match up {
                    Ok(u) => {
                        let u = Up::from(u);
                        list.push(json!({"ticket": u.ticket.as_str(), "mediaType": img.media_type, "name": img.name}));
                        uploaded.push(u);
                    }
                    Err(e) if i3cm_core_client::stops_all(&e) => {
                        self.stop.store(true, Ordering::Relaxed);
                        drop_uploads("drone stops", &mut uploaded);
                        return Err(std::io::Error::other(i3cm_tickets::redact(&e.to_string())));
                    }
                    Err(e) => {
                        if let Error::Infra(m) = &e {
                            i3cm_tickets::interrupted("core", m, img.bytes.len() as u64);
                        }
                        if i3cm_core_client::is_denied(&e) {
                            self.ladder.denied(record, &self.stop, false);
                        }
                        if i3cm_core_client::is_lasting(&e) {
                            // The account's limits: they free up only as
                            // tickets are used or expire.
                            self.ladder.hold();
                        }
                        drop_uploads("another image not uploaded", &mut uploaded);
                        lost(&format!("image upload: {e}"));
                        return Ok(());
                    }
                }
            }
            if !list.is_empty() {
                body["images"] = Value::Array(list);
            }
        } else {
            body = render_body(&document, &rec.worker, r, None, self.metrics);
        }
        body["contentHash"] = json!(format!("sha256:{sha}"));
        // Same try (network break) → same key → replay; a new try starts from a
        // new version of the record → new key (no 24-h replay of an old answer).
        let parts = ["i3cm-drone", document.as_str(), sha.as_str(), stage, version.as_str(), &r.tool, &r.tool_version];
        let key = idempotency_key(&parts);
        let lk = lock.as_deref().map(|l| (l, true));
        let mut res = self.client.module_op_held("dms", "render", &body, &key, lk);
        // Frozen between the read and the render (known by its id, whatever
        // the status): once more without images; their tickets are forgotten.
        // A dms that takes images at frozen documents does not answer so.
        if body.get("images").is_some() && matches!(&res, Err(e) if e.error_id() == "object.frozen") {
            eprintln!("core: {record}: {document} frozen meanwhile; sent again without images");
            drop_uploads("object.frozen", &mut uploaded);
            body.as_object_mut().map(|o| o.remove("images"));
            if let Some(md) = body.get("md").and_then(Value::as_str) {
                body["md"] = json!(images::drop_images(md, images::is_remote));
            }
            let key = idempotency_key(&[&parts[..], &["no-images"]].concat());
            res = self.client.module_op_held("dms", "render", &body, &key, lk);
        }
        // Another body under the key, done or still running (an earlier
        // render cut off by a restart of the core): nothing is taken as done
        // without a look at the record.
        if matches!(&res, Err(e) if e.error_id() == "idempotency.conflict") {
            match self.version_now(record) {
                Ok(now) if now != version => {
                    // Rendered meanwhile: nothing more to do here.
                    drop_uploads("record written meanwhile", &mut uploaded);
                    free(&format!("idempotency.conflict; version {now} is past {version}, rendered meanwhile"));
                    self.ladder.settled(record);
                    return Ok(());
                }
                Ok(_) => {
                    // The same body once more under a second key with this
                    // drone's lock; the tickets were not taken by the refusal.
                    let second = idempotency_key(&[&parts[..], &[lock.as_deref().unwrap_or("no-lock")]].concat());
                    res = self.client.module_op_held("dms", "render", &body, &second, lk);
                    if matches!(&res, Err(e) if e.error_id() == "idempotency.conflict") {
                        drop_uploads("render key taken", &mut uploaded);
                        skip.add(record, Reason::KeyTaken);
                        free("idempotency.conflict under the second key too");
                        self.ladder.settled(record);
                        return Ok(());
                    }
                }
                Err(e) => {
                    drop_uploads("dms:render refused", &mut uploaded);
                    if i3cm_core_client::stops_all(&e) {
                        self.stop.store(true, Ordering::Relaxed);
                    }
                    free(&format!("idempotency.conflict; record not read ({e})"));
                    return Ok(());
                }
            }
        }
        // A ticket the core does not know (expired, used, foreign): the try
        // ends as infrastructure; twice in a row on the record lists it, on
        // many records in a row the drone stops.
        if matches!(&res, Err(e) if i3cm_core_client::is_ticket_invalid(e)) {
            drop_uploads("ticket.invalid", &mut uploaded);
            let t = TICKETS.invalid(record);
            if t.twice {
                skip.add(record, Reason::TicketInvalid);
            }
            if t.stop {
                eprintln!("core: ticket.invalid on {} records in a row; stopping", i3cm_core_client::MAX_DENIED_IN_A_ROW);
                self.stop.store(true, Ordering::Relaxed);
            }
            free("dms:render: ticket.invalid");
            self.ladder.settled(record);
            return Ok(());
        }
        // Refusals with a way of their own, before the general ones. Nothing
        // is written in any of them, and the images' tickets stay unused.
        if let Err(e @ (Error::Refused { .. } | Error::Auth { .. })) = &res {
            let id = e.error_id().to_string();
            // dms 0.7.0-alpha.10: the document (or the record) is gone; done
            if crate::job::gone_404(e, &[document.as_str(), record]) {
                drop_uploads(&id, &mut uploaded);
                free(&format!("dms:render: {id}: {document} is gone (done)"));
                // no success: the counts of refusals go on
                self.ladder.settled(record);
                skip.add(record, Reason::Gone);
                if self.ladder.gone.seen(record) {
                    say(format!("core: {}; stopping", crate::job::gone_stop_line()));
                    self.stop.store(true, Ordering::Relaxed);
                }
                return Ok(());
            }
            match id.as_str() {
                // The stage is not on dms's ladder (OCR against dms 0.5): a
                // setup error, not one of the document.
                "dms.bad_stage" => {
                    drop_uploads(&id, &mut uploaded);
                    free(&id);
                    bad_stage(stage, &rec.worker, &self.stop);
                    return Ok(());
                }
                // docling is booked for the record already (a race): settled.
                "dms.md_present" => {
                    drop_uploads(&id, &mut uploaded);
                    free(&id);
                    self.ladder.success(record);
                    self.ladder.settled(record);
                    say(format!("core: {record}: {document} has md already (dms.md_present); settled"));
                    return Ok(());
                }
                // The earlier images cannot be replaced: a person has to act.
                "dms.bad_binding" | "dms.too_many_images" => {
                    drop_uploads(&id, &mut uploaded);
                    free(&id);
                    let image = match e {
                        Error::Refused { params, .. } => params.get("id").and_then(Value::as_str).unwrap_or("").to_string(),
                        _ => String::new(),
                    };
                    let image = if image.is_empty() { String::new() } else { format!(", image {image}") };
                    say(format!("core: {record}: dms refuses to replace the earlier images of {document}{image} ({id}); left out for a day"));
                    skip.add(record, if id == "dms.bad_binding" { Reason::BindingTwice } else { Reason::TooManyImages });
                    self.ladder.settled(record);
                    return Ok(());
                }
                // The content or the record changed since the run began.
                "dms.content_changed" | "version.changed" => {
                    drop_uploads(&id, &mut uploaded);
                    free(&id);
                    self.ladder.content_changed(record, &document, &skip);
                    return Ok(());
                }
                // A protected room (kernel 0.13.0-beta.6): nothing written,
                // nothing counted; the record rests, longer each time.
                crate::job::PROTECTED => {
                    drop_uploads(&id, &mut uploaded);
                    free(&id);
                    self.ladder.settled(record);
                    crate::job::rest_protected(&skip, record, &format!("render of {document}"));
                    return Ok(());
                }
                // Someone else holds the document: the record rests.
                "lock.held" => {
                    drop_uploads(&id, &mut uploaded);
                    self.ladder.settled(record);
                    lost(&format!("{id}: someone else holds {document}"));
                    return Ok(());
                }
                _ => {}
            }
        }
        // The images were surely not assigned when the request with them was
        // refused. After idempotency.in_progress the render may still be
        // running or have committed: then the uploads are left to the core.
        let mut unassigned = matches!(&res, Err(e @ (Error::Refused { .. } | Error::Auth { .. })) if e.error_id() != "idempotency.in_progress");
        // A dms before 0.3.1 takes texts only with ok and refuses them with
        // `dms.render_payload_without_ok`; a later one says `dms.poor_not_final`
        // where poor is not the last rung. Report the poor result
        // without them rather than leave the record in the filter. The lock
        // still holds: the core releases it only when the order commits.
        if r.outcome == RenditionOutcome::Poor && texts {
            if let Err(e @ Error::Refused { .. }) = &res {
                // dms names it `dms.bad_params`; the singular is kept for older ones.
                if matches!(e.error_id(), "dms.bad_params" | "dms.bad_param" | "dms.poor_not_final" | "dms.render_payload_without_ok") {
                    eprintln!("core: {record}: poor with text refused ({}); sent without text", e.error_id());
                    for k in ["md", "images"] {
                        body.as_object_mut().map(|o| o.remove(k));
                    }
                    let key = idempotency_key(&[&parts[..], &["no-text"]].concat());
                    res = self.client.module_op_held("dms", "render", &body, &key, lk);
                    // The request without text carries no images.
                    unassigned = true;
                }
            }
        }
        let out = match res {
            // dms 0.6.0-alpha.5: the record was taken by the mark of new
            // content for a tool family that does not handle the document
            // now; reset by dms, nothing stored. As dms.content_changed: no
            // success, no report, no pause; three in a row list the record.
            Ok(rep) if is_content_changed(&rep.body) => {
                drop_uploads("done content_changed", &mut uploaded);
                free("dms:render: done content_changed");
                self.ladder.content_changed(record, &document, &skip);
                return Ok(());
            }
            Ok(rep) if rep.body.get("done").is_some() => {
                // Settled: nothing stored, the record is gone or corrected.
                let mark = rep.body["done"].as_str().map(String::from).unwrap_or_else(|| rep.body["done"].to_string());
                drop_uploads(&format!("done {mark}"), &mut uploaded);
                if let Some(l) = &lock {
                    if let Err(e) = self.client.release_lock_held(l) {
                        eprintln!("core: {record}: release {l} after done: {e}", e = i3cm_tickets::redact(&e.to_string()));
                    }
                }
                self.ladder.success(record);
                self.ladder.settled(record);
                say(format!("core: {record}: {document} settled by dms (done: {mark}); nothing written"));
                return Ok(());
            }
            Ok(rep) => {
                self.ladder.success(record);
                self.ladder.settled(record);
                crate::job::protected_over(record);
                if r.outcome == RenditionOutcome::Failed {
                    self.ladder.rest(record);
                }
                self.ladder.reported(lane, r.outcome, &r.note);
                if let Some(n) = rep.body.get("imagesOmitted") {
                    say(format!("core: {record}: dms left out images of {document} (imagesOmitted {n}); dms older than 0.5.0?"));
                }
                let tries = rep.body.get("tries").and_then(|t| t.as_u64()).unwrap_or(0);
                eprintln!("core: {record}: {document} rendered {} (try {tries}){}", outcome_str(r.outcome), if rep.replay { " [replay]" } else { "" });
                Ok(())
            }
            // the render without text into a protected room: as the first
            Err(e) if e.error_id() == crate::job::PROTECTED => {
                drop_uploads(crate::job::PROTECTED, &mut uploaded);
                free(crate::job::PROTECTED);
                self.ladder.settled(record);
                crate::job::rest_protected(&skip, record, &format!("render of {document}"));
                return Ok(());
            }
            Err(e) if i3cm_core_client::stops_all(&e) => {
                self.stop.store(true, Ordering::Relaxed);
                Err(std::io::Error::other(i3cm_tickets::redact(&e.to_string())))
            }
            // The run is lost before dms counted it: the record rests.
            Err(Error::Infra(m)) => {
                drop_uploads("dms:render unreachable", &mut uploaded);
                self.ladder.settled(record);
                lost(&format!("dms:render unreachable ({m})"));
                Ok(())
            }
            Err(e) => {
                // rights.denied / 403 on this record: it is left, the drone goes on.
                if i3cm_core_client::is_denied(&e) {
                    say(format!("core: {record}: render refused: the profile probably lacks derive on the document {document} or write on the record"));
                    skip.add(record, Reason::NoDerive);
                    self.ladder.denied(record, &self.stop, true);
                }
                // dms.render_mail, lock.expired …: nothing written; the record
                // rests so the same run does not go round again at once.
                free(&format!("dms:render refused: {e}"));
                if !i3cm_core_client::is_denied(&e) {
                    self.ladder.refused(record, lane, &format!("dms:render refused ({})", e.error_id()));
                }
                Ok(())
            }
        };
        if unassigned {
            drop_uploads("dms:render refused", &mut uploaded);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use std::sync::atomic::AtomicUsize;

    const AFTER: &str = "@dms:needsMdDoclingAfter";
    const BACKLOG: &str = "@dms:needsMdDoclingBacklog";
    const FIRST: &str = "@dms:needsMdDocling";
    const PDF: &[u8] = b"%PDF-1.4 x";
    const RENDER: &str = "POST /v1/modules/dms/ops/render";
    const LOCKS: &str = "POST /v1/locks";

    fn client(m: &Mock) -> Arc<Client> {
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        Arc::new(c)
    }

    fn hex(b: &[u8]) -> String {
        i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(b))
    }

    fn quick() -> Timing {
        Timing { retry: Duration::from_millis(20), events: 1, ..Timing::default() }
    }

    fn work_dir(name: &str) -> PathBuf {
        static N: AtomicUsize = AtomicUsize::new(0);
        std::env::temp_dir().join(format!("drone-core-{name}-{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)))
    }

    fn source_t(m: &Mock, filters: &[&str], worker: &str, batch: u32, timing: Timing) -> Arc<CoreSource> {
        let f: Vec<String> = filters.iter().map(|s| s.to_string()).collect();
        CoreSource::with_timing(client(m), &f, worker, 600, batch, work_dir("src"), Instant::now() + Duration::from_secs(5), Arc::new(AtomicBool::new(false)), timing).unwrap()
    }

    fn source(m: &Mock, filters: &[&str], worker: &str, batch: u32) -> Arc<CoreSource> {
        source_t(m, filters, worker, batch, quick())
    }

    fn sink_for(m: &Mock, src: &CoreSource) -> CoreSink {
        CoreSink::new(client(m), src.held(), Metrics::Note, src.stop.clone()).with_ladder(src.ladder())
    }

    /// A record `r` naming document `d` with this content.
    fn job(m: &Mock, r: &str, d: &str, has_md: bool, bytes: &[u8], mt: &str, name: &str) {
        m.answer(&format!("GET /v1/objects/{r}"), 200, &json!({"id": r, "_version": 3, "parts": [{"type": "dms:RenderRecord", "attributes": {"documentId": d, "hasMd": has_md}}]}).to_string(), false);
        m.answer(&format!("GET /v1/objects/{d}"), 200, &json!({"id": d, "_version": 1, "frozen": false, "content": {"sha256": hex(bytes), "mediaType": mt, "size": bytes.len(), "filename": name}}).to_string(), false);
        m.answer_bytes(&format!("GET /v1/objects/{d}/content"), 200, bytes);
    }

    fn pdf_job(m: &Mock, r: &str, d: &str) {
        job(m, r, d, false, PDF, "application/pdf", "a.pdf");
    }

    /// The next lock request grants `r`.
    fn grant(m: &Mock, r: &str) {
        m.queue(LOCKS, 200, &json!({"lock": format!("lck_{r}"), "mode": "write", "objects": [r], "expires": "t"}).to_string());
    }

    /// Lock requests without a queued answer get nothing.
    fn nothing(m: &Mock) {
        m.answer(LOCKS, 200, r#"{"objects":[]}"#, false);
    }

    /// One lock per record for the next requests.
    fn grants(m: &Mock, ids: &[String]) {
        for (i, id) in ids.iter().enumerate() {
            m.queue(LOCKS, 200, &json!({"lock": format!("lck_{i}_{id}"), "mode": "write", "objects": [id], "expires": "t"}).to_string());
        }
    }

    fn lock_filters(m: &Mock) -> Vec<String> {
        m.bodies(LOCKS).iter().map(|b| serde_json::from_slice::<Value>(b).unwrap()["filter"].as_str().unwrap_or("").to_string()).collect()
    }

    fn bodies(m: &Mock) -> Vec<Value> {
        m.bodies(RENDER).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    fn rendition(outcome: RenditionOutcome, md: &str) -> Rendition {
        let mut r: Rendition = serde_json::from_value(json!({
            "outcome": outcome, "tool": "docling", "tool_version": "2.1", "source": "docling", "note": "",
            "verdict": {"grade": "ok", "pages": 2, "chars": 900, "chars_per_page": 450.0, "replacement_chars": 0, "replacement_ratio": 0.0, "tables": 3},
            "images": [], "tool_ms": 5
        }))
        .unwrap();
        r.md = md.into();
        r.mdplain = "plain".into();
        r
    }

    fn with_image() -> Rendition {
        let mut r = rendition(RenditionOutcome::Ok, "# T\n\n![p](in_artifacts/image_0.png)\n");
        r.image_data = vec![("in_artifacts/image_0.png".into(), b"\x89PNG\r\n\x1a\nzz".to_vec())];
        r
    }

    const SHA: &str = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    /// A record of the sink: record `r` with lock `lock`, document `d-<r>`.
    fn record(r: &str, lock: &str) -> Record {
        record_of(r, lock, "docling", false, "/nonexistent/x.pdf")
    }

    fn record_of(r: &str, lock: &str, worker: &str, has_md: bool, path: &str) -> Record {
        let tags = json!({"lock": lock, "sha256": SHA, "documentId": format!("d-{r}"), "version": "1", "hasMd": has_md, "lane": 0});
        serde_json::from_value(json!({
            "key": r, "path": path, "tags": tags, "worker": worker, "runner": "r1",
            "started": "t", "duration_ms": 1, "bytes": 1, "outcome": "ok",
            "rendition": {"outcome": "ok", "tool": "docling", "tool_version": "2.1", "source": "", "note": "", "verdict": null, "images": [], "tool_ms": 1}
        }))
        .unwrap()
    }

    fn rec_of(item: &Item, worker: &str) -> Record {
        let mut rec = record(&item.key, "");
        rec.tags = item.tags.clone();
        rec.path = item.path.to_string_lossy().into();
        rec.worker = worker.into();
        rec
    }

    fn sink(m: &Mock) -> CoreSink {
        CoreSink::new(client(m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)))
    }

    fn render_keys(m: &Mock) -> Vec<String> {
        m.log().iter().filter(|l| l.contains("/ops/render")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect()
    }

    fn uploads(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("POST /upload/")).count()
    }

    fn freed(m: &Mock, lock: &str) -> usize {
        m.log().iter().filter(|l| l.starts_with(&format!("DELETE /v1/locks/{lock} "))).count()
    }

    /// No pickup ticket or token in lines a drone writes.
    fn no_secrets(lines: &[String]) {
        assert!(lines.iter().all(|l| !l.contains("tk_") && !l.contains("utok_") && !l.contains("Bearer")), "{lines:?}");
    }

    fn png(w: u32, h: u32) -> Vec<u8> {
        let mut out = std::io::Cursor::new(Vec::new());
        image::RgbImage::new(w, h).write_to(&mut out, image::ImageFormat::Png).unwrap();
        out.into_inner()
    }

    /// The head of a JPEG with its frame header, enough for its size.
    fn jpeg(w: u16, h: u16) -> Vec<u8> {
        let mut b = vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0, 1, 1, 0, 0, 1, 0, 1, 0, 0];
        b.extend([0xFF, 0xC0, 0x00, 0x11, 0x08]);
        b.extend(h.to_be_bytes());
        b.extend(w.to_be_bytes());
        b.extend([3, 1, 0x22, 0, 2, 0x11, 1, 3, 0x11, 1, 0xFF, 0xD9]);
        b
    }

    fn tiff(pages: &[(u32, u32)]) -> Vec<u8> {
        let mut out = std::io::Cursor::new(Vec::new());
        {
            let mut e = tiff::encoder::TiffEncoder::new(&mut out).unwrap();
            for (w, h) in pages {
                e.write_image::<tiff::encoder::colortype::Gray8>(*w, *h, &vec![0u8; (*w * *h) as usize]).unwrap();
            }
        }
        out.into_inner()
    }

    #[test]
    fn body_carries_metrics_in_note_or_fields_and_never_mdplain() {
        let r = rendition(RenditionOutcome::Ok, "# md");
        let b = render_body("o1", "textlayer", &r, Some("# md"), Metrics::Note);
        assert_eq!(b["stage"], "text");
        assert_eq!(b["note"], "pages=2; chars=900; tables=3");
        assert!(b.get("tables").is_none() && b.get("mdplain").is_none() && b["md"] == "# md");
        let b = render_body("o1", "ocrmypdf", &r, None, Metrics::Fields);
        assert_eq!((b["stage"].as_str(), b["tables"].as_u64()), (Some("ocr"), Some(3)));
        // docling: figures as fields whatever the setting
        let b = render_body("o1", "docling", &r, None, Metrics::Note);
        assert_eq!((b["pages"].as_u64(), b["chars"].as_u64(), b.get("note")), (Some(2), Some(900), None));
        let mut r = rendition(RenditionOutcome::Ok, "x");
        r.pages_unknown = true;
        let b = render_body("o1", "docling", &r, None, Metrics::Note);
        assert!(b.get("pages").is_none() && b["chars"] == 900, "pages left out when unknown: {b}");
    }

    #[test]
    fn priority_fall_back_and_return() {
        // the current list has work: the backlog is never asked
        let m = crate::job::test_mock();
        nothing(&m);
        pdf_job(&m, "r1", "d1");
        grant(&m, "r1");
        let src = source(&m, &[AFTER, BACKLOG], "docling", 2);
        let (round, said) = capture(|| src.take_more().unwrap());
        assert_eq!(round.taken, 1);
        assert_eq!(lock_filters(&m), [AFTER, AFTER], "the batch of two from the first filter, the backlog not asked");
        assert!(said.is_empty(), "no line for the first filter: {said:?}");
        // the current list is empty: the same request asks the backlog, for one lock
        let m = crate::job::test_mock();
        nothing(&m);
        pdf_job(&m, "r2", "d2");
        pdf_job(&m, "r3", "d3");
        pdf_job(&m, "r4", "d4");
        let src = source(&m, &[AFTER, BACKLOG], "docling", 2);
        m.queue(LOCKS, 200, r#"{"objects":[]}"#);
        grant(&m, "r2");
        let (round, said) = capture(|| src.take_more().unwrap());
        assert_eq!((round.taken, src.remaining()), (1, 1));
        assert_eq!(lock_filters(&m), [AFTER, BACKLOG]);
        let limits: Vec<u64> = m.bodies(LOCKS).iter().map(|b| serde_json::from_slice::<Value>(b).unwrap()["limit"].as_u64().unwrap()).collect();
        assert_eq!(limits, [1, 1], "one lock per request from the backlog");
        assert_eq!(said, [format!("core: the earlier filters are empty; working on {BACKLOG}")]);
        // a second runner: one more from the backlog, the buffer never holds more than it took
        let item = src.next().unwrap();
        assert_eq!((item.key.as_str(), item.tags["lane"].as_u64()), ("r2", Some(1)));
        m.queue(LOCKS, 200, r#"{"objects":[]}"#);
        grant(&m, "r3");
        assert_eq!(src.take_more().unwrap().taken, 1);
        assert_eq!(src.remaining(), 1);
        // new work in the current list: the next request takes it, the backlog is not asked
        grant(&m, "r4");
        let before = lock_filters(&m).len();
        let (_, said) = capture(|| src.take_more().unwrap());
        assert_eq!(lock_filters(&m)[before..], [AFTER, AFTER]);
        assert_eq!(said, [format!("core: back to {AFTER}")]);
        no_secrets(&said);
    }

    #[test]
    fn an_error_is_not_empty() {
        let m = crate::job::test_mock();
        m.answer(LOCKS, 500, r#"{"error_id":"server.error"}"#, false);
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        assert!(src.take_more().is_err());
        assert!(lock_filters(&m).iter().all(|f| f == AFTER), "the backlog is not asked after an error");
        // next() waits and starts at the first filter again
        nothing(&m);
        let before = lock_filters(&m).len();
        let src2 = CoreSource::with_timing(client(&m), &[AFTER.into(), BACKLOG.into()], "docling", 600, 1, work_dir("err"), Instant::now() + Duration::from_millis(400), Arc::new(AtomicBool::new(false)), quick()).unwrap();
        assert!(src2.next().is_none());
        assert_eq!(lock_filters(&m)[before], AFTER);
        drop(src);
    }

    #[test]
    fn resting_and_listed_records_count_as_empty() {
        for listed in [false, true] {
            let m = crate::job::test_mock();
            nothing(&m);
            pdf_job(&m, "r5", "d5");
            let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
            if listed {
                src.ladder().skip(0).add("rq", Reason::KeyTaken);
            } else {
                src.cooling().lock().unwrap().insert("rq".into(), Instant::now());
                src.ladder().origin.lock().unwrap().insert("rq".into(), 0);
            }
            grant(&m, "rq");
            m.queue(LOCKS, 200, r#"{"objects":[]}"#);
            grant(&m, "r5");
            let round = src.take_more().unwrap();
            assert_eq!((round.taken, round.passed), (1, 1), "listed: {listed}");
            assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/objects/rq")), "no op, not read");
            assert_eq!(freed(&m, "lck_rq"), 1, "its lock freed at the end");
            assert!(m.bodies(RENDER).is_empty());
            assert_eq!(lock_filters(&m), [AFTER, AFTER, BACKLOG]);
            assert_eq!(src.next().unwrap().key, "r5");
        }
    }

    #[test]
    fn the_record_is_locked_and_the_document_rendered() {
        let m = crate::job::test_mock();
        nothing(&m);
        pdf_job(&m, "r1", "d1");
        // the end `document` names another object: never read
        m.answer("GET /v1/objects/r1", 200, &json!({"id": "r1", "_version": 4, "references": {"document": ["x9"]}, "parts": [{"type": "dms:RenderRecord", "attributes": {"documentId": "d1", "hasMd": false}}]}).to_string(), false);
        grant(&m, "r1");
        let src = source(&m, &[FIRST], "docling", 1);
        let item = src.next().unwrap();
        assert_eq!((item.key.as_str(), item.tags["documentId"].as_str(), item.tags["version"].as_str()), ("r1", Some("d1"), Some("4")));
        assert_eq!(std::fs::read(&item.path).unwrap(), PDF);
        assert_eq!(src.held().lock().unwrap().get("r1").map(String::as_str), Some("lck_r1"));
        m.answer(RENDER, 200, r#"{"id":"d1","tries":1}"#, false);
        let mut r = rendition(RenditionOutcome::Ok, "# T\n\n![p](in_artifacts/image_0.png)\n");
        // an image of the size of a page of the PDF goes along all the same
        r.image_data = vec![("in_artifacts/image_0.png".into(), png(20, 30))];
        sink_for(&m, &src).write(&rec_of(&item, "docling"), &r).unwrap();
        let gets: Vec<String> = m.log().into_iter().filter(|l| l.starts_with("GET ")).map(|l| l.split(' ').nth(1).unwrap().to_string()).collect();
        assert_eq!(gets, ["/v1/objects/r1", "/v1/objects/d1", "/v1/objects/d1/content"]);
        let b = &bodies(&m)[0];
        assert_eq!((b["id"].as_str(), b["stage"].as_str(), b["contentHash"].as_str()), (Some("d1"), Some("docling"), Some(format!("sha256:{}", hex(PDF)).as_str())));
        let t = b["images"][0]["ticket"].as_str().unwrap();
        assert!(t.starts_with("tk_"));
        assert_eq!(m.assembled(t), png(20, 30));
        assert_eq!((b["chars"].as_u64(), b["tables"].as_u64()), (Some(900), Some(3)));
        assert!(b.get("mdplain").is_none());
        let last = m.log().into_iter().find(|l| l.contains("/ops/render")).unwrap();
        assert!(last.contains("lock=lck_r1") && last.contains("release=true"), "{last}");
        assert!(src.held().lock().unwrap().is_empty());
    }

    #[test]
    fn an_image_input_does_not_send_its_repeat() {
        let dir = work_dir("repeat");
        std::fs::create_dir_all(&dir).unwrap();
        let md = "# T\n![a](in_artifacts/a.png)\n![b](in_artifacts/b.png)\n![c](in_artifacts/c.png)\n![d](in_artifacts/d.png)\n";
        let mut r = rendition(RenditionOutcome::Ok, md);
        r.image_data = vec![
            ("in_artifacts/a.png".into(), png(2000, 1600)),
            ("in_artifacts/b.png".into(), png(1900, 1500)),
            ("in_artifacts/c.png".into(), png(600, 400)),
            ("in_artifacts/d.png".into(), png(2000, 1000)),
        ];
        let run = |orig: &[u8], ext: &str| {
            let m = crate::job::test_mock();
            m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
            let p = dir.join(format!("r.{ext}"));
            std::fs::write(&p, orig).unwrap();
            let (_, said) = capture(|| sink(&m).write(&record_of("r", "l", "docling", false, &p.to_string_lossy()), &r).unwrap());
            (m, said)
        };
        let (m, _) = run(&jpeg(1000, 800), "jpg");
        let b = &bodies(&m)[0];
        let imgs = b["images"].as_array().unwrap();
        assert_eq!(imgs.len(), 2, "{b}");
        assert_eq!(uploads(&m), 2);
        let sizes: Vec<_> = imgs.iter().map(|i| images::dimensions(&m.assembled(i["ticket"].as_str().unwrap())).unwrap()).collect();
        assert_eq!(sizes, [(600, 400), (2000, 1000)], "the cut-out and the other aspect ratio go");
        let text = b["md"].as_str().unwrap();
        assert_eq!(text.matches("![").count(), 2, "{text}");
        assert!(!text.contains("![a]") && !text.contains("![b]"), "{text}");
        // a TIFF: the rule against each page
        let (m, _) = run(&tiff(&[(10, 10), (1000, 800)]), "tif");
        assert_eq!(bodies(&m)[0]["images"].as_array().unwrap().len(), 2);
        // the original's size not readable: no images, no image in md, a line
        let (m, said) = run(b"\xff\xd8\xff garbage", "jpg");
        let b = &bodies(&m)[0];
        assert!(b.get("images").is_none() && !b["md"].as_str().unwrap().contains("!["), "{b}");
        assert_eq!(uploads(&m), 0);
        assert_eq!(said.len(), 1, "{said:?}");
        // a PDF: the rule does not apply
        let (m, _) = run(PDF, "pdf");
        assert_eq!(bodies(&m)[0]["images"].as_array().unwrap().len(), 4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_content_that_differs_from_its_hash_is_not_run() {
        let m = crate::job::test_mock();
        nothing(&m);
        pdf_job(&m, "r1", "d1");
        m.answer("GET /v1/objects/d1", 200, &json!({"id": "d1", "content": {"sha256": hex(b"other"), "mediaType": "application/pdf", "size": 10, "filename": "a.pdf"}}).to_string(), false);
        let src = source(&m, &[FIRST], "docling", 1);
        for i in 0..2 {
            grant(&m, "r1");
            let r = src.take_more().unwrap();
            assert_eq!((r.taken, r.tried), (0, 1), "round {i}");
        }
        // an other end between resets the count
        src.ladder().settled("r1");
        for _ in 0..2 {
            grant(&m, "r1");
            src.take_more().unwrap();
        }
        assert!(src.ladder().skip(0).reason("r1").is_none());
        grant(&m, "r1");
        let (_, said) = capture(|| src.take_more().unwrap());
        assert_eq!(src.ladder().skip(0).reason("r1"), Some(Reason::HashDiffers));
        assert!(said.iter().any(|l| l.contains("r1") && l.contains("d1") && l.contains("10 bytes")), "{said:?}");
        assert_eq!(freed(&m, "lck_r1"), 5);
        assert!(m.bodies(RENDER).is_empty() && src.remaining() == 0);
        // the next time only the release
        let reads = m.log().iter().filter(|l| l.starts_with("GET ")).count();
        grant(&m, "r1");
        assert_eq!(src.take_more().unwrap().passed, 1);
        assert_eq!(m.log().iter().filter(|l| l.starts_with("GET ")).count(), reads);
        assert_eq!(Reason::HashDiffers.hint(), "content differs from its hash");
    }

    #[test]
    fn a_changed_content_or_record_frees_and_counts() {
        // dms 0.6.0-alpha.5 answers a record taken by a stale mark with
        // 2xx done content_changed: the same, not a success
        for (status, answer, id) in [
            (409, r#"{"error_id":"dms.content_changed"}"#, "dms.content_changed"),
            (409, r#"{"error_id":"version.changed"}"#, "version.changed"),
            (200, r#"{"id":"d1","done":"content_changed"}"#, "done content_changed"),
        ] {
            let m = crate::job::test_mock();
            m.answer(RENDER, status, answer, false);
            let s = sink(&m);
            for i in 0..3 {
                let (_, said) = i3cm_tickets::capture(|| s.write(&record("r1", "l1"), &with_image()).unwrap());
                assert_eq!(said, [format!("core: ticket forgotten: {id}; 10 bytes")]);
                assert_eq!(m.bodies(RENDER).len(), i + 1, "no second call");
            }
            assert_eq!(freed(&m, "l1"), 3);
            assert!(s.ladder.cooling().lock().unwrap().is_empty(), "the record does not rest");
            assert_eq!(s.ladder.skip(0).reason("r1"), Some(Reason::ContentChanging));
            assert!(!bodies(&m).iter().any(|b| b["outcome"] == "failed"));
        }
    }

    #[test]
    fn no_mdplain_in_any_body() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let s = sink(&m);
        for worker in ["docling", "ocrmypdf", "textlayer", "convert", "text"] {
            for o in [RenditionOutcome::Ok, RenditionOutcome::Poor, RenditionOutcome::Empty, RenditionOutcome::Skipped, RenditionOutcome::Failed] {
                for has_md in [false, true] {
                    s.write(&record_of("r", "l", worker, has_md, "/nonexistent/x.pdf"), &rendition(o, "some text")).unwrap();
                }
            }
        }
        let b = m.bodies(RENDER);
        assert_eq!(b.len(), 50);
        assert!(b.iter().all(|x| !String::from_utf8_lossy(x).contains("mdplain")));
    }

    #[test]
    fn poor_carries_text_by_stage_and_md() {
        assert!(poor_carries_text("text", false) && poor_carries_text("text", true) && poor_carries_text("convert", true));
        assert!(poor_carries_text("docling", false) && !poor_carries_text("docling", true));
        assert!(!poor_carries_text("ocr", false) && !poor_carries_text("ocr", true));
        let m = crate::job::test_mock();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let s = sink(&m);
        // the pass after an earlier stage: poor, empty, skipped carry nothing
        for o in [RenditionOutcome::Poor, RenditionOutcome::Empty, RenditionOutcome::Skipped] {
            s.write(&record_of("r1", "l", "docling", true, "/nonexistent/x.pdf"), &with_image_as(o)).unwrap();
        }
        // docling as the first stage at a DOCX, at an image; the text layer at a PDF
        s.write(&record_of("r2", "l", "docling", false, "/nonexistent/x.docx"), &rendition(RenditionOutcome::Poor, "weak")).unwrap();
        s.write(&record_of("r3", "l", "docling", false, "/nonexistent/x.jpg"), &rendition(RenditionOutcome::Poor, "weak")).unwrap();
        s.write(&record_of("r4", "l", "textlayer", false, "/nonexistent/x.pdf"), &rendition(RenditionOutcome::Poor, "weak")).unwrap();
        // OCR sends no text with poor
        s.write(&record_of("r5", "l", "ocrmypdf", true, "/nonexistent/x.jpg"), &rendition(RenditionOutcome::Poor, "weak")).unwrap();
        let b = bodies(&m);
        for x in &b[..3] {
            assert!(x.get("md").is_none() && x.get("images").is_none() && x["contentHash"].as_str().unwrap().starts_with("sha256:") && x["tool"] == "docling", "{x}");
        }
        assert_eq!((b[0]["outcome"].as_str(), b[1]["outcome"].as_str(), b[2]["outcome"].as_str()), (Some("poor"), Some("empty"), Some("skipped")));
        assert_eq!(uploads(&m), 0, "no upload without ok");
        assert!(s.ladder.cooling().lock().unwrap().is_empty());
        for x in &b[3..6] {
            assert_eq!(x["md"], "weak", "{x}");
        }
        assert_eq!(b[4]["stage"], "docling");
        assert_eq!(b[5]["stage"], "text");
        assert!(b[6].get("md").is_none());
        // ok on the pass after an earlier stage (also at a record from the OCR backlog) replaces md
        s.write(&record_of("r6", "l", "docling", true, "/nonexistent/x.pdf"), &with_image()).unwrap();
        let last = bodies(&m).pop().unwrap();
        assert_eq!((last["stage"].as_str(), last["images"].as_array().map(Vec::len)), (Some("docling"), Some(1)));
        assert!(last["md"].as_str().unwrap().contains("images/img-001.png"));
    }

    fn with_image_as(o: RenditionOutcome) -> Rendition {
        let mut r = with_image();
        r.outcome = o;
        r
    }

    #[test]
    fn failed_rests_and_others_do_not() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let s = sink(&m);
        s.write(&record("o1", "l1"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        assert!(s.ladder.cooling().lock().unwrap().is_empty(), "only failed rests");
        let mut f = rendition(RenditionOutcome::Failed, "");
        f.note = "docling broke".into();
        s.write(&record("o1", "l1"), &f).unwrap();
        assert!(s.ladder.cooling().lock().unwrap().contains_key("o1"));
        assert!(bodies(&m)[1].get("md").is_none());
    }

    #[test]
    fn a_failed_record_is_left_alone_for_a_while() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(RENDER, 200, r#"{"id":"o1","tries":1}"#, false);
        let src = source(&m, &[FIRST], "docling", 1);
        sink_for(&m, &src).write(&record("o1", "l1"), &rendition(RenditionOutcome::Failed, "")).unwrap();
        grant(&m, "o1");
        let r = src.take_more().unwrap();
        assert_eq!((r.taken, r.passed), (0, 1));
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/objects/o1")), "not fetched");
        assert_eq!(freed(&m, "lck_o1"), 1);
        // after the rest it is taken again
        src.cooling().lock().unwrap().insert("o1".into(), Instant::now() - FAILED_PAUSE);
        pdf_job(&m, "o1", "d1");
        grant(&m, "o1");
        assert_eq!(src.take_more().unwrap().taken, 1);
    }

    #[test]
    fn done_settles_without_a_second_call() {
        for (i, mark) in ["\"document_gone\"", "\"md_present\"", "\"something_new\"", "\"no_content\""].iter().enumerate() {
            let m = crate::job::test_mock();
            nothing(&m);
            m.answer(RENDER, 200, &format!(r#"{{"id":"d1","done":{mark}}}"#), false);
            pdf_job(&m, "r1", "d1");
            grant(&m, "r1");
            let src = source(&m, &[FIRST], "docling", 1);
            let item = src.next().unwrap();
            let ((_, lines), said) = capture(|| i3cm_tickets::capture(|| sink_for(&m, &src).write(&rec_of(&item, "docling"), &with_image()).unwrap()));
            assert_eq!(m.bodies(RENDER).len(), 1, "{mark}");
            let mark = mark.trim_matches('"');
            assert_eq!(lines, [format!("core: ticket forgotten: done {mark}; 10 bytes")]);
            assert!(said.iter().any(|l| l.contains("r1") && l.contains("d1") && l.contains(mark)), "{said:?}");
            assert!(src.held().lock().unwrap().is_empty());
            assert!(src.cooling().lock().unwrap().is_empty() && src.ladder().skip(0).len() == 0, "case {i}");
            assert_eq!(freed(&m, "lck_r1"), 1, "freed for safety; its 404 is no error");
        }
    }

    #[test]
    fn done_counts_as_a_success_but_not_for_the_brake() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 404, r#"{"error_id":"rights.denied"}"#, false);
        let s = sink(&m);
        for i in 0..i3cm_core_client::MAX_DENIED_IN_A_ROW - 1 {
            s.write(&record(&format!("q{i}"), "l"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        }
        assert!(!s.stop.load(Ordering::Relaxed));
        m.answer(RENDER, 200, r#"{"id":"d","done":"document_gone"}"#, false);
        s.write(&record("qd", "l"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        m.answer(RENDER, 404, r#"{"error_id":"rights.denied"}"#, false);
        s.write(&record("qz", "l"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        assert!(!s.stop.load(Ordering::Relaxed), "done started the count again");
        // the brake's count stays as it was
        s.ladder.lanes[0].st.lock().unwrap().failed = 5;
        m.answer(RENDER, 200, r#"{"id":"d","done":"document_gone"}"#, false);
        s.write(&record("qd", "l"), &rendition(RenditionOutcome::Failed, "")).unwrap();
        assert_eq!(s.ladder.lanes[0].st.lock().unwrap().failed, 5);
        // the same for dms.md_present
        m.answer(RENDER, 409, r#"{"error_id":"dms.md_present"}"#, false);
        s.write(&record("qm", "l"), &rendition(RenditionOutcome::Failed, "")).unwrap();
        assert_eq!(s.ladder.lanes[0].st.lock().unwrap().failed, 5);
    }

    #[test]
    fn a_404_of_render_naming_the_document_is_done() {
        for id in ["d-q1", "q1"] {
            let m = crate::job::test_mock();
            m.answer(RENDER, 404, &format!(r#"{{"error_id":"object.not_found","params":{{"id":"{id}"}}}}"#), false);
            m.answer("DELETE /v1/locks/l", 200, "{}", false);
            let s = sink(&m);
            s.write(&record("q1", "l"), &rendition(RenditionOutcome::Ok, "# t")).unwrap();
            assert_eq!(freed(&m, "l"), 1, "{id}");
            assert_eq!(s.ladder.skip(0).reason("q1"), Some(Reason::Gone), "{id}");
            assert!(!s.stop.load(Ordering::Relaxed));
        }
        // another object, or none named: a refusal as before, not gone
        for other in [r#"{"error_id":"object.not_found","params":{"id":"img-1"}}"#, r#"{"error_id":"object.not_found"}"#] {
            let m = crate::job::test_mock();
            m.answer(RENDER, 404, other, false);
            let s = sink(&m);
            s.write(&record("q2", "l"), &rendition(RenditionOutcome::Ok, "# t")).unwrap();
            assert_ne!(s.ladder.skip(0).reason("q2"), Some(Reason::Gone), "{other}");
        }
    }

    #[test]
    fn gone_renders_in_a_row_stop_the_drone_and_are_no_success() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 404, r#"{"error_id":"object.not_found","params":{"id":"d-q1"}}"#, false);
        m.answer("DELETE /v1/locks/l", 200, "{}", false);
        let s = sink(&m);
        // denials before: a gone answer does not reset their count
        for i in 1..i3cm_core_client::MAX_DENIED_IN_A_ROW {
            assert!(!s.ladder.denials.denied(&format!("x{i}")));
        }
        // one record gone again and again counts once
        for _ in 0..2 * crate::job::MAX_GONE_IN_A_ROW {
            s.write(&record("q1", "l"), &rendition(RenditionOutcome::Ok, "# t")).unwrap();
        }
        assert!(!s.stop.load(Ordering::Relaxed), "one item never stops the drone");
        let gone = |s: &CoreSink, i: usize| {
            m.queue(RENDER, 404, &format!(r#"{{"error_id":"object.not_found","params":{{"id":"d-g{i}"}}}}"#));
            s.write(&record(&format!("g{i}"), "l"), &rendition(RenditionOutcome::Ok, "# t")).unwrap();
        };
        // q1 and 18 more: 19 different ones
        for i in 2..crate::job::MAX_GONE_IN_A_ROW {
            gone(&s, i);
        }
        assert!(!s.stop.load(Ordering::Relaxed));
        gone(&s, 99);
        assert!(s.stop.load(Ordering::Relaxed), "stopped at 20 different items");
        assert!(s.ladder.denials.denied("x-last"), "gone is no success for the denials");
        // a success starts the count again
        let s = sink(&m);
        for i in 1..crate::job::MAX_GONE_IN_A_ROW {
            gone(&s, i);
        }
        s.ladder.success("q9");
        gone(&s, 99);
        assert!(!s.stop.load(Ordering::Relaxed));
    }

    #[test]
    fn a_document_not_readable_is_listed() {
        // gone, and without a valid hash (none, 40 characters)
        for view in [None, Some(json!({"id": "d1", "content": {"mediaType": "application/pdf", "size": 3}})), Some(json!({"id": "d1", "content": {"sha256": "a".repeat(40), "size": 3}}))] {
            let m = crate::job::test_mock();
            nothing(&m);
            pdf_job(&m, "r1", "d1");
            match &view {
                None => m.answer("GET /v1/objects/d1", 404, r#"{"error_id":"object.not_found"}"#, false),
                Some(v) => m.answer("GET /v1/objects/d1", 200, &v.to_string(), false),
            }
            grant(&m, "r1");
            let src = source(&m, &[FIRST], "docling", 1);
            let (r, said) = capture(|| src.take_more().unwrap());
            assert_eq!((r.taken, r.tried), (0, 1));
            assert!(!m.log().iter().any(|l| l.contains("/content")), "no download");
            assert_eq!(freed(&m, "lck_r1"), 1);
            assert_eq!(src.ladder().skip(0).reason("r1"), Some(Reason::Unreadable));
            if view.is_none() {
                assert!(said[0].contains("deleted or not readable (read right?)"), "{said:?}");
            } else {
                assert!(said[0].contains("content.sha256"), "{said:?}");
            }
            let reads = m.log().iter().filter(|l| l.starts_with("GET ")).count();
            grant(&m, "r1");
            src.take_more().unwrap();
            assert_eq!(m.log().iter().filter(|l| l.starts_with("GET ")).count(), reads, "the next time only the release");
            assert!(m.bodies(RENDER).is_empty());
        }
    }

    #[test]
    fn a_content_read_answering_404_naming_the_document_is_gone() {
        // kernel 0.13.0-alpha.4: a document the account cannot see answers
        // its content so, as one that is gone: done, nothing run or sent
        for id in ["d1", "r1"] {
            let m = crate::job::test_mock();
            nothing(&m);
            pdf_job(&m, "r1", "d1");
            m.answer_bytes("GET /v1/objects/d1/content", 404, format!(r#"{{"error_id":"object.not_found","params":{{"id":"{id}"}}}}"#).as_bytes());
            grant(&m, "r1");
            let src = source(&m, &[FIRST], "docling", 1);
            let (r, said) = capture(|| src.take_more().unwrap());
            assert_eq!((r.taken, r.tried), (0, 1), "{id}");
            assert_eq!(freed(&m, "lck_r1"), 1, "{id}");
            assert_eq!(src.ladder().skip(0).reason("r1"), Some(Reason::Gone), "{id}");
            assert!(said.iter().any(|l| l.contains("gone or not visible to this account")), "{said:?}");
            assert!(m.bodies(RENDER).is_empty() && !src.stop.load(Ordering::Relaxed), "{id}");
        }
        // another object named, or none: refused as before (counted, not listed)
        for other in [&br#"{"error_id":"object.not_found","params":{"id":"img-1"}}"#[..], br#"{"error_id":"object.not_found"}"#] {
            let m = crate::job::test_mock();
            nothing(&m);
            pdf_job(&m, "r1", "d1");
            m.answer_bytes("GET /v1/objects/d1/content", 404, other);
            grant(&m, "r1");
            let src = source(&m, &[FIRST], "docling", 1);
            src.take_more().unwrap();
            assert_eq!(freed(&m, "lck_r1"), 1);
            assert_ne!(src.ladder().skip(0).reason("r1"), Some(Reason::Gone));
        }
    }

    #[test]
    fn a_drone_whose_account_reads_no_content_stops_on_gone_and_reports_nothing() {
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[FIRST], "docling", 1);
        for i in 0..crate::job::MAX_GONE_IN_A_ROW {
            let (r, d) = (format!("r{i}"), format!("d{i}"));
            pdf_job(&m, &r, &d);
            m.answer_bytes(&format!("GET /v1/objects/{d}/content"), 404, json!({"error_id": "object.not_found", "params": {"id": d}}).to_string().as_bytes());
            grant(&m, &r);
            src.take_more().unwrap();
            assert_eq!(src.stop.load(Ordering::Relaxed), i + 1 == crate::job::MAX_GONE_IN_A_ROW, "{i}");
        }
        assert!(m.bodies(RENDER).is_empty(), "nothing reported");
        assert!(!m.log().iter().any(|l| l.contains("/fail")), "no failure");
    }

    #[test]
    fn metadata_404s_naming_the_record_or_its_document_count_towards_the_gone_stop() {
        // the safeguard for an account that sees nothing: 20 different ones stop
        for doc in [false, true] {
            let m = crate::job::test_mock();
            nothing(&m);
            let src = source(&m, &[FIRST], "docling", 1);
            for i in 0..crate::job::MAX_GONE_IN_A_ROW {
                let (r, d) = (format!("r{i}"), format!("d{i}"));
                if doc {
                    pdf_job(&m, &r, &d);
                    m.answer(&format!("GET /v1/objects/{d}"), 404, &json!({"error_id": "object.not_found", "params": {"id": d}}).to_string(), false);
                } else {
                    m.answer(&format!("GET /v1/objects/{r}"), 404, &json!({"error_id": "object.not_found", "params": {"id": r}}).to_string(), false);
                }
                grant(&m, &r);
                src.take_more().unwrap();
                assert_eq!(src.stop.load(Ordering::Relaxed), i + 1 == crate::job::MAX_GONE_IN_A_ROW, "doc {doc}: {i}");
            }
            // the cadence stays: a document listed for a day, a record only freed
            assert_eq!(src.ladder().skip(0).reason("r0"), doc.then_some(Reason::Unreadable), "doc {doc}");
            assert!(m.bodies(RENDER).is_empty());
        }
        // without the id: not counted
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[FIRST], "docling", 1);
        for i in 0..crate::job::MAX_GONE_IN_A_ROW + 1 {
            let r = format!("r{i}");
            m.answer(&format!("GET /v1/objects/{r}"), 404, r#"{"error_id":"object.not_found"}"#, false);
            grant(&m, &r);
            src.take_more().unwrap();
        }
        assert!(!src.stop.load(Ordering::Relaxed));
    }

    #[test]
    fn refused_reads_count_in_a_row() {
        // rights on the document: no entry, counted; at the limit the drone stops
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[FIRST], "docling", 1);
        for i in 0..i3cm_core_client::MAX_DENIED_IN_A_ROW {
            let (r, d) = (format!("r{i}"), format!("d{i}"));
            pdf_job(&m, &r, &d);
            m.answer(&format!("GET /v1/objects/{d}"), 404, r#"{"error_id":"rights.denied"}"#, false);
            grant(&m, &r);
            src.take_more().unwrap();
            assert_eq!(src.stop.load(Ordering::Relaxed), i + 1 == i3cm_core_client::MAX_DENIED_IN_A_ROW, "{i}");
        }
        assert_eq!(src.ladder().skip(0).len(), 0);
        assert!(!m.log().iter().any(|l| l.contains("/content")) && m.bodies(RENDER).is_empty());
        // the record gone: freed, no document read; refused: counted
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/objects/r1", 404, r#"{"error_id":"object.not_found"}"#, false);
        let src = source(&m, &[FIRST], "docling", 1);
        grant(&m, "r1");
        src.take_more().unwrap();
        assert_eq!(freed(&m, "lck_r1"), 1);
        assert_eq!(m.log().iter().filter(|l| l.starts_with("GET ")).count(), 1);
        m.answer("GET /v1/objects/r1", 404, r#"{"error_id":"rights.denied"}"#, false);
        grant(&m, "r1");
        src.take_more().unwrap();
        assert_eq!(freed(&m, "lck_r1"), 2);
        assert!(!src.stop.load(Ordering::Relaxed) && src.ladder().skip(0).len() == 0, "counted, not listed");
    }

    #[test]
    fn frozen_documents_get_their_images_as_any_other() {
        for answer in [r#"{"id":"d1","tries":1}"#, r#"{"id":"d1","tries":1,"imagesKept":1}"#, r#"{"id":"d1","tries":1,"imagesOmitted":2}"#] {
            let m = crate::job::test_mock();
            nothing(&m);
            pdf_job(&m, "r1", "d1");
            m.answer("GET /v1/objects/d1", 200, &json!({"id": "d1", "frozen": true, "content": {"sha256": hex(PDF), "mediaType": "application/pdf", "size": 10, "filename": "a.pdf"}}).to_string(), false);
            m.answer(RENDER, 200, answer, false);
            grant(&m, "r1");
            let src = source(&m, &[FIRST], "docling", 1);
            let item = src.next().unwrap();
            assert_eq!(item.tags["frozen"], true);
            let mut r = rendition(RenditionOutcome::Ok, "# T\n![a](in_artifacts/a.png)\n![b](in_artifacts/b.png)\n");
            r.image_data = vec![("in_artifacts/a.png".into(), png(5, 5)), ("in_artifacts/b.png".into(), png(6, 6))];
            let ((_, lines), said) = capture(|| i3cm_tickets::capture(|| sink_for(&m, &src).write(&rec_of(&item, "docling"), &r).unwrap()));
            let b = &bodies(&m)[0];
            assert_eq!(b["images"].as_array().unwrap().len(), 2);
            assert_eq!(uploads(&m), 2);
            assert_eq!(b["md"], "# T\n![a](images/img-001.png/img-001.png)\n![b](images/img-002.png/img-002.png)\n");
            assert_eq!(m.bodies(RENDER).len(), 1);
            assert!(lines.is_empty(), "no unused tickets: {lines:?}");
            let omitted: Vec<_> = said.iter().filter(|l| l.contains("imagesOmitted")).collect();
            assert_eq!(omitted.len(), usize::from(answer.contains("imagesOmitted")), "{said:?}");
            assert_eq!(src.ladder().skip(0).len(), 0);
        }
    }

    #[test]
    fn the_key_follows_the_record_version() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let s = sink(&m);
        let mut rec = record("o1", "l");
        rec.tags.insert("version".into(), json!("3"));
        s.write(&rec, &rendition(RenditionOutcome::Failed, "")).unwrap();
        s.write(&rec, &rendition(RenditionOutcome::Failed, "")).unwrap();
        rec.tags.insert("version".into(), json!("4"));
        s.write(&rec, &rendition(RenditionOutcome::Failed, "")).unwrap();
        let keys = render_keys(&m);
        assert_eq!(keys[0], keys[1], "same try, same key");
        assert_ne!(keys[1], keys[2], "next try, new key");
        assert_eq!(keys[0], idempotency_key(&["i3cm-drone", "d-o1", SHA, "docling", "3", "docling", "2.1"]));
    }

    #[test]
    fn a_conflict_with_the_same_version_goes_once_under_the_second_key() {
        for (second, listed) in [((200, r#"{"id":"c1","tries":1}"#), false), ((409, r#"{"error_id":"idempotency.conflict"}"#), true)] {
            let m = crate::job::test_mock();
            m.queue(RENDER, 409, r#"{"error_id":"idempotency.conflict"}"#);
            m.queue(RENDER, second.0, second.1);
            let skip = Arc::new(SkipList::in_memory());
            let s = sink(&m).with_skip(skip.clone());
            let rec = record("c1", "lck_c"); // version 1, as the mock's GET of the record
            let (_, said) = i3cm_tickets::capture(|| s.write(&rec, &with_image()).unwrap());
            let b = m.bodies(RENDER);
            assert_eq!(b.len(), 2);
            assert_eq!(b[0], b[1], "the same body, the same tickets");
            assert_eq!(uploads(&m), 1, "no new upload");
            assert!(m.log().iter().any(|l| l.starts_with("GET /v1/objects/c1 ")), "the record's version is read");
            let k = render_keys(&m);
            let parts = ["i3cm-drone", "d-c1", SHA, "docling", "1", "docling", "2.1"];
            assert_eq!(k[0], idempotency_key(&parts));
            assert_eq!(k[1], idempotency_key(&[&parts[..], &["lck_c"]].concat()), "the second key adds the lock");
            assert_eq!(skip.reason("c1").is_some(), listed);
            if listed {
                assert_eq!(said, ["core: ticket forgotten: render key taken; 10 bytes"]);
                assert_eq!(freed(&m, "lck_c"), 1);
            } else {
                assert!(said.is_empty(), "{said:?}");
            }
        }
        // a higher version of the record: done meanwhile
        let m = crate::job::test_mock();
        m.answer(RENDER, 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        m.answer("GET /v1/objects/c2", 200, r#"{"id":"c2","_version":2}"#, false);
        let s = sink(&m);
        s.write(&record("c2", "lck_d"), &with_image()).unwrap();
        assert_eq!(m.bodies(RENDER).len(), 1, "no second call");
        assert_eq!(freed(&m, "lck_d"), 1);
        assert_eq!(s.ladder.skip(0).len(), 0);
    }

    #[test]
    fn frozen_between_read_and_render_goes_once_more_without_images() {
        let m = crate::job::test_mock();
        m.queue(RENDER, 400, r#"{"error_id":"object.frozen","params":{"id":"d-f2"}}"#);
        m.answer(RENDER, 200, r#"{"id":"d-f2","tries":1}"#, false);
        let (_, said) = i3cm_tickets::capture(|| sink(&m).write(&record("f2", "lck_g"), &with_image()).unwrap());
        let b = bodies(&m);
        assert_eq!(b.len(), 2, "exactly one second call");
        assert!(b[1].get("images").is_none());
        assert_eq!(b[1]["md"].as_str(), Some("# T\n\n\n"), "the text names no image that did not go");
        assert_eq!(b[0]["contentHash"], b[1]["contentHash"]);
        assert_eq!(said, ["core: ticket forgotten: object.frozen; 10 bytes"]);
    }

    #[test]
    fn rights_refused_on_render_name_derive_and_write() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 404, r#"{"error_id":"rights.denied"}"#, false);
        let s = sink(&m);
        let (_, said) = capture(|| s.write(&record("r1", "l1"), &with_image()).unwrap());
        assert!(said.iter().any(|l| l.contains("derive") && l.contains("write") && l.contains("d-r1")), "{said:?}");
        assert_eq!((s.ladder.skip(0).reason("r1"), s.ladder.skip(0).reason("d-r1")), (Some(Reason::NoDerive), None));
        assert!(!s.stop.load(Ordering::Relaxed));
        for i in 2..=i3cm_core_client::MAX_DENIED_IN_A_ROW {
            s.write(&record(&format!("r{i}"), "l"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        }
        assert!(s.stop.load(Ordering::Relaxed), "stops after refusals of distinct records");
    }

    #[test]
    fn ticket_invalid_twice_on_a_record_lists_it() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let s = sink(&m);
        s.write(&record("ti1", "lck_t"), &with_image()).unwrap();
        assert!(s.ladder.skip(0).reason("ti1").is_none());
        s.write(&record("ti1", "lck_t"), &with_image()).unwrap();
        assert_eq!(s.ladder.skip(0).reason("ti1"), Some(Reason::TicketInvalid));
        assert_eq!(freed(&m, "lck_t"), 2, "lock freed each time");
        assert!(!bodies(&m).iter().any(|b| b["outcome"] == "failed"));
    }

    #[test]
    fn an_old_kernel_stops_the_drone() {
        let m = crate::job::test_mock();
        m.answer("POST /v1/upload-tokens", 404, r#"{"error_id":"route.not_found"}"#, false);
        let s = sink(&m);
        let e = s.write(&record("k1", "lck_k"), &with_image()).unwrap_err();
        assert!(e.to_string().contains("upload.kernel_too_old"), "{e}");
        assert!(s.stop.load(Ordering::Relaxed));
        assert!(m.bodies(RENDER).is_empty());
    }

    #[test]
    fn full_windows() {
        let _halt = crate::skip::halt_guard();
        let ids = |p: &str, n: usize| -> Vec<String> { (0..n).map(|i| format!("{p}{i}")).collect() };
        let list = |src: &CoreSource, lane: usize, ids: &[String]| ids.iter().for_each(|id| src.ladder().skip(lane).add(id, Reason::KeyTaken));
        // the first filter, 50 listed three times: halt
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        let w = ids("w", 50);
        list(&src, 0, &ids("w", 60));
        for _ in 0..3 {
            grants(&m, &w);
            src.take_more().unwrap();
        }
        assert!(src.stop.load(Ordering::Relaxed) && crate::skip::HALT.load(Ordering::Relaxed));
        crate::skip::HALT.store(false, Ordering::Relaxed);
        // the backlog gives them, the first filter is empty: no halt, a pause of the backlog
        for resting in [0, 20] {
            let m = crate::job::test_mock();
            nothing(&m);
            let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
            let b = ids("b", 50);
            list(&src, 1, &b[resting..]);
            for id in &b[..resting] {
                src.cooling().lock().unwrap().insert(id.clone(), Instant::now());
                src.ladder().origin.lock().unwrap().insert(id.clone(), 1);
            }
            let mut said = Vec::new();
            for _ in 0..3 {
                m.queue(LOCKS, 200, r#"{"objects":[]}"#);
                grants(&m, &b);
                said.extend(capture(|| src.take_more().unwrap()).1);
            }
            assert!(!src.stop.load(Ordering::Relaxed));
            assert!(src.ladder().quiet(1), "resting {resting}");
            assert_eq!(said.len(), 1, "{said:?}");
            assert!(said[0].contains(BACKLOG) && said[0].contains("50 locks"), "{said:?}");
            let before = lock_filters(&m).len();
            src.take_more().unwrap();
            assert_eq!(lock_filters(&m)[before..], [AFTER], "the backlog is not asked meanwhile, the first filter is");
        }
        // the same 30 listed and 20 resting in the first filter: no halt
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        let b = ids("b", 50);
        list(&src, 0, &b[20..]);
        for id in &b[..20] {
            src.cooling().lock().unwrap().insert(id.clone(), Instant::now());
            src.ladder().origin.lock().unwrap().insert(id.clone(), 0);
        }
        for _ in 0..3 {
            grants(&m, &b);
            src.take_more().unwrap();
        }
        assert!(!src.stop.load(Ordering::Relaxed) && !crate::skip::HALT.load(Ordering::Relaxed));
        // two full windows, then one to work on: the count starts again
        let m = crate::job::test_mock();
        nothing(&m);
        pdf_job(&m, "new", "dn");
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        let b = ids("b", 50);
        list(&src, 1, &b);
        for round in 0..5 {
            m.queue(LOCKS, 200, r#"{"objects":[]}"#);
            if round == 2 {
                let mut with_new = b[..49].to_vec();
                with_new.push("new".into());
                grants(&m, &with_new);
            } else {
                grants(&m, &b);
            }
            src.take_more().unwrap();
            src.buf.lock().unwrap().clear();
            src.held().lock().unwrap().clear();
        }
        assert!(!src.ladder().quiet(1), "two full windows after the one with work");
        // pause after pause for long: one line
        let m = crate::job::test_mock();
        nothing(&m);
        let t = Timing { full_pause: Duration::ZERO, long_quiet: Duration::from_millis(1500), ..quick() };
        let src = source_t(&m, &[AFTER, BACKLOG], "docling", 1, t);
        let b = ids("b", 50);
        list(&src, 1, &b);
        let mut said: Vec<String> = Vec::new();
        for round in 0..9 {
            if round == 6 {
                assert!(!said.iter().any(|l| l.contains("without work for")), "{said:?}");
                std::thread::sleep(Duration::from_millis(1600));
            }
            m.queue(LOCKS, 200, r#"{"objects":[]}"#);
            grants(&m, &b);
            said.extend(capture(|| src.take_more().unwrap()).1);
        }
        assert_eq!(said.iter().filter(|l| l.contains("without work for")).count(), 1, "{said:?}");
        // three filters: the second pauses for its full window, the third is asked in the same request
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[FIRST, AFTER, BACKLOG], "docling", 1);
        src.ladder().lanes[1].st.lock().unwrap().quiet_until = Some(Instant::now() + Duration::from_secs(60));
        src.take_more().unwrap();
        assert_eq!(lock_filters(&m), [FIRST, BACKLOG]);
    }

    #[test]
    fn records_from_the_manifest_order() {
        let manifest: Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let filters: Vec<String> = manifest["drones"]["docling"]["droneConfig"]["filters"].as_array().unwrap().iter().map(|f| format!("@{}", f.as_str().unwrap())).collect();
        assert_eq!(filters, [FIRST, AFTER, BACKLOG]);
        let m = crate::job::test_mock();
        nothing(&m);
        let src = CoreSource::with_timing(client(&m), &filters, "docling", 600, 1, work_dir("manifest"), Instant::now() + Duration::from_secs(5), Arc::new(AtomicBool::new(false)), quick()).unwrap();
        src.take_more().unwrap();
        assert_eq!(lock_filters(&m), filters);
    }

    #[test]
    fn a_record_without_a_document_id() {
        // from a filter of dms: freed first, then the drone stops (exit code 3)
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/objects/o1", 200, r#"{"id":"o1","_version":1,"content":{"sha256":"x"}}"#, false);
        grant(&m, "o1");
        let src = source(&m, &[AFTER], "docling", 1);
        let (_, said) = capture(|| assert!(src.next().is_none()));
        assert!(src.stop.load(Ordering::Relaxed));
        assert_eq!(freed(&m, "lck_o1"), 1);
        assert!(said[0].contains("older than 0.5.0") && said[0].contains("read right"), "{said:?}");
        assert_eq!(lock_filters(&m).len(), 1, "nothing asked after it");
        // from a filter of another module: freed, listed, no stop
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/objects/o1", 200, r#"{"id":"o1","_version":1}"#, false);
        grant(&m, "o1");
        let src = source(&m, &["@x:y"], "docling", 1);
        src.take_more().unwrap();
        assert!(!src.stop.load(Ordering::Relaxed));
        assert_eq!(freed(&m, "lck_o1"), 1);
        assert_eq!(src.ladder().skip(0).reason("o1"), Some(Reason::NoRecord));
    }

    #[test]
    fn filters_are_checked_once_each() {
        assert!(check_filters(&[FIRST.into(), AFTER.into(), BACKLOG.into()]).is_ok());
        assert!(check_filters(&[FIRST.into(), "dms:needsMdDocling".into()]).unwrap_err().contains("twice"));
    }

    #[test]
    fn content_hash_on_the_side_ways() {
        // too large: skipped without download, with the hash and the limit
        let m = crate::job::test_mock();
        nothing(&m);
        pdf_job(&m, "r9", "d9");
        m.answer("GET /v1/objects/d9", 200, &json!({"id": "d9", "content": {"sha256": SHA, "mediaType": "application/pdf", "size": 99999999999u64, "filename": "x.pdf"}}).to_string(), false);
        m.answer(RENDER, 200, r#"{"id":"d9","tries":1}"#, false);
        grant(&m, "r9");
        let src = source(&m, &[FIRST], "docling", 1);
        assert_eq!(src.take_more().unwrap().taken, 0);
        assert!(!m.log().iter().any(|l| l.contains("/content")), "not downloaded");
        let b = &bodies(&m)[0];
        assert_eq!((b["id"].as_str(), b["outcome"].as_str(), b["stage"].as_str()), (Some("d9"), Some("skipped"), Some("docling")));
        assert_eq!(b["contentHash"], format!("sha256:{SHA}"));
        assert!(b["note"].as_str().unwrap().contains("99999999999") && b["note"].as_str().unwrap().contains(&MAX_BYTES.to_string()));
        assert!(m.log().iter().any(|l| l.contains("/ops/render") && l.contains("lock=lck_r9")));
        // poor with text refused by an older dms: once more without text, the same hash
        for id in ["dms.poor_not_final", "dms.bad_params", "dms.bad_param", "dms.render_payload_without_ok"] {
            let m = crate::job::test_mock();
            m.queue(RENDER, 400, &format!(r#"{{"error_id":"{id}"}}"#));
            m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
            sink(&m).write(&record_of("o1", "l1", "textlayer", false, "/nonexistent/x.pdf"), &rendition(RenditionOutcome::Poor, "weak text")).unwrap();
            let b = bodies(&m);
            assert_eq!(b.len(), 2, "{id}");
            assert!(b[1].get("md").is_none() && b[1].get("mdplain").is_none() && b[1]["outcome"] == "poor");
            assert_eq!(b[0]["contentHash"], b[1]["contentHash"]);
            let k = render_keys(&m);
            assert_ne!(k[0], k[1], "a new key for the request without text");
        }
        // against dms 0.5 the text layer's poor goes once, with its text
        let m = crate::job::test_mock();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        sink(&m).write(&record_of("o1", "l1", "textlayer", false, "/nonexistent/x.pdf"), &rendition(RenditionOutcome::Poor, "weak text")).unwrap();
        let b = bodies(&m);
        assert_eq!(b.len(), 1);
        assert_eq!((b[0]["md"].as_str(), b[0].get("mdplain")), (Some("weak text"), None));
        // ok is never sent again
        let m = crate::job::test_mock();
        m.answer(RENDER, 400, r#"{"error_id":"dms.bad_params"}"#, false);
        sink(&m).write(&record("o1", "l1"), &rendition(RenditionOutcome::Ok, "text")).unwrap();
        assert_eq!(m.bodies(RENDER).len(), 1);
    }

    #[test]
    fn the_text_layer_sends_empty_without_text() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let mut r = rendition(RenditionOutcome::Empty, "");
        r.tool = "pdfminer".into();
        sink(&m).write(&record_of("o1", "l1", "textlayer", false, "/nonexistent/x.pdf"), &r).unwrap();
        let b = &bodies(&m)[0];
        assert_eq!((b["outcome"].as_str(), b["stage"].as_str(), b.get("md")), (Some("empty"), Some("text"), None));
        assert_eq!(uploads(&m), 0);
    }

    #[test]
    fn one_file_per_filter_without_tickets() {
        let dir = work_dir("files");
        std::fs::create_dir_all(&dir).unwrap();
        let m = crate::job::test_mock();
        m.answer(RENDER, 409, r#"{"error_id":"dms.bad_binding","params":{"id":"i7"}}"#, false);
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        src.use_skips(vec![Arc::new(SkipList::open(&dir, AFTER, "docling", Some("fp"))), Arc::new(SkipList::open(&dir, BACKLOG, "docling", Some("fp")))]);
        let s = sink_for(&m, &src);
        let mut a = record("ra", "l");
        a.tags.insert("lane".into(), json!(0));
        let mut b = record("rb", "l");
        b.tags.insert("lane".into(), json!(1));
        s.write(&a, &with_image()).unwrap();
        s.write(&b, &with_image()).unwrap();
        let read = |part: &str| {
            let f = std::fs::read_dir(&dir).unwrap().flatten().find(|e| e.file_name().to_string_lossy().contains(part) && e.file_name().to_string_lossy().ends_with(".json")).unwrap();
            std::fs::read_to_string(f.path()).unwrap()
        };
        let (fa, fb) = (read("needsMdDoclingAfter"), read("needsMdDoclingBacklog"));
        assert!(fa.contains("\"ra\"") && !fa.contains("\"rb\"") && fb.contains("\"rb\"") && !fb.contains("\"ra\""), "{fa} {fb}");
        assert!(!fa.contains("tk_") && !fb.contains("tk_"));
        assert!(fa.contains("\"format\":2"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_brake_of_a_later_filter() {
        let failed = || {
            let mut r = rendition(RenditionOutcome::Failed, "");
            r.note = "docling: bad image".into();
            r
        };
        let at = |r: &str, lane: usize| {
            let mut x = record(r, "l");
            x.tags.insert("lane".into(), json!(lane));
            x
        };
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        let s = sink_for(&m, &src);
        for i in 0..9 {
            s.write(&at(&format!("b{i}"), 1), &failed()).unwrap();
        }
        // failed from the first filter and infrastructure do not count, poor starts again
        s.write(&at("a", 0), &failed()).unwrap();
        m.answer(RENDER, 503, "", false);
        s.write(&at("x", 1), &failed()).unwrap();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        assert!(!src.ladder().blocked(1));
        s.write(&at("p", 1), &rendition(RenditionOutcome::Poor, "")).unwrap();
        for i in 0..9 {
            s.write(&at(&format!("c{i}"), 1), &failed()).unwrap();
        }
        assert!(!src.ladder().blocked(1), "poor after the ninth started the count again");
        let (_, said) = capture(|| s.write(&at("c9", 1), &failed()).unwrap());
        assert!(src.ladder().blocked(1));
        assert!(said[0].contains(BACKLOG) && said[0].contains("10 failed") && said[0].contains("bad image"), "{said:?}");
        let before = lock_filters(&m).len();
        src.take_more().unwrap();
        assert_eq!(lock_filters(&m)[before..], [AFTER], "the first filter goes on");
        assert_eq!(uploads(&m), 0, "no upload without ok");
        // three filters: the second pauses, the third with it
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let src = source(&m, &[FIRST, AFTER, BACKLOG], "docling", 1);
        let s = sink_for(&m, &src);
        for i in 0..10 {
            s.write(&at(&format!("b{i}"), 1), &failed()).unwrap();
        }
        src.take_more().unwrap();
        assert_eq!(lock_filters(&m), [FIRST]);
        // the first filter never pauses: twelve failed give one line an hour
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let src = source(&m, &[FIRST, AFTER], "docling", 1);
        let s = sink_for(&m, &src);
        let mut said = Vec::new();
        for i in 0..12 {
            said.extend(capture(|| s.write(&at(&format!("i{i}"), 0), &failed()).unwrap()).1);
        }
        assert!(!src.ladder().blocked(0));
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("10 failed") && said[0].contains("bad image"));
        src.take_more().unwrap();
        assert_eq!(lock_filters(&m), [FIRST, AFTER], "asked on");
    }

    #[test]
    fn errors_at_a_later_filter_pause_it() {
        let m = crate::job::test_mock();
        m.answer(LOCKS, 500, r#"{"error_id":"server.error"}"#, false);
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        // the first filter answers empty, the second fails
        let fail = || {
            m.queue(LOCKS, 200, r#"{"objects":[]}"#);
            src.take_more().is_err()
        };
        for _ in 0..18 {
            assert!(fail());
        }
        // the nineteenth time it answers: the count starts again
        m.queue(LOCKS, 200, r#"{"objects":[]}"#);
        m.queue(LOCKS, 200, r#"{"objects":[]}"#);
        src.take_more().unwrap();
        let mut said = Vec::new();
        for _ in 0..ERRORS_IN_A_ROW - 1 {
            said.extend(capture(|| assert!(fail())).1);
        }
        assert!(!src.ladder().blocked(1) && said.is_empty(), "{said:?}");
        said.extend(capture(|| assert!(fail())).1);
        assert!(src.ladder().blocked(1));
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains(BACKLOG) && said[0].contains("server.error"), "{said:?}");
        let before = lock_filters(&m).len();
        m.queue(LOCKS, 200, r#"{"objects":[]}"#);
        src.take_more().unwrap();
        assert_eq!(lock_filters(&m)[before..], [AFTER], "the first filter is asked on");
        // three filters: while the second pauses, the third is not asked
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[FIRST, AFTER, BACKLOG], "docling", 1);
        src.ladder().lanes[1].st.lock().unwrap().blocked_until = Some(Instant::now() + Duration::from_secs(60));
        src.take_more().unwrap();
        assert_eq!(lock_filters(&m), [FIRST]);
    }

    #[test]
    fn waits() {
        // all empty: one wait on the first filter's events, then all again
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/filters/dms:needsMdDoclingAfter/events", 200, r#"{"events":[],"next":"5"}"#, false);
        let src = CoreSource::with_timing(client(&m), &[AFTER.into(), BACKLOG.into()], "docling", 600, 1, work_dir("wait"), Instant::now() + Duration::from_millis(1500), Arc::new(AtomicBool::new(false)), quick()).unwrap();
        assert!(src.next().is_none());
        let log = m.log();
        let first_wait = log.iter().position(|l| l.contains("/events")).unwrap();
        assert!(log[first_wait].contains("wait=1"));
        let order: Vec<&str> = log.iter().filter(|l| l.starts_with("POST /v1/locks") || l.contains("/events")).map(|l| if l.contains("/events") { "events" } else { "lock" }).collect();
        assert_eq!(order[..4], ["lock", "lock", "events", "lock"]);
        assert!(!log.iter().any(|l| l.contains("needsMdDoclingBacklog/events")));
        // only resting work in the first filter: a pause, no events
        let m = crate::job::test_mock();
        nothing(&m);
        let src = CoreSource::with_timing(client(&m), &[AFTER.into(), BACKLOG.into()], "docling", 600, 1, work_dir("wait2"), Instant::now() + Duration::from_millis(300), Arc::new(AtomicBool::new(false)), quick()).unwrap();
        src.cooling().lock().unwrap().insert("rq".into(), Instant::now());
        m.answer(LOCKS, 200, r#"{"lock":"lck_rq","mode":"write","objects":["rq"],"expires":"t"}"#, false);
        assert!(src.next().is_none());
        assert!(!m.log().iter().any(|l| l.contains("/events")));
        // after the account's limits: no lock request while it holds
        let m = crate::job::test_mock();
        nothing(&m);
        let t = Timing { lasting: Duration::from_secs(60), ..quick() };
        let src = CoreSource::with_timing(client(&m), &[AFTER.into()], "docling", 600, 1, work_dir("wait3"), Instant::now() + Duration::from_millis(200), Arc::new(AtomicBool::new(false)), t).unwrap();
        src.ladder().hold();
        assert!(src.next().is_none());
        assert!(m.bodies(LOCKS).is_empty());
    }

    const OWN_EVENTS: &str = "GET /v1/filters/dms:needsMdDoclingAfterEvents/events";
    const PENDING_EVENTS: &str = "GET /v1/filters/dms:contentPendingEvents/events";

    /// A source of [`AFTER`] against this dms, ending after `ms`.
    fn source_dms(m: &Mock, dms: &str, ms: u64) -> Arc<CoreSource> {
        let src = CoreSource::with_timing(client(m), &[AFTER.into()], "docling", 600, 1, work_dir("ev"), Instant::now() + Duration::from_millis(ms), Arc::new(AtomicBool::new(false)), quick()).unwrap();
        src.use_dms(Arc::new(crate::dms_version::Watch::new(crate::dms_version::Reading::Version(dms.into()))));
        src
    }

    /// The waits of `src` on its event lists, each with a cursor.
    fn following(src: &CoreSource) -> Waits {
        let mut w = Waits::default();
        CoreSource::follow(&mut w, src.event_lists().1);
        for s in &mut w.streams {
            s.next = Some("1".into());
        }
        w
    }

    fn asked(m: &Mock, route: &str) -> usize {
        let path = route.trim_start_matches("GET ");
        m.log().iter().filter(|l| l.contains(path)).count()
    }

    #[test]
    fn the_event_lists_follow_the_version_of_dms() {
        let f: Vec<String> = [AFTER, BACKLOG].iter().map(|s| s.to_string()).collect();
        let own = |n: &str| (n.to_string(), Listed::Derived);
        let named = |n: &str| (n.to_string(), Listed::Named);
        let pending = (CONTENT_PENDING_EVENTS.to_string(), Listed::Pending);
        assert_eq!(event_lists(&f, "", Some("0.7.0-alpha.20")), [own("dms:needsMdDoclingAfterEvents"), own("dms:needsMdDoclingBacklogEvents"), pending.clone()]);
        assert_eq!(event_lists(&f, "", Some("0.7.0")), event_lists(&f, "", Some("0.7.0-alpha.20")));
        assert!(event_lists(&f, "", Some("0.7.0-alpha.18")).is_empty() && event_lists(&f, "", None).is_empty());
        assert_eq!(event_lists(&f, "@dms:mine", Some("0.7.0-alpha.20")), [named("dms:mine"), pending.clone()]);
        // eventsFilter ignored before alpha.20, as in 0.7.0
        assert!(event_lists(&f, "@dms:mine", Some("0.7.0-alpha.18")).is_empty());
        // a filter of another module keeps its own events; none at all: as before, no contentPending
        let mixed: Vec<String> = ["@other:list", AFTER].iter().map(|s| s.to_string()).collect();
        assert_eq!(event_lists(&mixed, "", Some("0.7.0-alpha.20")), [named("other:list"), own("dms:needsMdDoclingAfterEvents"), pending]);
        assert!(event_lists(&["@other:list".to_string()], "", Some("0.7.0-alpha.20")).is_empty(), "no dms filter: as before");
        use crate::dms_version::Reading;
        assert_eq!(events_line(&f, "", &Reading::Version("0.7.0-alpha.20".into())), "events dms:needsMdDoclingAfterEvents, dms:needsMdDoclingBacklogEvents, dms:contentPendingEvents");
        assert!(events_line(&f, "", &Reading::Version("0.7.0-alpha.18".into())).starts_with("no events (pauses)"));
        assert_eq!(events_line(&f, "", &Reading::Version("0.5.0".into())), "events dms:needsMdDoclingAfter");
        assert_eq!(events_line(&f, "", &Reading::Unanswered("502".into())), "events dms:needsMdDoclingAfter");
        assert_eq!(events_line(&f, "@dms:mine", &Reading::Version("0.5.0".into())), "events dms:needsMdDoclingAfter", "eventsFilter ignored");
    }

    #[test]
    fn alpha_20_waits_on_both_lists() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(OWN_EVENTS, 200, r#"{"events":[],"next":"5"}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 1500);
        assert!(src.next().is_none());
        assert!(!src.stop.load(Ordering::Relaxed));
        let log = m.log();
        let order: Vec<&str> = log
            .iter()
            .filter(|l| l.starts_with("POST /v1/locks") || l.contains("/events"))
            .map(|l| if l.contains("contentPendingEvents") { "pending" } else if l.contains("/events") { "own" } else { "lock" })
            .collect();
        // the heads of both, then the work list (no gap), then both from their cursors
        assert_eq!(order[..6], ["lock", "own", "pending", "lock", "own", "pending"]);
        assert!(log.iter().any(|l| l.contains("needsMdDoclingAfterEvents/events") && l.contains("after=5")));
        assert!(log.iter().any(|l| l.contains("contentPendingEvents/events") && l.contains("after=8")));
        assert!(!log.iter().any(|l| l.contains("needsMdDoclingAfter/events")), "the work list's events are not asked");
        // at most one round a second: no hot loop on a server that answers at once
        assert!(asked(&m, OWN_EVENTS) <= 4, "{}", asked(&m, OWN_EVENTS));
    }

    #[test]
    fn an_enter_on_the_own_list_wakes() {
        let m = crate::job::test_mock();
        m.answer(OWN_EVENTS, 200, r#"{"events":[{"seq":6,"id":"r1","kind":"leave"},{"seq":7,"id":"r2","kind":"enter"}],"next":"7"}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 5000);
        let mut w = following(&src);
        assert_eq!(src.wait_lists(&mut w, 1), Woken::Work);
        assert_eq!(w.streams[0].next.as_deref(), Some("7"));
        assert_eq!(asked(&m, PENDING_EVENTS), 0, "woken before the other list");
    }

    #[test]
    fn a_leave_on_the_own_list_alone_does_not_wake() {
        let m = crate::job::test_mock();
        m.answer(OWN_EVENTS, 200, r#"{"events":[{"seq":6,"id":"r1","kind":"leave"}],"next":"6"}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 5000);
        let mut w = following(&src);
        let t0 = Instant::now();
        assert_eq!(src.wait_lists(&mut w, 1), Woken::Quiet);
        assert!(t0.elapsed() >= Duration::from_millis(900), "waited out the longest wait");
        assert_eq!((w.streams[0].next.as_deref(), w.streams[1].next.as_deref()), (Some("6"), Some("8")));
        assert!(asked(&m, OWN_EVENTS) >= 1 && asked(&m, PENDING_EVENTS) >= 1);
    }

    #[test]
    fn any_event_of_content_pending_wakes() {
        for kind in ["enter", "leave"] {
            let m = crate::job::test_mock();
            m.answer(OWN_EVENTS, 200, r#"{"events":[],"next":"6"}"#, false);
            m.answer(PENDING_EVENTS, 200, &json!({"events": [{"seq": 9, "id": "d1", "kind": kind}], "next": "9"}).to_string(), false);
            let src = source_dms(&m, "0.7.0-alpha.20", 5000);
            let mut w = following(&src);
            assert_eq!(src.wait_lists(&mut w, 1), Woken::Work, "{kind}");
            assert_eq!(w.streams[1].next.as_deref(), Some("9"));
        }
    }

    #[test]
    fn not_bindable_falls_back_to_pauses_without_stopping() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(OWN_EVENTS, 400, r#"{"error_id":"filter.not_bindable","params":{"reason":"path"}}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 5000);
        let mut w = following(&src);
        let (r, said) = capture(|| src.wait_lists(&mut w, 1));
        assert_eq!(r, Woken::Quiet);
        assert_eq!(w.streams.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(), [CONTENT_PENDING_EVENTS], "the list is dropped, the other followed");
        assert_eq!(said.iter().filter(|l| l.contains("filter.not_bindable")).count(), 1, "{said:?}");
        assert_eq!(asked(&m, OWN_EVENTS), 1, "not asked again");
        // both not bindable: the work list in pauses, never a stop
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(OWN_EVENTS, 400, r#"{"error_id":"filter.not_bindable","params":{"reason":"path"}}"#, false);
        m.answer(PENDING_EVENTS, 400, r#"{"error_id":"filter.not_bindable","params":{"reason":"path"}}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 2500);
        let (r, said) = capture(|| src.next());
        assert!(r.is_none() && !src.stop.load(Ordering::Relaxed));
        assert_eq!(said.iter().filter(|l| l.contains("filter.not_bindable")).count(), 2, "one line per list: {said:?}");
        assert_eq!((asked(&m, OWN_EVENTS), asked(&m, PENDING_EVENTS)), (1, 1));
        assert!(m.bodies(LOCKS).len() > 2, "the work list is asked in pauses");
    }

    const NAMED_EVENTS: &str = "GET /v1/filters/dms:mine/events";

    #[test]
    fn filter_unknown_on_a_derived_list_drops_it_without_a_stop() {
        let m = crate::job::test_mock();
        m.answer(OWN_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 5000);
        let mut w = following(&src);
        let (r, said) = capture(|| src.wait_lists(&mut w, 1));
        assert_eq!(r, Woken::Quiet);
        assert!(w.dropped.contains("dms:needsMdDoclingAfterEvents") && !src.stop.load(Ordering::Relaxed));
        assert_eq!(said.iter().filter(|l| l.contains("filter.unknown")).count(), 1, "{said:?}");
        // both unknown: the work list in pauses, no stop (no exit)
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(OWN_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#, false);
        m.answer(PENDING_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 2500);
        let (r, _) = capture(|| src.next());
        assert!(r.is_none() && !src.stop.load(Ordering::Relaxed));
        assert_eq!((asked(&m, OWN_EVENTS), asked(&m, PENDING_EVENTS)), (1, 1));
        assert!(m.bodies(LOCKS).len() > 2, "the work list is asked in pauses");
    }

    #[test]
    fn a_change_of_the_dms_version_asks_dropped_lists_again() {
        let mut w = Waits::default();
        w.seen(Some("0.7.0-alpha.20"));
        w.dropped.insert("dms:needsMdDoclingAfterEvents".into());
        w.seen(Some("0.7.0-alpha.20"));
        assert_eq!(w.dropped.len(), 1, "same version: stays dropped");
        w.seen(Some("0.7.0-alpha.18"));
        assert!(w.dropped.is_empty(), "a rollback clears it");
        w.dropped.insert(CONTENT_PENDING_EVENTS.into());
        w.seen(Some("0.7.0-alpha.21"));
        assert!(w.dropped.is_empty(), "an upgrade clears it");
        // through the source: dropped, then dms changes and the list is followed again
        let m = crate::job::test_mock();
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms", "version": "0.7.0-alpha.21"}]"#, false);
        let src = CoreSource::with_timing(client(&m), &[AFTER.into()], "docling", 600, 1, work_dir("ev"), Instant::now() + Duration::from_secs(5), Arc::new(AtomicBool::new(false)), quick()).unwrap();
        src.use_dms(Arc::new(crate::dms_version::Watch::new(crate::dms_version::Reading::Version("0.7.0-alpha.20".into())).every(Duration::ZERO)));
        let mut w = Waits { dms: Some("0.7.0-alpha.20".into()), ..Default::default() };
        w.dropped.insert("dms:needsMdDoclingAfterEvents".into());
        let (dms, lists) = src.event_lists();
        w.seen(dms.as_deref());
        CoreSource::follow(&mut w, lists);
        assert_eq!(w.streams.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(), ["dms:needsMdDoclingAfterEvents", CONTENT_PENDING_EVENTS]);
    }

    #[test]
    fn events_filter_is_ignored_on_alpha_18() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/filters/dms:needsMdDoclingAfter/events", 200, r#"{"events":[],"next":"5"}"#, false);
        m.answer(NAMED_EVENTS, 200, r#"{"events":[],"next":"5"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.18", 2500);
        src.use_events_filter("@dms:mine");
        assert!(src.next().is_none());
        assert!(asked(&m, "GET /v1/filters/dms:needsMdDoclingAfter/events") > 0);
        assert_eq!(asked(&m, NAMED_EVENTS), 0);
    }

    #[test]
    fn a_non_dms_first_filter_keeps_its_events() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/filters/other:list/events", 200, r#"{"events":[],"next":"4"}"#, false);
        m.answer(OWN_EVENTS, 200, r#"{"events":[],"next":"5"}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = CoreSource::with_timing(client(&m), &["@other:list".into(), AFTER.into()], "docling", 600, 1, work_dir("ev"), Instant::now() + Duration::from_millis(2500), Arc::new(AtomicBool::new(false)), quick()).unwrap();
        src.use_dms(Arc::new(crate::dms_version::Watch::new(crate::dms_version::Reading::Version("0.7.0-alpha.20".into()))));
        assert!(src.next().is_none());
        assert!(asked(&m, "GET /v1/filters/other:list/events") > 0 && asked(&m, OWN_EVENTS) > 0 && asked(&m, PENDING_EVENTS) > 0);
    }

    #[test]
    fn filter_unknown_on_the_events_filter_three_times_in_a_row_stops() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(NAMED_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 5000);
        src.use_events_filter("@dms:mine");
        let (r, said) = crate::job::tests::said(|| src.next());
        assert!(r.is_none());
        assert!(src.stop.load(Ordering::Relaxed), "stops: exit code 3");
        assert_eq!(asked(&m, NAMED_EVENTS), crate::job::FILTER_UNKNOWN_IN_A_ROW as usize);
        assert!(said.iter().any(|l| l.contains("dms:mine") && l.contains("3 times in a row")), "{said:?}");
        // an answered wait between starts the count again
        let m = crate::job::test_mock();
        m.queue(NAMED_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#);
        m.queue(NAMED_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#);
        m.queue(NAMED_EVENTS, 200, r#"{"events":[],"next":"6"}"#);
        m.queue(NAMED_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#);
        m.queue(NAMED_EVENTS, 404, r#"{"error_id":"filter.unknown"}"#);
        m.answer(NAMED_EVENTS, 200, r#"{"events":[],"next":"6"}"#, false);
        m.answer(PENDING_EVENTS, 200, r#"{"events":[],"next":"8"}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.20", 5000);
        src.use_events_filter("@dms:mine");
        let mut w = following(&src);
        let _ = capture(|| {
            for _ in 0..4 {
                src.wait_lists(&mut w, 1);
            }
        });
        assert!(!src.stop.load(Ordering::Relaxed));
    }

    #[test]
    fn with_alpha_18_the_first_filter_s_events_as_before() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/filters/dms:needsMdDoclingAfter/events", 400, r#"{"error_id":"filter.not_bindable","params":{"reason":"path"}}"#, false);
        let src = source_dms(&m, "0.7.0-alpha.18", 2500);
        let (r, said) = capture(|| src.next());
        assert!(r.is_none() && !src.stop.load(Ordering::Relaxed));
        let log = m.log();
        assert!(log.iter().any(|l| l.contains("needsMdDoclingAfter/events")));
        assert!(!log.iter().any(|l| l.contains("Events/events")), "no event lists");
        assert!(said.iter().filter(|l| l.contains("filter.not_bindable")).count() <= 1, "logged once: {said:?}");
        assert!(m.bodies(LOCKS).len() > 1, "the work list in pauses");
    }

    #[test]
    fn a_line_when_the_drone_changes_filters() {
        let l = Ladder::new(&[AFTER.into(), BACKLOG.into()], Timing::default());
        let (_, said) = capture(|| {
            for _ in 0..10 {
                l.took_from(1);
                l.took_from(0);
            }
        });
        assert_eq!(said, [format!("core: the earlier filters are empty; working on {BACKLOG}"), format!("core: back to {AFTER}")]);
    }

    #[test]
    fn a_stage_dms_refuses_ends_the_drone() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer(RENDER, 422, r#"{"error_id":"dms.bad_stage"}"#, false);
        pdf_job(&m, "r1", "d1");
        grant(&m, "r1");
        let src = source(&m, &[FIRST], "ocrmypdf", 1);
        let item = src.next().unwrap();
        let locks = m.bodies(LOCKS).len();
        let (_, said) = capture(|| sink_for(&m, &src).write(&rec_of(&item, "ocrmypdf"), &rendition(RenditionOutcome::Poor, "")).unwrap());
        assert_eq!(m.bodies(RENDER).len(), 1);
        assert!(BAD_SETUP.load(Ordering::Relaxed) && src.stop.load(Ordering::Relaxed));
        assert_eq!(freed(&m, "lck_r1"), 1);
        assert_eq!(said.len(), 1);
        assert!(said[0].contains("ocrmypdf") && said[0].contains("ocr"), "{said:?}");
        assert!(src.next().is_none());
        assert_eq!(m.bodies(LOCKS).len(), locks, "no lock request after it");
        BAD_SETUP.store(false, Ordering::Relaxed);
    }

    #[test]
    fn a_lost_run_rests() {
        // the account's limits refuse the upload: no op, rest, and no new work a while
        for id in ["ticket.too_many", "upload.staging_full"] {
            let m = crate::job::test_mock();
            m.answer("POST /upload/t1", 409, &format!(r#"{{"error_id":"{id}"}}"#), false);
            let s = sink(&m);
            s.write(&record("r1", "l1"), &with_image()).unwrap();
            assert!(m.bodies(RENDER).is_empty());
            assert_eq!(freed(&m, "l1"), 1);
            assert!(s.ladder.cooling().lock().unwrap().contains_key("r1"));
            assert!(s.ladder.held_for() > Duration::from_secs(50), "{id}");
            assert_eq!(s.ladder.lanes[0].st.lock().unwrap().failed, 0);
        }
        // the upload went, the render is not reachable: rest, no hold, the ticket's line
        let m = crate::job::test_mock();
        m.answer(RENDER, 503, "", false);
        let s = sink(&m);
        let (_, lines) = i3cm_tickets::capture(|| s.write(&record("r1", "l1"), &with_image()).unwrap());
        assert!(s.ladder.cooling().lock().unwrap().contains_key("r1"));
        assert!(s.ladder.held_for().is_zero());
        assert_eq!(lines, ["core: ticket forgotten: dms:render unreachable; 10 bytes"]);
        no_secrets(&lines);
    }

    #[test]
    fn lock_held_rests_without_failed() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 409, r#"{"error_id":"lock.held"}"#, false);
        let s = sink(&m);
        let (_, lines) = i3cm_tickets::capture(|| s.write(&record("r1", "l1"), &with_image()).unwrap());
        assert_eq!(m.bodies(RENDER).len(), 1);
        assert_eq!(freed(&m, "l1"), 1);
        assert!(s.ladder.cooling().lock().unwrap().contains_key("r1") && s.ladder.skip(0).len() == 0);
        assert_eq!(lines, ["core: ticket forgotten: lock.held; 10 bytes"]);
        // 50 resting records in the first filter three times: no halt
        let m = crate::job::test_mock();
        nothing(&m);
        let src = source(&m, &[FIRST], "docling", 1);
        let ids: Vec<String> = (0..50).map(|i| format!("h{i}")).collect();
        for id in &ids {
            src.cooling().lock().unwrap().insert(id.clone(), Instant::now());
            src.ladder().origin.lock().unwrap().insert(id.clone(), 0);
        }
        for _ in 0..3 {
            grants(&m, &ids);
            src.take_more().unwrap();
        }
        assert!(!src.stop.load(Ordering::Relaxed));
    }

    #[test]
    fn a_protected_room_rests_the_record_without_a_refusal_or_a_stop() {
        for status in [400, 403] {
            let m = crate::job::test_mock();
            nothing(&m);
            m.answer(RENDER, status, r#"{"error_id":"room.protected","description":"the room is protected"}"#, false);
            pdf_job(&m, "r1", "d1");
            grant(&m, "r1");
            let src = source(&m, &[FIRST], "docling", 1);
            let item = src.next().unwrap();
            let ((_, _), said) = capture(|| i3cm_tickets::capture(|| sink_for(&m, &src).write(&rec_of(&item, "docling"), &with_image()).unwrap()));
            assert_eq!(m.bodies(RENDER).len(), 1, "{status}");
            assert_eq!(src.ladder().skip(0).reason("r1"), Some(Reason::Protected), "{status}");
            assert_eq!(freed(&m, "lck_r1"), 1, "{status}");
            assert_eq!(src.ladder().lanes[0].st.lock().unwrap().failed, 0, "{status}: no refusal counted");
            assert!(!src.stop.load(Ordering::Relaxed), "{status}");
            no_secrets(&said);
        }
    }

    #[test]
    fn earlier_images_that_cannot_be_replaced_list_the_record() {
        for (status, id, reason, n) in [(409, "dms.bad_binding", Reason::BindingTwice, 1), (422, "dms.too_many_images", Reason::TooManyImages, 2)] {
            let m = crate::job::test_mock();
            nothing(&m);
            m.answer(RENDER, status, &format!(r#"{{"error_id":"{id}","params":{{"id":"i7"}}}}"#), false);
            pdf_job(&m, "r1", "d1");
            grant(&m, "r1");
            let src = source(&m, &[FIRST], "docling", 1);
            let item = src.next().unwrap();
            let mut r = with_image();
            if n == 2 {
                r.md.push_str("![q](in_artifacts/image_1.png)\n");
                r.image_data.push(("in_artifacts/image_1.png".into(), b"\x89PNG\r\n\x1a\nyy".to_vec()));
            }
            let ((_, lines), said) = capture(|| i3cm_tickets::capture(|| sink_for(&m, &src).write(&rec_of(&item, "docling"), &r).unwrap()));
            assert_eq!(m.bodies(RENDER).len(), 1, "{id}");
            assert_eq!(lines.len(), n, "{lines:?}");
            assert!(said.iter().any(|l| l.contains("r1") && l.contains("d1") && l.contains("i7")), "{said:?}");
            assert_eq!(src.ladder().skip(0).reason("r1"), Some(reason));
            assert_eq!(freed(&m, "lck_r1"), 1);
            assert!(src.cooling().lock().unwrap().is_empty());
            assert_eq!(src.ladder().lanes[0].st.lock().unwrap().failed, 0);
            // the next time only the release, no run
            grant(&m, "r1");
            let r = src.take_more().unwrap();
            assert_eq!((r.taken, r.passed), (0, 1));
            no_secrets(&said);
        }
    }

    #[test]
    fn md_present_at_the_pass_after_settles() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 409, r#"{"error_id":"dms.md_present"}"#, false);
        let s = sink(&m);
        let (_, lines) = i3cm_tickets::capture(|| s.write(&record_of("r1", "l1", "docling", true, "/nonexistent/x.pdf"), &with_image()).unwrap());
        assert_eq!(m.bodies(RENDER).len(), 1, "no second call, no second key");
        assert_eq!(freed(&m, "l1"), 1);
        assert!(s.ladder.cooling().lock().unwrap().is_empty() && s.ladder.skip(0).len() == 0);
        assert_eq!(lines, ["core: ticket forgotten: dms.md_present; 10 bytes"]);
        assert!(!bodies(&m).iter().any(|b| b["outcome"] == "failed"));
    }

    #[test]
    fn named_records_are_locked_by_id_and_the_source_ends() {
        let m = crate::job::test_mock();
        pdf_job(&m, "r1", "d1");
        pdf_job(&m, "r2", "d2");
        m.queue(LOCKS, 200, r#"{"lock":"lck_r1","mode":"write","objects":["r1"],"expires":"t"}"#);
        m.queue(LOCKS, 200, r#"{"lock":"lck_r2","mode":"write","objects":["r2"],"expires":"t"}"#);
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let src = source(&m, &[FIRST], "docling", 1);
        src.ladder().skip(0).add("r2", Reason::KeyTaken);
        src.only_objects(vec!["r1".into(), "r2".into()]);
        let s = sink_for(&m, &src);
        let t0 = Instant::now();
        while let Some(item) = src.next() {
            s.write(&rec_of(&item, "docling"), &rendition(RenditionOutcome::Poor, "x")).unwrap();
        }
        assert!(t0.elapsed() < Duration::from_secs(4), "no waiting for events");
        let locks: Vec<Value> = m.bodies(LOCKS).iter().map(|b| serde_json::from_slice(b).unwrap()).collect();
        assert_eq!(locks.iter().map(|b| b["objects"][0].as_str().unwrap()).collect::<Vec<_>>(), ["r1", "r2"]);
        assert!(locks.iter().all(|b| b.get("filter").is_none()));
        let ids: Vec<String> = bodies(&m).iter().map(|b| b["id"].as_str().unwrap().to_string()).collect();
        assert_eq!(ids, ["d1", "d2"], "a listed record is worked on all the same");
    }

    #[test]
    fn content_decides_without_a_media_type() {
        let d = std::env::temp_dir().join(format!("sniff-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        for (bytes, want) in [(&b"%PDF-1.7\n"[..], Some("pdf")), (b"\x89PNG\r\n\x1a\nxxxx", Some("png")), (b"\xff\xd8\xff\xe0", Some("jpg")),
                              (b"GIF89a..", Some("gif")), (b"II*\0....", Some("tif")), (b"RIFF\0\0\0\0WEBPVP8 ", Some("webp")),
                              (b"quotes %PDF-1.4 later", None), (b"Reporting-MTA: dns", None), (b"PK\x03\x04", None), (b"", None)] {
            let f = d.join("x.bin");
            std::fs::write(&f, bytes).unwrap();
            assert_eq!(sniff_ext(&f), want, "{:?}", String::from_utf8_lossy(bytes));
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn unassigned_image_tickets_are_not_sent_back() {
        // forgotten with a line when surely not taken; nothing said while it may run
        for (st, id, lines) in [(200, "", 0), (409, "dms.render_mail", 1), (422, "dms.poor_not_final", 1), (409, "idempotency.in_progress", 0)] {
            let m = crate::job::test_mock();
            m.answer(RENDER, st, &format!(r#"{{"error_id":"{id}","id":"o1","tries":1}}"#), false);
            let (_, said) = i3cm_tickets::capture(|| sink(&m).write(&record("o1", "l1"), &with_image()).unwrap());
            assert!(!m.log().iter().any(|l| l.contains("/v1/uploads")), "{id}: no way back for a ticket");
            assert_eq!(said.len(), lines, "{id}: {said:?}");
            assert!(said.iter().all(|l| l == "core: ticket forgotten: dms:render refused; 10 bytes"), "{said:?}");
            if st != 200 {
                assert_eq!(freed(&m, "l1"), 1, "{id}: lock freed");
            }
        }
    }

    #[test]
    fn each_try_uploads_its_images_anew() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 409, r#"{"error_id":"dms.md_present"}"#, false);
        let s = sink(&m);
        s.write(&record("o1", "l1"), &with_image()).unwrap();
        s.write(&record("o1", "l1"), &with_image()).unwrap();
        let ups: Vec<String> = m.log().into_iter().filter(|l| l.starts_with("POST /upload/t1?single=1")).collect();
        assert_eq!(ups.len(), 2);
        assert!(ups.iter().all(|l| l.contains("idem= ") && l.contains("filename=img-001.png")), "{ups:?}");
    }

    #[test]
    fn a_refusal_without_a_way_of_its_own_rests_and_lists_at_three() {
        for id in ["dms.stage_mismatch", "lock.expired", "dms.render_ok_without_texts"] {
            let m = crate::job::test_mock();
            m.answer(RENDER, 409, &format!(r#"{{"error_id":"{id}"}}"#), false);
            let s = sink(&m);
            for i in 0..3 {
                let (_, said) = capture(|| s.write(&record("r1", "l1"), &rendition(RenditionOutcome::Ok, "text")).unwrap());
                assert!(s.ladder.cooling().lock().unwrap().contains_key("r1"), "{id}: rests");
                assert!(said.iter().any(|l| l.contains("r1") && l.contains(id)), "{said:?}");
                assert_eq!(s.ladder.skip(0).reason("r1").is_some(), i == 2, "{id}: listed at the third");
                s.ladder.cooling().lock().unwrap().clear();
            }
            assert_eq!(freed(&m, "l1"), 3);
            assert_eq!(s.ladder.skip(0).reason("r1"), Some(Reason::Refused));
        }
        // another end between starts the count again
        let m = crate::job::test_mock();
        m.answer(RENDER, 409, r#"{"error_id":"dms.stage_mismatch"}"#, false);
        let s = sink(&m);
        for _ in 0..2 {
            s.write(&record("r1", "l1"), &rendition(RenditionOutcome::Ok, "text")).unwrap();
        }
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        s.write(&record("r1", "l1"), &rendition(RenditionOutcome::Ok, "text")).unwrap();
        m.answer(RENDER, 409, r#"{"error_id":"dms.stage_mismatch"}"#, false);
        s.write(&record("r1", "l1"), &rendition(RenditionOutcome::Ok, "text")).unwrap();
        assert!(s.ladder.skip(0).reason("r1").is_none());
    }

    #[test]
    fn a_too_large_content_on_its_side_way() {
        let big = |m: &Mock| {
            nothing(m);
            pdf_job(m, "r9", "d9");
            m.answer("GET /v1/objects/d9", 200, &json!({"id": "d9", "content": {"sha256": SHA, "mediaType": "application/pdf", "size": 99999999999u64, "filename": "x.pdf"}}).to_string(), false);
            grant(m, "r9");
        };
        // refused: the record rests, freed
        let m = crate::job::test_mock();
        big(&m);
        m.answer(RENDER, 409, r#"{"error_id":"dms.stage_mismatch"}"#, false);
        let src = source(&m, &[FIRST], "docling", 1);
        src.take_more().unwrap();
        assert!(src.cooling().lock().unwrap().contains_key("r9"));
        assert_eq!(freed(&m, "lck_r9"), 1);
        // dms.bad_stage: as on the main way
        let m = crate::job::test_mock();
        big(&m);
        m.answer(RENDER, 422, r#"{"error_id":"dms.bad_stage"}"#, false);
        let src = source(&m, &[FIRST], "ocrmypdf", 1);
        src.take_more().unwrap();
        assert!(BAD_SETUP.load(Ordering::Relaxed) && src.stop.load(Ordering::Relaxed));
        BAD_SETUP.store(false, Ordering::Relaxed);
        // taken: counts as an outcome, the failed streak of a later filter starts again
        let m = crate::job::test_mock();
        nothing(&m);
        m.queue(LOCKS, 200, r#"{"objects":[]}"#);
        pdf_job(&m, "r9", "d9");
        m.answer("GET /v1/objects/d9", 200, &json!({"id": "d9", "content": {"sha256": SHA, "mediaType": "application/pdf", "size": 99999999999u64, "filename": "x.pdf"}}).to_string(), false);
        grant(&m, "r9");
        m.answer(RENDER, 200, r#"{"id":"d9","tries":1}"#, false);
        let src = source(&m, &[AFTER, BACKLOG], "docling", 1);
        src.ladder().lanes[1].st.lock().unwrap().failed = 9;
        src.take_more().unwrap();
        assert_eq!(src.ladder().lanes[1].st.lock().unwrap().failed, 0);
    }

    #[test]
    fn a_record_without_a_version_rests() {
        let m = crate::job::test_mock();
        nothing(&m);
        m.answer("GET /v1/objects/r1", 200, r#"{"id":"r1","parts":[{"type":"dms:RenderRecord","attributes":{"documentId":"d1","hasMd":false}}]}"#, false);
        grant(&m, "r1");
        let src = source(&m, &[FIRST], "docling", 1);
        let r = src.take_more().unwrap();
        assert_eq!(r.taken, 0);
        assert_eq!(freed(&m, "lck_r1"), 1);
        assert!(src.cooling().lock().unwrap().contains_key("r1"));
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/objects/d1")), "the document not read");
        assert!(m.bodies(RENDER).is_empty());
    }

    #[test]
    fn poor_with_text_goes_without_images() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 200, r#"{"id":"d","tries":1}"#, false);
        let mut r = with_image_as(RenditionOutcome::Poor);
        r.md = "weak text ![p](in_artifacts/image_0.png)".into();
        sink(&m).write(&record_of("r1", "l", "docling", false, "/nonexistent/x.docx"), &r).unwrap();
        let b = &bodies(&m)[0];
        assert_eq!(b["outcome"], "poor");
        assert!(b.get("images").is_none() && !b["md"].as_str().unwrap().contains("!["), "{b}");
        assert!(b["md"].as_str().unwrap().contains("weak text"));
        assert_eq!(uploads(&m), 0);
    }

    #[test]
    fn a_record_of_the_old_ocr_stage_from_the_pass_after() {
        for (outcome, md) in [(RenditionOutcome::Poor, false), (RenditionOutcome::Ok, true)] {
            let m = crate::job::test_mock();
            nothing(&m);
            pdf_job(&m, "r1", "d1");
            m.answer("GET /v1/objects/r1", 200, &json!({"id": "r1", "_version": 2, "parts": [{"type": "dms:RenderRecord", "attributes": {"documentId": "d1", "hasMd": true, "mdStage": "ocr"}}]}).to_string(), false);
            m.answer(RENDER, 200, r#"{"id":"d1","tries":1}"#, false);
            grant(&m, "r1");
            let src = source(&m, &[AFTER], "docling", 1);
            let item = src.next().unwrap();
            assert_eq!(item.tags["hasMd"], true);
            sink_for(&m, &src).write(&rec_of(&item, "docling"), &rendition(outcome, "docling text")).unwrap();
            let b = &bodies(&m)[0];
            assert_eq!((b["stage"].as_str(), b.get("md").is_some()), (Some("docling"), md), "{b}");
        }
    }

    #[test]
    fn a_given_up_item_and_the_end_free_their_locks() {
        let m = crate::job::test_mock();
        nothing(&m);
        pdf_job(&m, "r1", "d1");
        pdf_job(&m, "r2", "d2");
        grant(&m, "r1");
        grant(&m, "r2");
        let src = source(&m, &[FIRST], "docling", 2);
        let a = src.next().unwrap();
        src.give_up(a);
        assert_eq!(freed(&m, "lck_r1"), 1);
        assert!(src.cooling().lock().unwrap().contains_key("r1"));
        // the other is still held (buffered or taken); the end lets it go
        src.finish();
        assert_eq!(freed(&m, "lck_r2"), 1);
        assert!(src.held().lock().unwrap().is_empty());
    }

    #[test]
    fn the_note_is_redacted() {
        let mut r = rendition(RenditionOutcome::Failed, "");
        r.note = "upload of tk_0123456789abcdef0123456789abcdef failed".into();
        let b = render_body("o1", "docling", &r, None, Metrics::Note);
        assert!(!b["note"].as_str().unwrap().contains("tk_0123456789abcdef"), "{b}");
    }

    #[test]
    fn a_token_refused_stops_the_drone() {
        let m = crate::job::test_mock();
        m.answer(RENDER, 401, r#"{"error_id":"auth.invalid_token"}"#, false);
        let s = sink(&m);
        assert!(s.write(&record("o3", "lck_3"), &rendition(RenditionOutcome::Poor, "")).is_err());
        assert!(s.stop.load(Ordering::Relaxed));
    }
}
