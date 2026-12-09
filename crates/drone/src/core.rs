//! The drone against the i3cm core and the module dms.
//!
//! * [`CoreSource`] takes objects of a dms filter by lock (`POST /v1/locks
//!   {"filter"}`), each with its own lock, downloads the content into a work
//!   directory and keeps the locks alive while the workers run. With nothing
//!   to do it long-polls the filter's events.
//! * [`CoreSink`] hands the result to `dms:render` with the lock and
//!   `I3cm-Lock-Release: true`; images are uploaded first and renamed
//!   (`images/<name>/<name>`). Infrastructure trouble frees the lock and
//!   writes nothing, so the try never counts.
//! * A frozen object gets its texts without images (unless `--work-on-frozen`
//!   says the module makes objects of their own for them); objects on the
//!   [`SkipList`] are passed over.

use crate::images;
use crate::skip::{Reason, SkipList, TICKETS};
use crate::queue::{Item, Record, Sink, Source};
use crate::worker::{Rendition, RenditionOutcome};
use crate::job::Up;
use i3cm_core_client::{idempotency_key, Error};
use i3cm_token::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Locks held: object id → lock id.
pub type Held = Arc<Mutex<HashMap<String, String>>>;

/// Objects this drone has just reported `failed`, with the time: the filter
/// offers them again at once, and a quick retry of the same failure helps
/// nobody. They are left alone for [`FAILED_PAUSE`].
pub type Cooling = Arc<Mutex<HashMap<String, Instant>>>;

/// How long an object reported `failed` is left alone.
pub const FAILED_PAUSE: Duration = Duration::from_secs(600);


/// Where the verdict's numbers go until dms has fields for them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Metrics {
    /// `pages`, `chars`, `tables` as fields of `dms:render` (dms 0.2.b).
    Fields,
    /// `pages=…; chars=…; tables=…` in the note (until then).
    Note,
}

pub struct CoreSource {
    client: Arc<Client>,
    filter: String,
    ttl: u32,
    batch: u32,
    work: PathBuf,
    until: Instant,
    stop: Arc<AtomicBool>,
    buf: Mutex<VecDeque<Item>>,
    fetching: Mutex<Option<String>>,
    held: Held,
    cooling: Cooling,
    pause: Duration,
    /// Larger contents are not downloaded; dms gets `skipped`.
    pub max_bytes: u64,
    /// Stage and tool for that `skipped` (the worker is not involved).
    stage: String,
    tool: String,
    /// Named objects instead of the filter (`--objects`): taken one by one,
    /// then the source ends.
    objects: Mutex<Option<VecDeque<String>>>,
    skip: std::sync::OnceLock<(Arc<SkipList>, bool)>,
}

/// Default limit for one content: the runner's scratch space is a tmpfs.
pub const MAX_BYTES: u64 = 2 << 30;

impl CoreSource {
    #[allow(clippy::too_many_arguments)]
    pub fn new(client: Arc<Client>, filter: &str, worker: &str, ttl: u32, batch: u32, work: PathBuf, until: Instant, stop: Arc<AtomicBool>) -> std::io::Result<Arc<Self>> {
        std::fs::create_dir_all(&work)?;
        let s = Arc::new(CoreSource {
            client,
            filter: filter.to_string(),
            ttl: ttl.clamp(10, 3600),
            batch: batch.max(1),
            work,
            until,
            stop,
            buf: Mutex::new(VecDeque::new()),
            fetching: Mutex::new(None),
            held: Arc::new(Mutex::new(HashMap::new())),
            cooling: Arc::new(Mutex::new(HashMap::new())),
            pause: FAILED_PAUSE,
            max_bytes: MAX_BYTES,
            stage: stage_of(worker).to_string(),
            tool: worker.to_string(),
            objects: Mutex::new(None),
            skip: std::sync::OnceLock::new(),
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

    /// The skip list, and whether frozen objects get images as any other
    /// (`--work-on-frozen`). Without it: an empty list in memory, no images
    /// for frozen objects.
    pub fn use_skip(&self, skip: Arc<SkipList>, work_on_frozen: bool) {
        let _ = self.skip.set((skip, work_on_frozen));
    }

    fn skip(&self) -> &(Arc<SkipList>, bool) {
        self.skip.get_or_init(|| (Arc::new(SkipList::in_memory()), false))
    }

    /// The objects left alone after `failed`; the sink adds to it.
    pub fn cooling(&self) -> Cooling {
        self.cooling.clone()
    }

    /// Objects still within their pause; older entries are dropped.
    fn cooling_now(&self) -> std::collections::HashSet<String> {
        let mut c = self.cooling.lock().unwrap();
        c.retain(|_, at| at.elapsed() < self.pause);
        c.keys().cloned().collect()
    }

    fn refresh_all(&self) {
        let locks: Vec<(String, String)> = self.held.lock().unwrap().iter().map(|(o, l)| (o.clone(), l.clone())).collect();
        for (obj, lock) in locks {
            match self.client.refresh_lock(&lock, self.ttl) {
                Ok(()) => {}
                Err(Error::Infra(m)) => eprintln!("core: refresh {lock} for {obj}: {m} (will retry)", m = i3cm_tickets::redact(&m)),
                Err(e) => {
                    // Expired or broken: the object is no longer ours.
                    eprintln!("core: lock {lock} for {obj} lost: {e}", e = i3cm_tickets::redact(&e.to_string()));
                    self.held.lock().unwrap().remove(&obj);
                }
            }
        }
    }

    /// Downloads one granted object into the work directory. `Ok(None)`: too
    /// large, already answered with `skipped`.
    fn prepare(&self, object: &str, lock: &str) -> Result<Option<Item>, Error> {
        let o = self.client.get(&format!("/v1/objects/{object}"))?.body;
        let c = o.get("content").cloned().unwrap_or(Value::Null);
        let s = |k: &str| c.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();
        let (sha, mt, filename) = (s("sha256"), s("mediaType"), s("filename"));
        // The object's state when we took it: part of the render key, so each
        // new try gets a new key and a repeat of the same try the same one.
        let version = o.get("_version").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default();
        let size = c.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
        if size > self.max_bytes {
            let body = json!({"id": object, "stage": self.stage, "outcome": "skipped", "tool": self.tool,
                              "note": format!("content of {size} bytes exceeds the drone's limit of {}", self.max_bytes)});
            let key = idempotency_key(&["i3cm-drone", object, &sha, &self.stage, &version, "skipped-size"]);
            self.held.lock().unwrap().remove(object);
            match self.client.module_op("dms", "render", &body, &key, Some((lock, true))) {
                Ok(_) => {
                    success(object);
                    eprintln!("core: {object}: {size} bytes, skipped");
                }
                Err(e) => {
                    eprintln!("core: {object}: skipped not recorded ({e})", e = i3cm_tickets::redact(&e.to_string()));
                    let _ = self.client.release_lock(lock);
                    if i3cm_core_client::stops_all(&e) {
                        return Err(e);
                    }
                    if i3cm_core_client::is_denied(&e) {
                        denied_one(object, &self.stop, false);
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
        let path = self.work.join(format!("{object}.{ext}"));
        let mut f = std::fs::File::create(&path).map_err(|e| Error::Infra(format!("work file: {e}")))?;
        self.client.download(object, &mut f)?;
        drop(f);
        // Without a usable media type the content decides: a PDF
        // or an image named .bin still goes to its rung.
        let path = if mt_norm == "application/octet-stream" || !KNOWN_EXTS.contains(&ext) {
            match sniff_ext(&path) {
                Some(real) if real != ext => {
                    let to = self.work.join(format!("{object}.{real}"));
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
        let mut tags = serde_json::Map::new();
        tags.insert("lock".into(), json!(lock));
        tags.insert("sha256".into(), json!(sha));
        tags.insert("mediaType".into(), json!(mt));
        tags.insert("filename".into(), json!(filename));
        tags.insert("version".into(), json!(version));
        // Frozen: texts only, no images (the module cannot hang them on it),
        // unless the switch says the module makes objects of their own.
        let frozen = o.get("frozen").and_then(Value::as_bool).unwrap_or(false);
        tags.insert("frozen".into(), json!(frozen));
        tags.insert("noImages".into(), json!(frozen && !self.skip().1));
        Ok(Some(Item { key: object.to_string(), path, tags }))
    }

    /// Works on these objects only, then ends (instead of the filter).
    pub fn only_objects(&self, ids: Vec<String>) {
        *self.objects.lock().unwrap() = Some(ids.into());
    }

    fn objects_mode(&self) -> bool {
        self.objects.lock().unwrap().is_some()
    }

    /// Takes up to `batch` objects. Answers how many were taken and how many
    /// of the granted ones were left alone because they are cooling.
    fn take_more(&self) -> Result<(usize, usize), Error> {
        let named: Option<Vec<String>> = self.objects.lock().unwrap().as_mut().map(|q| (0..self.batch).filter_map(|_| q.pop_front()).collect());
        // Named objects are asked for on purpose: no pause for them.
        let cooling = if named.is_none() { self.cooling_now() } else { Default::default() };
        let by_filter = named.is_none();
        let skip = self.skip().0.clone();
        let granted = match named {
            // Locks on cooling and listed objects are held until the round
            // ends, so the filter hands out the objects behind them; then
            // they are freed.
            None => self.client.lock_by_filter(&self.filter, skip.limit(self.batch, cooling.len() as u32), self.ttl)?,
            Some(ids) => {
                let mut g = Vec::new();
                for id in ids {
                    match self.client.lock_object(&id, self.ttl) {
                        Ok(x) => g.extend(x),
                        Err(e) if i3cm_core_client::stops_all(&e) => return Err(e),
                        Err(e) => eprintln!("core: {id}: not locked ({e}); left out", e = i3cm_tickets::redact(&e.to_string())),
                    }
                }
                g
            }
        };
        let mut n = 0;
        let mut later = Vec::new();
        let mut cooled = 0;
        let mut listed = 0;
        let count = granted.len();
        let mut granted = granted.into_iter();
        while let Some(g) = granted.next() {
            // Named objects are asked for on purpose: the list is not used.
            if by_filter && skip.reason(&g.object).is_some() {
                listed += 1;
                later.push(g.lock);
                continue;
            }
            if cooling.contains(&g.object) || n >= self.batch as usize {
                if cooling.contains(&g.object) {
                    cooled += 1;
                }
                later.push(g.lock);
                continue;
            }
            self.held.lock().unwrap().insert(g.object.clone(), g.lock.clone());
            match self.prepare(&g.object, &g.lock) {
                Ok(Some(item)) => {
                    self.buf.lock().unwrap().push_back(item);
                    n += 1;
                }
                Ok(None) => {}
                Err(e) => {
                    eprintln!("core: {}: cannot fetch ({e}); lock released", g.object, e = i3cm_tickets::redact(&e.to_string()));
                    self.free(&g.object);
                    if i3cm_core_client::stops_all(&e) {
                        self.stop.store(true, Ordering::Relaxed);
                        later.extend(granted.map(|g| g.lock));
                        self.release_all(&later);
                        return Err(e);
                    }
                    if i3cm_core_client::is_denied(&e) {
                        denied_one(&g.object, &self.stop, false);
                    }
                }
            }
        }
        self.release_all(&later);
        if by_filter && skip.after_round("core", count, listed) {
            self.stop.store(true, Ordering::Relaxed);
        }
        Ok((n, cooled + listed))
    }

    fn release_all(&self, locks: &[String]) {
        for l in locks {
            if let Err(e) = self.client.release_lock(l) {
                eprintln!("core: release {l}: {e} (expires by itself)", e = i3cm_tickets::redact(&e.to_string()));
            }
        }
    }

    fn free(&self, object: &str) {
        let Some(lock) = self.held.lock().unwrap().remove(object) else { return };
        if let Err(e) = self.client.release_lock(&lock) {
            eprintln!("core: release {lock} for {object}: {e} (expires by itself)", e = i3cm_tickets::redact(&e.to_string()));
        }
    }
}

impl Source for CoreSource {
    fn next(&self) -> Option<Item> {
        loop {
            if self.stop.load(Ordering::Relaxed) || Instant::now() >= self.until {
                return None;
            }
            if let Some(i) = self.buf.lock().unwrap().pop_front() {
                return Some(i);
            }
            // One thread asks the core at a time; the others wait for its catch.
            let mut last_event = self.fetching.lock().unwrap();
            if !self.buf.lock().unwrap().is_empty() {
                continue;
            }
            match self.take_more() {
                Ok((n, _)) if n > 0 => continue,
                Ok(_) if self.objects_mode() => {
                    if self.objects.lock().unwrap().as_ref().is_some_and(|q| q.is_empty()) {
                        return None;
                    }
                }
                // Only cooling or listed objects left: their own events would
                // wake us at once, so wait a while instead.
                Ok((_, cooled)) if cooled > 0 => {
                    let left = self.until.saturating_duration_since(Instant::now()).min(Duration::from_secs(30));
                    if left.is_zero() {
                        return None;
                    }
                    std::thread::sleep(left);
                }
                Ok(_) => {
                    let left = self.until.saturating_duration_since(Instant::now()).as_secs().min(55) as u32;
                    if left == 0 {
                        return None;
                    }
                    match self.client.wait_events(&self.filter, last_event.as_deref(), left) {
                        Ok(ev) => {
                            if ev.next.is_some() {
                                *last_event = ev.next;
                            }
                            if !ev.events.is_empty() {
                                // Let a burst of events settle; another drone may be quicker.
                                std::thread::sleep(Duration::from_secs(2));
                            } else if last_event.is_none() {
                                // No cursor to go on with: do not spin.
                                std::thread::sleep(Duration::from_secs(left.min(30) as u64));
                            }
                        }
                        // Cursor older than the core keeps events: start at the end
                        // again; the next round reads the filter anyway.
                        Err(e) if e.error_id() == "events.gone" => *last_event = None,
                        Err(Error::Auth { .. }) => {
                            self.stop.store(true, Ordering::Relaxed);
                            return None;
                        }
                        // Events not there (yet): poll again after a pause.
                        Err(_) => std::thread::sleep(Duration::from_secs(left.min(30) as u64)),
                    }
                }
                Err(e @ Error::Auth { .. }) => {
                    eprintln!("core: {e}; stopping", e = i3cm_tickets::redact(&e.to_string()));
                    self.stop.store(true, Ordering::Relaxed);
                    return None;
                }
                Err(e) => {
                    eprintln!("core: lock by filter {}: {e}; retry in 30 s", self.filter, e = i3cm_tickets::redact(&e.to_string()));
                    std::thread::sleep(Duration::from_secs(30));
                }
            }
        }
    }

    fn requeue(&self, item: Item) {
        // Infrastructure failure in the worker: free the object at once.
        self.free(&item.key);
        let _ = std::fs::remove_file(&item.path);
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
    cooling: Option<Cooling>,
    skip: Arc<SkipList>,
    /// Where image files wait for their upload: the drone's work directory
    /// (private to it); the system's temporary directory only in tests.
    work: PathBuf,
}

/// Objects refused for rights since the last success, for the whole drone
/// (source and sink): reaching the limit stops it.
pub static DENIALS: std::sync::LazyLock<i3cm_core_client::Denials> = std::sync::LazyLock::new(Default::default);

/// Refusals of rights on frozen objects since the last success.
static FROZEN_DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Counts a refusal of rights on `object`; stops the drone at the limit.
/// When the refused objects were frozen, the line names the likely cause.
fn denied_one(object: &str, stop: &AtomicBool, frozen: bool) {
    let f = if frozen { FROZEN_DENIED.fetch_add(1, Ordering::Relaxed) + 1 } else { FROZEN_DENIED.load(Ordering::Relaxed) };
    if DENIALS.denied(object) {
        let n = i3cm_core_client::MAX_DENIED_IN_A_ROW;
        let why = if f >= n as usize { "; the objects were frozen: the profile probably lacks derive" } else { "" };
        eprintln!("core: rights refused on {n} objects since the last success{why}; stopping");
        stop.store(true, Ordering::Relaxed);
    }
}

/// A success on `object`: the counts of refusals in a row start again.
fn success(object: &str) {
    DENIALS.ok();
    FROZEN_DENIED.store(0, Ordering::Relaxed);
    TICKETS.ok(object);
}

impl CoreSink {
    pub fn new(client: Arc<Client>, held: Held, metrics: Metrics, stop: Arc<AtomicBool>) -> Self {
        CoreSink { client, held, metrics, stop, cooling: None, skip: Arc::new(SkipList::in_memory()), work: std::env::temp_dir() }
    }

    /// The drone's work directory, for image files before their upload.
    pub fn with_work(mut self, work: PathBuf) -> Self {
        self.work = work;
        self
    }

    /// The source's skip list: the sink adds to it.
    pub fn with_skip(mut self, skip: Arc<SkipList>) -> Self {
        self.skip = skip;
        self
    }

    /// The object's version now, as `GET /v1/objects/{id}` gives it.
    fn version_now(&self, object: &str) -> Result<String, Error> {
        let o = self.client.get(&format!("/v1/objects/{object}"))?.body;
        Ok(o.get("_version").map(|v| v.to_string().trim_matches('"').to_string()).unwrap_or_default())
    }

    /// Objects reported `failed` go into this set (the source's).
    pub fn with_cooling(mut self, cooling: Cooling) -> Self {
        self.cooling = Some(cooling);
        self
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

/// Werkzeugfamilie in `dms:Rendition.mdStage` for a worker.
/// The rung of the ladder a worker stands for, as dms records it; `None`
/// for a worker the frame does not know (the core mode refuses it).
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

/// The body of `dms:render` without images (they need uploads first).
pub fn render_body(object: &str, worker: &str, r: &Rendition, md: Option<&str>, metrics: Metrics) -> Value {
    let mut note = r.note.chars().take(500).collect::<String>();
    let mut b = json!({
        "id": object, "stage": stage_of(worker), "outcome": outcome_str(r.outcome),
        "tool": r.tool, "toolVersion": r.tool_version,
    });
    if let Some(v) = &r.verdict {
        match metrics {
            Metrics::Fields => {
                b["pages"] = json!(v.pages);
                b["chars"] = json!(v.chars);
                b["tables"] = json!(v.tables);
            }
            Metrics::Note => {
                let m = format!("pages={}; chars={}; tables={}", v.pages, v.chars, v.tables);
                note = if note.is_empty() { m } else { format!("{m}; {note}") };
            }
        }
    }
    if !note.is_empty() {
        b["note"] = json!(note);
    }
    if let Some(md) = md {
        b["md"] = json!(md);
        b["mdplain"] = json!(r.mdplain);
    }
    b
}

/// Whether `poor` is the last word for this content: then dms (0.3.1) takes
/// its text, which is better for search than none. On an earlier rung the
/// text would end the ladder, so it is not sent there. `ext` is the work
/// file's extension (after the content check).
pub fn poor_is_final(worker: &str, ext: &str) -> bool {
    match worker {
        "docling" | "convert" | "text" => true,
        "ocrmypdf" => !ext.eq_ignore_ascii_case("pdf"),
        _ => false,
    }
}

impl Sink for CoreSink {
    fn is_done(&self, _key: &str) -> bool {
        false // the filter decides
    }

    fn write(&self, rec: &Record, r: &Rendition) -> std::io::Result<()> {
        let object = rec.key.as_str();
        let ext = std::path::Path::new(&rec.path).extension().and_then(|e| e.to_str()).unwrap_or("").to_string();
        let _ = std::fs::remove_file(&rec.path);
        let lock = self.held.lock().unwrap().remove(object).or_else(|| rec.tags.get("lock").and_then(|l| l.as_str()).map(String::from));
        let sha = rec.tags.get("sha256").and_then(|s| s.as_str()).unwrap_or("");
        let version = rec.tags.get("version").and_then(|s| s.as_str()).unwrap_or("");
        let free = |why: &str| {
            eprintln!("core: {object}: {}; lock released, nothing written", i3cm_tickets::redact(why));
            if let Some(l) = &lock {
                let _ = self.client.release_lock(l);
            }
        };
        // Tickets of the images uploaded for this call: whatever the render
        // surely did not take is forgotten (the core has no way to give a
        // ticket back; it expires).
        let mut uploaded: Vec<Up> = Vec::new();
        let drop_uploads = |why: &str, tickets: &mut Vec<Up>| {
            crate::job::drop_uploads("core", why, tickets.drain(..).map(|u| u.size));
        };
        static CALLS: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        let call = format!("{nanos}-{}", CALLS.fetch_add(1, Ordering::Relaxed));
        let mut body;
        let texts = r.outcome == RenditionOutcome::Ok || (r.outcome == RenditionOutcome::Poor && poor_is_final(&rec.worker, &ext) && !r.md.trim().is_empty() && !r.mdplain.trim().is_empty());
        let frozen = rec.tags.get("frozen").and_then(Value::as_bool).unwrap_or(false);
        let no_images = rec.tags.get("noImages").and_then(Value::as_bool).unwrap_or(false);
        if texts {
            let data: &[(String, Vec<u8>)] = if no_images { &[] } else { &r.image_data };
            let (md, named) = images::rename(&images::strip_unsafe_links(&r.md), data);
            // What does not go along is not named: no dead links in the text.
            let md = images::drop_images(&md, |t| images::is_sent(t) || images::is_remote(t));
            body = render_body(object, &rec.worker, r, Some(&md), self.metrics);
            let mut list = Vec::new();
            for img in named {
                let tmp = self.work.join(format!("img-{object}-{call}-{}", img.name));
                if let Err(e) = std::fs::write(&tmp, &img.bytes) {
                    let _ = std::fs::remove_file(&tmp);
                    free(&format!("image {}: {e}", img.name));
                    drop_uploads("image not written", &mut uploaded);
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
                            denied_one(object, &self.stop, false);
                        }
                        free(&format!("image upload: {e}"));
                        drop_uploads("another image not uploaded", &mut uploaded);
                        return Ok(());
                    }
                }
            }
            if !list.is_empty() {
                body["images"] = Value::Array(list);
            }
        } else {
            body = render_body(object, &rec.worker, r, None, self.metrics);
        }
        // Same try (network break) → same key → replay; a new try starts from a
        // new object version → new key (no 24-h replay of an old answer).
        let parts = ["i3cm-drone", object, sha, stage_of(&rec.worker), version, &r.tool, &r.tool_version];
        let key = idempotency_key(&parts);
        let mut res = self.client.module_op("dms", "render", &body, &key, lock.as_deref().map(|l| (l, true)));
        // Frozen between the read and the render (known by its id, whatever
        // the status): once more without images; their tickets are forgotten.
        if body.get("images").is_some() && matches!(&res, Err(e) if e.error_id() == "object.frozen") {
            eprintln!("core: {object}: frozen meanwhile; sent again without images");
            drop_uploads("object.frozen", &mut uploaded);
            body.as_object_mut().map(|o| o.remove("images"));
            if let Some(md) = body.get("md").and_then(Value::as_str) {
                body["md"] = json!(images::drop_images(md, images::is_remote));
            }
            let key = idempotency_key(&[&parts[..], &["no-images"]].concat());
            res = self.client.module_op("dms", "render", &body, &key, lock.as_deref().map(|l| (l, true)));
        }
        // Another body under the key, done or still running (an earlier
        // render cut off by a restart of the core): nothing is taken as done
        // without a look at the object.
        if matches!(&res, Err(e) if e.error_id() == "idempotency.conflict") {
            match self.version_now(object) {
                Ok(now) if now != version => {
                    // Rendered meanwhile: nothing more to do here.
                    drop_uploads("object rendered meanwhile", &mut uploaded);
                    free(&format!("idempotency.conflict; version {now} is past {version}, rendered meanwhile"));
                    return Ok(());
                }
                Ok(_) => {
                    // The same body once more under a second key with this
                    // drone's lock; the tickets were not taken by the refusal.
                    let second = idempotency_key(&[&parts[..], &[lock.as_deref().unwrap_or("no-lock")]].concat());
                    res = self.client.module_op("dms", "render", &body, &second, lock.as_deref().map(|l| (l, true)));
                    if matches!(&res, Err(e) if e.error_id() == "idempotency.conflict") {
                        drop_uploads("render key taken", &mut uploaded);
                        self.skip.add(object, Reason::KeyTaken);
                        free("idempotency.conflict under the second key too");
                        return Ok(());
                    }
                }
                Err(e) => {
                    drop_uploads("dms:render refused", &mut uploaded);
                    if i3cm_core_client::stops_all(&e) {
                        self.stop.store(true, Ordering::Relaxed);
                    }
                    free(&format!("idempotency.conflict; object not read ({e})"));
                    return Ok(());
                }
            }
        }
        // A ticket the core does not know (expired, used, foreign): the try
        // ends as infrastructure; twice in a row on the object lists it, on
        // many objects in a row the drone stops.
        if matches!(&res, Err(e) if i3cm_core_client::is_ticket_invalid(e)) {
            drop_uploads("ticket.invalid", &mut uploaded);
            let t = TICKETS.invalid(object);
            if t.twice {
                self.skip.add(object, Reason::TicketInvalid);
            }
            if t.stop {
                eprintln!("core: ticket.invalid on {} objects in a row; stopping", i3cm_core_client::MAX_DENIED_IN_A_ROW);
                self.stop.store(true, Ordering::Relaxed);
            }
            free("dms:render: ticket.invalid");
            return Ok(());
        }
        // The images were surely not assigned when the request with them was
        // refused. After a network error or idempotency.in_progress the render
        // may still be running or have committed: then the uploads are left to
        // the core (consumed, or expired after their time).
        let mut unassigned = matches!(&res, Err(e @ (Error::Refused { .. } | Error::Auth { .. })) if e.error_id() != "idempotency.in_progress");
        // A dms before 0.3.1 takes texts only with ok and refuses them with
        // `dms.render_payload_without_ok`; a later one says `dms.poor_not_final`
        // where poor is not the last rung. Report the poor result
        // without them rather than leave the object in the filter. The lock
        // still holds: the core releases it only when the order commits.
        if r.outcome == RenditionOutcome::Poor && texts {
            if let Err(e @ Error::Refused { .. }) = &res {
                // dms names it `dms.bad_params`; the singular is kept for older ones.
                if matches!(e.error_id(), "dms.bad_params" | "dms.bad_param" | "dms.poor_not_final" | "dms.render_payload_without_ok") {
                    eprintln!("core: {object}: poor with text refused ({}); sent without text", e.error_id());
                    for k in ["md", "mdplain", "images"] {
                        body.as_object_mut().map(|o| o.remove(k));
                    }
                    let key = idempotency_key(&["i3cm-drone", object, sha, stage_of(&rec.worker), version, &r.tool, &r.tool_version, "no-text"]);
                    res = self.client.module_op("dms", "render", &body, &key, lock.as_deref().map(|l| (l, true)));
                    // The request without text carries no images.
                    unassigned = true;
                }
            }
        }
        let out = match res {
            Ok(rep) => {
                success(object);
                if r.outcome == RenditionOutcome::Failed {
                    if let Some(c) = &self.cooling {
                        c.lock().unwrap().insert(object.to_string(), Instant::now());
                    }
                }
                let tries = rep.body.get("tries").and_then(|t| t.as_u64()).unwrap_or(0);
                eprintln!("core: {object}: rendered {} (try {tries}){}", outcome_str(r.outcome), if rep.replay { " [replay]" } else { "" });
                Ok(())
            }
            Err(e) if i3cm_core_client::stops_all(&e) => {
                self.stop.store(true, Ordering::Relaxed);
                Err(std::io::Error::other(i3cm_tickets::redact(&e.to_string())))
            }
            // rights.denied / 403 on this object falls through to the refusals
            // below: the object is left, the drone goes on.
            Err(Error::Infra(m)) => {
                free(&format!("dms:render unreachable ({m})"));
                Ok(())
            }
            Err(e) => {
                if i3cm_core_client::is_denied(&e) {
                    if frozen && texts {
                        eprintln!("core: {object}: frozen object, texts refused: the profile probably lacks derive");
                        self.skip.add(object, Reason::NoDerive);
                    }
                    denied_one(object, &self.stop, frozen);
                }
                // dms.md_present, dms.render_mail, lock.expired …: the object is
                // not ours to write; log and go on.
                free(&format!("dms:render refused: {e}"));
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

    fn client(m: &Mock) -> Arc<Client> {
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        Arc::new(c)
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

    fn record(object: &str, lock: &str) -> Record {
        let mut tags = serde_json::Map::new();
        tags.insert("lock".into(), json!(lock));
        tags.insert("sha256".into(), json!("abc"));
        serde_json::from_value(json!({
            "key": object, "path": "/nonexistent", "tags": tags, "worker": "docling", "runner": "r1",
            "started": "t", "duration_ms": 1, "bytes": 1, "outcome": "ok",
            "rendition": {"outcome": "ok", "tool": "docling", "tool_version": "2.1", "source": "", "note": "", "verdict": null, "images": [], "tool_ms": 1}
        }))
        .unwrap()
    }

    #[test]
    fn body_carries_metrics_in_note_or_fields() {
        let r = rendition(RenditionOutcome::Ok, "# md");
        let b = render_body("o1", "docling", &r, None, Metrics::Note);
        assert_eq!(b["stage"], "docling");
        assert_eq!(b["note"], "pages=2; chars=900; tables=3");
        assert!(b.get("tables").is_none());
        let b = render_body("o1", "ocrmypdf", &r, None, Metrics::Fields);
        assert_eq!((b["stage"].as_str(), b["tables"].as_u64()), (Some("ocr"), Some(3)));
        let r = rendition(RenditionOutcome::Poor, "x");
        let b = render_body("o1", "docling", &r, None, Metrics::Fields);
        assert!(b.get("md").is_none() && b.get("mdplain").is_none(), "no texts without ok");
    }

    #[test]
    fn source_takes_by_filter_and_downloads() {
        let m = Mock::start();
        m.answer("POST /v1/locks", 200, r#"{"lock":"lck_1","mode":"write","objects":["o1"],"expires":"t"}"#, false);
        m.answer("GET /v1/objects/o1", 200, r#"{"id":"o1","content":{"sha256":"s1","mediaType":"application/pdf","size":9,"filename":"a.pdf"}}"#, false);
        m.answer("GET /v1/objects/o1/content", 200, "%PDF-1.4 x", false);
        let work = std::env::temp_dir().join(format!("drone-core-{}", std::process::id()));
        let stop = Arc::new(AtomicBool::new(false));
        let src = CoreSource::new(client(&m), "@dms:needsMdOcr", "ocrmypdf", 600, 2, work, Instant::now() + Duration::from_secs(5), stop).unwrap();
        let item = src.next().unwrap();
        assert_eq!(item.key, "o1");
        assert_eq!(std::fs::read(&item.path).unwrap(), b"%PDF-1.4 x");
        assert_eq!(item.tags["lock"], "lck_1");
        assert_eq!(src.held().lock().unwrap().get("o1").map(String::as_str), Some("lck_1"));
        let lock_body: Value = serde_json::from_slice(&m.bodies("POST /v1/locks")[0]).unwrap();
        assert_eq!((lock_body["filter"].as_str(), lock_body["limit"].as_u64(), lock_body["mode"].as_str()), (Some("@dms:needsMdOcr"), Some(1), Some("write")));
        // Infrastructure failure: the lock is freed.
        src.requeue(item);
        assert!(src.held().lock().unwrap().is_empty());
        assert_eq!(m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/lck_1")).count(), 1);
    }

    #[test]
    fn named_objects_are_locked_by_id_and_the_source_ends() {
        let m = Mock::start();
        m.answer("POST /v1/locks", 200, r#"{"lock":"lck_5","mode":"write","objects":["o5"],"expires":"t"}"#, false);
        m.answer("GET /v1/objects/o5", 200, r#"{"id":"o5","_version":3,"content":{"sha256":"s5","mediaType":"application/pdf","size":9,"filename":"a.pdf"}}"#, false);
        m.answer("GET /v1/objects/o5/content", 200, "%PDF-1.4 x", false);
        let work = std::env::temp_dir().join(format!("drone-named-{}", std::process::id()));
        let src = CoreSource::new(client(&m), "@dms:needsMdOcr", "ocrmypdf", 600, 2, work, Instant::now() + Duration::from_secs(30), Arc::new(AtomicBool::new(false))).unwrap();
        src.only_objects(vec!["o5".into()]);
        let t0 = Instant::now();
        let item = src.next().unwrap();
        assert_eq!(item.key, "o5");
        let body: Value = serde_json::from_slice(&m.bodies("POST /v1/locks")[0]).unwrap();
        assert_eq!(body["objects"][0], "o5");
        assert!(body.get("filter").is_none(), "no filter in the objects mode");
        assert!(src.next().is_none(), "ends after the named objects");
        assert!(t0.elapsed() < Duration::from_secs(5), "no waiting for events");
    }

    #[test]
    fn oversized_content_is_skipped_without_download() {
        let m = Mock::start();
        m.answer("POST /v1/locks", 200, r#"{"lock":"lck_9","mode":"write","objects":["o9"],"expires":"t"}"#, false);
        m.answer("GET /v1/objects/o9", 200, r#"{"id":"o9","_version":7,"content":{"sha256":"s","mediaType":"application/pdf","size":99999999999,"filename":"x.pdf"}}"#, false);
        m.answer("POST /v1/modules/dms/ops/render", 200, r#"{"id":"o9","tries":1}"#, false);
        let work = std::env::temp_dir().join(format!("drone-big-{}", std::process::id()));
        let src = CoreSource::new(client(&m), "@dms:needsMdOcr", "ocrmypdf", 600, 1, work, Instant::now() + Duration::from_millis(300), Arc::new(AtomicBool::new(false))).unwrap();
        assert_eq!(src.take_more().unwrap(), (0, 0));
        assert!(!m.log().iter().any(|l| l.contains("/content")), "not downloaded");
        let b: Value = serde_json::from_slice(&m.bodies("POST /v1/modules/dms/ops/render")[0]).unwrap();
        assert_eq!((b["outcome"].as_str(), b["stage"].as_str()), (Some("skipped"), Some("ocr")));
        assert!(m.log().last().unwrap().contains("lock=lck_9"));
    }

    #[test]
    fn render_key_changes_with_the_object_version() {
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 200, r#"{"id":"o1","tries":1}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        let mut rec = record("o1", "l");
        rec.tags.insert("version".into(), json!("3"));
        sink.write(&rec, &rendition(RenditionOutcome::Failed, "")).unwrap();
        sink.write(&rec, &rendition(RenditionOutcome::Failed, "")).unwrap();
        rec.tags.insert("version".into(), json!("4"));
        sink.write(&rec, &rendition(RenditionOutcome::Failed, "")).unwrap();
        let keys: Vec<String> = m.log().iter().filter(|l| l.contains("/ops/render")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_eq!(keys[0], keys[1], "same try, same key");
        assert_ne!(keys[1], keys[2], "next try, new key");
    }

    #[test]
    fn sink_uploads_images_and_renders_with_lock() {
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 200, r#"{"id":"o1","tries":1}"#, false);
        let held: Held = Arc::new(Mutex::new(HashMap::from([("o1".to_string(), "lck_1".to_string())])));
        let sink = CoreSink::new(client(&m), held.clone(), Metrics::Note, Arc::new(AtomicBool::new(false)));
        let mut r = rendition(RenditionOutcome::Ok, "# T\n\n![p](in_artifacts/image_0.png)\n");
        r.image_data = vec![("in_artifacts/image_0.png".into(), b"\x89PNG\r\n\x1a\nzz".to_vec())];
        sink.write(&record("o1", "lck_1"), &r).unwrap();
        assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /upload/t1?single=1")).count(), 1);
        let last = m.log().pop().unwrap();
        assert!(last.contains("lock=lck_1") && last.contains("release=true"), "{last}");
        let b: Value = serde_json::from_slice(&m.bodies("POST /v1/modules/dms/ops/render")[0]).unwrap();
        assert_eq!(b["images"][0]["name"], "img-001.png");
        let t = b["images"][0]["ticket"].as_str().unwrap();
        assert!(t.starts_with("tk_") && b["images"][0].get("upload").is_none(), "{b}");
        assert_eq!(m.assembled(t), b"\x89PNG\r\n\x1a\nzz");
        assert_eq!(b["images"][0]["mediaType"], "image/png");
        assert!(b["md"].as_str().unwrap().contains("](images/img-001.png/img-001.png)"));
        assert_eq!(b["mdplain"], "plain");
        assert!(held.lock().unwrap().is_empty());
    }

    #[test]
    fn unassigned_image_tickets_are_not_sent_back() {
        let with_image = || {
            let mut r = rendition(RenditionOutcome::Ok, "# T\n\n![p](in_artifacts/image_0.png)\n");
            r.image_data = vec![("in_artifacts/image_0.png".into(), b"\x89PNG\r\n\x1a\nzz".to_vec())];
            r
        };
        let back = |m: &Mock| m.log().iter().filter(|l| l.contains("/v1/uploads")).count();
        let sink = |m: &Mock| CoreSink::new(client(m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        // forgotten with a line when surely not taken (a refusal, also of the
        // second request of poor without text); nothing said when it may run
        for (st, id, lines) in [(200, "", 0), (409, "dms.md_present", 1), (422, "dms.poor_not_final", 1), (503, "server.busy", 0), (409, "idempotency.in_progress", 0)] {
            let m = Mock::start();
            m.answer("POST /v1/modules/dms/ops/render", st, &format!(r#"{{"error_id":"{id}","id":"o1","tries":1}}"#), false);
            let (_, said) = i3cm_tickets::capture(|| sink(&m).write(&record("o1", "l1"), &with_image()).unwrap());
            assert_eq!(back(&m), 0, "{id}: no way back for a ticket");
            assert_eq!(said.len(), lines, "{id}: {said:?}");
            assert!(said.iter().all(|l| l == "core: ticket forgotten: dms:render refused; 10 bytes"), "{said:?}");
            if st != 200 {
                assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/l1")), "{id}: lock freed");
            }
        }
    }

    #[test]
    fn each_try_uploads_its_images_anew() {
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 409, r#"{"error_id":"dms.md_present"}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        let mut r = rendition(RenditionOutcome::Ok, "# T\n\n![p](in_artifacts/image_0.png)\n");
        r.image_data = vec![("in_artifacts/image_0.png".into(), b"\x89PNG\r\n\x1a\nzz".to_vec())];
        sink.write(&record("o1", "l1"), &r).unwrap();
        sink.write(&record("o1", "l1"), &r).unwrap();
        let ups: Vec<String> = m.log().into_iter().filter(|l| l.starts_with("POST /upload/t1?single=1")).collect();
        assert_eq!(ups.len(), 2);
        assert!(ups.iter().all(|l| l.contains("idem= ") && l.contains("filename=img-001.png")), "{ups:?}");
    }

    fn with_image() -> Rendition {
        let mut r = rendition(RenditionOutcome::Ok, "# T\n\n![p](in_artifacts/image_0.png)\n");
        r.image_data = vec![("in_artifacts/image_0.png".into(), b"\x89PNG\r\n\x1a\nzz".to_vec())];
        r
    }

    fn render_keys(m: &Mock) -> Vec<String> {
        m.log().iter().filter(|l| l.contains("/ops/render")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect()
    }

    const RENDER: &str = "POST /v1/modules/dms/ops/render";

    #[test]
    fn a_conflict_with_the_same_version_goes_once_under_the_second_key() {
        for (second, listed) in [((200, r#"{"id":"c1","tries":1}"#), false), ((409, r#"{"error_id":"idempotency.conflict"}"#), true)] {
            let m = Mock::start();
            m.queue(RENDER, 409, r#"{"error_id":"idempotency.conflict"}"#);
            m.queue(RENDER, second.0, second.1);
            let skip = Arc::new(SkipList::in_memory());
            let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false))).with_skip(skip.clone());
            let mut rec = record("c1", "lck_c");
            rec.tags.insert("version".into(), json!("1")); // the mock's GET says 1 too
            let (_, said) = i3cm_tickets::capture(|| sink.write(&rec, &with_image()).unwrap());
            let b = m.bodies(RENDER);
            assert_eq!(b.len(), 2);
            assert_eq!(b[0], b[1], "the same body, the same tickets");
            assert_eq!(m.log().iter().filter(|l| l.starts_with("POST /upload/t1")).count(), 1, "no new upload");
            let k = render_keys(&m);
            let parts = ["i3cm-drone", "c1", "abc", "docling", "1", "docling", "2.1"];
            assert_eq!(k[0], idempotency_key(&parts));
            assert_eq!(k[1], idempotency_key(&[&parts[..], &["lck_c"]].concat()), "the second key adds the lock");
            assert_eq!(skip.reason("c1").is_some(), listed);
            if listed {
                assert_eq!(said, ["core: ticket forgotten: render key taken; 10 bytes"]);
                assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lck_c")));
            } else {
                assert!(said.is_empty(), "{said:?}");
            }
            assert!(!b.iter().any(|x| String::from_utf8_lossy(x).contains("\"failed\"")), "no failed");
        }
    }

    #[test]
    fn a_conflict_with_a_higher_version_frees_the_lock() {
        let m = Mock::start();
        m.answer(RENDER, 409, r#"{"error_id":"idempotency.conflict"}"#, false);
        m.answer("GET /v1/objects/c2", 200, r#"{"id":"c2","_version":2}"#, false);
        let skip = Arc::new(SkipList::in_memory());
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false))).with_skip(skip.clone());
        let mut rec = record("c2", "lck_d");
        rec.tags.insert("version".into(), json!("1"));
        sink.write(&rec, &with_image()).unwrap();
        assert_eq!(m.bodies(RENDER).len(), 1, "no second call");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lck_d")));
        assert!(skip.reason("c2").is_none());
    }

    #[test]
    fn a_frozen_object_gets_texts_without_images() {
        let m = Mock::start();
        m.freeze("f1");
        m.answer("GET /v1/objects/f1/content", 200, "%PDF-1.4 x", false);
        m.answer("POST /v1/locks", 200, r#"{"lock":"lck_f","mode":"write","objects":["f1"],"expires":"t"}"#, false);
        let work = std::env::temp_dir().join(format!("drone-frozen-{}", std::process::id()));
        let src = CoreSource::new(client(&m), "@dms:needsMdDocling", "docling", 600, 1, work, Instant::now() + Duration::from_secs(5), Arc::new(AtomicBool::new(false))).unwrap();
        let item = src.next().unwrap();
        assert_eq!((item.tags["frozen"].as_bool(), item.tags["noImages"].as_bool()), (Some(true), Some(true)));
        let mut rec = record("f1", "lck_f");
        rec.tags = item.tags.clone();
        m.answer(RENDER, 200, r#"{"id":"f1","tries":1}"#, false);
        let sink = CoreSink::new(client(&m), src.held(), Metrics::Note, Arc::new(AtomicBool::new(false)));
        sink.write(&rec, &with_image()).unwrap();
        assert!(!m.log().iter().any(|l| l.starts_with("POST /upload")), "no image uploaded");
        let b: Value = serde_json::from_slice(&m.bodies(RENDER)[0]).unwrap();
        assert!(b.get("images").is_none() && b["md"].as_str().is_some() && b["mdplain"] == "plain", "{b}");
        // with the switch on, images go as for any other object
        let src = CoreSource::new(client(&m), "@dms:needsMdDocling", "docling", 600, 1, std::env::temp_dir().join(format!("drone-frozen2-{}", std::process::id())), Instant::now() + Duration::from_secs(5), Arc::new(AtomicBool::new(false))).unwrap();
        src.use_skip(Arc::new(SkipList::in_memory()), true);
        assert_eq!(src.next().unwrap().tags["noImages"].as_bool(), Some(false));
    }

    #[test]
    fn frozen_between_read_and_render_goes_once_more_without_images() {
        let m = Mock::start();
        m.queue(RENDER, 400, r#"{"error_id":"object.frozen","params":{"id":"f2"}}"#);
        m.answer(RENDER, 200, r#"{"id":"f2","tries":1}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        let (_, said) = i3cm_tickets::capture(|| sink.write(&record("f2", "lck_g"), &with_image()).unwrap());
        let b = m.bodies(RENDER);
        assert_eq!(b.len(), 2, "exactly one second call");
        let b0: Value = serde_json::from_slice(&b[0]).unwrap();
        assert!(b0["md"].as_str().unwrap().contains("images/img-001.png"));
        let b1: Value = serde_json::from_slice(&b[1]).unwrap();
        assert!(b1.get("images").is_none());
        assert_eq!(b1["md"].as_str(), Some("# T\n\n\n"), "the text names no image that did not go");
        let k = render_keys(&m);
        assert_ne!(k[0], k[1]);
        assert_eq!(said, ["core: ticket forgotten: object.frozen; 10 bytes"]);
    }

    #[test]
    fn texts_refused_on_a_frozen_object_name_derive() {
        let m = Mock::start();
        m.answer(RENDER, 404, r#"{"error_id":"rights.denied"}"#, false);
        let skip = Arc::new(SkipList::in_memory());
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false))).with_skip(skip.clone());
        let mut rec = record("f3", "lck_h");
        rec.tags.insert("frozen".into(), json!(true));
        rec.tags.insert("noImages".into(), json!(true));
        sink.write(&rec, &with_image()).unwrap();
        assert_eq!(skip.reason("f3"), Some(Reason::NoDerive));
        let b: Value = serde_json::from_slice(&m.bodies(RENDER)[0]).unwrap();
        assert!(b.get("images").is_none());
        assert_eq!(b["md"].as_str(), Some("# T\n\n\n"), "no link to an image that was not sent");
    }

    #[test]
    fn ticket_invalid_twice_on_an_object_lists_it() {
        let m = Mock::start();
        m.answer(RENDER, 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let skip = Arc::new(SkipList::in_memory());
        let stop = Arc::new(AtomicBool::new(false));
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, stop.clone()).with_skip(skip.clone());
        sink.write(&record("ti1", "lck_t"), &with_image()).unwrap();
        assert!(skip.reason("ti1").is_none());
        sink.write(&record("ti1", "lck_t"), &with_image()).unwrap();
        assert_eq!(skip.reason("ti1"), Some(Reason::TicketInvalid));
        assert!(m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/lck_t")).count() == 2, "lock freed each time");
        assert!(!m.bodies(RENDER).iter().any(|x| String::from_utf8_lossy(x).contains("\"failed\"")));
    }

    #[test]
    fn an_old_kernel_stops_the_drone() {
        let m = Mock::start();
        m.answer("POST /v1/upload-tokens", 404, r#"{"error_id":"route.not_found"}"#, false);
        let stop = Arc::new(AtomicBool::new(false));
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, stop.clone());
        let e = sink.write(&record("k1", "lck_k"), &with_image()).unwrap_err();
        assert!(e.to_string().contains("upload.kernel_too_old"), "{e}");
        assert!(stop.load(Ordering::Relaxed));
        assert!(m.bodies(RENDER).is_empty());
    }

    /// One lock per object, as the core grants them to `lock_by_filter`;
    /// then nothing is free.
    fn grants(m: &Mock, ids: &[String]) {
        for (i, id) in ids.iter().enumerate() {
            m.queue("POST /v1/locks", 200, &json!({"lock": format!("lck_{i}_{id}"), "mode": "write", "objects": [id], "expires": "t"}).to_string());
        }
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
    }

    #[test]
    fn listed_objects_are_passed_over_and_a_full_window_halts() {
        let src_with = |m: &Mock, skip: Arc<SkipList>, stop: Arc<AtomicBool>, n: &str| {
            let src = CoreSource::new(client(m), "@dms:needsMdOcr", "ocrmypdf", 600, 1, std::env::temp_dir().join(format!("drone-skip-{n}-{}", std::process::id())), Instant::now() + Duration::from_secs(5), stop).unwrap();
            src.use_skip(skip, false);
            src
        };
        // 22a: three listed objects only: no halt, no download, no op
        let m = Mock::start();
        let ids: Vec<String> = ["s1", "s2", "s3"].iter().map(|s| s.to_string()).collect();
        let skip = Arc::new(SkipList::in_memory());
        ids.iter().for_each(|id| skip.add(id, Reason::Frozen));
        let stop = Arc::new(AtomicBool::new(false));
        let src = src_with(&m, skip.clone(), stop.clone(), "a");
        for _ in 0..4 {
            grants(&m, &ids);
            assert_eq!(src.take_more().unwrap(), (0, 3));
        }
        assert!(!stop.load(Ordering::Relaxed));
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/objects") || l.contains("/ops/") || l.contains("/upload")));
        assert_eq!(m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/")).count(), 12, "each listed lock freed");
        // 22d: ten listed, a new one behind them: it is taken
        let m = Mock::start();
        let ids: Vec<String> = (0..10).map(|i| format!("l{i}")).chain(["new1".to_string()]).collect();
        grants(&m, &ids);
        m.answer("GET /v1/objects/new1", 200, r#"{"id":"new1","content":{"sha256":"s","mediaType":"application/pdf","size":9,"filename":"a.pdf"}}"#, false);
        m.answer("GET /v1/objects/new1/content", 200, "%PDF-1.4 x", false);
        let skip = Arc::new(SkipList::in_memory());
        ids[..10].iter().for_each(|id| skip.add(id, Reason::Frozen));
        let src = src_with(&m, skip, Arc::new(AtomicBool::new(false)), "d");
        assert_eq!(src.take_more().unwrap(), (1, 10));
        assert_eq!(m.bodies("POST /v1/locks").len(), 11, "the batch plus the ten listed");
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/objects/l")), "listed ones not read");
        // 22b: a full window of listed objects, three rounds: halt
        let m = Mock::start();
        let ids: Vec<String> = (0..50).map(|i| format!("w{i}")).collect();
        let skip = Arc::new(SkipList::in_memory());
        (0..60).for_each(|i| skip.add(&format!("w{i}"), Reason::Frozen));
        let stop = Arc::new(AtomicBool::new(false));
        let src = src_with(&m, skip, stop.clone(), "b");
        for round in 0..3 {
            assert!(!stop.load(Ordering::Relaxed), "round {round}");
            grants(&m, &ids);
            src.take_more().unwrap();
        }
        assert!(stop.load(Ordering::Relaxed) && crate::skip::HALT.load(Ordering::Relaxed));
        assert_eq!(m.bodies("POST /v1/locks").len(), 150, "50 locks a round");
        crate::skip::HALT.store(false, Ordering::Relaxed);
    }

    #[test]
    fn poor_carries_text_only_on_the_last_rung() {
        assert!(poor_is_final("docling", "pdf") && poor_is_final("convert", "odt") && poor_is_final("text", "txt"));
        assert!(poor_is_final("ocrmypdf", "png") && poor_is_final("ocrmypdf", "tif"));
        assert!(!poor_is_final("ocrmypdf", "pdf") && !poor_is_final("ocrmypdf", "PDF"));
        assert!(!poor_is_final("textlayer", "pdf"));

        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 200, r#"{"id":"o1","tries":1}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        sink.write(&record("o1", "l1"), &rendition(RenditionOutcome::Poor, "weak text")).unwrap();
        let mut rec = record("o2", "l2");
        rec.worker = "ocrmypdf".into();
        rec.path = "/nonexistent/o2.pdf".into();
        sink.write(&rec, &rendition(RenditionOutcome::Poor, "weak text")).unwrap();
        let b = m.bodies("POST /v1/modules/dms/ops/render");
        let b0: Value = serde_json::from_slice(&b[0]).unwrap();
        let b1: Value = serde_json::from_slice(&b[1]).unwrap();
        assert_eq!((b0["outcome"].as_str(), b0["md"].as_str(), b0["mdplain"].as_str()), (Some("poor"), Some("weak text"), Some("plain")));
        assert!(b1.get("md").is_none(), "a PDF climbs on after OCR: no text");
    }

    #[test]
    fn poor_text_refused_by_an_older_dms_goes_without_text() {
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 400, r#"{"error_id":"dms.bad_params"}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        sink.write(&record("o1", "l1"), &rendition(RenditionOutcome::Poor, "weak text")).unwrap();
        let b = m.bodies("POST /v1/modules/dms/ops/render");
        assert_eq!(b.len(), 2);
        let b1: Value = serde_json::from_slice(&b[1]).unwrap();
        assert!(b1.get("md").is_none() && b1.get("mdplain").is_none() && b1["outcome"] == "poor");
        let keys: Vec<String> = m.log().iter().filter(|l| l.contains("/ops/render")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_ne!(keys[0], keys[1], "a new key for the request without text");
        // the singular of an older dms as well
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 400, r#"{"error_id":"dms.bad_param"}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        sink.write(&record("o1", "l1"), &rendition(RenditionOutcome::Poor, "weak text")).unwrap();
        assert_eq!(m.bodies("POST /v1/modules/dms/ops/render").len(), 2);
        // the same with the id of a later dms
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 400, r#"{"error_id":"dms.render_payload_without_ok"}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        sink.write(&record("o1", "l1"), &rendition(RenditionOutcome::Poor, "weak text")).unwrap();
        let b = m.bodies("POST /v1/modules/dms/ops/render");
        assert_eq!(b.len(), 2);
        let b1: Value = serde_json::from_slice(&b[1]).unwrap();
        assert!(b1.get("md").is_none() && b1.get("mdplain").is_none() && b1.get("images").is_none() && b1["outcome"] == "poor");
        let keys: Vec<String> = m.log().iter().filter(|l| l.contains("/ops/render")).map(|l| l.split("idem=").nth(1).unwrap().split(' ').next().unwrap().to_string()).collect();
        assert_ne!(keys[0], keys[1]);
        // ok is never resent
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 400, r#"{"error_id":"dms.bad_params"}"#, false);
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, Arc::new(AtomicBool::new(false)));
        sink.write(&record("o1", "l1"), &rendition(RenditionOutcome::Ok, "text")).unwrap();
        assert_eq!(m.bodies("POST /v1/modules/dms/ops/render").len(), 1);
    }

    #[test]
    fn a_failed_object_is_left_alone_for_a_while() {
        let m = Mock::start();
        m.answer("POST /v1/modules/dms/ops/render", 200, r#"{"id":"o1","tries":1}"#, false);
        m.answer("POST /v1/locks", 200, r#"{"lock":"lck_1","mode":"write","objects":["o1"],"expires":"t"}"#, false);
        let work = std::env::temp_dir().join(format!("drone-cool-{}", std::process::id()));
        let src = CoreSource::new(client(&m), "@dms:needsMdDocling", "docling", 600, 1, work, Instant::now() + Duration::from_secs(5), Arc::new(AtomicBool::new(false))).unwrap();
        let sink = CoreSink::new(client(&m), src.held(), Metrics::Note, Arc::new(AtomicBool::new(false))).with_cooling(src.cooling());
        sink.write(&record("o1", "l1"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        assert!(src.cooling().lock().unwrap().is_empty(), "only failed cools");
        sink.write(&record("o1", "l1"), &rendition(RenditionOutcome::Failed, "")).unwrap();
        assert!(src.cooling().lock().unwrap().contains_key("o1"));
        // The mock grants o1 to both requests; both are left alone.
        let (n, cooled) = src.take_more().unwrap();
        assert_eq!(n, 0);
        assert!(cooled >= 1);
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/objects/o1")), "not fetched");
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lck_1")), "lock freed");
        let lock_body: Value = serde_json::from_slice(&m.bodies("POST /v1/locks")[0]).unwrap();
        assert_eq!(lock_body["limit"].as_u64(), Some(1));
        assert_eq!(m.bodies("POST /v1/locks").len(), 2, "one lock more than the batch, for the object behind it");
        // after the pause it is taken again
        src.cooling().lock().unwrap().insert("o1".into(), Instant::now() - FAILED_PAUSE);
        m.answer("GET /v1/objects/o1", 200, r#"{"id":"o1","content":{"sha256":"s1","mediaType":"application/pdf","size":9,"filename":"a.pdf"}}"#, false);
        m.answer("GET /v1/objects/o1/content", 200, "%PDF-1.4 x", false);
        assert_eq!(src.take_more().unwrap(), (1, 0));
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
    fn sink_frees_the_lock_on_refusal_and_infra() {
        let m = Mock::start();
        let held: Held = Arc::new(Mutex::new(HashMap::new()));
        let sink = CoreSink::new(client(&m), held, Metrics::Note, Arc::new(AtomicBool::new(false)));
        m.answer("POST /v1/modules/dms/ops/render", 400, r#"{"error_id":"dms.md_present"}"#, false);
        sink.write(&record("o1", "lck_1"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        m.answer("POST /v1/modules/dms/ops/render", 503, "", false);
        sink.write(&record("o2", "lck_2"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        assert_eq!(m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/lck_")).count(), 2);
        // rights on one object: that object is left, the drone goes on
        let stop = Arc::new(AtomicBool::new(false));
        let sink = CoreSink::new(client(&m), Arc::new(Mutex::new(HashMap::new())), Metrics::Note, stop.clone());
        m.answer("POST /v1/modules/dms/ops/render", 404, r#"{"error_id":"rights.denied"}"#, false);
        sink.write(&record("o4", "lck_4"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        assert!(!stop.load(Ordering::Relaxed));
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lck_4")), "object freed");
        for _ in 0..30 {
            sink.write(&record("o4", "lck_4"), &rendition(RenditionOutcome::Poor, "")).unwrap();
        }
        assert!(!stop.load(Ordering::Relaxed), "one object refused again and again does not stop");
        for i in 5..(4 + i3cm_core_client::MAX_DENIED_IN_A_ROW) {
            sink.write(&record(&format!("o{i}"), &format!("lck_{i}")), &rendition(RenditionOutcome::Poor, "")).unwrap();
        }
        assert!(stop.load(Ordering::Relaxed), "stops after refusals of distinct objects");
        stop.store(false, Ordering::Relaxed);
        DENIALS.ok();
        m.answer("POST /v1/modules/dms/ops/render", 401, r#"{"error_id":"auth.invalid_token"}"#, false);
        assert!(sink.write(&record("o3", "lck_3"), &rendition(RenditionOutcome::Poor, "")).is_err());
        assert!(stop.load(Ordering::Relaxed));
    }
}
