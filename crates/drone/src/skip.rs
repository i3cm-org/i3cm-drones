//! Objects a drone does not work on again for a while: the skip list.
//!
//! An object goes on the list when it is frozen and the drone would create
//! parts or images for it, when its texts are refused for lack of the right
//! `derive`, when `ticket.invalid` came twice in a row on it, when the key
//! of its render stays taken, and on the ladder when the document of a
//! record cannot be read, its content keeps changing or differs from its
//! hash, or the module refuses to replace its earlier images. No upload and no operation is made for a listed
//! object; its lock is held until the round ends (so the filter hands out the
//! objects behind it) and then freed, as with cooling objects.
//!
//! The list lives in a file of its own per filter and worker in the drone's
//! work directory (`skip-<filter>-<hash>.json`, the hash over filter and
//! worker, so two filters whose names read alike never share a file: id,
//! reason, time; never a ticket) and is read at start, so a restart does not
//! upload again. Entries end after 24 hours, the passing reasons
//! (`ticket.invalid` twice, key taken) after 4. "Derive missing" is kept in
//! memory only. The file names its format (2: the entries of the ladder are
//! work records, not documents); a file without it or with another one
//! loses all its entries at start. It carries a fingerprint of the setup
//! (the filters, worker, the frozen switch where it has an effect, the drone
//! account's profiles); when it differs at
//! start, the entries for frozen and unreadable objects go. When the drone's entry could not
//! be read at start, nothing is compared: the entries and the stored
//! fingerprint stay.
//! At start one listed frozen object is read again; when it is no longer
//! frozen, every entry for frozen objects goes. Deleting the file empties
//! the list.
//!
//! Some reasons only let an object rest for a few minutes, in memory
//! ([`Reason::rests`]): its lock is freed as for a listed object, but it
//! does not count as listed for the halt, and a window with resting objects
//! starts the count of full windows again.
//!
//! A filter that hands out a full window ([`MAX_LOCKS`] locks) of listed
//! objects only, three rounds in a row, gives the drone no work at all: it
//! ends with exit code [`HALTED`]. Fewer listed locks are simply no work.

use i3cm_token::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

/// Exit code of a drone whose filter offers only listed objects.
pub const HALTED: i32 = 5;

/// Most locks asked for in one round, listed and cooling objects included.
pub const MAX_LOCKS: u32 = 50;

/// Rounds in a row with a full window of listed objects before the halt.
const FULL_ROUNDS: u32 = 3;

/// Most entries; the oldest go first.
const MAX_ENTRIES: usize = 10_000;

const DAY: u64 = 24 * 3600;
const PASSING: u64 = 4 * 3600;
/// How long a resting object is passed over.
pub const REST: u64 = 600;
/// The first rest of a job whose mailbox the drone's account cannot use;
/// later ones grow (see [`SkipList::add_for`]).
pub const MAILBOX_REST: u64 = 1800;
/// The short rest of the operations executor: an object someone else
/// locked, or that was not granted, between two portions, or whose step was
/// done twice within two minutes.
pub const HELD_REST: u64 = 30;
/// The first rest of an object whose write or report the kernel refused
/// with `room.protected`; later ones grow (see [`SkipList::add_for`]).
pub const PROTECTED_REST: u64 = 300;
/// The longest rest a step operation may ask for with `later`
/// ([`Reason::Later`]); shorter ones go through [`SkipList::add_exactly`].
pub const LATER_MAX: u64 = 3600;

/// Set when a drone halts on its skip list: the process ends with [`HALTED`].
pub static HALT: AtomicBool = AtomicBool::new(false);

/// Tests that drive or read [`HALT`] hold this, so they never run at once.
#[cfg(test)]
pub(crate) fn halt_guard() -> std::sync::MutexGuard<'static, ()> {
    static L: std::sync::Mutex<()> = std::sync::Mutex::new(());
    L.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// Frozen, and the drone would create parts or images for it.
    Frozen,
    /// Texts on a frozen object refused: the profile lacks `derive`.
    NoDerive,
    /// `ticket.invalid` twice in a row on this object.
    TicketInvalid,
    /// The render's key stays taken (`idempotency.conflict` twice).
    KeyTaken,
    /// The document a record names is gone, cannot be read or has no
    /// valid content hash.
    Unreadable,
    /// The content changed under the render three times in a row
    /// (`dms.content_changed`, `version.changed`).
    ContentChanging,
    /// The content downloaded did not match the hash read three times in a row.
    HashDiffers,
    /// An object of a filter of another module names no document.
    NoRecord,
    /// An image of the document's earlier `md` is bound twice (`dms.bad_binding`).
    BindingTwice,
    /// The document has too many images of an earlier `md` (`dms.too_many_images`).
    TooManyImages,
    /// `dms:render` refused the record three times in a row without a way
    /// of its own, or the record could not be prepared as often.
    Refused,
    /// The module still clears old parts of the archive (`dms.unpack_stale`):
    /// resting, in memory only.
    Stale,
    /// Someone else holds the document (`lock.held` on an op under the
    /// record's lock): resting, in memory only.
    LockHeld,
    /// The record is gone, or settled with a mark that may leave it in a
    /// filter that lags behind: resting, in memory only.
    Gone,
    /// The module says the job is closed already while its filter may
    /// still offer it: resting, in memory only.
    Closed,
    /// The drone's account cannot use the job's mailbox
    /// (`mail.not_a_mailbox`): a configuration error; resting, in memory
    /// only, for a time that grows.
    NoMailbox,
    /// The module's step operation stayed unavailable (5xx, no answer) or
    /// busy after all resends: resting, in memory only.
    Unavailable,
    /// Someone else took the object's lock while the operations executor
    /// let it go between two portions: a short rest, in memory only.
    HeldBetween,
    /// The operations executor could not lock the object again between two
    /// portions (not granted, or gone): a short rest, in memory only.
    NotRelocked,
    /// The operations executor finished the object's step twice within
    /// two minutes: a short rest, in memory only.
    DoneTwice,
    /// The kernel took no failure report for the object (`failure.open`,
    /// `failure.not_attached`, `failure.not_processing`): resting, in
    /// memory only.
    FailureRefused,
    /// The step operation answered `later`: the module cannot go on now
    /// (no failed attempt); resting for the time it asked, in memory only.
    Later,
    /// The SMTP drone paused the mail's lane (mailbox) for a fault of its
    /// setup (`setup.login`, `setup.config`, `setup.secret`): resting as
    /// long as the pause, in memory only.
    LanePaused,
    /// The work names other content than the object has: the hash has not
    /// moved yet; a short rest, in memory only (three in a row list it as
    /// [`Reason::ContentChanging`]).
    HashNotMoved,
    /// The kernel refused a write or a report into a protected room
    /// (`room.protected`): nothing counted, the journal kept; resting, in
    /// memory only, for a time that grows.
    Protected,
    /// A write of the drone refused for lack of rights on this one object
    /// (404 `rights.denied`, 403), as for a document that lies in a room
    /// the drone may not write besides one it may: a short rest, in memory
    /// only; refusals on many objects in a row stop the drone.
    WriteDenied,
}

impl Reason {
    fn life(self) -> u64 {
        match self {
            Reason::Frozen | Reason::NoDerive | Reason::Unreadable | Reason::NoRecord | Reason::BindingTwice | Reason::TooManyImages | Reason::Refused => DAY,
            Reason::TicketInvalid | Reason::KeyTaken | Reason::ContentChanging | Reason::HashDiffers => PASSING,
            Reason::Stale | Reason::LockHeld | Reason::Gone | Reason::Closed | Reason::Unavailable | Reason::FailureRefused | Reason::LanePaused | Reason::HashNotMoved | Reason::WriteDenied => REST,
            Reason::NoMailbox => MAILBOX_REST,
            Reason::HeldBetween | Reason::NotRelocked | Reason::DoneTwice => HELD_REST,
            Reason::Later => LATER_MAX,
            Reason::Protected => PROTECTED_REST,
        }
    }

    /// Kept in memory only, never in the file.
    pub fn in_memory(self) -> bool {
        matches!(self, Reason::NoDerive | Reason::Stale | Reason::LockHeld | Reason::Gone | Reason::Closed | Reason::NoMailbox | Reason::Unavailable | Reason::HeldBetween | Reason::NotRelocked | Reason::DoneTwice | Reason::FailureRefused | Reason::Later | Reason::LanePaused | Reason::HashNotMoved | Reason::Protected | Reason::WriteDenied)
    }

    /// A short rest, not a listing: it does not count for the halt.
    pub fn rests(self) -> bool {
        matches!(self, Reason::Stale | Reason::LockHeld | Reason::Gone | Reason::Closed | Reason::NoMailbox | Reason::Unavailable | Reason::HeldBetween | Reason::NotRelocked | Reason::DoneTwice | Reason::FailureRefused | Reason::Later | Reason::LanePaused | Reason::HashNotMoved | Reason::Protected | Reason::WriteDenied)
    }

    /// For the log line of a halt.
    pub fn hint(self) -> &'static str {
        match self {
            Reason::Frozen => "frozen (the module's filter probably lacks _frozen)",
            Reason::NoDerive => "texts refused (the profile probably lacks derive on the document or write on the record)",
            Reason::TicketInvalid => "ticket.invalid twice",
            Reason::KeyTaken => "render key taken",
            Reason::Unreadable => "document deleted or not readable",
            Reason::ContentChanging => "content keeps changing",
            Reason::HashDiffers => "content differs from its hash",
            Reason::NoRecord => "no record (no documentId)",
            Reason::BindingTwice => "an image bound twice",
            Reason::TooManyImages => "too many images of an earlier md",
            Reason::Refused => "refused three times in a row",
            Reason::Stale => "old parts still to be cleared (resting)",
            Reason::LockHeld => "document locked by someone else or own lock lost (resting)",
            Reason::Gone => "record gone or settled (resting)",
            Reason::Closed => "job closed already by the module (resting)",
            Reason::NoMailbox => "mailbox not usable by the drone's account (resting)",
            Reason::Unavailable => "step operation unavailable (resting)",
            Reason::HeldBetween => "locked by someone else between two portions (resting)",
            Reason::NotRelocked => "not granted again between two portions (resting)",
            Reason::DoneTwice => "step done twice within two minutes (resting)",
            Reason::FailureRefused => "failure report refused by the kernel (resting)",
            Reason::Later => "the module asked to come back later (resting)",
            Reason::LanePaused => "mailbox paused for a fault of its setup (resting)",
            Reason::HashNotMoved => "content hash not yet moved; reading again in 60 s (resting)",
            Reason::Protected => "room protected by the kernel; reported again later (resting)",
            Reason::WriteDenied => "write refused for lack of rights on this object (resting)",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
struct Entry {
    reason: Reason,
    /// When it was listed (the oldest go first when the list is full).
    at: u64,
    /// Its own time on the list, when not its reason's. Older binaries
    /// ignore it and use the reason's time; only reasons kept in memory set
    /// it today, so it never reaches the file yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    life: Option<u64>,
}

impl Entry {
    fn life(&self) -> u64 {
        self.life.unwrap_or(self.reason.life())
    }
}

/// The file's format: 2 since its entries are ids of work records. A file
/// without it, or with another one, loses all its entries at start.
pub const FORMAT: u32 = 2;

#[derive(Default, Serialize, Deserialize)]
struct File {
    #[serde(default)]
    format: u32,
    fingerprint: String,
    entries: BTreeMap<String, Entry>,
}

/// Entries that a changed setup may have caused: dropped when the
/// fingerprint differs.
fn setup_bound(r: Reason) -> bool {
    matches!(r, Reason::Frozen | Reason::Unreadable)
}

pub struct SkipList {
    path: Option<PathBuf>,
    fingerprint: String,
    entries: Mutex<HashMap<String, Entry>>,
    full: AtomicU32,
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// A hash over what decides which objects belong on the list: filter,
/// worker, the frozen switch and the drone account's profiles (sorted; an
/// empty list when the entry does not name them). `None` when the entry
/// could not be read: then the setup is unknown, not changed.
pub fn fingerprint(filter: &str, worker: &str, work_on_frozen: bool, me: Option<&Value>) -> Option<String> {
    let me = me?;
    let mut profiles: Vec<String> = me["profiles"]
        .as_array()
        .map(|a| a.iter().map(|p| p.as_str().map(String::from).unwrap_or_else(|| p.to_string())).collect())
        .unwrap_or_default();
    profiles.sort();
    let text = serde_json::json!([filter, worker, work_on_frozen, profiles]).to_string();
    Some(sha256_hex(&text))
}

fn sha256_hex(text: &str) -> String {
    i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(text.as_bytes()))
}

/// The readable part of a file name for a filter: letters, digits, `-` and
/// `_` only.
fn readable(filter: &str) -> String {
    filter.trim_start_matches('@').chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' }).take(100).collect()
}

/// The file name for a filter and a worker: the readable part and a hash
/// over both, so `@a:b` and `@a_b`, or two workers on one filter, never
/// share a file.
fn file_name(filter: &str, worker: &str) -> String {
    let h = sha256_hex(&serde_json::json!([filter, worker]).to_string());
    format!("skip-{}-{}.json", readable(filter), &h[..12])
}

/// The earlier name (filter only): read while there is no file under the
/// new name, then ignored; it stays, since another worker on the same
/// filter may still take it over.
fn old_file_name(filter: &str) -> String {
    format!("skip-{}.json", readable(filter))
}

impl Default for SkipList {
    fn default() -> SkipList {
        SkipList::in_memory()
    }
}

impl std::fmt::Debug for SkipList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SkipList({} entries)", self.len())
    }
}

impl SkipList {
    /// A list in memory only (tests, a work directory that cannot be written).
    pub fn in_memory() -> SkipList {
        SkipList { path: None, fingerprint: String::new(), entries: Mutex::new(HashMap::new()), full: AtomicU32::new(0) }
    }

    /// Reads the list of `filter` and `worker` from `work`. A file with
    /// another fingerprint loses its entries for frozen objects; without a
    /// fingerprint (the drone's entry was not read) nothing is compared and
    /// the stored one stays. A file under the older name (filter only) is
    /// read when there is none under the new one; its entries for frozen
    /// objects go, since it may have been another worker's. It is left in
    /// place for the other workers of the filter.
    pub fn open(work: &Path, filter: &str, worker: &str, fingerprint: Option<&str>) -> SkipList {
        let path = work.join(file_name(filter, worker));
        let old = work.join(old_file_name(filter));
        let (read_from, migrated) = if !path.exists() && old.exists() { (old.clone(), true) } else { (path.clone(), false) };
        let mut entries = HashMap::new();
        let mut kept = fingerprint.map(String::from);
        match std::fs::read(&read_from) {
            Ok(b) => match serde_json::from_slice::<File>(&b) {
                Ok(f) if f.format != FORMAT => {
                    if !f.entries.is_empty() {
                        eprintln!("skip list {}: format {} is not {FORMAT}; its {} entries dropped", path.display(), f.format, f.entries.len());
                    }
                    if fingerprint.is_none() {
                        kept = Some(f.fingerprint.clone());
                    }
                }
                Ok(f) => {
                    let same = !migrated && fingerprint.is_none_or(|fp| f.fingerprint == fp);
                    if fingerprint.is_none() {
                        kept = Some(f.fingerprint.clone());
                    }
                    let t = now();
                    for (id, e) in f.entries {
                        if t.saturating_sub(e.at) >= e.life() || e.reason.in_memory() || (!same && setup_bound(e.reason)) {
                            continue;
                        }
                        entries.insert(id, e);
                    }
                    if !same {
                        eprintln!("skip list {}: the setup changed; entries for frozen and unreadable objects dropped", path.display());
                    }
                }
                Err(e) => eprintln!("skip list {}: unreadable ({e}); starting empty", path.display()),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => eprintln!("skip list {}: {e}; starting empty", path.display()),
        }
        let s = SkipList { path: Some(path), fingerprint: kept.unwrap_or_default(), entries: Mutex::new(entries), full: AtomicU32::new(0) };
        if s.len() > 0 {
            eprintln!("skip list: {} entries ({})", s.len(), s.summary());
        }
        s.save();
        s
    }

    /// Reads one listed frozen object again: when it is no longer frozen
    /// (or the switch lets the drone work on frozen objects now), every
    /// entry for frozen objects goes. One request at most.
    pub fn probe(&self, client: &Client, work_on_frozen: bool) {
        let one = self.entries.lock().unwrap().iter().find(|(_, e)| e.reason == Reason::Frozen).map(|(id, _)| id.clone());
        let Some(id) = one else { return };
        let gone = work_on_frozen
            || match client.get(&format!("/v1/objects/{id}")) {
                Ok(r) => r.body["frozen"].as_bool() == Some(false),
                Err(e) => e.error_id() == "object.not_found",
            };
        if gone {
            self.entries.lock().unwrap().retain(|_, e| e.reason != Reason::Frozen);
            eprintln!("skip list: {id} is no longer frozen; entries for frozen objects dropped");
            self.save();
        }
    }

    /// The probe at start for a list of records: reads one record listed as
    /// frozen, then the document it names (`documentId`); when that is no
    /// longer frozen (or gone), every entry for frozen objects goes. A
    /// listed id that names no document loses its entry. Two requests at
    /// most.
    pub fn probe_records(&self, client: &Client) {
        let one = self.entries.lock().unwrap().iter().find(|(_, e)| e.reason == Reason::Frozen).map(|(id, _)| id.clone());
        let Some(id) = one else { return };
        let doc = match client.get(&format!("/v1/objects/{id}")) {
            Ok(r) => crate::record::document_id(&r.body),
            Err(e) if e.error_id() == "object.not_found" => None,
            Err(_) => return,
        };
        let Some(doc) = doc else {
            self.entries.lock().unwrap().remove(&id);
            eprintln!("skip list: {id} names no document; its entry dropped");
            self.save();
            return;
        };
        let gone = match client.get(&format!("/v1/objects/{doc}")) {
            Ok(r) => r.body["frozen"].as_bool() == Some(false),
            Err(e) => e.error_id() == "object.not_found",
        };
        if gone {
            self.entries.lock().unwrap().retain(|_, e| e.reason != Reason::Frozen);
            eprintln!("skip list: the document {doc} of {id} is no longer frozen; entries for frozen objects dropped");
            self.save();
        }
    }

    /// The reason an object is listed for, if it is (and not expired).
    pub fn reason(&self, id: &str) -> Option<Reason> {
        let mut m = self.entries.lock().unwrap();
        let e = *m.get(id)?;
        if now().saturating_sub(e.at) >= e.life() {
            m.remove(id);
            return None;
        }
        Some(e.reason)
    }

    /// Seconds until the first of `ids` that is listed leaves the list;
    /// none if none of them is listed.
    pub fn rest_left(&self, ids: &[String]) -> Option<u64> {
        let m = self.entries.lock().unwrap();
        let t = now();
        ids.iter().filter_map(|id| m.get(id)).map(|e| (e.at + e.life()).saturating_sub(t)).min()
    }

    pub fn add(&self, id: &str, reason: Reason) {
        self.insert(id, reason, None);
    }

    /// Lists `id` in one go, with its own time when `life` is given.
    fn insert(&self, id: &str, reason: Reason, life: Option<u64>) {
        {
            let mut m = self.entries.lock().unwrap();
            m.insert(id.to_string(), Entry { reason, at: now(), life });
            if m.len() > MAX_ENTRIES {
                let mut by_age: Vec<(u64, String)> = m.iter().map(|(k, e)| (e.at, k.clone())).collect();
                by_age.sort();
                for (_, k) in by_age.into_iter().take(m.len() - MAX_ENTRIES) {
                    m.remove(&k);
                }
            }
        }
        eprintln!("skip list: {id} listed ({})", reason.hint());
        if !reason.in_memory() {
            self.save();
        }
    }

    /// Lists `id` for `rest` seconds instead of its reason's time (at
    /// least that).
    pub fn add_for(&self, id: &str, reason: Reason, rest: u64) {
        self.insert(id, reason, Some(rest.max(reason.life())));
    }

    /// Lists `id` for exactly `rest` seconds, shorter or longer than its
    /// reason's time (a rest the other side names, such as a lock's expiry
    /// or a step operation's `later`; callers bound it).
    pub fn add_exactly(&self, id: &str, reason: Reason, rest: u64) {
        self.insert(id, reason, Some(rest));
    }

    pub fn len(&self) -> usize {
        self.entries.lock().unwrap().len()
    }

    /// Locks to ask for: the work wanted plus the listed objects (which may
    /// come first in the filter), at most [`MAX_LOCKS`].
    pub fn limit(&self, want: u32, cooling: u32) -> u32 {
        (want + cooling + self.len() as u32).min(MAX_LOCKS.max(want))
    }

    /// After a round of `granted` locks of which `listed` were on the list:
    /// true when the drone has to halt (a full window of listed objects,
    /// three rounds in a row). Then [`HALT`] is set and the line says why.
    pub fn after_round(&self, who: &str, granted: usize, listed: usize) -> bool {
        if granted < MAX_LOCKS as usize || listed < granted {
            self.full.store(0, Ordering::Relaxed);
            return false;
        }
        let n = self.full.fetch_add(1, Ordering::Relaxed) + 1;
        if n < FULL_ROUNDS {
            return false;
        }
        eprintln!("{who}: the filter offers only listed objects ({granted} locks, {n} rounds in a row; {}); stopping with exit code {HALTED}", self.summary());
        HALT.store(true, Ordering::Relaxed);
        true
    }

    /// Counts per reason, for a log line.
    pub fn summary(&self) -> String {
        let mut c: BTreeMap<Reason, usize> = BTreeMap::new();
        for e in self.entries.lock().unwrap().values() {
            *c.entry(e.reason).or_default() += 1;
        }
        c.iter().map(|(r, n)| format!("{n} {}", r.hint())).collect::<Vec<_>>().join(", ")
    }

    fn save(&self) {
        let Some(path) = &self.path else { return };
        let f = File {
            format: FORMAT,
            fingerprint: self.fingerprint.clone(),
            entries: self.entries.lock().unwrap().iter().filter(|(_, e)| !e.reason.in_memory()).map(|(k, e)| (k.clone(), *e)).collect(),
        };
        let tmp = path.with_extension("json.tmp");
        let ok = std::fs::write(&tmp, serde_json::to_vec(&f).unwrap_or_default()).and_then(|_| std::fs::rename(&tmp, path));
        if let Err(e) = ok {
            eprintln!("skip list {}: not written ({e}); kept in memory", path.display());
        }
    }
}

/// `ticket.invalid` per object and in a row, for the whole drone: twice in a
/// row on one object lists it; on [`i3cm_core_client::MAX_DENIED_IN_A_ROW`]
/// distinct objects without a success in between the drone stops.
#[derive(Default)]
pub struct TicketStreak {
    m: Mutex<(HashMap<String, u32>, HashSet<String>)>,
}

#[derive(Debug, PartialEq)]
pub struct Invalid {
    /// The second time in a row on this object.
    pub twice: bool,
    /// The limit of objects in a row is reached: stop the drone.
    pub stop: bool,
}

impl TicketStreak {
    pub fn invalid(&self, object: &str) -> Invalid {
        let mut g = self.m.lock().unwrap();
        // Objects seen once and never again would stay for the process's
        // life: past a bound the counts start again.
        if g.0.len() >= MAX_ENTRIES {
            g.0.clear();
        }
        let n = g.0.entry(object.to_string()).or_insert(0);
        *n += 1;
        let twice = *n >= 2;
        if twice {
            g.0.remove(object);
        }
        g.1.insert(object.to_string());
        Invalid { twice, stop: g.1.len() >= i3cm_core_client::MAX_DENIED_IN_A_ROW as usize }
    }

    /// A success: the run of objects starts again; this object's count too.
    pub fn ok(&self, object: &str) {
        let mut g = self.m.lock().unwrap();
        g.0.remove(object);
        g.1.clear();
    }
}

/// The process's streak (all threads, all modes).
pub static TICKETS: std::sync::LazyLock<TicketStreak> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("skip-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn the_list_survives_a_restart_and_a_new_setup_drops_frozen() {
        let d = dir("restart");
        let (f, w) = ("@dms:needsUnpack", "unpack");
        let s = SkipList::open(&d, f, w, Some("fp1"));
        s.add("o1", Reason::Frozen);
        s.add("o2", Reason::TicketInvalid);
        s.add("o3", Reason::NoDerive);
        let file = d.join(file_name(f, w));
        let text = std::fs::read_to_string(&file).unwrap();
        assert!(text.contains("o1") && text.contains("o2") && !text.contains("o3"), "derive missing stays in memory: {text}");
        let s = SkipList::open(&d, f, w, Some("fp1"));
        assert_eq!((s.reason("o1"), s.reason("o2"), s.reason("o3")), (Some(Reason::Frozen), Some(Reason::TicketInvalid), None));
        // the entry not read at start: nothing compared, nothing dropped, the stored fingerprint kept
        let s = SkipList::open(&d, f, w, None);
        assert_eq!((s.reason("o1"), s.reason("o2")), (Some(Reason::Frozen), Some(Reason::TicketInvalid)));
        assert!(std::fs::read_to_string(&file).unwrap().contains("fp1"));
        let s = SkipList::open(&d, f, w, Some("fp1"));
        assert_eq!(s.reason("o1"), Some(Reason::Frozen), "no flapping after a failed read");
        let s = SkipList::open(&d, f, w, Some("fp2"));
        assert_eq!((s.reason("o1"), s.reason("o2")), (None, Some(Reason::TicketInvalid)));
        // the file deleted: an empty list
        std::fs::remove_file(&file).unwrap();
        assert_eq!(SkipList::open(&d, f, w, Some("fp2")).len(), 0);
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn filters_that_read_alike_and_two_workers_do_not_share_a_file() {
        assert_ne!(file_name("@a:b", "w"), file_name("@a_b", "w"));
        assert_ne!(file_name("@a:b", "w1"), file_name("@a:b", "w2"));
        assert!(file_name("@dms:needsUnpack", "unpack").starts_with("skip-dms_needsUnpack-"));
        let d = dir("names");
        SkipList::open(&d, "@a:b", "w", Some("fp")).add("x", Reason::KeyTaken);
        assert_eq!(SkipList::open(&d, "@a_b", "w", Some("fp")).len(), 0);
        assert_eq!(SkipList::open(&d, "@a:b", "w2", Some("fp")).len(), 0);
        assert_eq!(SkipList::open(&d, "@a:b", "w", Some("fp")).reason("x"), Some(Reason::KeyTaken));
        // a file under the older name is taken over once; frozen entries go
        let old = d.join(old_file_name("@dms:x"));
        let at = now();
        std::fs::write(&old, format!(r#"{{"format":2,"fingerprint":"fp","entries":{{"k":{{"reason":"key_taken","at":{at}}},"f":{{"reason":"frozen","at":{at}}}}}}}"#)).unwrap();
        let s = SkipList::open(&d, "@dms:x", "w", Some("fp"));
        assert_eq!((s.reason("k"), s.reason("f")), (Some(Reason::KeyTaken), None));
        assert!(old.exists() && d.join(file_name("@dms:x", "w")).exists(), "the old file stays");
        // a second worker on the same filter takes it over as well
        assert_eq!(SkipList::open(&d, "@dms:x", "w2", Some("fp")).reason("k"), Some(Reason::KeyTaken));
        // once the new file is there, the old one is ignored
        s.add("n", Reason::KeyTaken);
        std::fs::write(&old, "{}").unwrap();
        assert_eq!(SkipList::open(&d, "@dms:x", "w", Some("fp")).reason("n"), Some(Reason::KeyTaken));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_probe_at_start_drops_frozen_when_the_object_thawed() {
        let m = crate::job::test_mock();
        let c = Client::new(&m.base(), "t");
        m.freeze("p1");
        let s = SkipList::in_memory();
        s.add("p1", Reason::Frozen);
        s.add("p2", Reason::KeyTaken);
        s.probe(&c, false);
        assert_eq!(s.reason("p1"), Some(Reason::Frozen), "still frozen: kept");
        m.unfreeze("p1");
        s.probe(&c, false);
        assert_eq!((s.reason("p1"), s.reason("p2")), (None, Some(Reason::KeyTaken)));
        // the switch on: frozen entries go without a request
        s.add("p3", Reason::Frozen);
        let before = m.log().len();
        s.probe(&c, true);
        assert_eq!((s.reason("p3"), m.log().len()), (None, before));
    }

    #[test]
    fn the_probe_keeps_frozen_on_trouble_and_drops_them_for_a_gone_object() {
        // a network error: nothing known, nothing dropped
        let mut far = Client::new("http://127.0.0.1:9", "t");
        far.backoff = std::time::Duration::ZERO;
        let s = SkipList::in_memory();
        s.add("p1", Reason::Frozen);
        s.probe(&far, false);
        assert_eq!(s.reason("p1"), Some(Reason::Frozen));
        // the object is gone: its entry and every frozen one go
        let m = crate::job::test_mock();
        m.answer("GET /v1/objects/p1", 404, r#"{"error_id":"object.not_found"}"#, false);
        s.add("p2", Reason::Frozen);
        s.add("p3", Reason::TicketInvalid);
        let mut c = Client::new(&m.base(), "t");
        c.backoff = std::time::Duration::ZERO;
        // whichever frozen entry is read, a gone one clears them all
        m.answer("GET /v1/objects/p2", 404, r#"{"error_id":"object.not_found"}"#, false);
        s.probe(&c, false);
        assert_eq!((s.reason("p1"), s.reason("p2"), s.reason("p3")), (None, None, Some(Reason::TicketInvalid)));
    }

    #[test]
    fn a_file_of_another_format_loses_all_entries() {
        let d = dir("format");
        let (f, w) = ("@dms:needsMdDocling", "docling");
        let file = d.join(file_name(f, w));
        let at = now();
        for head in ["", r#""format":1,"#] {
            std::fs::write(&file, format!(r#"{{{head}"fingerprint":"fp","entries":{{"k":{{"reason":"key_taken","at":{at}}},"t":{{"reason":"ticket_invalid","at":{at}}}}}}}"#)).unwrap();
            let s = SkipList::open(&d, f, w, Some("fp"));
            assert_eq!(s.len(), 0, "{head:?}: every entry goes, also key taken");
            let back: serde_json::Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
            assert_eq!(back["format"], 2, "the file is written anew with the format");
        }
        let s = SkipList::open(&d, f, w, Some("fp"));
        s.add("u", Reason::Unreadable);
        s.add("h", Reason::HashDiffers);
        let s = SkipList::open(&d, f, w, Some("fp"));
        assert_eq!((s.reason("u"), s.reason("h")), (Some(Reason::Unreadable), Some(Reason::HashDiffers)));
        assert_eq!((Reason::HashDiffers.life(), Reason::ContentChanging.life(), Reason::Unreadable.life(), Reason::BindingTwice.life(), Reason::TooManyImages.life(), Reason::NoRecord.life()), (PASSING, PASSING, DAY, DAY, DAY, DAY));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn resting_stays_in_memory_and_a_new_setup_drops_unreadable() {
        let d = dir("resting");
        let (f, w) = ("@dms:needsUnpack", "unpack");
        let file = d.join(file_name(f, w));
        let s = SkipList::open(&d, f, w, Some("fp"));
        s.add("u1", Reason::Stale);
        s.add("u2", Reason::LockHeld);
        s.add("u5", Reason::Gone);
        s.add("u3", Reason::HashDiffers);
        s.add("u4", Reason::Unreadable);
        let text = std::fs::read_to_string(&file).unwrap();
        assert!(!text.contains("u1") && !text.contains("u2") && !text.contains("u5") && text.contains("u3") && text.contains("u4"), "{text}");
        let s = SkipList::open(&d, f, w, Some("fp"));
        assert_eq!((s.reason("u1"), s.reason("u3"), s.reason("u4")), (None, Some(Reason::HashDiffers), Some(Reason::Unreadable)));
        let s = SkipList::open(&d, f, w, Some("fp-new"));
        assert_eq!((s.reason("u3"), s.reason("u4")), (Some(Reason::HashDiffers), None));
        assert!(Reason::Stale.rests() && Reason::LockHeld.rests() && Reason::Gone.rests() && !Reason::HashDiffers.rests());
        let m = SkipList::in_memory();
        m.entries.lock().unwrap().insert("r".into(), Entry { reason: Reason::Stale, at: now() - REST, life: None });
        assert_eq!(m.reason("r"), None, "a rest ends after ten minutes");
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_probe_of_records_reads_the_document() {
        let m = crate::job::test_mock();
        let mut c = Client::new(&m.base(), "t");
        c.backoff = std::time::Duration::ZERO;
        m.answer("GET /v1/objects/pr1", 200, r#"{"id":"pr1","parts":[{"type":"dms:UnpackRecord","attributes":{"documentId":"pa1"}}]}"#, false);
        m.freeze("pa1");
        let s = SkipList::in_memory();
        s.add("pr1", Reason::Frozen);
        s.probe_records(&c);
        assert_eq!(s.reason("pr1"), Some(Reason::Frozen), "still frozen: kept");
        assert!(m.log().iter().any(|l| l.starts_with("GET /v1/objects/pa1 ")), "the document is read: {:?}", m.log());
        m.unfreeze("pa1");
        s.probe_records(&c);
        assert_eq!(s.reason("pr1"), None);
        // an entry that names no record of a document goes by itself
        m.answer("GET /v1/objects/pr2", 200, r#"{"id":"pr2","frozen":true}"#, false);
        s.add("pr2", Reason::Frozen);
        s.add("pr3", Reason::KeyTaken);
        s.probe_records(&c);
        assert_eq!((s.reason("pr2"), s.reason("pr3")), (None, Some(Reason::KeyTaken)));
    }

    #[test]
    fn entries_expire() {
        let s = SkipList::in_memory();
        s.entries.lock().unwrap().insert("a".into(), Entry { reason: Reason::KeyTaken, at: now() - PASSING, life: None });
        s.entries.lock().unwrap().insert("b".into(), Entry { reason: Reason::Frozen, at: now() - PASSING, life: None });
        s.entries.lock().unwrap().insert("c".into(), Entry { reason: Reason::Frozen, at: now() - DAY, life: None });
        assert_eq!((s.reason("a"), s.reason("b"), s.reason("c")), (None, Some(Reason::Frozen), None));
    }

    #[test]
    fn only_a_full_window_three_times_halts() {
        let _halt = halt_guard();
        HALT.store(false, Ordering::Relaxed);
        let s = SkipList::in_memory();
        for _ in 0..5 {
            assert!(!s.after_round("t", 3, 3), "no work is no halt");
        }
        assert!(!s.after_round("t", 50, 50));
        assert!(!s.after_round("t", 50, 50));
        assert!(!s.after_round("t", 50, 49), "one object to work on");
        assert!(!s.after_round("t", 50, 50));
        assert!(!s.after_round("t", 50, 50));
        assert!(s.after_round("t", 50, 50));
        assert!(HALT.load(Ordering::Relaxed));
        HALT.store(false, Ordering::Relaxed);
        assert_eq!(s.limit(1, 0), 1);
        for i in 0..60 {
            s.add(&format!("x{i}"), Reason::Frozen);
        }
        assert_eq!(s.limit(1, 0), MAX_LOCKS);
    }

    #[test]
    fn the_fingerprint_follows_the_setup() {
        let me = serde_json::json!({"profiles": ["b", "a"]});
        let me2 = serde_json::json!({"profiles": ["a", "b"]});
        assert_eq!(fingerprint("f", "w", false, Some(&me)), fingerprint("f", "w", false, Some(&me2)));
        assert_ne!(fingerprint("f", "w", false, Some(&me)), fingerprint("f", "w", true, Some(&me)));
        assert_eq!(fingerprint("f", "w", false, None), None, "an entry not read is no setup");
        assert!(fingerprint("f", "w", false, Some(&serde_json::json!({}))).is_some());
    }

    #[test]
    fn ticket_invalid_twice_and_in_a_row() {
        let t = TicketStreak::default();
        assert_eq!(t.invalid("o1"), Invalid { twice: false, stop: false });
        assert_eq!(t.invalid("o1"), Invalid { twice: true, stop: false });
        t.ok("o2");
        for i in 0..i3cm_core_client::MAX_DENIED_IN_A_ROW - 1 {
            assert!(!t.invalid(&format!("p{i}")).stop);
        }
        assert!(t.invalid("last").stop);
    }

    #[test]
    fn add_exactly_honours_a_rest_shorter_than_the_reason_s_time() {
        let s = SkipList::in_memory();
        s.add_exactly("o1", Reason::Later, 5);
        let left = s.rest_left(&["o1".into()]).unwrap();
        assert!((2..=5).contains(&left), "{left}");
        // listed now, not back-dated: the oldest still go first
        let at = s.entries.lock().unwrap()["o1"].at;
        assert!(now().saturating_sub(at) <= 3, "{at}");
        assert_eq!(s.reason("o1"), Some(Reason::Later));
        // longer than the reason's time too (a lock that expires later)
        s.add_exactly("o2", Reason::LockHeld, REST + 300);
        let left = s.rest_left(&["o2".into()]).unwrap();
        assert!((REST + 297..=REST + 300).contains(&left), "{left}");
        // a rest of nothing has ended
        s.add_exactly("o3", Reason::Later, 0);
        assert_eq!(s.reason("o3"), None);
        assert!(Reason::Later.rests() && Reason::Later.in_memory());
    }
}
