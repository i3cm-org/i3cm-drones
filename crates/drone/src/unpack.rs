//! The unpack mode: archives of a dms filter (`@dms:needsUnpack`) become
//! parts of the archive.
//!
//! The filter hands out unpacking records (`dms:UnpackRecord`), not
//! archives. The drone locks the record, never the archive, reads the
//! record for the archive's id (`documentId`) and sends every operation with
//! `id` set to the archive, under the record's lock. An object from the
//! filter without `documentId` means a module older than records (or a
//! profile that may not read them): the lock goes back and the drone stops
//! (exit code 3).
//!
//! Per record, with its lock:
//! * the archive: its content hash, size and `frozen` (a frozen archive is
//!   unpacked like any other; the module makes loose parts of its files);
//! * how deep it lies: the `container` references upwards (where a level
//!   has none, its `containerOf`, the binding of a loose part); an archive
//!   with two archives above it is not unpacked (`archive.too_deep`), and the
//!   parts the archives above made, read from their records (reference end
//!   `unpackRecord`), count against the entries limit;
//! * the content, checked against its hash and extracted in a child process
//!   ([`crate::container`]);
//! * parts in groups of at most 50: uploads, then the parts op
//!   (`dms:addParts {id, parts: [{ticket, mediaType, path, size, sha256}],
//!   tool, toolVersion, contentHash}`) with the lock held; `sha256` is the
//!   bare hex hash of the part's bytes, `contentHash` the archive's
//!   `sha256:<hex>` as the object's metadata gave it (dms 0.6 requires it,
//!   0.5 takes it as an option and ignores `sha256`). dms 0.6 keeps a part
//!   of an earlier run with the same path and hash (`kept: true`) and
//!   replaces one with other bytes (`replaced`); an answer `partsMore: true`
//!   deleted parts of an earlier run and took nothing else: the same call
//!   goes again under a new key. Parts that exist already
//!   (`dms.duplicate_part`, 409, `params.existing`) are left out and the rest
//!   sent again. `version.changed`, `order.retry` and `tenant.busy` are repeated under the
//!   same lock. While the outermost archive of a nested one is still being
//!   unpacked (`partial`, or `dms.outermost_in_progress` before any part was
//!   sent), the lock goes back without a report;
//! * the done op (`dms:finishUnpack {id, outcome, tool, toolVersion, total,
//!   note?, md?, contentHash}`, never `mdplain`: dms cuts it from `md`); dms
//!   0.6 deletes the parts of earlier runs left over, 50 per call, and
//!   answers `partsMore: true` until the last: the same call goes again under
//!   a new key. The lock is held through these calls and released after the
//!   last answer. `ok`, and `skipped` after entries were read, carry the
//!   table of contents as `md`.
//!
//! `dms.content_changed` (the archive, or the content its record is on, is
//! not the one read) on either op: the lock goes back, nothing is reported,
//! the new content comes again; three in a row list the record for a while.
//!
//! A success with `done` (the archive is gone, its contents were removed
//! (`no_content`, dms 0.5.4), or any other mark) and the errors
//! `dms.no_content` (before dms 0.5.4) and `dms.not_an_archive` (a repeat
//! after `no_content`) end the record at once: nothing more is sent.
//! `dms.unpack_stale` (old parts are still to be cleared) and `lock.held`
//! (someone else holds the archive) let the record rest for ten minutes.
//!
//! Uploads that no op took are forgotten with a log line each. An archive
//! with parts is not offered again: once a parts op was taken, every way out
//! ends with the done op, as `skipped` with the reason if nothing better is
//! possible (`skipped` with `drone.interrupted`: `failed` is a broken archive). Before that, infrastructure errors release the lock only, and
//! the record comes again.

use crate::container::Extractor;
use crate::job::{drop_uploads, fail, infra_or_fail, is_stop, Keeper, Outcome, Step, DENIED, PASSING};
use crate::record::{attr, document_id, done_mark, first_ref, Pace, Quiet, Streak, HASH_MISMATCH, MISMATCHES};
use crate::skip::{Reason, SkipList, TICKETS};
use i3cm_core_client::{idempotency_key, Error, Granted, Reply};
use i3cm_token::Client;
use i3cm_tickets::redact;
use i3cm_unpack::{Kind, Limits, Outcome as O, Report};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct UnpackConfig {
    pub filter: String,
    pub events_filter: String,
    pub parts_op: String,
    pub done_op: String,
    pub ttl: u32,
    /// Reference end from a part to its archive.
    pub container_end: String,
    /// Reference end from a loose part to its frozen archive, followed where
    /// `container_end` is empty.
    pub container_of_end: String,
    /// Reference end from an archive to its unpacking record.
    pub record_end: String,
    /// Archives above at most; one deeper is not unpacked.
    pub max_depth: u32,
    pub limits: Limits,
    /// Parts per call of the parts op.
    pub batch: usize,
    pub extractor: Extractor,
    /// The module's limits for the whole tree of an outermost archive.
    pub tree_parts: u64,
    pub tree_bytes: u64,
    /// Records passed over (document unreadable, hash differs, `ticket.invalid`
    /// twice, `object.frozen`) or resting (`dms.unpack_stale`, `lock.held`).
    pub skip: std::sync::Arc<SkipList>,
    /// Whether the module answers queries in the parts op (dms 0.6.0-alpha.5
    /// and later); found out with the first call, kept for the process.
    pub asks: std::sync::Arc<Asks>,
}

/// Whether the parts op takes queries (entries without a ticket): unknown
/// until the first answer; an older dms refuses them once.
#[derive(Debug, Default)]
pub struct Asks(std::sync::atomic::AtomicU8);

// 0 (the default): not known yet, the next group asks.
const ASKS_YES: u8 = 1;
const ASKS_NO: u8 = 2;

impl Asks {
    /// Known not to take queries: every file is uploaded.
    #[cfg(test)]
    pub fn unsupported() -> Asks {
        Asks(std::sync::atomic::AtomicU8::new(ASKS_NO))
    }

    fn tried(&self) -> bool {
        self.0.load(Ordering::Relaxed) != ASKS_NO
    }

    /// Notes what the module answered; logs the mode once.
    fn set(&self, yes: bool) {
        let to = if yes { ASKS_YES } else { ASKS_NO };
        if self.0.swap(to, Ordering::Relaxed) != to {
            if yes {
                eprintln!("unpack: the parts op answers queries: only missing parts are uploaded");
            } else {
                eprintln!("unpack: the parts op takes no queries (dms before 0.6.0-alpha.5): every part is uploaded");
            }
        }
    }
}

impl UnpackConfig {
    pub fn new(filter: &str) -> UnpackConfig {
        UnpackConfig {
            filter: filter.into(),
            events_filter: String::new(),
            parts_op: "dms:addParts".into(),
            done_op: "dms:finishUnpack".into(),
            ttl: 600,
            container_end: "container".into(),
            container_of_end: "containerOf".into(),
            record_end: "unpackRecord".into(),
            max_depth: 2,
            limits: Limits::ARCHIVE,
            batch: 50,
            extractor: Extractor::child(Kind::Archive),
            tree_parts: 10_000,
            tree_bytes: 4 << 30,
            skip: Default::default(),
            asks: Default::default(),
        }
    }
}

fn split_op(op: &str) -> (&str, &str) {
    op.split_once(':').unwrap_or(("", op))
}

/// Where an archive lies.
struct Place {
    /// Archives above it.
    depth: u32,
    /// Parts the archives above made.
    above: u64,
    /// The outermost archive above is still being unpacked.
    outermost_partial: bool,
    /// Parts and bytes the tree of the outermost archive holds already;
    /// unknown when the outermost was not reached.
    tree_parts: Option<u64>,
    tree_bytes: Option<u64>,
}

/// The archive one level up: `container`, else `containerOf`. With both
/// (the module refuses that binding elsewhere), `container` wins.
fn up(o: &Value, cfg: &UnpackConfig, say: bool) -> Option<String> {
    let c = first_ref(o, &cfg.container_end);
    let co = first_ref(o, &cfg.container_of_end);
    if let (true, Some(c), Some(co)) = (say, &c, &co) {
        eprintln!("unpack: {} names both {} {c} and {} {co}; following {}", o["id"].as_str().unwrap_or("?"), cfg.container_end, cfg.container_of_end, cfg.container_end);
    }
    c.or(co)
}

/// One object with its references.
fn with_refs(client: &Client, id: &str) -> Result<Value, Error> {
    let r = client.post("/v1/objects/batch", &json!({"ids": [id], "references": true}), None)?;
    Ok(r.body["objects"][0].clone())
}

/// The unpacking record of an archive in an answer of `batch`, read. A
/// record that is missing or cannot be read counts as none: no parts, not
/// `partial`. Infrastructure and refusals for every object go up.
fn record_of(client: &Client, cfg: &UnpackConfig, archive: &Value) -> Result<Option<Value>, Error> {
    let Some(rec) = first_ref(archive, &cfg.record_end) else { return Ok(None) };
    match client.get(&format!("/v1/objects/{rec}")) {
        Ok(r) => Ok(Some(r.body)),
        Err(e @ Error::Infra(_)) => Err(e),
        Err(e) if is_stop(&e) => Err(e),
        Err(e) => {
            eprintln!("unpack: record {rec} of the archive above: {e}; counted as none", e = redact(&e.to_string()));
            Ok(None)
        }
    }
}

/// The archive's place: archives above it, the parts they made (from their
/// records), and whether the outermost is still being unpacked.
fn chain(client: &Client, cfg: &UnpackConfig, id: &str) -> Result<Place, Error> {
    let mut depth = 0;
    let mut entries = 0u64;
    let mut outermost_partial = false;
    let mut last: Option<Value> = None;
    let mut cur = with_refs(client, id)?;
    let mut outermost = false;
    while depth <= cfg.max_depth {
        let Some(parent) = up(&cur, cfg, true) else {
            outermost = true;
            break;
        };
        depth += 1;
        let p = with_refs(client, &parent)?;
        let rec = record_of(client, cfg, &p)?;
        let num = |a: &str| rec.as_ref().and_then(|r| attr(r, a)).and_then(Value::as_u64);
        entries += num("unpackParts").unwrap_or(0);
        // The last one read is the outermost (or the deepest looked at).
        outermost_partial = rec.as_ref().and_then(|r| attr(r, "unpackOutcome")).and_then(Value::as_str) == Some("partial");
        last = rec;
        cur = p;
    }
    // Ended at the depth limit: the last one read may still be the outermost.
    if !outermost && depth > 0 && up(&cur, cfg, false).is_none() {
        outermost = true;
    }
    // The counts of the tree stand only at the outermost archive's record.
    let tree = |a: &str| match (depth, outermost) {
        (0, _) => Some(0),
        (_, true) => Some(last.as_ref().and_then(|r| attr(r, a)).and_then(Value::as_u64).unwrap_or(0)),
        _ => None,
    };
    Ok(Place { depth, above: entries, outermost_partial, tree_parts: tree("unpackTreeParts"), tree_bytes: tree("unpackTreeBytes") })
}

/// The done op's body for a report.
fn done_body(id: &str, r: &Report, ids: &BTreeMap<String, String>) -> Value {
    use i3cm_unpack::EntryStatus as S;
    // dms: `ok` when every readable file is a part; a readable file left
    // out for its size or a limit makes it `skipped` (not completely).
    let left_out = r.entries.iter().any(|e| matches!(e.status, S::TooLarge | S::Limit));
    let outcome = match r.outcome {
        O::Partial if left_out => "skipped",
        O::Ok | O::Partial => "ok",
        O::Empty => "empty",
        O::Skipped => "skipped",
        O::Failed => "failed",
    };
    let mut b = json!({"id": id, "outcome": outcome, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "total": r.entries.len()});
    let mut note = crate::container::note(r);
    if r.outcome == O::Partial && left_out && r.reason.is_none() {
        note = format!("archive.limit; {note}");
    }
    if !note.is_empty() {
        b["note"] = json!(note);
    }
    // The module cuts `mdplain` from `md` itself and refuses it as a parameter.
    if outcome == "ok" || (outcome == "skipped" && !r.entries.is_empty()) {
        b["md"] = json!(crate::container::toc(r, &|name| ids.get(name).cloned()));
    }
    b
}

/// A busy answer, to be repeated after a while (the client reports these
/// as infrastructure, with the id in the text).
pub(crate) fn busy(e: &Error) -> bool {
    matches!(e, Error::Infra(m) if ["tenant.busy", "server.busy", "order.retry", "tenant.syncing"].iter().any(|b| m.contains(b)))
}

/// A refusal of the core before the op ran: its uploads are still ours.
/// (`server.busy` and 5xx may come from a gateway after all: left alone.)
pub(crate) fn not_run(e: &Error) -> bool {
    matches!(e, Error::Infra(m) if ["tenant.busy", "order.retry", "tenant.syncing"].iter().any(|b| m.contains(b)))
}

/// An op under the record's lock; `version.changed`, `order.retry` and
/// `tenant.busy`
/// (siblings of a nested archive write the outermost one too) are repeated
/// under the same lock, a few times.
fn op_locked(client: &Client, op_name: &str, body: &Value, key: &str, lock: &str, release: bool) -> Result<Reply, Error> {
    let (m, op) = split_op(op_name);
    let (mut n, mut lost) = (0u64, 0u64);
    let mut k = key.to_string();
    loop {
        match client.module_op(m, op, body, &k, Some((lock, release))) {
            // A refusal of the core's: the same body under a new key.
            Err(e) if n < 5 && e.error_id() == "version.changed" => {
                n += 1;
                k = format!("{key}-r{n}");
                std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 500 } * n));
            }
            // Busy (the client reports these as infrastructure, with the id in
            // the text): nothing was done, a new key, longer waits; the keeper
            // holds the lock meanwhile.
            Err(ref e) if n < 6 && busy(e) => {
                n += 1;
                k = format!("{key}-r{n}");
                std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 5000 } * n));
            }
            // A lost answer: the same key, so a done op is not done twice.
            Err(Error::Infra(_)) if lost < 3 => {
                lost += 1;
                std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 2000 } * lost));
            }
            r => return content_changed_done(r),
        }
    }
}

/// dms 0.6.0-alpha.5 answers a call on a record taken by a stale mark
/// `done: "content_changed"` (reset, nothing stored): settled like the
/// refusal `dms.content_changed` (no report, no pause, three in a row list
/// the record), not as a success and not as any other `done`.
fn content_changed_done(r: Result<Reply, Error>) -> Result<Reply, Error> {
    match r {
        Ok(rep) if rep.body.get("done").and_then(Value::as_str) == Some("content_changed") => Err(Error::Refused {
            status: 409,
            error_id: CONTENT_CHANGED.into(),
            description: "done: content_changed".into(),
            params: Value::Null,
            hint: String::new(),
        }),
        r => r,
    }
}

/// Most calls of one op that answers `partsMore` (each deletes up to 50
/// parts; a tree holds at most 10,000, parts inside replaced archives count).
const MORE_CALLS: u64 = 400;

/// An op under the record's lock that dms 0.6 may answer with `partsMore:
/// true` (it deleted parts of an earlier run and did nothing else): the same
/// body again under a new key until an answer without it (dms 0.5 never
/// sends it: one call). The lock stays held through the calls; with
/// `release` it is released after a last answer that is no `done` mark
/// (those release on their own way). The parts deleted on the way, and kept
/// (`partsKept`), are logged.
fn op_more(client: &Client, op_name: &str, body: &Value, key: &str, lock: &str, release: bool, record: &str) -> Result<Reply, Error> {
    let (mut deleted, mut calls) = (0u64, 0u64);
    loop {
        let k = if calls == 0 { key.to_string() } else { format!("{key}-more{calls}") };
        let res = op_locked(client, op_name, body, &k, lock, false);
        let more = matches!(&res, Ok(r) if r.body["partsMore"].as_bool() == Some(true));
        if let Ok(r) = &res {
            deleted += r.body["partsDeleted"].as_u64().unwrap_or(0);
        }
        if more && calls < MORE_CALLS {
            calls += 1;
            continue;
        }
        if let Ok(r) = &res {
            let kept = r.body["partsKept"].as_u64().unwrap_or(0);
            if deleted > 0 || kept > 0 {
                eprintln!("unpack: {record}: {op_name}: {deleted} parts of earlier content deleted in {} calls, {kept} frozen ones kept", calls + 1);
            }
            if more {
                // Still more after all those calls: the lock goes back, the
                // record comes again and goes on.
                return Err(Error::Infra(format!("{op_name}: still partsMore after {} calls", calls + 1)));
            }
            if release && done_mark(&res).is_none() {
                if let Err(e) = client.release_lock(lock) {
                    eprintln!("unpack: {record}: lock not released: {e}", e = redact(&e.to_string()));
                }
            }
        }
        return res;
    }
}

/// `dms.content_changed` in a row per record; the third lists it.
static CONTENT_CHANGES: std::sync::LazyLock<Streak> = std::sync::LazyLock::new(Default::default);

/// How an answer of the parts or the done op ends the record at once.
enum Settled {
    /// `done` (any mark) or `dms.no_content`: nothing more to do. True
    /// when the record may still be in the filter (a mark other than
    /// `document_gone`): it rests for a while.
    Gone(String, bool),
    /// `dms.unpack_stale`: old parts are still to be cleared; rest.
    Stale,
}

fn settled(r: &Result<Reply, Error>) -> Option<Settled> {
    if let Some(mark) = done_mark(r) {
        // `no_content` (dms 0.5.4: the contents were removed, the unpack
        // marks deleted) rests too, should the filter still offer it.
        let rest = mark != "document_gone";
        return Some(Settled::Gone(format!("done: {}", redact(&mark).chars().take(80).collect::<String>()), rest));
    }
    match r {
        Err(e) if e.error_id() == "dms.no_content" => Some(Settled::Gone("dms.no_content".into(), false)),
        // dms 0.5.4: a repeat after `done: "no_content"`. Settled; it rests,
        // so a record the filter still offers is not taken on every poll.
        Err(e) if e.error_id() == "dms.not_an_archive" => Some(Settled::Gone("dms.not_an_archive".into(), true)),
        Err(Error::Refused { status: 409, error_id, .. }) if error_id == "dms.unpack_stale" => Some(Settled::Stale),
        _ => None,
    }
}

fn is_held(r: &Result<Reply, Error>) -> bool {
    matches!(r, Err(e) if e.error_id() == "lock.held")
}

enum Batch {
    Done,
    /// The module refuses more parts (`dms.too_many_parts`).
    Full(String),
}

/// How the work on one record ended before the done op.
enum End {
    Step(Step),
    /// Nothing more to send (`done`, `dms.no_content`); true to rest.
    Gone(String, bool),
    /// The record rests for a while (`dms.unpack_stale`, `lock.held`).
    Rest(Reason, String),
    /// The content did not match its hash; its size.
    Mismatch(u64),
}

impl From<Step> for End {
    fn from(s: Step) -> End {
        End::Step(s)
    }
}

/// The record a job is about and its archive, as read under the lock.
struct Job<'a> {
    /// The record (locked) and its lock.
    grant: &'a Granted,
    /// The archive (`documentId`): `id` of every op.
    archive: String,
}

/// The line on the parts of earlier content a group kept: those the query
/// found there (`asked`) and those the parts op kept for an upload
/// (`uploaded`), with the parts it replaced; none if nothing was kept or
/// replaced.
fn kept_line(record: &str, asked: usize, uploaded: usize, replaced: u64) -> Option<String> {
    if asked + uploaded == 0 && replaced == 0 {
        return None;
    }
    let how = if asked > 0 { format!(" ({asked} found by asking)") } else { String::new() };
    Some(format!("unpack: {record}: {} parts of earlier content kept{how}, {replaced} replaced", asked + uploaded))
}

/// What the query of a group left to upload.
enum Asked {
    /// The files to upload, and how many parts the module had already
    /// (confirmed by the query: parts of earlier content kept).
    Upload(Vec<usize>, usize),
    /// The module refuses more parts (`dms.too_many_parts`).
    Full(String),
}

/// Asks the module which files of a group it has (entries without a ticket,
/// dms 0.6.0-alpha.5): those it has go into `ids`; the rest is to upload.
/// An older dms refuses the query (`dms.bad_params`, `param` `ticket`,
/// nothing written): then, and from then on, every file is uploaded.
#[allow(clippy::too_many_arguments)]
fn ask(client: &Client, cfg: &UnpackConfig, job: &Job, hash: &str, r: &Report, which: &[usize], n: usize, ids: &mut BTreeMap<String, String>, asked: &mut Vec<Value>) -> Result<Asked, End> {
    if !cfg.asks.tried() {
        return Ok(Asked::Upload(which.to_vec(), 0));
    }
    let record = &job.grant.object;
    // Only a file with its hash can be asked for.
    let (mut asking, mut upload): (Vec<usize>, Vec<usize>) = which.iter().partition(|&&i| r.entries[i].sha256.as_deref().is_some_and(|h| h.len() == 64));
    for round in 0..3 {
        if asking.is_empty() {
            return Ok(Asked::Upload(upload, 0));
        }
        let parts: Vec<Value> = asking
            .iter()
            .map(|&i| {
                let e = &r.entries[i];
                json!({"path": e.name, "sha256": e.sha256.as_deref().unwrap_or("").to_ascii_lowercase(), "size": e.size, "mediaType": e.media_type})
            })
            .collect();
        let k = idempotency_key(&["unpack", &job.archive, &job.grant.lock, "ask", &n.to_string(), &round.to_string()]);
        let body = json!({"id": job.archive, "parts": &parts, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "contentHash": hash});
        let res = op_more(client, &cfg.parts_op, &body, &k, &job.grant.lock, false, record);
        match settled(&res) {
            Some(Settled::Gone(why, rest)) => return Err(End::Gone(why, rest)),
            Some(Settled::Stale) => return Err(End::Rest(Reason::Stale, format!("{}: dms.unpack_stale", cfg.parts_op))),
            None => {}
        }
        if is_held(&res) {
            return Err(End::Rest(Reason::LockHeld, format!("{}: lock.held", cfg.parts_op)));
        }
        match res {
            Ok(reply) => {
                cfg.asks.set(true);
                // Only the paths asked for count; the query entry of each
                // part confirmed is kept for a later finish (it is asked
                // for again under that finish's lock).
                let entries: BTreeMap<&str, &Value> = parts.iter().filter_map(|p| p["path"].as_str().map(|n| (n, p))).collect();
                let mut answered = std::collections::BTreeSet::new();
                let mut kept = 0usize;
                for p in reply.body["parts"].as_array().into_iter().flatten() {
                    let Some(path) = p["path"].as_str() else { continue };
                    let Some(entry) = entries.get(path) else { continue };
                    if p["needsUpload"].as_bool() == Some(true) {
                        continue;
                    }
                    if let Some(id) = p["id"].as_str() {
                        if answered.insert(path.to_string()) {
                            ids.insert(path.into(), id.into());
                            asked.push((*entry).clone());
                            kept += 1;
                        }
                    }
                }
                // needsUpload, and (defensively) any file the answer left out
                upload.extend(asking.iter().filter(|&&i| !answered.contains(&r.entries[i].name)));
                eprintln!("unpack: {record}: group {n}: {kept} parts there already, {} to upload", upload.len());
                return Ok(Asked::Upload(upload, kept));
            }
            Err(Error::Refused { status: 400, ref error_id, ref params, .. }) if error_id == "dms.bad_params" && params["param"].as_str() == Some("ticket") => {
                cfg.asks.set(false);
                upload.extend(asking);
                return Ok(Asked::Upload(upload, 0));
            }
            Err(Error::Refused { status: 409, ref error_id, ref params, .. }) if error_id == "dms.duplicate_part" => {
                // Paths the archive has with other bytes in this run (or
                // frozen): as for an upload, they are its parts already.
                let known = existing(params, ids);
                let (dup, rest): (Vec<usize>, Vec<usize>) = asking.into_iter().partition(|&i| known.contains(&r.entries[i].name));
                if dup.is_empty() {
                    return Err(Step::Fail(fail("dms.duplicate_part", "the parts op names duplicates outside this group")).into());
                }
                asking = rest;
            }
            Err(e) => {
                return match refusal(cfg, record, e)? {
                    Batch::Full(d) => Ok(Asked::Full(d)),
                    Batch::Done => unreachable!("a refusal is never done"),
                };
            }
        }
    }
    Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))).into())
}

/// The parts `dms.duplicate_part` names (`params.existing`), with their ids
/// noted in `ids`.
fn existing(params: &Value, ids: &mut BTreeMap<String, String>) -> std::collections::BTreeSet<String> {
    let mut known = std::collections::BTreeSet::new();
    for p in params["existing"].as_array().into_iter().flatten() {
        if let Some(path) = p["path"].as_str() {
            known.insert(path.to_string());
            if let Some(id) = p["id"].as_str() {
                ids.insert(path.into(), id.into());
            }
        }
    }
    known
}

/// A refusal of the parts op (no tickets left to count): how the group ends.
fn refusal(cfg: &UnpackConfig, record: &str, e: Error) -> Result<Batch, End> {
    if e.error_id() == "object.frozen" {
        return Err(Step::Infra(FROZEN.into()).into());
    }
    if i3cm_core_client::is_ticket_invalid(&e) {
        let t = TICKETS.invalid(record);
        if t.twice {
            cfg.skip.add(record, Reason::TicketInvalid);
        }
        if t.stop {
            return Err(Step::Stop(format!("ticket.invalid on {} archives in a row", i3cm_core_client::MAX_DENIED_IN_A_ROW)).into());
        }
    }
    if matches!(e.error_id(), "dms.outermost_in_progress" | "dms.outermost_not_unpacked" | "dms.archive_waiting" | "dms.container_in_progress") {
        return Err(Step::Infra(format!("{}: an archive above is still being unpacked ({})", cfg.parts_op, e.error_id())).into());
    }
    // New content under the archive: dms dropped the parts; nothing to report.
    if e.error_id() == "dms.content_changed" {
        return Err(Step::Infra(format!("{CONTENT_CHANGED}: {}", cfg.parts_op)).into());
    }
    if e.error_id() == "dms.too_many_parts" {
        return Ok(Batch::Full(match &e {
            Error::Refused { description, .. } => redact(description),
            _ => String::new(),
        }));
    }
    let what = if i3cm_core_client::is_denied(&e) { format!("{} refused: the profile probably lacks derive on the archive or write on the record", cfg.parts_op) } else { cfg.parts_op.clone() };
    Err(infra_or_fail(e, &what).into())
}

/// Sends one group of parts; fills `ids` with the parts made or found.
/// Asks first (dms 0.6.0-alpha.5), so only the files the archive lacks are
/// uploaded; nothing is staged before that is known.
#[allow(clippy::too_many_arguments)]
fn send_batch(client: &Client, cfg: &UnpackConfig, job: &Job, hash: &str, r: &Report, out: &Path, which: &[usize], n: usize, ids: &mut BTreeMap<String, String>, asked: &mut Vec<Value>) -> Result<Batch, End> {
    let (which, there) = match ask(client, cfg, job, hash, r, which, n, ids, asked)? {
        Asked::Upload(w, there) => (w, there),
        Asked::Full(d) => return Ok(Batch::Full(d)),
    };
    let record = &job.grant.object;
    if which.is_empty() {
        if let Some(line) = kept_line(record, there, 0, 0) {
            eprintln!("{line}");
        }
        return Ok(Batch::Done);
    }
    let mut ups = crate::job::upload_entries(client, "unpack", r, out, &which)?;
    for round in 0..3 {
        if ups.is_empty() {
            if let Some(line) = kept_line(record, there, 0, 0) {
                eprintln!("{line}");
            }
            return Ok(Batch::Done);
        }
        let parts: Vec<Value> = ups
            .iter()
            .map(|(i, u)| {
                let e = &r.entries[*i];
                let mut p = json!({"ticket": u.ticket.as_str(), "mediaType": e.media_type, "path": e.name, "size": e.size});
                // The bare hex hash the upload was checked against: dms 0.6
                // keeps a part of an earlier run with the same bytes.
                if let Some(h) = e.sha256.as_deref() {
                    p["sha256"] = json!(h.to_ascii_lowercase());
                }
                p
            })
            .collect();
        let k = idempotency_key(&["unpack", &job.archive, &job.grant.lock, "parts", &n.to_string(), &round.to_string()]);
        let mut body = json!({"id": job.archive, "parts": parts, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION});
        body["contentHash"] = json!(hash);
        let res = op_more(client, &cfg.parts_op, &body, &k, &job.grant.lock, false, record);
        // Settled, or resting: the tickets of the group were not taken.
        match settled(&res) {
            Some(Settled::Gone(why, rest)) => {
                drop_uploads("unpack", &format!("{} {why}", cfg.parts_op), ups.iter().map(|(_, u)| u.size));
                return Err(End::Gone(why, rest));
            }
            Some(Settled::Stale) => {
                drop_uploads("unpack", &format!("{} dms.unpack_stale", cfg.parts_op), ups.iter().map(|(_, u)| u.size));
                return Err(End::Rest(Reason::Stale, format!("{}: dms.unpack_stale", cfg.parts_op)));
            }
            None => {}
        }
        if is_held(&res) {
            drop_uploads("unpack", &format!("{} lock.held", cfg.parts_op), ups.iter().map(|(_, u)| u.size));
            return Err(End::Rest(Reason::LockHeld, format!("{}: lock.held", cfg.parts_op)));
        }
        match res {
            Ok(reply) => {
                let mut kept = std::collections::BTreeSet::new();
                for p in reply.body["parts"].as_array().into_iter().flatten() {
                    if let (Some(path), Some(id)) = (p["path"].as_str(), p["id"].as_str()) {
                        ids.insert(path.into(), id.into());
                        if p["kept"].as_bool() == Some(true) {
                            kept.insert(path.to_string());
                        }
                    }
                }
                // dms took no bytes for a kept part: its ticket is not ours
                // to count any more (the pinned client cannot give it back;
                // it expires in the core).
                drop_uploads("unpack", &format!("{} kept the part of an earlier run", cfg.parts_op), ups.iter().filter(|(i, _)| kept.contains(&r.entries[*i].name)).map(|(_, u)| u.size));
                let replaced = reply.body["replaced"].as_u64().unwrap_or(0);
                if let Some(line) = kept_line(record, there, kept.len(), replaced) {
                    eprintln!("{line}");
                }
                return Ok(Batch::Done);
            }
            Err(Error::Refused { status: 409, ref error_id, ref params, .. }) if error_id == "dms.duplicate_part" => {
                let known = existing(params, ids);
                let (dup, rest): (Vec<_>, Vec<_>) = ups.into_iter().partition(|(i, _)| known.contains(&r.entries[*i].name));
                if dup.is_empty() {
                    // Nothing named that this group holds: not a state to repeat.
                    drop_uploads("unpack", "dms.duplicate_part outside the group", rest.iter().map(|(_, u)| u.size));
                    return Err(Step::Fail(fail("dms.duplicate_part", "the parts op names duplicates outside this group")).into());
                }
                drop_uploads("unpack", "dms.duplicate_part", dup.iter().map(|(_, u)| u.size));
                ups = rest;
            }
            Err(e) => {
                // Refused, or busy (nothing done): the uploads are still ours.
                let refused = (matches!(&e, Error::Refused { .. } | Error::Auth { .. }) && e.error_id() != "idempotency.in_progress") || not_run(&e);
                if refused {
                    drop_uploads("unpack", &format!("{} refused", cfg.parts_op), ups.iter().map(|(_, u)| u.size));
                }
                return refusal(cfg, record, e);
            }
        }
    }
    drop_uploads("unpack", "repeated duplicates", ups.iter().map(|(_, u)| u.size));
    Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))).into())
}

/// The archive as read for a job.
struct Archive {
    id: String,
    /// `sha256:<hex>` of the content.
    hash: String,
    size: u64,
}

/// The outcome of a step that read an object.
fn outcome_of(s: Step) -> Outcome {
    match s {
        Step::Infra(m) => Outcome::Infra(m),
        Step::Stop(m) => Outcome::Stop(m),
        Step::Fail(f) => Outcome::Infra(format!("{}: {}", f.error_id, f.description)),
    }
}

/// Reads the record and then its archive. Every way out releases the lock.
fn resolve(client: &Client, cfg: &UnpackConfig, job: &Granted) -> Result<Archive, Outcome> {
    let release = || {
        let _ = client.release_lock(&job.lock);
    };
    let rec = match client.get(&format!("/v1/objects/{}", job.object)) {
        Ok(r) => r.body,
        Err(Error::Refused { status: 404, .. }) => {
            release();
            eprintln!("unpack: record {} is gone", job.object);
            // A filter that lags behind would hand it out again at once.
            cfg.skip.add(&job.object, Reason::Gone);
            return Err(Outcome::Skipped("record gone".into()));
        }
        Err(e) => {
            release();
            return Err(outcome_of(infra_or_fail(e, "record")));
        }
    };
    let Some(id) = document_id(&rec) else {
        release();
        if let Some(bad) = attr(&rec, "documentId").filter(|v| !v.is_null()) {
            eprintln!("unpack: record {}: documentId {} is no object id", job.object, redact(&bad.to_string()).chars().take(80).collect::<String>());
            cfg.skip.add(&job.object, Reason::Unreadable);
            return Err(Outcome::Skipped("documentId is no object id".into()));
        }
        return Err(Outcome::Stop(format!("{} from {} names no documentId: the module is older than its unpacking records, or the profile lacks read on the record", job.object, cfg.filter)));
    };
    let meta = match client.get(&format!("/v1/objects/{id}")) {
        Ok(r) => r.body,
        Err(Error::Refused { status: 404, .. }) => {
            release();
            eprintln!("unpack: record {}: archive {id} deleted or not readable (read right?)", job.object);
            cfg.skip.add(&job.object, Reason::Unreadable);
            return Err(Outcome::Skipped("document deleted or not readable".into()));
        }
        Err(e) => {
            release();
            return Err(outcome_of(infra_or_fail(e, "archive")));
        }
    };
    // Without the content's hash there is no `contentHash`: nothing to do.
    let Some(hash) = meta["content"]["sha256"].as_str().filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit())).map(|h| format!("sha256:{}", h.to_ascii_lowercase())) else {
        release();
        eprintln!("unpack: record {}: archive {id} has no valid content hash (no content?); listed", job.object);
        cfg.skip.add(&job.object, Reason::Unreadable);
        return Err(Outcome::Skipped("archive without a content hash".into()));
    };
    // Read for the log only: a frozen archive is unpacked like any other.
    if meta["frozen"].as_bool() == Some(true) {
        eprintln!("unpack: record {}: archive {id} is frozen; its files become loose parts", job.object);
    }
    Ok(Archive { id, hash, size: meta["content"]["size"].as_u64().unwrap_or(0) })
}

/// Works on one locked record.
pub fn run_one(client: &Client, cfg: &UnpackConfig, work: &Path, job: &Granted) -> Outcome {
    let (o, mismatch) = run_record(client, cfg, work, job);
    if !mismatch {
        HASH_MISMATCH.clear(&job.object);
    }
    if settles(&o) {
        CONTENT_CHANGES.clear(&job.object);
    }
    o
}

/// An outcome that ends the work on a record for now (done, failed,
/// skipped, a retry reported, or resting): `dms.content_changed` in a row
/// counts again from there. Infrastructure trouble and new content do not.
fn settles(o: &Outcome) -> bool {
    match o {
        Outcome::Infra(m) => m.starts_with(RESTING),
        _ => true,
    }
}

/// Works on one locked record; true with a content that did not match.
fn run_record(client: &Client, cfg: &UnpackConfig, work: &Path, grant: &Granted) -> (Outcome, bool) {
    if !is_id(&grant.object) {
        let _ = client.release_lock(&grant.lock);
        return (Outcome::Infra(format!("not an object id: {:?}", grant.object.chars().take(80).collect::<String>())), false);
    }
    let record = grant.object.as_str();
    let _keeper = Keeper::start(client.clone(), grant.lock.clone(), cfg.ttl);
    let archive = match resolve(client, cfg, grant) {
        Ok(a) => a,
        Err(o) => return (o, false),
    };
    let job = Job { grant, archive: archive.id.clone() };
    let dir = work.join(format!("unpack-{record}"));
    let _ = std::fs::remove_dir_all(&dir);
    // A parts op was taken: from here on the archive ends with the done op.
    // (A first one whose answer was lost even after repeats counts as not
    // taken; the done op would most likely not get through either.)
    let mut sent = false;
    // Query entries of parts confirmed in this run: a kept finish carries
    // them, to ask for them again under its own lock.
    let mut asked: Vec<Value> = Vec::new();
    // The content's hash as read when the archive was taken: with every
    // call, so new content in between is not taken for the old.
    let hash = archive.hash.clone();
    let r = (|| -> Result<Value, End> {
        let Place { depth, above, outermost_partial, tree_parts, tree_bytes } = chain(client, cfg, &job.archive).map_err(|e| infra_or_fail(e, "references"))?;
        if depth > 0 && outermost_partial && depth < cfg.max_depth {
            return Err(Step::Infra("the outermost archive is still being unpacked; later".into()).into());
        }
        if depth >= cfg.max_depth {
            let r = Report::skipped("archive", "archive.too_deep", format!("{depth} archives above this one"));
            return Ok(done_body(&job.archive, &r, &BTreeMap::new()));
        }
        // What the levels above and the whole tree used already is not given
        // again; counts of a tree whose outermost archive was not reached
        // are unknown and left to the module.
        let (tree_parts, tree_bytes) = (tree_parts.unwrap_or(0), tree_bytes.unwrap_or(0));
        let mut limits = cfg.limits;
        limits.max_entries = limits.max_entries.saturating_sub(above).min(cfg.tree_parts.saturating_sub(tree_parts));
        limits.max_total = limits.max_total.min(cfg.tree_bytes.saturating_sub(tree_bytes));
        limits.max_entry = limits.max_entry.min(limits.max_total);
        if limits.max_entries == 0 || limits.max_total == 0 {
            let r = Report::skipped("archive", "archive.limit", format!("the archives above made {above} parts, the tree holds {tree_parts} parts and {tree_bytes} bytes"));
            return Ok(done_body(&job.archive, &r, &BTreeMap::new()));
        }
        // The archive itself: at most what one archive may unpack to.
        if archive.size > cfg.limits.max_total {
            let r = Report::skipped("archive", "archive.limit", format!("the archive itself has {} bytes", archive.size));
            return Ok(done_body(&job.archive, &r, &BTreeMap::new()));
        }
        let out = dir.join("out");
        std::fs::create_dir_all(&out).map_err(|e| Step::Infra(format!("work dir: {e}")))?;
        let input = dir.join("archive");
        {
            let f = std::fs::File::create(&input).map_err(|e| Step::Infra(format!("work file: {e}")))?;
            let mut w = Capped { inner: f, left: cfg.limits.max_total, over: false, hash: <sha2::Sha256 as sha2::Digest>::new(), size: 0 };
            let res = client.download(&job.archive, &mut w);
            if w.over {
                let r = Report::skipped("archive", "archive.limit", "the archive itself is larger than the limit");
                return Ok(done_body(&job.archive, &r, &BTreeMap::new()));
            }
            res.map_err(|e| infra_or_fail(e, "content"))?;
            // The content changed between the read and the download.
            let got = format!("sha256:{}", i3cm_unpack::hex(&sha2::Digest::finalize(w.hash)));
            if hash != got {
                let _ = std::fs::remove_file(&input);
                return Err(End::Mismatch(w.size));
            }
        }
        let mut r = cfg.extractor.run(Kind::Archive, &input, &out, limits);
        let _ = std::fs::remove_file(&input);
        if r.outcome == O::Failed && r.reason.as_deref() == Some("unpack.start") {
            return Err(Step::Infra(crate::container::note(&r)).into());
        }
        let files: Vec<usize> = (0..r.entries.len()).filter(|&i| r.entries[i].file.is_some()).collect();
        let mut ids = BTreeMap::new();
        let mut noted = 0usize;
        for (n, group) in files.chunks(cfg.batch.max(1)).enumerate() {
            let res = send_batch(client, cfg, &job, &hash, &r, &out, group, n, &mut ids, &mut asked);
            // Parts made or confirmed (`existing`): the archive has parts now.
            // The kept finish names the parts confirmed so far.
            if !ids.is_empty() && (!sent || asked.len() != noted) {
                sent = true;
                noted = asked.len();
                keep_pending(work, record, &with_asked(interrupted(&job.archive, Some(&hash), "the drone ended while sending parts"), &asked));
            }
            match res? {
                Batch::Done => {}
                Batch::Full(d) => {
                    r.outcome = O::Skipped;
                    r.reason = Some("archive.limit".into());
                    r.notes.push(format!("the module takes no more parts: {d}"));
                    break;
                }
            }
            eprintln!("unpack: {record} parts {}/{}", ids.len(), files.len());
            for &i in group {
                if let Some(f) = &r.entries[i].file {
                    let _ = std::fs::remove_file(out.join(f));
                }
            }
        }
        Ok(done_body(&job.archive, &r, &ids))
    })();
    let _ = std::fs::remove_dir_all(&dir);
    let release = || {
        if let Err(e) = client.release_lock(&grant.lock) {
            eprintln!("unpack: {record}: lock not released: {e}", e = redact(&e.to_string()));
        }
    };
    let finish = |body: &Value, try_: &str| op_more(client, &cfg.done_op, body, &idempotency_key(&["unpack", &job.archive, &grant.lock, "finish", try_]), &grant.lock, true, record);
    // dms: `failed` is a broken archive; one with parts that could not be
    // finished is `skipped` with the reason, which closes the attempt.
    let closing = if sent { "skipped" } else { "failed" };
    let mut body = match r {
        Ok(b) => b,
        Err(End::Gone(why, rest)) => {
            drop_pending(work, record);
            release();
            if rest {
                cfg.skip.add(record, Reason::Gone);
            }
            eprintln!("unpack: {record}: archive {} settled ({why}); nothing more sent", job.archive);
            return (Outcome::Done, false);
        }
        Err(End::Rest(reason, why)) => {
            // After `lock.held`, a finish kept after parts stays for later.
            if reason == Reason::Stale {
                drop_pending(work, record);
            }
            release();
            cfg.skip.add(record, reason);
            return (Outcome::Infra(format!("{RESTING}{why}")), false);
        }
        Err(End::Mismatch(size)) => {
            release();
            let n = HASH_MISMATCH.bump(record);
            let line = format!("archive {} downloaded with another hash than read ({size} bytes; {n} in a row)", job.archive);
            eprintln!("unpack: {record}: {line}");
            if n >= MISMATCHES {
                HASH_MISMATCH.clear(record);
                cfg.skip.add(record, Reason::HashDiffers);
            }
            return (Outcome::Infra(line), true);
        }
        Err(End::Step(Step::Infra(m))) if m == FROZEN => {
            drop_pending(work, record);
            release();
            cfg.skip.add(record, Reason::Frozen);
            return (Outcome::Skipped("frozen".into()), false);
        }
        Err(End::Step(Step::Infra(m))) if m.starts_with(CONTENT_CHANGED) => {
            drop_pending(work, record);
            release();
            return (content_changed(cfg, record, m), false);
        }
        Err(End::Step(Step::Infra(m))) | Err(End::Step(Step::Stop(m))) if sent => {
            eprintln!("unpack: {record}: stopped after parts were sent: {m}", m = redact(&m));
            interrupted(&job.archive, Some(&hash), &m)
        }
        Err(End::Step(Step::Infra(m))) => {
            release();
            return (Outcome::Infra(m), false);
        }
        Err(End::Step(Step::Stop(m))) => {
            release();
            return (Outcome::Stop(m), false);
        }
        Err(End::Step(Step::Fail(f))) => json!({"id": job.archive, "outcome": closing, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "note": format!("{}: {}", f.error_id, f.description).chars().take(2000).collect::<String>()}),
    };
    if let Some(o) = body.as_object_mut() {
        o.entry("contentHash").or_insert_with(|| json!(hash));
    }
    let mut res = finish(&body, "1");
    // Refused for good (not a 409 of a closed attempt): once more without
    // the table of contents, then as failed, so the archive does not come
    // round again and again.
    let permanent = |r: &Result<Reply, Error>| settled(r).is_none() && matches!(r, Err(Error::Refused { status, error_id, .. }) if *status != 409 && !PASSING.contains(&error_id.as_str()));
    if permanent(&res) && body.get("md").is_some() {
        eprintln!("unpack: {record}: {} refused with the table of contents: {}", cfg.done_op, res.as_ref().err().map(|e| redact(&e.to_string())).unwrap_or_default());
        if let Some(o) = body.as_object_mut() {
            o.remove("md");
        }
        res = finish(&body, "2");
    }
    // Unless the body is that last one already (its note says `drone.`).
    let minimal = |b: &Value| b["note"].as_str().is_some_and(|n| n.starts_with("drone."));
    if permanent(&res) && !minimal(&body) {
        let why = res.as_ref().err().map(|e| redact(&e.to_string())).unwrap_or_default();
        body = json!({"id": job.archive, "outcome": closing, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "note": format!("drone.finish_refused: {why}").chars().take(2000).collect::<String>()});
        body["contentHash"] = json!(hash);
        res = finish(&body, "3");
    }
    // With parts, never give up on the finish: repeat while the keeper holds
    // the lock; if that is not enough, keep the finish for later.
    let closed = |r: &Result<Reply, Error>| matches!(r, Err(Error::Refused { status: 409, error_id, .. }) if !PASSING.contains(&error_id.as_str()));
    let mut extra = 0u64;
    while sent && res.is_err() && settled(&res).is_none() && !permanent(&res) && !closed(&res) && extra < FINISH_REPEATS {
        extra += 1;
        eprintln!("unpack: {record}: {} not through ({}); again", cfg.done_op, res.as_ref().err().map(|e| redact(&e.to_string())).unwrap_or_default());
        std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 10_000 } * extra.min(6)));
        res = finish(&body, &format!("x{extra}"));
    }
    // Other content than the one read: nothing reported, the new content
    // comes again (the parts stored stay until the next run reconciles them).
    if matches!(&res, Err(e) if e.error_id() == CONTENT_CHANGED) {
        drop_pending(work, record);
        release();
        return (content_changed(cfg, record, format!("{CONTENT_CHANGED}: {}", cfg.done_op)), false);
    }
    // `done` comes before the outcome the body named.
    match settled(&res) {
        Some(Settled::Gone(why, rest)) => {
            drop_pending(work, record);
            release();
            if rest {
                cfg.skip.add(record, Reason::Gone);
            }
            eprintln!("unpack: {record}: archive {} settled on {} ({why})", job.archive, cfg.done_op);
            return (Outcome::Done, false);
        }
        Some(Settled::Stale) => {
            drop_pending(work, record);
            release();
            cfg.skip.add(record, Reason::Stale);
            return (Outcome::Infra(format!("{RESTING}{}: dms.unpack_stale", cfg.done_op)), false);
        }
        None => {}
    }
    if sent && res.is_err() && !permanent(&res) && !closed(&res) {
        keep_pending(work, record, &with_asked(body.clone(), &asked));
    } else {
        drop_pending(work, record);
    }
    if is_held(&res) {
        release();
        cfg.skip.add(record, Reason::LockHeld);
        return (Outcome::Infra(format!("{RESTING}{}: lock.held", cfg.done_op)), false);
    }
    let outcome = body["outcome"].as_str().unwrap_or("").to_string();
    let o = match res {
        Ok(_) if outcome == "failed" || body["note"].as_str().is_some_and(|n| n.starts_with("drone.")) => Outcome::Failed(body["note"].as_str().unwrap_or("").split([';', ':']).next().unwrap_or("").to_string()),
        Ok(_) => Outcome::Done,
        Err(Error::Refused { status: 409, ref error_id, .. }) if !PASSING.contains(&error_id.as_str()) => {
            release();
            Outcome::Done
        }
        Err(e) if is_stop(&e) => {
            release();
            Outcome::Stop(format!("{}: {}", cfg.done_op, redact(&e.to_string())))
        }
        Err(e) => {
            release();
            let denied = if i3cm_core_client::is_denied(&e) { DENIED } else { "" };
            Outcome::Infra(format!("{denied}{}: {}", cfg.done_op, redact(&e.to_string())))
        }
    };
    (o, false)
}

/// dms.content_changed on a parts or the done op: the lock goes back,
/// nothing reported.
const CONTENT_CHANGED: &str = "dms.content_changed";

/// After `dms.content_changed` (the lock is back already): the third in a
/// row lists the record for a while, as the renderer does.
fn content_changed(cfg: &UnpackConfig, record: &str, m: String) -> Outcome {
    if CONTENT_CHANGES.bump(record) >= MISMATCHES {
        CONTENT_CHANGES.clear(record);
        eprintln!("unpack: {record}: the archive's content changed {MISMATCHES} times in a row; left out for a while");
        cfg.skip.add(record, Reason::ContentChanging);
    }
    Outcome::Infra(m)
}

/// `object.frozen` on an op: the record is listed.
const FROZEN: &str = "object frozen";

/// Prefix of an infrastructure outcome after which the record rests: no
/// pause before the next one.
const RESTING: &str = "resting: ";

/// Extra tries of a finish after parts (about 7 minutes in all).
const FINISH_REPEATS: u64 = 10;

/// An object id as the core gives them: letters, digits, `-`.
pub(crate) fn is_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Finishes kept for later, one file per record (a name no object id can
/// have: ids have no dot).
fn pending_dir(work: &Path) -> std::path::PathBuf {
    work.join("pending.unpack-rec")
}

/// Where builds before records kept finishes, named after the archive.
/// Never touched: listed at start for the operator.
fn old_pending_dir(work: &Path) -> std::path::PathBuf {
    work.join("pending.unpack")
}

fn drop_pending(work: &Path, record: &str) {
    let _ = std::fs::remove_file(pending_dir(work).join(format!("{record}.json")));
}

/// The finish of an interrupted attempt, kept while parts are being sent:
/// a drone killed meanwhile sends it on its next start.
fn interrupted(archive: &str, hash: Option<&str>, why: &str) -> Value {
    let mut b = json!({"id": archive, "outcome": "skipped", "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "note": format!("drone.interrupted: {why}").chars().take(2000).collect::<String>()});
    if let Some(h) = hash {
        b["contentHash"] = json!(h);
    }
    b
}

/// Keeps a finish that did not get through, for the next round: named
/// after the record, its body names the archive; never a ticket.
/// Where a kept finish names the parts its run confirmed by a query; never
/// sent to the module.
const ASKED: &str = "_asked";

/// A finish to keep, with the parts confirmed by queries in its run.
fn with_asked(mut body: Value, asked: &[Value]) -> Value {
    if !asked.is_empty() {
        body[ASKED] = Value::Array(asked.to_vec());
    }
    body
}

/// How asking again for the confirmed parts of a kept finish went.
enum Reask {
    /// All there still, under the new lock: the finish may go.
    Ok,
    /// Not so any more (to upload, new content, refused): the kept finish
    /// goes, the record is unpacked again.
    Redo(String),
    /// Passing trouble: try again later.
    Later(String),
}

/// Confirmations of a query count only under its lock: before a kept finish
/// goes under a new lock, its confirmed parts are asked for again (a query
/// writes nothing).
fn reask(client: &Client, cfg: &UnpackConfig, record: &str, lock: &str, body: &Value, asked: &[Value]) -> Reask {
    let archive = body["id"].as_str().unwrap_or("");
    for (n, chunk) in asked.chunks(50).enumerate() {
        let q = json!({"id": archive, "parts": chunk, "tool": body["tool"], "toolVersion": body["toolVersion"], "contentHash": body["contentHash"]});
        let key = idempotency_key(&["unpack", archive, lock, "reask", &n.to_string()]);
        let res = op_more(client, &cfg.parts_op, &q, &key, lock, false, record);
        if let Some(s) = settled(&res) {
            return Reask::Redo(match s {
                Settled::Gone(why, _) => why,
                Settled::Stale => "dms.unpack_stale".into(),
            });
        }
        match res {
            Ok(reply) => {
                let there: std::collections::BTreeSet<&str> = reply.body["parts"].as_array().into_iter().flatten().filter(|p| p["needsUpload"].as_bool() != Some(true) && p["id"].is_string()).filter_map(|p| p["path"].as_str()).collect();
                if let Some(missing) = chunk.iter().filter_map(|e| e["path"].as_str()).find(|p| !there.contains(p)) {
                    return Reask::Redo(format!("{missing} is to upload again"));
                }
            }
            Err(Error::Infra(m)) => return Reask::Later(redact(&m)),
            Err(e) if PASSING.contains(&e.error_id()) || busy(&e) => return Reask::Later(e.error_id().to_string()),
            Err(e) => return Reask::Redo(e.error_id().to_string()),
        }
    }
    Reask::Ok
}

fn keep_pending(work: &Path, record: &str, body: &Value) {
    let d = pending_dir(work);
    let _ = std::fs::create_dir_all(&d);
    match std::fs::write(d.join(format!("{record}.json")), body.to_string()) {
        Ok(()) => {}
        Err(e) => eprintln!("unpack: {record}: finish NOT kept ({e}); the archive has parts and no outcome", e = redact(&e.to_string())),
    }
}

/// Names every file left in the directory of earlier builds; they are not
/// sent (they name archives, which the drone no longer locks).
fn report_old_pending(work: &Path) {
    let Ok(rd) = std::fs::read_dir(old_pending_dir(work)) else { return };
    for f in rd.flatten() {
        eprintln!("unpack: {} is a finish kept by an earlier build; not sent (clear the archive with dms:retry, then delete the file)", f.path().display());
    }
}

/// Lines about a kept finish whose record could not be locked: one per
/// file in ten minutes.
static LOCK_LINES: std::sync::LazyLock<Quiet> = std::sync::LazyLock::new(Default::default);

/// Kept finishes whose last try did not get through, per record.
static REPLAY: std::sync::LazyLock<Pace> = std::sync::LazyLock::new(Default::default);

/// Sends the finishes kept from earlier rounds, each under a new lock on
/// its record. Those that get through, or find the attempt closed or the
/// archive settled, go.
fn replay_pending(client: &Client, cfg: &UnpackConfig, work: &Path) {
    let Ok(rd) = std::fs::read_dir(pending_dir(work)) else { return };
    for f in rd.flatten() {
        let path = f.path();
        let Some(record) = path.file_stem().and_then(|s| s.to_str()).filter(|o| is_id(o)).map(String::from) else { continue };
        let Ok(mut body) = std::fs::read_to_string(&path).map_err(|_| ()).and_then(|t| serde_json::from_str::<Value>(&t).map_err(|_| ())) else {
            let _ = std::fs::remove_file(&path);
            continue;
        };
        let asked: Vec<Value> = body.as_object_mut().and_then(|o| o.remove(ASKED)).and_then(|v| v.as_array().cloned()).unwrap_or_default();
        let archive = body["id"].as_str().unwrap_or("").to_string();
        // At most one try per file in a while after one that did not get through.
        if !REPLAY.due(&record, Duration::from_secs(60)) {
            continue;
        }
        let lock = match client.lock_object(&record, cfg.ttl) {
            Ok(g) => match g.into_iter().next() {
                Some(g) => g.lock,
                None => {
                    REPLAY.failed(&record);
                    continue;
                }
            },
            Err(Error::Refused { status: 404, .. }) => {
                REPLAY.clear(&record);
                eprintln!("unpack: {record}: kept finish dropped, the record is gone");
                let _ = std::fs::remove_file(&path);
                continue;
            }
            Err(e) => {
                REPLAY.failed(&record);
                if LOCK_LINES.may_say(&record, Duration::from_secs(600)) {
                    eprintln!("unpack: {record}: kept finish, lock: {e}", e = redact(&e.to_string()));
                }
                continue;
            }
        };
        let release = || {
            if let Err(e) = client.release_lock(&lock) {
                eprintln!("unpack: {record}: lock not released: {e}", e = redact(&e.to_string()));
            }
        };
        let _keeper = Keeper::start(client.clone(), lock.clone(), cfg.ttl);
        if !asked.is_empty() {
            match reask(client, cfg, &record, &lock, &body, &asked) {
                Reask::Ok => {}
                Reask::Redo(why) => {
                    REPLAY.clear(&record);
                    eprintln!("unpack: {record}: kept finish dropped, its confirmed parts do not hold under a new lock ({why}); the record is unpacked again");
                    release();
                    let _ = std::fs::remove_file(&path);
                    continue;
                }
                Reask::Later(why) => {
                    REPLAY.failed(&record);
                    eprintln!("unpack: {record}: kept finish waits, asking again for its parts: {why}");
                    release();
                    continue;
                }
            }
        }
        let key = idempotency_key(&["unpack", &archive, &lock, "finish", "kept"]);
        let res = op_more(client, &cfg.done_op, &body, &key, &lock, true, &record);
        match settled(&res) {
            Some(Settled::Gone(why, _)) => {
                REPLAY.clear(&record);
                eprintln!("unpack: {record}: kept finish settled ({why})");
                release();
                let _ = std::fs::remove_file(&path);
                continue;
            }
            Some(Settled::Stale) => {
                REPLAY.clear(&record);
                eprintln!("unpack: {record}: kept finish refused, dms.unpack_stale; dropped");
                release();
                let _ = std::fs::remove_file(&path);
                cfg.skip.add(&record, Reason::Stale);
                continue;
            }
            None => {}
        }
        match res {
            Ok(_) => {
                REPLAY.clear(&record);
                eprintln!("unpack: {record}: kept finish sent");
                let _ = std::fs::remove_file(&path);
            }
            Err(Error::Refused { status: 409, ref error_id, .. }) if !PASSING.contains(&error_id.as_str()) => {
                REPLAY.clear(&record);
                release();
                let _ = std::fs::remove_file(&path);
            }
            // Refused for good (the body not taken): as skipped without
            // contents once more, then the file goes.
            Err(Error::Refused { status, ref error_id, .. }) if status != 409 && !PASSING.contains(&error_id.as_str()) => {
                eprintln!("unpack: {record}: kept finish refused ({error_id})");
                let b = interrupted(&archive, body["contentHash"].as_str(), &format!("kept finish refused: {error_id}"));
                let key = idempotency_key(&["unpack", &archive, &lock, "finish", "kept-failed"]);
                if op_more(client, &cfg.done_op, &b, &key, &lock, true, &record).is_err() {
                    release();
                }
                REPLAY.clear(&record);
                let _ = std::fs::remove_file(&path);
            }
            Err(e) => {
                REPLAY.failed(&record);
                release();
                eprintln!("unpack: {record}: kept finish not through: {e}", e = redact(&e.to_string()));
            }
        }
    }
}

/// A writer that refuses more than `left` bytes, and hashes what it takes.
struct Capped<W> {
    inner: W,
    left: u64,
    over: bool,
    hash: sha2::Sha256,
    size: u64,
}

impl<W: std::io::Write> std::io::Write for Capped<W> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if b.len() as u64 > self.left {
            self.over = true;
            return Err(std::io::Error::other("larger than the limit"));
        }
        let n = self.inner.write(b)?;
        sha2::Digest::update(&mut self.hash, &b[..n]);
        self.left -= n as u64;
        self.size += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Works on records until the deadline or `stop`. Answers (done, failed,
/// infrastructure errors).
pub fn run(client: &Client, cfg: &UnpackConfig, work: &Path, deadline: Instant, stop: &AtomicBool) -> (usize, usize, usize) {
    let (mut done, mut failed, mut infra) = (0, 0, 0);
    let denials = i3cm_core_client::Denials::default();
    let mut cursor: Option<String> = None;
    report_old_pending(work);
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        replay_pending(client, cfg, work);
        let job = match client.lock_by_filter(&cfg.filter, cfg.skip.limit(1, 0), cfg.ttl) {
            Ok(g) if g.is_empty() => None,
            Ok(g) => match crate::job::pass_listed("unpack", client, &cfg.skip, g, stop, deadline) {
                Some(j) => Some(j),
                None => continue,
            },
            Err(e @ Error::Auth { .. }) => {
                eprintln!("unpack: lock {}: {e}; stopping", cfg.filter, e = redact(&e.to_string()));
                stop.store(true, Ordering::Relaxed);
                break;
            }
            Err(e) => {
                eprintln!("unpack: lock {}: {e}", cfg.filter, e = redact(&e.to_string()));
                infra += 1;
                std::thread::sleep(Duration::from_secs(10).min(deadline.saturating_duration_since(Instant::now())));
                continue;
            }
        };
        let Some(job) = job else {
            let ev = if cfg.events_filter.is_empty() { &cfg.filter } else { &cfg.events_filter };
            match client.wait_events(ev, cursor.as_deref(), 55) {
                Ok(e) => cursor = e.next.or(cursor),
                Err(e) if e.error_id() == "events.gone" => cursor = None,
                Err(e @ Error::Auth { .. }) => {
                    eprintln!("unpack: events {ev}: {e}; stopping", e = redact(&e.to_string()));
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                Err(_) => std::thread::sleep(Duration::from_secs(10).min(deadline.saturating_duration_since(Instant::now()))),
            }
            continue;
        };
        let t = Instant::now();
        match run_one(client, cfg, work, &job) {
            Outcome::Done => {
                done += 1;
                denials.ok();
                TICKETS.ok(&job.object);
                eprintln!("unpack: {} done {:.1}s", job.object, t.elapsed().as_secs_f64());
            }
            Outcome::Skipped(why) => eprintln!("unpack: {} left alone: {why}", job.object),
            Outcome::Failed(id) | Outcome::Retry(id) => {
                failed += 1;
                denials.ok();
                eprintln!("unpack: {} failed: {id}", job.object);
            }
            Outcome::Stop(m) => {
                eprintln!("unpack: {} stopping: {m}", job.object, m = redact(&m));
                stop.store(true, Ordering::Relaxed);
            }
            // New content: settled for now, no pause and no infrastructure
            // count; the record comes again with the new content.
            Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED) => {
                eprintln!("unpack: {} released: {m}; it comes again with the new content", job.object, m = redact(&m));
            }
            // Resting: no pause, the filter hands out the next record.
            Outcome::Infra(m) if m.starts_with(RESTING) => {
                infra += 1;
                eprintln!("unpack: {} {m}", job.object, m = redact(&m));
            }
            Outcome::Infra(m) => {
                infra += 1;
                eprintln!("unpack: {} infra: {m}", job.object, m = redact(&m));
                if m.starts_with(DENIED) && denials.denied(&job.object) {
                    eprintln!("unpack: rights refused on {} records since the last success; stopping", i3cm_core_client::MAX_DENIED_IN_A_ROW);
                    stop.store(true, Ordering::Relaxed);
                    break;
                }
                let lasting = i3cm_core_client::is_lasting(&Error::Infra(m));
                std::thread::sleep(Duration::from_secs(if lasting { 60 } else { 10 }).min(deadline.saturating_duration_since(Instant::now())));
            }
        }
    }
    (done, failed, infra)
}

#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::mock::Mock;
    use std::io::Write;

    fn zip_of(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (n, d) in files {
            w.start_file(*n, zip::write::SimpleFileOptions::default()).unwrap();
            w.write_all(d).unwrap();
        }
        w.finish().unwrap().into_inner()
    }

    fn sha_hex(b: &[u8]) -> String {
        i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(b))
    }

    /// An unpacking record naming its archive.
    fn rec_body(rec: &str, arc: &str) -> String {
        format!(r#"{{"id":"{rec}","parts":[{{"type":"dms:UnpackRecord","attributes":{{"documentId":"{arc}","unpackState":null}}}}]}}"#)
    }

    /// The record `rec` for the archive `arc` with this content.
    fn archive(m: &Mock, rec: &str, arc: &str, content: &[u8]) {
        m.answer(&format!("GET /v1/objects/{rec}"), 200, &rec_body(rec, arc), false);
        m.answer(&format!("GET /v1/objects/{arc}"), 200, &format!(r#"{{"id":"{arc}","content":{{"size":{},"mediaType":"application/zip","sha256":"{}"}}}}"#, content.len(), sha_hex(content)), false);
        m.answer_bytes(&format!("GET /v1/objects/{arc}/content"), 200, content);
    }

    fn setup(content: &[u8]) -> (Mock, Client, UnpackConfig, std::path::PathBuf) {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        let mut cfg = UnpackConfig::new("@dms:needsUnpack");
        cfg.extractor = Extractor::InProcess;
        cfg.batch = 2;
        // the tests of every part uploaded (dms before 0.6.0-alpha.5);
        // those of the queries set their own
        cfg.asks = std::sync::Arc::new(Asks::unsupported());
        m.answer("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{}}],"missing":[]}"#, false);
        archive(&m, "rec", "arc", content);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 200, r#"{"id":"arc","tries":1}"#, false);
        let work = std::env::temp_dir().join(format!("i3cm-unpack-mode-{}-{}", std::process::id(), m.base().rsplit(':').next().unwrap()));
        std::fs::create_dir_all(&work).unwrap();
        (m, c, cfg, work)
    }

    fn job() -> Granted {
        grant("rec")
    }

    fn grant(rec: &str) -> Granted {
        Granted { object: rec.into(), lock: "lk".into(), expires_at: String::new() }
    }

    fn json_bodies(m: &Mock, route: &str) -> Vec<Value> {
        m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

/// Every parts op is taken: the answer names a part for each name the
    /// tests use, so the archive has parts after the first group.
    fn taken(m: &Mock) {
        let names = ["a.txt", "b.txt", "c.txt"].iter().map(|n| n.to_string()).chain((0..120).map(|i| format!("f{i:03}.txt")));
        let parts: Vec<Value> = names.enumerate().map(|(i, n)| json!({"path": n, "id": format!("p{i}")})).collect();
        m.answer("POST /v1/modules/dms/ops/addParts", 200, &json!({ "parts": parts }).to_string(), false);
    }

    fn uploads(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("POST /upload/")).count()
    }

    fn released(m: &Mock, lock: &str) -> bool {
        m.log().iter().any(|l| l.starts_with(&format!("DELETE /v1/locks/{lock} ")))
    }

    fn kept(work: &Path, rec: &str) -> std::path::PathBuf {
        pending_dir(work).join(format!("{rec}.json"))
    }

    /// No ticket in what the drone writes down: finishes, kept files, skip files.
    fn no_tickets(m: &Mock, work: &Path) {
        for b in m.bodies("POST /v1/modules/dms/ops/finishUnpack") {
            assert!(!String::from_utf8_lossy(&b).contains("tk_"), "a ticket in a finish");
        }
        for d in [work.to_path_buf(), pending_dir(work)] {
            for f in std::fs::read_dir(&d).into_iter().flatten().flatten() {
                if f.path().is_file() {
                    assert!(!std::fs::read_to_string(f.path()).unwrap_or_default().contains("tk_"), "a ticket in {}", f.path().display());
                }
            }
        }
    }

    fn resting(o: &Outcome) -> bool {
        matches!(o, Outcome::Infra(m) if m.starts_with(RESTING))
    }

    #[test]
    fn the_kept_line_counts_the_parts_found_by_asking() {
        assert_eq!(kept_line("r1", 0, 0, 0), None);
        assert_eq!(kept_line("r1", 3, 0, 0).as_deref(), Some("unpack: r1: 3 parts of earlier content kept (3 found by asking), 0 replaced"));
        assert_eq!(kept_line("r1", 2, 1, 4).as_deref(), Some("unpack: r1: 3 parts of earlier content kept (2 found by asking), 4 replaced"));
        assert_eq!(kept_line("r1", 0, 1, 0).as_deref(), Some("unpack: r1: 1 parts of earlier content kept, 0 replaced"));
        assert_eq!(kept_line("r1", 0, 0, 2).as_deref(), Some("unpack: r1: 0 parts of earlier content kept, 2 replaced"));
    }

    #[test]
    fn parts_in_groups_then_finish_with_contents() {
        let z = zip_of(&[("a.pdf", b"%PDF-1.4 a"), ("../b.txt", b"b"), ("c/d.txt", b"d")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.pdf","id":"p1"},{"path":"_/b.txt","id":"p2"}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"c/d.txt","id":"p3"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 2);
        assert_eq!(adds[0]["id"], "arc");
        assert_eq!(adds[0]["parts"][0]["size"], 10);
        assert_eq!(adds[0]["parts"].as_array().unwrap().iter().map(|p| p["path"].as_str().unwrap()).collect::<Vec<_>>(), ["a.pdf", "_/b.txt"]);
        assert_eq!(adds[0]["parts"][0]["mediaType"], "application/pdf");
        assert_eq!(adds[1]["parts"][0]["path"], "c/d.txt");
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "ok");
        assert_eq!(fin[0]["total"], 3);
        let md = fin[0]["md"].as_str().unwrap();
        assert!(md.contains("| \\.\\./b\\.txt (as \\_/b\\.txt) | 1 B |") && md.contains("`p3`"), "{md}");
        assert!(fin[0].get("mdplain").is_none(), "the module cuts mdplain itself");
        // Each part with its bare hex hash, every call with the archive's
        // contentHash from the metadata.
        assert_eq!(adds[0]["parts"][0]["sha256"], sha_hex(b"%PDF-1.4 a"));
        assert!(adds.iter().chain(&fin).all(|b| b["contentHash"] == format!("sha256:{}", sha_hex(&z)).as_str()));
        // The ops hold the lock; it is released after the finish's answer.
        let log = m.log();
        assert!(log.iter().filter(|l| l.contains("/ops/")).all(|l| l.contains("lock=lk") && l.contains("release= ")), "{log:?}");
        let at = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap();
        assert!(at("POST /v1/modules/dms/ops/finishUnpack") < at("DELETE /v1/locks/lk "), "{log:?}");
        assert!(!log.iter().any(|l| l.contains("/v1/uploads")), "{log:?}");
        assert!(!work.join("unpack-rec").exists());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_record_is_locked_and_the_archive_resolved() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        // the record names its archive in documentId only, without the end `document`
        archive(&m, "u1", "a1", &z);
        m.answer("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"a1","references":{}}],"missing":[]}"#, false);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        let j = Granted { object: "u1".into(), lock: "lku1".into(), expires_at: String::new() };
        assert_eq!(run_one(&c, &cfg, &work, &j), Outcome::Done);
        let reads: Vec<String> = m.log().iter().filter(|l| l.starts_with("GET ") || l.starts_with("POST /v1/objects/batch")).map(|l| l.split_whitespace().take(2).collect::<Vec<_>>().join(" ")).collect();
        assert_eq!(reads, ["GET /v1/objects/u1", "GET /v1/objects/a1", "POST /v1/objects/batch", "GET /v1/objects/a1/content"]);
        assert_eq!(json_bodies(&m, "POST /v1/objects/batch")[0]["ids"], json!(["a1"]));
        let want = format!("sha256:{}", sha_hex(&z));
        for route in ["POST /v1/modules/dms/ops/addParts", "POST /v1/modules/dms/ops/finishUnpack"] {
            let b = json_bodies(&m, route);
            assert!(b.len() == 1 && b[0]["id"] == "a1" && b[0]["contentHash"] == want.as_str(), "{route}: {b:?}");
        }
        let log = m.log();
        assert!(log.iter().any(|l| l.contains("/ops/addParts") && l.contains("lock=lku1") && l.contains("release= ")), "{log:?}");
        assert!(log.iter().any(|l| l.contains("/ops/finishUnpack") && l.contains("lock=lku1")) && released(&m, "lku1"), "{log:?}");
        assert!(!log.iter().any(|l| l.contains("/v1/locks") && l.contains("a1")), "never a lock on the archive");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_frozen_archive_is_unpacked_like_any_other() {
        let files: Vec<(String, Vec<u8>)> = (0..120).map(|i| (format!("f{i:03}.txt"), format!("{i}").into_bytes())).collect();
        let z = zip_of(&files.iter().map(|(n, d)| (n.as_str(), d.as_slice())).collect::<Vec<_>>());
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 50;
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","frozen":true,"content":{{"size":{},"mediaType":"application/zip","sha256":"{}"}}}}"#, z.len(), sha_hex(&z)), false);
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.iter().map(|a| a["parts"].as_array().unwrap().len()).collect::<Vec<_>>(), [50, 50, 20], "no empty list, no probe");
        assert!(m.bodies("GET /v1/objects/arc/content").len() == 1);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!((fin.len(), fin[0]["total"].as_u64(), fin[0]["outcome"].as_str()), (1, Some(120), Some("ok")));
        assert!(fin[0]["md"].as_str().unwrap().contains("`p3`"), "the parts made are listed");
        assert!(!kept(&work, "rec").exists(), "the finish got through");
        assert_eq!(cfg.skip.len(), 0, "nothing listed");
        no_tickets(&m, &work);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn frozen_between_read_and_parts_op() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"object.frozen","params":{"id":"arc"}}"#, false);
        let (out, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert_eq!(out, Outcome::Skipped("frozen".into()));
        assert_eq!(said, ["unpack: ticket forgotten: dms:addParts refused; 1 bytes"]);
        assert!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack").is_empty(), "no finish");
        assert_eq!((cfg.skip.reason("rec"), cfg.skip.reason("arc")), (Some(Reason::Frozen), None), "the record is listed");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_unreadable_archive_lists_the_record_and_the_probe_reads_the_archive() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/arc", 404, r#"{"error_id":"object.not_found"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Skipped(_)));
        assert!(!m.log().iter().any(|l| l.contains("/ops/") || l.contains("/content") || l.contains("/objects/batch")), "{:?}", m.log());
        assert!(released(&m, "lk"));
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::Unreadable));
        // a record that is gone: lock back, a rest in memory only
        let (m, c, cfg, work2) = setup(&z);
        m.answer("GET /v1/objects/rec", 404, r#"{"error_id":"object.not_found"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work2, &job()), Outcome::Skipped(_)));
        assert!(released(&m, "lk") && cfg.skip.reason("rec") == Some(Reason::Gone));
        // the probe at the next start reads the archive the listed record names
        let d = work.join("probe");
        std::fs::create_dir_all(&d).unwrap();
        let s = SkipList::open(&d, "@dms:needsUnpack", "unpack", Some("fp"));
        s.add("rec", Reason::Frozen);
        let (m, c, _, work3) = setup(&z);
        let s = SkipList::open(&d, "@dms:needsUnpack", "unpack", Some("fp"));
        s.probe_records(&c);
        assert!(m.log().iter().any(|l| l.starts_with("GET /v1/objects/arc ")), "{:?}", m.log());
        // a file of an earlier build (ids of archives, no format): all entries go, nothing read
        let file = std::fs::read_dir(&d).unwrap().flatten().find(|f| f.file_name().to_string_lossy().starts_with("skip-")).unwrap().path();
        std::fs::write(&file, format!(r#"{{"fingerprint":"fp","entries":{{"arc":{{"reason":"frozen","at":{}}}}}}}"#, SystemNow::secs())).unwrap();
        let (m, c, _, work4) = setup(&z);
        let s = SkipList::open(&d, "@dms:needsUnpack", "unpack", Some("fp"));
        s.probe_records(&c);
        assert_eq!((s.len(), m.log().len()), (0, 0));
        for w in [work, work2, work3, work4] {
            let _ = std::fs::remove_dir_all(&w);
        }
    }

    struct SystemNow;
    impl SystemNow {
        fn secs() -> u64 {
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
        }
    }

    #[test]
    fn an_object_without_document_id_stops_the_drone_after_its_lock() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/rec", 200, r#"{"id":"rec","content":{"size":9,"mediaType":"application/zip"}}"#, false);
        m.queue("POST /v1/locks", 200, r#"{"lock":"lk","objects":["rec"]}"#);
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        run(&c, &cfg, &work, Instant::now() + Duration::from_secs(5), &stop);
        assert!(stop.load(Ordering::Relaxed), "stopped: exit code 3");
        let log = m.log();
        let freed = log.iter().position(|l| l.starts_with("DELETE /v1/locks/lk ")).expect("lock freed");
        assert_eq!(freed, log.len() - 1, "the lock goes back first, then nothing: {log:?}");
        assert!(!log.iter().any(|l| l.contains("/ops/") || l.contains("/objects/arc")));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn ticket_invalid_twice_lists_the_record() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        // an id of its own: the count is per object and shared by the process
        archive(&m, "tinv", "tinva", &z);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"ticket.invalid"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &grant("tinv")), Outcome::Infra(_)));
        assert_eq!(cfg.skip.reason("tinv"), None);
        assert!(matches!(run_one(&c, &cfg, &work, &grant("tinv")), Outcome::Infra(_)));
        assert_eq!(cfg.skip.reason("tinv"), Some(Reason::TicketInvalid));
        assert!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack").is_empty(), "nothing reported");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn ticket_invalid_after_parts_were_taken_closes_the_attempt() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        archive(&m, "tsent", "tsenta", &z);
        // the first group is taken, the second refused for its ticket
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &grant("tsent")));
        assert!(matches!(o, Outcome::Failed(ref n) if n == "drone.interrupted"), "{o:?}");
        assert_eq!(said, ["unpack: ticket forgotten: dms:addParts refused; 1 bytes"]);
        // parts exist: the attempt is closed as skipped, never left open
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin.len(), 1);
        assert_eq!((fin[0]["outcome"].as_str(), fin[0]["id"].as_str()), (Some("skipped"), Some("tsenta")));
        assert!(fin[0]["note"].as_str().unwrap().starts_with("drone.interrupted") && !fin[0]["note"].as_str().unwrap().contains("tk_"));
        assert!(!kept(&work, "tsent").exists(), "the finish got through: nothing kept");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_full_window_of_listed_records_halts_the_unpacker() {
        let _halt = crate::skip::halt_guard();
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        let ids: Vec<String> = (0..50).map(|i| format!("u{i}")).collect();
        ids.iter().for_each(|id| cfg.skip.add(id, Reason::Unreadable));
        for _ in 0..3 {
            for id in &ids {
                m.queue("POST /v1/locks", 200, &json!({"lock": format!("L_{id}"), "objects": [id]}).to_string());
            }
        }
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        crate::skip::HALT.store(false, Ordering::Relaxed);
        run(&c, &cfg, &work, Instant::now() + Duration::from_secs(20), &stop);
        assert!(stop.load(Ordering::Relaxed) && crate::skip::HALT.load(Ordering::Relaxed), "halted");
        assert_eq!(m.bodies("POST /v1/locks").len(), 150, "50 locks a round, three rounds");
        assert_eq!(m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/L_")).count(), 150, "every listed lock freed");
        assert!(!m.log().iter().any(|l| l.contains("/ops/") || l.contains("/content")));
        crate::skip::HALT.store(false, Ordering::Relaxed);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn stale_before_the_first_part_lets_the_record_rest() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        let d = work.join("list");
        std::fs::create_dir_all(&d).unwrap();
        let cfg = UnpackConfig { skip: std::sync::Arc::new(SkipList::open(&d, "@dms:needsUnpack", "unpack", Some("fp"))), ..cfg };
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.unpack_stale","params":{"id":"arc"}}"#, false);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert!(resting(&o), "{o:?}");
        assert_eq!(said, ["unpack: ticket forgotten: dms:addParts dms.unpack_stale; 1 bytes"; 2], "one line per ticket of the group");
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(released(&m, "lk") && !kept(&work, "rec").exists());
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::Stale));
        let file = std::fs::read_dir(&d).unwrap().flatten().next().unwrap().path();
        assert!(!std::fs::read_to_string(file).unwrap().contains("rec"), "resting is in memory only");
        // offered again while resting: only its lock is freed; no pause of 10 s
        m.queue("POST /v1/locks", 200, r#"{"lock":"lk2","objects":["rec"]}"#);
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let before = m.log().len();
        let stop = AtomicBool::new(false);
        run(&c, &cfg, &work, Instant::now() + Duration::from_millis(300), &stop);
        let after = m.log()[before..].to_vec();
        assert!(after.iter().all(|l| l.starts_with("POST /v1/locks") || l.starts_with("DELETE /v1/locks/lk2") || l.starts_with("GET /v1/filters")), "{after:?}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn content_changed_is_settled_without_a_pause_or_an_infra_count() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        let cfg = UnpackConfig { skip: Default::default(), ..cfg };
        // a record of its own: the count in a row is per record and process
        archive(&m, "rcp", "arc", &z);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.content_changed"}"#, false);
        m.queue("POST /v1/locks", 200, r#"{"lock":"lk","objects":["rcp"]}"#);
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        let (done, failed, infra) = run(&c, &cfg, &work, Instant::now() + Duration::from_millis(1500), &stop);
        assert_eq!((done, failed, infra), (0, 0, 0), "no infra count");
        assert!(m.bodies("POST /v1/locks").len() >= 2, "no pause of 10 s after new content");
        assert!(released(&m, "lk"));
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty(), "nothing reported");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_full_window_of_resting_records_is_no_halt_and_resting_counts_as_infra_without_a_pause() {
        let _halt = crate::skip::halt_guard();
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        let ids: Vec<String> = (0..50).map(|i| format!("s{i}")).collect();
        ids.iter().for_each(|id| cfg.skip.add(id, Reason::Stale));
        for _ in 0..3 {
            for id in &ids {
                m.queue("POST /v1/locks", 200, &json!({"lock": format!("L_{id}"), "objects": [id]}).to_string());
            }
        }
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        crate::skip::HALT.store(false, Ordering::Relaxed);
        run(&c, &cfg, &work, Instant::now() + Duration::from_millis(1500), &stop);
        assert!(!stop.load(Ordering::Relaxed) && !crate::skip::HALT.load(Ordering::Relaxed), "no exit code 5");
        assert!(m.bodies("POST /v1/locks").len() >= 150);
        assert!(!m.log().iter().any(|l| l.contains("/ops/") || l.contains("/content")));
        // a stale answer counts as infra once and the next lock follows at once
        let (m, c, cfg, work2) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.unpack_stale"}"#, false);
        m.queue("POST /v1/locks", 200, r#"{"lock":"lk","objects":["rec"]}"#);
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        let (done, failed, infra) = run(&c, &cfg, &work2, Instant::now() + Duration::from_millis(1500), &stop);
        assert_eq!((done, failed, infra), (0, 0, 1));
        assert!(m.bodies("POST /v1/locks").len() >= 2, "no pause of 10 s after the stale record");
        let _ = std::fs::remove_dir_all(&work);
        let _ = std::fs::remove_dir_all(&work2);
    }

    #[test]
    fn stale_after_parts_and_on_the_finish() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        // the first group taken writes the finish in advance (seen when the
        // second is refused with lock.held, which leaves it)
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"lock.held"}"#);
        assert!(resting(&run_one(&c, &cfg, &work, &job())));
        assert!(kept(&work, "rec").exists());
        drop_pending(&work, "rec");
        // with dms.unpack_stale instead, it goes
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.unpack_stale"}"#);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert!(resting(&o));
        assert_eq!(said, ["unpack: ticket forgotten: dms:addParts dms.unpack_stale; 1 bytes"]);
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty(), "no finish");
        assert!(released(&m, "lk") && !kept(&work, "rec").exists());
        no_tickets(&m, &work);
        // a restart after it: nothing kept, nothing locked or sent
        let before = m.log().len();
        replay_pending(&c, &cfg, &work);
        assert_eq!(m.log().len(), before);
        // on the finish: once, nothing kept, not failed, resting (a finish
        // that does not get through is kept: the control)
        let (m, c, cfg, work2) = setup(&z);
        taken(&m);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 503, r#"{"error_id":"core.unavailable"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work2, &job()), Outcome::Infra(_)));
        assert!(kept(&work2, "rec").exists());
        let before = m.bodies("POST /v1/modules/dms/ops/finishUnpack").len();
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 409, r#"{"error_id":"dms.unpack_stale"}"#, false);
        let o = run_one(&c, &cfg, &work2, &job());
        assert!(resting(&o), "{o:?}");
        assert_eq!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").len(), before + 1);
        assert!(released(&m, "lk") && !kept(&work2, "rec").exists());
        no_tickets(&m, &work2);
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::Stale));
        // on a kept finish: the file goes
        std::fs::create_dir_all(pending_dir(&work2)).unwrap();
        std::fs::write(kept(&work2, "rec"), json!({"id": "arc", "outcome": "ok"}).to_string()).unwrap();
        m.answer("POST /v1/locks", 200, r#"{"lock":"lk3","objects":["rec"]}"#, false);
        let cfg = UnpackConfig { skip: Default::default(), ..cfg };
        replay_pending(&c, &cfg, &work2);
        assert!(!kept(&work2, "rec").exists());
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::Stale));
        let _ = std::fs::remove_dir_all(&work);
        let _ = std::fs::remove_dir_all(&work2);
    }

    #[test]
    fn done_ends_the_record_at_once() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        for mark in ["document_gone", "x_new"] {
            // on the parts op: no more uploads, no finish
            let (m, c, cfg, work) = setup(&z);
            m.answer("POST /v1/modules/dms/ops/addParts", 200, &format!(r#"{{"id":"arc","done":"{mark}"}}"#), false);
            m.answer("DELETE /v1/locks/lk", 404, r#"{"error_id":"lock.not_found"}"#, false);
            let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
            assert_eq!(o, Outcome::Done);
            assert_eq!(said.len(), 2, "the group's tickets are not used: {said:?}");
            assert_eq!(uploads(&m), 2, "the second group is not uploaded");
            assert_eq!(m.bodies("POST /v1/modules/dms/ops/addParts").len(), 1);
            assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
            // an unknown mark may leave the record in a lagging filter: a short rest
            let rest = if mark == "x_new" { Some(Reason::Gone) } else { None };
            assert!(released(&m, "lk") && !kept(&work, "rec").exists());
            assert_eq!((cfg.skip.reason("rec"), cfg.skip.len()), (rest, rest.iter().count()));
            no_tickets(&m, &work);
            let _ = std::fs::remove_dir_all(&work);
            // on the finish: done, whatever was sent before; the finish kept
            // after parts (control: a finish not through) goes
            let (m, c, cfg, work) = setup(&z);
            taken(&m);
            m.answer("POST /v1/modules/dms/ops/finishUnpack", 503, r#"{"error_id":"core.unavailable"}"#, false);
            assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
            assert!(kept(&work, "rec").exists());
            let before = m.bodies("POST /v1/modules/dms/ops/finishUnpack").len();
            m.answer("POST /v1/modules/dms/ops/finishUnpack", 200, &format!(r#"{{"id":"arc","done":"{mark}"}}"#), false);
            assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
            assert_eq!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").len(), before + 1);
            assert!(!kept(&work, "rec").exists());
            assert_eq!(cfg.skip.reason("rec"), rest);
            no_tickets(&m, &work);
            let cfg = UnpackConfig { skip: Default::default(), ..cfg };
            // on a kept finish: the file goes
            std::fs::create_dir_all(pending_dir(&work)).unwrap();
            std::fs::write(kept(&work, "rec"), json!({"id": "arc", "outcome": "ok"}).to_string()).unwrap();
            m.answer("POST /v1/locks", 200, r#"{"lock":"lk3","objects":["rec"]}"#, false);
            replay_pending(&c, &cfg, &work);
            assert!(!kept(&work, "rec").exists() && cfg.skip.len() == 0, "no entry from a kept finish");
            let _ = std::fs::remove_dir_all(&work);
        }
        // dms.no_content on the parts op: as gone
        let (m, c, cfg, work) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 422, r#"{"error_id":"dms.no_content"}"#, false);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty() && !kept(&work, "rec").exists());
        let _ = std::fs::remove_dir_all(&work);
        // dms 0.5.4: done "no_content" on the parts op, and dms.not_an_archive on a repeat
        for (status, answer) in [(200, r#"{"id":"arc","done":"no_content"}"#), (422, r#"{"error_id":"dms.not_an_archive"}"#)] {
            let (m, c, cfg, work) = setup(&z);
            m.answer("POST /v1/modules/dms/ops/addParts", status, answer, false);
            assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done, "{answer}");
            assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty() && !kept(&work, "rec").exists(), "{answer}");
            assert_eq!((cfg.skip.reason("rec"), cfg.skip.len()), (Some(Reason::Gone), 1), "rests after {answer}");
            let _ = std::fs::remove_dir_all(&work);
        }
        // and on the finish: no second finish without contents
        let (m, c, cfg, work) = setup(&z);
        taken(&m);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 422, r#"{"error_id":"dms.no_content"}"#, false);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").len(), 1);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_mark_of_an_earlier_module_on_a_full_group_is_unknown() {
        let files: Vec<(String, Vec<u8>)> = (0..60).map(|i| (format!("f{i:02}.txt"), b"x".to_vec())).collect();
        let z = zip_of(&files.iter().map(|(n, d)| (n.as_str(), d.as_slice())).collect::<Vec<_>>());
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 50;
        m.answer("POST /v1/modules/dms/ops/addParts", 200, r#"{"id":"arc","done":"frozen_archive"}"#, false);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert_eq!(o, Outcome::Done);
        assert_eq!(said.len(), 50, "a line for each ticket not used");
        assert!(said.iter().all(|l| l.contains("done: frozen_archive") && !l.contains("tk_")), "{said:?}");
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert_eq!(uploads(&m), 50);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn done_comes_before_a_failed_body() {
        for mark in ["x_new", "document_gone"] {
            let (m, c, cfg, work) = setup(b"PK\x03\x04 broken beyond repair");
            m.answer("POST /v1/modules/dms/ops/finishUnpack", 200, &format!(r#"{{"id":"arc","done":"{mark}"}}"#), false);
            m.queue("POST /v1/locks", 200, r#"{"lock":"lk","objects":["rec"]}"#);
            m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
            let stop = AtomicBool::new(false);
            assert_eq!(run(&c, &cfg, &work, Instant::now() + Duration::from_millis(300), &stop), (1, 0, 0), "done, not failed");
            assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack")[0]["outcome"], "failed");
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn lock_held_on_the_parts_op_and_on_the_finish() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"lock.held"}"#, false);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert!(resting(&o), "{o:?}");
        assert_eq!(said.len(), 2);
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(released(&m, "lk") && !kept(&work, "rec").exists());
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::LockHeld));
        m.queue("POST /v1/locks", 200, r#"{"lock":"lk2","objects":["rec"]}"#);
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let before = m.log().len();
        let stop = AtomicBool::new(false);
        run(&c, &cfg, &work, Instant::now() + Duration::from_millis(300), &stop);
        let after = m.log()[before..].to_vec();
        assert!(after.iter().all(|l| l.starts_with("POST /v1/locks") || l.starts_with("DELETE /v1/locks/lk2") || l.starts_with("GET /v1/filters")), "only the lock freed: {after:?}");
        let _ = std::fs::remove_dir_all(&work);
        // on every try of the finish: kept for later, not failed, not done, resting
        let (m, c, cfg, work) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#, false);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 409, r#"{"error_id":"lock.held"}"#, false);
        let o = run_one(&c, &cfg, &work, &job());
        assert!(resting(&o), "{o:?}");
        assert_eq!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").len(), 1 + FINISH_REPEATS as usize);
        let body: Value = serde_json::from_str(&std::fs::read_to_string(kept(&work, "rec")).unwrap()).unwrap();
        assert_eq!((body["id"].as_str(), body["outcome"].as_str()), (Some("arc"), Some("ok")));
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::LockHeld));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_chain_reads_the_records_of_the_archives_above() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let above = |m: &Mock, rec_answer: (u16, &str)| {
            m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"container":["p1"]}}]}"#);
            m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"p1","references":{"unpackRecord":["up1"]}}]}"#);
            m.answer("GET /v1/objects/up1", rec_answer.0, rec_answer.1, false);
            m.answer("GET /v1/objects/p1", 200, r#"{"id":"p1","parts":[{"type":"dms:UnpackAttempt","attributes":{"unpackOutcome":"partial"}}]}"#, false);
        };
        // the outermost is still being unpacked: lock back, no op
        let (m, c, cfg, work) = setup(&z);
        above(&m, (200, r#"{"id":"up1","parts":[{"attributes":{"documentId":"p1","unpackOutcome":"partial","unpackParts":7}}]}"#));
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(!m.log().iter().any(|l| l.contains("/ops/") || l.contains("/content")));
        assert!(released(&m, "lk"));
        assert_eq!(json_bodies(&m, "POST /v1/objects/batch")[1]["ids"], json!(["p1"]));
        let _ = std::fs::remove_dir_all(&work);
        // its parts count against the limit
        let (m, c, mut cfg, work) = setup(&z);
        cfg.limits.max_entries = 3;
        above(&m, (200, r#"{"id":"up1","parts":[{"attributes":{"documentId":"p1","unpackOutcome":"ok","unpackParts":2}}]}"#));
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/addParts")[0]["parts"].as_array().unwrap().len(), 1);
        assert!(!m.log().iter().any(|l| l.starts_with("GET /v1/objects/p1 ")), "attached types are not read");
        let _ = std::fs::remove_dir_all(&work);
        // a record that cannot be read counts as none: unpacked
        let (m, c, mut cfg, work) = setup(&z);
        cfg.limits.max_entries = 3;
        above(&m, (404, r#"{"error_id":"object.not_found"}"#));
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/addParts")[0]["parts"].as_array().unwrap().len(), 2);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_chain_follows_container_of_too() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        // a loose part of the frozen archive p1, whose record is partial
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"containerOf":["p1"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"p1","references":{"unpackRecord":["up1"]}}]}"#);
        m.answer("GET /v1/objects/up1", 200, r#"{"id":"up1","parts":[{"attributes":{"unpackOutcome":"partial"}}]}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(!m.log().iter().any(|l| l.contains("/ops/") || l.contains("/content")));
        let _ = std::fs::remove_dir_all(&work);
        // the tree's parts at the outermost record count
        let (m, c, mut cfg, work) = setup(&z);
        cfg.tree_parts = 5;
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"containerOf":["p1"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"p1","references":{"unpackRecord":["up1"]}}]}"#);
        m.answer("GET /v1/objects/up1", 200, r#"{"id":"up1","parts":[{"attributes":{"unpackOutcome":"ok","unpackParts":1,"unpackTreeParts":4,"unpackTreeBytes":10}}]}"#, false);
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/addParts")[0]["parts"].as_array().unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&work);
        // the level counts for the depth
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"containerOf":["p1"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"p1","references":{"containerOf":["p0"]}}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack")[0]["note"].as_str().unwrap().starts_with("archive.too_deep"));
        let _ = std::fs::remove_dir_all(&work);
        // both ends: container wins
        let (m, c, mut cfg, work) = setup(&z);
        cfg.container_of_end = "containerOf".into();
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"container":["p1"],"containerOf":["px"]}}]}"#);
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(json_bodies(&m, "POST /v1/objects/batch")[1]["ids"], json!(["p1"]));
        let _ = std::fs::remove_dir_all(&work);
        // the second end is configurable
        let (m, c, mut cfg, work) = setup(&z);
        cfg.container_of_end = "looseOf".into();
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"looseOf":["p1"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"p1","references":{"containerOf":["p0"]}}]}"#);
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(json_bodies(&m, "POST /v1/objects/batch").len(), 2, "p0 is not followed under another name");
        let _ = std::fs::remove_dir_all(&work);
    }

    /// The same setup with queries on (dms 0.6.0-alpha.5).
    fn asking(content: &[u8]) -> (Mock, Client, UnpackConfig, std::path::PathBuf) {
        let (m, c, cfg, work) = setup(content);
        (m, c, UnpackConfig { asks: Default::default(), ..cfg }, work)
    }

    fn has_ticket(p: &Value) -> bool {
        p.get("ticket").is_some()
    }

    #[test]
    fn all_parts_there_already_uploads_nothing() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = asking(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"k1","kept":true},{"path":"b.txt","id":"k2","kept":true}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(uploads(&m), 0, "no upload at all");
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 1, "only the query");
        let parts = adds[0]["parts"].as_array().unwrap();
        assert!(parts.iter().all(|p| !has_ticket(p) && p["sha256"].as_str().unwrap().len() == 64 && p["size"].as_u64() == Some(1) && p["mediaType"].is_string()), "{parts:?}");
        assert_eq!(parts[0]["sha256"], sha_hex(b"a"));
        assert_eq!(adds[0]["contentHash"], format!("sha256:{}", sha_hex(&z)));
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        let md = fin[0]["md"].as_str().unwrap();
        assert!(md.contains("`k1`") && md.contains("`k2`"), "kept parts are parts: {md}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn only_the_parts_the_query_names_are_uploaded() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"bb")]);
        let (m, c, cfg, work) = asking(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"k1","kept":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"b.txt","id":"p2"}]}"#);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert_eq!(o, Outcome::Done);
        assert!(said.is_empty(), "no ticket forgotten: {said:?}");
        assert_eq!(uploads(&m), 1);
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 2);
        let up = adds[1]["parts"].as_array().unwrap();
        assert_eq!(up.len(), 1);
        assert_eq!(up[0]["path"], "b.txt");
        assert!(up[0]["ticket"].as_str().unwrap().starts_with("tk_"));
        let k = idems(&m, "addParts");
        assert_ne!(k[0], k[1], "the query and the upload have their own keys");
        let md = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack")[0]["md"].as_str().unwrap().to_string();
        assert!(md.contains("`k1`") && md.contains("`p2`"), "{md}");
        // all to upload
        let (m, c, cfg, work2) = asking(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","needsUpload":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work2, &job()), Outcome::Done);
        assert_eq!(uploads(&m), 2);
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert!(adds[1]["parts"].as_array().unwrap().iter().all(has_ticket));
        let _ = std::fs::remove_dir_all(&work);
        let _ = std::fs::remove_dir_all(&work2);
    }

    #[test]
    fn an_older_dms_refuses_the_query_once_and_every_part_is_uploaded_from_then_on() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = asking(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 400, r#"{"error_id":"dms.bad_params","description":"ticket is required","params":{"param":"ticket","hint":"upload the file"}}"#);
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(uploads(&m), 2, "every part");
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 2);
        assert!(adds[1]["parts"].as_array().unwrap().iter().all(has_ticket));
        assert!(!cfg.asks.tried(), "remembered");
        // the next archive: no query at all
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 3);
        assert!(adds[2]["parts"].as_array().unwrap().iter().all(has_ticket));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn duplicate_part_on_the_query_counts_the_named_parts_and_asks_for_the_rest() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = asking(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.duplicate_part","params":{"existing":[{"path":"a.txt","id":"old"}]}}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"b.txt","id":"p2"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 3);
        assert_eq!(adds[1]["parts"].as_array().unwrap().len(), 1, "asked again without a.txt");
        assert_eq!(adds[1]["parts"][0]["path"], "b.txt");
        assert!(!has_ticket(&adds[1]["parts"][0]) && has_ticket(&adds[2]["parts"][0]));
        assert_eq!(uploads(&m), 1);
        let md = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack")[0]["md"].as_str().unwrap().to_string();
        assert!(md.contains("`old`") && md.contains("`p2`"), "{md}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_kept_finish_names_the_parts_its_queries_confirmed() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"bb")]);
        let (m, c, cfg, work) = asking(&z);
        archive(&m, "rka", "arc", &z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"k1","kept":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"b.txt","id":"p2"}]}"#);
        // the finish does not get through
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 503, r#"{"error_id":"server.error"}"#, false);
        let _ = run_one(&c, &cfg, &work, &grant("rka"));
        let kept_body: Value = serde_json::from_str(&std::fs::read_to_string(kept(&work, "rka")).unwrap()).unwrap();
        let asked = kept_body[ASKED].as_array().expect("the confirmed parts");
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0]["path"], "a.txt");
        assert_eq!(asked[0]["sha256"], sha_hex(b"a"));
        assert!(asked[0].get("ticket").is_none());
        // never sent to the module
        for b in json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack") {
            assert!(b.get(ASKED).is_none());
        }
        let _ = std::fs::remove_dir_all(&work);
    }

    /// A kept finish of record `rec` whose run confirmed `a.txt` by a query.
    fn kept_with_asked(work: &Path, rec: &str) {
        let body = json!({"id": "arc", "outcome": "ok", "contentHash": "sha256:00", "tool": "t", "toolVersion": "1", "md": "`k1`",
            ASKED: [{"path": "a.txt", "sha256": sha_hex(b"a"), "size": 1, "mediaType": "text/plain"}]});
        keep_pending(work, rec, &body);
    }

    #[test]
    fn a_kept_finish_asks_again_under_its_new_lock_before_it_goes() {
        let (m, c, cfg, work) = asking(b"x");
        kept_with_asked(&work, "rra");
        m.answer("POST /v1/locks", 200, r#"{"lock":"L2","objects":["rra"]}"#, false);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"k1","kept":true}]}"#);
        replay_pending(&c, &cfg, &work);
        let q = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(q.len(), 1, "asked again");
        assert!(q[0]["parts"][0].get("ticket").is_none());
        assert_eq!(q[0]["contentHash"], "sha256:00");
        assert!(m.log().iter().any(|l| l.contains("/ops/addParts") && l.contains("lock=L2 ")), "under the new lock");
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin.len(), 1, "then the finish");
        assert!(fin[0].get(ASKED).is_none(), "the list is not sent");
        assert!(!kept(&work, "rra").exists());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_kept_finish_whose_parts_do_not_hold_any_more_is_dropped_and_the_record_redone() {
        for (rec, status, answer) in [
            ("rrb", 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#),
            ("rrc", 409, r#"{"error_id":"dms.content_changed"}"#),
            ("rrd", 200, r#"{"parts":[]}"#),
        ] {
            let (m, c, cfg, work) = asking(b"x");
            kept_with_asked(&work, rec);
            m.answer("POST /v1/locks", 200, &format!(r#"{{"lock":"L2","objects":["{rec}"]}}"#), false);
            m.answer("POST /v1/modules/dms/ops/addParts", status, answer, false);
            replay_pending(&c, &cfg, &work);
            assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty(), "{answer}: no finish");
            assert!(!kept(&work, rec).exists(), "{answer}: dropped");
            assert!(released(&m, "L2"), "{answer}");
            let _ = std::fs::remove_dir_all(&work);
        }
        // passing trouble: kept for a later try
        let (m, c, cfg, work) = asking(b"x");
        kept_with_asked(&work, "rre");
        m.answer("POST /v1/locks", 200, r#"{"lock":"L2","objects":["rre"]}"#, false);
        m.answer("POST /v1/modules/dms/ops/addParts", 503, r#"{"error_id":"server.busy"}"#, false);
        replay_pending(&c, &cfg, &work);
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(kept(&work, "rre").exists(), "kept for later");
        assert!(released(&m, "L2"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_query_answer_counts_only_the_paths_asked_for() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = asking(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"k1","kept":true},{"path":"other.txt","id":"x9","kept":true}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let md = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack")[0]["md"].as_str().unwrap().to_string();
        assert!(md.contains("`k1`") && !md.contains("x9"), "{md}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn content_changed_after_the_query_releases_without_a_report() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = asking(&z);
        let cfg = UnpackConfig { skip: Default::default(), ..cfg };
        archive(&m, "rqc", "arc", &z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"k1","kept":true},{"path":"b.txt","needsUpload":true}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.content_changed"}"#);
        let o = run_one(&c, &cfg, &work, &grant("rqc"));
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with("dms.content_changed")), "{o:?}");
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty(), "no report");
        assert!(released(&m, "lk") && !kept(&work, "rqc").exists());
        // on the query itself
        let (m, c, cfg, work2) = asking(&z);
        let cfg = UnpackConfig { skip: Default::default(), ..cfg };
        archive(&m, "rqd", "arc", &z);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.content_changed"}"#);
        let o = run_one(&c, &cfg, &work2, &grant("rqd"));
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with("dms.content_changed")), "{o:?}");
        assert_eq!(uploads(&m), 0);
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        let _ = std::fs::remove_dir_all(&work);
        let _ = std::fs::remove_dir_all(&work2);
    }

    #[test]
    fn duplicates_are_left_out() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.duplicate_part","params":{"existing":[{"path":"a.txt","id":"old"}]}}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"b.txt","id":"p2"}]}"#);
        let (out, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert_eq!(out, Outcome::Done);
        assert_eq!(said, ["unpack: ticket forgotten: dms.duplicate_part; 1 bytes"]);
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 2);
        assert_eq!(adds[1]["parts"].as_array().unwrap().len(), 1);
        assert_eq!(adds[1]["parts"][0]["path"], "b.txt");
        assert!(adds.iter().flat_map(|a| a["parts"].as_array().unwrap()).all(|p| p["ticket"].as_str().unwrap().starts_with("tk_") && p.get("upload").is_none()));
        assert_eq!(adds[1]["parts"][0]["ticket"], adds[0]["parts"][1]["ticket"], "the rest goes with its tickets");
        assert!(!m.log().iter().any(|l| l.contains("/v1/uploads")));
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert!(fin[0]["md"].as_str().unwrap().contains("`old`"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn too_many_parts_ends_as_limit() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 422, r#"{"error_id":"dms.too_many_parts","description":"10000 parts"}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("archive.limit"));
        // What was read is listed, though no part was made.
        assert!(fin[0]["md"].as_str().unwrap().contains("| a\\.txt | 1 B |"));
        assert!(!m.log().iter().any(|l| l.contains("/v1/uploads")));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn infra_on_parts_releases_the_lock() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 503, r#"{"error_id":"server.busy"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(!m.log().iter().any(|l| l.contains("/v1/uploads")));
        assert!(released(&m, "lk"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn rights_refused_on_the_parts_op_name_derive_and_write() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 404, r#"{"error_id":"rights.denied"}"#, false);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert!(matches!(&o, Outcome::Infra(m) if m.starts_with(DENIED) && m.contains("derive on the archive") && m.contains("write on the record")), "{o:?}");
        assert_eq!(said, ["unpack: ticket forgotten: dms:addParts refused; 1 bytes"]);
        assert!(released(&m, "lk"));
        no_tickets(&m, &work);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_content_with_another_hash_is_not_unpacked() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/hm1", 200, &rec_body("hm1", "arc"), false);
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{{"size":{},"sha256":"{}"}}}}"#, z.len(), "ab".repeat(32)), false);
        for n in 1..=3 {
            let o = run_one(&c, &cfg, &work, &grant("hm1"));
            // the line names the size and the count
            let want = format!("downloaded with another hash than read ({} bytes; {n} in a row)", z.len());
            assert!(matches!(&o, Outcome::Infra(m) if m.contains(&want)), "{o:?}");
            assert_eq!(cfg.skip.reason("hm1"), if n < 3 { None } else { Some(Reason::HashDiffers) }, "{n}");
        }
        assert!(!m.log().iter().any(|l| l.contains("/ops/") || l.starts_with("POST /upload/")));
        assert_eq!(m.log().iter().filter(|l| l.starts_with("DELETE /v1/locks/lk ")).count(), 3);
        // another ending in between starts the count again
        let (m, c, cfg, work2) = setup(&z);
        m.answer("GET /v1/objects/hm2", 200, &rec_body("hm2", "arc"), false);
        let bad = format!(r#"{{"id":"arc","content":{{"size":{},"sha256":"{}"}}}}"#, z.len(), "ab".repeat(32));
        m.answer("GET /v1/objects/arc", 200, &bad, false);
        run_one(&c, &cfg, &work2, &grant("hm2"));
        run_one(&c, &cfg, &work2, &grant("hm2"));
        m.answer("POST /v1/modules/dms/ops/addParts", 503, r#"{"error_id":"server.busy"}"#, false);
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{{"size":{},"sha256":"{}"}}}}"#, z.len(), sha_hex(&z)), false);
        run_one(&c, &cfg, &work2, &grant("hm2"));
        m.answer("GET /v1/objects/arc", 200, &bad, false);
        run_one(&c, &cfg, &work2, &grant("hm2"));
        assert_eq!(cfg.skip.reason("hm2"), None);
        let _ = std::fs::remove_dir_all(&work);
        let _ = std::fs::remove_dir_all(&work2);
    }

    #[test]
    fn deep_archives_and_office_files_are_skipped() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"container":["p1"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"p1","references":{"container":["p0"],"unpackRecord":["rp1"]}}]}"#);
        m.answer("GET /v1/objects/rp1", 200, r#"{"id":"rp1","parts":[{"attributes":{"unpackParts":3}}]}"#, false);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("archive.too_deep"));
        assert!(m.bodies("GET /v1/objects/arc/content").is_empty());
        let _ = std::fs::remove_dir_all(&work);

        let docx = zip_of(&[("[Content_Types].xml", b"<T/>"), ("_rels/.rels", b"<R/>")]);
        let (m, c, cfg, work) = setup(&docx);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("archive.office"));
        assert!(m.bodies("POST /v1/modules/dms/ops/addParts").is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn waits_while_the_outermost_is_partial() {
        let z = zip_of(&[("a.txt", b"a")]);
        // Told by the parts op: lock back, no report.
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.outermost_in_progress"}"#);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(!m.log().iter().any(|l| l.contains("/v1/uploads")));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_tree_budget_bounds_a_nested_archive() {
        let z = zip_of(&[("a.txt", b"aaaa"), ("b.txt", b"bbbb")]);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.tree_bytes = 1000 + 6;
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"container":["top"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"top","references":{"unpackRecord":["rtop"]}}]}"#);
        m.answer("GET /v1/objects/rtop", 200, r#"{"id":"rtop","parts":[{"attributes":{"unpackOutcome":"ok","unpackParts":3,"unpackTreeParts":3,"unpackTreeBytes":1000}}]}"#, false);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("archive.limit"), "{}", fin[0]);
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/addParts")[0]["parts"].as_array().unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&work);
        // The outermost not reached: its tree counts are unknown, not checked here.
        let (m, c, mut cfg, work) = setup(&z);
        cfg.tree_bytes = 1000 + 6;
        cfg.max_depth = 0;
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"container":["mid"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"mid","references":{"container":["top"],"unpackRecord":["rmid"]}}]}"#);
        m.answer("GET /v1/objects/rmid", 200, r#"{"id":"rmid","parts":[{"attributes":{"unpackOutcome":"ok","unpackTreeBytes":1000}}]}"#, false);
        assert_eq!(chain(&c, &cfg, "arc").ok().map(|p| (p.depth, p.tree_bytes)), Some((1, None)));
        let _ = std::fs::remove_dir_all(&work);
        drop(m);
    }

    #[test]
    fn a_file_left_out_for_its_size_is_skipped() {
        let big = vec![b'x'; 100];
        let z = zip_of(&[("a.txt", b"a"), ("big.bin", &big)]);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.limits.max_entry = 50;
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("archive.limit; not taken: big.bin"), "{}", fin[0]);
        assert!(fin[0].get("md").is_some());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_finish_after_parts_is_kept_at_the_record_until_it_gets_through() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 503, r#"{"error_id":"core.unavailable"}"#, false);
        let o = run_one(&c, &cfg, &work, &job());
        assert!(matches!(o, Outcome::Infra(_)), "{o:?}");
        let file = kept(&work, "rec");
        let text = std::fs::read_to_string(&file).unwrap();
        assert!(!text.contains("tk_"), "never a ticket: {text}");
        let body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!((body["outcome"].as_str(), body["id"].as_str()), (Some("ok"), Some("arc")));
        no_tickets(&m, &work);
        // The next start: a lock on the record, never the archive, the same finish, then gone.
        let (m2, c2, _, _) = setup(&z);
        m2.answer("POST /v1/locks", 200, r#"{"lock":"lk2","objects":["rec"]}"#, false);
        replay_pending(&c2, &cfg, &work);
        assert_eq!(json_bodies(&m2, "POST /v1/locks"), [json!({"objects": ["rec"], "mode": "write", "ttl": 600})]);
        assert_eq!(json_bodies(&m2, "POST /v1/modules/dms/ops/finishUnpack")[0], body);
        assert!(m2.log().iter().any(|l| l.contains("/ops/finishUnpack") && l.contains("lock=lk2")));
        assert!(!file.exists());
        // A kept finish refused for good: once more as skipped, then gone.
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, body.to_string()).unwrap();
        let (m3, c3, _, _) = setup(&z);
        m3.answer("POST /v1/locks", 200, r#"{"lock":"lk3","objects":["rec"]}"#, false);
        m3.queue("POST /v1/modules/dms/ops/finishUnpack", 422, r#"{"error_id":"dms.bad_params"}"#);
        replay_pending(&c3, &cfg, &work);
        let fin = json_bodies(&m3, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!((fin.len(), fin[1]["outcome"].as_str(), fin[1]["id"].as_str()), (2, Some("skipped"), Some("arc")));
        assert!(!file.exists());
        // The record is gone: the file goes.
        std::fs::write(&file, body.to_string()).unwrap();
        let (m4, c4, _, _) = setup(&z);
        m4.answer("POST /v1/locks", 404, r#"{"error_id":"object.not_found"}"#, false);
        replay_pending(&c4, &cfg, &work);
        assert!(!file.exists() && m4.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        // The lock fails in five rounds: the file stays, one line.
        std::fs::write(kept(&work, "rec5"), body.to_string()).unwrap();
        let (m5, c5, _, _) = setup(&z);
        m5.answer("POST /v1/locks", 500, r#"{"error_id":"server.error"}"#, false);
        replay_pending(&c5, &cfg, &work);
        // the client repeats a 500 itself: count the requests of one try
        let one_try = m5.bodies("POST /v1/locks").len();
        for _ in 0..4 {
            replay_pending(&c5, &cfg, &work);
        }
        assert!(kept(&work, "rec5").exists() && m5.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert_eq!(LOCK_LINES.said("rec5"), 1);
        assert_eq!(m5.bodies("POST /v1/locks").len(), one_try, "one try per file in a minute");
        let _ = std::fs::remove_file(kept(&work, "rec5"));
        // While parts go out, an interrupted finish is kept; a finish that
        // got through removes it.
        let (m6, c6, cfg6, _) = setup(&z);
        m6.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(run_one(&c6, &cfg6, &work, &job()), Outcome::Done);
        assert!(!file.exists());
        drop(m);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn finishes_of_earlier_builds_are_left_alone() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        let old = old_pending_dir(&work);
        std::fs::create_dir_all(&old).unwrap();
        for name in ["arc", "rec"] {
            std::fs::write(old.join(format!("{name}.json")), json!({"id": "arc", "outcome": "ok"}).to_string()).unwrap();
        }
        m.answer("POST /v1/locks", 200, r#"{"objects":[]}"#, false);
        let stop = AtomicBool::new(false);
        run(&c, &cfg, &work, Instant::now() + Duration::from_millis(300), &stop);
        assert!(old.join("arc.json").exists() && old.join("rec.json").exists());
        assert!(json_bodies(&m, "POST /v1/locks").iter().all(|b| b.get("objects").is_none()), "no lock for them");
        assert!(!m.log().iter().any(|l| l.contains("/ops/")));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn parts_confirmed_as_existing_count_as_sent() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.duplicate_part","params":{"existing":[{"path":"a.txt","id":"p1"}]}}"#);
        for _ in 0..12 {
            m.queue("POST /v1/modules/dms/ops/addParts", 503, r#"{"error_id":"core.unavailable"}"#);
        }
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Failed(_)));
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "skipped");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn the_content_hash_goes_with_every_call() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"c.txt","id":"p3"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let want = format!("sha256:{}", sha_hex(&z));
        assert!(json_bodies(&m, "POST /v1/modules/dms/ops/addParts").iter().all(|b| b["contentHash"] == want.as_str()));
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack")[0]["contentHash"], want.as_str());
        let _ = std::fs::remove_dir_all(&work);
        // New content after the first group: lock back, nothing reported.
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.content_changed"}"#);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(released(&m, "lk"));
        assert!(!kept(&work, "rec").exists());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn after_parts_an_error_still_finishes() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, mut cfg, work) = setup(&z);
        cfg.batch = 1;
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        for _ in 0..12 {
            m.queue("POST /v1/modules/dms/ops/addParts", 503, r#"{"error_id":"core.unavailable"}"#);
        }
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Failed(_)));
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin.len(), 1);
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("drone.interrupted"), "{}", fin[0]);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_refused_finish_ends_once_without_contents_then_closed() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 422, r#"{"error_id":"dms.unpack_payload"}"#);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 422, r#"{"error_id":"dms.unpack_payload"}"#);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Failed(_)));
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin.len(), 3);
        assert!(fin[0].get("md").is_some() && fin[1].get("md").is_none());
        assert!(fin.iter().all(|f| f.get("mdplain").is_none()));
        assert_eq!(fin[2]["outcome"], "skipped");
        let _ = std::fs::remove_dir_all(&work);
        // A skipped archive (an entry too large) refused for good: still a
        // last, minimal finish.
        let big = vec![b'x'; 100];
        let z2 = zip_of(&[("a.txt", b"a"), ("big.bin", &big)]);
        let (m, c, mut cfg, work) = setup(&z2);
        cfg.limits.max_entry = 50;
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 422, r#"{"error_id":"dms.unpack_payload"}"#);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 422, r#"{"error_id":"dms.unpack_payload"}"#);
        run_one(&c, &cfg, &work, &job());
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin.len(), 3, "{fin:?}");
        assert!(fin[2]["note"].as_str().unwrap().starts_with("drone.finish_refused"));
        let _ = std::fs::remove_dir_all(&work);
        // tenant.busy on the finish: waited out under the same lock.
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 429, r#"{"error_id":"tenant.busy"}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").len(), 2);
        let _ = std::fs::remove_dir_all(&work);
        // version.changed: the same call again under the same lock.
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"version.changed"}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        assert_eq!(m.bodies("POST /v1/modules/dms/ops/addParts").len(), 2);
        // the lock is not given up in between: released once, after the finish
        let log = m.log();
        assert_eq!(log.iter().filter(|l| l.starts_with("DELETE /v1/locks/")).count(), 1, "{log:?}");
        assert!(log.iter().position(|l| l.starts_with("DELETE /v1/locks/")) > log.iter().rposition(|l| l.contains("/ops/finishUnpack")));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_archive_without_a_valid_hash_or_a_bad_document_id_is_listed() {
        let z = zip_of(&[("a.txt", b"a")]);
        for content in [r#"{"size":9}"#, r#"{"size":9,"sha256":"xyz"}"#] {
            let (m, c, cfg, work) = setup(&z);
            m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{content}}}"#), false);
            assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Skipped(_)));
            assert!(!m.log().iter().any(|l| l.contains("/content") || l.contains("/ops/") || l.contains("/objects/batch")), "{:?}", m.log());
            assert!(released(&m, "lk"));
            assert_eq!(cfg.skip.reason("rec"), Some(Reason::Unreadable));
            let _ = std::fs::remove_dir_all(&work);
        }
        // documentId there, but no object id: listed, the drone goes on
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/rec", 200, r#"{"id":"rec","parts":[{"attributes":{"documentId":"../x"}}]}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Skipped(_)));
        assert!(released(&m, "lk") && !m.log().iter().any(|l| l.contains("/objects/arc")));
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::Unreadable));
        let _ = std::fs::remove_dir_all(&work);
        // a record that is gone rests a while, in memory
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/rec", 404, r#"{"error_id":"object.not_found"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Skipped(_)));
        assert_eq!(cfg.skip.reason("rec"), Some(Reason::Gone));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_outermost_archive_not_unpacked_yet_is_waited_for() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.outermost_not_unpacked"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty(), "no failed finish");
        assert!(released(&m, "lk"));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn broken_archive_is_failed() {
        let (m, c, cfg, work) = setup(b"PK\x03\x04 broken beyond repair");
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Failed(_)));
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "failed");
        let _ = std::fs::remove_dir_all(&work);
    }

    fn idems(m: &Mock, op: &str) -> Vec<String> {
        m.log().into_iter().filter(|l| l.starts_with(&format!("POST /v1/modules/dms/ops/{op}"))).map(|l| l.split("idem=").nth(1).unwrap_or("").split_whitespace().next().unwrap_or("").to_string()).collect()
    }

    #[test]
    fn parts_more_repeats_the_parts_op_under_new_keys_and_kept_parts_count() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"id":"arc","partsDeleted":50,"partsMore":true}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"id":"arc","partsDeleted":7,"partsMore":true}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"old1","kept":true},{"path":"b.txt","id":"p2"}],"replaced":1}"#);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &job()));
        assert_eq!(o, Outcome::Done);
        // the kept part's ticket was not taken: forgotten, the other one not
        let forgotten: Vec<&String> = said.iter().filter(|l| l.contains("ticket forgotten")).collect();
        assert_eq!(forgotten.len(), 1, "{said:?}");
        assert!(forgotten[0].contains("kept the part") && forgotten[0].ends_with("; 1 bytes"), "{said:?}");
        let adds = json_bodies(&m, "POST /v1/modules/dms/ops/addParts");
        assert_eq!(adds.len(), 3);
        assert!(adds.iter().all(|b| *b == adds[0]), "the same call again");
        let k = idems(&m, "addParts");
        assert_eq!(k.iter().collect::<std::collections::BTreeSet<_>>().len(), 3, "a new key each time: {k:?}");
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert!(fin[0]["md"].as_str().unwrap().contains("`old1`"), "a kept part is a part");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn parts_more_repeats_the_finish_and_the_lock_goes_after_the_last() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        taken(&m);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 200, r#"{"id":"arc","partsDeleted":50,"partsMore":true}"#);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 200, r#"{"id":"arc","partsDeleted":3,"partsKept":1,"partsMore":true}"#);
        m.queue("POST /v1/modules/dms/ops/finishUnpack", 200, r#"{"id":"arc","tries":1,"partsDeleted":0}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin.len(), 3);
        assert!(fin.iter().all(|b| *b == fin[0]));
        assert_eq!(idems(&m, "finishUnpack").iter().collect::<std::collections::BTreeSet<_>>().len(), 3);
        let log = m.log();
        assert!(!log.iter().any(|l| l.contains("/ops/finishUnpack") && l.contains("release=true")), "the lock is held through the chain: {log:?}");
        assert_eq!(log.iter().filter(|l| l.starts_with("DELETE /v1/locks/lk ")).count(), 1);
        let last = log.iter().rposition(|l| l.contains("/ops/finishUnpack")).unwrap();
        assert!(log.iter().position(|l| l.starts_with("DELETE /v1/locks/lk ")).unwrap() > last);
        assert!(!kept(&work, "rec").exists());
        // dms 0.5: no partsMore, one call
        let (m, c, cfg, work2) = setup(&z);
        taken(&m);
        assert_eq!(run_one(&c, &cfg, &work2, &job()), Outcome::Done);
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack").len(), 1);
        assert!(released(&m, "lk"));
        let _ = std::fs::remove_dir_all(&work);
        let _ = std::fs::remove_dir_all(&work2);
    }

    #[test]
    fn done_content_changed_is_settled_as_the_refusal() {
        // dms 0.6.0-alpha.5: 2xx done content_changed, not a success
        let z = zip_of(&[("a.txt", b"a")]);
        let done = r#"{"id":"arc","done":"content_changed"}"#;
        let (m, c, cfg, work) = setup(&z);
        taken(&m);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 200, done, false);
        let o = run_one(&c, &cfg, &work, &job());
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with("dms.content_changed")), "{o:?}");
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack").len(), 1, "no closing report");
        assert!(released(&m, "lk") && !kept(&work, "rec").exists());
        assert_eq!(cfg.skip.reason("rec"), None, "it does not rest");
        // on the parts op: no finish; the third in a row lists the record
        for n in 1..=3 {
            let (m, c, _, w) = setup(&z);
            archive(&m, "rdc", "arc", &z);
            m.answer("POST /v1/modules/dms/ops/addParts", 200, done, false);
            let o = run_one(&c, &cfg, &w, &grant("rdc"));
            assert!(matches!(&o, Outcome::Infra(s) if s.starts_with("dms.content_changed")), "{n}: {o:?}");
            assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty() && released(&m, "lk"), "{n}");
            assert_eq!(cfg.skip.reason("rdc"), if n == 3 { Some(Reason::ContentChanging) } else { None }, "{n}");
            let _ = std::fs::remove_dir_all(&w);
        }
        // archive_waiting (a stale archive inside an unfinished one) settles
        // like any other done mark: nothing reported, the record rests
        let (m, c, _, w) = setup(&z);
        archive(&m, "rdw", "arc", &z);
        m.answer("POST /v1/modules/dms/ops/addParts", 200, r#"{"id":"arc","done":"archive_waiting"}"#, false);
        let o = run_one(&c, &cfg, &w, &grant("rdw"));
        assert!(settles(&o), "{o:?}");
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert_eq!(cfg.skip.reason("rdw"), Some(Reason::Gone));
        let _ = std::fs::remove_dir_all(&w);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn content_changed_releases_without_a_report_and_the_third_lists_the_record() {
        let z = zip_of(&[("a.txt", b"a")]);
        // on the finish, after parts: no further finish, nothing kept
        let (m, c, cfg, work) = setup(&z);
        taken(&m);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 409, r#"{"error_id":"dms.content_changed"}"#, false);
        let o = run_one(&c, &cfg, &work, &job());
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with("dms.content_changed")), "{o:?}");
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack").len(), 1, "no closing report");
        assert!(released(&m, "lk") && !kept(&work, "rec").exists());
        assert_eq!(cfg.skip.reason("rec"), None);
        // on the parts op: no finish at all; the third in a row lists the
        // record (a record of its own: the count is per record and process)
        for n in 1..=3 {
            let (m, c, _, w) = setup(&z);
            archive(&m, "rcc", "arc", &z);
            m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.content_changed"}"#, false);
            assert!(matches!(run_one(&c, &cfg, &w, &grant("rcc")), Outcome::Infra(_)), "{n}");
            assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty() && released(&m, "lk"), "{n}");
            assert_eq!(cfg.skip.reason("rcc"), if n == 3 { Some(Reason::ContentChanging) } else { None }, "{n}");
            let _ = std::fs::remove_dir_all(&w);
        }
        // a settled outcome in between starts the count again: done, gone, resting
        for (status, answer) in [(200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#), (200, r#"{"id":"arc","done":"no_content"}"#), (409, r#"{"error_id":"dms.unpack_stale"}"#)] {
            let cfg = UnpackConfig { skip: Default::default(), ..cfg.clone() };
            let changed = |cfg: &UnpackConfig| {
                let (m, c, _, w) = setup(&z);
                archive(&m, "rcs", "arc", &z);
                m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.content_changed"}"#, false);
                assert!(matches!(run_one(&c, cfg, &w, &grant("rcs")), Outcome::Infra(_)));
                let _ = std::fs::remove_dir_all(&w);
            };
            changed(&cfg);
            changed(&cfg);
            let (m, c, _, w) = setup(&z);
            archive(&m, "rcs", "arc", &z);
            m.answer("POST /v1/modules/dms/ops/addParts", status, answer, false);
            let o = run_one(&c, &cfg, &w, &grant("rcs"));
            assert!(settles(&o), "{answer}: {o:?}");
            let _ = std::fs::remove_dir_all(&w);
            let cfg = UnpackConfig { skip: Default::default(), ..cfg.clone() };
            changed(&cfg);
            changed(&cfg);
            assert_eq!(cfg.skip.reason("rcs"), None, "{answer}: counted again from the settled outcome");
            changed(&cfg);
            assert_eq!(cfg.skip.reason("rcs"), Some(Reason::ContentChanging), "{answer}");
        }
        let _ = std::fs::remove_dir_all(&work);
    }
}
