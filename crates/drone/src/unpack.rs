//! The unpack mode: archives of a dms filter (`@dms:needsUnpack`) become
//! parts of the archive.
//!
//! Per archive, with its lock:
//! * how deep it lies: the `container` references upwards; an archive with
//!   two archives above it is not unpacked (`archive.too_deep`), and the
//!   parts the archives above made count against the entries limit;
//! * the content, extracted in a child process ([`crate::container`]);
//! * parts in groups of at most 50: uploads, then the parts op
//!   (`dms:addParts {id, parts: [{upload, mediaType, path, size}], tool,
//!   toolVersion}`) with the lock held. Parts that exist already
//!   (`dms.duplicate_part`, 409, `params.existing`) are left out and the rest
//!   sent again. `version.changed`, `order.retry` and `tenant.busy` are repeated under the
//!   same lock. While the outermost archive of a nested one is still being
//!   unpacked (`partial`, or `dms.outermost_in_progress` before any part was
//!   sent), the lock goes back without a report;
//! * the done op (`dms:finishUnpack {id, outcome, tool, toolVersion, total,
//!   note?, md?, mdplain?}`) releases the lock. `ok`, and `skipped` after
//!   entries were read, carry the table of contents as `md`.
//!
//! Uploads that no op took are deleted (core 0.11.1). An archive with parts
//! is not offered again (dms 0.4.1): once a parts op was taken, every way out
//! ends with the done op, as `skipped` with the reason if nothing better is
//! possible (`skipped` with `drone.interrupted`: `failed` is a broken archive). Before that, infrastructure errors release the lock only, and
//! the archive comes again.

use crate::container::Extractor;
use crate::job::{drop_uploads, fail, infra_or_fail, is_stop, Keeper, Outcome, Step, DENIED, PASSING};
use crate::skip::{Reason, SkipList, TICKETS};
use i3cm_core_client::{idempotency_key, Error, Granted};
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
    /// Archives above at most; one deeper is not unpacked.
    pub max_depth: u32,
    pub limits: Limits,
    /// Parts per call of the parts op.
    pub batch: usize,
    pub extractor: Extractor,
    /// The module's limits for the whole tree of an outermost archive.
    pub tree_parts: u64,
    pub tree_bytes: u64,
    /// Archives passed over (frozen, `ticket.invalid` twice).
    pub skip: std::sync::Arc<SkipList>,
    /// Parts go to a frozen archive as to any other (the module makes
    /// objects of their own for them).
    pub work_on_frozen: bool,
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
            max_depth: 2,
            limits: Limits::ARCHIVE,
            batch: 50,
            extractor: Extractor::child(Kind::Archive),
            tree_parts: 10_000,
            tree_bytes: 4 << 30,
            skip: Default::default(),
            work_on_frozen: false,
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
    /// Parts and bytes the tree of the outermost archive holds already.
    tree_parts: u64,
    tree_bytes: u64,
}

fn unpack_attr<'v>(o: &'v Value, attr: &str) -> Option<&'v Value> {
    o["parts"].as_array().into_iter().flatten().map(|t| &t["attributes"][attr]).find(|v| !v.is_null())
}

/// The archive's place: archives above it, the parts they made, and
/// whether the outermost is still being unpacked.
fn chain(client: &Client, cfg: &UnpackConfig, id: &str) -> Result<Place, Error> {
    let mut depth = 0;
    let mut entries = 0u64;
    let mut outermost_partial = false;
    let (mut tree_parts, mut tree_bytes) = (0, 0);
    let mut cur = id.to_string();
    while depth <= cfg.max_depth {
        let r = client.post("/v1/objects/batch", &json!({"ids": [cur], "references": true}), None)?;
        let o = &r.body["objects"][0];
        let Some(parent) = o["references"][&cfg.container_end].as_array().and_then(|a| a.first()).and_then(|v| v.as_str().or_else(|| v["id"].as_str())) else { break };
        depth += 1;
        let p = client.get(&format!("/v1/objects/{parent}"))?;
        entries += unpack_attr(&p.body, "unpackParts").and_then(Value::as_u64).unwrap_or(0);
        // The last one read is the outermost (or the deepest looked at).
        outermost_partial = unpack_attr(&p.body, "unpackOutcome").and_then(Value::as_str) == Some("partial");
        tree_parts = unpack_attr(&p.body, "unpackTreeParts").and_then(Value::as_u64).unwrap_or(0);
        tree_bytes = unpack_attr(&p.body, "unpackTreeBytes").and_then(Value::as_u64).unwrap_or(0);
        cur = parent.to_string();
    }
    Ok(Place { depth, above: entries, outermost_partial, tree_parts, tree_bytes })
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
    if outcome == "ok" || (outcome == "skipped" && !r.entries.is_empty()) {
        let md = crate::container::toc(r, &|name| ids.get(name).cloned());
        b["mdplain"] = json!(i3cm_text::to_mdplain(&md));
        b["md"] = json!(md);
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

/// An op under the archive's lock; `version.changed`, `order.retry` and
/// `tenant.busy`
/// (siblings of a nested archive write the outermost one too) are repeated
/// under the same lock, a few times.
fn op_locked(client: &Client, op_name: &str, body: &Value, key: &str, lock: &str, release: bool) -> Result<i3cm_core_client::Reply, Error> {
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
            r => return r,
        }
    }
}

enum Batch {
    Done,
    /// The module refuses more parts (`dms.too_many_parts`).
    Full(String),
}

/// Sends one group of parts; fills `ids` with the parts made or found.
#[allow(clippy::too_many_arguments)]
fn send_batch(client: &Client, cfg: &UnpackConfig, job: &Granted, hash: Option<&str>, r: &Report, out: &Path, which: &[usize], n: usize, ids: &mut BTreeMap<String, String>) -> Result<Batch, Step> {
    let mut ups = crate::job::upload_entries(client, "unpack", r, out, which)?;
    for round in 0..3 {
        if ups.is_empty() {
            return Ok(Batch::Done);
        }
        let parts: Vec<Value> = ups.iter().map(|(i, u)| json!({"ticket": u.ticket.as_str(), "mediaType": r.entries[*i].media_type, "path": r.entries[*i].name, "size": r.entries[*i].size})).collect();
        let k = idempotency_key(&["unpack", &job.object, &job.lock, "parts", &n.to_string(), &round.to_string()]);
        let mut body = json!({"id": job.object, "parts": parts, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION});
        if let Some(h) = hash {
            body["contentHash"] = json!(h);
        }
        match op_locked(client, &cfg.parts_op, &body, &k, &job.lock, false) {
            Ok(reply) => {
                for p in reply.body["parts"].as_array().into_iter().flatten() {
                    if let (Some(path), Some(id)) = (p["path"].as_str(), p["id"].as_str()) {
                        ids.insert(path.into(), id.into());
                    }
                }
                return Ok(Batch::Done);
            }
            Err(Error::Refused { status: 409, ref error_id, ref params, .. }) if error_id == "dms.duplicate_part" => {
                let mut known = std::collections::BTreeSet::new();
                for p in params["existing"].as_array().into_iter().flatten() {
                    if let Some(path) = p["path"].as_str() {
                        known.insert(path.to_string());
                        if let Some(id) = p["id"].as_str() {
                            ids.insert(path.into(), id.into());
                        }
                    }
                }
                let (dup, rest): (Vec<_>, Vec<_>) = ups.into_iter().partition(|(i, _)| known.contains(&r.entries[*i].name));
                if dup.is_empty() {
                    // Nothing named that this group holds: not a state to repeat.
                    drop_uploads("unpack", "dms.duplicate_part outside the group", rest.iter().map(|(_, u)| u.size));
                    return Err(Step::Fail(fail("dms.duplicate_part", "the parts op names duplicates outside this group")));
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
                if e.error_id() == "object.frozen" {
                    return Err(Step::Infra(FROZEN.into()));
                }
                if i3cm_core_client::is_ticket_invalid(&e) {
                    let t = TICKETS.invalid(&job.object);
                    if t.twice {
                        cfg.skip.add(&job.object, Reason::TicketInvalid);
                    }
                    if t.stop {
                        return Err(Step::Stop(format!("ticket.invalid on {} archives in a row", i3cm_core_client::MAX_DENIED_IN_A_ROW)));
                    }
                }
                if matches!(e.error_id(), "dms.outermost_in_progress" | "dms.archive_waiting" | "dms.container_in_progress") {
                    return Err(Step::Infra(format!("{}: an archive above is still being unpacked ({})", cfg.parts_op, e.error_id())));
                }
                // New content under the archive: dms dropped the parts; nothing to report.
                if e.error_id() == "dms.content_changed" {
                    return Err(Step::Infra(format!("{CONTENT_CHANGED}: {}", cfg.parts_op)));
                }
                if e.error_id() == "dms.too_many_parts" {
                    return Ok(Batch::Full(match &e {
                        Error::Refused { description, .. } => redact(description),
                        _ => String::new(),
                    }));
                }
                return Err(infra_or_fail(e, &cfg.parts_op));
            }
        }
    }
    drop_uploads("unpack", "repeated duplicates", ups.iter().map(|(_, u)| u.size));
    Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))))
}

/// Works on one locked archive.
pub fn run_one(client: &Client, cfg: &UnpackConfig, work: &Path, job: &Granted) -> Outcome {
    if !is_id(&job.object) {
        let _ = client.release_lock(&job.lock);
        return Outcome::Infra(format!("not an object id: {:?}", job.object.chars().take(80).collect::<String>()));
    }
    let dir = work.join(format!("unpack-{}", job.object));
    let _ = std::fs::remove_dir_all(&dir);
    // A parts op was taken: from here on the archive ends with the done op.
    // (A first one whose answer was lost even after repeats counts as not
    // taken; the done op would most likely not get through either.)
    let mut sent = false;
    // The content's hash as read when the archive was taken (dms 0.4.3):
    // with every call, so new content in between is not taken for the old.
    let mut hash: Option<String> = None;
    let _keeper = Keeper::start(client.clone(), job.lock.clone(), cfg.ttl);
    let r = (|| -> Result<Value, Step> {
        let meta = client.get(&format!("/v1/objects/{}", job.object)).map_err(|e| infra_or_fail(e, "object"))?;
        // Parts would hang on it: a frozen archive is left alone.
        if meta.body["frozen"].as_bool() == Some(true) && !cfg.work_on_frozen {
            return Err(Step::Infra(FROZEN.into()));
        }
        hash = meta.body["content"]["sha256"].as_str().filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit())).map(|h| format!("sha256:{h}"));
        if hash.is_none() {
            eprintln!("unpack: {}: no content hash; a finish after parts is not kept should it fail", job.object);
        }
        let Place { depth, above, outermost_partial, tree_parts, tree_bytes } = chain(client, cfg, &job.object).map_err(|e| infra_or_fail(e, "references"))?;
        if depth > 0 && outermost_partial && depth < cfg.max_depth {
            return Err(Step::Infra("the outermost archive is still being unpacked; later".into()));
        }
        if depth >= cfg.max_depth {
            let r = Report::skipped("archive", "archive.too_deep", format!("{depth} archives above this one"));
            return Ok(done_body(&job.object, &r, &BTreeMap::new()));
        }
        // What the levels above and the whole tree used already is not given again.
        let mut limits = cfg.limits;
        limits.max_entries = limits.max_entries.saturating_sub(above).min(cfg.tree_parts.saturating_sub(tree_parts));
        limits.max_total = limits.max_total.min(cfg.tree_bytes.saturating_sub(tree_bytes));
        limits.max_entry = limits.max_entry.min(limits.max_total);
        if limits.max_entries == 0 || limits.max_total == 0 {
            let r = Report::skipped("archive", "archive.limit", format!("the archives above made {above} parts, the tree holds {tree_parts} parts and {tree_bytes} bytes"));
            return Ok(done_body(&job.object, &r, &BTreeMap::new()));
        }
        let size = meta.body["content"]["size"].as_u64().unwrap_or(0);
        // The archive itself: at most what one archive may unpack to.
        if size > cfg.limits.max_total {
            let r = Report::skipped("archive", "archive.limit", format!("the archive itself has {size} bytes"));
            return Ok(done_body(&job.object, &r, &BTreeMap::new()));
        }
        let out = dir.join("out");
        std::fs::create_dir_all(&out).map_err(|e| Step::Infra(format!("work dir: {e}")))?;
        let input = dir.join("archive");
        {
            let f = std::fs::File::create(&input).map_err(|e| Step::Infra(format!("work file: {e}")))?;
            let mut w = Capped { inner: f, left: cfg.limits.max_total, over: false };
            let res = client.download(&job.object, &mut w);
            if w.over {
                let r = Report::skipped("archive", "archive.limit", "the archive itself is larger than the limit");
                return Ok(done_body(&job.object, &r, &BTreeMap::new()));
            }
            res.map_err(|e| infra_or_fail(e, "content"))?;
        }
        let mut r = cfg.extractor.run(Kind::Archive, &input, &out, limits);
        let _ = std::fs::remove_file(&input);
        if r.outcome == O::Failed && r.reason.as_deref() == Some("unpack.start") {
            return Err(Step::Infra(crate::container::note(&r)));
        }
        let files: Vec<usize> = (0..r.entries.len()).filter(|&i| r.entries[i].file.is_some()).collect();
        let mut ids = BTreeMap::new();
        for (n, group) in files.chunks(cfg.batch.max(1)).enumerate() {
            let res = send_batch(client, cfg, job, hash.as_deref(), &r, &out, group, n, &mut ids);
            // Parts made or confirmed (`existing`): the archive has parts now.
            if !ids.is_empty() && !sent {
                sent = true;
                // Only with a hash: without one, a later finish could close
                // new content of the same object unseen.
                if hash.is_some() {
                    keep_pending(work, &job.object, &interrupted(&job.object, hash.as_deref(), "the drone ended while sending parts"));
                }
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
            eprintln!("unpack: {} parts {}/{}", job.object, ids.len(), files.len());
            for &i in group {
                if let Some(f) = &r.entries[i].file {
                    let _ = std::fs::remove_file(out.join(f));
                }
            }
        }
        Ok(done_body(&job.object, &r, &ids))
    })();
    let _ = std::fs::remove_dir_all(&dir);
    let finish = |body: &Value, try_: &str| op_locked(client, &cfg.done_op, body, &idempotency_key(&["unpack", &job.object, &job.lock, "finish", try_]), &job.lock, true);
    // dms: `failed` is a broken archive; one with parts that could not be
    // finished is `skipped` with the reason, which closes the attempt.
    let closing = if sent { "skipped" } else { "failed" };
    let mut body = match r {
        Ok(b) => b,
        Err(Step::Infra(m)) if m == FROZEN => {
            drop_pending(work, &job.object);
            let _ = client.release_lock(&job.lock);
            cfg.skip.add(&job.object, Reason::Frozen);
            return Outcome::Skipped("frozen".into());
        }
        Err(Step::Infra(m)) if m.starts_with(CONTENT_CHANGED) => {
            drop_pending(work, &job.object);
            let _ = client.release_lock(&job.lock);
            return Outcome::Infra(m);
        }
        Err(Step::Infra(m)) | Err(Step::Stop(m)) if sent => {
            eprintln!("unpack: {}: stopped after parts were sent: {m}", job.object, m = i3cm_tickets::redact(&m));
            interrupted(&job.object, hash.as_deref(), &m)
        }
        Err(Step::Infra(m)) => {
            let _ = client.release_lock(&job.lock);
            return Outcome::Infra(m);
        }
        Err(Step::Stop(m)) => {
            let _ = client.release_lock(&job.lock);
            return Outcome::Stop(m);
        }
        Err(Step::Fail(f)) => json!({"id": job.object, "outcome": closing, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "note": format!("{}: {}", f.error_id, f.description).chars().take(2000).collect::<String>()}),
    };
    if let (Some(h), Some(o)) = (&hash, body.as_object_mut()) {
        o.entry("contentHash").or_insert_with(|| json!(h));
    }
    let mut res = finish(&body, "1");
    // Refused for good (not a 409 of a closed attempt): once more without
    // the table of contents, then as failed, so the archive does not come
    // round again and again.
    let permanent = |r: &Result<i3cm_core_client::Reply, Error>| matches!(r, Err(Error::Refused { status, error_id, .. }) if *status != 409 && !PASSING.contains(&error_id.as_str()));
    if permanent(&res) && body.get("md").is_some() {
        eprintln!("unpack: {}: {} refused with the table of contents: {}", job.object, cfg.done_op, res.as_ref().err().map(|e| redact(&e.to_string())).unwrap_or_default());
        if let Some(o) = body.as_object_mut() {
            o.remove("md");
            o.remove("mdplain");
        }
        res = finish(&body, "2");
    }
    // Unless the body is that last one already (its note says `drone.`).
    let minimal = |b: &Value| b["note"].as_str().is_some_and(|n| n.starts_with("drone."));
    if permanent(&res) && !minimal(&body) {
        let why = res.as_ref().err().map(|e| redact(&e.to_string())).unwrap_or_default();
        body = json!({"id": job.object, "outcome": closing, "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "note": format!("drone.finish_refused: {why}").chars().take(2000).collect::<String>()});
        if let Some(h) = &hash {
            body["contentHash"] = json!(h);
        }
        res = finish(&body, "3");
    }
    // With parts, never give up on the finish: repeat while the keeper holds
    // the lock; if that is not enough, keep the finish for later.
    let closed = |r: &Result<i3cm_core_client::Reply, Error>| matches!(r, Err(Error::Refused { status: 409, error_id, .. }) if !PASSING.contains(&error_id.as_str()));
    let mut extra = 0u64;
    while sent && res.is_err() && !permanent(&res) && !closed(&res) && extra < FINISH_REPEATS {
        extra += 1;
        eprintln!("unpack: {}: {} not through ({}); again", job.object, cfg.done_op, res.as_ref().err().map(|e| redact(&e.to_string())).unwrap_or_default());
        std::thread::sleep(Duration::from_millis(if cfg!(test) { 5 } else { 10_000 } * extra.min(6)));
        res = finish(&body, &format!("x{extra}"));
    }
    if sent && hash.is_some() && res.is_err() && !permanent(&res) && !closed(&res) {
        keep_pending(work, &job.object, &body);
    } else {
        drop_pending(work, &job.object);
    }
    let outcome = body["outcome"].as_str().unwrap_or("").to_string();
    match res {
        Ok(_) if outcome == "failed" || body["note"].as_str().is_some_and(|n| n.starts_with("drone.")) => Outcome::Failed(body["note"].as_str().unwrap_or("").split([';', ':']).next().unwrap_or("").to_string()),
        Ok(_) => Outcome::Done,
        Err(Error::Refused { status: 409, ref error_id, .. }) if !PASSING.contains(&error_id.as_str()) => {
            let _ = client.release_lock(&job.lock);
            Outcome::Done
        }
        Err(e) if is_stop(&e) => {
            let _ = client.release_lock(&job.lock);
            Outcome::Stop(format!("{}: {}", cfg.done_op, redact(&e.to_string())))
        }
        Err(e) => {
            let _ = client.release_lock(&job.lock);
            let denied = if i3cm_core_client::is_denied(&e) { DENIED } else { "" };
            Outcome::Infra(format!("{denied}{}: {}", cfg.done_op, redact(&e.to_string())))
        }
    }
}

/// dms.content_changed on a parts op: the lock goes back, nothing reported.
const CONTENT_CHANGED: &str = "dms.content_changed";

/// The archive is frozen (read so, or `object.frozen` on an op): left alone.
const FROZEN: &str = "object frozen";

/// Extra tries of a finish after parts (about 7 minutes in all).
const FINISH_REPEATS: u64 = 10;

/// An object id as the core gives them: letters, digits, `-`.
pub(crate) fn is_id(s: &str) -> bool {
    !s.is_empty() && s.len() <= 64 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// A name no object id can have (ids have no dot).
fn pending_dir(work: &Path) -> std::path::PathBuf {
    work.join("pending.unpack")
}

fn drop_pending(work: &Path, object: &str) {
    let _ = std::fs::remove_file(pending_dir(work).join(format!("{object}.json")));
}

/// The finish of an interrupted attempt, kept while parts are being sent:
/// a drone killed meanwhile sends it on its next start.
fn interrupted(object: &str, hash: Option<&str>, why: &str) -> Value {
    let mut b = json!({"id": object, "outcome": "skipped", "tool": crate::container::TOOL, "toolVersion": crate::container::TOOL_VERSION, "note": format!("drone.interrupted: {why}").chars().take(2000).collect::<String>()});
    if let Some(h) = hash {
        b["contentHash"] = json!(h);
    }
    b
}

/// Keeps a finish that did not get through, for the next round.
fn keep_pending(work: &Path, object: &str, body: &Value) {
    let d = pending_dir(work);
    let _ = std::fs::create_dir_all(&d);
    match std::fs::write(d.join(format!("{object}.json")), body.to_string()) {
        Ok(()) => eprintln!("unpack: {object}: finish kept for later"),
        Err(e) => eprintln!("unpack: {object}: finish NOT kept ({e}); the archive has parts and no outcome", e = i3cm_tickets::redact(&e.to_string())),
    }
}

/// Sends the finishes kept from earlier rounds, each under a new lock on
/// its archive. Those that get through, or find the attempt closed, go.
fn replay_pending(client: &Client, cfg: &UnpackConfig, work: &Path) {
    let Ok(rd) = std::fs::read_dir(pending_dir(work)) else { return };
    for f in rd.flatten() {
        let path = f.path();
        let Some(object) = path.file_stem().and_then(|s| s.to_str()).filter(|o| is_id(o)).map(String::from) else { continue };
        let Ok(body) = std::fs::read_to_string(&path).map_err(|_| ()).and_then(|t| serde_json::from_str::<Value>(&t).map_err(|_| ())) else {
            let _ = std::fs::remove_file(&path);
            continue;
        };
        let lock = match client.lock_object(&object, cfg.ttl) {
            Ok(g) => match g.into_iter().next() {
                Some(g) => g.lock,
                None => continue,
            },
            Err(e) => {
                eprintln!("unpack: {object}: kept finish, lock: {e}", e = i3cm_tickets::redact(&e.to_string()));
                continue;
            }
        };
        let key = idempotency_key(&["unpack", &object, &lock, "finish", "kept"]);
        match op_locked(client, &cfg.done_op, &body, &key, &lock, true) {
            Ok(_) => {
                eprintln!("unpack: {object}: kept finish sent");
                let _ = std::fs::remove_file(&path);
            }
            Err(Error::Refused { status: 409, ref error_id, .. }) if !PASSING.contains(&error_id.as_str()) => {
                let _ = client.release_lock(&lock);
                let _ = std::fs::remove_file(&path);
            }
            // Refused for good (the archive is gone, the body not taken): as
            // failed without contents once more, then the file goes.
            Err(Error::Refused { status, ref error_id, .. }) if status != 409 && !PASSING.contains(&error_id.as_str()) => {
                eprintln!("unpack: {object}: kept finish refused ({error_id})");
                let b = interrupted(&object, body["contentHash"].as_str(), &format!("kept finish refused: {error_id}"));
                let key = idempotency_key(&["unpack", &object, &lock, "finish", "kept-failed"]);
                if op_locked(client, &cfg.done_op, &b, &key, &lock, true).is_err() {
                    let _ = client.release_lock(&lock);
                }
                let _ = std::fs::remove_file(&path);
            }
            Err(e) => {
                let _ = client.release_lock(&lock);
                eprintln!("unpack: {object}: kept finish not through: {e}", e = i3cm_tickets::redact(&e.to_string()));
            }
        }
    }
}

/// A writer that refuses more than `left` bytes.
struct Capped<W> {
    inner: W,
    left: u64,
    over: bool,
}

impl<W: std::io::Write> std::io::Write for Capped<W> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if b.len() as u64 > self.left {
            self.over = true;
            return Err(std::io::Error::other("larger than the limit"));
        }
        let n = self.inner.write(b)?;
        self.left -= n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Works on archives until the deadline or `stop`. Answers (done, failed,
/// infrastructure errors).
pub fn run(client: &Client, cfg: &UnpackConfig, work: &Path, deadline: Instant, stop: &AtomicBool) -> (usize, usize, usize) {
    let (mut done, mut failed, mut infra) = (0, 0, 0);
    let denials = i3cm_core_client::Denials::default();
    let mut cursor: Option<String> = None;
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        replay_pending(client, cfg, work);
        let job = match client.lock_by_filter(&cfg.filter, cfg.skip.limit(1, 0), cfg.ttl) {
            Ok(g) if g.is_empty() => None,
            Ok(g) => match crate::job::pass_listed("unpack", client, &cfg.skip, g, stop, deadline) {
                Some(j) => Some(j),
                None => continue,
            },
            Err(e @ Error::Auth { .. }) => {
                eprintln!("unpack: lock {}: {e}; stopping", cfg.filter, e = i3cm_tickets::redact(&e.to_string()));
                stop.store(true, Ordering::Relaxed);
                break;
            }
            Err(e) => {
                eprintln!("unpack: lock {}: {e}", cfg.filter, e = i3cm_tickets::redact(&e.to_string()));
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
                    eprintln!("unpack: events {ev}: {e}; stopping", e = i3cm_tickets::redact(&e.to_string()));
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
                eprintln!("unpack: {} stopping: {m}", job.object, m = i3cm_tickets::redact(&m));
                stop.store(true, Ordering::Relaxed);
            }
            Outcome::Infra(m) => {
                infra += 1;
                eprintln!("unpack: {} infra: {m}", job.object, m = i3cm_tickets::redact(&m));
                if m.starts_with(DENIED) && denials.denied(&job.object) {
                    eprintln!("unpack: rights refused on {} archives since the last success; stopping", i3cm_core_client::MAX_DENIED_IN_A_ROW);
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

    fn setup(archive: &[u8]) -> (Mock, Client, UnpackConfig, std::path::PathBuf) {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        let mut cfg = UnpackConfig::new("@dms:needsUnpack");
        cfg.extractor = Extractor::InProcess;
        cfg.batch = 2;
        m.answer("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{}}],"missing":[]}"#, false);
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{{"size":{},"mediaType":"application/zip","sha256":"{}"}}}}"#, archive.len(), "cd".repeat(32)), false);
        m.answer_bytes("GET /v1/objects/arc/content", 200, archive);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 200, r#"{"id":"arc","tries":1}"#, false);
        let work = std::env::temp_dir().join(format!("i3cm-unpack-mode-{}-{}", std::process::id(), m.base().rsplit(':').next().unwrap()));
        std::fs::create_dir_all(&work).unwrap();
        (m, c, cfg, work)
    }

    fn job() -> Granted {
        Granted { object: "arc".into(), lock: "lk".into(), expires_at: String::new() }
    }

    fn json_bodies(m: &Mock, route: &str) -> Vec<Value> {
        m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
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
        assert!(fin[0]["mdplain"].as_str().is_some());
        // Parts op holds the lock, the finish releases it.
        let log = m.log();
        assert!(log.iter().filter(|l| l.contains("/ops/addParts")).all(|l| l.contains("lock=lk") && l.contains("release= ")), "{log:?}");
        assert!(log.iter().any(|l| l.contains("/ops/finishUnpack") && l.contains("release=true")), "{log:?}");
        assert!(!log.iter().any(|l| l.contains("/v1/uploads")), "{log:?}");
        assert!(!work.join("unpack-arc").exists());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_frozen_archive_is_left_alone_and_listed() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, mut cfg, work) = setup(&z);
        m.answer("GET /v1/objects/arc", 200, r#"{"id":"arc","frozen":true,"content":{"size":9,"mediaType":"application/zip"}}"#, false);
        m.answer("DELETE /v1/locks/lk", 200, "{}", false);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Skipped("frozen".into()));
        let log = m.log();
        assert!(!log.iter().any(|l| l.contains("/content") || l.contains("/upload") || l.contains("/ops/")), "no content, no upload, no op: {log:?}");
        assert!(log.iter().any(|l| l.starts_with("DELETE /v1/locks/lk")));
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Frozen));
        // the second time it comes, only its lock is freed
        m.answer("POST /v1/locks", 200, r#"{"lock":"lk2","objects":["arc"]}"#, false);
        let stop = AtomicBool::new(false);
        let before = m.log().len();
        run(&c, &cfg, &work, Instant::now() + Duration::from_millis(300), &stop);
        let after: Vec<String> = m.log()[before..].to_vec();
        assert!(after.iter().all(|l| l.starts_with("POST /v1/locks") || l.starts_with("DELETE /v1/locks/lk2") || l.starts_with("GET /v1/events") || l.starts_with("GET /v1/filters")), "{after:?}");
        assert!(after.iter().any(|l| l.starts_with("DELETE /v1/locks/lk2")));
        // with the switch on, a frozen archive is unpacked as any other
        cfg.work_on_frozen = true;
        cfg.skip = Default::default();
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","frozen":true,"content":{{"size":{},"mediaType":"application/zip","sha256":"{}"}}}}"#, z.len(), "cd".repeat(32)), false);
        m.answer("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#, false);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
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
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Frozen));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn ticket_invalid_twice_lists_the_archive() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        // an id of its own: the count is per object and shared by the process
        let j = Granted { object: "tinv".into(), lock: "lk".into(), expires_at: String::new() };
        m.answer("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"tinv","references":{}}],"missing":[]}"#, false);
        m.answer("GET /v1/objects/tinv", 200, &format!(r#"{{"id":"tinv","content":{{"size":{},"mediaType":"application/zip","sha256":"{}"}}}}"#, z.len(), "cd".repeat(32)), false);
        m.answer_bytes("GET /v1/objects/tinv/content", 200, &z);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"ticket.invalid"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &j), Outcome::Infra(_)));
        assert_eq!(cfg.skip.reason("tinv"), None);
        assert!(matches!(run_one(&c, &cfg, &work, &j), Outcome::Infra(_)));
        assert_eq!(cfg.skip.reason("tinv"), Some(Reason::TicketInvalid));
        assert!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack").is_empty(), "nothing reported");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn ticket_invalid_after_parts_were_taken_closes_the_attempt() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        let j = Granted { object: "tsent".into(), lock: "lk".into(), expires_at: String::new() };
        m.answer("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"tsent","references":{}}],"missing":[]}"#, false);
        m.answer("GET /v1/objects/tsent", 200, &format!(r#"{{"id":"tsent","content":{{"size":{},"mediaType":"application/zip","sha256":"{}"}}}}"#, z.len(), "cd".repeat(32)), false);
        m.answer_bytes("GET /v1/objects/tsent/content", 200, &z);
        // the first group is taken, the second refused for its ticket
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.answer("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"ticket.invalid"}"#, false);
        let (o, said) = i3cm_tickets::capture(|| run_one(&c, &cfg, &work, &j));
        assert!(matches!(o, Outcome::Failed(ref n) if n == "drone.interrupted"), "{o:?}");
        assert_eq!(said, ["unpack: ticket forgotten: dms:addParts refused; 1 bytes"]);
        // parts exist: the attempt is closed as skipped, never left open
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin.len(), 1);
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("drone.interrupted") && !fin[0]["note"].as_str().unwrap().contains("tk_"));
        assert!(!pending_dir(&work).join("tsent.json").exists(), "the finish got through: nothing kept");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_full_window_of_listed_archives_halts_the_unpacker() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        let ids: Vec<String> = (0..50).map(|i| format!("u{i}")).collect();
        ids.iter().for_each(|id| cfg.skip.add(id, Reason::Frozen));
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
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk")));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn deep_archives_and_office_files_are_skipped() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"container":["p1"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"p1","references":{"container":["p0"]}}]}"#);
        m.answer("GET /v1/objects/p1", 200, r#"{"id":"p1","parts":[{"type":"dms:UnpackAttempt","attributes":{"unpackParts":3}}]}"#, false);
        m.answer("GET /v1/objects/p0", 200, r#"{"id":"p0","parts":[]}"#, false);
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
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"arc","references":{"container":["top"]}}]}"#);
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"top","references":{}}]}"#);
        m.answer("GET /v1/objects/top", 200, r#"{"id":"top","parts":[{"type":"dms:UnpackAttempt","attributes":{"unpackOutcome":"partial","unpackParts":7}}]}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(m.bodies("GET /v1/objects/arc/content").is_empty());
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk")));
        let _ = std::fs::remove_dir_all(&work);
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
        m.queue("POST /v1/objects/batch", 200, r#"{"objects":[{"id":"top","references":{}}]}"#);
        m.answer("GET /v1/objects/top", 200, r#"{"id":"top","parts":[{"attributes":{"unpackOutcome":"ok","unpackParts":3,"unpackTreeParts":3,"unpackTreeBytes":1000}}]}"#, false);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let fin = json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!(fin[0]["outcome"], "skipped");
        assert!(fin[0]["note"].as_str().unwrap().starts_with("archive.limit"), "{}", fin[0]);
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/addParts")[0]["parts"].as_array().unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&work);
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
    fn a_finish_after_parts_is_kept_until_it_gets_through() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        m.answer("POST /v1/modules/dms/ops/finishUnpack", 503, r#"{"error_id":"core.unavailable"}"#, false);
        let o = run_one(&c, &cfg, &work, &job());
        assert!(matches!(o, Outcome::Infra(_)), "{o:?}");
        let kept = work.join("pending.unpack").join("arc.json");
        let body: Value = serde_json::from_str(&std::fs::read_to_string(&kept).unwrap()).unwrap();
        assert_eq!(body["outcome"], "ok");
        // The next round: a lock on the archive, the same finish, then gone.
        let (m2, c2, _, _) = setup(&z);
        m2.answer("POST /v1/locks", 200, r#"{"lock":"lk2","objects":["arc"]}"#, false);
        replay_pending(&c2, &cfg, &work);
        assert_eq!(json_bodies(&m2, "POST /v1/modules/dms/ops/finishUnpack")[0], body);
        assert!(!kept.exists());
        // A kept finish refused for good: once more as failed, then gone.
        std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
        std::fs::write(&kept, body.to_string()).unwrap();
        let (m3, c3, _, _) = setup(&z);
        m3.answer("POST /v1/locks", 200, r#"{"lock":"lk3","objects":["arc"]}"#, false);
        m3.queue("POST /v1/modules/dms/ops/finishUnpack", 422, r#"{"error_id":"dms.bad_params"}"#);
        replay_pending(&c3, &cfg, &work);
        let fin = json_bodies(&m3, "POST /v1/modules/dms/ops/finishUnpack");
        assert_eq!((fin.len(), fin[1]["outcome"].as_str()), (2, Some("skipped")));
        assert!(!kept.exists());
        // While parts go out, an interrupted finish is kept; a finish that
        // got through removes it.
        let (m4, c4, cfg4, _) = setup(&z);
        m4.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"}]}"#);
        assert_eq!(run_one(&c4, &cfg4, &work, &job()), Outcome::Done);
        assert!(!kept.exists());
        drop(m);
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
        let h = "ab".repeat(32);
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{{"size":{},"sha256":"{h}"}}}}"#, z.len()), false);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"c.txt","id":"p3"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &job()), Outcome::Done);
        let want = format!("sha256:{h}");
        assert!(json_bodies(&m, "POST /v1/modules/dms/ops/addParts").iter().all(|b| b["contentHash"] == want.as_str()));
        assert_eq!(json_bodies(&m, "POST /v1/modules/dms/ops/finishUnpack")[0]["contentHash"], want.as_str());
        let _ = std::fs::remove_dir_all(&work);
        // New content after the first group: lock back, nothing reported.
        let (m, c, cfg, work) = setup(&z);
        m.queue("POST /v1/modules/dms/ops/addParts", 200, r#"{"parts":[{"path":"a.txt","id":"p1"},{"path":"b.txt","id":"p2"}]}"#);
        m.queue("POST /v1/modules/dms/ops/addParts", 409, r#"{"error_id":"dms.content_changed"}"#);
        assert!(matches!(run_one(&c, &cfg, &work, &job()), Outcome::Infra(_)));
        assert!(m.bodies("POST /v1/modules/dms/ops/finishUnpack").is_empty());
        assert!(m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk")));
        assert!(!work.join("pending.unpack").join("arc.json").exists());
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
        assert!(!m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/")));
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
}
