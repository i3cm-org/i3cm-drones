//! The unpack mode on the archive itself (`--unpack-contract part`, dms
//! 0.7.0 and later with kernel 0.13.0 and later): archives of the named
//! filter `@dms:unpack` carry the work type `dms:UnpackPending {sha256}`;
//! the drone locks the archive itself (no record), unpacks the content of
//! that hash and stores its files as parts.
//!
//! All or nothing, per archive and lock:
//! * read the archive: the `sha256` of its `dms:UnpackPending` (it equals
//!   `content.sha256`) is the `contentHash` of every call;
//! * the pre-check, before anything is sent to dms: the content is
//!   downloaded into the work directory (checked against the hash) and read
//!   whole in a child process ([`crate::container`]) within the operator's
//!   limits per package ([`PackageLimits`]: disk, files, memory, CPU time;
//!   one file at most the core's upload limit). Every business error of the
//!   package (encrypted, an unknown method, a damaged entry or archive, a
//!   format not read, over a limit: "too large for this unpacker") goes to
//!   the kernel as `POST /v1/objects/{id}/fail {type: "dms:UnpackPending",
//!   final: true}` (the kernel failure path of the job mode, sent once), and
//!   nothing is stored;
//! * parts in groups of at most 50: first a query (entries without a
//!   ticket, with `sha256`), then uploads of the files answered
//!   `needsUpload` only, then the parts op with their tickets
//!   (`dms:addParts`); a part kept from an earlier attempt is never
//!   uploaded again, so `dms.duplicate_part` is never provoked;
//! * the done op `dms:finishUnpack {outcome: ok | empty, tool, toolVersion,
//!   total, md?, notes?}` (links and other non-files: notes
//!   `link.skipped`); `partsMore` on either op repeats the same body under a
//!   new key.
//!
//! After the first call to dms only passing failures can come (a time-out,
//! a lost connection, a lock): they go to the kernel without `final`, which
//! counts them and offers the archive again after its waiting time. The
//! next attempt queries first and uploads only what is missing, so no redo
//! marker is kept on disk: dms offers the archive again as long as it
//! carries the work type, also after a lock that ran out. `dms.too_deep`
//! and `dms.container_chain` are final. New content (`dms.content_changed`)
//! releases the lock without a report; `done` marks, `dms.unpack_closed` and
//! `dms.failure_open` end the archive at once.

use crate::container::{Extractor, TOOL, TOOL_VERSION};
use crate::job::{drop_uploads, fail, infra_or_fail, is_stop, Executor, Fail, FailWith, JobConfig, Keeper, Outcome, Step};
use crate::record::{done_mark, Streak, HASH_MISMATCH, MISMATCHES};
use crate::skip::{Reason, SkipList, TICKETS};
use crate::unpack::{existing, is_id, op_more, Capped, CONTENT_CHANGED, RESTING};
use i3cm_core_client::{idempotency_key, Error, Granted, Reply};
use i3cm_tickets::redact;
use i3cm_token::Client;
use i3cm_unpack::{EntryStatus, Kind, Limits, Report};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The named filter of this contract.
pub const FILTER: &str = "@dms:unpack";
/// The work type, the processing type of the kernel's `fail`.
pub const PENDING: &str = "dms:UnpackPending";
/// The core's largest upload (`upload.too_large` above): one file of a
/// package at most.
pub const UPLOAD_LIMIT: u64 = 16 << 30;
/// Notes of `finishUnpack` at most (dms keeps 100).
pub const MAX_NOTES: usize = 100;

/// The operator's limits for one package.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackageLimits {
    /// Bytes in the work directory at most: the archive and what it unpacks to.
    pub disk: u64,
    /// Files in one package at most.
    pub files: u64,
    /// Address space of the reading child.
    pub memory: u64,
    /// CPU time of the reading child.
    pub cpu: Duration,
}

impl Default for PackageLimits {
    fn default() -> PackageLimits {
        PackageLimits { disk: 50 << 30, files: 100_000, memory: 4 << 30, cpu: Duration::from_secs(3600) }
    }
}

impl PackageLimits {
    /// The limits of the reading for an archive of `size` bytes: what is
    /// left of the disk after the archive itself, one file at most the
    /// upload limit, headers (directories, links) four per file.
    pub fn extraction(&self, size: u64) -> Limits {
        let total = self.disk.saturating_sub(size);
        Limits { max_entries: self.files, max_headers: self.files.saturating_mul(4).max(10_000), max_total: total, max_entry: UPLOAD_LIMIT.min(total) }
    }

    /// The reading child with these limits.
    pub fn extractor(&self) -> Extractor {
        Extractor::Child { cpu: self.cpu, memory: self.memory }
    }

    /// One line for the start.
    pub fn line(&self) -> String {
        format!("disk {} MiB, {} files, memory {} MiB, CPU {} s per package", self.disk >> 20, self.files, self.memory >> 20, self.cpu.as_secs())
    }
}

#[derive(Debug, Clone)]
pub struct PartConfig {
    pub filter: String,
    pub events_filter: String,
    pub parts_op: String,
    pub done_op: String,
    pub ttl: u32,
    /// Parts per call of the parts op.
    pub batch: usize,
    pub limits: PackageLimits,
    pub extractor: Extractor,
    /// Archives passed over or resting.
    pub skip: Arc<SkipList>,
    /// The kernel's failure path (type `dms:UnpackPending`, its route):
    /// the job mode's, reused.
    pub fail: JobConfig,
}

impl PartConfig {
    pub fn new(filter: &str) -> PartConfig {
        let skip: Arc<SkipList> = Default::default();
        let limits = PackageLimits::default();
        PartConfig {
            filter: filter.into(),
            events_filter: String::new(),
            parts_op: "dms:addParts".into(),
            done_op: "dms:finishUnpack".into(),
            ttl: 600,
            batch: 50,
            limits,
            extractor: limits.extractor(),
            skip: skip.clone(),
            fail: fail_config(skip),
        }
    }

    /// The skip list, shared with the failure path.
    pub fn set_skip(&mut self, skip: Arc<SkipList>) {
        self.fail.skip = skip.clone();
        self.skip = skip;
    }
}

/// The failure path's settings: only the kernel's fields count.
fn fail_config(skip: Arc<SkipList>) -> JobConfig {
    JobConfig {
        filter: FILTER.into(),
        events_filter: String::new(),
        worker: "unpack".into(),
        input_op: String::new(),
        done_op: String::new(),
        fail_op: String::new(),
        done_status: String::new(),
        ttl: 600,
        budget: Duration::from_secs(600),
        attempts_attr: String::new(),
        max_attempts: 0,
        echo_sha256: false,
        retry_ids: vec![],
        closed_ids: vec![],
        skip,
        work_on_frozen: false,
        fail_with: FailWith::Kernel,
        fail_type: PENDING.into(),
        fail_route: None,
    }
}

/// The unpacker as the job mode's executor, for the kernel's failure
/// report only: its name and its tool.
struct Unpacker;

impl Executor for Unpacker {
    fn name(&self) -> String {
        "unpack".into()
    }
    fn result(&self, _: &Client, _: &JobConfig, _: &Granted, _: &Value, _: &Path, _: Map<String, Value>, _: &mut Vec<u64>) -> Result<Value, Step> {
        Err(Step::Infra("the unpacker runs no jobs".into()))
    }
    fn tool(&self) -> (String, String) {
        (TOOL.into(), TOOL_VERSION.into())
    }
}

/// How the work on an archive ended before (or instead of) a success.
enum End {
    /// Nothing more to do (gone, closed, a failure open): the outcome, and
    /// the rest on the skip list, if any.
    Settled(Outcome, String, Option<Reason>),
    /// The package cannot be unpacked: a final failure to the kernel.
    Package(Fail),
    /// Trouble: before the first call to dms the lock goes back; after it,
    /// a failure without `final` to the kernel. A stop stops the drone.
    Step(Step),
    /// New content: the lock goes back, nothing is reported.
    ContentChanged(String),
    /// The download did not match the hash; its size.
    Mismatch(u64),
}

impl From<Step> for End {
    fn from(s: Step) -> End {
        End::Step(s)
    }
}

/// `dms.content_changed` in a row per archive; the third lists it.
static CONTENT_CHANGES: std::sync::LazyLock<Streak> = std::sync::LazyLock::new(Default::default);

/// The archive as read under the lock.
struct Archive {
    id: String,
    /// `sha256:<hex>` of the work type's content.
    hash: String,
    size: u64,
}

/// A read refused: the archive is left alone for a while, never reported.
fn read_refused(e: Error, what: &str) -> End {
    match e {
        Error::Refused { status: 404, .. } => End::Settled(Outcome::Skipped(format!("{what} gone or not readable")), String::new(), Some(Reason::Gone)),
        e => match infra_or_fail(e, what) {
            Step::Fail(f) => End::Settled(Outcome::Skipped(format!("{what}: {}", f.error_id)), String::new(), Some(Reason::Unreadable)),
            s => End::Step(s),
        },
    }
}

/// `sha256` of the archive's `dms:UnpackPending`, if it carries one.
fn pending_sha(o: &Value) -> Option<&str> {
    o["parts"].as_array()?.iter().find(|p| p["type"].as_str() == Some(PENDING))?["attributes"]["sha256"].as_str().filter(|s| !s.is_empty())
}

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Reads the archive: its work type, its content's hash and size.
fn read(client: &Client, id: &str) -> Result<Archive, End> {
    let o = client.get(&format!("/v1/objects/{id}")).map_err(|e| read_refused(e, "archive"))?.body;
    let Some(want) = pending_sha(&o) else {
        // Unpacked meanwhile, or a filter that lags behind.
        return Err(End::Settled(Outcome::Done, format!("no {PENDING}: not up for unpacking"), Some(Reason::Closed)));
    };
    let Some(have) = o["content"]["sha256"].as_str().filter(|h| is_hex64(h)) else {
        return Err(End::Settled(Outcome::Skipped("no content".into()), "the archive has no content".into(), Some(Reason::Gone)));
    };
    if !is_hex64(want) {
        return Err(End::Settled(Outcome::Skipped(format!("{PENDING} names no valid hash")), String::new(), Some(Reason::Unreadable)));
    }
    if !want.eq_ignore_ascii_case(have) {
        // The work type is not yet on the new content.
        return Err(End::ContentChanged(format!("{CONTENT_CHANGED}: {PENDING} names other content than the archive has")));
    }
    Ok(Archive { id: id.into(), hash: format!("sha256:{}", want.to_ascii_lowercase()), size: o["content"]["size"].as_u64().unwrap_or(0) })
}

/// A failure of the package, final: the message without names from it,
/// the names in the log (the hint).
fn package(code: &str, summary: impl Into<String>, entries: &[String]) -> End {
    let hint = (!entries.is_empty()).then(|| format!("entries: {}", entries.join(", ")));
    End::Package(Fail { error_id: code.into(), description: summary.into(), hint, retry: false, refusal_final: Some(true) })
}

/// How an answer of the parts or the done op ends the work, if it does.
fn refusal(id: &str, op: &str, res: Result<Reply, Error>) -> Result<Reply, End> {
    if let Some(mark) = done_mark(&res) {
        let mark = redact(&mark).chars().take(80).collect::<String>();
        let rest = (mark != "document_gone").then_some(Reason::Gone);
        return Err(End::Settled(Outcome::Done, format!("{op}: done: {mark}"), rest));
    }
    let e = match res {
        Ok(r) => return Ok(r),
        Err(e) => e,
    };
    let eid = e.error_id().to_string();
    Err(match eid.as_str() {
        CONTENT_CHANGED => End::ContentChanged(format!("{CONTENT_CHANGED}: {op}")),
        "dms.unpack_closed" | "dms.failure_open" => End::Settled(Outcome::Done, format!("{op}: {eid}"), Some(Reason::Closed)),
        "dms.not_an_archive" => End::Settled(Outcome::Skipped(eid.clone()), format!("{op}: {eid}"), Some(Reason::Unreadable)),
        "dms.too_deep" => package(&eid, "the archive lies deeper than the kernel nests parts", &[]),
        "dms.container_chain" => package(&eid, "the chain of archives above runs in a circle or is too deep", &[]),
        "dms.bad_params" | "dms.unpack_outcome" | "dms.unpack_payload" | "dms.md_inline_image" => End::Step(Step::Stop(format!("{op}: {eid}: {}", redact(&e.to_string())))),
        _ if i3cm_core_client::is_denied(&e) && !matches!(e, Error::Infra(_)) => End::Step(Step::Stop(format!("{op} refused ({eid}): the account lacks write on {PENDING} or derive on the archive (profile dms:unpacker)"))),
        _ if is_stop(&e) => End::Step(Step::Stop(format!("{op}: {}", redact(&e.to_string())))),
        _ if i3cm_core_client::is_ticket_invalid(&e) => {
            let t = TICKETS.invalid(id);
            if t.stop {
                End::Step(Step::Stop(format!("ticket.invalid on {} archives in a row", i3cm_core_client::MAX_DENIED_IN_A_ROW)))
            } else {
                End::Step(Step::Infra(format!("{op}: ticket.invalid")))
            }
        }
        _ => End::Step(infra_or_fail(e, op)),
    })
}

/// Where the work on an archive stands.
struct Job<'a> {
    grant: &'a Granted,
    hash: String,
    /// A call that may write went to dms: from then on, trouble is reported
    /// to the kernel without `final`.
    sent: bool,
}

impl Job<'_> {
    fn key(&self, what: &[&str]) -> String {
        let mut k = vec!["unpack-part", self.grant.object.as_str(), self.grant.lock.as_str()];
        k.extend_from_slice(what);
        idempotency_key(&k)
    }

    fn body(&self, parts: Vec<Value>) -> Value {
        json!({"id": self.grant.object, "contentHash": self.hash, "tool": TOOL, "toolVersion": TOOL_VERSION, "parts": parts})
    }
}

/// The parameters of a `dms.duplicate_part` refusal, if it is one.
fn duplicate(res: &Result<Reply, Error>) -> Option<Value> {
    match res {
        Err(Error::Refused { status: 409, error_id, params, .. }) if error_id == "dms.duplicate_part" => Some(params.clone()),
        _ => None,
    }
}

/// The paths `dms.duplicate_part` names, with their ids into `ids`; an
/// error when it names none of `paths` (not a state to repeat).
fn duplicates(params: &Value, ids: &mut BTreeMap<String, String>, paths: &[&str], op: &str) -> Result<std::collections::BTreeSet<String>, End> {
    let known = existing(params, ids);
    if !paths.iter().any(|p| known.contains(*p)) {
        return Err(End::Step(Step::Fail(fail("dms.duplicate_part", format!("{op} names duplicates outside this group")))));
    }
    eprintln!("unpack: WARNING: {op} answered dms.duplicate_part for {} paths; they are taken as stored", known.len());
    Ok(known)
}

/// One group: the query, the uploads of what is missing, the parts op.
/// Fills `ids` with the parts there.
#[allow(clippy::too_many_arguments)]
fn send_group(client: &Client, cfg: &PartConfig, job: &mut Job, r: &Report, out: &Path, group: &[usize], n: usize, ids: &mut BTreeMap<String, String>) -> Result<(), End> {
    let id = job.grant.object.clone();
    let lock = job.grant.lock.clone();
    // The query: which of these files does the archive have already?
    let mut asking: Vec<usize> = group.to_vec();
    let mut upload: Vec<usize> = Vec::new();
    for round in 0..3 {
        if asking.is_empty() {
            break;
        }
        let parts = asking.iter().map(|&i| {
            let e = &r.entries[i];
            json!({"path": e.name, "sha256": e.sha256.as_deref().unwrap_or("").to_ascii_lowercase(), "size": e.size, "mediaType": e.media_type})
        });
        let body = job.body(parts.collect());
        job.sent = true;
        let res = op_more(client, &cfg.parts_op, &body, &job.key(&["ask", &n.to_string(), &round.to_string()]), &lock, false, &id);
        if let Some(params) = duplicate(&res) {
            // only with a state of dms this drone did not leave: as for an
            // upload, the named parts count
            let names: Vec<&str> = asking.iter().map(|&i| r.entries[i].name.as_str()).collect();
            let known = duplicates(&params, ids, &names, &cfg.parts_op)?;
            asking.retain(|&i| !known.contains(&r.entries[i].name));
            continue;
        }
        let reply = refusal(&id, &cfg.parts_op, res)?;
        let mut there = std::collections::BTreeSet::new();
        for p in reply.body["parts"].as_array().into_iter().flatten() {
            let (Some(path), Some(pid)) = (p["path"].as_str(), p["id"].as_str()) else { continue };
            if p["needsUpload"].as_bool() != Some(true) && asking.iter().any(|&i| r.entries[i].name == path) {
                ids.insert(path.into(), pid.into());
                there.insert(path.to_string());
            }
        }
        // needsUpload, and (defensively) any file the answer left out
        upload.extend(asking.iter().filter(|&&i| !there.contains(&r.entries[i].name)));
        if !there.is_empty() {
            eprintln!("unpack: {id}: group {n}: {} parts there already, {} to upload", there.len(), upload.len());
        }
        asking.clear();
    }
    if !asking.is_empty() {
        return Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))).into());
    }
    if upload.is_empty() {
        return Ok(());
    }
    let mut ups = crate::job::upload_entries(client, "unpack", r, out, &upload)?;
    for round in 0..3 {
        if ups.is_empty() {
            return Ok(());
        }
        let parts = ups.iter().map(|(i, u)| {
            let e = &r.entries[*i];
            json!({"ticket": u.ticket.as_str(), "mediaType": e.media_type, "path": e.name, "size": e.size, "sha256": e.sha256.as_deref().unwrap_or("").to_ascii_lowercase()})
        });
        let body = job.body(parts.collect());
        let res = op_more(client, &cfg.parts_op, &body, &job.key(&["parts", &n.to_string(), &round.to_string()]), &lock, false, &id);
        // A refusal took no ticket (a busy answer neither).
        let refused = matches!(&res, Err(e @ (Error::Refused { .. } | Error::Auth { .. })) if e.error_id() != "idempotency.in_progress") || matches!(&res, Err(e) if crate::unpack::not_run(e)) || done_mark(&res).is_some();
        if let Some(params) = duplicate(&res) {
            let names: Vec<&str> = ups.iter().map(|(i, _)| r.entries[*i].name.as_str()).collect();
            let known = match duplicates(&params, ids, &names, &cfg.parts_op) {
                Ok(k) => k,
                Err(e) => {
                    drop_uploads("unpack", "dms.duplicate_part outside the group", ups.iter().map(|(_, u)| u.size));
                    return Err(e);
                }
            };
            let (dup, rest): (Vec<_>, Vec<_>) = ups.into_iter().partition(|(i, _)| known.contains(&r.entries[*i].name));
            drop_uploads("unpack", "dms.duplicate_part", dup.iter().map(|(_, u)| u.size));
            ups = rest;
            continue;
        }
        match refusal(&id, &cfg.parts_op, res) {
            Ok(reply) => {
                let mut kept = std::collections::BTreeSet::new();
                for p in reply.body["parts"].as_array().into_iter().flatten() {
                    if let (Some(path), Some(pid)) = (p["path"].as_str(), p["id"].as_str()) {
                        ids.insert(path.into(), pid.into());
                        if p["kept"].as_bool() == Some(true) {
                            kept.insert(path.to_string());
                        }
                    }
                }
                drop_uploads("unpack", &format!("{} kept the part of earlier content", cfg.parts_op), ups.iter().filter(|(i, _)| kept.contains(&r.entries[*i].name)).map(|(_, u)| u.size));
                if let Some(n) = reply.body["replaced"].as_u64().filter(|n| *n > 0) {
                    eprintln!("unpack: {id}: {n} parts of earlier content replaced");
                }
                return Ok(());
            }
            Err(e) => {
                if refused {
                    drop_uploads("unpack", &format!("{} refused", cfg.parts_op), ups.iter().map(|(_, u)| u.size));
                }
                return Err(e);
            }
        }
    }
    drop_uploads("unpack", "repeated duplicates", ups.iter().map(|(_, u)| u.size));
    Err(Step::Fail(fail("dms.duplicate_part", format!("{}: duplicates in three rounds", cfg.parts_op))).into())
}

/// The notes of the done op: links and other non-files left out.
fn notes(r: &Report) -> Vec<Value> {
    let left: Vec<&str> = r.entries.iter().filter(|e| e.status == EntryStatus::NotAFile).map(|e| e.name.as_str()).collect();
    let mut v: Vec<Value> = left.iter().take(MAX_NOTES - 1).map(|p| json!({"code": "link.skipped", "path": p})).collect();
    if left.len() > MAX_NOTES - 1 {
        v.push(json!({"code": "link.skipped.more", "path": format!("{} more", left.len() - (MAX_NOTES - 1))}));
    }
    v
}

/// The done op's body.
fn done_body(job: &Job, r: &Report, ids: &BTreeMap<String, String>, files: usize) -> Value {
    let outcome = if files == 0 { "empty" } else { "ok" };
    let mut b = json!({"id": job.grant.object, "contentHash": job.hash, "outcome": outcome, "tool": TOOL, "toolVersion": TOOL_VERSION, "total": r.entries.len()});
    let n = notes(r);
    if !n.is_empty() {
        b["notes"] = Value::Array(n);
    }
    if outcome == "ok" {
        b["md"] = json!(crate::container::toc(r, &|name| ids.get(name).cloned()));
    }
    b
}

/// The pre-check: the archive downloaded and read whole within the limits.
/// Gives the report and the directory of its files, or why the package is
/// not to be stored at all.
fn precheck(client: &Client, cfg: &PartConfig, a: &Archive, dir: &Path) -> Result<Report, End> {
    let lim = &cfg.limits;
    if a.size > lim.disk {
        return Err(package("archive.too_large", format!("too large for this unpacker: the archive has {} bytes, the limit is {} bytes", a.size, lim.disk), &[]));
    }
    let out = dir.join("out");
    std::fs::create_dir_all(&out).map_err(|e| Step::Infra(format!("work dir: {e}")))?;
    let input = dir.join("archive");
    {
        let f = std::fs::File::create(&input).map_err(|e| Step::Infra(format!("work file: {e}")))?;
        let mut w = Capped { inner: f, left: lim.disk, over: false, hash: <sha2::Sha256 as sha2::Digest>::new(), size: 0 };
        let res = client.download(&a.id, &mut w);
        if w.over {
            return Err(package("archive.too_large", format!("too large for this unpacker: the archive is larger than {} bytes", lim.disk), &[]));
        }
        res.map_err(|e| read_refused(e, "content"))?;
        let got = format!("sha256:{}", i3cm_unpack::hex(&sha2::Digest::finalize(w.hash)));
        if a.hash != got {
            return Err(End::Mismatch(w.size));
        }
    }
    let r = cfg.extractor.run(Kind::Archive, &input, &out, lim.extraction(a.size));
    let _ = std::fs::remove_file(&input);
    // The machine's trouble, not the package's: the lock goes back.
    if matches!(r.reason.as_deref(), Some("unpack.start" | "unpack.read" | "unpack.write")) {
        return Err(Step::Infra(crate::container::note(&r)).into());
    }
    if let Some(pf) = r.package_failure() {
        // A crash under the limits is the package's: it cannot be read here.
        return Err(package(&pf.code, pf.summary, &pf.entries));
    }
    Ok(r)
}

/// Works on one locked archive.
fn attempt(client: &Client, cfg: &PartConfig, job: &mut Job, dir: &Path) -> Result<Reply, End> {
    let a = read(client, &job.grant.object)?;
    job.hash = a.hash.clone();
    let r = precheck(client, cfg, &a, dir)?;
    let out = dir.join("out");
    let files: Vec<usize> = (0..r.entries.len()).filter(|&i| r.entries[i].file.is_some()).collect();
    let mut ids = BTreeMap::new();
    for (n, group) in files.chunks(cfg.batch.clamp(1, 50)).enumerate() {
        send_group(client, cfg, job, &r, &out, group, n, &mut ids)?;
        eprintln!("unpack: {} parts {}/{}", a.id, ids.len(), files.len());
        for &i in group {
            if let Some(f) = &r.entries[i].file {
                let _ = std::fs::remove_file(out.join(f));
            }
        }
    }
    if ids.len() < files.len() {
        // Every file answered with a part, or the attempt is not through.
        return Err(Step::Infra(format!("{} of {} files have no part after the parts op", files.len() - ids.len(), files.len())).into());
    }
    let mut body = done_body(job, &r, &ids, files.len());
    let lock = job.grant.lock.clone();
    job.sent = true;
    let res = op_more(client, &cfg.done_op, &body, &job.key(&["finish", "1"]), &lock, true, &a.id);
    match refusal(&a.id, &cfg.done_op, res) {
        // The table of contents refused: once more without it.
        Err(End::Step(Step::Stop(m))) if body.get("md").is_some() && m.contains("dms.unpack_payload") => {
            eprintln!("unpack: {}: {} refused with the table of contents ({}); once more without it", a.id, cfg.done_op, redact(&m));
            if let Some(o) = body.as_object_mut() {
                o.remove("md");
            }
            let res = op_more(client, &cfg.done_op, &body, &job.key(&["finish", "2"]), &lock, true, &a.id);
            refusal(&a.id, &cfg.done_op, res)
        }
        r => r,
    }
}

/// Works on one locked archive (`grant.object`): unpacks it, or reports the
/// failure to the kernel. Every way out releases the lock.
pub fn run_one(client: &Client, cfg: &PartConfig, work: &Path, grant: &Granted) -> Outcome {
    let id = grant.object.as_str();
    let release = || {
        if let Err(e) = client.release_lock(&grant.lock) {
            eprintln!("unpack: {id}: lock not released: {e}", e = redact(&e.to_string()));
        }
    };
    if !is_id(id) {
        release();
        return Outcome::Infra(format!("not an object id: {:?}", id.chars().take(80).collect::<String>()));
    }
    let _keeper = Keeper::start(client.clone(), grant.lock.clone(), cfg.ttl);
    let dir = work.join(format!("unpack-{id}"));
    let _ = std::fs::remove_dir_all(&dir);
    let mut job = Job { grant, hash: String::new(), sent: false };
    let r = attempt(client, cfg, &mut job, &dir);
    let _ = std::fs::remove_dir_all(&dir);
    if !matches!(r, Err(End::Mismatch(_))) {
        HASH_MISMATCH.clear(id);
    }
    if !matches!(r, Err(End::ContentChanged(_))) {
        CONTENT_CHANGES.clear(id);
    }
    let kernel = |f: &Fail, fin: bool| crate::job::report_to_kernel(client, &cfg.fail, &Unpacker, grant, f, fin);
    match r {
        Ok(reply) => {
            // op_more released the lock after the last answer.
            let b = &reply.body;
            eprintln!("unpack: {id}: unpacked, {} parts, {} bytes{}", b["parts"], b["bytes"], b["partsDeleted"].as_u64().filter(|n| *n > 0).map(|n| format!(", {n} parts of earlier content deleted")).unwrap_or_default());
            TICKETS.ok(id);
            Outcome::Done
        }
        Err(End::Settled(o, why, rest)) => {
            release();
            if let Some(reason) = rest {
                cfg.skip.add(id, reason);
            }
            if !why.is_empty() {
                eprintln!("unpack: {id}: settled ({}); nothing more sent", redact(&why));
            }
            o
        }
        Err(End::Package(f)) => {
            eprintln!("unpack: {id}: not unpacked: {}: {}", f.error_id, redact(&f.description));
            kernel(&f, true)
        }
        Err(End::ContentChanged(m)) => {
            release();
            if CONTENT_CHANGES.bump(id) >= MISMATCHES {
                CONTENT_CHANGES.clear(id);
                eprintln!("unpack: {id}: the archive's content changed {MISMATCHES} times in a row; left out for a while");
                cfg.skip.add(id, Reason::ContentChanging);
            }
            Outcome::Infra(m)
        }
        Err(End::Mismatch(size)) => {
            release();
            let n = HASH_MISMATCH.bump(id);
            let line = format!("archive {id} downloaded with another hash than read ({size} bytes; {n} in a row)");
            eprintln!("unpack: {line}");
            if n >= MISMATCHES {
                HASH_MISMATCH.clear(id);
                cfg.skip.add(id, Reason::HashDiffers);
            }
            Outcome::Infra(line)
        }
        Err(End::Step(Step::Stop(m))) => {
            release();
            Outcome::Stop(m)
        }
        // Passing trouble after a call to dms: the kernel counts the
        // attempt and offers the archive again after its waiting time.
        Err(End::Step(Step::Infra(m))) if job.sent => kernel(&Fail { error_id: "unpack.interrupted".into(), description: redact(&m), hint: None, retry: true, refusal_final: Some(false) }, false),
        Err(End::Step(Step::Fail(f))) if job.sent => kernel(&Fail { retry: true, refusal_final: Some(false), ..f }, false),
        Err(End::Step(Step::Infra(m))) => {
            release();
            Outcome::Infra(m)
        }
        Err(End::Step(Step::Fail(f))) => {
            release();
            Outcome::Infra(format!("{}: {}", f.error_id, redact(&f.description)))
        }
    }
}

/// Works on archives until the deadline or `stop`. Answers (done, failed,
/// infrastructure errors).
pub fn run(client: &Client, cfg: &PartConfig, work: &Path, deadline: Instant, stop: &AtomicBool) -> (usize, usize, usize) {
    let (mut done, mut failed, mut infra) = (0, 0, 0);
    let denials = i3cm_core_client::Denials::default();
    let mut cursor: Option<String> = None;
    while Instant::now() < deadline && !stop.load(Ordering::Relaxed) {
        // Paused by the drone's configuration (while dms:upgradeStock runs):
        // no lock, no wait for events.
        if crate::dconfig::hold_while_paused(stop, deadline) {
            continue;
        }
        let job = match client.lock_by_filter(&cfg.filter, cfg.skip.limit(1, 0), cfg.ttl) {
            Ok(g) if g.is_empty() && crate::dconfig::noticed_empty() => continue,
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
            Outcome::Infra(m) if m.starts_with(CONTENT_CHANGED) => {
                eprintln!("unpack: {} released: {m}; it comes again with the new content", job.object, m = redact(&m));
            }
            Outcome::Infra(m) if m.starts_with(RESTING) => {
                infra += 1;
                eprintln!("unpack: {} {m}", job.object, m = redact(&m));
            }
            Outcome::Infra(m) => {
                infra += 1;
                eprintln!("unpack: {} infra: {m}", job.object, m = redact(&m));
                if m.starts_with(crate::job::DENIED) && denials.denied(&job.object) {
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
    use crate::job::{FailRoute, FailToken};
    use i3cm_core_client::mock::Mock;
    use std::io::Write;

    const ADD: &str = "POST /v1/modules/dms/ops/addParts";
    const FIN: &str = "POST /v1/modules/dms/ops/finishUnpack";
    const KFAIL: &str = "POST /v1/objects/arc/fail";
    const CONTENT: &str = "GET /v1/objects/arc/content";

    fn zip_of(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        for (n, d) in files {
            w.start_file(*n, zip::write::SimpleFileOptions::default()).unwrap();
            w.write_all(d).unwrap();
        }
        w.finish().unwrap().into_inner()
    }

    /// Sets bits or bytes of an entry's local and central header: `local`
    /// and `central` are offsets into each, `f` changes the byte there.
    fn patch(mut z: Vec<u8>, name: &str, local: usize, central: usize, f: impl Fn(&mut u8)) -> Vec<u8> {
        let n = name.as_bytes();
        for i in 0..z.len().saturating_sub(46) {
            if z[i..].starts_with(b"PK\x03\x04") && z[i + 30..].starts_with(n) {
                f(&mut z[i + local]);
            }
            if z[i..].starts_with(b"PK\x01\x02") && z[i + 46..].starts_with(n) {
                f(&mut z[i + central]);
            }
        }
        z
    }

    fn sha_hex(b: &[u8]) -> String {
        i3cm_unpack::hex(&<sha2::Sha256 as sha2::Digest>::digest(b))
    }

    fn archive_body(content: &[u8], media_type: &str) -> String {
        let h = sha_hex(content);
        format!(r#"{{"id":"arc","content":{{"size":{},"mediaType":"{media_type}","sha256":"{h}"}},"types":[{{"type":"dms:Document"}},{{"type":"{PENDING}"}}],"parts":[{{"type":"dms:Document","attributes":{{}}}},{{"type":"{PENDING}","attributes":{{"sha256":"{h}"}}}}]}}"#, content.len())
    }

    fn setup(content: &[u8]) -> (Mock, Client, PartConfig, std::path::PathBuf) {
        let m = Mock::start();
        let mut c = Client::new(&m.base(), "tok");
        c.backoff = Duration::ZERO;
        let mut cfg = PartConfig::new(FILTER);
        cfg.extractor = Extractor::InProcess;
        cfg.batch = 2;
        cfg.fail.fail_route = Some(Arc::new(FailRoute { base: m.base(), token: FailToken::Fixed("t".into()) }));
        m.answer("GET /v1/objects/arc", 200, &archive_body(content, "application/zip"), false);
        m.answer_bytes(CONTENT, 200, content);
        m.answer(FIN, 200, r#"{"id":"arc","parts":3,"bytes":3}"#, false);
        m.answer(KFAIL, 200, &kernel_answer(true), false);
        m.answer("DELETE /v1/locks/lk", 200, "{}", false);
        let work = std::env::temp_dir().join(format!("i3cm-unpack-part-{}-{}", std::process::id(), m.base().rsplit(':').next().unwrap()));
        std::fs::create_dir_all(&work).unwrap();
        (m, c, cfg, work)
    }

    fn kernel_answer(failed: bool) -> String {
        json!({"attempts": 1, "retries": 3, "failed": failed, "counted": true}).to_string()
    }

    fn grant() -> Granted {
        Granted { object: "arc".into(), lock: "lk".into(), expires_at: String::new() }
    }

    fn json_bodies(m: &Mock, route: &str) -> Vec<Value> {
        m.bodies(route).iter().map(|b| serde_json::from_slice(b).unwrap()).collect()
    }

    fn uploads(m: &Mock) -> usize {
        m.log().iter().filter(|l| l.starts_with("POST /upload/")).count()
    }

    fn released(m: &Mock) -> bool {
        m.log().iter().any(|l| l.starts_with("DELETE /v1/locks/lk "))
    }

    fn is_query(p: &Value) -> bool {
        p.get("ticket").is_none()
    }

    /// Answers of the parts op in order: a query whose files are all
    /// missing, an upload that stores them.
    fn missing_then_stored(m: &Mock, names: &[&str], first_id: usize) {
        let q: Vec<Value> = names.iter().map(|n| json!({"path": n, "needsUpload": true})).collect();
        let u: Vec<Value> = names.iter().enumerate().map(|(i, n)| json!({"path": n, "id": format!("p{}", first_id + i)})).collect();
        m.queue(ADD, 200, &json!({ "parts": q }).to_string());
        m.queue(ADD, 200, &json!({ "parts": u }).to_string());
    }

    #[test]
    fn ok_queries_first_uploads_what_is_missing_then_finishes() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        missing_then_stored(&m, &["c.txt"], 3);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds.len(), 4);
        let hash = format!("sha256:{}", sha_hex(&z));
        for (i, b) in adds.iter().enumerate() {
            assert_eq!(b["contentHash"], hash.as_str());
            assert_eq!(b["id"], "arc");
            let parts = b["parts"].as_array().unwrap();
            // query, upload, query, upload
            assert_eq!(parts.iter().all(is_query), i % 2 == 0, "{b}");
            assert!(parts.iter().all(|p| p["sha256"].as_str().is_some_and(|h| h.len() == 64)));
        }
        assert_eq!(uploads(&m), 3);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 1);
        assert_eq!((fin[0]["outcome"].as_str(), fin[0]["contentHash"].as_str(), fin[0]["total"].as_u64()), (Some("ok"), Some(hash.as_str()), Some(3)));
        let md = fin[0]["md"].as_str().unwrap();
        assert!(md.contains("`p1`") && md.contains("`p3`"), "{md}");
        assert!(fin[0].get("note").is_none() && fin[0].get("notes").is_none());
        assert!(!String::from_utf8_lossy(&m.bodies(FIN)[0]).contains("tk_"));
        assert!(m.bodies(KFAIL).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_archive_without_files_finishes_empty_with_its_links_as_notes() {
        let z = zip_of(&[]);
        let (m, c, cfg, work) = setup(&z);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        assert!(m.bodies(ADD).is_empty());
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin[0]["outcome"], "empty");
        assert!(fin[0].get("md").is_none());
        let _ = std::fs::remove_dir_all(&work);
        // a tar of a link only
        let mut b = tar::Builder::new(Vec::new());
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(tar::EntryType::Symlink);
        h.set_size(0);
        h.set_path("l").unwrap();
        h.set_link_name("/etc/passwd").unwrap();
        h.set_cksum();
        b.append(&h, &[][..]).unwrap();
        let t = b.into_inner().unwrap();
        let (m, c, cfg, work) = setup(&t);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        assert!(m.bodies(ADD).is_empty());
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin[0]["outcome"], "empty");
        assert_eq!(fin[0]["notes"], json!([{"code": "link.skipped", "path": "l"}]));
        let _ = std::fs::remove_dir_all(&work);
    }

    /// A package that cannot be unpacked: a final failure to the kernel,
    /// before any call to dms, and nothing uploaded.
    fn fails_final(z: &[u8], code: &str, cfg_of: impl Fn(&mut PartConfig)) -> Value {
        let (m, c, mut cfg, work) = setup(z);
        cfg_of(&mut cfg);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Failed(code.into()));
        assert!(m.bodies(ADD).is_empty(), "{code}: nothing stored");
        assert!(m.bodies(FIN).is_empty());
        assert_eq!(uploads(&m), 0);
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k.len(), 1);
        assert_eq!((k[0]["type"].as_str(), k[0]["final"].as_bool(), k[0]["tool"].as_str()), (Some(PENDING), Some(true), Some(TOOL)));
        assert!(k[0]["message"].as_str().unwrap().starts_with(&format!("{code}: ")), "{}", k[0]);
        let log = m.log();
        let at = |p: &str| log.iter().position(|l| l.starts_with(p)).unwrap_or_else(|| panic!("{p}: {log:?}"));
        assert!(at(KFAIL) < at("DELETE /v1/locks/lk "), "reported under the lock");
        let _ = std::fs::remove_dir_all(&work);
        k[0].clone()
    }

    #[test]
    fn encrypted_unknown_method_damaged_or_too_large_fail_final_without_parts() {
        let two = || zip_of(&[("secret-name.txt", b"secret"), ("open.txt", b"open data here")]);
        // one entry encrypted: the whole package fails; the name only in the log
        let k = fails_final(&patch(two(), "secret-name.txt", 6, 8, |b| *b |= 1), "archive.encrypted", |_| {});
        assert!(!k["message"].as_str().unwrap().contains("secret-name"), "{k}");
        assert!(k["log"].as_str().unwrap().contains("secret-name.txt"), "{k}");
        // a compression method this unpacker does not read (12: bzip2)
        fails_final(&patch(two(), "secret-name.txt", 8, 10, |b| *b = 12), "archive.unknown_method", |_| {});
        // a damaged entry (its checksum does not match)
        fails_final(&patch(two(), "open.txt", 14, 16, |b| *b ^= 0xff), "archive.damaged", |_| {});
        // a damaged archive
        let z = two();
        fails_final(&z[..z.len() / 2], "archive.damaged", |_| {});
        // a format not read, and a document in archive form
        fails_final(b"Rar!\x1a\x07\x01\0", "archive.unsupported", |_| {});
        fails_final(&zip_of(&[("[Content_Types].xml", b"<T/>"), ("_rels/.rels", b"<R/>")]), "archive.document", |_| {});
        // more files than the operator allows
        let k = fails_final(&two(), "archive.too_large", |c| c.limits.files = 1);
        assert!(k["message"].as_str().unwrap().contains("too large for this unpacker"), "{k}");
    }

    #[test]
    fn the_operators_disk_limit_fails_the_package_before_the_download() {
        let z = zip_of(&[("a.txt", b"a")]);
        let k = fails_final(&z, "archive.too_large", |c| c.limits.disk = 10);
        assert!(k["message"].as_str().unwrap().contains("too large for this unpacker"));
        let (m, c, mut cfg, work) = setup(&z);
        cfg.limits.disk = 10;
        run_one(&c, &cfg, &work, &grant());
        assert!(m.bodies(CONTENT).is_empty() && !m.log().iter().any(|l| l.starts_with(CONTENT)), "not downloaded");
        let _ = std::fs::remove_dir_all(&work);
        // unpacked larger than the disk allows after the archive
        let big = zip_of(&[("a.txt", &[b'x'; 4096])]);
        fails_final(&big, "archive.too_large", |c| c.limits.disk = big.len() as u64 + 100);
    }

    #[test]
    fn the_limits_per_package_reach_the_reading() {
        let l = PackageLimits { disk: 50 << 30, files: 7, memory: 1 << 30, cpu: Duration::from_secs(90) };
        let e = l.extraction(10 << 30);
        assert_eq!((e.max_entries, e.max_total, e.max_entry, e.max_headers), (7, 40 << 30, UPLOAD_LIMIT, 10_000));
        assert_eq!(PackageLimits { disk: 1 << 30, ..l }.extraction(1 << 20).max_entry, (1 << 30) - (1 << 20));
        assert!(matches!(l.extractor(), Extractor::Child { cpu, memory } if cpu == Duration::from_secs(90) && memory == 1 << 30));
        let d = PackageLimits::default();
        assert_eq!((d.disk, d.files), (50 << 30, 100_000));
        assert!(crate::container::report_cap(&d.extraction(0)) > 64 << 20);
    }

    #[test]
    fn too_deep_from_the_parts_op_is_final() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","needsUpload":true}]}"#);
        m.queue(ADD, 422, r#"{"error_id":"dms.too_deep","description":"deeper than four levels"}"#);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Failed("dms.too_deep".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!(k[0]["final"], true);
        assert!(m.bodies(FIN).is_empty());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_passing_error_after_the_first_parts_op_fails_without_final() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(KFAIL, 200, &kernel_answer(false), false);
        missing_then_stored(&m, &["a.txt", "b.txt"], 1);
        m.answer(ADD, 503, r#"{"error_id":"core.unavailable"}"#, false);
        let o = run_one(&c, &cfg, &work, &grant());
        assert_eq!(o, Outcome::Retry("unpack.interrupted".into()));
        let k = json_bodies(&m, KFAIL);
        assert_eq!((k.len(), k[0]["final"].as_bool()), (1, Some(false)));
        assert!(m.bodies(FIN).is_empty(), "no finish");
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
        // before any call to dms (the download breaks): the lock goes back, nothing reported
        let (m, c, cfg, work) = setup(&z);
        m.answer_bytes(CONTENT, 503, b"{\"error_id\":\"core.unavailable\"}");
        assert!(matches!(run_one(&c, &cfg, &work, &grant()), Outcome::Infra(_)));
        assert!(m.bodies(KFAIL).is_empty() && m.bodies(ADD).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn a_retry_uploads_only_what_the_query_misses_and_never_a_kept_part() {
        let z = zip_of(&[("a.txt", b"a"), ("b.txt", b"b"), ("c.txt", b"c")]);
        let (m, c, cfg, work) = setup(&z);
        // the earlier attempt stored a.txt and b.txt
        m.queue(ADD, 200, r#"{"parts":[{"path":"a.txt","id":"p1","kept":true},{"path":"b.txt","id":"p2","kept":true}]}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"c.txt","needsUpload":true}]}"#);
        m.queue(ADD, 200, r#"{"parts":[{"path":"c.txt","id":"p3"}]}"#);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        assert_eq!(uploads(&m), 1, "only c.txt");
        let adds = json_bodies(&m, ADD);
        assert_eq!(adds.len(), 3);
        let uploaded: Vec<&str> = adds.iter().flat_map(|b| b["parts"].as_array().unwrap().iter()).filter(|p| !is_query(p)).filter_map(|p| p["path"].as_str()).collect();
        assert_eq!(uploaded, ["c.txt"], "a kept part is never uploaded again (no dms.duplicate_part)");
        let md = json_bodies(&m, FIN)[0]["md"].as_str().unwrap().to_string();
        assert!(md.contains("`p1`") && md.contains("`p2`") && md.contains("`p3`"), "{md}");
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn an_inner_archive_is_a_part_like_any_file() {
        let inner = zip_of(&[("deep.txt", b"deep")]);
        let z = zip_of(&[("inner.zip", &inner), ("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["inner.zip", "a.txt"], 1);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        let adds = json_bodies(&m, ADD);
        let up: Vec<&Value> = adds[1]["parts"].as_array().unwrap().iter().collect();
        let inner_part = up.iter().find(|p| p["path"] == "inner.zip").unwrap();
        assert_eq!(inner_part["mediaType"], "application/zip");
        assert_eq!(inner_part["sha256"], sha_hex(&inner).as_str());
        assert!(!adds.iter().any(|b| b.to_string().contains("deep.txt")), "its files are its own unpacking");
        assert_eq!(uploads(&m), 2);
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn new_content_releases_without_a_report() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 409, r#"{"error_id":"dms.content_changed"}"#, false);
        let o = run_one(&c, &cfg, &work, &grant());
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(CONTENT_CHANGED)), "{o:?}");
        assert!(m.bodies(KFAIL).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
        // the work type still on the earlier content: no download either
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/arc", 200, &archive_body(&z, "application/zip").replacen(&sha_hex(&z), &"0".repeat(64), 1), false);
        let o = run_one(&c, &cfg, &work, &grant());
        assert!(matches!(&o, Outcome::Infra(s) if s.starts_with(CONTENT_CHANGED)), "{o:?}");
        assert!(!m.log().iter().any(|l| l.starts_with(CONTENT)));
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn closed_gone_or_without_work_ends_at_once() {
        let z = zip_of(&[("a.txt", b"a")]);
        // no work type: nothing sent
        let (m, c, cfg, work) = setup(&z);
        m.answer("GET /v1/objects/arc", 200, &format!(r#"{{"id":"arc","content":{{"size":1,"sha256":"{}"}},"parts":[]}}"#, sha_hex(&z)), false);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        assert!(m.bodies(ADD).is_empty() && m.bodies(KFAIL).is_empty());
        assert_eq!(cfg.skip.reason("arc"), Some(Reason::Closed));
        let _ = std::fs::remove_dir_all(&work);
        for answer in [r#"{"id":"arc","done":"document_gone"}"#, r#"{"id":"arc","done":"no_content"}"#] {
            let (m, c, cfg, work) = setup(&z);
            m.answer(ADD, 200, answer, false);
            assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
            assert!(m.bodies(FIN).is_empty() && m.bodies(KFAIL).is_empty());
            assert!(released(&m));
            let _ = std::fs::remove_dir_all(&work);
        }
        for id in ["dms.unpack_closed", "dms.failure_open"] {
            let (m, c, cfg, work) = setup(&z);
            missing_then_stored(&m, &["a.txt"], 1);
            m.answer(FIN, 409, &format!(r#"{{"error_id":"{id}"}}"#), false);
            assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done, "{id}");
            assert!(m.bodies(KFAIL).is_empty());
            assert!(released(&m));
            let _ = std::fs::remove_dir_all(&work);
        }
    }

    #[test]
    fn parts_more_repeats_the_finish_and_a_refused_table_of_contents_goes_once_more_without() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 200, r#"{"id":"arc","partsDeleted":50,"partsMore":true}"#);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        assert_eq!(m.bodies(FIN).len(), 2);
        let _ = std::fs::remove_dir_all(&work);
        let (m, c, cfg, work) = setup(&z);
        missing_then_stored(&m, &["a.txt"], 1);
        m.queue(FIN, 422, r#"{"error_id":"dms.unpack_payload","description":"md too long"}"#);
        assert_eq!(run_one(&c, &cfg, &work, &grant()), Outcome::Done);
        let fin = json_bodies(&m, FIN);
        assert_eq!(fin.len(), 2);
        assert!(fin[0].get("md").is_some() && fin[1].get("md").is_none());
        let _ = std::fs::remove_dir_all(&work);
    }

    #[test]
    fn rights_refused_on_the_parts_op_stop_the_drone() {
        let z = zip_of(&[("a.txt", b"a")]);
        let (m, c, cfg, work) = setup(&z);
        m.answer(ADD, 403, r#"{"error_id":"rights.denied"}"#, false);
        assert!(matches!(run_one(&c, &cfg, &work, &grant()), Outcome::Stop(_)));
        assert!(m.bodies(KFAIL).is_empty());
        assert!(released(&m));
        let _ = std::fs::remove_dir_all(&work);
    }
}
