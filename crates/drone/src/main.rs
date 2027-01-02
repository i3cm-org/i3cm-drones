//! i3cm-drone: the drone frame.
//!
//! Feeds a worker through one or more runners and records each attempt
//! (outcome, tool, version, verdict, duration, error). Infrastructure
//! failures never count as an attempt. Two modes:
//!
//! * files: a queue of files in, `md`, `mdplain` and records into a directory;
//! * core:  objects of a dms filter by lock, results through `dms:render`.
//!
//! `--version` as the first argument prints `i3cm-drone <version>` and ends
//! with exit code 0.
//!
//! usage: i3cm-drone --queue Q.jsonl --out DIR --worker ocrmypdf|docling|convert|text|textlayer
//!                   --runner HOST:HTTPPORT,HOST:RAWPORT [--runner ...]
//!                   [--max-minutes N] [--langs deu+eng] [--jobs 2]
//!        i3cm-drone --core URL --token-file F --filter @dms:needsMdDocling [--filter ...] --out DIR
//!                   --worker ... --runner ... [--lock-ttl 600] [--metrics note|fields]
//!        --filter more than once (core mode): the filters in their order of priority; each
//!                   request starts at the first and asks the next only while the earlier
//!                   ones give no work (one lock per request from a later one). Each filter
//!                   at most once. The job and unpack modes take the first. Against dms
//!                   0.7.0-alpha.20 and later it waits on each dms filter's event list
//!                   (<list>Events; --events-filter instead, when set) and on
//!                   dms:contentPendingEvents, and asks the filters in pauses as well.
//!        --worker convert takes [--soffice PATH] (default: collabora/code image)
//!        --worker docling takes [--docling-lang de,en] [--docling-args "--ocr-engine tesseract …"]
//!        --worker text needs no --runner (text, Markdown, HTML, CSV inside the drone)
//!        [--relative-floor 0.333] [--median-wpp N]: an ok result below that share of the
//!          median words per page (given, or of this drone's last 200 ok results once
//!          there are 30) is poor; 0 switches it off. Only textlayer and ocrmypdf use it
//!          (rungs with a successor)
//!        --worker textlayer reads a PDF's text layer without OCR (pdfminer, OCRmyPDF image;
//!          dms stage "text", filter @dms:needsMdTextLayer)
//!        --worker wasm:PKG.tar.gz runs a worker component (signature in PKG.tar.gz.sig,
//!                   checked against --trusted HEXKEY ... and the keys in --trusted-file PATH
//!                   (one hex key per line, # comments; default /run/secrets/trusted-keys when it
//!                   exists, none for no file; owned by the drone's user or root, not writable
//!                   by group or others; read only where a package is checked);
//!                   --allow-unsigned for development);
//!                   a component without tools needs no --runner;
//!        --objects ID,ID (with --core): work on these objects only (locked by id), then end;
//!                   --filter is then only shown, not used
//!        --input NAME: name of the document's input for a component (default: the first of
//!                   "inputs" in its worker.json, else content)
//!        --worker worker:NAME fetches the package from the core (GET /v1/workers/NAME/package);
//!                   in the files mode --packages URL (with --token-file) names that core
//!                   without working on its objects.
//!        With --core, a missing --filter or --worker is taken from the drone's
//!        configuration (base:DroneConfig, GET /v1/drones/me; the core mode takes its whole
//!        list of filters).
//!        --mode job (with --core): jobs of a module's --filter; --input-op, --done-op,
//!                   --fail-op name the module's operations (ns:op), --done-status the
//!                   word for success (done), --events-filter the filter that wakes it
//!                   (default --filter), --attempts-attr A --max-attempts N a retry at the
//!                   limit as failed, --echo-sha256 the first input's sha256 back with the
//!                   done op, --retry-ids ID,ID refusals reported as retry, --closed-id ID
//!                   (repeatable) refusals that say the job is closed already (no report,
//!                   done; with one set, object.not_found of the job at the input op too);
//!                   --fail-with kernel --fail-type ns:Type: a failed attempt goes to the kernel's
//!                   POST /v1/objects/{id}/fail instead of --fail-op, the kernel counts (kernel
//!                   0.13.0 or later; default --fail-with module); the worker
//!                   is a component (worker:/wasm:)
//!                   or smtp (--secrets FILE, [--smtp-ca PEM] [--smtp-plain-hosts H,H] [--smtp-rate N/min] [--smtp-rate-max N/min]
//!                    [--smtp-connections 4] [--smtp-held 500]; --send-contract order [--begin-op ns:beginAttempt]:
//!                    the order contract (input op sendJob, done op recordAttempt, the kernel's fail
//!                    after a retry; needs --fail-with kernel), default --send-contract mail)
//!                   or tnef (mail's tnefJob / addTnefParts / failTnef: the parts of a winmail.dat)
//!                   or op (--step-op ns:stepX --fail-op ns:failX, no input op: the module works
//!                    in portions in its own step operation, called again while it answers
//!                    {"more": true} (the lock released between portions, the object locked
//!                    again after a second); the drone writes only through those two operations; refusals
//!                    go as retry, those of --failed-ids ID,ID as failed)
//!                   or mail-cut (mail's cutJob / cutMail / failCut: a mail too large for the module,
//!                    read in a child process and reported in groups; [--max-mail-size MiB], default 512;
//!                    needs a build with the mail reader)
//!                   or mail-recheck (mail's recheckJob / recheckMail / failRecheck: a mail stored
//!                    from a stripped copy, compared once with its original read in the same
//!                    limited child; reads only, [--max-mail-size MiB]).
//!                   With --fail-with kernel (mail's order contract) tnef, mail-cut and
//!                   mail-recheck report failed attempts to the kernel; mail-cut keeps --fail-op
//!                   for its restarts; --failed-ids ID,ID: refusals reported with final.
//!        --mode unpack (with --core): --unpack-contract part (the default; setting
//!                   unpackContract; dms 0.7.0 and later, kernel
//!                   0.13.0 and later): archives of --filter (default @dms:unpack) carry the work
//!                   type dms:UnpackPending and are locked themselves; the whole package is read
//!                   and checked before anything is stored, a package that cannot be unpacked goes
//!                   to the kernel's POST /v1/objects/{id}/fail (type dms:UnpackPending, final);
//!                   limits per package: --unpack-disk-gib 50, --unpack-files 100000,
//!                   --unpack-memory-mib 4096, --unpack-cpu-minutes 60, one file at most
//!                   --unpack-max-entry-gib 8, uploads per group at most --unpack-group-mib 2048.
//!                   --unpack-contract record (dms 0.5 and 0.6; to be removed): unpacking
//!                   records of --filter (default @dms:needsUnpack): the files of each record's
//!                   archive become parts through --parts-op (dms:addParts, --batch N parts per
//!                   call, at most 50), closed by --done-op (dms:finishUnpack); the record is
//!                   locked, the ops name the archive.
//!                   (settings unpackDiskGiB, unpackFiles, unpackMemoryMiB, unpackCpuMinutes,
//!                   unpackMaxEntryGiB, unpackGroupMiB). --unpack-transaction off|on|auto
//!                   (setting unpackTransaction, default off; part only): each archive in one
//!                   explicit transaction of the kernel (feature module-transactions, kernel
//!                   0.13.0-alpha.2): nothing of an attempt becomes valid before its end, a failed
//!                   one is rolled back before it is reported; auto when the kernel lists the
//!                   feature and dms is 0.7.0-alpha.9 or later; --unpack-tx-minutes 60
//!                   (unpackTxMinutes); files per archive at most --unpack-max-parts N
//!                   (unpackMaxParts; default 1000 with dms older than 0.7.0-alpha.11, else
//!                   10000, dms's contract; set higher it warns, works only on small tenants;
//!                   above 10000 an archive goes without a transaction). Default --unpack-contract record (dms 0.5 and 0.6, unpacking records).
//!        --mode einvoice (with --core; dms 0.7.0-alpha.15 and later, kernel 0.13.0 and later):
//!                   documents of --filter (default @dms:einvoice) carry dms:EInvoicePending; the
//!                   content is read for an e-invoice (XRechnung UBL, CII, ZUGFeRD / Factur-X in a
//!                   PDF) and closed with dms:finishEInvoice (found, none or failed); with
//!                   --einvoice-data-type ns:Type (setting einvoiceDataType) the invoice
//!                   data is attached to the document as that type first. Failed attempts go to
//!                   the kernel (type dms:EInvoicePending). An older dms: not started, exit code 3.
//!        Containers, and images to flatten, are read in a child process with limits (--extract, internal).
//!        --work-on-frozen: TNEF parts go to frozen objects as to any other (only for a module
//!                   that makes objects of their own for them); no effect in the core and unpack
//!                   modes, where dms takes images and parts at frozen objects as at any other.
//!        Objects passed over are kept in OUT/work/skip-<filter>-<hash>.json; a (first) filter
//!        that offers only those (50 locks, three rounds in a row) ends the drone with exit code 5.
//!        A stage dms refuses (dms.bad_stage) ends it with exit code 2.
//!        --config-minutes N (with --core, default 5): the drone's configuration is read again
//!        every N minutes and after an empty lock; while it says paused no new work is taken.
//!        The token file is read again every 60 s (I3CM_TOKEN_TICK) and after a refused token; a new
//!        token is confirmed with GET /v1/drones/me, the previous one kept until then. With no token
//!        accepted the drone waits up to 120 s (I3CM_TOKEN_WAIT) for a new file, then ends with exit
//!        code 4.

mod container;
mod dms_version;
mod einvoice;
mod core;
mod cut;
mod dconfig;
mod flatten;
mod held;
mod job;
mod images;
mod op;
mod queue;
mod record;
mod relative;
mod runner;
mod skip;
mod sendorder;
mod sentcopy;
mod smtp;
mod tools;
mod unpack;
mod unpack_part;
mod unpack_tx;
mod wasm;
mod worker;

use queue::{DirSink, FileQueue, Record, Sink, Source};
use runner::Runner;
use serde_json::json;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use worker::{RenditionOutcome, Worker};

const INFRA_RETRIES: u32 = 3;

/// Exit code of a drone that stopped on a refusal holding for every job
/// (token, module, core too old): a supervisor sees it as a failure.
const STOPPED: i32 = 3;

struct Args {
    queue: PathBuf,
    out: PathBuf,
    worker: String,
    runners: Vec<(String, String)>,
    max_minutes: f64,
    langs: String,
    jobs: u32,
    core: Option<String>,
    /// Core to fetch worker packages from in the files mode.
    packages: Option<String>,
    /// `job`: the job mode (SPEC of the module's operations below).
    mode: String,
    input_op: String,
    done_op: String,
    /// `unpack`: the op that takes a group of parts, and parts per group.
    parts_op: String,
    batch: usize,
    fail_op: String,
    /// `--worker op`: the module's step operation (`ns:stepX`).
    step_op: String,
    done_status: String,
    events_filter: String,
    attempts_attr: String,
    max_attempts: u64,
    echo_sha256: bool,
    retry_ids: Vec<String>,
    /// `--worker op`: refusals reported as `failed` (all others as `retry`).
    failed_ids: Vec<String>,
    closed_ids: Vec<String>,
    secrets: PathBuf,
    smtp_plain_hosts: Vec<String>,
    smtp_rate: u32,
    smtp_rate_max: u32,
    smtp_connections: usize,
    smtp_held: usize,
    smtp_ca: Option<PathBuf>,
    docling_args: Vec<String>,
    relative_floor: f64,
    median_wpp: Option<f64>,
    docling_lang: String,
    token_file: PathBuf,
    /// The first filter (job and unpack modes take only it).
    filter: String,
    /// All filters in their order (`--filter` more than once, or the
    /// configuration's list): the core mode works through them.
    filters: Vec<String>,
    lock_ttl: u32,
    metrics: core::Metrics,
    soffice: String,
    trusted: Vec<String>,
    /// `--trusted-file`; `none` switches the default file off.
    trusted_file: Option<std::path::PathBuf>,
    allow_unsigned: bool,
    input: String,
    objects: Vec<String>,
    /// The module makes objects of their own for what the drone sends about
    /// a frozen object: images, parts and TNEF parts go as for any other.
    work_on_frozen: bool,
    /// `--max-mail-size` in bytes (mail-cut); `None`: the setting, else the default.
    max_mail_size: Option<u64>,
    /// `--fail-with module|kernel` (empty: the setting, else `module`).
    fail_with: String,
    /// `--fail-type ns:Type`: the processing type of the kernel's `fail`.
    fail_type: String,
    /// `--send-contract mail|order` (empty: the setting, else `mail`).
    send_contract: String,
    /// `--begin-op ns:op`: the order contract's begin operation (empty:
    /// the setting, else `beginAttempt` of the input op's module).
    begin_op: String,
    /// `--config-minutes N`: the drone's entry read again every N minutes
    /// (0: only to notice a pause); `None`: the setting, else 5.
    config_minutes: Option<u64>,
    /// `--unpack-contract part|record` (empty: the setting, else `record`).
    unpack_contract: String,
    /// The operator's limits per package (`part` only); `None`: the
    /// setting, else the default.
    unpack_disk_gib: Option<u64>,
    unpack_files: Option<u64>,
    unpack_memory_mib: Option<u64>,
    unpack_cpu_minutes: Option<u64>,
    unpack_max_entry_gib: Option<u64>,
    unpack_group_mib: Option<u64>,
    /// `--unpack-transaction off|on|auto` (`part` only; empty: the setting,
    /// else `off`).
    unpack_transaction: String,
    /// `--unpack-tx-minutes N`: the deadline asked for a transaction;
    /// `None`: the setting, else 60.
    unpack_tx_minutes: Option<u64>,
    /// `einvoice`: the type the invoice data is written as (`ns:Type`).
    einvoice_data_type: String,
    /// `--unpack-max-parts N`: files per archive at most (`part` only);
    /// `None`: the setting, else by the version of dms.
    unpack_max_parts: Option<u64>,
}

/// Largest `--max-mail-size` in MiB (1 TiB).
const MAX_MAIL_MIB: u64 = 1 << 20;

/// Bounds of the operator's limits per package in the unpack mode.
const MAX_UNPACK_GIB: u64 = 1 << 16;
const MAX_UNPACK_FILES: u64 = 10_000_000;
const MAX_UNPACK_MEMORY_MIB: u64 = 1 << 20;
const MAX_UNPACK_CPU_MINUTES: u64 = 7 * 24 * 60;
/// One file at most: the core's largest upload.
const MAX_UNPACK_ENTRY_GIB: u64 = 16;
/// Bytes uploaded per group at most: the account's staging space (8 GiB).
const MAX_UNPACK_GROUP_MIB: u64 = 8 << 10;
/// The deadline of an unpacker's transaction at most: the kernel's bound
/// of a tenant's limit (24 hours).
const MAX_UNPACK_TX_MINUTES: u64 = 24 * 60;

/// The unpacking contract named: `part` (dms 0.7.0 and later, the work
/// type at the archive; the default) or `record` (dms 0.5 and 0.6,
/// unpacking records; still selectable, to be removed).
fn unpack_contract(s: &str) -> Option<&'static str> {
    match s {
        "part" => Some("part"),
        "record" => Some("record"),
        _ => None,
    }
}

/// Whether the record contract was chosen; none named is `part`.
fn is_record(contract: &str) -> bool {
    contract == "record"
}

/// The default filter of the unpack mode for a contract.
fn unpack_filter(contract: &str) -> &'static str {
    if !is_record(contract) {
        unpack_part::FILTER
    } else {
        "@dms:needsUnpack"
    }
}

/// Where a starter puts the keys of trusted worker packages.
const DEFAULT_TRUSTED_FILE: &str = "/run/secrets/trusted-keys";

/// One hex key per line; blank lines and `#` comments are skipped. The file
/// grants trust: it is opened once and must be a regular file owned by this
/// user or root that nobody else may write, and every key must be one the
/// package check accepts.
fn read_trusted_file(p: &std::path::Path) -> Result<Vec<String>, String> {
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    // Opened once and checked through the handle: a symlink (as in secret
    // volumes) is judged by the file it leads to.
    // O_NONBLOCK: a FIFO at the path must not block before it is refused.
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(p).map_err(|e| e.to_string())?;
    let meta = f.metadata().map_err(|e| e.to_string())?;
    if !meta.is_file() {
        return Err("not a regular file".into());
    }
    // SAFETY: getuid has no preconditions.
    let me = unsafe { libc::getuid() };
    if meta.uid() != me && meta.uid() != 0 {
        return Err(format!("owned by uid {}, not by this user or root", meta.uid()));
    }
    if meta.mode() & 0o022 != 0 {
        return Err(format!("mode {:o}: group or others may write it (chmod go-w)", meta.mode() & 0o777));
    }
    let mut text = String::new();
    f.read_to_string(&mut text).map_err(|e| e.to_string())?;
    let mut keys = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let k = line.split('#').next().unwrap_or("").trim();
        if k.is_empty() {
            continue;
        }
        // The line itself is never shown: the path may name the wrong file.
        if i3cm_worker_host::package::parse_key(k).is_none() {
            return Err(format!("line {}: not an ed25519 public key in hex", n + 1));
        }
        keys.push(k.to_string());
    }
    eprintln!("i3cm-drone: {} trusted key(s) from {}", keys.len(), p.display());
    Ok(keys)
}

/// The keys a worker package may be signed with: `--trusted`, then the key
/// file (`--trusted-file`, else the default when it is there; `none` for
/// neither). Read only where a package is checked; a bad key ends the drone.
fn trusted_keys(a: &Args) -> Vec<String> {
    let mut keys = a.trusted.clone();
    for (i, k) in keys.iter().enumerate() {
        if i3cm_worker_host::package::parse_key(k).is_none() {
            die(&format!("--trusted number {}: not an ed25519 public key in hex", i + 1));
        }
    }
    let file = match &a.trusted_file {
        Some(p) if p.as_os_str() == "none" => None,
        Some(p) => Some(p.clone()),
        None => {
            let d = std::path::PathBuf::from(DEFAULT_TRUSTED_FILE);
            // Only a file that is not there is absent; anything else (an
            // unreadable directory, a broken link) is an error to see.
            match std::fs::symlink_metadata(&d) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                _ => Some(d),
            }
        }
    };
    if let Some(p) = file {
        match read_trusted_file(&p) {
            Ok(k) => keys.extend(k),
            Err(e) => die(&format!("trusted keys {}: {e}", p.display())),
        }
    }
    keys
}

fn defaults() -> Args {
    Args {
        queue: PathBuf::new(),
        out: PathBuf::new(),
        worker: String::new(),
        runners: vec![],
        max_minutes: f64::INFINITY,
        langs: "deu+eng".into(),
        jobs: 2,
        core: None,
        packages: None,
        mode: String::new(),
        input_op: String::new(),
        done_op: String::new(),
        parts_op: String::new(),
        batch: 50,
        fail_op: String::new(),
        step_op: String::new(),
        done_status: String::new(),
        events_filter: String::new(),
        attempts_attr: String::new(),
        max_attempts: 0,
        echo_sha256: false,
        retry_ids: vec![],
        failed_ids: vec![],
        closed_ids: vec![],
        secrets: PathBuf::new(),
        smtp_plain_hosts: vec![],
        smtp_rate: 30,
        smtp_rate_max: 600,
        smtp_connections: 4,
        smtp_held: 500,
        smtp_ca: None,
        docling_args: vec![],
        relative_floor: relative::DEFAULT_FACTOR,
        median_wpp: None,
        docling_lang: "de,en".into(),
        token_file: PathBuf::new(),
        filter: String::new(),
        filters: vec![],
        lock_ttl: 600,
        metrics: core::Metrics::Note,
        soffice: worker::DEFAULT_SOFFICE.into(),
        trusted: vec![],
        trusted_file: None,
        allow_unsigned: false,
        input: String::new(),
        objects: vec![],
        work_on_frozen: false,
        max_mail_size: None,
        fail_with: String::new(),
        send_contract: String::new(),
        begin_op: String::new(),
        fail_type: String::new(),
        config_minutes: None,
        unpack_contract: String::new(),
        unpack_disk_gib: None,
        unpack_files: None,
        unpack_memory_mib: None,
        unpack_cpu_minutes: None,
        unpack_max_entry_gib: None,
        unpack_group_mib: None,
        unpack_transaction: String::new(),
        unpack_tx_minutes: None,
        einvoice_data_type: String::new(),
        unpack_max_parts: None,
    }
}

fn parse_args() -> Args {
    parse_argv(&std::env::args().skip(1).collect::<Vec<_>>())
}

fn parse_argv(v: &[String]) -> Args {
    let mut a = defaults();
    let mut trusted_file: Option<std::path::PathBuf> = None;
    let mut i = 0;
    while i < v.len() {
        let val = v.get(i + 1).cloned().unwrap_or_default();
        if v[i] == "--echo-sha256" {
            a.echo_sha256 = true;
            i += 1;
            continue;
        }
        if v[i] == "--work-on-frozen" {
            a.work_on_frozen = true;
            i += 1;
            continue;
        }
        if v[i] == "--allow-unsigned" {
            a.allow_unsigned = true;
            i += 1;
            continue;
        }
        match v[i].as_str() {
            "--trusted" => a.trusted.push(val),
            "--trusted-file" => trusted_file = Some(val.into()),
            "--input" => a.input = val,
            "--objects" => a.objects = val.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
            "--queue" => a.queue = val.into(),
            "--out" => a.out = val.into(),
            "--worker" => a.worker = val,
            "--runner" => {
                let (h, r) = val.split_once(',').unwrap_or_else(|| die("--runner HOST:HTTP,HOST:RAW"));
                a.runners.push((h.into(), r.into()));
            }
            "--max-minutes" => a.max_minutes = val.parse().ok().filter(|m: &f64| *m >= 0.0).unwrap_or_else(|| die("--max-minutes N (N ≥ 0)")),
            "--langs" => a.langs = val,
            "--jobs" => a.jobs = val.parse().unwrap_or(2),
            "--core" => a.core = Some(val),
            "--packages" => a.packages = Some(val),
            "--mode" => a.mode = val,
            "--input-op" => a.input_op = val,
            "--done-op" => a.done_op = val,
            "--parts-op" => a.parts_op = val,
            "--batch" => a.batch = val.parse().ok().filter(|b| (1..=50).contains(b)).unwrap_or_else(|| die("--batch N (1 to 50)")),
            "--fail-op" => a.fail_op = val,
            "--step-op" => a.step_op = val,
            "--fail-with" => a.fail_with = job::FailWith::parse(&val).map(|_| val.clone()).unwrap_or_else(|| die("--fail-with module|kernel")),
            "--fail-type" => a.fail_type = val,
            "--send-contract" => a.send_contract = sendorder::Contract::parse(&val).map(|_| val.clone()).unwrap_or_else(|| die("--send-contract mail|order")),
            "--begin-op" => a.begin_op = val,
            "--unpack-contract" => a.unpack_contract = unpack_contract(&val).map(String::from).unwrap_or_else(|| die("--unpack-contract part|record")),
            "--unpack-disk-gib" => a.unpack_disk_gib = Some(val.parse().ok().filter(|n| (1..=MAX_UNPACK_GIB).contains(n)).unwrap_or_else(|| die("--unpack-disk-gib N (1 to 65536)"))),
            "--unpack-files" => a.unpack_files = Some(val.parse().ok().filter(|n| (1..=MAX_UNPACK_FILES).contains(n)).unwrap_or_else(|| die("--unpack-files N (1 to 10000000)"))),
            "--unpack-memory-mib" => a.unpack_memory_mib = Some(val.parse().ok().filter(|n| (256..=MAX_UNPACK_MEMORY_MIB).contains(n)).unwrap_or_else(|| die("--unpack-memory-mib N (256 to 1048576)"))),
            "--unpack-max-entry-gib" => a.unpack_max_entry_gib = Some(val.parse().ok().filter(|n| (1..=MAX_UNPACK_ENTRY_GIB).contains(n)).unwrap_or_else(|| die("--unpack-max-entry-gib N (1 to 16)"))),
            "--unpack-max-parts" => a.unpack_max_parts = Some(val.parse().ok().filter(|n| (1..=MAX_UNPACK_FILES).contains(n)).unwrap_or_else(|| die("--unpack-max-parts N (1 to 10000000)"))),
            "--unpack-group-mib" => a.unpack_group_mib = Some(val.parse().ok().filter(|n| (1..=MAX_UNPACK_GROUP_MIB).contains(n)).unwrap_or_else(|| die("--unpack-group-mib N (1 to 8192)"))),
            "--unpack-transaction" => a.unpack_transaction = unpack_tx::Mode::parse(&val).map(|_| val.clone()).unwrap_or_else(|| die("--unpack-transaction off|on|auto")),
            "--einvoice-data-type" => a.einvoice_data_type = val,
            "--unpack-tx-minutes" => a.unpack_tx_minutes = Some(val.parse().ok().filter(|n| (1..=MAX_UNPACK_TX_MINUTES).contains(n)).unwrap_or_else(|| die("--unpack-tx-minutes N (1 to 1440)"))),
            "--unpack-cpu-minutes" => a.unpack_cpu_minutes = Some(val.parse().ok().filter(|n| (1..=MAX_UNPACK_CPU_MINUTES).contains(n)).unwrap_or_else(|| die("--unpack-cpu-minutes N (1 to 10080)"))),
            "--config-minutes" => a.config_minutes = Some(val.parse().ok().filter(|m| *m <= 1440).unwrap_or_else(|| die("--config-minutes N (0 to 1440)"))),
            "--done-status" => a.done_status = val,
            "--events-filter" => a.events_filter = val,
            "--attempts-attr" => a.attempts_attr = val,
            "--max-mail-size" => a.max_mail_size = Some(val.parse::<u64>().ok().filter(|n| (1..=MAX_MAIL_MIB).contains(n)).unwrap_or_else(|| die("--max-mail-size MiB (1 to 1048576)")) << 20),
            "--max-attempts" => a.max_attempts = val.parse().unwrap_or_else(|_| die("--max-attempts N")),
            "--secrets" => a.secrets = val.into(),
            "--smtp-plain-hosts" => a.smtp_plain_hosts = val.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
            "--retry-ids" => a.retry_ids = val.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
            "--failed-ids" => a.failed_ids = val.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
            "--closed-id" => a.closed_ids.extend(val.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty())),
            "--docling-args" => a.docling_args = val.split_whitespace().map(String::from).collect(),
            "--relative-floor" => a.relative_floor = val.parse().ok().filter(|f: &f64| (0.0..1.0).contains(f)).unwrap_or_else(|| die("--relative-floor F (0 ≤ F < 1, 0 = off)")),
            "--median-wpp" => a.median_wpp = Some(val.parse().ok().filter(|m: &f64| *m > 0.0).unwrap_or_else(|| die("--median-wpp N (N > 0)"))),
            "--docling-lang" => a.docling_lang = val,
            "--smtp-ca" => a.smtp_ca = Some(val.into()),
            "--smtp-connections" => a.smtp_connections = val.parse().ok().filter(|n| *n > 0).unwrap_or_else(|| die("--smtp-connections N (SMTP connections at once, N ≥ 1)")),
            "--smtp-held" => a.smtp_held = val.parse().ok().filter(|n| *n > 0).unwrap_or_else(|| die("--smtp-held N (send jobs locked at once, N ≥ 1)")),
            "--smtp-rate-max" => a.smtp_rate_max = val.parse().ok().filter(|n| *n > 0).unwrap_or_else(|| die("--smtp-rate-max N (highest sendRate a mailbox may set, mails per minute)")),
            "--smtp-rate" => a.smtp_rate = val.parse().unwrap_or_else(|_| die("--smtp-rate N (mails per minute for a mailbox without sendRate)")),
            "--soffice" => a.soffice = val,
            "--token-file" => a.token_file = val.into(),
            "--filter" => a.filters.push(val),
            "--lock-ttl" => a.lock_ttl = val.parse().unwrap_or_else(|_| die("--lock-ttl SECONDS")),
            "--metrics" => {
                a.metrics = match val.as_str() {
                    "fields" => core::Metrics::Fields,
                    "note" => core::Metrics::Note,
                    _ => die("--metrics note|fields"),
                }
            }
            "-h" | "--help" => {
                println!("{}", include_str!("main.rs").lines().take_while(|l| l.starts_with("//!")).collect::<Vec<_>>().join("\n"));
                std::process::exit(0);
            }
            o => die(&format!("unknown argument {o}")),
        }
        i += 2;
    }
    a.trusted_file = trusted_file;
    a.filter = a.filters.first().cloned().unwrap_or_default();
    if a.out.as_os_str().is_empty() {
        die("--out is required");
    }
    match &a.core {
        None if a.queue.as_os_str().is_empty() => die("--queue (files) or --core (core) is required"),
        Some(_) if a.token_file.as_os_str().is_empty() => die("--core needs --token-file"),
        _ => {}
    }
    if a.packages.is_some() && a.token_file.as_os_str().is_empty() {
        die("--packages needs --token-file");
    }
    a
}

/// Workers that run inside the drone (text, components without tools) need
/// no runner: one thread does the work. The others need at least one.
fn check_runners(a: &mut Args, needs_runner: bool) {
    if a.runners.is_empty() {
        if needs_runner {
            die("at least one --runner is required for this worker");
        }
        a.runners.push(("none:0".into(), "none:0".into()));
    }
}

fn die(msg: &str) -> ! {
    eprintln!("i3cm-drone: {msg}");
    // a start-up request refused after the wait for a new token file
    std::process::exit(if i3cm_token::no_token() { i3cm_token::EXIT_NO_TOKEN } else { 2 })
}

/// The client for the core, one per process: its clones share the token,
/// the timer that reads the token file again and the wait for a new one.
fn core_client(url: &str, a: &Args) -> i3cm_token::Client {
    static CORE: std::sync::OnceLock<i3cm_token::Client> = std::sync::OnceLock::new();
    CORE.get_or_init(|| {
        let c = i3cm_token::Client::from_token_file(url, &a.token_file).unwrap_or_else(|e| die(&format!("token file: {e}")));
        // a lock renewed at half its time must outlive a wait for a new token file
        c.limit_wait(Duration::from_secs(u64::from(a.lock_ttl) / 4));
        c
    })
    .clone()
}

/// End of the run: `--max-minutes` from the start of the process (set first
/// thing in `main`), for the start-up wait and the work alike.
static RUN_UNTIL: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

fn run_until() -> Instant {
    *RUN_UNTIL.get_or_init(|| Instant::now() + Duration::from_secs(1_000_000_000))
}

/// A start-up request to the core: infrastructure trouble (the core still
/// starting, a tenant answering 503 `tenant.syncing`) is waited out until
/// `--max-minutes` has passed; every other error stops the drone at once.
fn until_up<T>(what: &str, f: impl FnMut() -> Result<T, i3cm_core_client::Error>) -> T {
    until_up_every(what, START_PAUSE, Some(run_until()), f).unwrap_or_else(|e| die(&format!("{what}: {e}")))
}

fn until_up_every<T>(what: &str, pause: Duration, until: Option<Instant>, mut f: impl FnMut() -> Result<T, i3cm_core_client::Error>) -> Result<T, i3cm_core_client::Error> {
    loop {
        match f() {
            Ok(v) => return Ok(v),
            Err(e @ i3cm_core_client::Error::Infra(_)) => {
                let p = match until.map(|u| u.saturating_duration_since(Instant::now())) {
                    Some(left) if left.is_zero() => return Err(e),
                    Some(left) => pause.min(left),
                    None => pause,
                };
                eprintln!("i3cm-drone: {what}: {e}; trying again in {:.0} s", p.as_secs_f64().ceil());
                std::thread::sleep(p);
            }
            Err(e) => return Err(e),
        }
    }
}

const START_PAUSE: Duration = Duration::from_secs(10);

/// The drone's entry as read at start, if it was.
static DRONE_ME: std::sync::OnceLock<Option<serde_json::Value>> = std::sync::OnceLock::new();

/// The skip list of `filter` in `work`, checked against the setup and probed.
fn open_skip(client: &i3cm_token::Client, work: &std::path::Path, filter: &str, worker: &str, work_on_frozen: bool) -> Arc<skip::SkipList> {
    std::fs::create_dir_all(work).unwrap_or_else(|e| die(&format!("work dir: {e}")));
    let me = DRONE_ME.get().and_then(|m| m.as_ref());
    let s = skip::SkipList::open(work, filter, worker, skip::fingerprint(filter, worker, work_on_frozen, me).as_deref());
    s.probe(client, work_on_frozen);
    Arc::new(s)
}

/// The skip list of a filter that hands out records: no `--work-on-frozen`
/// in its fingerprint (it decides nothing there), probed through the
/// records' documents.
fn open_skip_records(client: &i3cm_token::Client, work: &std::path::Path, filter: &str, worker: &str) -> Arc<skip::SkipList> {
    std::fs::create_dir_all(work).unwrap_or_else(|e| die(&format!("work dir: {e}")));
    let me = DRONE_ME.get().and_then(|m| m.as_ref());
    let s = skip::SkipList::open(work, filter, worker, skip::fingerprint(filter, worker, false, me).as_deref());
    s.probe_records(client);
    Arc::new(s)
}

/// The start line for `--work-on-frozen` in a mode where it does nothing.
fn frozen_switch_note(mode: &str, contract: &str, work_on_frozen: bool) -> Option<String> {
    let how = if !is_record(contract) { "whether a frozen archive gets parts is dms's to decide (its filter and its answers)" } else { "a frozen archive is unpacked like any other" };
    (work_on_frozen && mode == "unpack").then(|| format!("i3cm-drone: --work-on-frozen (workOnFrozen) has no effect in the {mode} mode: {how}"))
}

/// The fingerprint of the ladder's setup: the whole ordered list of filters,
/// the worker and the profiles; the frozen switch has no effect there.
fn ladder_fingerprint(filters: &[String], worker: &str, me: Option<&serde_json::Value>) -> Option<String> {
    skip::fingerprint(&filters.join("\n"), worker, false, me)
}

/// The skip lists of the core mode, one file per filter, each checked
/// against the setup of the whole list and probed.
fn open_skips(client: &i3cm_token::Client, work: &std::path::Path, filters: &[String], worker: &str) -> Vec<Arc<skip::SkipList>> {
    std::fs::create_dir_all(work).unwrap_or_else(|e| die(&format!("work dir: {e}")));
    let me = DRONE_ME.get().and_then(|m| m.as_ref());
    let fp = ladder_fingerprint(filters, worker, me);
    filters
        .iter()
        .map(|f| {
            let s = skip::SkipList::open(work, f, worker, fp.as_deref());
            s.probe(client, false);
            Arc::new(s)
        })
        .collect()
}

/// The exit code of a drone that ended: 4 when no token is accepted any
/// more, 5 when its filter offered only listed objects, 3 after a stop, else 0.
fn exit_code(stopped: bool) -> i32 {
    if i3cm_token::no_token() {
        i3cm_token::EXIT_NO_TOKEN
    } else if skip::HALT.load(Ordering::Relaxed) {
        skip::HALTED
    } else if stopped {
        STOPPED
    } else {
        0
    }
}

/// UTC timestamp, RFC 3339, seconds.
fn now_utc() -> String {
    utc_in(std::time::Duration::ZERO)
}

/// The UTC time `d` from now, RFC 3339 to the second.
pub(crate) fn utc_in(d: std::time::Duration) -> String {
    let s = (SystemTime::now() + d).duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
    let (days, rem) = (s.div_euclid(86400), s.rem_euclid(86400));
    // Civil from days (Howard Hinnant).
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", rem / 3600, rem % 3600 / 60, rem % 60)
}

#[derive(Default, serde::Serialize)]
struct Stats {
    started: String,
    updated: String,
    elapsed_s: u64,
    processed: u64,
    ok: u64,
    poor: u64,
    empty: u64,
    skipped: u64,
    failed: u64,
    infra_errors: u64,
    infra_given_up: u64,
    pages: u64,
    bytes: u64,
    tool_ms: u64,
    remaining: usize,
    docs_per_hour: f64,
    pages_per_hour: f64,
    runners_down: Vec<String>,
}

/// Fills what the flags left open from the drone's entry (`base:DroneConfig`,
/// `GET /v1/drones/me`). Without `--filter`, `--worker` or (in the job mode)
/// the operations the entry is needed, and a refusal ends the drone. Without
/// only `--mode` it is read once and a refusal is noted, not fatal. Gives back
/// the entry when it was read.
fn apply_config(a: &mut Args, client: &i3cm_token::Client) -> Option<serde_json::Value> {
    let job_complete = a.mode != "job" || (!a.input_op.is_empty() && !a.done_op.is_empty());
    if !a.filter.is_empty() && !a.worker.is_empty() && job_complete {
        if !a.mode.is_empty() {
            return None;
        }
        return match until_up_every("GET /v1/drones/me", START_PAUSE, Some(run_until()), || client.drone_me()) {
            Ok(me) => {
                apply_drone_config(a, &me);
                Some(me)
            }
            Err(e) => {
                eprintln!("i3cm-drone: GET /v1/drones/me: {e}; going on with the flags");
                None
            }
        };
    }
    let me = until_up("GET /v1/drones/me", || client.drone_me());
    apply_drone_config(a, &me);
    Some(me)
}

/// A setting of the drone: under `config.settings` (the account's free
/// settings, where the kernel delivers them), else at the top of `config`.
fn setting<'a>(cfg: &'a serde_json::Value, k: &str) -> &'a serde_json::Value {
    match cfg["settings"].get(k) {
        Some(v) if !v.is_null() => v,
        _ => &cfg[k],
    }
}

fn apply_drone_config(a: &mut Args, me: &serde_json::Value) {
    let mut cfg = me["config"].clone();
    // A settings text that arrives unparsed is read as JSON.
    if let Some(t) = cfg["settings"].as_str() {
        cfg["settings"] = serde_json::from_str(t).unwrap_or(serde_json::Value::Null);
    }
    let cfg = &cfg;
    let text = |k: &str| setting(cfg, k).as_str().unwrap_or("").to_string();
    if a.mode.is_empty() {
        a.mode = text("mode");
    }
    if a.max_attempts == 0 {
        a.max_attempts = setting(cfg, "maxAttempts").as_u64().unwrap_or(0);
    }
    a.echo_sha256 |= setting(cfg, "echoSha256").as_bool().unwrap_or(false);
    a.work_on_frozen |= setting(cfg, "workOnFrozen").as_bool().unwrap_or(false);
    if a.config_minutes.is_none() {
        a.config_minutes = setting(cfg, "configMinutes").as_u64().filter(|m| *m <= 1440);
    }
    if a.unpack_contract.is_empty() {
        let c = text("unpackContract");
        if !c.is_empty() {
            a.unpack_contract = unpack_contract(&c).map(String::from).unwrap_or_else(|| die(&format!("unpackContract {c:?}: part or record")));
        }
    }
    if a.unpack_transaction.is_empty() {
        let t = text("unpackTransaction");
        if !t.is_empty() {
            a.unpack_transaction = unpack_tx::Mode::parse(&t).map(|_| t.clone()).unwrap_or_else(|| die(&format!("unpackTransaction {t:?}: off, on or auto")));
        }
    }
    for (field, key, range) in [(&mut a.unpack_tx_minutes, "unpackTxMinutes", 1..=MAX_UNPACK_TX_MINUTES), (&mut a.unpack_disk_gib, "unpackDiskGiB", 1..=MAX_UNPACK_GIB), (&mut a.unpack_files, "unpackFiles", 1..=MAX_UNPACK_FILES), (&mut a.unpack_memory_mib, "unpackMemoryMiB", 256..=MAX_UNPACK_MEMORY_MIB), (&mut a.unpack_cpu_minutes, "unpackCpuMinutes", 1..=MAX_UNPACK_CPU_MINUTES), (&mut a.unpack_max_entry_gib, "unpackMaxEntryGiB", 1..=MAX_UNPACK_ENTRY_GIB), (&mut a.unpack_group_mib, "unpackGroupMiB", 1..=MAX_UNPACK_GROUP_MIB), (&mut a.unpack_max_parts, "unpackMaxParts", 1..=MAX_UNPACK_FILES)] {
        if field.is_none() {
            let v = setting(cfg, key);
            if !v.is_null() {
                *field = Some(v.as_u64().filter(|n| range.contains(n)).unwrap_or_else(|| die(&format!("{key} {v}: {} to {}", range.start(), range.end()))));
            }
        }
    }
    if a.max_mail_size.is_none() {
        a.max_mail_size = setting(cfg, "maxMailSize").as_u64().filter(|n| (1..=MAX_MAIL_MIB).contains(n)).map(|n| n << 20);
    }
    if a.retry_ids.is_empty() {
        a.retry_ids = setting(cfg, "retryIds").as_array().map(|v| v.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    }
    if a.failed_ids.is_empty() {
        a.failed_ids = setting(cfg, "failedIds").as_array().map(|v| v.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    }
    if a.closed_ids.is_empty() {
        a.closed_ids = setting(cfg, "closedIds").as_array().map(|v| v.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
    }
    for (field, key) in [(&mut a.input_op, "inputOp"), (&mut a.done_op, "doneOp"), (&mut a.fail_op, "failOp"), (&mut a.step_op, "stepOp"), (&mut a.done_status, "doneStatus"), (&mut a.events_filter, "eventsFilter"), (&mut a.attempts_attr, "attemptsAttr"), (&mut a.fail_with, "failWith"), (&mut a.fail_type, "failType"), (&mut a.send_contract, "sendContract"), (&mut a.begin_op, "beginOp"), (&mut a.einvoice_data_type, "einvoiceDataType")] {
        if field.is_empty() {
            *field = text(key);
        }
    }
    if a.mode == "unpack" {
        if a.worker.is_empty() && cfg["worker"].is_null() {
            a.worker = "unpack".into();
        }
        if a.filter.is_empty() && cfg["filters"].as_array().is_none_or(|f| f.is_empty()) {
            a.filter = unpack_filter(&a.unpack_contract).into();
        }
    }
    if a.mode == "einvoice" {
        // no worker: the reader is built in
        if a.worker.is_empty() && cfg["worker"].is_null() {
            a.worker = "einvoice".into();
        }
        if a.filter.is_empty() && cfg["filters"].as_array().is_none_or(|f| f.is_empty()) {
            a.filter = einvoice::FILTER.into();
        }
    }
    if a.filter.is_empty() {
        let filters: Vec<String> = cfg["filters"].as_array().map(|f| f.iter().filter_map(|x| x.as_str()).map(|f| format!("@{}", f.trim_start_matches('@'))).collect()).unwrap_or_default();
        match filters.as_slice() {
            [] => die("no --filter and no filters in the drone's configuration"),
            // The core mode works through the whole list, in its order.
            [_, ..] if a.mode.is_empty() => a.filters = filters.clone(),
            [f, rest @ ..] => {
                if !rest.is_empty() {
                    eprintln!("i3cm-drone: configuration names {} filters; this mode works on the first, {f}", filters.len());
                }
                a.filters = vec![f.clone()];
            }
        }
        a.filter = a.filters[0].clone();
    } else if a.filters.is_empty() {
        a.filters = vec![a.filter.clone()];
    }
    if a.worker.is_empty() {
        let w = cfg["worker"].as_str().unwrap_or_else(|| die("no --worker and no worker in the drone's configuration"));
        a.worker = if ["ocrmypdf", "docling", "text", "textlayer", "convert"].contains(&w) && a.mode != "job" { w.to_string() } else { format!("worker:{w}") };
    }
    eprintln!("i3cm-drone: configuration of {}: mode {}, filter {}, worker {}", me["name"].as_str().unwrap_or("?"), if a.mode.is_empty() { "core" } else { &a.mode }, a.filters.join(", "), a.worker);
}

/// A worker component from the core (`worker:NAME`) or a file (`wasm:PKG`).
fn make_wasm(a: &Args) -> Option<wasm::WasmWorker> {
    let th = i3cm_text::Thresholds::default();
    // Keys first: a bad key file ends the drone before it waits for the core.
    let keys = if a.worker.starts_with("worker:") || a.worker.starts_with("wasm:") { trusted_keys(a) } else { Vec::new() };
    let mut wk = match a.worker.as_str() {
        w if w.starts_with("worker:") => {
            let url = a.core.as_deref().or(a.packages.as_deref()).unwrap_or_else(|| die("--worker worker:NAME needs --core or --packages"));
            let client = core_client(url, a);
            let p = until_up(&format!("worker package {}", &w[7..]), || client.worker_package(&w[7..]));
            wasm::WasmWorker::from_bytes(&p.bytes, p.signature.as_deref(), &keys, a.allow_unsigned, th).unwrap_or_else(|e| die(&format!("worker package: {e}")))
        }
        w if w.starts_with("wasm:") => wasm::WasmWorker::open(std::path::Path::new(&w[5..]), &keys, a.allow_unsigned, th).unwrap_or_else(|e| die(&format!("worker package: {e}"))),
        _ => return None,
    };
    if !a.input.is_empty() {
        wk.input_name = a.input.clone();
    }
    Some(wk)
}

/// The failure path of the job mode, checked: `kernel` needs a processing
/// type, and the drone then counts no attempts itself.
fn fail_with(a: &Args) -> job::FailWith {
    let w = if a.fail_with.is_empty() { job::FailWith::Module } else { job::FailWith::parse(&a.fail_with).unwrap_or_else(|| die(&format!("failWith {:?}: module or kernel", a.fail_with))) };
    if w == job::FailWith::Kernel && a.fail_type.is_empty() {
        die("--fail-with kernel needs --fail-type ns:Type (or failType in the drone's settings): the processing type the kernel counts");
    }
    w
}

/// With `--fail-with kernel`: the kernel must take `fail` (`GET /v1/version`:
/// 0.13.0 or later, its pre-releases included, or `failures` among its
/// `features`), else the drone ends with exit code 3; then the route for
/// `fail` (outside the client's resends; once more after a lost answer only
/// when the kernel honours `Idempotency-Key`). Answers `GET /v1/version`.
fn kernel_route(url: &str, a: &Args, client: &i3cm_token::Client, cfg: &mut job::JobConfig) -> serde_json::Value {
    if cfg.fail_with != job::FailWith::Kernel {
        return serde_json::Value::Null;
    }
    // The cutter's restart stays the module's: it needs the fail operation.
    if (a.worker == cut::WORKER || a.worker == format!("worker:{}", cut::WORKER)) && a.fail_op.is_empty() {
        die("--worker mail-cut with --fail-with kernel needs --fail-op (mail:failCut): a new round of the cut is the module's");
    }
    let v = match until_up_every("GET /v1/version", START_PAUSE, Some(run_until()), || client.get("/v1/version")) {
        Ok(r) => r.body,
        Err(i3cm_core_client::Error::Refused { status: 404, .. }) => json!({}),
        Err(e) => die(&format!("GET /v1/version: {e}")),
    };
    if !job::kernel_has_fail(&v) {
        eprintln!("i3cm-drone: kernel too old: version {} has no POST /v1/objects/{{id}}/fail; --fail-with kernel needs kernel 0.13.0 or later", v["version"].as_str().unwrap_or("?"));
        std::process::exit(STOPPED);
    }
    let idempotent = job::kernel_fail_idempotent(&v);
    if !idempotent {
        eprintln!("i3cm-drone: the kernel's fail does not announce Idempotency-Key (feature {} missing): a report whose answer is lost is not sent again", job::IDEMPOTENT_FAIL_FEATURE);
    }
    cfg.fail_route = Some(Arc::new(job::FailRoute { base: url.to_string(), token: job::FailToken::File(a.token_file.clone()), idempotent }));
    v
}

/// `, failures to the kernel (ns:Type)` for the start line, when so.
fn kernel_note(cfg: &job::JobConfig) -> String {
    if cfg.fail_with == job::FailWith::Kernel {
        format!(", failures to the kernel ({})", cfg.fail_type)
    } else {
        String::new()
    }
}

/// Whether the drone takes a change of `failedIds` over while running: the
/// job frame on the kernel's failure path reads it at each job; the
/// operations executor keeps its own from the start, the `smtp` lanes keep
/// every setting, and elsewhere it is not used.
fn failed_ids_live(a: &Args) -> bool {
    let w = a.worker.strip_prefix("worker:").unwrap_or(&a.worker);
    a.mode == "job" && fail_with(a) == job::FailWith::Kernel && w != op::WORKER && w != "smtp"
}

/// The fail operation for the start line: `-` on the kernel's path, where
/// the job mode calls none (the cutter's restarts aside).
fn fail_op_shown(cfg: &job::JobConfig) -> String {
    if cfg.fail_with == job::FailWith::Kernel {
        "-".to_string()
    } else {
        cfg.fail_op.clone()
    }
}

/// The job mode's settings from the flags (and the drone's configuration).
fn job_config(a: &Args) -> job::JobConfig {
    let fail_with = fail_with(a);
    let kernel = fail_with == job::FailWith::Kernel;
    if kernel && (!a.attempts_attr.is_empty() || a.max_attempts > 0) {
        eprintln!("i3cm-drone: --attempts-attr and --max-attempts are ignored with --fail-with kernel: the kernel counts the attempts");
    }
    if kernel {
        eprintln!("i3cm-drone: failed attempts go to the kernel (POST /v1/objects/{{id}}/fail, type {})", a.fail_type);
    }
    job::JobConfig {
        fail_with,
        fail_type: a.fail_type.clone(),
        fail_route: None,
        failed_ids: if kernel { a.failed_ids.clone() } else { vec![] },
        filter: a.filter.clone(),
        events_filter: a.events_filter.clone(),
        attempts_attr: if kernel { String::new() } else { a.attempts_attr.clone() },
        max_attempts: if kernel { 0 } else { a.max_attempts },
        echo_sha256: a.echo_sha256,
        retry_ids: a.retry_ids.clone(),
        closed_ids: a.closed_ids.clone(),
        worker: String::new(),
        input_op: a.input_op.clone(),
        done_op: a.done_op.clone(),
        fail_op: if a.fail_op.is_empty() { a.done_op.clone() } else { a.fail_op.clone() },
        done_status: if a.done_status.is_empty() { "done".into() } else { a.done_status.clone() },
        ttl: a.lock_ttl,
        budget: std::time::Duration::from_secs(600),
        skip: Default::default(),
        work_on_frozen: a.work_on_frozen,
    }
}

/// The send contract of the `smtp` executor: `None` for the earlier one
/// (`sendJob` → the done op with a status), the order contract's
/// operations otherwise. The order contract needs the kernel's failure path.
fn send_ops(a: &Args, cfg: &job::JobConfig) -> Option<sendorder::Ops> {
    let c = if a.send_contract.is_empty() { sendorder::Contract::Mail } else { sendorder::Contract::parse(&a.send_contract).unwrap_or_else(|| die(&format!("sendContract {:?}: mail or order", a.send_contract))) };
    if c == sendorder::Contract::Mail {
        return None;
    }
    if cfg.fail_with != job::FailWith::Kernel {
        die("--send-contract order needs --fail-with kernel --fail-type ns:Type (failWith, failType): a failed attempt goes to the kernel, which counts");
    }
    let begin_op = if a.begin_op.is_empty() {
        let (m, _) = job::split_op(&cfg.input_op);
        if m.is_empty() {
            die("--send-contract order needs --begin-op ns:op (or an --input-op ns:op whose module has beginAttempt)");
        }
        format!("{m}:beginAttempt")
    } else {
        a.begin_op.clone()
    };
    Some(sendorder::Ops::new(begin_op))
}

/// The job mode with the operations executor: the module's step operation is
/// called in portions under the drone's lock until the step is done.
fn op_mode(url: &str, a: &Args) -> ! {
    let kernel = fail_with(a) == job::FailWith::Kernel;
    if a.filter.is_empty() || a.step_op.is_empty() || (a.fail_op.is_empty() && !kernel) {
        die("--worker op needs --filter, --step-op and --fail-op (or them in the drone's configuration; with --fail-with kernel the fail operation may be left out)");
    }
    let client = core_client(url, a);
    let mut cfg = job_config(a);
    let _ = kernel_route(url, a, &client, &mut cfg);
    if a.fail_op.is_empty() {
        cfg.fail_op = String::new();
    }
    cfg.worker = op::WORKER.into();
    cfg.done_op = a.step_op.clone();
    let work = a.out.join("work");
    std::fs::create_dir_all(&work).unwrap_or_else(|e| die(&format!("out: {e}")));
    cfg.skip = open_skip(&client, &work, &cfg.filter, &a.worker, a.work_on_frozen);
    let mut ex = op::Op::new(&a.step_op);
    ex.stop = Arc::new(AtomicBool::new(false));
    ex.failed_ids = a.failed_ids.clone();
    ex.until = Some(run_until());
    eprintln!("i3cm-drone: job mode, filter {}, events {}, operations: step {} / fail {}", cfg.filter, cfg.events_filter, ex.step_op, cfg.fail_op);
    let (done, failed, infra) = job::run(&client, &cfg, &ex, &work, run_until(), &ex.stop);
    eprintln!("i3cm-drone: job mode done: {done} done, {failed} failed, {infra} retries or infrastructure errors");
    std::process::exit(exit_code(ex.stop.load(Ordering::Relaxed)))
}

/// The job mode: runs until the deadline, then ends.
fn job_mode(a: &Args) -> ! {
    let url = a.core.as_deref().unwrap_or_else(|| die("--mode job needs --core"));
    if a.worker == op::WORKER || a.worker == format!("worker:{}", op::WORKER) {
        op_mode(url, a);
    }
    if a.filter.is_empty() || a.input_op.is_empty() || a.done_op.is_empty() {
        die("--mode job needs --filter, --input-op and --done-op (or them in the drone's configuration)");
    }
    let client = core_client(url, a);
    let mut cfg = job_config(a);
    let _ = kernel_route(url, a, &client, &mut cfg);
    let work = a.out.join("work");
    std::fs::create_dir_all(&work).unwrap_or_else(|e| die(&format!("out: {e}")));
    let deadline = run_until();
    let stop = AtomicBool::new(false);
    if a.worker != "smtp" && a.worker != "worker:smtp" {
        if !a.send_contract.is_empty() && a.send_contract != "mail" {
            eprintln!("i3cm-drone: WARNING: --send-contract {} is only for --worker smtp; ignored for {}", a.send_contract, a.worker);
        }
        cfg.skip = open_skip(&client, &work, &cfg.filter, &a.worker, a.work_on_frozen);
    }
    if a.worker == cut::WORKER || a.worker == format!("worker:{}", cut::WORKER) {
        let reader = cut::reader::built_in().unwrap_or_else(|| die("--worker mail-cut: this build carries no mail reader; the cutting drone cannot run"));
        let mut cutter = cut::Cutter::child(reader, a.max_mail_size.unwrap_or(cut::DEFAULT_MAX_MAIL));
        cutter.stop = Arc::new(AtomicBool::new(false));
        cut::mark_for_term(&work);
        cfg.worker = cut::WORKER.into();
        eprintln!("i3cm-drone: job mode, filter {}, mail-cut ({}, {}), originals up to {} MiB, ops {} / {} / {}{}", cfg.filter, cut::tool(), cutter.tool_version(), cutter.max_mail_size >> 20, cfg.input_op, cfg.done_op, cfg.fail_op, kernel_note(&cfg));
        if let Some(m) = cut::recover(&client, &cfg, &cutter, &work) {
            eprintln!("i3cm-drone: stopping before any work: {}", i3cm_tickets::redact(&m));
            std::process::exit(exit_code(true))
        }
        let (done, failed, infra) = job::run(&client, &cfg, &cutter, &work, deadline, &cutter.stop);
        eprintln!("i3cm-drone: job mode done: {done} done, {failed} failed, {infra} retries or infrastructure errors");
        std::process::exit(exit_code(cutter.stop.load(Ordering::Relaxed)))
    }
    if a.worker == cut::recheck::WORKER || a.worker == format!("worker:{}", cut::recheck::WORKER) {
        let reader = cut::reader::built_in().unwrap_or_else(|| die("--worker mail-recheck: this build carries no mail reader; the re-checking drone cannot run"));
        let mut rc = cut::recheck::Rechecker::child(reader, a.max_mail_size.unwrap_or(cut::DEFAULT_MAX_MAIL));
        rc.stop = Arc::new(AtomicBool::new(false));
        cut::clear_work(&work);
        cfg.worker = cut::recheck::WORKER.into();
        eprintln!("i3cm-drone: job mode, filter {}, mail-recheck ({}), originals up to {} MiB, ops {} / {} / {}{}", cfg.filter, rc.rev(), rc.max_mail_size >> 20, cfg.input_op, cfg.done_op, fail_op_shown(&cfg), kernel_note(&cfg));
        let (done, failed, infra) = job::run(&client, &cfg, &rc, &work, deadline, &rc.stop);
        eprintln!("i3cm-drone: job mode done: {done} done, {failed} failed, {infra} retries or infrastructure errors");
        std::process::exit(exit_code(rc.stop.load(Ordering::Relaxed)))
    }
    if a.worker == "tnef" || a.worker == "worker:tnef" {
        cfg.worker = "tnef".into();
        eprintln!("i3cm-drone: job mode, filter {}, tnef ({} {}), ops {} / {} / {}{}", cfg.filter, container::TOOL, container::TOOL_VERSION, cfg.input_op, cfg.done_op, fail_op_shown(&cfg), kernel_note(&cfg));
        let ex = container::Extractor::child(i3cm_unpack::Kind::Tnef);
        let (done, failed, infra) = job::run(&client, &cfg, &job::Tnef(ex), &work, deadline, &stop);
        eprintln!("i3cm-drone: job mode done: {done} done, {failed} failed, {infra} retries or infrastructure errors");
        std::process::exit(exit_code(stop.load(Ordering::Relaxed)))
    }
    if a.worker == "smtp" || a.worker == "worker:smtp" {
        if a.secrets.as_os_str().is_empty() {
            die("--worker smtp needs --secrets FILE (credentialRef → password, mode 0600)");
        }
        let sender = smtp::SmtpSender::new(&a.secrets, &a.out.join("journal"), a.smtp_plain_hosts.clone(), a.smtp_rate, a.smtp_rate_max, a.smtp_ca.as_deref()).unwrap_or_else(|e| die(&format!("smtp: {e}"))).with_connections(a.smtp_connections);
        cfg.worker = "smtp".into();
        let order = send_ops(a, &cfg);
        match &order {
            Some(o) => eprintln!("i3cm-drone: job mode, filter {}, smtp, order contract: ops {} / {} / {}, failures to the kernel ({})", cfg.filter, cfg.input_op, o.begin_op, cfg.done_op, cfg.fail_type),
            None => eprintln!("i3cm-drone: job mode, filter {}, smtp, ops {} / {} / {}", cfg.filter, cfg.input_op, cfg.done_op, cfg.fail_op),
        }
        let (done, failed, infra) = job::run_lanes(&client, &cfg, &sender, &work, deadline, &stop, a.smtp_held, order.as_ref());
        eprintln!("i3cm-drone: job mode done: {done} sent, {failed} failed, {infra} retries or infrastructure errors");
        std::process::exit(exit_code(stop.load(Ordering::Relaxed)))
    }
    let wk = make_wasm(a).unwrap_or_else(|| die("--mode job runs a worker component (--worker worker:NAME or wasm:PKG) or smtp"));
    let runners: Vec<runner::Runner> = a.runners.iter().filter(|(h, _)| h != "none:0").map(|(h, r)| runner::Runner::new(h, r)).collect();
    if wk.needs_tools() && runners.is_empty() {
        die("this worker runs tools: at least one --runner is required");
    }
    let groups = wk.tools().iter().map(|t| (t.clone(), runners.clone())).collect();
    let tmp = std::env::temp_dir();
    let tools = Arc::new(tools::RunnerTools::new(groups, "/work", &tmp));
    cfg.worker = worker::Worker::name(&wk).to_string();
    eprintln!("i3cm-drone: job mode, filter {}, worker {}, ops {} / {} / {}{}", cfg.filter, wk.name_version(), cfg.input_op, cfg.done_op, fail_op_shown(&cfg), kernel_note(&cfg));
    let (done, failed, infra) = job::run(&client, &cfg, &job::Wasm(&wk, tools.clone()), &work, deadline, &stop);
    tools.cleanup();
    eprintln!("i3cm-drone: job mode done: {done} done, {failed} failed, {infra} infrastructure errors");
    std::process::exit(exit_code(stop.load(Ordering::Relaxed)))
}

/// The operator's limits per package from the flags (and the settings).
fn package_limits(a: &Args) -> unpack_part::PackageLimits {
    let mut l = unpack_part::PackageLimits::default();
    if let Some(g) = a.unpack_disk_gib {
        l.disk = g << 30;
    }
    if let Some(n) = a.unpack_files {
        l.files = n;
    }
    if let Some(m) = a.unpack_memory_mib {
        l.memory = m << 20;
    }
    if let Some(m) = a.unpack_cpu_minutes {
        l.cpu = Duration::from_secs(m * 60);
    }
    if let Some(g) = a.unpack_max_entry_gib {
        l.max_entry = g << 30;
    }
    if let Some(m) = a.unpack_group_mib {
        l.group_bytes = m << 20;
    }
    l
}

/// Whether the unpacker works in transactions, after `--unpack-transaction`
/// (`off` by default): `on` needs the kernel's feature `module-transactions`
/// (else the drone ends with exit code 3), `auto` takes it when the kernel
/// lists it and `GET /v1/modules` names dms 0.7.0-alpha.9 or later.
fn unpack_tx_config(a: &Args, dms: &dms_version::Reading, version: &serde_json::Value, work: &std::path::Path, route: Option<Arc<job::FailRoute>>) -> Option<unpack_tx::TxConfig> {
    let mode = unpack_tx::Mode::parse(&a.unpack_transaction).unwrap_or_default();
    let has = unpack_tx::kernel_has(version);
    let on = match mode {
        unpack_tx::Mode::Off => false,
        unpack_tx::Mode::On if !has => {
            eprintln!("i3cm-drone: kernel too old: version {} does not list the feature {}; --unpack-transaction on needs kernel 0.13.0-alpha.2 or later", version["version"].as_str().unwrap_or("?"), unpack_tx::FEATURE);
            std::process::exit(STOPPED);
        }
        unpack_tx::Mode::On => true,
        unpack_tx::Mode::Auto if !has => {
            eprintln!("i3cm-drone: --unpack-transaction auto: the kernel does not list {}; no transactions", unpack_tx::FEATURE);
            false
        }
        unpack_tx::Mode::Auto => match unpack_tx::dms_fits(dms) {
            Ok(v) => {
                eprintln!("i3cm-drone: --unpack-transaction auto: the kernel lists {}, dms {v}; transactions", unpack_tx::FEATURE);
                true
            }
            Err(why) => {
                eprintln!("i3cm-drone: --unpack-transaction auto: {}; no transactions", i3cm_tickets::redact(&why));
                false
            }
        },
    };
    on.then(|| {
        let mut t = unpack_tx::TxConfig::new(work);
        if let Some(m) = a.unpack_tx_minutes {
            t.ttl = (m * 60) as u32;
        }
        t.route = route;
        t
    })
}

/// Reads at start of the version of dms: in all, and the first pause
/// (twice as long each time) while it is not answered.
const DMS_READS: u32 = 4;
const DMS_READ_PAUSE: Duration = Duration::from_secs(5);

/// The line for the start log on transactions: their deadline and the
/// files one takes at most.
fn tx_line(tx: Option<&unpack_tx::TxConfig>) -> String {
    match tx {
        Some(t) => format!("each archive in one transaction (deadline {} s, at most {} files per transaction; more go without one)", t.ttl, t.max_parts),
        None => "no transactions".to_string(),
    }
}

/// The line for the start log on the limit of files per archive.
fn parts_line(a: &Args, dms: &dms_version::Reading) -> String {
    let not_read = matches!(dms, dms_version::Reading::Unanswered(_));
    match (a.unpack_max_parts, unpack_max_parts(a, dms.version())) {
        (Some(n), _) if n as usize > dms_version::NEW_DMS_MAX_PARTS && dms.version().is_some_and(|v| dms_version::at_least(v, dms_version::MANY_PARTS_DMS)) => {
            format!("at most {n} files per archive (set; WARNING: above dms's limit of {}; a timeout of the last finish is then final)", dms_version::NEW_DMS_MAX_PARTS)
        }
        (Some(n), _) if n as usize > dms_version::CONTRACT_MAX_PARTS && dms.version().is_some_and(|v| dms_version::at_least(v, dms_version::MANY_PARTS_DMS)) => {
            let fin = if dms.version().is_some_and(|v| dms_version::at_least(v, dms_version::SMALL_CONTRACT_DMS)) { "; a timeout of the last finish is then final" } else { "" };
            format!("at most {n} files per archive (set; WARNING: beyond dms's contract of {} files per archive, works only on small tenants{fin})", dms_version::CONTRACT_MAX_PARTS)
        }
        (Some(n), _) => format!("at most {n} files per archive (set)"),
        (None, Some(n)) if not_read => format!("at most {n} files per archive until the version of dms is read (an archive over it rests, no failure)"),
        (None, Some(n)) if n == dms_version::OLD_DMS_MAX_PARTS => format!("at most {n} files per archive (dms before {}; read again every 10 minutes)", dms_version::MANY_PARTS_DMS),
        (None, Some(n)) => format!("at most {n} files per archive (dms's contract; read again every 10 minutes)"),
        (None, None) => "no limit of files per archive (dms read again every 10 minutes)".into(),
    }
}

/// The files per archive the unpacker takes at most: `--unpack-max-parts`
/// (setting `unpackMaxParts`), else 1000 with dms older than
/// 0.7.0-alpha.11 or not known (its `finishUnpack` runs into the kernel's
/// `module.timeout` with more, D-27), else dms's contract of 10,000.
fn unpack_max_parts(a: &Args, dms: Option<&str>) -> Option<usize> {
    match a.unpack_max_parts {
        Some(n) => Some(n as usize),
        None => dms_version::default_max_parts(dms),
    }
}

/// The unpack mode on the archive itself (dms 0.7.0 and later): failures
/// to the kernel, the operator's limits per package.
fn unpack_part_mode(url: &str, a: &Args) -> ! {
    let client = core_client(url, a);
    let mut cfg = unpack_part::PartConfig::new(&a.filter);
    cfg.events_filter = a.events_filter.clone();
    cfg.ttl = a.lock_ttl;
    cfg.batch = a.batch;
    cfg.limits = package_limits(a);
    cfg.extractor = cfg.limits.extractor();
    if !a.parts_op.is_empty() {
        cfg.parts_op = a.parts_op.clone();
    }
    if !a.done_op.is_empty() {
        cfg.done_op = a.done_op.clone();
    }
    if !a.fail_type.is_empty() && a.fail_type != unpack_part::PENDING {
        eprintln!("i3cm-drone: --fail-type {} for the unpacker (the contract names {})", a.fail_type, unpack_part::PENDING);
        cfg.fail.fail_type = a.fail_type.clone();
    }
    if !a.fail_with.is_empty() && a.fail_with != "kernel" {
        die("--unpack-contract part reports failures to the kernel: --fail-with module is not for it");
    }
    // The kernel must take `fail` (0.13.0 or later), else exit code 3.
    let version = kernel_route(url, a, &client, &mut cfg.fail);
    let work = a.out.join("work");
    std::fs::create_dir_all(&work).unwrap_or_else(|e| die(&format!("out: {e}")));
    // the version of dms, read once at start: transactions (auto) and the
    // default limit of parts take it; the limit reads it again in the run
    let dms = dms_version::read_at_start(&client, DMS_READS, DMS_READ_PAUSE);
    cfg.tx = unpack_tx_config(a, &dms, &version, &work, cfg.fail.fail_route.clone());
    if let Some(note) = frozen_switch_note(&a.mode, &a.unpack_contract, a.work_on_frozen) {
        eprintln!("{note}");
    }
    let dms_line = dms.line();
    cfg.max_parts = a.unpack_max_parts.map(|n| n as usize);
    // watched also with a limit set: the last finish's rule follows dms
    cfg.dms = Some(Arc::new(dms_version::Watch::new(dms.clone())));
    cfg.set_skip(open_skip(&client, &work, &cfg.filter, "unpack-part", false));
    let stop = AtomicBool::new(false);
    let tx_line = tx_line(cfg.tx.as_ref());
    let parts_line = parts_line(a, &dms);
    eprintln!("i3cm-drone: unpack mode (contract part), filter {}, ops {} / {}, failures to the kernel (type {}), {} {}; {tx_line}; {dms_line}, {parts_line}; limits: {}", cfg.filter, cfg.parts_op, cfg.done_op, cfg.fail.fail_type, container::TOOL, container::TOOL_VERSION, cfg.limits.line());
    let (done, failed, infra) = unpack_part::run(&client, &cfg, &work, run_until(), &stop);
    eprintln!("i3cm-drone: unpack mode done: {done} done, {failed} failed, {infra} infrastructure errors");
    std::process::exit(exit_code(stop.load(Ordering::Relaxed)))
}

/// The e-invoice mode (dms 0.7.0-alpha.15 and later): reads the
/// e-invoices of documents that carry `dms:EInvoicePending`.
fn einvoice_mode(a: &Args) -> ! {
    let url = a.core.as_deref().unwrap_or_else(|| die("--mode einvoice needs --core"));
    let client = core_client(url, a);
    let mut cfg = einvoice::EConfig::new(&a.filter);
    cfg.events_filter = a.events_filter.clone();
    cfg.ttl = a.lock_ttl;
    let ty = a.einvoice_data_type.trim();
    if !ty.is_empty() {
        if !ty.split_once(':').is_some_and(|(m, t)| !m.is_empty() && !t.is_empty()) {
            die(&format!("--einvoice-data-type {ty:?} (einvoiceDataType): ns:Type"));
        }
        cfg.data_type = Some(ty.to_string());
    }
    if !a.fail_with.is_empty() && a.fail_with != "kernel" {
        die("--mode einvoice reports failures to the kernel: --fail-with module is not for it");
    }
    // the kernel must take `fail` (0.13.0 or later), else exit code 3
    kernel_route(url, a, &client, &mut cfg.fail);
    let dms = dms_version::read_at_start(&client, DMS_READS, DMS_READ_PAUSE);
    if let Err(line) = einvoice::dms_fits(&dms) {
        eprintln!("i3cm-drone: einvoice mode not started: {line}");
        std::process::exit(STOPPED);
    }
    let dms_line = match &dms {
        dms_version::Reading::Version(_) => dms.line(),
        _ => format!("{}; no work is taken until it is read", dms.line()),
    };
    cfg.dms = Some(Arc::new(dms_version::Watch::new(dms)));
    let work = a.out.join("work");
    cfg.set_skip(open_skip(&client, &work, &cfg.filter, "einvoice", false));
    let data = match &cfg.data_type {
        Some(t) => format!("invoice data written as {t}"),
        None => "no invoice data written (einvoiceDataType not set; note einvoice.data_not_stored)".into(),
    };
    let b = cfg.bounds;
    eprintln!(
        "i3cm-drone: einvoice mode, filter {}, op {}, failures to the kernel (type {}), {} {}; needs dms {} or later ({dms_line}); {data}; bounds: content {} MiB, XML {} MiB, inflated {} MiB, {} s per reading",
        cfg.filter,
        einvoice::FINISH,
        cfg.fail.fail_type,
        einvoice::TOOL,
        einvoice::TOOL_VERSION,
        einvoice::MIN_DMS,
        b.content >> 20,
        b.xml >> 20,
        b.inflate >> 20,
        b.time.as_secs()
    );
    let stop = AtomicBool::new(false);
    let (done, failed, infra) = einvoice::run(&client, &cfg, run_until(), &stop);
    eprintln!("i3cm-drone: einvoice mode done: {done} done, {failed} failed, {infra} infrastructure errors");
    std::process::exit(exit_code(stop.load(Ordering::Relaxed)))
}

/// The unpack mode: archives become parts; runs until the deadline.
fn unpack_mode(a: &Args) -> ! {
    let url = a.core.as_deref().unwrap_or_else(|| die("--mode unpack needs --core"));
    if !is_record(&a.unpack_contract) {
        unpack_part_mode(url, a);
    }
    if a.unpack_disk_gib.is_some() || a.unpack_files.is_some() || a.unpack_memory_mib.is_some() || a.unpack_cpu_minutes.is_some() || a.unpack_max_entry_gib.is_some() || a.unpack_group_mib.is_some() {
        eprintln!("i3cm-drone: the limits per package (--unpack-disk-gib, --unpack-files, --unpack-memory-mib, --unpack-cpu-minutes, --unpack-max-entry-gib, --unpack-group-mib) apply to --unpack-contract part only; the record contract keeps its fixed limits");
    }
    let client = core_client(url, a);
    let mut cfg = unpack::UnpackConfig::new(&a.filter);
    cfg.events_filter = a.events_filter.clone();
    cfg.ttl = a.lock_ttl;
    cfg.batch = a.batch;
    if !a.parts_op.is_empty() {
        cfg.parts_op = a.parts_op.clone();
    }
    if !a.done_op.is_empty() {
        cfg.done_op = a.done_op.clone();
    }
    let work = a.out.join("work");
    std::fs::create_dir_all(&work).unwrap_or_else(|e| die(&format!("out: {e}")));
    if let Some(note) = frozen_switch_note(&a.mode, &a.unpack_contract, a.work_on_frozen) {
        eprintln!("{note}");
    }
    cfg.skip = open_skip_records(&client, &work, &cfg.filter, "unpack");
    let stop = AtomicBool::new(false);
    eprintln!("i3cm-drone: unpack mode, filter {}, ops {} / {}, {} {}", cfg.filter, cfg.parts_op, cfg.done_op, container::TOOL, container::TOOL_VERSION);
    let (done, failed, infra) = unpack::run(&client, &cfg, &work, run_until(), &stop);
    eprintln!("i3cm-drone: unpack mode done: {done} done, {failed} failed, {infra} infrastructure errors");
    std::process::exit(exit_code(stop.load(Ordering::Relaxed)))
}

fn make_worker(a: &Args) -> Arc<dyn Worker> {
    let th = i3cm_text::Thresholds::default();
    if let Some(w) = make_wasm(a) {
        return Arc::new(w);
    }
    match a.worker.as_str() {
        "ocrmypdf" => Arc::new(worker::OcrMyPdf { langs: a.langs.clone(), jobs: a.jobs, th, work: a.out.join("work") }),
        "docling" => Arc::new(worker::Docling {
            ocr_lang: a.docling_lang.clone(),
            threads: a.jobs,
            th,
            extra: a.docling_args.clone(),
            to_png: worker::DOCLING_IMAGE_TO_PNG.iter().map(|s| s.to_string()).collect(),
            work: a.out.join("work"),
        }),
        "text" => Arc::new(worker::Text { th }),
        "textlayer" => Arc::new(worker::TextLayer { th }),
        "convert" => Arc::new(worker::Convert { soffice: a.soffice.clone(), th }),
        w => die(&format!("unknown worker {w}")),
    }
}

extern "C" fn on_term(sig: libc::c_int) {
    // Only reached if a thread runs with the stop signals unblocked (they
    // are blocked in every thread and taken by the stop thread): the old
    // way, the mark goes and the process ends at once.
    cut::unmark_on_term();
    // SAFETY: async-signal-safe exit.
    unsafe { libc::_exit(128 + sig) }
}

/// SIGTERM and SIGINT.
fn stop_signals() -> libc::sigset_t {
    // SAFETY: sigemptyset and sigaddset on a local set.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGINT);
        set
    }
}

/// Takes SIGTERM and SIGINT in a thread of their own: called before any
/// other thread starts, so every later thread inherits the blocked mask
/// (children started with `Command` get it reset). On the first signal the
/// cut's mark goes (a stop is no crash, so the next start does not report
/// the mail `retry`, `cut.crashed`; stored groups stay), the locks held are
/// released (a lock that runs out counts as a failed attempt on the kernel),
/// and the process ends with 128 + signal: after the releases, at the
/// latest after [`held::STOP_GRACE`], or at once on a second signal. The
/// drone is still built to be killed at any point (ADR 0010); the releases
/// only spare the kernel's count. As PID 1 in a container a blocked signal
/// is still delivered (only an unblocked one with the default action is
/// dropped there).
fn take_stop_signals() {
    let set = stop_signals();
    // SAFETY: blocking signals of the calling (still the only) thread, and a
    // plain handler as a fallback.
    unsafe {
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        libc::signal(libc::SIGTERM, on_term as *const () as libc::sighandler_t);
        libc::signal(libc::SIGINT, on_term as *const () as libc::sighandler_t);
    }
    let spawned = thread::Builder::new().name("stop".into()).spawn(move || {
        let mut sig: libc::c_int = 0;
        // SAFETY: sigwait on a valid set and a local int. It fails only on
        // an invalid set; then this thread takes the signals unblocked and
        // the handler ends the process at once.
        if unsafe { libc::sigwait(&set, &mut sig) } != 0 {
            // SAFETY: unblocking signals of this thread only.
            unsafe { libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut()) };
            loop {
                thread::park();
            }
        }
        // First: nothing new begins (no lock, no report, no effect), so
        // what the signal broke (children killed by a group signal) is
        // never reported, and no cut mark is written after the removal.
        held::global().begin_stop();
        cut::unmark_on_term();
        let deadline = Instant::now() + held::STOP_GRACE;
        let _ = thread::Builder::new().name("stop-release".into()).spawn(move || {
            let r = held::global().stop(deadline);
            eprintln!("i3cm-drone: stopped by signal {sig}; locks released {}, already gone {}, unanswered {}, left to expire {} (sends begun), transactions rolled back {}, found committed or ending {}", r.released, r.refused, r.unanswered, r.left_to_expire, r.rolled_back, r.tx_not_rolled_back);
            // SAFETY: ends the process without running destructors, as before.
            unsafe { libc::_exit(128 + sig) }
        });
        let left = deadline.saturating_duration_since(Instant::now());
        let ts = libc::timespec { tv_sec: left.as_secs() as _, tv_nsec: left.subsec_nanos() as _ };
        // SAFETY: a valid set and timeout; a second signal or the deadline.
        unsafe {
            libc::sigtimedwait(&set, std::ptr::null_mut(), &ts);
            libc::_exit(128 + sig)
        }
    });
    if spawned.is_err() {
        // No stop thread: the signals reach the handler, which ends at once.
        // SAFETY: unblocking what was blocked above.
        unsafe {
            libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut());
        }
    }
}

fn main() {
    let raw: Vec<String> = std::env::args().collect();
    if raw.get(1).map(String::as_str) == Some("--version") {
        // as the first argument: the version only, no request
        println!("i3cm-drone {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    if raw.get(1).map(String::as_str) == Some(container::EXTRACT_ARG) {
        // The child holds no lock: the default action, whatever mask it got.
        // SAFETY: unblocking signals of the only thread.
        unsafe {
            libc::pthread_sigmask(libc::SIG_UNBLOCK, &stop_signals(), std::ptr::null_mut());
        }
        container::child_main(&raw[2..]);
    }
    take_stop_signals();
    let mut a = parse_args();
    if a.mode == "unpack" {
        if a.worker.is_empty() {
            a.worker = "unpack".into();
        }
        if a.filter.is_empty() {
            a.filter = unpack_filter(&a.unpack_contract).into();
        }
    }
    if a.mode == "einvoice" {
        if a.worker.is_empty() {
            a.worker = "einvoice".into();
        }
        if a.filter.is_empty() {
            a.filter = einvoice::FILTER.into();
        }
    }
    if !a.mode.is_empty() && a.filters.len() > 1 {
        eprintln!("i3cm-drone: {} filters given; this mode works on the first, {}", a.filters.len(), a.filter);
    }
    let _ = RUN_UNTIL.set(Instant::now() + Duration::from_secs_f64((a.max_minutes * 60.0).min(1e9)));
    if let Some(url) = &a.core {
        let client = core_client(url, &a);
        // Settings a flag gave stay as they are when the entry changes.
        let flagged: Vec<&str> = [("retryIds", !a.retry_ids.is_empty()), ("closedIds", !a.closed_ids.is_empty()), ("failedIds", !a.failed_ids.is_empty())].into_iter().filter(|(_, f)| *f).map(|(k, _)| k).collect();
        // The entry also gives the account's profiles for the skip list's
        // fingerprint; read once more when the flags needed nothing from it.
        let applied = apply_config(&mut a, &client);
        // Settings change while running only for a drone that took them
        // from its entry at start; one started from flags alone keeps them.
        let flagged = if applied.is_some() { flagged } else { vec!["retryIds", "closedIds", "failedIds"] };
        let me = applied.or_else(|| client.drone_me().ok());
        // Read again while running: a pause, and settings that may change.
        if a.objects.is_empty() {
            dconfig::set(dconfig::Watch::new(client.clone(), me.as_ref(), a.config_minutes.unwrap_or(dconfig::DEFAULT_MINUTES), &flagged).failed_ids_live(failed_ids_live(&a)));
        }
        let _ = DRONE_ME.set(me);
    } else if a.worker.is_empty() {
        a.worker = "ocrmypdf".into();
    }
    if a.mode == "job" {
        job_mode(&a);
    }
    if a.mode == "unpack" {
        unpack_mode(&a);
    }
    if a.mode == "einvoice" {
        einvoice_mode(&a);
    }
    let wk = make_worker(&a);
    check_runners(&mut a, wk.needs_runner());
    if a.core.is_some() {
        // In the core mode the frame hands the object's content to the worker
        // and records the result as a rung of dms's ladder: both must fit, or
        // the documents of the filter get results that take them out of it.
        if core::known_stage(wk.name()).is_none() {
            die(&format!("worker {} stands for no rung of the ladder (docling, ocrmypdf, convert, text, textlayer); not usable against the core", wk.name()));
        }
        if wk.input_name() != "content" {
            die(&format!("worker {} reads the input {}, but the core mode passes the content", wk.name(), wk.input_name()));
        }
        if a.filters.is_empty() {
            a.filters = vec![a.filter.clone()];
        }
        if let Err(e) = core::check_filters(&a.filters) {
            die(&e);
        }
        if a.work_on_frozen {
            eprintln!("i3cm-drone: --work-on-frozen has no effect in this mode: dms takes images at frozen documents as at any other");
        }
    }
    let started = Instant::now();
    let deadline = run_until();
    let stop = Arc::new(AtomicBool::new(false));
    let mut events_line = String::new();
    let (src, sink): (Arc<dyn Source>, Arc<dyn Sink>) = match &a.core {
        None => {
            let sink: Arc<dyn Sink> = Arc::new(DirSink::open(&a.out).unwrap_or_else(|e| die(&format!("out: {e}"))));
            let src: Arc<dyn Source> = Arc::new(FileQueue::load(&a.queue, sink.as_ref()).unwrap_or_else(|e| die(&format!("queue: {e}"))));
            (src, sink)
        }
        Some(url) => {
            std::fs::create_dir_all(&a.out).unwrap_or_else(|e| die(&format!("out: {e}")));
            let client = Arc::new(core_client(url, &a));
            let cs = core::CoreSource::new(client.clone(), &a.filters, wk.name(), a.lock_ttl, a.runners.len() as u32, a.out.join("work"), deadline, stop.clone())
                .unwrap_or_else(|e| die(&format!("work dir: {e}")));
            if !a.objects.is_empty() {
                cs.only_objects(a.objects.clone());
            }
            // dms 0.7.0-alpha.20 and later: the drone follows its event lists
            let dms = dms_version::read_at_start(&client, DMS_READS, DMS_READ_PAUSE);
            events_line = format!("{}; {}", dms.line(), core::events_line(&a.filters, &a.events_filter, &dms));
            cs.use_dms(Arc::new(dms_version::Watch::new(dms)));
            cs.use_events_filter(&a.events_filter);
            cs.use_skips(open_skips(&client, &a.out.join("work"), &a.filters, wk.name()));
            let sink: Arc<dyn Sink> = Arc::new(core::CoreSink::new(client, cs.held(), a.metrics, stop.clone()).with_ladder(cs.ladder()).with_work(a.out.join("work")));
            (cs as Arc<dyn Source>, sink)
        }
    };
    let stats = Arc::new(Mutex::new(Stats { started: now_utc(), ..Default::default() }));
    let stats_path = a.out.join("stats.json");
    match &a.core {
        None => eprintln!("i3cm-drone: {} items queued, worker {}, {} runner(s)", src.remaining(), wk.name(), a.runners.len()),
        Some(_) => eprintln!("i3cm-drone: filters {}, worker {}, {} runner(s); {events_line}", a.filters.join(", "), wk.name(), a.runners.len()),
    }

    // Against the core only: there a poor result goes on to the next rung.
    let factor = if a.core.is_some() && relative::HAS_NEXT_RUNG.contains(&wk.name()) { a.relative_floor } else { 0.0 };
    let floor = Arc::new(relative::RelativeFloor::new(factor, a.median_wpp));
    let mut handles = vec![];
    for (n, (http, raw)) in a.runners.iter().enumerate() {
        let (src, sink, wk, stop, stats, stats_path, floor) = (src.clone(), sink.clone(), wk.clone(), stop.clone(), stats.clone(), stats_path.clone(), floor.clone());
        let rn = Runner::new(http, raw);
        let label = format!("runner-{}", n + 1);
        handles.push(thread::spawn(move || {
            let mut version = String::new();
            let mut seq = 0u64;
            let mut infra_tries: std::collections::HashMap<String, u32> = Default::default();
            while !stop.load(Ordering::Relaxed) && Instant::now() < deadline {
                if version.is_empty() {
                    match wk.tool_version(&rn) {
                        Ok(v) => version = v,
                        Err(e) => {
                            eprintln!("{label}: not reachable ({e}), retry in 30 s");
                            mark_down(&stats, &label, true);
                            thread::sleep(Duration::from_secs(30));
                            continue;
                        }
                    }
                    mark_down(&stats, &label, false);
                    eprintln!("{label}: {} {version}", wk.name());
                }
                let Some(item) = src.next() else { break };
                seq += 1;
                let job = format!("/work/job-{}-{seq}", n + 1);
                let t0 = Instant::now();
                let ts = now_utc();
                let bytes = std::fs::metadata(&item.path).map(|m| m.len()).unwrap_or(0);
                match wk.render(&rn, &item.path, &job, &version) {
                    Ok(mut r) => {
                        floor.apply(&mut r);
                        let rec = Record {
                            key: item.key.clone(),
                            path: item.path.to_string_lossy().into(),
                            tags: item.tags.clone(),
                            worker: wk.name().into(),
                            runner: label.clone(),
                            started: ts,
                            duration_ms: t0.elapsed().as_millis() as u64,
                            bytes,
                            outcome: r.outcome,
                            rendition: r.clone(),
                        };
                        if let Err(e) = sink.write(&rec, &r) {
                            eprintln!("{label}: sink: {e}; stopping");
                            stop.store(true, Ordering::Relaxed);
                        }
                        let pages = r.verdict.as_ref().map(|v| v.pages).unwrap_or(0);
                        eprintln!(
                            "{label}: {:?} {} p={} {:.1}s {}",
                            r.outcome,
                            item.key,
                            pages,
                            t0.elapsed().as_secs_f64(),
                            if r.note.is_empty() { String::new() } else { r.note.chars().take(160).collect() }
                        );
                        count(&stats, &r, pages, bytes, src.remaining(), started, &stats_path);
                    }
                    Err(e) => {
                        let tries = infra_tries.entry(item.key.clone()).or_insert(0);
                        *tries += 1;
                        eprintln!("{label}: infra error on {} (try {}): {e}", item.key, tries);
                        {
                            let mut s = stats.lock().unwrap();
                            s.infra_errors += 1;
                        }
                        if *tries >= INFRA_RETRIES {
                            stats.lock().unwrap().infra_given_up += 1;
                            eprintln!("{label}: giving up on {} for this run (not recorded as an attempt)", item.key);
                            src.give_up(item);
                        } else {
                            src.requeue(item);
                        }
                        version.clear(); // re-check the runner before the next item
                        let _ = rn.remove(&job);
                        thread::sleep(Duration::from_secs(5));
                    }
                }
            }
        }));
    }
    for h in handles {
        let _ = h.join();
    }
    // A stop leaves no lock held (core mode).
    src.finish();
    let s = stats.lock().unwrap();
    write_stats(&s, &stats_path);
    eprintln!("i3cm-drone: done: {}", serde_json::to_string(&*s).unwrap());
    // A stop (refusal for every object, rights refused on many, a sink that
    // cannot write) is not a normal end; nor is a filter of listed objects.
    // A stage dms refuses is a setup error, like an invalid flag.
    if core::BAD_SETUP.load(Ordering::Relaxed) {
        std::process::exit(2);
    }
    let code = exit_code(stop.load(Ordering::Relaxed));
    if code != 0 {
        std::process::exit(code);
    }
}

fn mark_down(stats: &Mutex<Stats>, label: &str, down: bool) {
    let mut s = stats.lock().unwrap();
    s.runners_down.retain(|l| l != label);
    if down {
        s.runners_down.push(label.into());
    }
}

fn count(stats: &Mutex<Stats>, r: &worker::Rendition, pages: u32, bytes: u64, remaining: usize, started: Instant, path: &std::path::Path) {
    let mut s = stats.lock().unwrap();
    s.processed += 1;
    match r.outcome {
        RenditionOutcome::Ok => s.ok += 1,
        RenditionOutcome::Poor => s.poor += 1,
        RenditionOutcome::Empty => s.empty += 1,
        RenditionOutcome::Skipped => s.skipped += 1,
        RenditionOutcome::Failed => s.failed += 1,
    }
    s.pages += pages as u64;
    s.bytes += bytes;
    s.tool_ms += r.tool_ms;
    s.remaining = remaining;
    s.elapsed_s = started.elapsed().as_secs();
    let h = (started.elapsed().as_secs_f64() / 3600.0).max(1e-9);
    s.docs_per_hour = (s.processed as f64 / h).round();
    s.pages_per_hour = (s.pages as f64 / h).round();
    s.updated = now_utc();
    write_stats(&s, path);
}

fn write_stats(s: &Stats, path: &std::path::Path) {
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, serde_json::to_vec_pretty(&json!(s)).unwrap()).is_ok() {
        let _ = std::fs::rename(tmp, path);
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use i3cm_core_client::Error;

    #[test]
    fn trusted_keys_come_from_a_file_nobody_else_may_write() {
        use std::os::unix::fs::PermissionsExt;
        let p = std::env::temp_dir().join(format!("i3cm-trusted-{}", std::process::id()));
        // A valid ed25519 public key (the base point).
        let k = "5866666666666666666666666666666666666666666666666666666666666666".to_string();
        std::fs::write(&p, format!("# keys\n{k}\n\n{k} # again\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(read_trusted_file(&p).unwrap(), vec![k.clone(), k.clone()]);
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o666)).unwrap();
        assert!(read_trusted_file(&p).is_err());
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&p, "not-a-key\n").unwrap();
        assert!(read_trusted_file(&p).is_err());
        // wrong length; the error names the line, not its content
        std::fs::write(&p, "# c\nabcd\n").unwrap();
        let e = read_trusted_file(&p).unwrap_err();
        assert!(e.contains("line 2") && !e.contains("abcd"), "{e}");
        // group may write: refused
        std::fs::write(&p, format!("{k}\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o660)).unwrap();
        assert!(read_trusted_file(&p).is_err());
        // a symlink is judged by its target
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o644)).unwrap();
        let l = p.with_extension("link");
        let _ = std::fs::remove_file(&l);
        std::os::unix::fs::symlink(&p, &l).unwrap();
        assert_eq!(read_trusted_file(&l).unwrap(), vec![k.clone()]);
        std::fs::remove_file(&l).unwrap();
        std::fs::remove_file(&p).unwrap();
        // a directory is refused
        assert!(read_trusted_file(&std::env::temp_dir()).is_err());
    }

    #[test]
    fn settings_come_from_config_settings_first() {
        let me = json!({"name": "d1", "config": {"filters": ["mail:sendJobs"], "worker": "smtp",
            "settings": {"mode": "job", "inputOp": "mail:sendInput", "doneOp": "mail:sent", "failOp": "mail:sendFailed",
                         "doneStatus": "sent", "eventsFilter": "mail:sendEvents", "attemptsAttr": "attempts",
                         "maxAttempts": 5, "echoSha256": true, "retryIds": ["smtp.busy"]},
            "doneOp": "top:ignored", "maxAttempts": 9}});
        let mut a = defaults();
        apply_drone_config(&mut a, &me);
        assert_eq!((a.mode.as_str(), a.input_op.as_str(), a.done_op.as_str(), a.fail_op.as_str()), ("job", "mail:sendInput", "mail:sent", "mail:sendFailed"));
        assert_eq!((a.done_status.as_str(), a.events_filter.as_str(), a.attempts_attr.as_str()), ("sent", "mail:sendEvents", "attempts"));
        assert_eq!((a.max_attempts, a.echo_sha256, a.retry_ids.clone()), (5, true, vec!["smtp.busy".to_string()]));
        assert_eq!((a.filter.as_str(), a.worker.as_str()), ("@mail:sendJobs", "worker:smtp"));
    }

    #[test]
    fn settings_fall_back_to_the_top_of_config_and_flags_win() {
        let me = json!({"config": {"filters": ["x:y"], "worker": "w", "mode": "job", "doneOp": "x:done", "maxAttempts": 3,
            "settings": {"inputOp": "x:input"}}});
        let mut a = defaults();
        a.fail_op = "x:flagFail".into();
        apply_drone_config(&mut a, &me);
        assert_eq!((a.mode.as_str(), a.input_op.as_str(), a.done_op.as_str(), a.fail_op.as_str(), a.max_attempts), ("job", "x:input", "x:done", "x:flagFail", 3));
        // settings as a text, as stored in the account
        let me = json!({"config": {"filters": ["x:y"], "worker": "w", "settings": "{\"mode\":\"unpack\"}"}});
        let mut a = defaults();
        apply_drone_config(&mut a, &me);
        assert_eq!(a.mode, "unpack");
        // no settings at all
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"config": {"filters": ["x:y"], "worker": "text"}}));
        assert_eq!((a.mode.as_str(), a.worker.as_str()), ("", "text"));
    }

    #[test]
    fn the_unpack_contract_and_the_limits_per_package_come_from_flags_or_settings() {
        // from the settings: the contract decides the default filter
        let me = json!({"config": {"settings": {"mode": "unpack", "unpackContract": "part", "unpackDiskGiB": 20, "unpackFiles": 500, "unpackMemoryMiB": 1024, "unpackCpuMinutes": 5, "unpackMaxEntryGiB": 4, "unpackGroupMiB": 512}}});
        let mut a = defaults();
        apply_drone_config(&mut a, &me);
        assert_eq!((a.mode.as_str(), a.unpack_contract.as_str(), a.filter.as_str(), a.worker.as_str()), ("unpack", "part", "@dms:unpack", "unpack"));
        let l = package_limits(&a);
        assert_eq!((l.disk, l.files, l.memory, l.cpu, l.max_entry, l.group_bytes), (20 << 30, 500, 1 << 30, Duration::from_secs(300), 4 << 30, 512 << 20));
        // files per archive: by the version of dms, unless set
        assert_eq!(unpack_max_parts(&a, Some("0.7.0-alpha.10")), Some(1000));
        assert_eq!(unpack_max_parts(&a, None), Some(1000));
        assert_eq!(unpack_max_parts(&a, Some("0.7.0-alpha.11")), Some(10_000));
        assert_eq!(unpack_max_parts(&a, Some("0.7.0-alpha.14")), Some(10_000));
        let mut me2 = me.clone();
        me2["config"]["settings"]["unpackMaxParts"] = json!(300);
        let mut b = defaults();
        apply_drone_config(&mut b, &me2);
        assert_eq!(unpack_max_parts(&b, Some("0.7.1")), Some(300));
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--unpack-max-parts", "40"].map(String::from).to_vec();
        let mut b = parse_argv(&v);
        apply_drone_config(&mut b, &me2);
        assert_eq!(unpack_max_parts(&b, None), Some(40), "the flag wins");
        let m = job::test_mock();
        m.answer("GET /v1/modules", 200, r#"[{"name": "dms", "version": "0.7.0-alpha.10"}]"#, false);
        let r = dms_version::read(&i3cm_token::Client::new(&m.base(), "t"));
        assert_eq!(r.version(), Some("0.7.0-alpha.10"));
        assert!(parts_line(&a, &r).starts_with("at most 1000 files per archive (dms before"));
        assert!(parts_line(&a, &dms_version::Reading::Unanswered("502".into())).contains("rests, no failure"));
        assert_eq!(parts_line(&a, &dms_version::Reading::Version("0.7.0".into())), "at most 10000 files per archive (dms's contract; read again every 10 minutes)");
        assert_eq!(parts_line(&b, &dms_version::Reading::Unanswered("502".into())), "at most 40 files per archive (set)");
        let mut big = defaults();
        big.unpack_max_parts = Some(30_000);
        assert!(parts_line(&big, &dms_version::Reading::Version("0.7.0-alpha.11".into())).contains("WARNING: above dms's limit of 25000; a timeout of the last finish is then final"));
        assert_eq!(parts_line(&big, &dms_version::Reading::Version("0.7.0-alpha.10".into())), "at most 30000 files per archive (set)");
        // above dms's contract of 10,000: a warning of its own
        big.unpack_max_parts = Some(20_000);
        assert_eq!(parts_line(&big, &dms_version::Reading::Version("0.7.0-alpha.11".into())), "at most 20000 files per archive (set; WARNING: beyond dms's contract of 10000 files per archive, works only on small tenants)");
        assert_eq!(parts_line(&big, &dms_version::Reading::Version("0.7.0-alpha.14".into())), "at most 20000 files per archive (set; WARNING: beyond dms's contract of 10000 files per archive, works only on small tenants; a timeout of the last finish is then final)");
        let t = unpack_tx::TxConfig::new(std::path::Path::new("/nonexistent"));
        assert_eq!(tx_line(Some(&t)), format!("each archive in one transaction (deadline {} s, at most 10000 files per transaction; more go without one)", t.ttl));
        assert_eq!(tx_line(None), "no transactions");
        big.unpack_max_parts = Some(10_000);
        assert_eq!(parts_line(&big, &dms_version::Reading::Version("0.7.0-alpha.14".into())), "at most 10000 files per archive (set)");
        // without one: the part contract, its filter, the default limits
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"config": {"settings": {"mode": "unpack"}}}));
        assert_eq!((a.unpack_contract.as_str(), a.filter.as_str()), ("", "@dms:unpack"));
        // the record contract is still selectable
        let mut r = defaults();
        apply_drone_config(&mut r, &json!({"config": {"settings": {"mode": "unpack", "unpackContract": "record"}}}));
        assert_eq!((r.unpack_contract.as_str(), r.filter.as_str()), ("record", "@dms:needsUnpack"));
        assert_eq!(package_limits(&a), unpack_part::PackageLimits::default());
        // flags win over settings
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--mode", "unpack", "--unpack-contract", "part", "--unpack-disk-gib", "7"].map(String::from).to_vec();
        let mut a = parse_argv(&v);
        apply_drone_config(&mut a, &me);
        assert_eq!((a.unpack_contract.as_str(), a.unpack_disk_gib, a.unpack_files), ("part", Some(7), Some(500)));
        assert_eq!(unpack_contract("parts"), None);
        assert_eq!((unpack_filter("part"), unpack_filter("record"), unpack_filter("")), ("@dms:unpack", "@dms:needsUnpack", "@dms:unpack"));
    }

    #[test]
    fn the_unpackers_transactions_come_from_flags_or_settings() {
        let me = json!({"config": {"settings": {"mode": "unpack", "unpackContract": "part", "unpackTransaction": "auto", "unpackTxMinutes": 30}}});
        let mut a = defaults();
        apply_drone_config(&mut a, &me);
        assert_eq!((a.unpack_transaction.as_str(), a.unpack_tx_minutes), ("auto", Some(30)));
        // flags win over settings
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--unpack-transaction", "on", "--unpack-tx-minutes", "90"].map(String::from).to_vec();
        let mut a = parse_argv(&v);
        apply_drone_config(&mut a, &me);
        assert_eq!((a.unpack_transaction.as_str(), a.unpack_tx_minutes), ("on", Some(90)));
        // off (the default): no transactions
        let work = std::path::Path::new("/nonexistent-work");
        let mods = |v: &str| dms_version::Reading::Version(v.into());
        let mut a = defaults();
        assert!(unpack_tx_config(&a, &mods("0.7.0-alpha.11"), &json!({"features": ["module-transactions"]}), work, None).is_none());
        // on: the deadline as set
        a.unpack_transaction = "on".into();
        a.unpack_tx_minutes = Some(20);
        let t = unpack_tx_config(&a, &dms_version::Reading::Unanswered("not read".into()), &json!({"features": ["module-transactions"]}), work, None).unwrap();
        assert_eq!((t.ttl, t.memo.clone(), t.kept.clone()), (1200, work.join("tx-open"), work.join("tx-kept")));
        // auto: the kernel's feature and dms 0.7.0-alpha.9 or later, from the modules read once
        a.unpack_transaction = "auto".into();
        assert!(unpack_tx_config(&a, &mods("0.7.0-alpha.9"), &json!({"features": ["failures"]}), work, None).is_none());
        for (v, on) in [("0.6.4", false), ("0.7.0-alpha.8", false), ("0.7.0-alpha.9", true), ("0.7.0-alpha.11", true)] {
            assert_eq!(unpack_tx_config(&a, &mods(v), &json!({"features": ["module-transactions"]}), work, None).is_some(), on, "{v}");
        }
        assert!(unpack_tx_config(&a, &dms_version::Reading::Unanswered("502".into()), &json!({"features": ["module-transactions"]}), work, None).is_none());
    }

    #[test]
    fn closed_ids_repeat_and_split_at_commas() {
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--closed-id", "a.closed", "--closed-id", "b.gone, c.none,", "--retry-ids", "x.busy"].map(String::from).to_vec();
        let a = parse_argv(&v);
        assert_eq!(a.closed_ids, ["a.closed", "b.gone", "c.none"]);
        assert_eq!(a.retry_ids, ["x.busy"]);
    }

    #[test]
    fn the_manifest_sets_up_the_massmail_preparing_drone() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let d = &m["drones"]["massmail-prepare"];
        assert_eq!(d["profiles"], json!(["massmail:preparer"]));
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"name": "prepare-1", "config": d["droneConfig"]}));
        assert_eq!((a.mode.as_str(), a.filter.as_str()), ("job", "@massmail:readyToPrepare"));
        assert!(a.worker == op::WORKER || a.worker == format!("worker:{}", op::WORKER), "{}", a.worker);
        assert_eq!((a.step_op.as_str(), a.fail_op.as_str(), a.events_filter.as_str()), ("massmail:stepPrepare", "massmail:failPrepare", "massmail:needsPrepare"));
        assert_eq!(a.closed_ids, ["massmail.not_preparing", "massmail.not_a_mailing"]);
        assert_eq!(a.failed_ids, ["massmail.bad_list", "massmail.changed"]);
    }

    #[test]
    fn step_op_comes_from_the_command_line() {
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--worker", "op", "--step-op", "x:stepY", "--fail-op", "x:failY", "--failed-ids", "x.a, x.b"].map(String::from).to_vec();
        let a = parse_argv(&v);
        assert_eq!((a.worker.as_str(), a.step_op.as_str(), a.fail_op.as_str()), ("op", "x:stepY", "x:failY"));
        assert_eq!(a.failed_ids, ["x.a", "x.b"]);
    }

    #[test]
    fn failed_ids_go_live_only_for_the_job_frame_on_the_kernel_s_path() {
        let live = |worker: &str, kernel: bool| {
            let mut v = vec!["--queue", "q", "--out", "o", "--mode", "job", "--worker", worker];
            if kernel {
                v.extend(["--fail-with", "kernel", "--fail-type", "mail:RecheckOrder"]);
            }
            failed_ids_live(&parse_argv(&v.into_iter().map(String::from).collect::<Vec<_>>()))
        };
        assert!(live("mail-recheck", true) && live("worker:mail-cut", true) && live("worker:pdf", true));
        assert!(!live("mail-recheck", false), "the module's path does not use it");
        assert!(!live("op", true) && !live("worker:op", true), "the operations executor keeps its own");
        assert!(!live("smtp", true), "the smtp lanes keep every setting");
    }

    #[test]
    fn the_kernel_failure_path_comes_from_flags_or_settings() {
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--worker", "op", "--fail-with", "kernel", "--fail-type", "tpl:RunPending", "--attempts-attr", "n", "--max-attempts", "3"].map(String::from).to_vec();
        let a = parse_argv(&v);
        assert_eq!((a.fail_with.as_str(), a.fail_type.as_str()), ("kernel", "tpl:RunPending"));
        let c = job_config(&a);
        assert_eq!((c.fail_with, c.fail_type.as_str()), (job::FailWith::Kernel, "tpl:RunPending"));
        assert_eq!((c.attempts_attr.as_str(), c.max_attempts), ("", 0), "the kernel counts");
        // the default stays the module's fail operation
        let a = parse_argv(&["--queue", "q", "--out", "o", "--attempts-attr", "n", "--max-attempts", "3"].map(String::from));
        let c = job_config(&a);
        assert_eq!((c.fail_with, c.attempts_attr.as_str(), c.max_attempts), (job::FailWith::Module, "n", 3));
        // from the settings, a flag wins
        let me = json!({"name": "d1", "config": {"filters": ["tpl:toRender"], "worker": "templates", "settings": {"mode": "job", "failWith": "kernel", "failType": "tpl:Rendering"}}});
        let mut a = defaults();
        apply_drone_config(&mut a, &me);
        assert_eq!((a.fail_with.as_str(), a.fail_type.as_str()), ("kernel", "tpl:Rendering"));
        let mut a = defaults();
        a.fail_with = "module".into();
        apply_drone_config(&mut a, &me);
        assert_eq!(job_config(&a).fail_with, job::FailWith::Module);
    }

    #[test]
    fn the_manifest_sets_up_the_order_sending_drone() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let d = &m["drones"]["smtp-order"];
        assert_eq!(d["profiles"], json!(["mail-smtp:dispatcher"]));
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"name": "send-1", "config": d["droneConfig"]}));
        assert_eq!((a.mode.as_str(), a.filter.as_str(), a.worker.as_str()), ("job", "@mail:readyToSend", "worker:smtp"));
        let c = job_config(&a);
        assert_eq!((c.events_filter.as_str(), c.input_op.as_str(), c.done_op.as_str()), ("mail:needsSend", "mail:sendJob", "mail:recordAttempt"));
        assert_eq!((c.fail_with, c.fail_type.as_str()), (job::FailWith::Kernel, "mail:SendOrder"));
        assert_eq!(send_ops(&a, &c).map(|o| o.begin_op), Some("mail:beginAttempt".to_string()));
        // without the setting the begin op follows the input op's module
        a.begin_op.clear();
        assert_eq!(send_ops(&a, &c).map(|o| o.begin_op), Some("mail:beginAttempt".to_string()));
        // the earlier contract stays the default
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"config": {"filters": ["mail:readyToSend"], "worker": "smtp", "settings": {"mode": "job", "inputOp": "mail:sendJob", "doneOp": "mail:sent"}}}));
        assert!(send_ops(&a, &job_config(&a)).is_none());
        // a flag wins over the setting
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--send-contract", "mail"].map(String::from).to_vec();
        let mut a = parse_argv(&v);
        apply_drone_config(&mut a, &json!({"config": d["droneConfig"]}));
        assert!(send_ops(&a, &job_config(&a)).is_none());
    }

    #[test]
    fn the_manifest_sets_up_the_e_invoice_reader() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let d = &m["drones"]["einvoice"];
        // its rights work only with a room, so the account gets no profile
        assert_eq!(d["profiles"], json!([]));
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"name": "einvoice-1", "config": d["droneConfig"]}));
        assert_eq!((a.mode.as_str(), a.filter.as_str(), a.worker.as_str(), a.einvoice_data_type.as_str()), ("einvoice", einvoice::FILTER, "einvoice", ""));
        // the type of the data: a flag, else the setting
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"config": {"settings": {"mode": "einvoice", "einvoiceDataType": "einvoice:Data"}}}));
        assert_eq!((a.filter.as_str(), a.einvoice_data_type.as_str()), (einvoice::FILTER, "einvoice:Data"));
        let v: Vec<String> = ["--queue", "q", "--out", "o", "--mode", "einvoice", "--einvoice-data-type", "x:Y"].map(String::from).to_vec();
        let mut a = parse_argv(&v);
        apply_drone_config(&mut a, &json!({"config": {"settings": {"einvoiceDataType": "einvoice:Data"}}}));
        assert_eq!(a.einvoice_data_type, "x:Y");
    }

    #[test]
    fn the_manifest_sets_up_the_unpacker_for_the_part_contract() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let d = &m["drones"]["unpack"];
        assert_eq!(d["profiles"], json!(["dms:unpacker"]));
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"name": "unpack-1", "config": d["droneConfig"]}));
        assert_eq!((a.mode.as_str(), a.unpack_contract.as_str(), a.filter.as_str()), ("unpack", "part", "@dms:unpack"));
        assert!(a.worker == "unpack" || a.worker == "worker:unpack", "{}", a.worker);
        // the data volume holds the default disk limit per package
        assert!(d["dataMb"].as_u64().unwrap() << 20 > package_limits(&a).disk);
    }

    #[test]
    fn the_manifest_sets_up_the_cutting_drone() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let d = &m["drones"]["mail-cut"];
        assert_eq!(d["profiles"], json!(["mail:cutter"]));
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"name": "cut-1", "config": d["droneConfig"]}));
        assert_eq!(a.mode.as_str(), "job");
        assert_eq!(a.filter.as_str(), "@mail:readyToCut");
        assert!(a.worker == cut::WORKER || a.worker == format!("worker:{}", cut::WORKER), "{}", a.worker);
        let c = job_config(&a);
        assert_eq!((c.events_filter.as_str(), c.input_op.as_str(), c.done_op.as_str(), c.fail_op.as_str()), ("mail:needsCut", "mail:cutJob", "mail:cutMail", "mail:failCut"));
        assert_eq!((c.attempts_attr.as_str(), c.max_attempts), ("cutTries", 3));
        assert!(cut::reader::built_in().is_some(), "the build carries the mail reader");
    }

    #[test]
    fn the_manifest_sets_up_the_rechecking_drone() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let d = &m["drones"]["mail-recheck"];
        assert_eq!(d["profiles"], json!(["mail:cutter"]));
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"name": "recheck-1", "config": d["droneConfig"]}));
        assert_eq!((a.mode.as_str(), a.filter.as_str()), ("job", "@mail:readyToRecheck"));
        assert!(a.worker == cut::recheck::WORKER || a.worker == format!("worker:{}", cut::recheck::WORKER), "{}", a.worker);
        let c = job_config(&a);
        assert_eq!((c.events_filter.as_str(), c.input_op.as_str(), c.done_op.as_str(), c.fail_op.as_str()), ("mail:needsRecheck", "mail:recheckJob", "mail:recheckMail", "mail:failRecheck"));
    }

    #[test]
    fn the_manifest_sets_up_the_archive_pdf_drone() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let d = &m["drones"]["archive-pdf"];
        assert_eq!(d["profiles"], json!(["mail:archiver"]));
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"name": "archive-1", "config": d["droneConfig"]}));
        assert_eq!((a.mode.as_str(), a.filter.as_str(), a.worker.as_str()), ("job", "@mail:readyToArchive", "worker:archive-pdf"));
        let c = job_config(&a);
        assert_eq!((c.events_filter.as_str(), c.input_op.as_str(), c.done_op.as_str(), c.fail_op.as_str()), ("mail:needsArchivePdf", "mail:archiveJob", "mail:storeArchivePdf", "mail:failArchivePdf"));
        assert_eq!((c.done_status.as_str(), c.echo_sha256, c.attempts_attr.as_str()), ("done", true, ""));
        assert_eq!(c.retry_ids, ["mail.content_changed", "mail.not_frozen"]);
        assert_eq!(c.closed_ids, ["mail.not_waiting", "mail.no_task"]);
        assert!(!c.work_on_frozen);
        // a flag wins over the setting
        let mut a = defaults();
        a.closed_ids = vec!["x.closed".into()];
        apply_drone_config(&mut a, &json!({"config": d["droneConfig"]}));
        assert_eq!(job_config(&a).closed_ids, ["x.closed"]);
        // every kind names its profiles, but einvoice none; only known fields
        for (kind, d) in m["drones"].as_object().unwrap() {
            assert!(d["profiles"].as_array().is_some_and(|p| p.is_empty() == (kind == "einvoice")), "{kind}");
            for k in d.as_object().unwrap().keys() {
                assert!(["image", "size", "tools", "data", "dataMb", "secrets", "stopGrace", "profiles", "egressDynamic", "droneConfig"].contains(&k.as_str()), "{kind}: {k}");
            }
        }
    }

    #[test]
    fn the_manifest_sets_up_mail_s_order_contract_beside_the_earlier_one() {
        let m: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        // kind, profile, lock filter, events filter, input, done, fail op, processing type, failedIds
        let kinds = [
            ("tnef-order", "mail:tnefReader", "@mail:readyToTnef", "mail:needsTnef", "mail:tnefJob", "mail:addTnefParts", "", "mail:TnefOrder", vec![]),
            ("archive-pdf-order", "mail:archiver", "@mail:readyToArchive", "mail:needsArchivePdf", "mail:archiveJob", "mail:storeArchivePdf", "", "mail:ArchiveOrder", vec!["mail.no_content"]),
            ("archive-pdf-stock", "mail:archiver", "@mail:needsArchiveStock", "", "mail:archiveJob", "mail:storeArchivePdf", "", "mail:ArchivePdf", vec!["mail.no_content"]),
            ("mail-cut-order", "mail:cutter", "@mail:readyToCut", "mail:needsCut", "mail:cutJob", "mail:cutMail", "mail:failCut", "mail:CutRecord", vec![]),
            ("mail-recheck-order", "mail:cutter", "@mail:readyToRecheck", "mail:needsRecheck", "mail:recheckJob", "mail:recheckMail", "", "mail:RecheckOrder", vec!["mail.no_content"]),
            ("mail-recheck-stock", "mail:cutter", "@mail:needsRecheckStock", "", "mail:recheckJob", "mail:recheckMail", "", "mail:Recheck", vec!["mail.no_content"]),
        ];
        for (kind, profile, filter, events, input, done, fail_op, ty, failed) in kinds {
            let d = &m["drones"][kind];
            assert_eq!(d["profiles"], json!([profile]), "{kind}");
            let mut a = defaults();
            apply_drone_config(&mut a, &json!({"name": kind, "config": d["droneConfig"]}));
            assert_eq!((a.mode.as_str(), a.filter.as_str()), ("job", filter), "{kind}");
            assert_eq!((a.fail_with.as_str(), a.fail_type.as_str(), a.fail_op.as_str()), ("kernel", ty, fail_op), "{kind}");
            let c = job_config(&a);
            assert_eq!((c.fail_with, c.fail_type.as_str()), (job::FailWith::Kernel, ty), "{kind}");
            assert_eq!((c.events_filter.as_str(), c.input_op.as_str(), c.done_op.as_str()), (events, input, done), "{kind}");
            assert_eq!((c.attempts_attr.as_str(), c.max_attempts), ("", 0), "{kind}: the kernel counts");
            assert_eq!(c.failed_ids, failed, "{kind}");
            // the module's own answers: a changed original passes, a closed order is done
            let (retry, closed): (&[&str], &[&str]) = if kind.starts_with("tnef") || kind.starts_with("archive") { (&["mail.content_changed"], &["mail.not_waiting"]) } else { (&[], &[]) };
            assert_eq!((c.retry_ids.clone(), c.closed_ids.clone()), (retry.iter().map(|s| s.to_string()).collect::<Vec<_>>(), closed.iter().map(|s| s.to_string()).collect::<Vec<_>>()), "{kind}");
            // the earlier kind stays as it was
            let old = kind.trim_end_matches("-order").trim_end_matches("-stock");
            assert!(m["drones"][old]["droneConfig"]["settings"]["failWith"].is_null(), "{old}");
        }
        // failedIds only on the kernel's path
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"config": {"filters": ["mail:readyToArchive"], "worker": "archive-pdf", "settings": {"mode": "job", "inputOp": "mail:archiveJob", "doneOp": "mail:storeArchivePdf", "failOp": "mail:failArchivePdf", "failedIds": ["mail.no_content"]}}}));
        assert!(job_config(&a).failed_ids.is_empty());
    }

    #[test]
    fn the_core_mode_takes_the_ordered_list() {
        let me = json!({"config": {"filters": ["dms:needsMdDoclingAfter", "@dms:needsMdDoclingBacklog"], "worker": "docling"}});
        let mut a = defaults();
        apply_drone_config(&mut a, &me);
        assert_eq!(a.filters, ["@dms:needsMdDoclingAfter", "@dms:needsMdDoclingBacklog"]);
        assert_eq!(a.filter, "@dms:needsMdDoclingAfter");
        // a flag beats the configuration
        let mut a = defaults();
        a.filters = vec!["@dms:needsMdDocling".into()];
        a.filter = a.filters[0].clone();
        apply_drone_config(&mut a, &me);
        assert_eq!(a.filters, ["@dms:needsMdDocling"]);
        // the job mode keeps to the first
        let me = json!({"config": {"filters": ["mail:a", "mail:b"], "worker": "w", "settings": {"mode": "job"}}});
        let mut a = defaults();
        apply_drone_config(&mut a, &me);
        assert_eq!((a.filter.as_str(), a.filters.len()), ("@mail:a", 1));
        // the manifest's docling kind
        let manifest: serde_json::Value = serde_json::from_str(include_str!("../../../deploy/drones.json")).unwrap();
        let mut a = defaults();
        apply_drone_config(&mut a, &json!({"config": manifest["drones"]["docling"]["droneConfig"]}));
        assert_eq!(a.filters, ["@dms:needsMdDocling", "@dms:needsMdDoclingAfter", "@dms:needsMdDoclingBacklog"]);
        assert_eq!(a.worker, "docling");
        assert!(manifest["drones"].get("ocrmypdf").is_none());
        assert_eq!(manifest["drones"]["textlayer"]["droneConfig"]["filters"], json!(["dms:needsMdTextLayer"]));
        // each filter once
        assert!(core::check_filters(&a.filters).is_ok());
        a.filters.push("dms:needsMdDocling".into());
        assert!(core::check_filters(&a.filters).is_err());
    }

    #[test]
    fn the_fingerprint_covers_the_whole_list() {
        let me = json!({"profiles": ["dms:renderer"]});
        let (a, b) = ("@dms:a".to_string(), "@dms:b".to_string());
        let ab = ladder_fingerprint(&[a.clone(), b.clone()], "docling", Some(&me)).unwrap();
        let ba = ladder_fingerprint(&[b.clone(), a.clone()], "docling", Some(&me)).unwrap();
        assert_ne!(ab, ba);
        let d = std::env::temp_dir().join(format!("drone-fp-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        for f in [&a, &b] {
            let s = skip::SkipList::open(&d, f, "docling", Some(&ab));
            s.add("frozen1", skip::Reason::Frozen);
            s.add("key1", skip::Reason::KeyTaken);
        }
        for f in [&a, &b] {
            let s = skip::SkipList::open(&d, f, "docling", Some(&ba));
            assert_eq!((s.reason("frozen1"), s.reason("key1")), (None, Some(skip::Reason::KeyTaken)), "{f}");
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn start_up_waits_out_a_syncing_tenant() {
        let mut calls = 0;
        let v = until_up_every("GET /v1/drones/me", Duration::ZERO, None, || {
            calls += 1;
            if calls < 3 { Err(Error::Infra("HTTP 503 tenant.syncing".into())) } else { Ok(calls) }
        });
        assert_eq!(v, Ok(3));
    }

    #[test]
    fn start_up_gives_up_at_the_deadline_and_on_refusals() {
        let mut calls = 0;
        let r: Result<(), Error> = until_up_every("x", Duration::from_secs(10), Some(Instant::now() + Duration::from_millis(50)), || {
            calls += 1;
            Err(Error::Infra("unreachable".into()))
        });
        assert!(matches!(r, Err(Error::Infra(_))));
        assert_eq!(calls, 2, "one pause cut to what was left, then the end");
        let r: Result<(), Error> = until_up_every("x", Duration::ZERO, None, || Err(Error::Auth { status: 401, error_id: "auth.invalid_token".into(), description: String::new() }));
        assert!(matches!(r, Err(Error::Auth { .. })));
    }

    #[test]
    fn the_frozen_switch_has_no_effect_in_the_unpack_mode() {
        assert!(frozen_switch_note("unpack", "record", true).is_some_and(|n| n.contains("no effect") && n.contains("like any other")));
        assert!(frozen_switch_note("unpack", "", true).is_some_and(|n| n.contains("dms's to decide")));
        assert!(frozen_switch_note("unpack", "part", true).is_some_and(|n| n.contains("dms's to decide")));
        assert_eq!(frozen_switch_note("unpack", "part", false), None);
        assert_eq!(frozen_switch_note("job", "", true), None, "TNEF still follows it");
    }
}
