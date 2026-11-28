//! Where work comes from and where results go.
//!
//! First version: a file queue and a directory sink, without the core.
//! The core binding (named filter, lease, upload, order with idempotency
//! key, drone account) comes with core 0.9; it implements the same two
//! traits. See `CoreBinding` for the mapping, deliberately not built yet.

use crate::worker::{Rendition, RenditionOutcome};
use serde::{Deserialize, Serialize};
use std::collections::{HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// One document to render.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Item {
    /// Stable key (e.g. SHA-256 of the content, or the object id in the core).
    pub key: String,
    pub path: PathBuf,
    /// Free-form labels carried into the record (e.g. year).
    #[serde(default)]
    pub tags: serde_json::Map<String, serde_json::Value>,
}

pub trait Source: Send + Sync {
    fn next(&self) -> Option<Item>;
    /// Gives an item back after an infrastructure failure.
    fn requeue(&self, item: Item);
    fn remaining(&self) -> usize;
}

pub trait Sink: Send + Sync {
    fn is_done(&self, key: &str) -> bool;
    fn write(&self, rec: &Record, r: &Rendition) -> std::io::Result<()>;
}

/// The record of one attempt (the `dms:Rendition` of DEC-166 point 4).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub key: String,
    pub path: String,
    pub tags: serde_json::Map<String, serde_json::Value>,
    pub worker: String,
    pub runner: String,
    pub started: String,
    pub duration_ms: u64,
    pub bytes: u64,
    pub outcome: RenditionOutcome,
    pub rendition: Rendition,
}

// ------------------------------------------------------------ file queue

pub struct FileQueue {
    items: Mutex<VecDeque<Item>>,
}

impl FileQueue {
    /// Reads a JSONL file of `Item`s, skipping those the sink already has.
    pub fn load(path: &Path, sink: &dyn Sink) -> std::io::Result<Self> {
        let f = BufReader::new(File::open(path)?);
        let mut items = VecDeque::new();
        for line in f.lines() {
            let line = line?;
            if line.trim().is_empty() {
                continue;
            }
            let it: Item = serde_json::from_str(&line).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            if !sink.is_done(&it.key) {
                items.push_back(it);
            }
        }
        Ok(FileQueue { items: Mutex::new(items) })
    }
}

impl Source for FileQueue {
    fn next(&self) -> Option<Item> {
        self.items.lock().unwrap().pop_front()
    }
    fn requeue(&self, item: Item) {
        self.items.lock().unwrap().push_back(item);
    }
    fn remaining(&self) -> usize {
        self.items.lock().unwrap().len()
    }
}

// ------------------------------------------------------------ directory sink

/// Writes `<out>/md/<key>.md`, `<out>/mdplain/<key>.md` and appends the
/// record to `<out>/records.jsonl`.
pub struct DirSink {
    out: PathBuf,
    done: Mutex<HashSet<String>>,
    log: Mutex<File>,
}

impl DirSink {
    pub fn open(out: &Path) -> std::io::Result<Self> {
        fs::create_dir_all(out.join("md"))?;
        fs::create_dir_all(out.join("mdplain"))?;
        let rec = out.join("records.jsonl");
        let mut done = HashSet::new();
        if rec.exists() {
            for line in BufReader::new(File::open(&rec)?).lines().map_while(Result::ok) {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) {
                    if let Some(k) = v.get("key").and_then(|k| k.as_str()) {
                        done.insert(k.to_string());
                    }
                }
            }
        }
        let log = OpenOptions::new().create(true).append(true).open(&rec)?;
        Ok(DirSink { out: out.to_path_buf(), done: Mutex::new(done), log: Mutex::new(log) })
    }
}

impl Sink for DirSink {
    fn is_done(&self, key: &str) -> bool {
        self.done.lock().unwrap().contains(key)
    }

    fn write(&self, rec: &Record, r: &Rendition) -> std::io::Result<()> {
        if matches!(r.outcome, RenditionOutcome::Ok | RenditionOutcome::Poor | RenditionOutcome::Empty) {
            fs::write(self.out.join("md").join(format!("{}.md", rec.key)), &r.md)?;
            fs::write(self.out.join("mdplain").join(format!("{}.md", rec.key)), &r.mdplain)?;
        }
        let mut line = serde_json::to_string(rec).map_err(std::io::Error::other)?;
        line.push('\n');
        self.log.lock().unwrap().write_all(line.as_bytes())?;
        self.done.lock().unwrap().insert(rec.key.clone());
        Ok(())
    }
}

/// Mapping onto core 0.9 (SPEC-008 §1.4), kept as documentation until
/// the core ships it. Not implemented on purpose: no guessing at an API.
///
/// - `Source::next`  → `POST /v1/leases {"filter": "@dms:needsMd", "limit": n, "ttl": s}`,
///   then `GET /v1/objects/{id}/content` (streamed); renew while working.
/// - `Source::requeue` → `POST /v1/leases/{id}/release`.
/// - wake-up instead of polling → `GET /v1/filters/{name}/events` (SSE, `Last-Event-ID`).
/// - `Sink::write`   → `POST /v1/uploads` for images, then one `POST /v1/orders`
///   with `text md`, `text mdplain`, `attach/update dms:Rendition` and the lease id,
///   header `Idempotency-Key = sha256(object id, content hash, tool, version)`.
/// - identity → a drone account per tenant with profile `dms:renderer`.
#[allow(dead_code)]
pub struct CoreBinding;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::RenditionOutcome;

    fn rendition(outcome: RenditionOutcome) -> Rendition {
        serde_json::from_value(serde_json::json!({
            "outcome": outcome, "tool": "t", "tool_version": "1", "source": "ocr", "note": "",
            "verdict": null, "images": [], "tool_ms": 5
        }))
        .unwrap()
    }

    #[test]
    fn sink_resumes_and_queue_skips_done() {
        let dir = std::env::temp_dir().join(format!("i3cm-drone-q-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let q = dir.join("queue.jsonl");
        fs::write(&q, "{\"key\":\"a\",\"path\":\"/x/a.pdf\"}\n{\"key\":\"b\",\"path\":\"/x/b.pdf\"}\n").unwrap();
        {
            let sink = DirSink::open(&dir.join("out")).unwrap();
            let mut r = rendition(RenditionOutcome::Ok);
            r.md = "# a\n".into();
            r.mdplain = "# a\n".into();
            let rec = Record {
                key: "a".into(),
                path: "/x/a.pdf".into(),
                tags: Default::default(),
                worker: "t".into(),
                runner: "r".into(),
                started: "now".into(),
                duration_ms: 1,
                bytes: 1,
                outcome: r.outcome,
                rendition: r.clone(),
            };
            sink.write(&rec, &r).unwrap();
        }
        let sink = DirSink::open(&dir.join("out")).unwrap();
        assert!(sink.is_done("a"));
        let fq = FileQueue::load(&q, &sink).unwrap();
        assert_eq!(fq.remaining(), 1);
        assert_eq!(fq.next().unwrap().key, "b");
        assert_eq!(fs::read_to_string(dir.join("out/md/a.md")).unwrap(), "# a\n");
        let _ = fs::remove_dir_all(dir);
    }
}
