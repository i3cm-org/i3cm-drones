//! A small stand-in for the core, std only, for unit tests: uploads with
//! parts (state kept in memory), canned answers per "METHOD /path", a log of
//! every request with its relevant headers.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct State {
    log: Vec<String>,
    bodies: Vec<(String, Vec<u8>)>,
    canned: BTreeMap<String, (u16, String, bool)>,
    queued: BTreeMap<String, std::collections::VecDeque<(u16, String)>>,
    raw: BTreeMap<String, (u16, Vec<u8>)>,
    uploads: BTreeMap<String, BTreeMap<u64, Vec<u8>>>,
    complete: BTreeMap<String, Vec<u8>>,
    next: u32,
    puts_ok: u32,
    fail_put_after: u32,
}

pub struct Mock {
    port: u16,
    st: Arc<Mutex<State>>,
}

impl Mock {
    pub fn start() -> Mock {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let st = Arc::new(Mutex::new(State { fail_put_after: u32::MAX, ..Default::default() }));
        let s2 = st.clone();
        std::thread::spawn(move || {
            for c in l.incoming().flatten() {
                let s = s2.clone();
                std::thread::spawn(move || serve(c, &s));
            }
        });
        Mock { port, st }
    }

    pub fn base(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn log(&self) -> Vec<String> {
        self.st.lock().unwrap().log.clone()
    }

    /// Bodies of all requests to "METHOD /path" (query ignored), in order.
    pub fn bodies(&self, route: &str) -> Vec<Vec<u8>> {
        self.st.lock().unwrap().bodies.iter().filter(|(r, _)| r == route).map(|(_, b)| b.clone()).collect()
    }

    /// A fixed answer for every request to "METHOD /path" (query ignored).
    pub fn answer(&self, route: &str, status: u16, body: &str, replay: bool) {
        self.st.lock().unwrap().canned.insert(route.to_string(), (status, body.to_string(), replay));
    }

    /// A fixed answer of raw bytes (a download) for "METHOD /path".
    pub fn answer_bytes(&self, route: &str, status: u16, body: &[u8]) {
        self.st.lock().unwrap().raw.insert(route.to_string(), (status, body.to_vec()));
    }

    /// One answer for the next request to "METHOD /path", before any fixed
    /// one; queued answers are given in order, once each.
    pub fn queue(&self, route: &str, status: u16, body: &str) {
        self.st.lock().unwrap().queued.entry(route.to_string()).or_default().push_back((status, body.to_string()));
    }

    /// Part uploads fail with 503 once this many have succeeded.
    pub fn fail_put_after(&self, n: u32) {
        let mut s = self.st.lock().unwrap();
        s.fail_put_after = n;
        s.puts_ok = 0;
    }

    pub fn assembled(&self, id: &str) -> Vec<u8> {
        self.st.lock().unwrap().complete.get(id).cloned().unwrap_or_default()
    }
}

fn sha(b: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(b).iter().map(|x| format!("{x:02x}")).collect()
}

fn serve(c: TcpStream, st: &Mutex<State>) {
    let mut r = BufReader::new(c.try_clone().unwrap());
    let mut line = String::new();
    if r.read_line(&mut line).is_err() || line.is_empty() {
        return;
    }
    let mut it = line.split_whitespace();
    let (method, target) = (it.next().unwrap_or("").to_string(), it.next().unwrap_or("").to_string());
    let mut headers = BTreeMap::new();
    loop {
        let mut h = String::new();
        if r.read_line(&mut h).is_err() || h.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let len: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).ok();
    let path = target.split('?').next().unwrap_or("").to_string();
    let h = |k: &str| headers.get(k).cloned().unwrap_or_default();
    let entry = format!(
        "{method} {target} auth={} idem={} lock={} release={}",
        h("authorization"),
        h("idempotency-key"),
        h("i3cm-lock"),
        h("i3cm-lock-release")
    );
    let (status, out, replay) = {
        let mut s = st.lock().unwrap();
        s.log.push(entry);
        s.bodies.push((format!("{method} {path}"), body.clone()));
        match s.raw.get(&format!("{method} {path}")) {
            Some((st, b)) => (*st, b.clone(), false),
            None => {
                let (st, b, rp) = handle(&mut s, &method, &target, &path, &body);
                (st, b.into_bytes(), rp)
            }
        }
    };
    let reason = if status < 400 { "OK" } else { "ERR" };
    let mut w = c;
    let mut extra = if replay { "Idempotent-Replay: true\r\n" } else { "" }.to_string();
    // As the core after a start: a tenant still syncing asks to come back.
    if status == 503 && String::from_utf8_lossy(&out).contains("tenant.syncing") {
        extra.push_str("Retry-After: 1\r\n");
    }
    let _ = write!(
        w,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n",
        out.len()
    );
    let _ = w.write_all(&out);
}

fn handle(s: &mut State, method: &str, target: &str, path: &str, body: &[u8]) -> (u16, String, bool) {
    if let Some((st, b)) = s.queued.get_mut(&format!("{method} {path}")).and_then(|q| q.pop_front()) {
        return (st, b, false);
    }
    if let Some((st, b, rp)) = s.canned.get(&format!("{method} {path}")) {
        return (*st, b.clone(), *rp);
    }
    let seg: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    match (method, seg.as_slice()) {
        ("POST", ["v1", "uploads"]) if target.contains("single=1") => {
            s.next += 1;
            let id = format!("upl_{}", s.next);
            s.complete.insert(id.clone(), body.to_vec());
            (200, format!(r#"{{"id":"{id}","state":"complete","sha256":"{}","size":{}}}"#, sha(body), body.len()), false)
        }
        ("POST", ["v1", "uploads"]) => {
            s.next += 1;
            let id = format!("upl_{}", s.next);
            s.uploads.insert(id.clone(), BTreeMap::new());
            (200, format!(r#"{{"id":"{id}","state":"open"}}"#), false)
        }
        ("PUT", ["v1", "uploads", id, "parts", n]) => {
            if s.puts_ok >= s.fail_put_after {
                return (503, r#"{"error_id":"server.busy"}"#.into(), false);
            }
            s.puts_ok += 1;
            let n: u64 = n.parse().unwrap_or(0);
            match s.uploads.get_mut(*id) {
                Some(u) => {
                    u.insert(n, body.to_vec());
                    (200, format!(r#"{{"id":"{id}","part":{n}}}"#), false)
                }
                None => (404, r#"{"error_id":"upload.not_found"}"#.into(), false),
            }
        }
        ("GET", ["v1", "uploads", id]) => {
            if let Some(b) = s.complete.get(*id) {
                return (200, format!(r#"{{"id":"{id}","state":"complete","sha256":"{}","size":{}}}"#, sha(b), b.len()), false);
            }
            match s.uploads.get(*id) {
                Some(u) => {
                    let parts: Vec<String> = u.keys().map(|n| format!(r#"{{"part":{n}}}"#)).collect();
                    (200, format!(r#"{{"id":"{id}","state":"open","parts":[{}]}}"#, parts.join(",")), false)
                }
                None => (404, r#"{"error_id":"upload.not_found"}"#.into(), false),
            }
        }
        ("DELETE", ["v1", "uploads", id]) => match s.complete.remove(*id) {
            Some(_) => (204, String::new(), false),
            None => (404, r#"{"error_id":"upload.not_found"}"#.into(), false),
        },
        ("POST", ["v1", "uploads", id, "complete"]) => {
            let Some(u) = s.uploads.get(*id) else { return (404, r#"{"error_id":"upload.not_found"}"#.into(), false) };
            let v: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
            let want = v.get("parts").and_then(|p| p.as_u64()).unwrap_or(u.len() as u64);
            let missing: Vec<String> = (1..=want).filter(|n| !u.contains_key(n)).map(|n| n.to_string()).collect();
            if !missing.is_empty() {
                return (400, format!(r#"{{"error_id":"upload.incomplete","params":{{"missing":"{}"}}}}"#, missing.join(",")), false);
            }
            let all: Vec<u8> = u.values().flatten().copied().collect();
            let id = id.to_string();
            s.uploads.remove(&id);
            let out = format!(r#"{{"id":"{id}","state":"complete","sha256":"{}","size":{}}}"#, sha(&all), all.len());
            s.complete.insert(id, all);
            (200, out, false)
        }
        _ => (404, r#"{"error_id":"route.not_found"}"#.into(), false),
    }
}
