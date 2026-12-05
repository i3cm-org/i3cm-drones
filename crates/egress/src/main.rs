//! i3cm-egress: the way out of a drone's network, and its way to the core.
//!
//! usage: i3cm-egress egress --allow NAME:PORT [--allow NAME:PORT]... [--listen ADDR]
//!        i3cm-egress relay --listen ADDR:PORT --to NAME:PORT
//!
//! `egress` (also `out`) listens on every port named in the allow list (443, 465, 993) and
//! reads the server name (SNI) from the TLS ClientHello. A connection goes on
//! only if name and port are on the list, and only to public addresses of
//! that name; TLS is not opened, nothing is read beyond the ClientHello.
//! A connection without a server name, to an IP literal or to a name that
//! resolves only to private, loopback or link-local addresses is refused, and
//! so are several server names and an encrypted ClientHello (ECH).
//!
//! `relay` passes TCP from its listening address to one target and nowhere
//! else; the target is resolved anew for each connection, so it may restart.
//!
//! Each connection gives one JSON line on stdout: time, mode, sni, port,
//! decision (`allowed` or `refused`), reason, bytesOut (towards the target),
//! bytesIn (from it), ms. Never any content.
//!
//! Exit codes: 0 only for `--version` (it serves until stopped), 1 bad
//! arguments, 2 cannot listen or a listener ended.

use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const PORTS: [u16; 3] = [443, 465, 993];
const MAX_ALLOW: usize = 30;
const MAX_CONNECTIONS: usize = 256;
/// Bytes of a ClientHello (its records with headers) read at most.
const MAX_HELLO: usize = 20 * 1024;
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// As long as the core client waits for an answer.
const IDLE_TIMEOUT: Duration = Duration::from_secs(600);
/// How often a waiting direction looks whether the other one still moves.
const TICK: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq)]
enum Mode {
    Out { allow: BTreeSet<(String, u16)>, listen: IpAddr },
    Relay { listen: SocketAddr, to: (String, u16) },
}

fn usage() -> String {
    "usage: i3cm-egress egress --allow NAME:PORT [--allow NAME:PORT]... [--listen ADDR]\n       i3cm-egress relay --listen ADDR:PORT --to NAME:PORT".into()
}

/// A full host name: labels of letters, digits and hyphens, at least two,
/// the last not numeric; no wildcard, no IP literal. Lower case.
fn host_name(s: &str) -> Option<String> {
    let s = s.strip_suffix('.').unwrap_or(s).to_ascii_lowercase();
    if s.len() > 253 || s.parse::<IpAddr>().is_ok() {
        return None;
    }
    let labels: Vec<&str> = s.split('.').collect();
    let label_ok = |l: &&str| {
        !l.is_empty() && l.len() <= 63 && !l.starts_with('-') && !l.ends_with('-') && l.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    let last = labels.last()?;
    (labels.len() >= 2 && labels.iter().all(label_ok) && last.bytes().next()?.is_ascii_lowercase()).then_some(s)
}

fn name_port(s: &str) -> Option<(String, u16)> {
    let (n, p) = s.rsplit_once(':')?;
    Some((host_name(n)?, p.parse::<u16>().ok().filter(|p| *p > 0)?))
}

fn parse_args(v: &[String]) -> Result<Mode, String> {
    let mut it = v.iter();
    let mode = it.next().ok_or_else(usage)?.clone();
    let (mut allow, mut listen, mut to) = (BTreeSet::new(), None::<String>, None::<String>);
    while let Some(k) = it.next() {
        let mut val = || it.next().cloned().ok_or_else(|| format!("{k} needs a value"));
        match k.as_str() {
            "--allow" => {
                let a = val()?;
                let (n, p) = name_port(&a).ok_or_else(|| format!("--allow {a:?}: a full host name and a port"))?;
                if !PORTS.contains(&p) {
                    return Err(format!("--allow {a:?}: only ports 443, 465 and 993"));
                }
                allow.insert((n, p));
            }
            "--listen" => listen = Some(val()?),
            "--to" => to = Some(val()?),
            "-h" | "--help" => return Err(usage()),
            x => return Err(format!("unknown argument {x:?}\n{}", usage())),
        }
    }
    match mode.as_str() {
        "egress" | "out" => {
            if to.is_some() {
                return Err("egress takes no --to".into());
            }
            if allow.is_empty() || allow.len() > MAX_ALLOW {
                return Err(format!("egress needs 1 to {MAX_ALLOW} --allow"));
            }
            let listen = match listen {
                None => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                Some(l) => l.parse().map_err(|_| format!("--listen {l:?}: an address without port"))?,
            };
            Ok(Mode::Out { allow, listen })
        }
        "relay" => {
            if !allow.is_empty() {
                return Err("relay takes no --allow".into());
            }
            let l = listen.ok_or("relay needs --listen ADDR:PORT")?;
            let listen = l.parse().map_err(|_| format!("--listen {l:?}: ADDR:PORT"))?;
            let t = to.ok_or("relay needs --to NAME:PORT")?;
            // An inner name (a container) is fine here, so no full host name is asked.
            let to = t
                .rsplit_once(':')
                .filter(|(n, _)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.'))
                .and_then(|(n, p)| Some((n.to_ascii_lowercase(), p.parse::<u16>().ok().filter(|p| *p > 0)?)))
                .ok_or_else(|| format!("--to {t:?}: NAME:PORT"))?;
            Ok(Mode::Relay { listen, to })
        }
        _ => Err(usage()),
    }
}

/// A stream read against one deadline for all reads together, so a client
/// that sends a byte now and then cannot hold the connection.
struct Deadline<'a> {
    s: &'a TcpStream,
    until: Instant,
}

impl Read for Deadline<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = self.until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.s.set_read_timeout(Some(left))?;
        (&mut &*self.s).read(buf)
    }
}

/// Reads the TLS records that carry the ClientHello; gives the bytes read
/// (to be passed on unchanged) and the server name.
fn read_hello(r: &mut impl Read) -> Result<(Vec<u8>, String), &'static str> {
    let (mut raw, mut hs) = (Vec::new(), Vec::new());
    loop {
        let mut h = [0u8; 5];
        r.read_exact(&mut h).map_err(|_| "no TLS")?;
        if h[0] != 22 || h[1] != 3 {
            return Err("no TLS handshake");
        }
        let len = u16::from_be_bytes([h[3], h[4]]) as usize;
        if len == 0 || len > 16384 || raw.len() + 5 + len > MAX_HELLO {
            return Err("ClientHello too large");
        }
        let mut frag = vec![0u8; len];
        r.read_exact(&mut frag).map_err(|_| "ClientHello cut off")?;
        raw.extend_from_slice(&h);
        raw.extend_from_slice(&frag);
        hs.extend_from_slice(&frag);
        if hs.len() >= 4 {
            if hs[0] != 1 {
                return Err("no ClientHello");
            }
            let need = 4 + (u32::from_be_bytes([0, hs[1], hs[2], hs[3]]) as usize);
            if need > MAX_HELLO {
                return Err("ClientHello too large");
            }
            if hs.len() >= need {
                let n = sni(&hs[4..need])?;
                return host_name(n).map(|n| (raw, n)).ok_or("invalid server name");
            }
        }
    }
}

/// The host name of the server_name extension of a ClientHello body, as
/// sent. Refused: no or several server_name extensions, and an encrypted
/// ClientHello (extension 0xfe0d), whose real name the proxy cannot see.
fn sni(b: &[u8]) -> Result<&str, &'static str> {
    const NONE: &str = "no server name";
    let mut p = 2 + 32; // version, random
    let skip = |p: &mut usize, w: usize| -> Option<()> {
        let n = match w {
            1 => *b.get(*p)? as usize,
            _ => u16::from_be_bytes([*b.get(*p)?, *b.get(*p + 1)?]) as usize,
        };
        *p += w + n;
        (*p <= b.len()).then_some(())
    };
    skip(&mut p, 1).ok_or(NONE)?; // session id
    skip(&mut p, 2).ok_or(NONE)?; // cipher suites
    skip(&mut p, 1).ok_or(NONE)?; // compression
    let (Some(&h), Some(&l)) = (b.get(p), b.get(p + 1)) else { return Err(NONE) };
    let end = p + 2 + u16::from_be_bytes([h, l]) as usize;
    if end > b.len() {
        return Err(NONE);
    }
    p += 2;
    let mut found = None;
    while p + 4 <= end {
        let (t, n) = (u16::from_be_bytes([b[p], b[p + 1]]), u16::from_be_bytes([b[p + 2], b[p + 3]]) as usize);
        let e = b.get(p + 4..p + 4 + n).filter(|_| p + 4 + n <= end).ok_or(NONE)?;
        match t {
            0xfe0d => return Err("encrypted ClientHello"),
            0 if found.is_some() => return Err("several server names"),
            0 => found = Some(host_entry(e).ok_or(NONE)?),
            _ => {}
        }
        p += 4 + n;
    }
    found.ok_or(NONE)
}

/// The host_name entry of a server_name_list (length, then entries of type,
/// length, name); exactly one.
fn host_entry(e: &[u8]) -> Option<&str> {
    let list = e.get(2..2 + u16::from_be_bytes([*e.first()?, *e.get(1)?]) as usize)?;
    let (mut q, mut name) = (0, None);
    while q + 3 <= list.len() {
        let l = u16::from_be_bytes([list[q + 1], list[q + 2]]) as usize;
        let n = list.get(q + 3..q + 3 + l)?;
        if list[q] == 0 {
            if name.is_some() {
                return None;
            }
            name = Some(std::str::from_utf8(n).unwrap_or("\u{fffd}"));
        }
        q += 3 + l;
    }
    name
}

/// An address on the public internet (not private, loopback, link-local,
/// shared, documentation, multicast or reserved).
fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(a) => {
            let o = a.octets();
            !(a.is_private()
                || a.is_loopback()
                || a.is_link_local()
                || a.is_broadcast()
                || a.is_documentation()
                || a.is_unspecified()
                || a.is_multicast()
                || o[0] == 0
                || o[0] >= 240
                || (o[0] == 100 && (o[1] & 0xc0) == 64)
                || (o[0] == 192 && o[1] == 0 && o[2] == 0)
                || (o[0] == 192 && o[1] == 88 && o[2] == 99)
                || (o[0] == 198 && (o[1] & 0xfe) == 18))
        }
        IpAddr::V6(a) => {
            if let Some(v4) = a.to_ipv4_mapped() {
                return public(IpAddr::V4(v4));
            }
            // Global unicast 2000::/3 only, without the special blocks 2001::/23 (Teredo and others),
            // documentation 2001:db8::/32 and 3fff::/20, 6to4 2002::/16;
            // NAT64 64:ff9b::/96 and all else lie outside 2000::/3.
            let s = a.segments();
            (s[0] & 0xe000) == 0x2000 && !(s[0] == 0x2001 && (s[1] < 0x200 || s[1] == 0x0db8)) && s[0] != 0x2002 && (s[0] & 0xfff0) != 0x3ff0
        }
    }
}

fn connect(name: &str, port: u16, only_public: bool) -> Result<TcpStream, &'static str> {
    let addrs: Vec<SocketAddr> = (name, port).to_socket_addrs().map_err(|_| "name not resolved")?.collect();
    let usable: Vec<&SocketAddr> = addrs.iter().filter(|a| !only_public || public(a.ip())).collect();
    if usable.is_empty() {
        return Err(if addrs.is_empty() { "name not resolved" } else { "no public address" });
    }
    let until = Instant::now() + CONNECT_TIMEOUT;
    let count = usable.len() as u32;
    for (i, a) in usable.into_iter().enumerate() {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        // an address that drops packets must not starve the next ones
        let share = (left / (count - i as u32)).max(Duration::from_secs(2)).min(left);
        if let Ok(t) = TcpStream::connect_timeout(a, share) {
            return Ok(t);
        }
    }
    Err("target not reachable")
}

/// Copies both ways until both sides are done, or until neither has moved
/// for the idle time; gives the bytes towards the target and from it. A
/// silent direction does not end a busy one.
fn pump(client: TcpStream, target: TcpStream) -> (u64, u64) {
    let started = Instant::now();
    let last = Arc::new(AtomicU64::new(0));
    for s in [&client, &target] {
        let _ = s.set_read_timeout(Some(TICK));
        let _ = s.set_write_timeout(Some(IDLE_TIMEOUT));
        let _ = s.set_nodelay(true);
    }
    let one_way = |mut from: TcpStream, mut to: TcpStream| {
        let last = last.clone();
        std::thread::Builder::new().spawn(move || {
            let mut n = 0u64;
            let mut buf = vec![0u8; 16 * 1024];
            loop {
                match from.read(&mut buf) {
                    Ok(0) => {
                        // A real end: pass the half-close on.
                        let _ = to.shutdown(Shutdown::Write);
                        break;
                    }
                    Ok(k) => {
                        if to.write_all(&buf[..k]).is_err() {
                            let _ = from.shutdown(Shutdown::Both);
                            let _ = to.shutdown(Shutdown::Both);
                            break;
                        }
                        n += k as u64;
                        last.store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
                    }
                    Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted) => {
                        let idle = (started.elapsed().as_millis() as u64).saturating_sub(last.load(Ordering::Relaxed));
                        if idle >= IDLE_TIMEOUT.as_millis() as u64 {
                            let _ = from.shutdown(Shutdown::Both);
                            let _ = to.shutdown(Shutdown::Both);
                            break;
                        }
                    }
                    Err(_) => {
                        let _ = from.shutdown(Shutdown::Both);
                        let _ = to.shutdown(Shutdown::Both);
                        break;
                    }
                }
            }
            n
        })
    };
    let (Ok(c2), Ok(t2)) = (client.try_clone(), target.try_clone()) else {
        return (0, 0);
    };
    let (c3, t3) = (c2.try_clone(), t2.try_clone());
    let up = one_way(client, target);
    let down = one_way(t2, c2);
    if up.is_err() || down.is_err() {
        // no way back (or forth): close rather than run one way
        for s in [c3, t3].into_iter().flatten() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
    let join = |h: io::Result<std::thread::JoinHandle<u64>>| h.ok().and_then(|h| h.join().ok()).unwrap_or(0);
    (join(up), join(down))
}

fn now_utc() -> String {
    let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let s = t.as_secs() as i64;
    let (days, rem) = (s.div_euclid(86400), s.rem_euclid(86400));
    // Civil from days (Howard Hinnant).
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", rem / 3600, rem % 3600 / 60, rem % 60, t.subsec_millis())
}

struct Line<'a> {
    mode: &'a str,
    sni: Option<&'a str>,
    port: u16,
    refused: Option<&'a str>,
    bytes: (u64, u64),
    started: Instant,
}

fn log(l: &Line) {
    let v = serde_json::json!({
        "time": now_utc(), "mode": l.mode, "sni": l.sni, "port": l.port,
        "decision": if l.refused.is_some() { "refused" } else { "allowed" }, "reason": l.refused,
        "bytesOut": l.bytes.0, "bytesIn": l.bytes.1, "ms": l.started.elapsed().as_millis() as u64,
    });
    let mut o = io::stdout().lock();
    let _ = writeln!(o, "{v}");
    let _ = o.flush();
}

fn serve_out(c: TcpStream, port: u16, allow: &BTreeSet<(String, u16)>) {
    let started = Instant::now();
    let read = read_hello(&mut Deadline { s: &c, until: started + HELLO_TIMEOUT });
    let (hello, name) = match read {
        Ok(x) => x,
        Err(e) => return log(&Line { mode: "egress", sni: None, port, refused: Some(e), bytes: (0, 0), started }),
    };
    let line = |refused, bytes| log(&Line { mode: "egress", sni: Some(&name), port, refused, bytes, started });
    if !allow.contains(&(name.clone(), port)) {
        return line(Some("not allowed"), (0, 0));
    }
    let mut t = match connect(&name, port, true) {
        Ok(t) if t.set_write_timeout(Some(IDLE_TIMEOUT)).is_err() => return line(Some("target not reachable"), (0, 0)),
        Ok(t) => t,
        Err(e) => return line(Some(e), (0, 0)),
    };
    if t.write_all(&hello).is_err() {
        return line(Some("target closed"), (0, 0));
    }
    let (up, down) = pump(c, t);
    line(None, (up + hello.len() as u64, down));
}

fn serve_relay(c: TcpStream, to: &(String, u16)) {
    let started = Instant::now();
    let line = |refused, bytes| log(&Line { mode: "relay", sni: None, port: to.1, refused, bytes, started });
    match connect(&to.0, to.1, false) {
        Ok(t) => line(None, pump(c, t)),
        Err(e) => line(Some(e), (0, 0)),
    }
}

/// Gives a slot back however the connection ends.
struct Slot(Arc<AtomicUsize>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Logs a refusal at the limit at most once a second.
fn log_limit(port: u16) {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    if LAST.swap(now, Ordering::Relaxed) != now {
        log(&Line { mode: "limit", sni: None, port, refused: Some("too many connections"), bytes: (0, 0), started: Instant::now() });
    }
}

fn accept_loop(l: TcpListener, live: Arc<AtomicUsize>, serve: Arc<dyn Fn(TcpStream, u16) + Send + Sync>) {
    let port = l.local_addr().map(|a| a.port()).unwrap_or(0);
    for c in l.incoming() {
        let Ok(c) = c else {
            // e.g. out of file descriptors: do not spin
            std::thread::sleep(Duration::from_millis(100));
            continue;
        };
        if live.fetch_add(1, Ordering::SeqCst) >= MAX_CONNECTIONS {
            live.fetch_sub(1, Ordering::SeqCst);
            log_limit(port);
            continue;
        }
        let slot = Slot(live.clone());
        let serve = serve.clone();
        if std::thread::Builder::new()
            .spawn(move || {
                let _slot = slot;
                serve(c, port);
            })
            .is_err()
        {
            log_limit(port);
        }
    }
}

extern "C" fn on_term(sig: libc::c_int) {
    // As PID 1 a signal without a handler is ignored; end at once.
    unsafe { libc::_exit(128 + sig) }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("--version") {
        println!("i3cm-egress {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let mode = parse_args(&args).unwrap_or_else(|e| {
        eprintln!("i3cm-egress: {e}");
        std::process::exit(1)
    });
    // Four descriptors per connection (two sockets, two clones).
    unsafe {
        let mut r = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut r) == 0 && r.rlim_cur < r.rlim_max {
            r.rlim_cur = r.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &r);
        }
        libc::signal(libc::SIGTERM, on_term as *const () as libc::sighandler_t);
        libc::signal(libc::SIGINT, on_term as *const () as libc::sighandler_t);
    }
    let bind = |a: SocketAddr| {
        TcpListener::bind(a).unwrap_or_else(|e| {
            eprintln!("i3cm-egress: cannot listen on {a}: {e}");
            std::process::exit(2)
        })
    };
    let live = Arc::new(AtomicUsize::new(0));
    let (ended, any_end) = std::sync::mpsc::channel::<()>();
    let mut threads = Vec::new();
    match mode {
        Mode::Out { allow, listen } => {
            let ports: BTreeSet<u16> = allow.iter().map(|(_, p)| *p).collect();
            let allow = Arc::new(allow);
            for p in ports {
                let l = bind(SocketAddr::new(listen, p));
                let allow = allow.clone();
                let serve: Arc<dyn Fn(TcpStream, u16) + Send + Sync> = Arc::new(move |c, port| serve_out(c, port, &allow));
                let (live, ended) = (live.clone(), ended.clone());
                threads.push(std::thread::spawn(move || {
                    accept_loop(l, live, serve);
                    let _ = ended.send(());
                }));
            }
        }
        Mode::Relay { listen, to } => {
            let l = bind(listen);
            let serve: Arc<dyn Fn(TcpStream, u16) + Send + Sync> = Arc::new(move |c, _| serve_relay(c, &to));
            let ended = ended.clone();
            threads.push(std::thread::spawn(move || {
                accept_loop(l, live, serve);
                let _ = ended.send(());
            }));
        }
    }
    drop(ended);
    // A listener that ends (or panics, dropping its sender) ends the program.
    let _ = any_end.recv();
    eprintln!("i3cm-egress: a listener ended");
    std::process::exit(2);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &str) -> Vec<String> {
        s.split_whitespace().map(String::from).collect()
    }

    /// A ClientHello with the given server name (or none), as TLS records of
    /// at most `frag` bytes each.
    fn hello(name: Option<&str>, frag: usize) -> Vec<u8> {
        hello_with(name, &[], frag)
    }

    /// The same with further extensions after the server name.
    fn hello_with(name: Option<&str>, extra: &[(u16, &[u8])], frag: usize) -> Vec<u8> {
        let mut body = vec![3, 3];
        body.extend([7u8; 32]);
        body.push(0); // session id
        body.extend([0, 2, 0x13, 0x01]); // one cipher suite
        body.extend([1, 0]); // null compression
        let mut ext = Vec::new();
        ext.extend([0x00, 0x0b, 0, 2, 1, 0]); // ec_point_formats, before the name
        if let Some(n) = name {
            let n = n.as_bytes();
            let mut list = vec![0u8];
            list.extend((n.len() as u16).to_be_bytes());
            list.extend(n);
            let mut sn = (list.len() as u16).to_be_bytes().to_vec();
            sn.extend(list);
            ext.extend([0, 0]);
            ext.extend((sn.len() as u16).to_be_bytes());
            ext.extend(sn);
        }
        for (t, e) in extra {
            ext.extend(t.to_be_bytes());
            ext.extend((e.len() as u16).to_be_bytes());
            ext.extend(*e);
        }
        body.extend((ext.len() as u16).to_be_bytes());
        body.extend(ext);
        let mut hs = vec![1];
        hs.extend(&(body.len() as u32).to_be_bytes()[1..]);
        hs.extend(body);
        let mut out = Vec::new();
        for c in hs.chunks(frag) {
            out.extend([22, 3, 1]);
            out.extend((c.len() as u16).to_be_bytes());
            out.extend(c);
        }
        out
    }

    #[test]
    fn the_server_name_is_read_from_the_client_hello() {
        let h = hello(Some("SMTP.Example.org"), 16384);
        let (raw, name) = read_hello(&mut &h[..]).unwrap();
        assert_eq!((raw, name.as_str()), (h.clone(), "smtp.example.org"));
        let h = hello(Some("imap.example.org"), 7);
        assert_eq!(read_hello(&mut &h[..]).unwrap().1, "imap.example.org", "split over records");
        assert_eq!(read_hello(&mut &hello(None, 16384)[..]), Err("no server name"));
        assert_eq!(read_hello(&mut &hello(Some("192.0.2.1"), 16384)[..]), Err("invalid server name"));
        assert_eq!(read_hello(&mut &hello(Some("*.example.org"), 16384)[..]), Err("invalid server name"));
        assert_eq!(read_hello(&mut &b"EHLO x\r\n"[..]), Err("no TLS handshake"));
        assert_eq!(read_hello(&mut &hello_with(Some("imap.example.org"), &[(0xfe0d, &[0, 1, 2])], 16384)[..]), Err("encrypted ClientHello"));
        let mut sn = vec![0, 19, 0, 0, 16];
        sn.extend(b"evil.example.org");
        assert_eq!(read_hello(&mut &hello_with(Some("imap.example.org"), &[(0, &sn)], 16384)[..]), Err("several server names"));
        let h = hello(Some("imap.example.org"), 16384);
        assert_eq!(read_hello(&mut &h[..h.len() - 1]), Err("ClientHello cut off"));
    }

    #[test]
    fn an_endless_hello_is_cut_off() {
        let mut h = vec![22, 3, 1, 0x40, 0x00, 1, 0xff, 0xff, 0xff];
        h.extend(vec![0u8; 0x4000 - 4]);
        let mut more = h.clone();
        for _ in 0..2 {
            more.extend([22, 3, 1, 0x40, 0x00]);
            more.extend(vec![0u8; 0x4000]);
        }
        assert_eq!(read_hello(&mut &more[..]), Err("ClientHello too large"));
    }

    #[test]
    fn arguments() {
        assert!(parse_args(&v("egress --allow smtp.example.org:465")).is_ok());
        let m = parse_args(&v("out --allow smtp.example.org:465 --allow IMAP.example.org.:993")).unwrap();
        let Mode::Out { allow, listen } = m else { panic!() };
        assert_eq!(allow.into_iter().collect::<Vec<_>>(), vec![("imap.example.org".into(), 993), ("smtp.example.org".into(), 465)]);
        assert_eq!(listen, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        for bad in ["out", "out --allow smtp.example.org:587", "out --allow 192.0.2.1:443", "out --allow *.example.org:443", "out --allow localhost:443", "out --allow a.b:443 --to k:1", "relay --listen 0.0.0.0:8480", "relay --to kern:8480", "relay --listen 0.0.0.0:8480 --to kern:0", "relay --listen x --to kern:8480", "other"] {
            assert!(parse_args(&v(bad)).is_err(), "{bad}");
        }
        let many: String = (0..31).map(|i| format!(" --allow h{i}.example.org:443")).collect();
        assert!(parse_args(&v(&format!("out{many}"))).is_err());
        assert_eq!(parse_args(&v("relay --listen 0.0.0.0:8480 --to kern:8480")).unwrap(), Mode::Relay { listen: "0.0.0.0:8480".parse().unwrap(), to: ("kern".into(), 8480) });
    }

    #[test]
    fn only_public_addresses() {
        for a in ["10.1.2.3", "172.16.0.1", "192.168.1.243", "127.0.0.1", "169.254.1.1", "100.64.0.1", "0.0.0.0", "198.18.0.1", "192.0.2.5", "192.88.99.1", "::1", "fd00::1", "fe80::1", "::ffff:10.0.0.1", "2001:db8::1", "64:ff9b::a9fe:a9fe", "2002:a9fe:a9fe::1", "2001:0:4136:e378::1", "fec0::1", "100::1", "::a9fe:a9fe", "3fff::1", "2001:2::1", "2001:10::1"] {
            assert!(!public(a.parse().unwrap()), "{a}");
        }
        for a in ["1.1.1.1", "185.199.108.153", "2a00:1450:4001:80b::200e", "::ffff:8.8.8.8"] {
            assert!(public(a.parse().unwrap()), "{a}");
        }
    }

    #[test]
    fn a_slow_client_hello_meets_one_deadline() {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let a = l.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let mut c = TcpStream::connect(a).unwrap();
            for b in hello(Some("imap.example.org"), 16384) {
                if c.write_all(&[b]).is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        let (s, _) = l.accept().unwrap();
        let t = Instant::now();
        let r = read_hello(&mut Deadline { s: &s, until: Instant::now() + Duration::from_millis(500) });
        assert!(r.is_err() && t.elapsed() < Duration::from_secs(2));
        drop(s);
        h.join().unwrap();
    }

    #[test]
    fn a_silent_direction_does_not_end_a_busy_one() {
        // the client sends one request, then only reads a reply that comes in pieces
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        let ta = target.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut s, _) = target.accept().unwrap();
            let mut b = [0u8; 1];
            s.read_exact(&mut b).unwrap();
            for _ in 0..3 {
                std::thread::sleep(Duration::from_millis(300));
                s.write_all(b"x").unwrap();
            }
        });
        let front = TcpListener::bind("127.0.0.1:0").unwrap();
        let fa = front.local_addr().unwrap();
        std::thread::spawn(move || {
            let (c, _) = front.accept().unwrap();
            pump(c, TcpStream::connect(ta).unwrap());
        });
        let mut c = TcpStream::connect(fa).unwrap();
        c.write_all(b"q").unwrap();
        c.shutdown(Shutdown::Write).unwrap();
        let mut got = Vec::new();
        c.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"xxx", "a half-close of the client keeps the reply coming");
    }

    #[test]
    fn the_relay_passes_both_ways() {
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        let tp = target.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut s, _) = target.accept().unwrap();
            let mut b = [0u8; 4];
            s.read_exact(&mut b).unwrap();
            s.write_all(&[b[0] + 1, b[1] + 1, b[2] + 1, b[3] + 1]).unwrap();
        });
        let front = TcpListener::bind("127.0.0.1:0").unwrap();
        let fa = front.local_addr().unwrap();
        let to = ("localhost".to_string(), tp);
        std::thread::spawn(move || {
            let (c, _) = front.accept().unwrap();
            serve_relay(c, &to);
        });
        let mut c = TcpStream::connect(fa).unwrap();
        c.write_all(&[1, 2, 3, 4]).unwrap();
        let mut b = [0u8; 4];
        c.read_exact(&mut b).unwrap();
        assert_eq!(b, [2, 3, 4, 5]);
    }

    #[test]
    fn out_refuses_names_off_the_list_and_private_targets() {
        let allow: BTreeSet<(String, u16)> = [("localhost.example.org".to_string(), 443)].into();
        for (name, port) in [("other.example.org", 443), ("localhost.example.org", 465)] {
            let front = TcpListener::bind("127.0.0.1:0").unwrap();
            let fa = front.local_addr().unwrap();
            let a = allow.clone();
            let h = std::thread::spawn(move || {
                let (c, _) = front.accept().unwrap();
                serve_out(c, port, &a);
            });
            let mut c = TcpStream::connect(fa).unwrap();
            c.write_all(&hello(Some(name), 16384)).unwrap();
            let mut b = Vec::new();
            let _ = c.read_to_end(&mut b);
            h.join().unwrap();
            assert!(b.is_empty(), "nothing comes back from a refused name");
        }
        assert_eq!(connect("localhost", 443, true).unwrap_err(), "no public address");
    }
}
