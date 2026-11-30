//! Port B: a raw TCP port that takes one file per connection and answers,
//! in the same connection, with an id. The spool keeps uploads until
//! `place` moves them; unplaced uploads expire.
//!
//! Protocol: the client sends the file bytes and half-closes its side
//! (`nc -N host port < file`). The runner answers with one line
//! `<id> <size> <sha256>\n` and closes. On failure the line starts with
//! `ERR `.

use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, SystemTime};

pub struct Spool {
    pub dir: PathBuf,
}

impl Spool {
    pub fn new(dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        // Tasks run as other UIDs and never see what others uploaded.
        crate::isolate::close(&dir)?;
        Ok(Spool { dir })
    }

    fn new_id() -> String {
        let mut b = [0u8; 12];
        if let Ok(mut f) = File::open("/dev/urandom") {
            let _ = f.read_exact(&mut b);
        }
        let mut s = String::from("f");
        for x in b {
            s.push_str(&format!("{x:02x}"));
        }
        s
    }

    pub fn valid_id(id: &str) -> bool {
        id.len() == 25 && id.starts_with('f') && id[1..].bytes().all(|c| c.is_ascii_hexdigit())
    }

    /// Stores everything from `src` under a new id.
    pub fn receive<R: Read>(&self, mut src: R) -> io::Result<(String, u64, String)> {
        let id = Self::new_id();
        let part = self.dir.join(format!(".{id}.part"));
        let mut f = File::create(&part)?;
        let mut h = Sha256::new();
        let mut buf = vec![0u8; 256 * 1024];
        let mut size = 0u64;
        loop {
            let n = match src.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    let _ = fs::remove_file(&part);
                    return Err(e);
                }
            };
            h.update(&buf[..n]);
            f.write_all(&buf[..n])?;
            size += n as u64;
        }
        f.sync_all()?;
        fs::rename(&part, self.dir.join(&id))?;
        let digest: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
        Ok((id, size, digest))
    }

    /// Moves an upload to `dest`, creating parent directories.
    pub fn place(&self, id: &str, dest: &Path) -> io::Result<u64> {
        if !Self::valid_id(id) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "malformed id"));
        }
        let src = self.dir.join(id);
        let size = fs::metadata(&src)?.len();
        if let Some(p) = dest.parent() {
            crate::isolate::create_dirs(p)?;
        }
        if fs::rename(&src, dest).is_err() {
            fs::copy(&src, dest)?;
            fs::remove_file(&src)?;
        }
        // Until a task gets the directory, only root reads what lies there.
        crate::isolate::close_file(dest)?;
        Ok(size)
    }

    /// Removes uploads older than `ttl`.
    pub fn expire(&self, ttl: Duration) {
        let Ok(rd) = fs::read_dir(&self.dir) else { return };
        let now = SystemTime::now();
        for e in rd.flatten() {
            let old = e
                .metadata()
                .and_then(|m| m.modified())
                .map(|t| now.duration_since(t).unwrap_or_default() > ttl)
                .unwrap_or(false);
            if old {
                let _ = fs::remove_file(e.path());
            }
        }
    }
}

fn handle(spool: &Spool, mut s: TcpStream) {
    let _ = s.set_read_timeout(Some(Duration::from_secs(300)));
    let line = match spool.receive(&mut s) {
        Ok((id, size, sha)) => format!("{id} {size} {sha}\n"),
        Err(e) => format!("ERR {e}\n"),
    };
    let _ = s.write_all(line.as_bytes());
    let _ = s.shutdown(Shutdown::Both);
}

pub fn serve(listener: TcpListener, spool: std::sync::Arc<Spool>) {
    for conn in listener.incoming() {
        match conn {
            Ok(s) => {
                let sp = spool.clone();
                thread::spawn(move || handle(&sp, s));
            }
            Err(e) => eprintln!("i3cm-runner: raw accept: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn tmp(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("i3cm-runner-{name}-{}", std::process::id()))
    }

    #[test]
    fn upload_over_tcp_then_place() {
        let spool = Arc::new(Spool::new(tmp("spool")).unwrap());
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        let sp = spool.clone();
        thread::spawn(move || serve(l, sp));

        let payload: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        let mut c = TcpStream::connect(addr).unwrap();
        c.write_all(&payload).unwrap();
        c.shutdown(Shutdown::Write).unwrap();
        let mut answer = String::new();
        c.read_to_string(&mut answer).unwrap();
        let parts: Vec<&str> = answer.trim().split(' ').collect();
        assert_eq!(parts.len(), 3, "{answer}");
        assert!(Spool::valid_id(parts[0]));
        assert_eq!(parts[1], "3000000");
        let want: String = Sha256::digest(&payload).iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(parts[2], want);

        let dest = tmp("work").join("in/doc.pdf");
        assert_eq!(spool.place(parts[0], &dest).unwrap(), 3_000_000);
        assert_eq!(fs::read(&dest).unwrap(), payload);
        assert!(spool.place(parts[0], &dest).is_err(), "an id is used once");
        let _ = fs::remove_dir_all(tmp("work"));
        let _ = fs::remove_dir_all(tmp("spool"));
    }

    #[test]
    fn rejects_malformed_ids() {
        let spool = Spool::new(tmp("spool2")).unwrap();
        assert!(spool.place("../etc/passwd", Path::new("/tmp/x")).is_err());
        let _ = fs::remove_dir_all(tmp("spool2"));
    }
}
