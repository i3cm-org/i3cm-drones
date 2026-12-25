//! A stop (SIGTERM) gives back the locks the drone holds before it ends.

use i3cm_core_client::mock::Mock;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const OBJECT: &str = "0f5e2b8a-6a3c-4c1e-9d2b-7f1a2b3c4d5e";

/// Starts a job drone against `m`, sends it SIGTERM while it waits for its
/// job's input (the lock in hand) and `again` after that, if given; how it
/// ended, its stderr and how long it took from the start.
fn stopped(m: &Mock, name: &str, again: Option<Duration>) -> (std::process::ExitStatus, String, Duration) {
    let grant = format!(r#"{{"lock": "LSTOP", "mode": "write", "objects": ["{OBJECT}"], "expires": "t"}}"#);
    m.answer("POST /v1/locks", 200, &grant, false);
    m.answer("POST /v1/locks/LSTOP/refresh", 200, "{}", false);
    m.answer("POST /v1/modules/tpl/ops/jobInput", 200, r#"{"worker": "tnef", "inputs": []}"#, false);
    // Nothing would release the lock before the input's answer.
    let pid = Arc::new(AtomicI32::new(0));
    let p = pid.clone();
    m.before("POST /v1/modules/tpl/ops/jobInput", move || {
        // The drone's pid, never 0 (that would signal this test's group).
        let t0 = Instant::now();
        let pid = loop {
            match p.load(Ordering::SeqCst) {
                0 if t0.elapsed() < Duration::from_secs(10) => std::thread::sleep(Duration::from_millis(5)),
                0 => return,
                pid => break pid,
            }
        };
        // SAFETY: signals to the drone started by this test.
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
        if let Some(d) = again {
            std::thread::sleep(d);
            // SAFETY: as above.
            unsafe {
                libc::kill(pid, libc::SIGTERM);
            }
        }
        std::thread::sleep(Duration::from_secs(30));
    });
    let dir = std::env::temp_dir().join(format!("drone-stop-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let token = dir.join("token");
    std::fs::write(&token, "t\n").unwrap();
    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
    let t0 = Instant::now();
    let mut child = Command::new(env!("CARGO_BIN_EXE_i3cm-drone"))
        .args(["--mode", "job", "--worker", "tnef", "--filter", "@tpl:open", "--input-op", "tpl:jobInput", "--done-op", "tpl:store", "--fail-op", "tpl:fail", "--max-minutes", "1"])
        .arg("--core")
        .arg(m.base())
        .arg("--token-file")
        .arg(&token)
        .arg("--out")
        .arg(dir.join("out"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    pid.store(child.id() as i32, Ordering::SeqCst);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        if t0.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the drone did not end; log: {:?}", m.log());
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let took = t0.elapsed();
    let mut err = String::new();
    let _ = std::io::Read::read_to_string(child.stderr.as_mut().unwrap(), &mut err);
    let _ = std::fs::remove_dir_all(&dir);
    (status, err, took)
}

fn deletes(m: &Mock) -> usize {
    m.log().into_iter().filter(|l| l.starts_with("DELETE /v1/locks/LSTOP")).count()
}

#[test]
fn sigterm_releases_the_locks_held_and_ends_with_143() {
    let m = Mock::start();
    m.answer("DELETE /v1/locks/LSTOP", 200, "{}", false);
    let (status, err, took) = stopped(&m, "release", None);
    assert_eq!((status.code(), status.signal()), (Some(143), None), "{err}");
    assert_eq!(deletes(&m), 1, "the lock released once; {err}; {:?}", m.log());
    assert!(err.contains("locks released 1"), "{err}");
    assert!(took < Duration::from_secs(10), "within the stop's grace");
}

#[test]
fn a_second_signal_ends_a_stop_that_waits_for_the_core() {
    let m = Mock::start();
    m.answer("DELETE /v1/locks/LSTOP", 200, "{}", false);
    // the core does not answer the release
    m.before("DELETE /v1/locks/LSTOP", || std::thread::sleep(Duration::from_secs(30)));
    let (status, err, took) = stopped(&m, "again", Some(Duration::from_millis(300)));
    assert_eq!((status.code(), status.signal()), (Some(143), None), "{err}");
    // the first signal waited for the release, the second ended the stop
    assert!(took >= Duration::from_millis(300) && took < Duration::from_secs(4), "ended by the second signal, not the grace: {took:?}");
    // the mock logs a request after its hook: the release hangs unlogged
    assert_eq!(deletes(&m), 0);
}
