//! Isolation per task. When the runner runs as root (the default in its
//! container), every task gets a fresh UID of its own: its working directory
//! is chowned to that UID with mode 700 and the command runs under it with
//! `no_new_privs`. So a tool that reads files it was not given (TeX's
//! `\input`, an office macro, a crafted PDF) sees neither the spool, nor the
//! working directories of other tasks, nor what an earlier task left behind.
//! Files everybody may read (`/etc/passwd`, the tool itself) stay readable.
//!
//! Without root, or with `I3CM_RUNNER_ISOLATE=0`, tasks run as the runner's
//! own user as before (the runner warns at start).

use std::io;
use std::os::unix::fs::{lchown, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};

/// First UID handed to tasks and how many follow before it wraps. Below
/// 65 536, because a container in a user namespace (LXC, rootless Docker)
/// often maps no more; `I3CM_RUNNER_UID_BASE` moves the range.
pub const UID_BASE: u32 = 40_000;
pub const UID_SPAN: u32 = 20_000;

static NEXT: AtomicU32 = AtomicU32::new(0);

fn base() -> u32 {
    std::env::var("I3CM_RUNNER_UID_BASE").ok().and_then(|v| v.parse().ok()).unwrap_or(UID_BASE)
}

pub fn enabled() -> bool {
    // SAFETY: plain syscall without arguments.
    let root = unsafe { libc::geteuid() } == 0;
    root && std::env::var("I3CM_RUNNER_ISOLATE").map(|v| v != "0").unwrap_or(true)
}

/// A UID no task got in this run so far (until the span wraps).
pub fn next_uid() -> u32 {
    base() + NEXT.fetch_add(1, Ordering::Relaxed) % UID_SPAN
}

/// Gives the tree below `dir` to `uid` and closes `dir` to everybody else.
pub fn prepare(dir: &Path, uid: u32) -> io::Result<()> {
    fn walk(p: &Path, uid: u32) -> io::Result<()> {
        lchown(p, Some(uid), Some(uid))?;
        let meta = std::fs::symlink_metadata(p)?;
        if meta.is_dir() {
            for e in std::fs::read_dir(p)? {
                walk(&e?.path(), uid)?;
            }
        }
        Ok(())
    }
    walk(dir, uid)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
}

/// Runs the command as `uid` (supplementary groups dropped) with
/// `no_new_privs`, so setuid programs cannot lift it again.
pub fn apply(cmd: &mut Command, uid: u32) {
    cmd.uid(uid).gid(uid);
    // SAFETY: only async-signal-safe calls between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// Closes a directory of the runner itself (the spool) to tasks.
pub fn close(dir: &Path) -> io::Result<()> {
    if enabled() {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Creates the directories of a path; with isolation each new one is root's
/// with mode 700, so nothing placed there is seen before its task runs.
pub fn create_dirs(dir: &Path) -> io::Result<()> {
    if !enabled() {
        return std::fs::create_dir_all(dir);
    }
    let mut missing = Vec::new();
    let mut p = dir;
    while !p.exists() {
        missing.push(p.to_path_buf());
        match p.parent() {
            Some(q) => p = q,
            None => break,
        }
    }
    for d in missing.iter().rev() {
        std::fs::create_dir(d).or_else(|e| if e.kind() == io::ErrorKind::AlreadyExists { Ok(()) } else { Err(e) })?;
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// A placed file: root's with mode 600 until its task gets it.
pub fn close_file(f: &Path) -> io::Result<()> {
    if enabled() {
        std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}
