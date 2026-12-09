//! The bearer token of drones and importers while they run.
//!
//! [`Client`] wraps the kernel's client (`i3cm_core_client::Client`, reached
//! through `Deref`) and adds what a long-running program needs when its
//! token is replaced underneath it:
//!
//! * **A timer of its own.** A thread reads the token file again every
//!   [`TICK`] (`I3CM_TOKEN_TICK`, seconds), independent of the work. A new
//!   token is taken at once and confirmed with `GET /v1/drones/me`; while the
//!   change is undecided the confirmation is repeated on every tick. Work
//!   requests confirm nothing: uploads carry the upload token, so a busy
//!   program would otherwise never confirm.
//! * **The previous token in reserve.** The kernel's client holds the
//!   previous token until the new one is confirmed and goes back to it when
//!   the core refuses the new one; a refused token is not taken again while
//!   the file still holds it.
//! * **Recovery on a refused token.** A call refused with 401
//!   `auth.invalid_token`, `auth.revoked_token` or `auth.expired_token` is
//!   repeated once when another thread changed the token meanwhile; else a
//!   pending change is decided first and the call repeated; only then is the
//!   file read again. A pending change that cannot be decided (the core not
//!   reachable, an answer that may come from a relay) ends the call as an
//!   infrastructure error and leaves the decision to the timer.
//! * **A wait before the end.** When no token is accepted and the file
//!   holds nothing new, one thread reads the file again after 1, 2, 4, 8 and
//!   then every 15 s, for at most [`WAIT`] (`I3CM_TOKEN_WAIT`, seconds), while
//!   the other calls wait for its outcome (no new work, no lock renewals).
//!   `auth.invalid_token` waits only during a token change (a previous token
//!   held, or a new one taken from the file in the last 10 minutes);
//!   otherwise it is handed on at once, as before. After the wait the call
//!   gets its refusal, [`no_token`] turns true and the program ends with
//!   [`EXIT_NO_TOKEN`].
//!
//! Upload-token refusals (`upload.*`) are the kernel client's own business
//! and change nothing here. Log lines name every change, confirmation and
//! roll-back, never a token.

use i3cm_core_client::{is_token_refusal, Error, Events, Granted, Reload, Reply, TokenCheck, Uploaded, WorkerPackage};
use serde_json::Value;
use std::fmt;
use std::io::Write;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How often the timer reads the token file.
pub const TICK: Duration = Duration::from_secs(60);
/// How long one thread waits for a new token file before the program ends.
pub const WAIT: Duration = Duration::from_secs(120);
/// The first pause of that wait; the pauses are 1, 2, 4, 8 and then 15 times it.
pub const PAUSE: Duration = Duration::from_secs(1);
/// A token taken from the file this recently still counts as a change:
/// `auth.invalid_token` then waits for the file like a revoked token.
pub const CHANGE_WINDOW: Duration = Duration::from_secs(600);
/// Repeated failures (confirmation, unreadable file) are logged at most this often.
const LOG_EVERY: Duration = Duration::from_secs(600);
/// Exit code of a program for which no token is accepted any more.
pub const EXIT_NO_TOKEN: i32 = 4;

static NO_TOKEN: AtomicBool = AtomicBool::new(false);

/// Whether a client of this process found no token accepted any more (the
/// program should end with [`EXIT_NO_TOKEN`]).
pub fn no_token() -> bool {
    NO_TOKEN.load(Ordering::Relaxed)
}

type Core = i3cm_core_client::Client;

/// Tick, wait and the program's name for log lines.
#[derive(Debug, Clone)]
pub struct Settings {
    pub tick: Duration,
    pub wait: Duration,
    pub pause: Duration,
    pub who: String,
}

impl Settings {
    /// [`TICK`] and [`WAIT`], or `I3CM_TOKEN_TICK` and `I3CM_TOKEN_WAIT`
    /// (whole seconds; the tick at least 1); the name of the program from argv.
    pub fn from_env() -> Settings {
        let secs = |k: &str| std::env::var(k).ok().and_then(|v| v.trim().parse::<u64>().ok());
        let who = std::env::args().next().and_then(|a| Path::new(&a).file_name().map(|n| n.to_string_lossy().into_owned())).unwrap_or_else(|| "i3cm".into());
        Settings {
            tick: secs("I3CM_TOKEN_TICK").map(|s| Duration::from_secs(s.max(1))).unwrap_or(TICK),
            wait: secs("I3CM_TOKEN_WAIT").map(Duration::from_secs).unwrap_or(WAIT),
            pause: PAUSE,
            who,
        }
    }

    /// The pause after `n` reads while waiting for the file.
    fn pause_after(&self, n: u32) -> Duration {
        self.pause * [1, 2, 4, 8].get(n as usize).copied().unwrap_or(15)
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// The token file and what the program knows about its changes; shared by
/// all clones of a [`Client`].
struct Watch {
    path: PathBuf,
    set: Settings,
    /// When a token was last taken from the file.
    taken_at: Mutex<Option<Instant>>,
    /// Held by the one thread that reads the file after a refusal.
    one_reads: Mutex<()>,
    /// That thread waits for a new file: other calls wait for its outcome.
    waiting: AtomicBool,
    /// No token is accepted any more.
    dead: AtomicBool,
    timer: std::sync::Once,
    /// Last log line of a failed confirmation and of an unusable file.
    quiet: Mutex<[Option<Instant>; 2]>,
    /// The log lines, for the tests (bounded).
    said: Mutex<Vec<String>>,
}

const CONFIRM: usize = 0;
const FILE: usize = 1;

impl Watch {
    fn say(&self, msg: &str) {
        eprintln!("{}: token: {msg}", self.set.who);
        let mut s = lock(&self.said);
        if s.len() < 1000 {
            s.push(msg.to_string());
        }
    }

    /// Logs at most once per [`LOG_EVERY`] for `slot`.
    fn say_seldom(&self, slot: usize, msg: &str) {
        let due = {
            let mut q = lock(&self.quiet);
            let due = q[slot].is_none_or(|t| t.elapsed() >= LOG_EVERY);
            if due {
                q[slot] = Some(Instant::now());
            }
            due
        };
        if due {
            self.say(msg);
        }
    }

    fn changed_recently(&self) -> bool {
        lock(&self.taken_at).is_some_and(|t| t.elapsed() < CHANGE_WINDOW)
    }

    /// Reads the token file; true when a new token was taken.
    fn read_file(&self, c: &Core) -> bool {
        match c.reload_token_file(&self.path) {
            Ok(Reload::Taken) => {
                *lock(&self.taken_at) = Some(Instant::now());
                self.say(&format!("took a new token from the token file (change {})", c.token_generation()));
                true
            }
            Ok(Reload::Unchanged) | Ok(Reload::Refused) => false,
            Err(e) => {
                self.say_seldom(FILE, &format!("token file not usable ({e}); going on with the current token"));
                false
            }
        }
    }

    /// Decides a pending change with `confirm_token`. `again`: a work thread
    /// asks once more after `Superseded` (up to three times); the timer
    /// leaves it to its next tick.
    fn confirm(&self, c: &Core, again: bool) -> Result<TokenCheck, Error> {
        let mut n = 0;
        loop {
            if !c.token_pending() {
                return Ok(TokenCheck::Confirmed);
            }
            match c.confirm_token() {
                Ok(TokenCheck::Confirmed) => {
                    lock(&self.quiet)[CONFIRM] = None;
                    self.say(&format!("new token confirmed, the previous one dropped (change {})", c.token_generation()));
                    return Ok(TokenCheck::Confirmed);
                }
                Ok(TokenCheck::RolledBack) => {
                    lock(&self.quiet)[CONFIRM] = None;
                    self.say(&format!("the core refused the new token; back to the previous one (change {}), the refused one is not taken again", c.token_generation()));
                    return Ok(TokenCheck::RolledBack);
                }
                Ok(TokenCheck::Superseded) => {
                    self.say("the token changed during its confirmation; the newer one is confirmed next");
                    if !again || n >= 3 {
                        return Ok(TokenCheck::Superseded);
                    }
                    n += 1;
                }
                Err(e) => {
                    self.say_seldom(CONFIRM, &format!("confirmation not decided ({e}); both tokens kept, trying again"));
                    return Err(e);
                }
            }
        }
    }
}

/// Raised while one thread waits for the file; lowered when it leaves.
struct Raised<'a>(&'a AtomicBool);

impl<'a> Raised<'a> {
    fn new(flag: &'a AtomicBool) -> Raised<'a> {
        flag.store(true, Ordering::Relaxed);
        Raised(flag)
    }
}

impl Drop for Raised<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// The lock of the call ran out while the thread waited for a token.
fn lock_gone(e: &Error) -> bool {
    ["lock.expired", "lock.unknown"].contains(&e.error_id())
}

/// Whether a refusal waits for a new token file: revoked and expired
/// always, `auth.invalid_token` only during a token change.
fn waits_for_file(e: &Error, in_change: bool) -> bool {
    match e.error_id() {
        "auth.revoked_token" | "auth.expired_token" => true,
        "auth.invalid_token" => in_change,
        _ => false,
    }
}

/// The kernel's client with the token's lifetime handled (see the crate
/// docs). Clones share the token, the timer and the wait. Without a token
/// file ([`Client::new`]) every call goes straight through.
#[derive(Clone)]
pub struct Client {
    core: Core,
    watch: Option<Arc<Watch>>,
}

impl Deref for Client {
    type Target = Core;
    fn deref(&self) -> &Core {
        &self.core
    }
}

impl DerefMut for Client {
    fn deref_mut(&mut self) -> &mut Core {
        &mut self.core
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.core, f)
    }
}

impl Client {
    /// A client with a fixed token: no file, no timer, no recovery.
    pub fn new(base: &str, token: &str) -> Client {
        Client { core: Core::new(base, token), watch: None }
    }

    /// Reads the token from its file (mode 600 or 400) and starts the timer
    /// with [`Settings::from_env`].
    pub fn from_token_file(base: &str, path: &Path) -> std::io::Result<Client> {
        let c = Client::watching(base, path, Settings::from_env())?;
        c.start_timer();
        Ok(c)
    }

    /// As [`Client::from_token_file`] with own settings and without the
    /// timer ([`Client::start_timer`], [`Client::tick`]).
    pub fn watching(base: &str, path: &Path, set: Settings) -> std::io::Result<Client> {
        let core = Core::from_token_file(base, path)?;
        let watch = Watch {
            path: path.to_path_buf(),
            set,
            taken_at: Mutex::new(None),
            one_reads: Mutex::new(()),
            waiting: AtomicBool::new(false),
            dead: AtomicBool::new(false),
            timer: std::sync::Once::new(),
            quiet: Mutex::new([None, None]),
            said: Mutex::new(Vec::new()),
        };
        Ok(Client { core, watch: Some(Arc::new(watch)) })
    }

    /// Starts the timer thread (once per client and its clones).
    pub fn start_timer(&self) {
        let Some(w) = &self.watch else { return };
        w.timer.call_once(|| {
            let c = self.clone();
            let tick = w.set.tick;
            let started = std::thread::Builder::new().name("token-timer".into()).spawn(move || loop {
                std::thread::sleep(tick);
                if c.no_token_left() {
                    break;
                }
                c.tick();
            });
            if let Err(e) = started {
                w.say(&format!("no timer thread ({e}); the token file is read only after a refusal"));
            }
        });
    }

    /// One step of the timer: read the file, confirm a pending change.
    pub fn tick(&self) {
        let Some(w) = &self.watch else { return };
        w.read_file(&self.core);
        if self.core.token_pending() {
            let _ = w.confirm(&self.core, false);
        }
    }

    /// An importer's acknowledgement at the start of a run: decides a
    /// pending change, else sends `GET /v1/drones/me`, the first request of
    /// the run. A 404 `drone.not_a_drone` counts as an answer; any other
    /// failure is logged and the run goes on (a refused token is handled as
    /// in every call, so check [`no_token`] afterwards).
    pub fn acknowledge(&self) {
        let Some(w) = &self.watch else { return };
        if self.core.token_pending() {
            let _ = w.confirm(&self.core, true);
            return;
        }
        match self.drone_me() {
            Ok(_) => {}
            Err(Error::Refused { status: 404, ref error_id, .. }) if error_id == "drone.not_a_drone" => {}
            Err(e) => w.say(&format!("GET /v1/drones/me: {e}; going on")),
        }
    }

    /// The acknowledgement of a later round of a program that runs rounds:
    /// decides a pending change; without one it sends nothing.
    pub fn acknowledge_pending(&self) {
        let Some(w) = &self.watch else { return };
        if self.core.token_pending() {
            let _ = w.confirm(&self.core, true);
        }
    }

    /// No token is accepted any more by this client.
    pub fn no_token_left(&self) -> bool {
        self.watch.as_ref().is_some_and(|w| w.dead.load(Ordering::Relaxed))
    }

    /// The log lines of this client's token handling so far (for tests).
    pub fn said(&self) -> Vec<String> {
        self.watch.as_ref().map(|w| lock(&w.said).clone()).unwrap_or_default()
    }

    /// Runs `f`, recovering from a refused bearer token.
    fn guarded<T>(&self, mut f: impl FnMut() -> Result<T, Error>) -> Result<T, Error> {
        let Some(w) = &self.watch else { return f() };
        if w.waiting.load(Ordering::Relaxed) {
            // one thread waits for a new token file: no new work meanwhile
            drop(lock(&w.one_reads));
        }
        let generation = self.core.token_generation();
        match f() {
            Err(e) if is_token_refusal(&e) => self.recover(w, generation, e, &mut f),
            r => r,
        }
    }

    fn recover<T>(&self, w: &Watch, mut generation: u64, mut err: Error, f: &mut dyn FnMut() -> Result<T, Error>) -> Result<T, Error> {
        let c = &self.core;
        let in_change = c.token_pending() || w.changed_recently();
        // 1. another thread took another token meanwhile: repeat once
        if c.token_generation() != generation {
            generation = c.token_generation();
            match f() {
                Err(e) if is_token_refusal(&e) => err = e,
                r => return r,
            }
        }
        // 2. a new token waits for its confirmation: decide it, then repeat once
        if c.token_pending() {
            match w.confirm(c, true) {
                Ok(TokenCheck::Confirmed) | Ok(TokenCheck::RolledBack) => {}
                Ok(TokenCheck::Superseded) | Err(_) => {
                    return Err(Error::Infra(format!("{} during an undecided token change; the call is left for later", err.error_id())));
                }
            }
            generation = c.token_generation();
            match f() {
                Err(e) if is_token_refusal(&e) => err = e,
                r => return r,
            }
        }
        // 3. read the file: one thread, the others wait for its outcome
        let _one = lock(&w.one_reads);
        if w.dead.load(Ordering::Relaxed) {
            return Err(err);
        }
        let _waiting = Raised::new(&w.waiting);
        let start = Instant::now();
        let mut pauses = 0u32;
        loop {
            if w.read_file(c) {
                // decided now, or left to the timer: the repeat carries the current token
                let _ = w.confirm(c, true);
            }
            if c.token_generation() != generation {
                generation = c.token_generation();
                match f() {
                    Err(e) if is_token_refusal(&e) => err = e,
                    Err(e) if pauses > 0 && lock_gone(&e) => return Err(Error::Infra(format!("lock ran out while waiting for a token ({e})"))),
                    r => return r,
                }
            }
            if !waits_for_file(&err, in_change || w.changed_recently()) {
                return Err(err);
            }
            let left = w.set.wait.saturating_sub(start.elapsed());
            if left.is_zero() {
                break;
            }
            if pauses == 0 {
                w.say(&format!("{}: waiting up to {} s for a new token in the token file, taking no new work", err.error_id(), w.set.wait.as_secs()));
            }
            std::thread::sleep(w.set.pause_after(pauses).min(left));
            pauses += 1;
        }
        w.dead.store(true, Ordering::Relaxed);
        NO_TOKEN.store(true, Ordering::Relaxed);
        w.say(&format!("no token is accepted any more ({}); ending with exit code {EXIT_NO_TOKEN}", err.error_id()));
        Err(err)
    }

    // The kernel client's calls, each guarded.

    pub fn get(&self, path: &str) -> Result<Reply, Error> {
        self.guarded(|| self.core.get(path))
    }

    pub fn post(&self, path: &str, body: &Value, key: Option<&str>) -> Result<Reply, Error> {
        self.guarded(|| self.core.post(path, body, key))
    }

    pub fn delete(&self, path: &str) -> Result<Reply, Error> {
        self.guarded(|| self.core.delete(path))
    }

    pub fn module_op(&self, module: &str, op: &str, body: &Value, key: &str, lock: Option<(&str, bool)>) -> Result<Reply, Error> {
        self.guarded(|| self.core.module_op(module, op, body, key, lock))
    }

    pub fn upload(&self, path: &Path, sha256: &str, media_type: Option<&str>, filename: Option<&str>, resume: Option<&str>, on_open: &mut dyn FnMut(&str)) -> Result<Uploaded, Error> {
        self.guarded(|| self.core.upload(path, sha256, media_type, filename, resume, &mut *on_open))
    }

    pub fn content_ticket(&self, object: &str) -> Result<Uploaded, Error> {
        self.guarded(|| self.core.content_ticket(object))
    }

    pub fn download(&self, object: &str, out: &mut dyn Write) -> Result<u64, Error> {
        self.guarded(|| self.core.download(object, &mut *out))
    }

    pub fn download_text(&self, object: &str, text_type: &str, out: &mut dyn Write) -> Result<u64, Error> {
        self.guarded(|| self.core.download_text(object, text_type, &mut *out))
    }

    pub fn drone_me(&self) -> Result<Value, Error> {
        self.guarded(|| self.core.drone_me())
    }

    pub fn worker_package(&self, name: &str) -> Result<WorkerPackage, Error> {
        self.guarded(|| self.core.worker_package(name))
    }

    pub fn lock_by_filter(&self, filter: &str, limit: u32, ttl_s: u32) -> Result<Vec<Granted>, Error> {
        self.guarded(|| self.core.lock_by_filter(filter, limit, ttl_s))
    }

    pub fn lock_object(&self, object: &str, ttl_s: u32) -> Result<Vec<Granted>, Error> {
        self.guarded(|| self.core.lock_object(object, ttl_s))
    }

    pub fn refresh_lock(&self, lock: &str, ttl_s: u32) -> Result<(), Error> {
        self.guarded(|| self.core.refresh_lock(lock, ttl_s))
    }

    pub fn release_lock(&self, lock: &str) -> Result<(), Error> {
        self.guarded(|| self.core.release_lock(lock))
    }

    pub fn wait_events(&self, filter: &str, after: Option<&str>, wait_s: u32) -> Result<Events, Error> {
        self.guarded(|| self.core.wait_events(filter, after, wait_s))
    }
}

#[cfg(test)]
mod tests;
