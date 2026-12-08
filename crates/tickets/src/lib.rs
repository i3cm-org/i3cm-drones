//! Pickup tickets in drones and importers.
//!
//! A finished upload gives a pickup ticket (`tk_…`) that one operation
//! consumes. Whoever holds a ticket may attach its content, so a ticket is a
//! capability:
//!
//! * it never goes into a log line, a note of a state entry or a report to a
//!   module: error texts pass [`redact`] first, which also hides upload tokens;
//! * [`Ticket`] keeps one in a state file (mode 600) and shows nothing of it in
//!   `Debug` output;
//! * the core has no way to take a ticket back: one that no operation took
//!   expires by itself and uses the account's staging space until then. Each
//!   such ticket gets one log line with the cause and the size in bytes
//!   ([`forgotten`]), and so does an upload whose answer was lost
//!   ([`interrupted`]), since its ticket may exist without the drone knowing
//!   it. The lines let an operator account for the staging space a drone uses.

use std::cell::RefCell;
use std::fmt;

/// A pickup ticket as a state file keeps it: serialised as the plain string,
/// shown as `Ticket(…)` by `Debug`.
#[derive(Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct Ticket(pub String);

impl Ticket {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Ticket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Ticket(…)")
    }
}

impl From<String> for Ticket {
    fn from(s: String) -> Self {
        Ticket(s)
    }
}

/// Prefixes of secrets that may come back in an error text: pickup tickets
/// and upload tokens.
const SECRET_PREFIXES: &[&str] = &["tk_", "utok_"];

/// The text with every pickup ticket and upload token replaced by its prefix
/// and `[redacted]`. A match starts at a word boundary and runs to the next
/// white space, quote, bracket, comma, semicolon or the end, so a token with
/// `.`, `+`, `/` or `=` in it is hidden whole; a `:` or `.` right before white
/// space or the end stays, as the sentence's.
pub fn redact(text: &str) -> String {
    let b = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    let mut copied = 0;
    while i < b.len() {
        let boundary = i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_' || b[i - 1] == b'-');
        let prefix = if boundary { SECRET_PREFIXES.iter().find(|p| b[i..].starts_with(p.as_bytes())) } else { None };
        if let Some(p) = prefix {
            let start = i + p.len();
            let mut end = start + b[start..].iter().take_while(|c| !c.is_ascii_whitespace() && !b"\"'`()[]{}<>,;".contains(c)).count();
            // A `:` or `.` that ends a token before white space or the end
            // belongs to the sentence ("tk_1: unknown", "… tk_1.").
            if end == b.len() || b[end].is_ascii_whitespace() {
                while end > start && matches!(b[end - 1], b':' | b'.') {
                    end -= 1;
                }
            }
            if end > start {
                out.push_str(&text[copied..i]);
                out.push_str(p);
                out.push_str("[redacted]");
                i = end;
                copied = end;
                continue;
            }
        }
        i += 1;
    }
    out.push_str(&text[copied..]);
    out
}

/// Markers in the text of an infrastructure error after which no ticket can
/// exist: the connection never opened (`Dns Failed`, `Connection Failed`), or
/// the core answered that it did not take the request (busy, syncing, too
/// many uploads at once, the account's staging space full).
const NOT_STORED: &[&str] = &[
    "Dns Failed",
    "Connection Failed",
    "server.busy",
    "upload.too_many",
    "tenant.busy",
    "tenant.syncing",
    "order.retry",
    "upload.staging_full",
    "ticket.too_many",
];

/// Whether an upload that ended with this infrastructure error left nothing
/// in the core: no ticket can exist for it. A bare 5xx, a reset or a
/// timeout may come after the core stored the upload, so they say no.
pub fn nothing_stored(error_text: &str) -> bool {
    NOT_STORED.iter().any(|m| error_text.contains(m))
}

thread_local! {
    static CAPTURE: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

fn say(line: String) {
    eprintln!("{line}");
    CAPTURE.with(|c| {
        if let Some(v) = c.borrow_mut().as_mut() {
            v.push(line);
        }
    });
}

/// One ticket that no operation took and that the drone lets go: `who`
/// names the program part, `why` the cause. The ticket is not named.
pub fn forgotten(who: &str, why: &str, size: u64) {
    say(format!("{who}: ticket forgotten: {}; {size} bytes", redact(why)));
}

/// An upload whose answer did not come: the core may hold a ticket for it
/// that the drone never learnt; it expires by itself. Says nothing when the
/// error proves that nothing was stored ([`nothing_stored`]).
pub fn interrupted(who: &str, why: &str, size: u64) {
    if !nothing_stored(why) {
        say(format!("{who}: upload interrupted: {}; {size} bytes", redact(why)));
    }
}

/// Runs `f` and gives back the lines [`forgotten`] and [`interrupted`] wrote
/// on this thread meanwhile (for tests).
pub fn capture<R>(f: impl FnOnce() -> R) -> (R, Vec<String>) {
    let before = CAPTURE.with(|c| c.borrow_mut().replace(Vec::new()));
    let r = f();
    let lines = CAPTURE.with(|c| std::mem::replace(&mut *c.borrow_mut(), before)).unwrap_or_default();
    (r, lines)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tickets_and_upload_tokens_are_redacted() {
        assert_eq!(redact("HTTP 409 ticket.invalid: ticket tk_abc is unknown"), "HTTP 409 ticket.invalid: ticket tk_[redacted] is unknown");
        assert_eq!(redact("tk_1,tk_2-x (utok_9)"), "tk_[redacted],tk_[redacted] (utok_[redacted])");
        assert_eq!(redact("ticket.invalid; network_tk_1; tk_; ok"), "ticket.invalid; network_tk_1; tk_; ok");
        assert_eq!(redact("Größe tk_ä"), "Größe tk_[redacted]");
        assert_eq!(redact("token utok_a.b+c/d== expired; tk_x.y"), "token utok_[redacted] expired; tk_[redacted]");
        assert_eq!(redact(r#"{"ticket":"tk_a/b=c","x":1}"#), r#"{"ticket":"tk_[redacted]","x":1}"#);
        assert_eq!(redact("ticket tk_abc: unknown"), "ticket tk_[redacted]: unknown");
        assert_eq!(redact("refused utok_a.b."), "refused utok_[redacted].");
        assert_eq!(redact("tk_x.y. next"), "tk_[redacted]. next");
        assert_eq!(redact("tk_a:b"), "tk_[redacted]");
        assert_eq!(redact(""), "");
    }

    #[test]
    fn errors_that_prove_nothing_was_stored() {
        for t in ["http://core/v1/upload-tokens: Dns Failed: no such host", "x: Connection Failed: refused", "HTTP 503 server.busy", "HTTP 507 upload.staging_full full", "HTTP 429 ticket.too_many"] {
            assert!(nothing_stored(t), "{t}");
        }
        for t in ["HTTP 502", "x: Network Error: reset", "HTTP 504 gateway timeout", ""] {
            assert!(!nothing_stored(t), "{t}");
        }
        let ((), lines) = capture(|| {
            interrupted("scan", "x: Connection Failed: refused", 5);
            interrupted("scan", "HTTP 507 upload.staging_full", 5);
        });
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn debug_hides_the_ticket_and_serde_keeps_it() {
        let t = Ticket("tk_secret".into());
        assert!(!format!("{t:?}").contains("secret"));
        assert_eq!(serde_json::to_string(&t).unwrap(), r#""tk_secret""#);
        let back: Ticket = serde_json::from_str(r#""tk_secret""#).unwrap();
        assert_eq!(back.as_str(), "tk_secret");
    }

    #[test]
    fn lines_name_cause_and_size_but_no_ticket() {
        let ((), lines) = capture(|| {
            forgotten("scan", "dms.duplicate", 10);
            interrupted("scan", "infrastructure: reset by tk_9", 20);
        });
        assert_eq!(lines, ["scan: ticket forgotten: dms.duplicate; 10 bytes", "scan: upload interrupted: infrastructure: reset by tk_[redacted]; 20 bytes"]);
        let ((), outside) = capture(|| {});
        assert!(outside.is_empty());
    }
}
