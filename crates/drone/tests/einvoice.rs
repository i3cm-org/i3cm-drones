//! The e-invoice reading child (`i3cm-drone --extract einvoice`): its
//! answer, and that hostile content ends in the child, within its limits.

use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const UBL_NS: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";

/// Runs the child on `content`: its exit code or signal, its answer, and
/// how long it took.
fn child(media: &str, content: &[u8], time_ms: u64, memory: u64) -> (std::process::ExitStatus, serde_json::Value, Duration) {
    let t = Instant::now();
    let mut c = Command::new(env!("CARGO_BIN_EXE_i3cm-drone"))
        .args(["--extract", "einvoice", media, &(16u64 << 20).to_string(), &(256u64 << 20).to_string(), &time_ms.to_string(), &(time_ms / 1000 + 5).to_string(), &memory.to_string()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut i = c.stdin.take().unwrap();
    let data = content.to_vec();
    let w = std::thread::spawn(move || {
        let _ = i.write_all(&data);
    });
    let o = c.wait_with_output().unwrap();
    let _ = w.join();
    let v = String::from_utf8_lossy(&o.stdout).lines().next().and_then(|l| serde_json::from_str(l).ok()).unwrap_or(serde_json::Value::Null);
    (o.status, v, t.elapsed())
}

#[test]
fn answers_one_line_of_json() {
    let x = format!(r#"<Invoice xmlns="{UBL_NS}"><ID>1</ID></Invoice>"#);
    let (st, v, _) = child("xml", x.as_bytes(), 10_000, 2 << 30);
    assert!(st.success());
    assert_eq!(v["read"], "failed");
    let (st, v, _) = child("xml", b"<note/>", 10_000, 2 << 30);
    assert!(st.success());
    assert_eq!((v["read"].as_str(), v["notes"][1]["code"].as_str()), (Some("none"), Some("einvoice.no_invoice")));
}

/// L5: 300,000 nested elements end in the child, as an answer or as the
/// child's own end, never in the drone; and within the time.
#[test]
fn deeply_nested_elements_end_in_the_child() {
    let n = 300_000;
    let x = format!(r#"<Invoice xmlns="{UBL_NS}">{}{}</Invoice>"#, "<a>".repeat(n), "</a>".repeat(n));
    let (st, v, took) = child("xml", x.as_bytes(), 20_000, 2 << 30);
    assert!(took < Duration::from_secs(40), "{took:?}");
    if st.success() {
        assert_eq!(v["read"], "failed", "{v}");
    } else {
        // a crash of the child: the parent makes it einvoice.read_crashed
        assert!(v.is_null());
    }
}

/// A child with too little memory dies by itself: the drone goes on.
#[test]
fn too_little_memory_ends_the_child() {
    let n = 2_000_000;
    let x = format!(r#"<Invoice xmlns="{UBL_NS}">{}</Invoice>"#, "<b/>".repeat(n));
    let (st, v, _) = child("xml", x.as_bytes(), 20_000, 256 << 20);
    // read within the bounds, or ended by the address space
    assert!(!st.success() || v["read"].is_string(), "{st:?} {v}");
}
