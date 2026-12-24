//! The extraction child (`i3cm-drone --extract`): its report, and what its
//! limits do to a container that tries to take more.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("i3cm-extract-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(d.join("out")).unwrap();
    d
}

fn extract(kind: &str, d: &Path, limits: &str, cpu: u64, memory: u64) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_i3cm-drone"))
        .args(["--extract", kind])
        .arg(d.join("in"))
        .arg(d.join("out"))
        .args([limits, &cpu.to_string(), &memory.to_string()])
        .output()
        .unwrap()
}

const ARCHIVE: &str = r#"{"max_entries":1000,"max_headers":10000,"max_total":1073741824,"max_entry":536870912}"#;

fn zip_of(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut w = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (n, d) in files {
        w.start_file(*n, zip::write::SimpleFileOptions::default()).unwrap();
        w.write_all(d).unwrap();
    }
    w.finish().unwrap().into_inner()
}

#[test]
fn reports_as_json() {
    let d = dir("ok");
    std::fs::write(d.join("in"), zip_of(&[("../a.txt", b"a"), ("b.pdf", b"%PDF-1.4")])).unwrap();
    let o = extract("archive", &d, ARCHIVE, 60, 1 << 30);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let r: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(r["outcome"], "ok");
    assert_eq!(r["entries"][0]["name"], "_/a.txt");
    assert_eq!(r["entries"][1]["media_type"], "application/pdf");
    assert!(d.join("out/e-000001").exists() && !d.join("a.txt").exists());
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn a_bomb_ends_at_the_limit() {
    let d = dir("bomb");
    let zeros = vec![0u8; 16 << 20];
    std::fs::write(d.join("in"), zip_of(&[("a", &zeros), ("b", &zeros), ("c", &zeros)])).unwrap();
    let lim = r#"{"max_entries":1000,"max_headers":10000,"max_total":20971520,"max_entry":536870912}"#;
    let o = extract("archive", &d, lim, 60, 1 << 30);
    let r: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!((r["outcome"].as_str(), r["reason"].as_str()), (Some("skipped"), Some("archive.limit")));
    let written: u64 = std::fs::read_dir(d.join("out")).unwrap().map(|e| e.unwrap().metadata().unwrap().len()).sum();
    assert!(written <= 20 << 20, "{written}");
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn sevenz_in_the_child() {
    // The child may start no thread and has limited memory: a solid 7z is
    // read all the same, and its bomb ends at the limit.
    let d = dir("7z");
    let zeros = vec![0u8; 8 << 20];
    std::fs::write(d.join("in"), i3cm_unpack::testdata::sevenz_of(&[("../a.txt", b"a"), ("z1", &zeros), ("z2", &zeros), ("z3", &zeros)], true)).unwrap();
    let lim = r#"{"max_entries":1000,"max_headers":10000,"max_total":12582912,"max_entry":536870912}"#;
    let o = extract("archive", &d, lim, 60, 1 << 30);
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    let r: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!((r["format"].as_str(), r["outcome"].as_str(), r["reason"].as_str()), (Some("7z"), Some("skipped"), Some("archive.limit")), "{r}");
    assert_eq!(r["entries"][0]["name"], "_/a.txt");
    let written: u64 = std::fs::read_dir(d.join("out")).unwrap().map(|e| e.unwrap().metadata().unwrap().len()).sum();
    assert_eq!(written, 1 + (8 << 20));
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn too_little_memory_ends_the_child_not_the_caller() {
    let d = dir("mem");
    // A TNEF is read into memory whole: 96 MiB against 64 MiB of address space.
    let mut t = i3cm_unpack::testdata::sample();
    t.resize(96 << 20, 0);
    std::fs::write(d.join("in"), &t).unwrap();
    let lim = r#"{"max_entries":50,"max_headers":10000,"max_total":268435456,"max_entry":67108864}"#;
    let o = extract("tnef", &d, lim, 60, 64 << 20);
    // Either the read fails cleanly (the report says so) or the child dies.
    let out = String::from_utf8_lossy(&o.stdout);
    assert!(!o.status.success() || (out.contains(r#""outcome":"failed""#) && out.contains("out of memory")), "{:?} {out}", o.status);
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn bad_arguments_are_refused() {
    let o = Command::new(env!("CARGO_BIN_EXE_i3cm-drone")).args(["--extract", "rar", "a", "b", "{}", "1", "1"]).output().unwrap();
    assert_eq!(o.status.code(), Some(2));
}

#[test]
fn a_cpu_bomb_ends_on_sigxcpu() {
    use std::os::unix::process::ExitStatusExt;
    // A tar entry of 4 GiB behind a link header: only read past, never
    // written, so only the CPU limit stops it.
    let d = dir("cpu");
    let mut h = tar::Header::new_gnu();
    h.set_entry_type(tar::EntryType::Symlink);
    h.set_size(4 << 30);
    h.set_path("l").unwrap();
    h.set_link_name("x").unwrap();
    h.set_cksum();
    let gz = |b: &[u8]| {
        let mut g = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        g.write_all(b).unwrap();
        g.finish().unwrap()
    };
    let mut data = gz(h.as_bytes());
    let member = gz(&vec![0u8; 16 << 20]);
    for _ in 0..256 {
        data.extend_from_slice(&member);
    }
    std::fs::write(d.join("in"), &data).unwrap();
    let lim = r#"{"max_entries":1000,"max_headers":10000,"max_total":1099511627776,"max_entry":536870912}"#;
    let o = extract("archive", &d, lim, 1, 1 << 30);
    assert_eq!(o.status.signal(), Some(24), "{:?} {}", o.status, String::from_utf8_lossy(&o.stdout));
    let _ = std::fs::remove_dir_all(&d);
}

#[test]
fn the_flatten_child_lays_a_transparent_image_onto_white() {
    let d = dir("flat");
    let mut img = image::RgbaImage::new(2, 1);
    img.put_pixel(0, 0, image::Rgba([0, 0, 0, 0]));
    img.put_pixel(1, 0, image::Rgba([0, 0, 0, 255]));
    img.save_with_format(d.join("in.png"), image::ImageFormat::Png).unwrap();
    let run = |input: &str, ext: &str| {
        Command::new(env!("CARGO_BIN_EXE_i3cm-drone"))
            .args(["--extract", "flatten"])
            .arg(d.join(input))
            .arg(d.join("out"))
            .args([ext, "60", &(1u64 << 30).to_string()])
            .output()
            .unwrap()
    };
    let o = run("in.png", "png");
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(String::from_utf8_lossy(&o.stdout).trim(), "flat");
    let back = image::open(d.join("out/flat.png")).unwrap();
    assert!(!back.color().has_alpha());
    // not decoded: as it is
    std::fs::write(d.join("junk.png"), b"not a png").unwrap();
    let o = run("junk.png", "png");
    assert!(o.status.success());
    assert_eq!(String::from_utf8_lossy(&o.stdout).trim(), "as-is");
    // bad arguments: exit code 2
    let o = Command::new(env!("CARGO_BIN_EXE_i3cm-drone")).args(["--extract", "flatten", "x"]).output().unwrap();
    assert_eq!(o.status.code(), Some(2));
    let _ = std::fs::remove_dir_all(&d);
}
