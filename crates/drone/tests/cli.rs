//! The command line as a process sees it.

use std::process::Command;

#[test]
fn an_option_the_drone_does_not_know_ends_it() {
    // There is no --stage: the stage follows from the worker.
    let out = Command::new(env!("CARGO_BIN_EXE_i3cm-drone")).args(["--stage", "ocr"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--stage"), "{}", String::from_utf8_lossy(&out.stderr));
}
