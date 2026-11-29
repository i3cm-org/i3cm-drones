//! Test component for `i3cm-worker-host` (not shipped). The task names what
//! to do: `loop`, `alloc`, `blobs:<n>`, `tool`, `fail`, `echo`.

wit_bindgen::generate!({ path: "../../wit/worker.wit", world: "worker" });

use i3cm::worker::host::{fetch_tool_file, log, read_input, run_tool, write_output};
use i3cm::worker::types::{ToolFile, Verdict};

struct Kit;

fn out(texts: Vec<(String, String)>, blobs: Vec<String>) -> Output {
    Output { verdict: Verdict::Ok, texts, blobs, metrics: vec![], note: None, tool_version: None }
}

impl Guest for Kit {
    fn run(task: String, inputs: Vec<InputRef>) -> Result<Output, Error> {
        match task.as_str() {
            "loop" => {
                let mut x: u64 = 1;
                loop {
                    x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
                    if x == 0 {
                        break;
                    }
                }
                Ok(out(vec![("x".into(), x.to_string())], vec![]))
            }
            "alloc" => {
                let mut v: Vec<Vec<u8>> = Vec::new();
                for _ in 0..256 {
                    v.push(vec![7u8; 1 << 20]);
                }
                Ok(out(vec![("n".into(), v.len().to_string())], vec![]))
            }
            "fail" => Err(Error { error_id: "kit.failed".into(), description: "asked to fail".into(), hint: Some("do not ask".into()) }),
            "echo" => {
                let i = &inputs[0];
                let mut all = Vec::new();
                loop {
                    let c = read_input(&i.name, all.len() as u64, 3)?;
                    if c.is_empty() {
                        break;
                    }
                    all.extend(c);
                }
                log("echo done");
                write_output("copy.bin", &i.media_type, &all)?;
                Ok(out(vec![("size".into(), all.len().to_string())], vec!["copy.bin".into()]))
            }
            "tool" => {
                let r = run_tool("ocr", "ocrmypdf", &["in.pdf".to_string()], &[], &[ToolFile { path: "in.pdf".into(), input: Some(inputs[0].name.clone()), bytes: None }], 30)?;
                let f = fetch_tool_file("ocr", &r.files[0])?;
                Ok(out(vec![("stdout".into(), r.stdout), ("file".into(), String::from_utf8_lossy(&f).into())], vec![]))
            }
            t if t.starts_with("blobs:") => {
                let n: usize = t[6..].parse().unwrap_or(1);
                let mut names = Vec::new();
                for k in 0..n {
                    let name = format!("b{k}.bin");
                    write_output(&name, "application/octet-stream", &[1, 2, 3])?;
                    names.push(name);
                }
                Ok(out(vec![], names))
            }
            _ => Err(Error { error_id: "kit.unknown".into(), description: task, hint: None }),
        }
    }
}

export!(Kit);
