//! Worker `mdplain`: reads the input `md` (Markdown, UTF-8) and returns the
//! text `mdplain` as the library `i3cm-text` (core repository) makes it. Needs no tools, so
//! the core can run it in its preview.

wit_bindgen::generate!({ path: "../../wit/worker.wit", world: "worker" });

use i3cm::worker::host::{log, read_input};
use i3cm::worker::types::Verdict;

/// Inputs above this are refused (Markdown of one document).
const MAX_MD: u64 = 32 << 20;
const CHUNK: u32 = 1 << 20;

struct Mdplain;

fn err(id: &str, description: String, hint: Option<&str>) -> Error {
    Error { error_id: id.into(), description, hint: hint.map(String::from) }
}

fn read_all(input: &InputRef) -> Result<Vec<u8>, Error> {
    let mut out = Vec::with_capacity(input.size as usize);
    loop {
        let chunk = read_input(&input.name, out.len() as u64, CHUNK)?;
        if chunk.is_empty() {
            return Ok(out);
        }
        out.extend_from_slice(&chunk);
        if out.len() as u64 > MAX_MD {
            return Err(err("worker.too_large", format!("input {} exceeds {} bytes", input.name, MAX_MD), Some("split the document")));
        }
    }
}

impl Guest for Mdplain {
    fn run(_task: String, inputs: Vec<InputRef>) -> Result<Output, Error> {
        let input = inputs
            .iter()
            .find(|i| i.name == "md")
            .or(inputs.first())
            .ok_or_else(|| err("worker.no_input", "no input given".into(), Some("pass the Markdown as input `md`")))?;
        if input.size > MAX_MD {
            return Err(err("worker.too_large", format!("input {} has {} bytes, at most {MAX_MD}", input.name, input.size), Some("split the document")));
        }
        let bytes = read_all(input)?;
        let md = String::from_utf8(bytes).map_err(|_| err("worker.bad_input", format!("input {} is not UTF-8", input.name), Some("convert the Markdown to UTF-8")))?;
        let plain = i3cm_text::to_mdplain(&md);
        let chars = plain.chars().filter(|c| !c.is_whitespace()).count() as u64;
        log(&format!("mdplain: {} bytes in, {chars} visible characters out", md.len()));
        Ok(Output {
            verdict: if chars == 0 { Verdict::Empty } else { Verdict::Ok },
            texts: vec![("mdplain".into(), plain)],
            blobs: vec![],
            metrics: vec![("chars".into(), chars), ("tables".into(), i3cm_text::count_tables(&md) as u64)],
            note: None,
            tool_version: Some(env!("CARGO_PKG_VERSION").into()),
        })
    }
}

export!(Mdplain);
