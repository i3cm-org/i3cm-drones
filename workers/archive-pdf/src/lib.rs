//! Worker `archive-pdf`: reads the input `eml` (a mail as stored), makes one
//! HTML page of it (`i3cm-mailpage`: header, body with its inline images,
//! attachments; nothing outside the mail is loaded) and has LibreOffice turn
//! it into a PDF/A-2 through the tool `soffice`. Output: the file
//! `archive.pdf`; an inline image that is not in the mail is a warning in the
//! note, never a failure.

wit_bindgen::generate!({ path: "../../wit/worker.wit", world: "worker" });

use i3cm::worker::host::{fetch_tool_file, log, read_input, run_tool, write_output};
use i3cm::worker::types::{ToolFile, Verdict};

const MAX_EML: u64 = 64 << 20;
const CHUNK: u32 = 4 << 20;
/// `soffice` itself: the script next to it needs a shell the image lacks.
const SOFFICE: &str = "/opt/collaboraoffice/program/soffice.bin";

struct ArchivePdf;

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
        if out.len() as u64 > MAX_EML {
            return Err(err("worker.too_large", format!("the mail exceeds {MAX_EML} bytes"), None));
        }
    }
}

/// Page objects of a PDF (`/Type /Page`, not `/Pages`), a rough count.
fn pages(pdf: &[u8]) -> u64 {
    let mut n = 0;
    for w in pdf.windows(10) {
        if w.starts_with(b"/Type") {
            let rest = &w[5..];
            let rest = rest.strip_prefix(b" ").unwrap_or(rest);
            if rest.starts_with(b"/Page") && !rest.starts_with(b"/Pages") {
                n += 1;
            }
        }
    }
    n
}

impl Guest for ArchivePdf {
    fn run(_task: String, inputs: Vec<InputRef>) -> Result<Output, Error> {
        let input = inputs.iter().find(|i| i.name == "eml").or(inputs.first()).ok_or_else(|| err("worker.no_input", "no input given".into(), Some("pass the mail as input `eml`")))?;
        let eml = read_all(input)?;
        let page = i3cm_mailpage::render(&eml).map_err(|e| err("worker.bad_input", format!("not a mail: {e}"), None))?;
        let mut files = vec![ToolFile { path: "page.html".into(), input: None, bytes: Some(page.html.into_bytes()) }];
        let images = page.files.len() as u64;
        for (name, bytes) in page.files {
            files.push(ToolFile { path: name, input: None, bytes: Some(bytes) });
        }
        let args: Vec<String> = [
            "-env:UserInstallation=file://{cwd}/profile",
            "--headless",
            "--norestore",
            "--convert-to",
            r#"pdf:writer_web_pdf_Export:{"SelectPdfVersion":{"type":"long","value":"2"}}"#,
            "--outdir",
            "out",
            "page.html",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let r = run_tool("soffice", SOFFICE, &args, &[("HOME".into(), "{cwd}".into())], &files, 300)?;
        if r.timed_out || r.exit_code != Some(0) || !r.files.iter().any(|f| f == "out/page.pdf") {
            return Err(err(
                "worker.tool_failed",
                format!("soffice: exit {:?}, timed out {}, {}", r.exit_code, r.timed_out, r.stderr.chars().take(400).collect::<String>()),
                Some("look at the mail's HTML; Chromium is the next rung"),
            ));
        }
        let pdf = fetch_tool_file("soffice", "out/page.pdf")?;
        let n = pages(&pdf);
        let ok = pdf.starts_with(b"%PDF") && n > 0;
        write_output("archive.pdf", "application/pdf", &pdf)?;
        log(&format!("archive-pdf: {} bytes, {n} pages, {images} inline images, {} warnings", pdf.len(), page.warnings.len()));
        Ok(Output {
            verdict: if ok { Verdict::Ok } else { Verdict::Poor },
            texts: vec![],
            blobs: vec!["archive.pdf".into()],
            metrics: vec![("pages".into(), n), ("bytes".into(), pdf.len() as u64), ("images".into(), images), ("attachments".into(), page.attachments as u64), ("warnings".into(), page.warnings.len() as u64)],
            note: if page.warnings.is_empty() { None } else { Some(page.warnings.join("; ")) },
            tool_version: Some(format!("archive-pdf {} (pdfA 2b)", env!("CARGO_PKG_VERSION"))),
        })
    }
}

export!(ArchivePdf);
