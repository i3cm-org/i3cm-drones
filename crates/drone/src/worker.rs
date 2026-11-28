//! Workers: task in, rendition out. A worker knows its tool's command line;
//! the runner knows nothing about the tool.
//!
//! Target form is a WASM component (see docs); this first version is native.
//! The trait is shaped so that a WASM guest can implement it with the
//! runner client as host functions.

use crate::runner::{InfraError, Outcome, Runner, Task};
use i3cm_mdplain::{to_mdplain, verdict, Grade, Thresholds, Verdict};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Outcome of one attempt, as the rendition record keeps it.
/// `poor` is an agent decision, to be confirmed: the tool produced text,
/// but the verdict says it is not good enough; the gap stays open for the
/// next rung of the ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RenditionOutcome {
    Ok,
    Poor,
    Empty,
    Skipped,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Rendition {
    pub outcome: RenditionOutcome,
    pub tool: String,
    pub tool_version: String,
    /// Which way the text came: `ocr`, `textlayer`, `mixed`, `docling`.
    pub source: String,
    pub note: String,
    pub verdict: Option<Verdict>,
    #[serde(skip)]
    pub md: String,
    #[serde(skip)]
    pub mdplain: String,
    /// Images the tool extracted, referenced from `md` (never embedded).
    pub images: Vec<String>,
    pub tool_ms: u64,
}

impl Rendition {
    fn failed(tool: &str, version: &str, note: String, tool_ms: u64) -> Self {
        Rendition {
            outcome: RenditionOutcome::Failed,
            tool: tool.into(),
            tool_version: version.into(),
            source: String::new(),
            note,
            verdict: None,
            md: String::new(),
            mdplain: String::new(),
            images: vec![],
            tool_ms,
        }
    }

    fn skipped(tool: &str, version: &str, note: String) -> Self {
        Rendition { outcome: RenditionOutcome::Skipped, ..Self::failed(tool, version, note, 0) }
    }

    fn from_md(tool: &str, version: &str, source: &str, md: String, pages: u32, th: &Thresholds, tool_ms: u64) -> Self {
        let mdplain = to_mdplain(&md);
        let v = verdict(&mdplain, pages, th);
        let outcome = match v.grade {
            Grade::Ok => RenditionOutcome::Ok,
            Grade::Poor => RenditionOutcome::Poor,
            Grade::Empty => RenditionOutcome::Empty,
        };
        Rendition {
            outcome,
            tool: tool.into(),
            tool_version: version.into(),
            source: source.into(),
            note: String::new(),
            verdict: Some(v),
            md,
            mdplain,
            images: vec![],
            tool_ms,
        }
    }
}

pub trait Worker: Send + Sync {
    fn name(&self) -> &str;
    /// Asks the tool for its version once per runner.
    fn tool_version(&self, runner: &Runner) -> Result<String, InfraError>;
    /// Renders one document. `Err` only for infrastructure trouble.
    fn render(&self, runner: &Runner, input: &Path, job: &str, version: &str) -> Result<Rendition, InfraError>;
}

fn first_line(s: &str) -> String {
    s.lines().find(|l| !l.trim().is_empty()).unwrap_or("").trim().to_string()
}

fn short(o: &Outcome) -> String {
    let tail: String = o.stderr.lines().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect::<Vec<_>>().join(" | ");
    let mut s = format!("exit={:?} signal={:?} timed_out={} {}", o.exit_code, o.signal, o.timed_out, tail);
    if let Some(e) = &o.error {
        s = format!("runner: {e}; {s}");
    }
    s.chars().take(600).collect()
}

/// Deadline from the file size: 120 s plus 20 s per MB, at most 30 min.
pub fn timeout_for(bytes: u64) -> f64 {
    (120.0 + 20.0 * bytes as f64 / 1e6).min(1800.0)
}

/// Uploads `input` and places it as `<job>/in.pdf`.
fn stage(runner: &Runner, input: &Path, job: &str) -> Result<String, InfraError> {
    let (id, _) = runner.upload(input)?;
    let dest = format!("{job}/in.pdf");
    runner.place(&id, &dest)?;
    Ok(dest)
}

// ---------------------------------------------------------------- OCRmyPDF

pub struct OcrMyPdf {
    pub langs: String,
    pub jobs: u32,
    pub th: Thresholds,
}

const OCR_SKIPPED: &str = "[OCR skipped on page";

/// Joins OCR pages and text-layer pages: a page OCRmyPDF skipped (it has
/// text already) is taken from the text layer.
pub fn merge_pages(sidecar: &str, textlayer: Option<&str>) -> (String, u32, &'static str) {
    let mut ocr: Vec<&str> = sidecar.split('\u{0C}').collect();
    // A trailing form feed leaves an empty last element.
    if ocr.len() > 1 && ocr.last().map(|p| p.trim().is_empty()).unwrap_or(false) {
        ocr.pop();
    }
    let layer: Vec<&str> = textlayer.map(|t| t.split('\u{0C}').collect()).unwrap_or_default();
    let mut pages = Vec::new();
    let (mut from_ocr, mut from_layer) = (0, 0);
    for (i, p) in ocr.iter().enumerate() {
        if p.contains(OCR_SKIPPED) {
            pages.push(layer.get(i).copied().unwrap_or("").trim().to_string());
            from_layer += 1;
        } else {
            pages.push(p.trim().to_string());
            from_ocr += 1;
        }
    }
    let n = pages.len().max(1) as u32;
    let source = match (from_ocr > 0, from_layer > 0) {
        (true, true) => "mixed",
        (false, true) => "textlayer",
        _ => "ocr",
    };
    let mut md = String::new();
    for (i, p) in pages.iter().enumerate() {
        if i > 0 {
            md.push_str(&format!("\n\n<!-- page {} -->\n\n", i + 1));
        }
        md.push_str(p);
    }
    md.push('\n');
    (md, n, source)
}

impl Worker for OcrMyPdf {
    fn name(&self) -> &str {
        "ocrmypdf"
    }

    fn tool_version(&self, runner: &Runner) -> Result<String, InfraError> {
        let o = runner.run(&Task::new("ocrmypdf", &["--version"], "/work", 60.0))?;
        Ok(first_line(&o.stdout))
    }

    fn render(&self, runner: &Runner, input: &Path, job: &str, version: &str) -> Result<Rendition, InfraError> {
        let size = std::fs::metadata(input).map(|m| m.len()).unwrap_or(0);
        stage(runner, input, job)?;
        let jobs = self.jobs.to_string();
        let t = Task::new(
            "ocrmypdf",
            &["--skip-text", "--sidecar", "out.txt", "-l", &self.langs, "--output-type", "none", "--jobs", &jobs, "in.pdf", "-"],
            job,
            timeout_for(size),
        );
        let o = runner.run(&t)?;
        let mut ms = o.duration_ms;
        let r = match o.exit_code {
            Some(0) if o.files.iter().any(|f| f.path == "out.txt") => {
                let side = String::from_utf8_lossy(&runner.fetch(&format!("{job}/out.txt"))?).into_owned();
                let layer = if side.contains(OCR_SKIPPED) {
                    let t2 = Task::new("pdf2txt.py", &["-o", "layer.txt", "in.pdf"], job, timeout_for(size));
                    let o2 = runner.run(&t2)?;
                    ms += o2.duration_ms;
                    if o2.exit_code == Some(0) {
                        Some(String::from_utf8_lossy(&runner.fetch(&format!("{job}/layer.txt"))?).into_owned())
                    } else {
                        None
                    }
                } else {
                    None
                };
                let (md, pages, source) = merge_pages(&side, layer.as_deref());
                let mut r = Rendition::from_md("ocrmypdf", version, source, md, pages, &self.th, ms);
                if source != "ocr" {
                    r.tool = "ocrmypdf+pdfminer".into();
                }
                r
            }
            // 8: encrypted PDF. Not a failure of the tool; the gap closes.
            Some(8) => Rendition::skipped("ocrmypdf", version, short(&o)),
            _ => Rendition::failed("ocrmypdf", version, short(&o), ms),
        };
        runner.remove(job)?;
        Ok(r)
    }
}

// ---------------------------------------------------------------- docling

/// docling through its command line (never the docling-serve queue).
/// Prepared; runs as soon as the docling image is on the host.
pub struct Docling {
    pub ocr_lang: String,
    pub threads: u32,
    pub th: Thresholds,
}

impl Docling {
    pub fn args<'a>(&'a self, threads: &'a str, timeout: &'a str) -> Vec<&'a str> {
        vec![
            "--from", "pdf", "--to", "md", "--image-export-mode", "referenced", "--ocr-lang", &self.ocr_lang,
            "--num-threads", threads, "--document-timeout", timeout, "--output", "out", "in.pdf",
        ]
    }
}

impl Worker for Docling {
    fn name(&self) -> &str {
        "docling"
    }

    fn tool_version(&self, runner: &Runner) -> Result<String, InfraError> {
        let o = runner.run(&Task::new("docling", &["--version"], "/tmp", 120.0))?;
        Ok(o.stdout.lines().find(|l| l.contains("Docling version")).map(|l| l.trim().to_string()).unwrap_or_else(|| first_line(&o.stdout)))
    }

    fn render(&self, runner: &Runner, input: &Path, job: &str, version: &str) -> Result<Rendition, InfraError> {
        let size = std::fs::metadata(input).map(|m| m.len()).unwrap_or(0);
        stage(runner, input, job)?;
        let timeout = timeout_for(size);
        let threads = self.threads.to_string();
        let doc_timeout = format!("{}", (timeout - 30.0).max(60.0) as u64);
        let t = Task::new("docling", &self.args(&threads, &doc_timeout), job, timeout);
        let o = runner.run(&t)?;
        let ms = o.duration_ms;
        let md_file = o.files.iter().find(|f| f.path.starts_with("out/") && f.path.ends_with(".md")).map(|f| f.path.clone());
        let r = match (o.exit_code, md_file) {
            (Some(0), Some(mdp)) => {
                let md = String::from_utf8_lossy(&runner.fetch(&format!("{job}/{mdp}"))?).into_owned();
                let pt = Task::new(
                    "python3",
                    &["-c", "import sys,pypdfium2 as p;print(len(p.PdfDocument(sys.argv[1])))", "in.pdf"],
                    job,
                    60.0,
                );
                let pages = runner.run(&pt).ok().and_then(|p| p.stdout.trim().parse().ok()).unwrap_or(1);
                let mut r = Rendition::from_md("docling", version, "docling", md, pages, &self.th, ms);
                r.images = o.files.iter().filter(|f| f.path.contains("_artifacts/")).map(|f| f.path.clone()).collect();
                r
            }
            _ => Rendition::failed("docling", version, short(&o), ms),
        };
        runner.remove(job)?;
        Ok(r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_ocr_and_text_layer() {
        let side = "Seite eins OCR\n\u{0C}[OCR skipped on page(s) 2]\n\u{0C}Seite drei\n\u{0C}";
        let layer = "x\n\u{0C}Seite zwei aus der Textschicht\n\u{0C}y\n\u{0C}";
        let (md, pages, source) = merge_pages(side, Some(layer));
        assert_eq!(pages, 3);
        assert_eq!(source, "mixed");
        assert!(md.contains("Seite eins OCR"));
        assert!(md.contains("Seite zwei aus der Textschicht"));
        assert!(md.contains("<!-- page 3 -->\n\nSeite drei"));
        assert!(!md.contains("skipped"));
    }

    #[test]
    fn pure_ocr_pages() {
        let (md, pages, source) = merge_pages("a\u{0C}b\u{0C}", None);
        assert_eq!((pages, source), (2, "ocr"));
        assert_eq!(md, "a\n\n<!-- page 2 -->\n\nb\n");
    }

    #[test]
    fn timeout_grows_with_size() {
        assert_eq!(timeout_for(0), 120.0);
        assert_eq!(timeout_for(10_000_000), 320.0);
        assert_eq!(timeout_for(1_000_000_000), 1800.0);
    }

    #[test]
    fn docling_uses_cli_with_referenced_images() {
        let d = Docling { ocr_lang: "de,en".into(), threads: 4, th: Thresholds::default() };
        let a = d.args("4", "600");
        let s = a.join(" ");
        assert!(s.contains("--image-export-mode referenced"));
        assert!(s.contains("--to md"));
        assert!(s.ends_with("in.pdf"));
    }
}
