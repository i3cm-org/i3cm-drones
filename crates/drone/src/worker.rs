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
/// `poor`: the tool produced text,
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
    /// Their bytes, fetched before the job directory is removed, keyed by
    /// the path `md` uses. For `ok`, and for `poor` of docling, the last rung
    /// (dms takes texts and images only then).
    #[serde(skip)]
    pub image_data: Vec<(String, Vec<u8>)>,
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
            image_data: vec![],
            tool_ms,
        }
    }

    fn skipped(tool: &str, version: &str, note: String) -> Self {
        Rendition { outcome: RenditionOutcome::Skipped, ..Self::failed(tool, version, note, 0) }
    }

    pub(crate) fn from_md(tool: &str, version: &str, source: &str, md: String, pages: u32, th: &Thresholds, tool_ms: u64) -> Self {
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
            image_data: vec![],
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
    /// Whether the worker calls a tool on a runner (the text worker does not).
    fn needs_runner(&self) -> bool {
        true
    }
    /// Name of the input the document goes in as (components only).
    fn input_name(&self) -> &str {
        "content"
    }
}

fn first_line(s: &str) -> String {
    s.lines().find(|l| !l.trim().is_empty()).unwrap_or("").trim().to_string()
}

/// docling's own report that the conversion ran and the Markdown came out empty.
fn empty_export(o: &Outcome) -> bool {
    !o.timed_out && o.signal.is_none() && o.error.is_none() && o.stderr.contains("Markdown export produced empty output")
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
    stage_as(runner, input, job, "in.pdf")
}

fn stage_as(runner: &Runner, input: &Path, job: &str, name: &str) -> Result<String, InfraError> {
    let (id, _) = runner.upload(input)?;
    let dest = format!("{job}/{name}");
    runner.place(&id, &dest)?;
    Ok(dest)
}

/// Whether a PDF is locked by a user password: only a file that names an
/// `/Encrypt` dictionary is tried, and then by opening it in the tool's own
/// container without a password (an owner password alone still opens). The
/// probe is Python with pikepdf (OCRmyPDF) or pypdfium2 (docling).
pub const ENCRYPTED: &str = "pdf.encrypted";

/// A PDF by content: the file starts with `%PDF-`. Readers accept junk
/// before it; a file named .pdf goes to the tool anyway, so only an unnamed
/// one with junk in front is missed, rather than a text that quotes it taken.
pub fn starts_pdf(head: &[u8]) -> bool {
    head.starts_with(b"%PDF-")
}

fn is_pdf(input: &Path) -> bool {
    let mut head = [0u8; 8];
    let n = std::fs::File::open(input).and_then(|mut f| std::io::Read::read(&mut f, &mut head)).unwrap_or(0);
    starts_pdf(&head[..n])
}

fn names_encrypt(input: &Path) -> bool {
    std::fs::read(input).map(|b| b.windows(8).any(|w| w == b"/Encrypt")).unwrap_or(false)
}

fn locked(runner: &Runner, job: &str, probe: &str) -> Result<bool, InfraError> {
    let o = runner.run(&Task::new("python3", &["-c", probe, "in.pdf"], job, 60.0))?;
    Ok(o.exit_code == Some(3))
}

const PROBE_PIKEPDF: &str = "import sys,pikepdf\ntry:\n pikepdf.open(sys.argv[1]).close()\nexcept pikepdf.PasswordError:\n sys.exit(3)\nexcept Exception:\n sys.exit(0)";
const PROBE_PDFIUM: &str = "import sys,pypdfium2 as p\ntry:\n p.PdfDocument(sys.argv[1])\nexcept Exception as e:\n sys.exit(3 if 'password' in str(e).lower() else 0)";

fn skipped_encrypted(tool: &str, version: &str) -> Rendition {
    Rendition::skipped(tool, version, format!("{ENCRYPTED}: the PDF is locked by a password; a person has to unlock it"))
}

// ---------------------------------------------------------------- OCRmyPDF

pub struct OcrMyPdf {
    pub langs: String,
    pub jobs: u32,
    pub th: Thresholds,
}

/// Image files the OCR family takes; they are turned into a PDF first.
pub const IMAGE_EXTS: &[&str] = &["tif", "tiff", "jpg", "jpeg", "png", "webp", "bmp", "gif"];

const OCR_SKIPPED: &str = "[OCR skipped on page";
/// What the sidecar holds for a page whose OCR did not finish (for example
/// when tesseract hits its own time limit).
const OCR_PAGE_LOST: &str = "[skipped page]";

/// Page numbers named by a marker like `[OCR skipped on page(s) 1-3,5]`.
/// OCRmyPDF folds a run of skipped pages into one sidecar entry.
fn skipped_pages(marker: &str) -> Vec<usize> {
    let Some(start) = marker.find(OCR_SKIPPED) else { return Vec::new() };
    let rest = &marker[start + OCR_SKIPPED.len()..];
    let rest = rest.trim_start_matches("(s)").trim_start();
    let list = rest.split(']').next().unwrap_or("");
    let mut out = Vec::new();
    for part in list.split(',') {
        let part = part.trim();
        let mut ends = part.splitn(2, '-').map(|x| x.trim().parse::<usize>());
        match (ends.next(), ends.next()) {
            (Some(Ok(a)), None) => out.push(a),
            (Some(Ok(a)), Some(Ok(b))) if b >= a && b - a < 100_000 => out.extend(a..=b),
            _ => {}
        }
    }
    out
}

/// Result of joining sidecar and text layer.
#[derive(Debug, PartialEq)]
pub struct Merged {
    pub md: String,
    pub pages: u32,
    pub source: &'static str,
    /// Pages whose OCR was lost (`[skipped page]`); they count as empty.
    pub lost: u32,
}

/// Joins OCR pages and text-layer pages: a page OCRmyPDF skipped (it has
/// text already) is taken from the text layer.
pub fn merge_pages(sidecar: &str, textlayer: Option<&str>) -> Merged {
    let mut ocr: Vec<&str> = sidecar.split('\u{0C}').collect();
    // A trailing form feed leaves an empty last element.
    if ocr.len() > 1 && ocr.last().map(|p| p.trim().is_empty()).unwrap_or(false) {
        ocr.pop();
    }
    let layer: Vec<&str> = textlayer.map(|t| t.split('\u{0C}').collect()).unwrap_or_default();
    let mut pages: Vec<String> = Vec::new();
    let (mut from_ocr, mut from_layer, mut lost) = (0, 0, 0);
    for p in ocr.iter() {
        if p.contains(OCR_SKIPPED) {
            let named = skipped_pages(p);
            // Unreadable marker: assume it stands for the next page only.
            let named = if named.is_empty() { vec![pages.len() + 1] } else { named };
            for n in named {
                // Page numbers are 1-based and follow each other; fill any gap.
                while pages.len() + 1 < n {
                    pages.push(String::new());
                }
                pages.push(layer.get(n - 1).copied().unwrap_or("").trim().to_string());
                from_layer += 1;
            }
        } else if p.trim() == OCR_PAGE_LOST {
            pages.push(String::new());
            lost += 1;
        } else {
            pages.push(p.trim().to_string());
            from_ocr += 1;
        }
    }
    // An empty last OCR page leaves no sidecar entry; the text layer knows
    // the real page count.
    let mut layer_pages = layer.len();
    if layer_pages > 0 && layer[layer_pages - 1].trim().is_empty() {
        layer_pages -= 1;
    }
    while pages.len() < layer_pages {
        pages.push(String::new());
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
    Merged { md, pages: n, source, lost }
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
        let ext = input.extension().map(|e| e.to_string_lossy().to_ascii_lowercase()).unwrap_or_else(|| "pdf".into());
        if IMAGE_EXTS.contains(&ext.as_str()) {
            // Images (multi-page TIFF too) become a PDF first; img2pdf ships
            // with OCRmyPDF and keeps the pixels as they are.
            let name = format!("in.{ext}");
            stage_as(runner, input, job, &name)?;
            let c = runner.run(&Task::new("img2pdf", &[name.as_str(), "-o", "in.pdf"], job, timeout_for(size)))?;
            if c.exit_code != Some(0) {
                let r = Rendition::failed("img2pdf", version, short(&c), c.duration_ms);
                runner.remove(job)?;
                return Ok(r);
            }
        } else {
            // Neither an image nor a PDF (an attachment of unknown type):
            // not for OCR, and no failure of the tool either. A file named
            // .pdf that is none goes to the tool and fails there: a data fault.
            if ext != "pdf" && !is_pdf(input) {
                return Ok(Rendition::skipped("ocrmypdf", version, format!("not a PDF or image (.{ext})")));
            }
            stage(runner, input, job)?;
            if names_encrypt(input) && locked(runner, job, PROBE_PIKEPDF)? {
                runner.remove(job)?;
                return Ok(skipped_encrypted("ocrmypdf", version));
            }
        }
        let jobs = self.jobs.to_string();
        // Tesseract's own limit per page (default 180 s) lost pages under
        // load; the task deadline is the real bound.
        let tess = timeout_for(size).to_string();
        let t = Task::new(
            "ocrmypdf",
            &["--skip-text", "--sidecar", "out.txt", "-l", &self.langs, "--output-type", "none", "--jobs", &jobs,
              "--tesseract-timeout", &tess, "in.pdf", "-"],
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
                let m = merge_pages(&side, layer.as_deref());
                let mut r = Rendition::from_md("ocrmypdf", version, m.source, m.md, m.pages, &self.th, ms);
                if m.source != "ocr" {
                    r.tool = "ocrmypdf+pdfminer".into();
                }
                if m.lost > 0 {
                    r.note = format!("ocr lost on {} page(s)", m.lost);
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

// ---------------------------------------------------------------- text layer

/// The text layer of a PDF as it is, without OCR: the first rung of dms's
/// ladder for PDFs (`stage: "text"`). pdfminer's `pdf2txt.py` from the
/// OCRmyPDF image (no poppler). A scan without a text layer comes out
/// `empty` and goes on to OCR; a PDF locked by a password is `skipped`.
pub struct TextLayer {
    pub th: Thresholds,
}

/// pdfminer writes a glyph without a Unicode mapping as `(cid:123)`; such a
/// text layer is damaged. Each becomes U+FFFD, which the verdict counts, so a
/// layer of mostly unmapped glyphs is poor and goes on to OCR.
pub fn unmapped_as_replacement(layer: &str) -> String {
    let mut out = String::with_capacity(layer.len());
    let mut rest = layer;
    while let Some(i) = rest.find("(cid:") {
        let after = &rest[i + 5..];
        let digits = after.chars().take_while(|c| c.is_ascii_digit()).count();
        if digits > 0 && after[digits..].starts_with(')') {
            out.push_str(&rest[..i]);
            out.push('\u{FFFD}');
            rest = &after[digits + 1..];
        } else {
            out.push_str(&rest[..i + 5]);
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

/// Pages of `pdf2txt.py` output (form feed between pages) as Markdown with
/// the page markers the other workers write.
pub fn layer_md(layer: &str) -> (String, u32) {
    let mut pages: Vec<&str> = layer.split('\u{0C}').collect();
    if pages.len() > 1 && pages.last().map(|p| p.trim().is_empty()).unwrap_or(false) {
        pages.pop();
    }
    let mut md = String::new();
    for (i, p) in pages.iter().enumerate() {
        if i > 0 {
            md.push_str(&format!("\n\n<!-- page {} -->\n\n", i + 1));
        }
        md.push_str(p.trim());
    }
    md.push('\n');
    (md, pages.len().max(1) as u32)
}

impl Worker for TextLayer {
    fn name(&self) -> &str {
        "textlayer"
    }

    fn tool_version(&self, runner: &Runner) -> Result<String, InfraError> {
        let o = runner.run(&Task::new("python3", &["-c", "import pdfminer;print('pdfminer.six', pdfminer.__version__)"], "/work", 60.0))?;
        Ok(first_line(&o.stdout))
    }

    fn render(&self, runner: &Runner, input: &Path, job: &str, version: &str) -> Result<Rendition, InfraError> {
        let size = std::fs::metadata(input).map(|m| m.len()).unwrap_or(0);
        // By content or by name: a PDF may come as .bin from the core; a
        // named .pdf that is none fails in the tool (a data fault, retried).
        let named_pdf = input.extension().is_some_and(|e| e.eq_ignore_ascii_case("pdf"));
        if !named_pdf && !is_pdf(input) {
            return Ok(Rendition::skipped("pdfminer", version, "not a PDF (no %PDF- header)".into()));
        }
        stage(runner, input, job)?;
        if names_encrypt(input) && locked(runner, job, PROBE_PIKEPDF)? {
            runner.remove(job)?;
            return Ok(skipped_encrypted("pdfminer", version));
        }
        let o = runner.run(&Task::new("pdf2txt.py", &["-o", "layer.txt", "in.pdf"], job, timeout_for(size)))?;
        let r = if o.exit_code == Some(0) && o.files.iter().any(|f| f.path == "layer.txt") {
            let layer = String::from_utf8_lossy(&runner.fetch(&format!("{job}/layer.txt"))?).into_owned();
            let (md, pages) = layer_md(&unmapped_as_replacement(&layer));
            Rendition::from_md("pdfminer", version, "textlayer", md, pages, &self.th, o.duration_ms)
        } else {
            Rendition::failed("pdfminer", version, short(&o), o.duration_ms)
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
    /// Further options for the docling CLI (`--ocr-engine tesseract`,
    /// `--pdf-backend pypdfium2`, `--table-mode fast`, `--no-ocr`, …), for
    /// measuring settings; they come after the frame's own.
    pub extra: Vec<String>,
}

impl Docling {
    /// `format` is the docling input format and the file extension: `pdf`,
    /// `docx`, `pptx`, `xlsx`.
    pub fn args<'a>(&'a self, format: &'a str, input: &'a str, threads: &'a str, timeout: &'a str) -> Vec<&'a str> {
        let mut a = vec![
            "--from", format, "--to", "md", "--image-export-mode", "referenced", "--ocr-lang", &self.ocr_lang,
            "--num-threads", threads, "--document-timeout", timeout, "--output", "out",
        ];
        a.extend(self.extra.iter().map(String::as_str));
        a.push(input);
        a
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
        let ext = input.extension().map(|e| e.to_string_lossy().to_ascii_lowercase()).unwrap_or_else(|| "pdf".into());
        let format = match ext.as_str() {
            "pdf" | "docx" | "pptx" | "xlsx" => ext.clone(),
            other => return Ok(Rendition::skipped("docling", version, format!("not a docling format: .{other}"))),
        };
        let name = format!("in.{format}");
        stage_as(runner, input, job, &name)?;
        if format == "pdf" && names_encrypt(input) && locked(runner, job, PROBE_PDFIUM)? {
            runner.remove(job)?;
            return Ok(skipped_encrypted("docling", version));
        }
        let timeout = timeout_for(size);
        let threads = self.threads.to_string();
        let doc_timeout = format!("{}", (timeout - 30.0).max(60.0) as u64);
        let t = Task::new("docling", &self.args(&format, &name, &threads, &doc_timeout), job, timeout);
        let o = runner.run(&t)?;
        let ms = o.duration_ms;
        let md_file = o.files.iter().find(|f| f.path.starts_with("out/") && f.path.ends_with(".md")).map(|f| f.path.clone());
        // Pages of a PDF, from the PDF itself.
        let pdf_pages = || {
            let pt = Task::new(
                "python3",
                &["-c", "import sys,pypdfium2 as p;print(len(p.PdfDocument(sys.argv[1])))", "in.pdf"],
                job,
                60.0,
            );
            runner.run(&pt).ok().and_then(|p| p.stdout.trim().parse().ok()).unwrap_or(1)
        };
        let r = match (o.exit_code, md_file) {
            (Some(0), Some(mdp)) => {
                let md = String::from_utf8_lossy(&runner.fetch(&format!("{job}/{mdp}"))?).into_owned();
                // Pages: from the PDF; for Office formats from docling's page
                // markers, else one.
                let pages = if format == "pdf" { pdf_pages() } else { (md.matches("<!-- page").count() as u32).max(1) };
                let mut r = Rendition::from_md("docling", version, "docling", md, pages, &self.th, ms);
                r.images = o.files.iter().filter(|f| f.path.contains("_artifacts/")).map(|f| f.path.clone()).collect();
                if matches!(r.outcome, RenditionOutcome::Ok | RenditionOutcome::Poor) {
                    for p in &r.images {
                        let bytes = runner.fetch(&format!("{job}/{p}"))?;
                        // md refers to images relative to the output directory.
                        r.image_data.push((p.strip_prefix("out/").unwrap_or(p).to_string(), bytes));
                    }
                }
                r
            }
            // docling ends with 1 when the conversion worked but found no
            // text (it may leave an empty .md behind): a result like an empty
            // one of the other tools, not a failure to try again.
            (Some(1), _) if empty_export(&o) => {
                let pages = if format == "pdf" { pdf_pages() } else { 1 };
                let mut r = Rendition::from_md("docling", version, "docling", String::new(), pages, &self.th, ms);
                // Empty whatever the thresholds say: there is no text at all.
                r.outcome = RenditionOutcome::Empty;
                r.note = "docling: empty Markdown export".into();
                r
            }
            _ => Rendition::failed("docling", version, short(&o), ms),
        };
        runner.remove(job)?;
        Ok(r)
    }
}

// ---------------------------------------------------------------- convert

/// ODF and old Office formats (ODT, ODS, ODP, DOC, XLS, PPT, RTF) through
/// LibreOffice headless: converted to HTML, which keeps tables, then to
/// Markdown with `htmd` in the drone. A private profile directory per job
/// keeps parallel runs apart; `soffice` comes from the tool image (by
/// default the LibreOffice core in the official `collabora/code` image).
pub struct Convert {
    pub soffice: String,
    pub th: Thresholds,
}

/// `soffice.bin` itself: the `soffice` next to it is a shell script, and the
/// official image has no shell.
pub const DEFAULT_SOFFICE: &str = "/opt/collaboraoffice/program/soffice.bin";

/// File extensions the convert family takes.
pub const CONVERT_EXTS: &[&str] = &["odt", "ods", "odp", "doc", "xls", "ppt", "rtf"];

impl Convert {
    pub fn args(job: &str, input: &str) -> Vec<String> {
        vec![
            format!("-env:UserInstallation=file://{job}/profile"),
            "--headless".into(),
            "--norestore".into(),
            "--convert-to".into(),
            "html".into(),
            "--outdir".into(),
            "out".into(),
            input.into(),
        ]
    }
}

impl Worker for Convert {
    fn name(&self) -> &str {
        "convert"
    }

    fn tool_version(&self, runner: &Runner) -> Result<String, InfraError> {
        let o = runner.run(&Task::new(&self.soffice, &["--version"], "/tmp", 120.0))?;
        Ok(first_line(&o.stdout))
    }

    fn render(&self, runner: &Runner, input: &Path, job: &str, version: &str) -> Result<Rendition, InfraError> {
        let size = std::fs::metadata(input).map(|m| m.len()).unwrap_or(0);
        let ext = input.extension().map(|e| e.to_string_lossy().to_ascii_lowercase()).unwrap_or_default();
        if !CONVERT_EXTS.contains(&ext.as_str()) {
            return Ok(Rendition::skipped("soffice", version, format!("not a convert format: .{ext}")));
        }
        let name = format!("in.{ext}");
        stage_as(runner, input, job, &name)?;
        let args = Convert::args(job, &name);
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let o = runner.run(&Task::new(&self.soffice, &refs, job, timeout_for(size)))?;
        let ms = o.duration_ms;
        let html = o.files.iter().find(|f| f.path.starts_with("out/") && f.path.ends_with(".html")).map(|f| f.path.clone());
        let r = match (o.exit_code, html) {
            (Some(0), Some(h)) => {
                let text = decode_text(&runner.fetch(&format!("{job}/{h}"))?);
                match html_to_md(&text) {
                    Ok(md) => {
                        // Images LibreOffice writes next to the HTML are not taken
                        // (yet); their references are dropped by mdplain.
                        let mut r = Rendition::from_md("soffice", version, "convert", md, 1, &self.th, ms);
                        r.tool = "soffice+htmd".into();
                        r
                    }
                    Err(e) => Rendition::failed("soffice", version, format!("htmd: {e}"), ms),
                }
            }
            _ => Rendition::failed("soffice", version, short(&o), ms),
        };
        runner.remove(job)?;
        Ok(r)
    }
}

// ------------------------------------------------------------------- text

/// Text, Markdown, HTML and CSV files: converted inside the drone, no runner
/// and no tool image needed. HTML goes through `htmd` (as the module mail
/// does), CSV becomes a Markdown table. Text that is not UTF-8 is read as
/// Windows-1252, the usual alternative for such files.
pub struct Text {
    pub th: Thresholds,
}

fn decode_text(bytes: &[u8]) -> String {
    let s = match std::str::from_utf8(bytes) {
        Ok(s) => s.trim_start_matches('\u{FEFF}').to_string(),
        Err(_) => encoding_rs::WINDOWS_1252.decode(bytes).0.into_owned(),
    };
    s.replace('\0', "")
}

/// Larger text files are skipped: the conversion runs inside the drone.
pub const TEXT_MAX_BYTES: u64 = 32 << 20;

/// HTML → Markdown without active or invisible content.
pub fn html_to_md(html: &str) -> std::io::Result<String> {
    htmd::HtmlToMarkdown::builder()
        .skip_tags(vec!["script", "style", "iframe", "object", "embed", "noscript", "head", "template", "svg", "form"])
        .build()
        .convert(&promote_headers(html)[..])
}

/// htmd writes a Markdown table only for a table with header cells and
/// flattens the others into paragraphs; LibreOffice (and many mails) write
/// tables of `<td>` only. In a table without `<th>`/`<thead>` and without a
/// nested table, the cells of the first row become header cells.
pub fn promote_headers(html: &str) -> String {
    let lower = html.to_ascii_lowercase();
    let mut out = String::with_capacity(html.len());
    let mut pos = 0;
    while let Some(i) = lower[pos..].find("<table").map(|i| i + pos) {
        let Some(end) = lower[i..].find("</table>").map(|e| e + i + "</table>".len()) else { break };
        out.push_str(&html[pos..i]);
        let seg = &lower[i..end];
        let inner_tables = seg[1..].contains("<table");
        let has_header = seg.contains("<th") || seg.contains("<thead");
        match (inner_tables || has_header, seg.find("<tr"), seg.find("</tr>")) {
            (false, Some(a), Some(b)) if a < b => {
                let row = &html[i + a..i + b];
                let lrow = &lower[i + a..i + b];
                let mut r = String::with_capacity(row.len());
                let mut k = 0;
                while k < row.len() {
                    if lrow[k..].starts_with("<td") && lrow[k + 3..].starts_with(|c: char| c == '>' || c.is_ascii_whitespace()) {
                        r.push_str("<th");
                        k += 3;
                    } else if lrow[k..].starts_with("</td>") {
                        r.push_str("</th>");
                        k += 5;
                    } else {
                        let ch = row[k..].chars().next().unwrap();
                        r.push(ch);
                        k += ch.len_utf8();
                    }
                }
                out.push_str(&html[i..i + a]);
                out.push_str(&r);
                out.push_str(&html[i + b..end]);
            }
            _ => out.push_str(&html[i..end]),
        }
        pos = end;
    }
    out.push_str(&html[pos..]);
    out
}

/// CSV → Markdown table; the delimiter is the most frequent of `;`, `,` and
/// tab in the first line. `|` in cells is escaped.
pub fn csv_to_md(text: &str) -> String {
    let first = text.lines().next().unwrap_or("");
    let delim = b";,\t".iter().copied().max_by_key(|d| first.bytes().filter(|b| b == d).count()).unwrap_or(b',');
    let mut rd = csv::ReaderBuilder::new().delimiter(delim).has_headers(false).flexible(true).from_reader(text.as_bytes());
    let rows: Vec<Vec<String>> = rd
        .records()
        .filter_map(|r| r.ok())
        .map(|r| r.iter().map(|c| c.replace('|', "\\|").replace(['\n', '\r'], " ")).collect())
        .collect();
    let width = rows.iter().map(|r| r.len()).max().unwrap_or(0);
    if width == 0 {
        return String::new();
    }
    let line = |r: &[String]| {
        let cells: Vec<String> = (0..width).map(|i| r.get(i).cloned().unwrap_or_default()).collect();
        format!("| {} |", cells.join(" | "))
    };
    let mut out = vec![line(&rows[0]), format!("|{}", " --- |".repeat(width))];
    out.extend(rows[1..].iter().map(|r| line(r)));
    out.join("\n") + "\n"
}

impl Worker for Text {
    fn name(&self) -> &str {
        "text"
    }

    fn tool_version(&self, _runner: &Runner) -> Result<String, InfraError> {
        Ok(format!("i3cm-drone {}", env!("CARGO_PKG_VERSION")))
    }

    fn needs_runner(&self) -> bool {
        false
    }

    fn render(&self, _runner: &Runner, input: &Path, _job: &str, version: &str) -> Result<Rendition, InfraError> {
        let t0 = std::time::Instant::now();
        let size = std::fs::metadata(input).map(|m| m.len()).unwrap_or(0);
        if size > TEXT_MAX_BYTES {
            return Ok(Rendition::skipped("text", version, format!("{size} bytes, larger than {} MiB", TEXT_MAX_BYTES >> 20)));
        }
        let bytes = std::fs::read(input).map_err(|e| InfraError(format!("read {}: {e}", input.display())))?;
        let ext = input.extension().map(|e| e.to_string_lossy().to_ascii_lowercase()).unwrap_or_default();
        let text = decode_text(&bytes);
        let (tool, md) = match ext.as_str() {
            "html" | "htm" => match html_to_md(&text) {
                Ok(md) => ("htmd", md),
                Err(e) => return Ok(Rendition::failed("htmd", version, format!("htmd: {e}"), t0.elapsed().as_millis() as u64)),
            },
            "csv" => ("csv", csv_to_md(&text)),
            "txt" | "md" | "markdown" => ("copy", text),
            other => return Ok(Rendition::skipped("text", version, format!("not a text format: .{other}"))),
        };
        let md = crate::images::strip_unsafe_links(&md);
        let mut r = Rendition::from_md(tool, version, "text", md, 1, &self.th, t0.elapsed().as_millis() as u64);
        r.tool = format!("i3cm-drone/{tool}");
        Ok(r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_layer_pages_get_markers() {
        let (md, n) = layer_md("Seite eins\n\u{0C}\u{0C}Seite drei\n\u{0C}");
        assert_eq!(n, 3);
        assert_eq!(md, "Seite eins\n\n<!-- page 2 -->\n\n\n\n<!-- page 3 -->\n\nSeite drei\n");
        assert_eq!(layer_md(""), ("\n".to_string(), 1));
        assert_eq!(unmapped_as_replacement("a(cid:12)b(cid:x)(cid:7)"), "a\u{FFFD}b(cid:x)\u{FFFD}");
        let (md, n) = layer_md(&unmapped_as_replacement(&"(cid:3)".repeat(300)));
        let r = Rendition::from_md("pdfminer", "1", "textlayer", md, n, &Thresholds::default(), 1);
        assert_ne!(r.outcome, RenditionOutcome::Ok, "a layer of unmapped glyphs is not ok");
    }

    #[test]
    fn headerless_tables_become_markdown_tables() {
        let html = "<P>Liste</P><TABLE><TR><TD>Name</TD><TD WIDTH=40>Betrag</TD></TR><TR><TD>Müller</TD><TD>12,50 €</TD></TR></TABLE><p>Ende</p>";
        let md = html_to_md(html).unwrap();
        assert!(md.contains("| Name"), "{md}");
        assert!(md.contains("| Müller"), "{md}");
        assert!(md.lines().any(|l| l.starts_with("| -")), "{md}");
        // tables with headers and nested tables stay as they are
        let th = "<table><tr><th>A</th></tr><tr><td>1</td></tr></table>";
        assert_eq!(promote_headers(th), th);
        let nested = "<table><tr><td><table><tr><td>x</td></tr></table></td></tr></table>";
        assert_eq!(promote_headers(nested), nested);
    }


    #[test]
    fn merges_ocr_and_text_layer() {
        let side = "Seite eins OCR\n\u{0C}[OCR skipped on page(s) 2]\n\u{0C}Seite drei\n\u{0C}";
        let layer = "x\n\u{0C}Seite zwei aus der Textschicht\n\u{0C}y\n\u{0C}";
        let Merged { md, pages, source, .. } = merge_pages(side, Some(layer));
        assert_eq!(pages, 3);
        assert_eq!(source, "mixed");
        assert!(md.contains("Seite eins OCR"));
        assert!(md.contains("Seite zwei aus der Textschicht"));
        assert!(md.contains("<!-- page 3 -->\n\nSeite drei"));
        assert!(!md.contains("skipped"));
    }

    #[test]
    fn pure_ocr_pages() {
        let Merged { md, pages, source, .. } = merge_pages("a\u{0C}b\u{0C}", None);
        assert_eq!((pages, source), (2, "ocr"));
        assert_eq!(md, "a\n\n<!-- page 2 -->\n\nb\n");
    }

    #[test]
    fn folded_skip_marker_covers_a_range() {
        // As OCRmyPDF 17 writes it: six text pages in one entry, then a scan.
        let side = "[OCR skipped on page(s) 1-6]\u{0C}Scan text\n\u{0C}";
        let layer: String = (1..=7).map(|i| format!("layer {i}\n\u{0C}")).collect();
        let m = merge_pages(side, Some(&layer));
        assert_eq!((m.pages, m.source, m.lost), (7, "mixed", 0));
        assert!(m.md.starts_with("layer 1"));
        assert!(m.md.contains("<!-- page 6 -->\n\nlayer 6"));
        assert!(m.md.contains("<!-- page 7 -->\n\nScan text"));
        assert!(!m.md.contains("layer 7"));
    }

    #[test]
    fn empty_last_scan_page_still_counts() {
        let layer: String = (1..=3).map(|i| format!("layer {i}\n\u{0C}")).collect();
        let m = merge_pages("[OCR skipped on page(s) 1-2]\u{0C}", Some(&layer));
        assert_eq!((m.pages, m.source), (3, "textlayer"));
    }

    #[test]
    fn skip_marker_lists() {
        assert_eq!(skipped_pages("[OCR skipped on page 4]"), vec![4]);
        assert_eq!(skipped_pages("[OCR skipped on page(s) 1-3, 5]"), vec![1, 2, 3, 5]);
        assert_eq!(skipped_pages("[OCR skipped on page(s) x]"), Vec::<usize>::new());
    }

    #[test]
    fn lost_ocr_page_counts_as_empty() {
        let m = merge_pages("[skipped page]\u{0C}text\u{0C}", None);
        assert_eq!((m.pages, m.lost), (2, 1));
        assert!(!m.md.contains("skipped"));
    }

    #[test]
    fn convert_uses_private_profile_and_html() {
        let a = Convert::args("/work/job-1", "in.odt");
        assert_eq!(a[0], "-env:UserInstallation=file:///work/job-1/profile");
        assert!(a.windows(2).any(|w| w[0] == "--convert-to" && w[1] == "html"));
        assert_eq!(a.last().unwrap(), "in.odt");
    }

    #[test]
    fn html_drops_active_content() {
        let md = html_to_md("<p>Text</p><script>alert(1)</script><style>p{}</style><iframe src=x></iframe><a href=\"javascript:x()\">k</a>").unwrap();
        let md = crate::images::strip_unsafe_links(&md);
        assert!(md.contains("Text") && !md.contains("alert") && !md.contains("p{}") && !md.contains("javascript"), "{md}");
        assert_eq!(decode_text(b"a\0b"), "ab");
    }

    #[test]
    fn csv_becomes_a_table() {
        let md = csv_to_md("Datum;Betrag;Text\n2026-01-02;12,50;Miete|Nov\n2026-01-03;3\n");
        assert_eq!(md, "| Datum | Betrag | Text |\n| --- | --- | --- |\n| 2026-01-02 | 12,50 | Miete\\|Nov |\n| 2026-01-03 | 3 |  |\n");
        assert_eq!(i3cm_mdplain::count_tables(&md), 1);
    }

    #[test]
    fn text_worker_converts_without_runner() {
        let dir = std::env::temp_dir().join(format!("text-worker-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let rn = Runner::new("127.0.0.1:9", "127.0.0.1:9");
        let w = Text { th: Thresholds::default() };
        let html = dir.join("a.html");
        std::fs::write(&html, "<h1>Rechnung</h1><p>Betrag <b>12 EUR</b> für die Leistung im November, zahlbar binnen 14 Tagen ohne Abzug auf das bekannte Konto der Hausverwaltung.</p>").unwrap();
        let r = w.render(&rn, &html, "", "v").unwrap();
        assert_eq!(r.outcome, RenditionOutcome::Ok, "{:?}", r.verdict);
        assert!(r.md.starts_with("# Rechnung"));
        let latin = dir.join("b.txt");
        let mut bytes = b"Gr\xfc\xdfe aus K\xf6ln, ".to_vec();
        bytes.extend(std::iter::repeat_n(b'x', 120));
        std::fs::write(&latin, bytes).unwrap();
        let r = w.render(&rn, &latin, "", "v").unwrap();
        assert!(r.md.starts_with("Grüße aus Köln"));
        let other = dir.join("c.pdf");
        std::fs::write(&other, b"%PDF").unwrap();
        assert_eq!(w.render(&rn, &other, "", "v").unwrap().outcome, RenditionOutcome::Skipped);
    }

    #[test]
    fn timeout_grows_with_size() {
        assert_eq!(timeout_for(0), 120.0);
        assert_eq!(timeout_for(10_000_000), 320.0);
        assert_eq!(timeout_for(1_000_000_000), 1800.0);
    }

    #[test]
    fn docling_empty_export_is_empty_not_failed() {
        let mut o = Outcome {
            exit_code: Some(1),
            stderr: "INFO Finished converting document in.pdf\nERROR docling.cli.main: Markdown export produced empty output for in.pdf".into(),
            ..Default::default()
        };
        assert!(empty_export(&o));
        o.timed_out = true;
        assert!(!empty_export(&o));
        o.timed_out = false;
        o.signal = Some(9);
        assert!(!empty_export(&o));
        o.signal = None;
        o.error = Some("runner gone".into());
        assert!(!empty_export(&o));
        let other = Outcome { exit_code: Some(1), stderr: "Traceback: out of memory".into(), ..Default::default() };
        assert!(!empty_export(&other));
        let r = Rendition::from_md("docling", "v", "docling", String::new(), 2, &Thresholds::default(), 0);
        assert_eq!(r.outcome, RenditionOutcome::Empty);
    }

    #[test]
    fn docling_uses_cli_with_referenced_images() {
        let d = Docling { ocr_lang: "de,en".into(), threads: 4, th: Thresholds::default(), extra: vec!["--ocr-engine".into(), "tesseract".into()] };
        let a = d.args("pdf", "in.pdf", "4", "600");
        let s = a.join(" ");
        assert!(s.contains("--image-export-mode referenced"));
        assert!(s.contains("--from pdf --to md"));
        assert!(s.ends_with("--ocr-engine tesseract in.pdf"), "{s}");
        let s = d.args("docx", "in.docx", "4", "600").join(" ");
        assert!(s.contains("--from docx") && s.ends_with("in.docx"));
    }
}
