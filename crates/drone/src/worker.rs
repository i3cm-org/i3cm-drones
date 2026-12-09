//! Workers: task in, rendition out. A worker knows its tool's command line;
//! the runner knows nothing about the tool.
//!
//! Target form is a WASM component (see docs); this first version is native.
//! The trait is shaped so that a WASM guest can implement it with the
//! runner client as host functions.

use crate::runner::{InfraError, Outcome, Runner, Task};
use i3cm_text::{html_to_md, to_mdplain, verdict, Grade, Thresholds, Verdict};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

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
    /// The page count is a guess (a TIFF whose pages could not be counted):
    /// the verdict used one page, and `pages` is not reported.
    #[serde(skip)]
    pub pages_unknown: bool,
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
            pages_unknown: false,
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
            pages_unknown: false,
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
    /// The drone's work directory: flattened images are written there.
    pub work: PathBuf,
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
            // with OCRmyPDF and keeps the pixels as they are. An image with
            // transparent pixels is laid onto white first (as viewers show
            // it): OCR would see black there.
            // In the drone's own work directory (private to it), removed
            // whatever comes of it.
            let tmp = self.work.join(format!("flat-{}", job.trim_start_matches('/').replace('/', "_")));
            let _ = std::fs::remove_dir_all(&tmp);
            let flat = crate::flatten::in_child(input, &ext, &tmp);
            let staged = match &flat {
                crate::flatten::Flat::Done(p) => stage_as(runner, p, job, "in.png").map(|_| "in.png".to_string()),
                other => {
                    if let crate::flatten::Flat::Failed(why) = other {
                        eprintln!("ocrmypdf: flattening {} failed ({why}); the image goes as it is", input.display());
                    }
                    let name = format!("in.{ext}");
                    stage_as(runner, input, job, &name).map(|_| name)
                }
            };
            let _ = std::fs::remove_dir_all(&tmp);
            let name = staged?;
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

/// Image types docling takes as they are (`--from image`, the original
/// bytes): no `img2pdf`, no laying onto white as for OCR.
pub const DOCLING_IMAGE_EXTS: &[&str] = &["tif", "tiff", "jpg", "jpeg", "png", "webp", "bmp", "gif"];

/// Image types docling does not read, handed to it as a PNG copy instead.
/// Empty: in a test run of the tool image (see the manifest's tested
/// version) docling read all six image types as they are, PNG with
/// transparency and multi-page TIFF included; another version may differ.
pub const DOCLING_IMAGE_TO_PNG: &[&str] = &[];

/// docling through its command line (never the docling-serve queue).
pub struct Docling {
    pub ocr_lang: String,
    pub threads: u32,
    pub th: Thresholds,
    /// Further options for the docling CLI (`--ocr-engine tesseract`,
    /// `--pdf-backend pypdfium2`, `--table-mode fast`, `--no-ocr`, …), for
    /// measuring settings; they come after the frame's own.
    pub extra: Vec<String>,
    /// Image types converted to PNG first (by default [`DOCLING_IMAGE_TO_PNG`]).
    pub to_png: Vec<String>,
    /// The drone's work directory: PNG copies are written there.
    pub work: PathBuf,
}

impl Docling {
    /// `format` is the docling input format: `pdf`, `docx`, `pptx`, `xlsx`
    /// or `image`.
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

/// Pages of an image as the drone counts them: a TIFF's pages, one for any
/// other type; `None` for a TIFF that cannot be counted.
pub fn image_pages(input: &Path, ext: &str) -> Option<u32> {
    if ext == "tif" || ext == "tiff" {
        crate::images::tiff_pages(input)
    } else {
        Some(1)
    }
}

impl Worker for Docling {
    fn name(&self) -> &str {
        "docling"
    }

    fn tool_version(&self, runner: &Runner) -> Result<String, InfraError> {
        let o = runner.run(&Task::new("docling", &["--version"], "/tmp", 120.0))?;
        Ok(o.stdout.lines().find(|l| l.contains("Docling version")).map(|l| l.split_once(':').map_or(l, |(_, v)| v).trim().to_string()).unwrap_or_else(|| first_line(&o.stdout)))
    }

    fn render(&self, runner: &Runner, input: &Path, job: &str, version: &str) -> Result<Rendition, InfraError> {
        let size = std::fs::metadata(input).map(|m| m.len()).unwrap_or(0);
        let ext = input.extension().map(|e| e.to_string_lossy().to_ascii_lowercase()).unwrap_or_else(|| "pdf".into());
        let image = DOCLING_IMAGE_EXTS.contains(&ext.as_str());
        let format = match ext.as_str() {
            "pdf" | "docx" | "pptx" | "xlsx" => ext.clone(),
            _ if image => "image".to_string(),
            other => return Ok(Rendition::skipped("docling", version, format!("not a docling format: .{other}"))),
        };
        // Pages of an image are counted here, on the original.
        let image_pages = if image { image_pages(input, &ext) } else { None };
        // A type docling does not read goes as a PNG copy; a copy that cannot
        // be made fails the try (the image has no other way to its text).
        let tmp = self.work.join(format!("png-{}", job.trim_start_matches('/').replace('/', "_")));
        let mut source = input.to_path_buf();
        let mut name = format!("in.{ext}");
        if image && self.to_png.iter().any(|t| t.eq_ignore_ascii_case(&ext)) {
            let _ = std::fs::remove_dir_all(&tmp);
            match crate::flatten::to_png(input, &tmp) {
                Ok(p) => {
                    source = p;
                    name = "in.png".into();
                }
                Err(why) => {
                    let _ = std::fs::remove_dir_all(&tmp);
                    return Ok(Rendition::failed("docling", version, format!("image not converted to PNG for docling: {why}"), 0));
                }
            }
        }
        let staged = stage_as(runner, &source, job, &name);
        let _ = std::fs::remove_dir_all(&tmp);
        staged?;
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
        // Pages of a PDF, from the PDF itself; of an image, as counted above.
        let pages = |md: &str| -> (u32, bool) {
            if image {
                return (image_pages.unwrap_or(1), image_pages.is_none());
            }
            if format != "pdf" {
                // Office formats: docling's page markers, else one.
                return ((md.matches("<!-- page").count() as u32).max(1), false);
            }
            let pt = Task::new(
                "python3",
                &["-c", "import sys,pypdfium2 as p;print(len(p.PdfDocument(sys.argv[1])))", "in.pdf"],
                job,
                60.0,
            );
            (runner.run(&pt).ok().and_then(|p| p.stdout.trim().parse().ok()).unwrap_or(1), false)
        };
        let r = match (o.exit_code, md_file) {
            (Some(0), Some(mdp)) => {
                let md = String::from_utf8_lossy(&runner.fetch(&format!("{job}/{mdp}"))?).into_owned();
                let (n, unknown) = pages(&md);
                let mut r = Rendition::from_md("docling", version, "docling", md, n, &self.th, ms);
                r.pages_unknown = unknown;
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
                let (n, unknown) = pages("");
                let mut r = Rendition::from_md("docling", version, "docling", String::new(), n, &self.th, ms);
                r.pages_unknown = unknown;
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
        let html = o.files.iter().find(|f| f.path.starts_with("out/") && f.path.ends_with(".html")).map(|f| (f.path.clone(), f.size));
        let r = match (o.exit_code, html) {
            // Not fetched whole into memory beyond the text limit.
            (Some(0), Some((_, n))) if n > TEXT_MAX_BYTES => Rendition::skipped("soffice", version, format!("html.limit: {n} bytes of HTML, larger than {} MiB", TEXT_MAX_BYTES >> 20)),
            (Some(0), Some((h, _))) => {
                let text = decode_text(&runner.fetch(&format!("{job}/{h}"))?);
                match html_to_md(&text) {
                    Ok(md) => {
                        // Images LibreOffice writes next to the HTML are not taken
                        // (yet); their references are dropped by mdplain.
                        let mut r = Rendition::from_md("soffice", version, "convert", md, 1, &self.th, ms);
                        r.tool = "soffice+htmd".into();
                        r
                    }
                    Err(e) => html_refused("soffice", version, e, ms),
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

/// HTML beyond the limits of `i3cm_text::html_to_md` (too many tags, too
/// deeply nested) is not converted: `skipped` with the reason, not `failed`.
fn html_refused(tool: &str, version: &str, e: std::io::Error, ms: u64) -> Rendition {
    if e.kind() == std::io::ErrorKind::InvalidData {
        Rendition::skipped(tool, version, format!("html.limit: {e}"))
    } else {
        Rendition::failed(tool, version, format!("htmd: {e}"), ms)
    }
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
                Err(e) => return Ok(html_refused("htmd", version, e, t0.elapsed().as_millis() as u64)),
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
    fn html_beyond_the_limits_is_skipped_not_failed() {
        // 80 000 tags were refused up to 0.1.2; now read.
        assert!(i3cm_text::html_to_md(&"<td>x</td>".repeat(40_000)).is_ok());
        let e = i3cm_text::html_to_md(&"<td>x</td>".repeat(200_001)).unwrap_err();
        let r = html_refused("htmd", "v", e, 1);
        assert_eq!(r.outcome, RenditionOutcome::Skipped);
        assert!(r.note.starts_with("html.limit: "), "{}", r.note);
    }

    #[test]
    fn csv_becomes_a_table() {
        let md = csv_to_md("Datum;Betrag;Text\n2026-01-02;12,50;Miete|Nov\n2026-01-03;3\n");
        assert_eq!(md, "| Datum | Betrag | Text |\n| --- | --- | --- |\n| 2026-01-02 | 12,50 | Miete\\|Nov |\n| 2026-01-03 | 3 |  |\n");
        assert_eq!(i3cm_text::count_tables(&md), 1);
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
        let d = Docling { ocr_lang: "de,en".into(), threads: 4, th: Thresholds::default(), extra: vec!["--ocr-engine".into(), "tesseract".into()], to_png: vec![], work: std::env::temp_dir() };
        let a = d.args("pdf", "in.pdf", "4", "600");
        let s = a.join(" ");
        assert!(s.contains("--image-export-mode referenced"));
        assert!(s.contains("--from pdf --to md"));
        assert!(s.ends_with("--ocr-engine tesseract in.pdf"), "{s}");
        let s = d.args("docx", "in.docx", "4", "600").join(" ");
        assert!(s.contains("--from docx") && s.ends_with("in.docx"));
    }

    type Placed = std::sync::Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>;

    /// A runner in miniature for docling: uploads, placed files, runs
    /// logged; `docling` answers with `exit` and writes `md` to `out/in.md`.
    struct FakeRunner {
        runner: Runner,
        runs: std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
        placed: Placed,
    }

    fn fake_runner(exit: i32, md: &str, stderr: &str) -> FakeRunner {
        use std::collections::HashMap;
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};
        let files: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let blobs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::default();
        let runs: Arc<Mutex<Vec<serde_json::Value>>> = Arc::default();
        let placed: Placed = Arc::default();
        let raw = TcpListener::bind("127.0.0.1:0").unwrap();
        let http = TcpListener::bind("127.0.0.1:0").unwrap();
        let (ra, ha) = (raw.local_addr().unwrap().to_string(), http.local_addr().unwrap().to_string());
        let b = blobs.clone();
        std::thread::spawn(move || {
            for (n, mut s) in raw.incoming().flatten().enumerate() {
                let mut buf = Vec::new();
                s.read_to_end(&mut buf).unwrap();
                let id = format!("u{n}");
                writeln!(s, "{id} {}", buf.len()).unwrap();
                b.lock().unwrap().insert(id, buf);
            }
        });
        let (f, r2, p2, md, stderr) = (files.clone(), runs.clone(), placed.clone(), md.to_string(), stderr.to_string());
        std::thread::spawn(move || {
            for s in http.incoming().flatten() {
                let mut r = BufReader::new(s.try_clone().unwrap());
                let mut line = String::new();
                r.read_line(&mut line).unwrap();
                let mut len = 0;
                loop {
                    let mut h = String::new();
                    r.read_line(&mut h).unwrap();
                    if h.trim().is_empty() {
                        break;
                    }
                    if let Some(v) = h.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; len];
                r.read_exact(&mut body).unwrap();
                let v: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                let target = line.split_whitespace().nth(1).unwrap_or("").to_string();
                let (status, out): (u16, Vec<u8>) = if target.starts_with("/place") {
                    let data = blobs.lock().unwrap().remove(v["id"].as_str().unwrap()).unwrap();
                    p2.lock().unwrap().push((v["path"].as_str().unwrap().to_string(), data.clone()));
                    f.lock().unwrap().insert(v["path"].as_str().unwrap().to_string(), data);
                    (200, b"{}".to_vec())
                } else if target.starts_with("/run") {
                    r2.lock().unwrap().push(v.clone());
                    let cwd = v["cwd"].as_str().unwrap().to_string();
                    let cmd = v["cmd"].as_str().unwrap_or("");
                    let args: Vec<String> = v["args"].as_array().unwrap().iter().map(|a| a.as_str().unwrap().to_string()).collect();
                    let (code, stdout, err) = match cmd {
                        "docling" if args.iter().any(|a| a == "--version") => (0, "Docling version: 2.1".to_string(), String::new()),
                        "docling" => {
                            if exit == 0 {
                                f.lock().unwrap().insert(format!("{cwd}/out/in.md"), md.clone().into_bytes());
                            }
                            (exit, String::new(), stderr.clone())
                        }
                        _ => (0, "1".to_string(), String::new()),
                    };
                    let fs = f.lock().unwrap();
                    let list: Vec<_> = fs.keys().filter_map(|k| k.strip_prefix(&format!("{cwd}/")).map(|r| serde_json::json!({"path": r, "size": 1}))).collect();
                    (200, serde_json::json!({"exit_code": code, "timed_out": false, "duration_ms": 5, "stdout": stdout, "stderr": err, "files": list}).to_string().into_bytes())
                } else if target.starts_with("/file") {
                    let p = target.split("path=").nth(1).unwrap().replace("%2F", "/");
                    match f.lock().unwrap().get(&p) {
                        Some(d) => (200, d.clone()),
                        None => (404, b"{}".to_vec()),
                    }
                } else {
                    let p = v["path"].as_str().unwrap_or("").to_string();
                    f.lock().unwrap().retain(|k, _| !k.starts_with(&p));
                    (200, b"{}".to_vec())
                };
                let mut s = s;
                write!(s, "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", out.len()).unwrap();
                s.write_all(&out).unwrap();
            }
        });
        FakeRunner { runner: Runner::new(&ha, &ra), runs, placed }
    }

    fn docling(to_png: &[&str]) -> Docling {
        Docling { ocr_lang: "de,en".into(), threads: 1, th: Thresholds::default(), extra: vec![], to_png: to_png.iter().map(|s| s.to_string()).collect(), work: std::env::temp_dir() }
    }

    fn input(name: &str, bytes: &[u8]) -> PathBuf {
        let d = std::env::temp_dir().join(format!("docling-in-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let p = d.join(name);
        std::fs::write(&p, bytes).unwrap();
        p
    }

    fn tiff(pages: u32) -> Vec<u8> {
        let mut out = std::io::Cursor::new(Vec::new());
        {
            let mut e = tiff::encoder::TiffEncoder::new(&mut out).unwrap();
            for _ in 0..pages {
                e.write_image::<tiff::encoder::colortype::Gray8>(4, 4, &[0u8; 16]).unwrap();
            }
        }
        out.into_inner()
    }

    const JPEG_HEAD: &[u8] = &[0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0, 1, 1, 0, 0, 1, 0, 1, 0, 0, 0xFF, 0xC0, 0x00, 0x11, 0x08, 0x03, 0x20, 0x03, 0xE8, 3, 1, 0x22, 0, 2, 0x11, 1, 3, 0x11, 1, 0xFF, 0xD9];

    #[test]
    fn docling_takes_an_image_as_it_is() {
        let text = "Ein Absatz mit genug Worten, damit das Urteil Text sieht. ".repeat(40);
        let fk = fake_runner(0, &text, "");
        let p = input("scan.jpg", JPEG_HEAD);
        let r = docling(&[]).render(&fk.runner, &p, "/work/job-1-1", "2.1").unwrap();
        assert_ne!(r.outcome, RenditionOutcome::Skipped);
        assert_eq!((r.verdict.as_ref().unwrap().pages, r.pages_unknown), (1, false));
        let runs = fk.runs.lock().unwrap().clone();
        let d = runs.iter().find(|x| x["cmd"] == "docling").unwrap();
        let args = d["args"].to_string();
        assert!(args.contains("\"--from\",\"image\"") && args.contains("\"in.jpg\""), "{args}");
        assert!(!runs.iter().any(|x| x["cmd"] == "img2pdf" || x["cmd"] == "python3"), "{runs:?}");
        assert_eq!(fk.placed.lock().unwrap()[0], ("/work/job-1-1/in.jpg".to_string(), JPEG_HEAD.to_vec()), "the original bytes");
        // a TIFF of three pages counts three
        let fk = fake_runner(0, &text, "");
        let r = docling(&[]).render(&fk.runner, &input("scan.tif", &tiff(3)), "/work/job-1-2", "2.1").unwrap();
        assert_eq!(r.verdict.unwrap().pages, 3);
        // an unreadable TIFF: pages unknown
        let fk = fake_runner(0, &text, "");
        let r = docling(&[]).render(&fk.runner, &input("bad.tif", b"II*\0junk"), "/work/job-1-3", "2.1").unwrap();
        assert!(r.pages_unknown);
    }

    #[test]
    fn an_image_docling_does_not_read_fails_or_goes_as_png() {
        let mut gif = std::io::Cursor::new(Vec::new());
        image::RgbImage::new(3, 2).write_to(&mut gif, image::ImageFormat::Gif).unwrap();
        let gif = gif.into_inner();
        // without the type in the list: failed, not skipped
        let fk = fake_runner(1, "", "ConversionError: format not supported");
        let r = docling(&[]).render(&fk.runner, &input("a.gif", &gif), "/work/job-2-1", "2.1").unwrap();
        assert_eq!(r.outcome, RenditionOutcome::Failed);
        assert!(r.note.contains("format not supported"), "{}", r.note);
        // in the list: a PNG copy goes to docling
        let fk = fake_runner(1, "", "x");
        docling(&["gif"]).render(&fk.runner, &input("b.gif", &gif), "/work/job-2-2", "2.1").unwrap();
        let placed = fk.placed.lock().unwrap().clone();
        assert_eq!(placed[0].0, "/work/job-2-2/in.png");
        assert!(placed[0].1.starts_with(b"\x89PNG"));
        assert!(fk.runs.lock().unwrap().iter().any(|x| x["args"].to_string().contains("\"in.png\"")));
        // in the list, but no copy possible (two pages, bytes not decoded): failed, no run
        for (name, bytes) in [("c.tif", tiff(2)), ("d.gif", b"GIF89a junk".to_vec())] {
            let fk = fake_runner(0, "x", "");
            let r = docling(&["gif", "tif"]).render(&fk.runner, &input(name, &bytes), "/work/job-2-3", "2.1").unwrap();
            assert_eq!(r.outcome, RenditionOutcome::Failed, "{name}");
            assert!(r.note.contains("PNG"), "{}", r.note);
            assert!(fk.runs.lock().unwrap().is_empty(), "{name}: the runner does not run");
        }
        assert!(DOCLING_IMAGE_TO_PNG.is_empty());
    }
}
