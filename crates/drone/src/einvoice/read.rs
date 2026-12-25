//! Finds and reads an e-invoice: XRechnung UBL (Invoice, CreditNote), CII
//! (CrossIndustryInvoice), and CII embedded in a PDF (ZUGFeRD, Factur-X).
//!
//! Only a minimal core of EN 16931 is taken, for the invoice data the drone
//! writes. Notes carry fixed codes and paths (the business terms of
//! EN 16931, `BT-1` and so on), never a value from the document.

use super::pdf::{self, FileError, PdfError};
use serde_json::{json, Map, Value};
use std::time::Instant;

pub const UBL_INVOICE: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
pub const UBL_CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
pub const CII: &str = "urn:un:unece:uncefact:data:standard:CrossIndustryInvoice:100";
const RAM: &str = "urn:un:unece:uncefact:data:standard:ReusableAggregateBusinessInformationEntity:100";
const UDT: &str = "urn:un:unece:uncefact:data:standard:UnqualifiedDataType:100";

/// The names an invoice embedded in a PDF goes by (Factur-X, ZUGFeRD 2,
/// XRechnung), compared without case.
pub const INVOICE_FILES: &[&str] = &["factur-x.xml", "zugferd-invoice.xml", "xrechnung.xml"];

/// Notes at most (dms keeps 100).
pub const MAX_NOTES: usize = 100;

/// A text of the invoice at most, in characters.
const MAX_TEXT: usize = 1024;

/// The bounds of one reading.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Bytes of XML at most (the content or one embedded file).
    pub xml: usize,
    /// Nodes of one XML tree at most.
    pub nodes: u32,
    pub pdf: pdf::Limits,
}

impl Limits {
    pub fn with_deadline(xml: usize, inflate: usize, deadline: Instant) -> Limits {
        Limits {
            xml,
            nodes: 1_000_000,
            pdf: pdf::Limits { depth: 64, objects: 500_000, stream: inflate, file: xml.saturating_add(1), total: inflate, tree: 32, files: 1000, elements: 2_000_000, deadline },
        }
    }
}

/// A note of `finishEInvoice`: a fixed code, a fixed path, a count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Note {
    pub code: &'static str,
    pub path: Option<&'static str>,
    pub count: Option<u64>,
}

impl Note {
    pub fn code(code: &'static str) -> Note {
        Note { code, path: None, count: None }
    }

    pub fn at(code: &'static str, path: &'static str) -> Note {
        Note { code, path: Some(path), count: Some(1) }
    }

    pub fn json(&self) -> Value {
        let mut m = Map::new();
        m.insert("code".into(), json!(self.code));
        if let Some(p) = self.path {
            m.insert("path".into(), json!(p));
        }
        if let Some(c) = self.count {
            m.insert("count".into(), json!(c));
        }
        Value::Object(m)
    }
}

/// The syntax of an invoice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Syntax {
    Ubl,
    Cii,
}

impl Syntax {
    pub fn name(self) -> &'static str {
        match self {
            Syntax::Ubl => "ubl",
            Syntax::Cii => "cii",
        }
    }
}

/// The core of an invoice (EN 16931).
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Invoice {
    pub number: String,
    pub issue_date: String,
    pub type_code: String,
    pub currency: String,
    pub seller_name: String,
    pub seller_vat: Option<String>,
    pub buyer_name: String,
    pub buyer_vat: Option<String>,
    pub net: String,
    pub tax: Option<String>,
    pub gross: String,
    pub payable: String,
    pub due_date: Option<String>,
    pub lines: usize,
}

impl Invoice {
    /// The attributes of the data written, every key named (`null` for a
    /// value the invoice does not give, so that an update clears it).
    pub fn attributes(&self, syntax: Syntax, source: &str, content_hash: &str) -> Map<String, Value> {
        let o = |v: &Option<String>| v.as_ref().map(|s| json!(s)).unwrap_or(Value::Null);
        let v = json!({
            "invoiceNumber": self.number,
            "issueDate": self.issue_date,
            "typeCode": self.type_code,
            "currency": self.currency,
            "sellerName": self.seller_name,
            "sellerVatId": o(&self.seller_vat),
            "buyerName": self.buyer_name,
            "buyerVatId": o(&self.buyer_vat),
            "netAmount": self.net,
            "taxAmount": o(&self.tax),
            "grossAmount": self.gross,
            "payableAmount": self.payable,
            "dueDate": o(&self.due_date),
            "lineCount": self.lines,
            "syntax": syntax.name(),
            "source": source,
            "contentHash": content_hash,
        });
        match v {
            Value::Object(m) => m,
            _ => Map::new(),
        }
    }
}

/// What reading the content gave.
#[derive(Debug, PartialEq, Eq)]
pub enum Read {
    /// An invoice, its syntax, where it was (`xml` or `pdf`), notes.
    Found(Box<Invoice>, Syntax, &'static str, Vec<Note>),
    /// No invoice.
    None(Vec<Note>),
    /// An invoice that cannot be read.
    Failed(Vec<Note>),
    /// The time ran out.
    Timeout,
    /// A PDF too complex for the bounds (the bound's name).
    TooComplex(&'static str),
}

/// The codes of notes the reader gives; an answer of the reading child
/// with another code is not taken.
pub const CODES: &[&str] = &["einvoice.none", "einvoice.no_invoice", "einvoice.invalid", "einvoice.too_large", "einvoice.dtd", "einvoice.entity", "einvoice.pdf_encrypted", "einvoice.attachment_skipped"];

/// The paths of notes: business terms of EN 16931 and fixed places.
pub const PATHS: &[&str] = &[
    "xml", "xml.encoding", "xml.nodes", "pdf.attachment", "pdf.filter", "pdf.root", "BT-1", "BT-2", "BT-3", "BT-5", "BT-9", "BT-27", "BT-31", "BT-44", "BT-48", "BT-109", "BT-110", "BT-112", "BT-115", "BG-25",
];

/// The bounds of the PDF reader, by name.
pub const BOUNDS: &[&str] = &["depth", "objects", "inflate", "name tree", "files", "elements", "syntax"];

fn known(list: &'static [&'static str], s: &str) -> Option<&'static str> {
    list.iter().find(|k| **k == s).copied()
}

/// A reading as one line of JSON (the reading child's answer).
pub fn answer(r: &Read) -> Value {
    let notes = |n: &[Note]| Value::Array(n.iter().map(Note::json).collect());
    match r {
        Read::Found(i, syntax, source, n) => json!({"read": "found", "invoice": i, "syntax": syntax.name(), "source": source, "notes": notes(n)}),
        Read::None(n) => json!({"read": "none", "notes": notes(n)}),
        Read::Failed(n) => json!({"read": "failed", "notes": notes(n)}),
        Read::Timeout => json!({"read": "timeout"}),
        Read::TooComplex(b) => json!({"read": "too_complex", "bound": b}),
    }
}

/// The reading an answer of the child names; `None` for one that does not
/// fit (unknown codes or paths, a malformed invoice): the child's answer
/// is not trusted further than the parent can check it.
pub fn from_answer(v: &Value) -> Option<Read> {
    let notes = || -> Option<Vec<Note>> {
        let a = v["notes"].as_array()?;
        if a.len() > MAX_NOTES {
            return None;
        }
        a.iter()
            .map(|n| {
                let code = known(CODES, n["code"].as_str()?)?;
                let path = match n.get("path") {
                    None | Some(Value::Null) => None,
                    Some(p) => Some(known(PATHS, p.as_str()?)?),
                };
                let count = match n.get("count") {
                    None | Some(Value::Null) => None,
                    Some(c) => Some(c.as_u64()?),
                };
                Some(Note { code, path, count })
            })
            .collect()
    };
    Some(match v["read"].as_str()? {
        "found" => {
            let inv: Invoice = serde_json::from_value(v["invoice"].clone()).ok()?;
            let texts = [&inv.number, &inv.issue_date, &inv.type_code, &inv.currency, &inv.seller_name, &inv.buyer_name, &inv.net, &inv.gross, &inv.payable];
            let optional = [&inv.seller_vat, &inv.buyer_vat, &inv.tax, &inv.due_date];
            if texts.iter().any(|t| t.chars().count() > MAX_TEXT) || optional.iter().any(|t| t.as_ref().is_some_and(|t| t.chars().count() > MAX_TEXT)) {
                return None;
            }
            let syntax = match v["syntax"].as_str()? {
                "ubl" => Syntax::Ubl,
                "cii" => Syntax::Cii,
                _ => return None,
            };
            let source = match v["source"].as_str()? {
                "xml" => "xml",
                "pdf" => "pdf",
                _ => return None,
            };
            Read::Found(Box::new(inv), syntax, source, notes()?)
        }
        "none" => Read::None(notes()?),
        "failed" => Read::Failed(notes()?),
        "timeout" => Read::Timeout,
        "too_complex" => Read::TooComplex(known(BOUNDS, v["bound"].as_str()?)?),
        _ => return None,
    })
}

/// What the content is, by its media type, else by its first bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Media {
    Xml,
    Pdf,
}

impl Media {
    pub fn of(media_type: &str, bytes: &[u8]) -> Media {
        let t = media_type.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        match t.as_str() {
            "application/pdf" => Media::Pdf,
            "application/xml" | "text/xml" => Media::Xml,
            _ if pdf::is_pdf(bytes) => Media::Pdf,
            _ => Media::Xml,
        }
    }
}

/// Reads the content.
pub fn read(bytes: &[u8], media: Media, lim: &Limits) -> Read {
    match media {
        Media::Xml => read_xml_content(bytes, lim),
        Media::Pdf => read_pdf(bytes, lim),
    }
}

fn read_xml_content(bytes: &[u8], lim: &Limits) -> Read {
    let no_invoice = || Read::None(vec![Note::code("einvoice.none"), Note::code("einvoice.no_invoice")]);
    if bytes.len() > lim.xml {
        // too large to parse: an invoice by its root fails, other XML is none
        let head = String::from_utf8_lossy(&bytes[..bytes.len().min(64 << 10)]);
        return match sniff_root(&head) {
            Some(r) if is_invoice_root(&r) => Read::Failed(vec![Note::at("einvoice.too_large", "xml")]),
            _ => no_invoice(),
        };
    }
    match xml_invoice(bytes, lim) {
        Xml::Invoice(inv, syntax) => found_or_failed(*inv, syntax, "xml", vec![]),
        Xml::Other => no_invoice(),
        Xml::Bad(n) => Read::Failed(vec![n]),
    }
}

fn found_or_failed(inv: Result<Invoice, Vec<Note>>, syntax: Syntax, source: &'static str, mut notes: Vec<Note>) -> Read {
    match inv {
        Ok(i) => Read::Found(Box::new(i), syntax, source, notes),
        Err(bad) => {
            notes.extend(bad);
            notes.truncate(MAX_NOTES);
            Read::Failed(notes)
        }
    }
}

fn read_pdf(bytes: &[u8], lim: &Limits) -> Read {
    let files = match pdf::embedded_files(bytes, &lim.pdf) {
        Ok(f) => f,
        Err(PdfError::Timeout) => return Read::Timeout,
        Err(PdfError::Limit(what)) => return Read::TooComplex(what),
        Err(PdfError::Encrypted) => return Read::None(vec![Note::code("einvoice.none"), Note::code("einvoice.pdf_encrypted")]),
    };
    // the files under an invoice's name first, in the order of the names
    let rank = |name: &str| {
        let n = name.rsplit(['/', '\\']).next().unwrap_or(name).to_ascii_lowercase();
        INVOICE_FILES.iter().position(|f| *f == n).unwrap_or(if n.ends_with(".xml") { INVOICE_FILES.len() } else { usize::MAX })
    };
    let mut ranked: Vec<(usize, &pdf::Embedded)> = files.iter().map(|f| (rank(&f.name), f)).filter(|(r, _)| *r != usize::MAX).collect();
    ranked.sort_by_key(|(r, _)| *r);
    let mut notes = Vec::new();
    let mut skipped = 0u64;
    for (r, f) in ranked {
        if Instant::now() >= lim.pdf.deadline {
            return Read::Timeout;
        }
        let named = r < INVOICE_FILES.len();
        let data = match &f.data {
            Ok(d) if d.len() <= lim.xml => d,
            Ok(_) | Err(FileError::TooLarge) if named => return Read::Failed(vec![Note::at("einvoice.too_large", "pdf.attachment")]),
            Err(FileError::Filter) if named => return Read::Failed(vec![Note::at("einvoice.invalid", "pdf.filter")]),
            Err(FileError::Damaged) if named => return Read::Failed(vec![Note::at("einvoice.invalid", "pdf.attachment")]),
            _ => {
                skipped += 1;
                continue;
            }
        };
        match xml_invoice(data, lim) {
            Xml::Invoice(inv, syntax) => {
                if skipped > 0 {
                    notes.push(Note { code: "einvoice.attachment_skipped", path: None, count: Some(skipped) });
                }
                return found_or_failed(*inv, syntax, "pdf", notes);
            }
            // a file under an invoice's name that holds none: named, not read
            Xml::Other if named => return Read::Failed(vec![Note::at("einvoice.invalid", "pdf.root")]),
            // an invoice by its root that cannot be read
            Xml::Bad(n) => return Read::Failed(vec![n]),
            Xml::Other => skipped += 1,
        }
    }
    let mut n = vec![Note::code("einvoice.none")];
    if skipped > 0 {
        n.push(Note { code: "einvoice.attachment_skipped", path: None, count: Some(skipped) });
    }
    Read::None(n)
}

enum Xml {
    /// An invoice root: its core, or what is wrong with it.
    Invoice(Box<Result<Invoice, Vec<Note>>>, Syntax),
    /// No invoice: another root, or XML not read far enough to know it.
    Other,
    /// An invoice root, not readable as XML (a DTD, an entity, damaged).
    Bad(Note),
}

/// The text of XML bytes: UTF-8 or UTF-16 by their mark, else the
/// encoding the declaration names.
fn decode(bytes: &[u8]) -> Option<String> {
    if let Some((enc, bom)) = encoding_rs::Encoding::for_bom(bytes) {
        let (t, bad) = enc.decode_without_bom_handling(&bytes[bom..]);
        return (!bad).then(|| t.into_owned());
    }
    let head = String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
    let label = head.strip_prefix("<?xml").and_then(|h| {
        let h = &h[..h.find("?>")?];
        let at = h.find("encoding")?;
        let rest = h[at + 8..].trim_start().strip_prefix('=')?.trim_start();
        let q = rest.chars().next().filter(|q| *q == '"' || *q == '\'')?;
        let rest = &rest[q.len_utf8()..];
        Some(rest[..rest.find(q)?].to_string())
    });
    let enc = label.and_then(|l| encoding_rs::Encoding::for_label(l.as_bytes())).unwrap_or(encoding_rs::UTF_8);
    let (t, bad) = enc.decode_without_bom_handling(bytes);
    (!bad).then(|| t.into_owned())
}

/// The root element of XML text as far as it can be seen without a
/// parser: its namespace (from the root's own `xmlns` attributes) and
/// local name. `None` when no root start tag is found.
fn sniff_root(t: &str) -> Option<(String, String)> {
    let mut s = t.trim_start_matches('\u{feff}');
    let tag = loop {
        s = s.trim_start();
        if s.starts_with("<?") {
            s = &s[s.find("?>")? + 2..];
        } else if s.starts_with("<!--") {
            s = &s[s.find("-->")? + 3..];
        } else if s.starts_with("<!") {
            // a document type, with an internal subset in brackets
            let close = s.find('>')?;
            let end = match s.find('[') {
                Some(b) if b < close => {
                    let c = b + s[b..].find(']')?;
                    c + s[c..].find('>')?
                }
                _ => close,
            };
            s = &s[end + 1..];
        } else {
            let rest = s.strip_prefix('<')?;
            let mut end = rest.find('>').unwrap_or(rest.len()).min(16 << 10);
            // the cut on a char boundary: a long tag of wide characters
            while !rest.is_char_boundary(end) {
                end -= 1;
            }
            break &rest[..end];
        }
    };
    let name_end = tag.find(|c: char| c.is_whitespace() || c == '/').unwrap_or(tag.len());
    let name = &tag[..name_end];
    if name.is_empty() {
        return None;
    }
    let (prefix, local) = match name.split_once(':') {
        Some((p, l)) => (Some(p), l),
        None => (None, name),
    };
    let attr = match prefix {
        Some(p) => format!("xmlns:{p}"),
        None => "xmlns".to_string(),
    };
    let mut ns = String::new();
    let mut rest = &tag[name_end..];
    while let Some(at) = rest.find(&attr) {
        let after = rest[at + attr.len()..].trim_start();
        if let Some(v) = after.strip_prefix('=') {
            let v = v.trim_start();
            if let Some(q) = v.chars().next().filter(|q| *q == '"' || *q == '\'') {
                let v = &v[q.len_utf8()..];
                if let Some(e) = v.find(q) {
                    ns = v[..e].to_string();
                    break;
                }
            }
        }
        rest = &rest[at + attr.len()..];
    }
    Some((ns, local.to_string()))
}

fn is_invoice_root((ns, local): &(String, String)) -> bool {
    matches!((ns.as_str(), local.as_str()), (UBL_INVOICE, "Invoice") | (UBL_CREDIT_NOTE, "CreditNote") | (CII, "CrossIndustryInvoice"))
}

fn xml_invoice(bytes: &[u8], lim: &Limits) -> Xml {
    // what is wrong counts only for an invoice by its root; other XML,
    // and XML whose root cannot be seen, holds no invoice
    let bad = |text: &str, n: Note| if sniff_root(text).is_some_and(|r| is_invoice_root(&r)) { Xml::Bad(n) } else { Xml::Other };
    let Some(text) = decode(bytes) else { return bad(&String::from_utf8_lossy(bytes), Note::at("einvoice.invalid", "xml.encoding")) };
    let opt = roxmltree::ParsingOptions { allow_dtd: false, nodes_limit: lim.nodes, ..roxmltree::ParsingOptions::default() };
    let doc = match roxmltree::Document::parse_with_options(&text, opt) {
        Ok(d) => d,
        Err(roxmltree::Error::DtdDetected) => return bad(&text, Note::at("einvoice.dtd", "xml")),
        Err(roxmltree::Error::UnknownEntityReference(..) | roxmltree::Error::EntityReferenceLoop(..)) => return bad(&text, Note::at("einvoice.entity", "xml")),
        Err(roxmltree::Error::NodesLimitReached) => return bad(&text, Note::at("einvoice.too_large", "xml.nodes")),
        Err(_) => return bad(&text, Note::at("einvoice.invalid", "xml")),
    };
    let root = doc.root_element();
    let ns = root.tag_name().namespace().unwrap_or("");
    match (ns, root.tag_name().name()) {
        (UBL_INVOICE, "Invoice") => Xml::Invoice(Box::new(ubl(root, false)), Syntax::Ubl),
        (UBL_CREDIT_NOTE, "CreditNote") => Xml::Invoice(Box::new(ubl(root, true)), Syntax::Ubl),
        (CII, "CrossIndustryInvoice") => Xml::Invoice(Box::new(cii(root)), Syntax::Cii),
        _ => Xml::Other,
    }
}

type Node<'a, 'i> = roxmltree::Node<'a, 'i>;

fn child<'a, 'i>(n: Node<'a, 'i>, ns: &str, name: &str) -> Option<Node<'a, 'i>> {
    n.children().find(|c| c.is_element() && c.tag_name().name() == name && c.tag_name().namespace() == Some(ns))
}

fn children<'a, 'i>(n: Node<'a, 'i>, ns: &'a str, name: &'a str) -> impl Iterator<Item = Node<'a, 'i>> + 'a {
    n.children().filter(move |c| c.is_element() && c.tag_name().name() == name && c.tag_name().namespace() == Some(ns))
}

fn path<'a, 'i>(mut n: Node<'a, 'i>, steps: &[(&str, &str)]) -> Option<Node<'a, 'i>> {
    for (ns, name) in steps {
        n = child(n, ns, name)?;
    }
    Some(n)
}

fn text(n: Option<Node>) -> Option<String> {
    let t: String = n?.text()?.trim().to_string();
    (!t.is_empty()).then_some(t)
}

/// The core values, checked: what is missing or malformed is named by its
/// business term.
struct Check {
    bad: Vec<Note>,
}

impl Check {
    fn need(&mut self, bt: &'static str, v: Option<String>, ok: fn(&str) -> bool) -> String {
        match v {
            Some(v) if v.chars().count() <= MAX_TEXT && ok(&v) => v,
            _ => {
                self.bad.push(Note::at("einvoice.invalid", bt));
                String::new()
            }
        }
    }

    fn may(&mut self, bt: &'static str, v: Option<String>, ok: fn(&str) -> bool) -> Option<String> {
        let v = v?;
        if v.chars().count() <= MAX_TEXT && ok(&v) {
            Some(v)
        } else {
            self.bad.push(Note::at("einvoice.invalid", bt));
            None
        }
    }
}

fn any(_: &str) -> bool {
    true
}

fn is_date(s: &str) -> bool {
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok() && s.len() == 10
}

fn is_amount(s: &str) -> bool {
    let s = s.strip_prefix('-').unwrap_or(s);
    let (i, f) = s.split_once('.').unwrap_or((s, "0"));
    !i.is_empty() && !f.is_empty() && s.len() <= 32 && i.bytes().all(|b| b.is_ascii_digit()) && f.bytes().all(|b| b.is_ascii_digit())
}

fn is_currency(s: &str) -> bool {
    s.len() == 3 && s.bytes().all(|b| b.is_ascii_uppercase())
}

fn is_type_code(s: &str) -> bool {
    (1..=3).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())
}

/// A date of CII (`udt:DateTimeString`, format 102: `YYYYMMDD`) as
/// `YYYY-MM-DD`; another format as given (and so not a date).
fn cii_date(n: Option<Node>) -> Option<String> {
    let s = path(n?, &[(UDT, "DateTimeString")]);
    let fmt = s.and_then(|s| s.attribute("format")).unwrap_or("102");
    let t = text(s)?;
    if fmt == "102" && t.len() == 8 && t.bytes().all(|b| b.is_ascii_digit()) {
        return Some(format!("{}-{}-{}", &t[..4], &t[4..6], &t[6..]));
    }
    Some(t)
}

/// An amount among siblings: the one in `currency` when they name one
/// (a tax total in the invoice's currency), else the first.
fn amount_in<'a, 'i: 'a>(nodes: impl Iterator<Item = Node<'a, 'i>>, currency: &str) -> Option<String> {
    let all: Vec<Node> = nodes.take(16).collect();
    let pick = all.iter().find(|n| n.attribute("currencyID") == Some(currency)).or(all.first());
    text(pick.copied())
}

fn ubl(root: Node, credit: bool) -> Result<Invoice, Vec<Note>> {
    let mut c = Check { bad: vec![] };
    let party = |role: &str| path(root, &[(CAC, role), (CAC, "Party")]);
    let name = |p: Option<Node>| p.and_then(|p| text(path(p, &[(CAC, "PartyLegalEntity"), (CBC, "RegistrationName")])).or_else(|| text(path(p, &[(CAC, "PartyName"), (CBC, "Name")]))));
    let vat = |p: Option<Node>| {
        let p = p?;
        let schemes: Vec<Node> = children(p, CAC, "PartyTaxScheme").take(8).collect();
        let pick = schemes.iter().find(|s| text(path(**s, &[(CAC, "TaxScheme"), (CBC, "ID")])).as_deref() == Some("VAT")).or(schemes.first());
        text(pick.and_then(|s| child(*s, CBC, "CompanyID")))
    };
    let seller = party("AccountingSupplierParty");
    let buyer = party("AccountingCustomerParty");
    let total = child(root, CAC, "LegalMonetaryTotal");
    let at = |n: &str| text(total.and_then(|t| child(t, CBC, n)));
    let currency = c.need("BT-5", text(child(root, CBC, "DocumentCurrencyCode")), is_currency);
    let due = text(child(root, CBC, "DueDate")).or_else(|| text(path(root, &[(CAC, "PaymentMeans"), (CBC, "PaymentDueDate")])));
    let line = if credit { "CreditNoteLine" } else { "InvoiceLine" };
    let inv = Invoice {
        number: c.need("BT-1", text(child(root, CBC, "ID")), any),
        issue_date: c.need("BT-2", text(child(root, CBC, "IssueDate")), is_date),
        type_code: c.need("BT-3", text(child(root, CBC, if credit { "CreditNoteTypeCode" } else { "InvoiceTypeCode" })), is_type_code),
        seller_name: c.need("BT-27", name(seller), any),
        seller_vat: c.may("BT-31", vat(seller), any),
        buyer_name: c.need("BT-44", name(buyer), any),
        buyer_vat: c.may("BT-48", vat(buyer), any),
        net: c.need("BT-109", at("TaxExclusiveAmount"), is_amount),
        tax: c.may("BT-110", amount_in(children(root, CAC, "TaxTotal").filter_map(|t| child(t, CBC, "TaxAmount")), &currency), is_amount),
        gross: c.need("BT-112", at("TaxInclusiveAmount"), is_amount),
        payable: c.need("BT-115", at("PayableAmount"), is_amount),
        due_date: c.may("BT-9", due, is_date),
        lines: children(root, CAC, line).count(),
        currency,
    };
    finish(c, inv)
}

fn cii(root: Node) -> Result<Invoice, Vec<Note>> {
    let mut c = Check { bad: vec![] };
    let doc = child(root, RSM, "ExchangedDocument");
    let tx = child(root, RSM, "SupplyChainTradeTransaction");
    let agreement = tx.and_then(|t| child(t, RAM, "ApplicableHeaderTradeAgreement"));
    let settlement = tx.and_then(|t| child(t, RAM, "ApplicableHeaderTradeSettlement"));
    let party = |role: &str| agreement.and_then(|a| child(a, RAM, role));
    let vat = |p: Option<Node>| {
        let regs: Vec<Node> = p.into_iter().flat_map(|p| children(p, RAM, "SpecifiedTaxRegistration")).take(8).filter_map(|r| child(r, RAM, "ID")).collect();
        text(regs.iter().find(|r| r.attribute("schemeID") == Some("VA")).copied())
    };
    let seller = party("SellerTradeParty");
    let buyer = party("BuyerTradeParty");
    let sum = settlement.and_then(|s| child(s, RAM, "SpecifiedTradeSettlementHeaderMonetarySummation"));
    let at = |n: &str| text(sum.and_then(|s| child(s, RAM, n)));
    let currency = c.need("BT-5", text(settlement.and_then(|s| child(s, RAM, "InvoiceCurrencyCode"))), is_currency);
    let due = settlement.and_then(|s| children(s, RAM, "SpecifiedTradePaymentTerms").find_map(|t| cii_date(child(t, RAM, "DueDateDateTime"))));
    let inv = Invoice {
        number: c.need("BT-1", text(doc.and_then(|d| child(d, RAM, "ID"))), any),
        issue_date: c.need("BT-2", cii_date(doc.and_then(|d| child(d, RAM, "IssueDateTime"))), is_date),
        type_code: c.need("BT-3", text(doc.and_then(|d| child(d, RAM, "TypeCode"))), is_type_code),
        seller_name: c.need("BT-27", text(seller.and_then(|p| child(p, RAM, "Name"))), any),
        seller_vat: c.may("BT-31", vat(seller), any),
        buyer_name: c.need("BT-44", text(buyer.and_then(|p| child(p, RAM, "Name"))), any),
        buyer_vat: c.may("BT-48", vat(buyer), any),
        net: c.need("BT-109", at("TaxBasisTotalAmount"), is_amount),
        tax: c.may("BT-110", amount_in(sum.into_iter().flat_map(|s| children(s, RAM, "TaxTotalAmount")), &currency), is_amount),
        gross: c.need("BT-112", at("GrandTotalAmount"), is_amount),
        payable: c.need("BT-115", at("DuePayableAmount"), is_amount),
        due_date: c.may("BT-9", due, is_date),
        lines: tx.map(|t| children(t, RAM, "IncludedSupplyChainTradeLineItem").count()).unwrap_or(0),
        currency,
    };
    finish(c, inv)
}

const RSM: &str = CII;

fn finish(mut c: Check, inv: Invoice) -> Result<Invoice, Vec<Note>> {
    if inv.lines == 0 {
        c.bad.push(Note::at("einvoice.invalid", "BG-25"));
    }
    if c.bad.is_empty() {
        Ok(inv)
    } else {
        Err(c.bad)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::time::Duration;

    pub(crate) fn limits() -> Limits {
        Limits::with_deadline(1 << 20, 4 << 20, Instant::now() + Duration::from_secs(10))
    }

    pub(crate) const UBL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2"
 xmlns:cac="urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2"
 xmlns:cbc="urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2">
 <cbc:CustomizationID>urn:cen.eu:en16931:2017#compliant#urn:xeinkauf.de:kosit:xrechnung_3.0</cbc:CustomizationID>
 <cbc:ID>R-2026-17</cbc:ID>
 <cbc:IssueDate>2026-12-01</cbc:IssueDate>
 <cbc:DueDate>2026-12-31</cbc:DueDate>
 <cbc:InvoiceTypeCode>380</cbc:InvoiceTypeCode>
 <cbc:DocumentCurrencyCode>EUR</cbc:DocumentCurrencyCode>
 <cac:AccountingSupplierParty><cac:Party>
  <cac:PartyName><cbc:Name>Seller Trade Name</cbc:Name></cac:PartyName>
  <cac:PartyTaxScheme><cbc:CompanyID>DE123456789</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
  <cac:PartyLegalEntity><cbc:RegistrationName>Seller GmbH</cbc:RegistrationName></cac:PartyLegalEntity>
 </cac:Party></cac:AccountingSupplierParty>
 <cac:AccountingCustomerParty><cac:Party>
  <cac:PartyLegalEntity><cbc:RegistrationName>Buyer AG</cbc:RegistrationName></cac:PartyLegalEntity>
 </cac:Party></cac:AccountingCustomerParty>
 <cac:TaxTotal><cbc:TaxAmount currencyID="EUR">19.00</cbc:TaxAmount></cac:TaxTotal>
 <cac:LegalMonetaryTotal>
  <cbc:LineExtensionAmount currencyID="EUR">100.00</cbc:LineExtensionAmount>
  <cbc:TaxExclusiveAmount currencyID="EUR">100.00</cbc:TaxExclusiveAmount>
  <cbc:TaxInclusiveAmount currencyID="EUR">119.00</cbc:TaxInclusiveAmount>
  <cbc:PayableAmount currencyID="EUR">119.00</cbc:PayableAmount>
 </cac:LegalMonetaryTotal>
 <cac:InvoiceLine><cbc:ID>1</cbc:ID></cac:InvoiceLine>
 <cac:InvoiceLine><cbc:ID>2</cbc:ID></cac:InvoiceLine>
</Invoice>"#;

    pub(crate) const CII_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rsm:CrossIndustryInvoice xmlns:rsm="urn:un:unece:uncefact:data:standard:CrossIndustryInvoice:100"
 xmlns:ram="urn:un:unece:uncefact:data:standard:ReusableAggregateBusinessInformationEntity:100"
 xmlns:udt="urn:un:unece:uncefact:data:standard:UnqualifiedDataType:100">
 <rsm:ExchangedDocumentContext><ram:GuidelineSpecifiedDocumentContextParameter><ram:ID>urn:cen.eu:en16931:2017</ram:ID></ram:GuidelineSpecifiedDocumentContextParameter></rsm:ExchangedDocumentContext>
 <rsm:ExchangedDocument>
  <ram:ID>471102</ram:ID><ram:TypeCode>380</ram:TypeCode>
  <ram:IssueDateTime><udt:DateTimeString format="102">20261205</udt:DateTimeString></ram:IssueDateTime>
 </rsm:ExchangedDocument>
 <rsm:SupplyChainTradeTransaction>
  <ram:IncludedSupplyChainTradeLineItem/>
  <ram:ApplicableHeaderTradeAgreement>
   <ram:SellerTradeParty><ram:Name>Lieferant GmbH</ram:Name>
    <ram:SpecifiedTaxRegistration><ram:ID schemeID="FC">201/113/40209</ram:ID></ram:SpecifiedTaxRegistration>
    <ram:SpecifiedTaxRegistration><ram:ID schemeID="VA">DE123456789</ram:ID></ram:SpecifiedTaxRegistration>
   </ram:SellerTradeParty>
   <ram:BuyerTradeParty><ram:Name>Kunde AG</ram:Name></ram:BuyerTradeParty>
  </ram:ApplicableHeaderTradeAgreement>
  <ram:ApplicableHeaderTradeSettlement>
   <ram:InvoiceCurrencyCode>EUR</ram:InvoiceCurrencyCode>
   <ram:SpecifiedTradePaymentTerms><ram:DueDateDateTime><udt:DateTimeString format="102">20270104</udt:DateTimeString></ram:DueDateDateTime></ram:SpecifiedTradePaymentTerms>
   <ram:SpecifiedTradeSettlementHeaderMonetarySummation>
    <ram:LineTotalAmount>198.00</ram:LineTotalAmount>
    <ram:TaxBasisTotalAmount>198.00</ram:TaxBasisTotalAmount>
    <ram:TaxTotalAmount currencyID="USD">40.00</ram:TaxTotalAmount>
    <ram:TaxTotalAmount currencyID="EUR">37.62</ram:TaxTotalAmount>
    <ram:GrandTotalAmount>235.62</ram:GrandTotalAmount>
    <ram:DuePayableAmount>235.62</ram:DuePayableAmount>
   </ram:SpecifiedTradeSettlementHeaderMonetarySummation>
  </ram:ApplicableHeaderTradeSettlement>
 </rsm:SupplyChainTradeTransaction>
</rsm:CrossIndustryInvoice>"#;

    fn found(r: Read) -> (Invoice, Syntax, &'static str) {
        match r {
            Read::Found(i, s, src, _) => (*i, s, src),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn reads_a_ubl_invoice() {
        let (i, s, src) = found(read(UBL.as_bytes(), Media::Xml, &limits()));
        assert_eq!((s, src), (Syntax::Ubl, "xml"));
        assert_eq!((i.number.as_str(), i.issue_date.as_str(), i.type_code.as_str(), i.currency.as_str()), ("R-2026-17", "2026-12-01", "380", "EUR"));
        assert_eq!((i.seller_name.as_str(), i.seller_vat.as_deref(), i.buyer_name.as_str(), i.buyer_vat.as_deref()), ("Seller GmbH", Some("DE123456789"), "Buyer AG", None));
        assert_eq!((i.net.as_str(), i.tax.as_deref(), i.gross.as_str(), i.payable.as_str()), ("100.00", Some("19.00"), "119.00", "119.00"));
        assert_eq!((i.due_date.as_deref(), i.lines), (Some("2026-12-31"), 2));
    }

    #[test]
    fn reads_a_ubl_credit_note() {
        let x = UBL
            .replace("xsd:Invoice-2", "xsd:CreditNote-2")
            .replace("<Invoice ", "<CreditNote ")
            .replace("</Invoice>", "</CreditNote>")
            .replace("InvoiceTypeCode>380</cbc:InvoiceTypeCode", "CreditNoteTypeCode>381</cbc:CreditNoteTypeCode")
            .replace("InvoiceLine", "CreditNoteLine")
            .replace("<cbc:DueDate>2026-12-31</cbc:DueDate>", "");
        let (i, _, _) = found(read(x.as_bytes(), Media::Xml, &limits()));
        assert_eq!((i.type_code.as_str(), i.lines, i.due_date), ("381", 2, None));
    }

    #[test]
    fn reads_a_cii_invoice() {
        let (i, s, _) = found(read(CII_XML.as_bytes(), Media::Xml, &limits()));
        assert_eq!(s, Syntax::Cii);
        assert_eq!((i.number.as_str(), i.issue_date.as_str(), i.due_date.as_deref()), ("471102", "2026-12-05", Some("2027-01-04")));
        assert_eq!((i.seller_vat.as_deref(), i.tax.as_deref(), i.payable.as_str(), i.lines), (Some("DE123456789"), Some("37.62"), "235.62", 1));
    }

    #[test]
    fn reads_factur_x_in_a_pdf() {
        let pdf = pdf::tests::pdf_with(&[("readme.txt", b"x"), ("factur-x.xml", CII_XML.as_bytes())]);
        assert_eq!(Media::of("application/pdf", &pdf), Media::Pdf);
        let (i, s, src) = found(read(&pdf, Media::Pdf, &limits()));
        assert_eq!((s, src, i.number.as_str()), (Syntax::Cii, "pdf", "471102"));
        // any embedded xml with an invoice root counts too
        let pdf = pdf::tests::pdf_with(&[("other.xml", b"<a/>"), ("invoice-17.XML", UBL.as_bytes())]);
        match read(&pdf, Media::Pdf, &limits()) {
            Read::Found(_, Syntax::Ubl, "pdf", n) => assert_eq!(n, vec![Note { code: "einvoice.attachment_skipped", path: None, count: Some(1) }]),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn none_without_an_invoice() {
        assert_eq!(read(b"<?xml version=\"1.0\"?><note><to>x</to></note>", Media::Xml, &limits()), no_invoice());
        let pdf = pdf::tests::pdf_with(&[("photo.jpg", b"\xff\xd8")]);
        assert_eq!(read(&pdf, Media::Pdf, &limits()), Read::None(vec![Note::code("einvoice.none")]));
        assert_eq!(Media::of("application/octet-stream", &pdf), Media::Pdf);
    }

    #[test]
    fn failed_names_the_terms_never_the_values() {
        let x = UBL.replace("<cbc:IssueDate>2026-12-01</cbc:IssueDate>", "<cbc:IssueDate>01.12.2026</cbc:IssueDate>").replace("<cbc:PayableAmount currencyID=\"EUR\">119.00</cbc:PayableAmount>", "");
        match read(x.as_bytes(), Media::Xml, &limits()) {
            Read::Failed(n) => assert_eq!(n, vec![Note::at("einvoice.invalid", "BT-2"), Note::at("einvoice.invalid", "BT-115")]),
            other => panic!("{other:?}"),
        }
        // a named file that is no invoice, and damaged XML
        let pdf = pdf::tests::pdf_with(&[("factur-x.xml", b"<a/>")]);
        assert_eq!(read(&pdf, Media::Pdf, &limits()), Read::Failed(vec![Note::at("einvoice.invalid", "pdf.root")]));
        let broken = format!(r#"<Invoice xmlns="{UBL_INVOICE}"><cbc:ID>"#);
        assert_eq!(read(broken.as_bytes(), Media::Xml, &limits()), Read::Failed(vec![Note::at("einvoice.invalid", "xml")]));
        // every note serialises without a value
        let n = Note::at("einvoice.invalid", "BT-2").json();
        assert_eq!(n, json!({"code": "einvoice.invalid", "path": "BT-2", "count": 1}));
    }

    #[test]
    fn a_dtd_an_entity_and_a_bomb_fail() {
        let bomb = r#"<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY lol "lol"><!ENTITY lol2 "&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;">]><Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2">&lol2;</Invoice>"#;
        assert_eq!(read(bomb.as_bytes(), Media::Xml, &limits()), Read::Failed(vec![Note::at("einvoice.dtd", "xml")]));
        let entity = r#"<Invoice xmlns="urn:oasis:names:specification:ubl:schema:xsd:Invoice-2">&ext;</Invoice>"#;
        assert_eq!(read(entity.as_bytes(), Media::Xml, &limits()), Read::Failed(vec![Note::at("einvoice.entity", "xml")]));
        let many = |root: &str| format!("<{root}>{}</{}>", "<b/>".repeat(2000), root.split(' ').next().unwrap());
        let inv = many(&format!(r#"Invoice xmlns="{UBL_INVOICE}""#));
        let mut l = limits();
        l.nodes = 1000;
        assert_eq!(read(inv.as_bytes(), Media::Xml, &l), Read::Failed(vec![Note::at("einvoice.too_large", "xml.nodes")]));
        assert_eq!(read(many("a").as_bytes(), Media::Xml, &l), no_invoice());
        l.xml = 100;
        assert_eq!(read(inv.as_bytes(), Media::Xml, &l), Read::Failed(vec![Note::at("einvoice.too_large", "xml")]));
        assert_eq!(read(many("a").as_bytes(), Media::Xml, &l), no_invoice());
    }

    fn no_invoice() -> Read {
        Read::None(vec![Note::code("einvoice.none"), Note::code("einvoice.no_invoice")])
    }

    /// L1: XML of another kind, or not read far enough to see its root,
    /// holds no invoice; a DTD there is no failure either.
    #[test]
    fn xml_that_is_no_invoice_is_none() {
        for x in [
            "<?xml version=\"1.0\"?><!DOCTYPE html [<!ENTITY x \"y\">]><html>&x;</html>".to_string(),
            "<html><body>".into(),
            "<Invoice".into(),
            "<Invoice xmlns=\"urn:other\"><ID>1</ID></Invoice>".into(),
            "just text".into(),
            String::new(),
        ] {
            assert_eq!(read(x.as_bytes(), Media::Xml, &limits()), no_invoice(), "{x}");
        }
        assert_eq!(sniff_root("<?xml version='1.0'?><!-- c --><!DOCTYPE a [<!ENTITY b 'c'>]>\n<rsm:CrossIndustryInvoice xmlns:a='x' xmlns:rsm='urn:un:unece:uncefact:data:standard:CrossIndustryInvoice:100'>"), Some((CII.to_string(), "CrossIndustryInvoice".to_string())));
        // an invoice root that is not readable stays failed, without a
        // namespace on its own tag it is none
        let cii = format!("<rsm:CrossIndustryInvoice xmlns:rsm=\"{CII}\">&e;</rsm:CrossIndustryInvoice>");
        assert_eq!(read(cii.as_bytes(), Media::Xml, &limits()), Read::Failed(vec![Note::at("einvoice.entity", "xml")]));
    }

    /// A first tag longer than the cut, of characters wider than a byte.
    #[test]
    fn a_long_wide_first_tag_is_cut_on_a_char_boundary() {
        for pad in 0..4 {
            let x = format!("<{}{}>", "a".repeat(pad), "\u{e4}\u{20ac}\u{1f600}".repeat(4000));
            assert!(sniff_root(&x).is_some());
            assert_eq!(read(x.as_bytes(), Media::Xml, &limits()), no_invoice());
        }
    }

    /// H1: a declaration whose quote is no ASCII quote, or a character of
    /// more than one byte, reads as no encoding (and does not panic).
    #[test]
    fn an_odd_quote_in_the_declaration_does_not_panic() {
        for x in ["<?xml version=\"1.0\" encoding=\u{ab}UTF-8\u{ab}?><a/>", "<?xml version=\"1.0\" encoding=\u{e4}?><a/>", "<?xml encoding=\"?><a/>", "<?xml encoding='latin1'?><a/>"] {
            assert_eq!(read(x.as_bytes(), Media::Xml, &limits()), no_invoice(), "{x}");
        }
        assert!(decode("<?xml encoding=\u{ab}x\u{ab}?><a/>".as_bytes()).is_some());
    }

    /// L5: deeply nested elements are read without recursion; the child
    /// bounds it further (tests/einvoice.rs).
    #[test]
    fn deeply_nested_elements_are_contained() {
        let n = 300_000;
        let x = format!(r#"<Invoice xmlns="{UBL_INVOICE}">{}{}</Invoice>"#, "<a>".repeat(n), "</a>".repeat(n));
        match read(x.as_bytes(), Media::Xml, &limits()) {
            Read::Failed(_) => {}
            other => panic!("{other:?}"),
        }
        let x = format!("{}{}", "<a>".repeat(n), "</a>".repeat(n));
        assert_eq!(read(x.as_bytes(), Media::Xml, &limits()), no_invoice());
    }

    #[test]
    fn the_child_s_answer_goes_both_ways_and_only_with_known_codes() {
        let pdf = pdf::tests::pdf_with(&[("factur-x.xml", CII_XML.as_bytes())]);
        for r in [
            read(&pdf, Media::Pdf, &limits()),
            read(UBL.replace("<cbc:ID>R-2026-17</cbc:ID>", "").as_bytes(), Media::Xml, &limits()),
            no_invoice(),
            Read::Timeout,
            Read::TooComplex("elements"),
        ] {
            let line = answer(&r).to_string();
            assert_eq!(from_answer(&serde_json::from_str(&line).unwrap()).as_ref(), Some(&r), "{line}");
        }
        assert_eq!(from_answer(&json!({"read": "none", "notes": [{"code": "einvoice.secret"}]})), None);
        assert_eq!(from_answer(&json!({"read": "failed", "notes": [{"code": "einvoice.invalid", "path": "Seller GmbH"}]})), None);
        assert_eq!(from_answer(&json!({"read": "too_complex", "bound": "x"})), None);
        assert_eq!(from_answer(&json!({"read": "found", "syntax": "ubl", "source": "xml", "notes": [], "invoice": {"number": "1"}})), None);
    }

    #[test]
    fn hostile_pdfs_end_without_an_answer_of_their_own() {
        let mut deep = b"%PDF-1.7\n1 0 obj\n".to_vec();
        deep.extend(std::iter::repeat_n(b'[', 100_000));
        assert_eq!(read(&deep, Media::Pdf, &limits()), Read::TooComplex("depth"));
        let pdf = pdf::tests::pdf_with(&[("factur-x.xml", &vec![b' '; 8 << 20])]);
        assert_eq!(read(&pdf, Media::Pdf, &limits()), Read::Failed(vec![Note::at("einvoice.too_large", "pdf.attachment")]));
        let mut l = limits();
        l.pdf.deadline = Instant::now();
        let many: Vec<u8> = (0..2000).flat_map(|i| format!("{i} 0 obj ({}) endobj\n", "x".repeat(1000)).into_bytes()).collect();
        assert_eq!(read(&many, Media::Pdf, &l), Read::Timeout);
    }

    #[test]
    fn other_encodings_are_read() {
        let latin = UBL.replace("encoding=\"UTF-8\"", "encoding=\"ISO-8859-1\"").replace("Buyer AG", "K\u{fc}nde AG");
        let bytes = encoding_rs::WINDOWS_1252.encode(&latin).0.into_owned();
        let (i, _, _) = found(read(&bytes, Media::Xml, &limits()));
        assert_eq!(i.buyer_name, "K\u{fc}nde AG");
        let mut utf16 = vec![0xFF, 0xFE];
        for u in UBL.replace("encoding=\"UTF-8\"", "encoding=\"UTF-16\"").encode_utf16() {
            utf16.extend_from_slice(&u.to_le_bytes());
        }
        assert_eq!(found(read(&utf16, Media::Xml, &limits())).0.number, "R-2026-17");
    }
}
