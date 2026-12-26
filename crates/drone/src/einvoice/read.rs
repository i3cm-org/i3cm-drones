//! Finds and reads an e-invoice: XRechnung UBL (Invoice, CreditNote), CII
//! (CrossIndustryInvoice), and CII embedded in a PDF (ZUGFeRD, Factur-X).
//!
//! The values of EN 16931 the invoice data holds are taken (`extract`).
//! Notes carry fixed codes and paths (the business terms of
//! EN 16931, `BT-1` and so on), never a value from the document.

use super::extract;
use super::pdf::{self, FileError, PdfError};
use serde_json::{json, Map, Value};
use std::time::Instant;

pub const UBL_INVOICE: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
pub const UBL_CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
pub const CII: &str = "urn:un:unece:uncefact:data:standard:CrossIndustryInvoice:100";

/// The names an invoice embedded in a PDF goes by (Factur-X, ZUGFeRD 2,
/// XRechnung), compared without case.
pub const INVOICE_FILES: &[&str] = &["factur-x.xml", "zugferd-invoice.xml", "xrechnung.xml"];

/// Notes at most (dms keeps 100).
pub const MAX_NOTES: usize = 100;

/// A text of the invoice at most, in characters.
pub(super) const MAX_TEXT: usize = 1024;

/// The reading child's answer at most, in bytes: with a larger one the
/// positions are left out (`einvoice.lines_left_out`).
pub const ANSWER_BUDGET: usize = 24 << 20;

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

pub use super::fields::Invoice;
use super::fields;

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
pub const CODES: &[&str] = &["einvoice.none", "einvoice.no_invoice", "einvoice.invalid", "einvoice.too_large", "einvoice.dtd", "einvoice.entity", "einvoice.pdf_encrypted", "einvoice.attachment_skipped", "einvoice.lines_left_out", "einvoice.value_left_out"];

/// The paths of notes: business terms of EN 16931 and fixed places.
pub const PATHS: &[&str] = &[
    "xml", "xml.encoding", "xml.nodes", "pdf.attachment", "pdf.filter", "pdf.root", "BT-1", "BT-2", "BT-3", "BT-5", "BT-9", "BT-10", "BT-13", "BT-20", "BT-26", "BT-27", "BT-31", "BT-32", "BT-44", "BT-48", "BT-59", "BT-72", "BT-81", "BT-83", "BT-85", "BT-86", "BT-95", "BT-96", "BT-97", "BT-102", "BT-103", "BT-104", "BT-106", "BT-109", "BT-110", "BT-112", "BT-113", "BT-114", "BT-115", "BT-119", "BT-120", "BT-132", "BT-136", "BT-141", "BT-149", "BT-152", "BT-154", "BT-155", "BT-156", "BT-157", "BG-3", "BG-17", "BG-20", "BG-23", "BG-25", "BG-27",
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

/// A note as the reading child sends it.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WireNote {
    code: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    count: Option<u64>,
}

fn wire_notes<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Vec<WireNote>>, D::Error> {
    fields::upto(d, MAX_NOTES)
}

/// The reading child's answer, read straight into its types: unknown
/// fields and lists longer than allowed are refused while it is read.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    read: String,
    #[serde(default)]
    invoice: Option<Invoice>,
    #[serde(default)]
    syntax: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default, deserialize_with = "wire_notes")]
    notes: Option<Vec<WireNote>>,
    #[serde(default)]
    bound: Option<String>,
}

/// The reading an answer of the child names; `None` for one that does not
/// fit (unknown fields, codes or paths, a malformed invoice): the child's
/// answer is not trusted further than the parent can check it.
pub fn from_answer(line: &str) -> Option<Read> {
    let w: Wire = serde_json::from_str(line).ok()?;
    let notes = |n: Option<Vec<WireNote>>| -> Option<Vec<Note>> {
        n?.into_iter()
            .map(|n| {
                let path = match n.path {
                    None => None,
                    Some(p) => Some(known(PATHS, &p)?),
                };
                Some(Note { code: known(CODES, &n.code)?, path, count: n.count })
            })
            .collect()
    };
    let only = |w: &Wire| w.invoice.is_none() && w.syntax.is_none() && w.source.is_none();
    Some(match w.read.as_str() {
        "found" => {
            let inv = w.invoice?;
            if !inv.valid(MAX_TEXT) || w.bound.is_some() {
                return None;
            }
            let syntax = match w.syntax.as_deref()? {
                "ubl" => Syntax::Ubl,
                "cii" => Syntax::Cii,
                _ => return None,
            };
            let source = match w.source.as_deref()? {
                "xml" => "xml",
                "pdf" => "pdf",
                _ => return None,
            };
            Read::Found(Box::new(inv), syntax, source, notes(w.notes)?)
        }
        "none" if only(&w) && w.bound.is_none() => Read::None(notes(w.notes)?),
        "failed" if only(&w) && w.bound.is_none() => Read::Failed(notes(w.notes)?),
        "timeout" if only(&w) && w.notes.is_none() && w.bound.is_none() => Read::Timeout,
        "too_complex" if only(&w) && w.notes.is_none() => Read::TooComplex(known(BOUNDS, w.bound.as_deref()?)?),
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
    let r = match media {
        Media::Xml => read_xml_content(bytes, lim),
        Media::Pdf => read_pdf(bytes, lim),
    };
    within_budget(r, ANSWER_BUDGET)
}

/// A reading whose answer fits the budget: the positions go, with the
/// note `einvoice.lines_left_out`, when they make it larger.
fn within_budget(r: Read, budget: usize) -> Read {
    match r {
        Read::Found(mut inv, syntax, source, mut notes) if inv.lines.is_some() && serde_json::to_vec(&inv).map_or(0, |v| v.len()) > budget => {
            inv.lines = None;
            notes.truncate(MAX_NOTES - 1);
            notes.push(Note { code: "einvoice.lines_left_out", path: Some("BG-25"), count: Some(inv.line_count as u64) });
            Read::Found(inv, syntax, source, notes)
        }
        r => r,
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

fn found_or_failed(inv: extract::Extracted, syntax: Syntax, source: &'static str, mut notes: Vec<Note>) -> Read {
    match inv {
        Ok((i, left_out)) => {
            notes.extend(left_out);
            notes.truncate(MAX_NOTES);
            Read::Found(Box::new(i), syntax, source, notes)
        }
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
    Invoice(Box<extract::Extracted>, Syntax),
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
        (UBL_INVOICE, "Invoice") => Xml::Invoice(Box::new(extract::ubl(root, false)), Syntax::Ubl),
        (UBL_CREDIT_NOTE, "CreditNote") => Xml::Invoice(Box::new(extract::ubl(root, true)), Syntax::Ubl),
        (CII, "CrossIndustryInvoice") => Xml::Invoice(Box::new(extract::cii(root)), Syntax::Cii),
        _ => Xml::Other,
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
 <cbc:BuyerReference>04011000-12345-34</cbc:BuyerReference>
 <cac:OrderReference><cbc:ID>PO-4711</cbc:ID></cac:OrderReference>
 <cac:BillingReference><cac:InvoiceDocumentReference><cbc:ID>R-2026-16</cbc:ID><cbc:IssueDate>2026-11-01</cbc:IssueDate></cac:InvoiceDocumentReference></cac:BillingReference>
 <cac:AccountingSupplierParty><cac:Party>
  <cac:PartyName><cbc:Name>Seller Trade Name</cbc:Name></cac:PartyName>
  <cac:PartyTaxScheme><cbc:CompanyID>201/113/40209</cbc:CompanyID><cac:TaxScheme><cbc:ID>FC</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
  <cac:PartyTaxScheme><cbc:CompanyID>DE123456789</cbc:CompanyID><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>
  <cac:PartyLegalEntity><cbc:RegistrationName>Seller GmbH</cbc:RegistrationName></cac:PartyLegalEntity>
 </cac:Party></cac:AccountingSupplierParty>
 <cac:AccountingCustomerParty><cac:Party>
  <cac:PartyLegalEntity><cbc:RegistrationName>Buyer AG</cbc:RegistrationName></cac:PartyLegalEntity>
 </cac:Party></cac:AccountingCustomerParty>
 <cac:Delivery><cbc:ActualDeliveryDate>2026-11-28</cbc:ActualDeliveryDate></cac:Delivery>
 <cac:PaymentMeans><cbc:PaymentMeansCode>58</cbc:PaymentMeansCode><cbc:PaymentID>R-2026-17</cbc:PaymentID>
  <cac:PayeeFinancialAccount><cbc:ID>DE02 1203 0000 0000 2020 51</cbc:ID><cbc:Name>Seller GmbH</cbc:Name><cac:FinancialInstitutionBranch><cbc:ID>BYLADEM1001</cbc:ID></cac:FinancialInstitutionBranch></cac:PayeeFinancialAccount>
 </cac:PaymentMeans>
 <cac:PaymentTerms><cbc:Note>Zahlbar innerhalb von 30 Tagen
#SKONTO#TAGE=14#PROZENT=2.00#
</cbc:Note></cac:PaymentTerms>
 <cac:AllowanceCharge><cbc:ChargeIndicator>false</cbc:ChargeIndicator><cbc:AllowanceChargeReason>Rabatt</cbc:AllowanceChargeReason><cbc:Amount currencyID="EUR">10.00</cbc:Amount>
  <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>19</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory></cac:AllowanceCharge>
 <cac:TaxTotal><cbc:TaxAmount currencyID="EUR">19.00</cbc:TaxAmount>
  <cac:TaxSubtotal><cbc:TaxableAmount currencyID="EUR">100.00</cbc:TaxableAmount><cbc:TaxAmount currencyID="EUR">19.00</cbc:TaxAmount>
   <cac:TaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>19</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:TaxCategory></cac:TaxSubtotal>
 </cac:TaxTotal>
 <cac:LegalMonetaryTotal>
  <cbc:LineExtensionAmount currencyID="EUR">110.00</cbc:LineExtensionAmount>
  <cbc:TaxExclusiveAmount currencyID="EUR">100.00</cbc:TaxExclusiveAmount>
  <cbc:TaxInclusiveAmount currencyID="EUR">119.00</cbc:TaxInclusiveAmount>
  <cbc:PayableAmount currencyID="EUR">119.00</cbc:PayableAmount>
 </cac:LegalMonetaryTotal>
 <cac:InvoiceLine><cbc:ID>1</cbc:ID><cbc:InvoicedQuantity unitCode="H87">2</cbc:InvoicedQuantity><cbc:LineExtensionAmount currencyID="EUR">80.00</cbc:LineExtensionAmount>
  <cac:OrderLineReference><cbc:LineID>10</cbc:LineID></cac:OrderLineReference>
  <cac:AllowanceCharge><cbc:ChargeIndicator>false</cbc:ChargeIndicator><cbc:Amount currencyID="EUR">5.00</cbc:Amount></cac:AllowanceCharge>
  <cac:AllowanceCharge><cbc:ChargeIndicator>false</cbc:ChargeIndicator><cbc:Amount currencyID="EUR">2.5</cbc:Amount></cac:AllowanceCharge>
  <cac:AllowanceCharge><cbc:ChargeIndicator>true</cbc:ChargeIndicator><cbc:Amount currencyID="EUR">7.50</cbc:Amount></cac:AllowanceCharge>
  <cac:Item><cbc:Description>Blue, size M</cbc:Description><cbc:Name>Widget</cbc:Name>
   <cac:BuyersItemIdentification><cbc:ID>B-1</cbc:ID></cac:BuyersItemIdentification>
   <cac:SellersItemIdentification><cbc:ID>S-1</cbc:ID></cac:SellersItemIdentification>
   <cac:StandardItemIdentification><cbc:ID schemeID="0160">4012345000009</cbc:ID></cac:StandardItemIdentification>
   <cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>19</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory></cac:Item>
  <cac:Price><cbc:PriceAmount currencyID="EUR">40.00</cbc:PriceAmount><cbc:BaseQuantity unitCode="H87">1</cbc:BaseQuantity></cac:Price></cac:InvoiceLine>
 <cac:InvoiceLine><cbc:ID>2</cbc:ID><cbc:InvoicedQuantity unitCode="HUR">1.5</cbc:InvoicedQuantity><cbc:LineExtensionAmount currencyID="EUR">30.00</cbc:LineExtensionAmount>
  <cac:Item><cbc:Name>Service</cbc:Name><cac:ClassifiedTaxCategory><cbc:ID>S</cbc:ID><cbc:Percent>19</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory></cac:Item>
  <cac:Price><cbc:PriceAmount currencyID="EUR">20.00</cbc:PriceAmount></cac:Price></cac:InvoiceLine>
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
  <ram:IncludedSupplyChainTradeLineItem>
   <ram:AssociatedDocumentLineDocument><ram:LineID>1</ram:LineID></ram:AssociatedDocumentLineDocument>
   <ram:SpecifiedTradeProduct><ram:GlobalID schemeID="0160">4012345000009</ram:GlobalID><ram:SellerAssignedID>S-9</ram:SellerAssignedID><ram:Name>Kaffee</ram:Name></ram:SpecifiedTradeProduct>
   <ram:SpecifiedLineTradeAgreement><ram:BuyerOrderReferencedDocument><ram:LineID>3</ram:LineID></ram:BuyerOrderReferencedDocument>
    <ram:NetPriceProductTradePrice><ram:ChargeAmount>9.90</ram:ChargeAmount><ram:BasisQuantity unitCode="KGM">1</ram:BasisQuantity></ram:NetPriceProductTradePrice></ram:SpecifiedLineTradeAgreement>
   <ram:SpecifiedLineTradeDelivery><ram:BilledQuantity unitCode="KGM">20</ram:BilledQuantity></ram:SpecifiedLineTradeDelivery>
   <ram:SpecifiedLineTradeSettlement><ram:ApplicableTradeTax><ram:TypeCode>VAT</ram:TypeCode><ram:CategoryCode>S</ram:CategoryCode><ram:RateApplicablePercent>19.00</ram:RateApplicablePercent></ram:ApplicableTradeTax>
    <ram:SpecifiedTradeSettlementLineMonetarySummation><ram:LineTotalAmount>198.00</ram:LineTotalAmount></ram:SpecifiedTradeSettlementLineMonetarySummation></ram:SpecifiedLineTradeSettlement>
  </ram:IncludedSupplyChainTradeLineItem>
  <ram:ApplicableHeaderTradeAgreement><ram:BuyerReference>LW-1</ram:BuyerReference>
   <ram:SellerTradeParty><ram:Name>Lieferant GmbH</ram:Name>
    <ram:SpecifiedTaxRegistration><ram:ID schemeID="FC">201/113/40209</ram:ID></ram:SpecifiedTaxRegistration>
    <ram:SpecifiedTaxRegistration><ram:ID schemeID="VA">DE123456789</ram:ID></ram:SpecifiedTaxRegistration>
   </ram:SellerTradeParty>
   <ram:BuyerTradeParty><ram:Name>Kunde AG</ram:Name></ram:BuyerTradeParty>
   <ram:BuyerOrderReferencedDocument><ram:IssuerAssignedID>PO-9</ram:IssuerAssignedID></ram:BuyerOrderReferencedDocument>
  </ram:ApplicableHeaderTradeAgreement>
  <ram:ApplicableHeaderTradeDelivery><ram:ActualDeliverySupplyChainEvent><ram:OccurrenceDateTime><udt:DateTimeString format="102">20261130</udt:DateTimeString></ram:OccurrenceDateTime></ram:ActualDeliverySupplyChainEvent></ram:ApplicableHeaderTradeDelivery>
  <ram:ApplicableHeaderTradeSettlement>
   <ram:PaymentReference>471102</ram:PaymentReference>
   <ram:InvoiceCurrencyCode>EUR</ram:InvoiceCurrencyCode>
   <ram:SpecifiedTradeSettlementPaymentMeans><ram:TypeCode>58</ram:TypeCode>
    <ram:PayeePartyCreditorFinancialAccount><ram:IBANID>DE75512108001245126199</ram:IBANID></ram:PayeePartyCreditorFinancialAccount></ram:SpecifiedTradeSettlementPaymentMeans>
   <ram:ApplicableTradeTax><ram:CalculatedAmount>37.62</ram:CalculatedAmount><ram:TypeCode>VAT</ram:TypeCode><ram:BasisAmount>198.00</ram:BasisAmount><ram:CategoryCode>S</ram:CategoryCode><ram:RateApplicablePercent>19.00</ram:RateApplicablePercent></ram:ApplicableTradeTax>
   <ram:SpecifiedTradeAllowanceCharge><ram:ChargeIndicator><udt:Indicator>true</udt:Indicator></ram:ChargeIndicator><ram:ActualAmount>+5.00</ram:ActualAmount><ram:Reason>Fracht</ram:Reason></ram:SpecifiedTradeAllowanceCharge>
   <ram:SpecifiedTradePaymentTerms><ram:Description>Zahlbar binnen 30 Tagen</ram:Description><ram:DueDateDateTime><udt:DateTimeString format="102">20270104</udt:DateTimeString></ram:DueDateDateTime>
    <ram:ApplicableTradePaymentDiscountTerms><ram:BasisPeriodMeasure unitCode="DAY">10</ram:BasisPeriodMeasure><ram:BasisAmount>235.62</ram:BasisAmount><ram:CalculationPercent>3.00</ram:CalculationPercent></ram:ApplicableTradePaymentDiscountTerms></ram:SpecifiedTradePaymentTerms>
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
        assert_eq!((i.seller_name.as_str(), i.seller_vat.as_deref(), i.buyer_name.as_deref().unwrap(), i.buyer_vat.as_deref()), ("Seller GmbH", Some("DE123456789"), "Buyer AG", None));
        assert_eq!(i.seller_tax_number.as_deref(), Some("201/113/40209"));
        assert_eq!((i.net.as_str(), i.tax.as_deref(), i.gross.as_str(), i.payable.as_str()), ("100.00", Some("19.00"), "119.00", "119.00"));
        assert_eq!((i.due_date.as_deref(), i.line_count), (Some("2026-12-31"), 2));
    }

    #[test]
    fn reads_a_ubl_credit_note() {
        let x = UBL
            .replace("xsd:Invoice-2", "xsd:CreditNote-2")
            .replace("<Invoice ", "<CreditNote ")
            .replace("</Invoice>", "</CreditNote>")
            .replace("InvoiceTypeCode>380</cbc:InvoiceTypeCode", "CreditNoteTypeCode>381</cbc:CreditNoteTypeCode")
            .replace("InvoiceLine", "CreditNoteLine")
            .replace("InvoicedQuantity", "CreditedQuantity")
            .replace("<cbc:DueDate>2026-12-31</cbc:DueDate>", "");
        let (i, _, _) = found(read(x.as_bytes(), Media::Xml, &limits()));
        assert_eq!((i.type_code.as_str(), i.line_count, i.due_date, i.lines.map(|l| l.len())), ("381", 2, None, Some(2)));
    }

    #[test]
    fn reads_a_cii_invoice() {
        let (i, s, _) = found(read(CII_XML.as_bytes(), Media::Xml, &limits()));
        assert_eq!(s, Syntax::Cii);
        assert_eq!((i.number.as_str(), i.issue_date.as_str(), i.due_date.as_deref()), ("471102", "2026-12-05", Some("2027-01-04")));
        assert_eq!((i.seller_vat.as_deref(), i.tax.as_deref(), i.payable.as_str(), i.line_count), (Some("DE123456789"), Some("37.62"), "235.62", 1));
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
            assert_eq!(from_answer(&line).as_ref(), Some(&r), "{line}");
        }
        assert_eq!(from_answer(&json!({"read": "none", "notes": [{"code": "einvoice.secret"}]}).to_string()), None);
        assert_eq!(from_answer(&json!({"read": "failed", "notes": [{"code": "einvoice.invalid", "path": "Seller GmbH"}]}).to_string()), None);
        assert_eq!(from_answer(&json!({"read": "too_complex", "bound": "x"}).to_string()), None);
        assert_eq!(from_answer(&json!({"read": "found", "syntax": "ubl", "source": "xml", "notes": [], "invoice": {"number": "1"}}).to_string()), None);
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

    fn notes_of(r: &Read) -> Vec<Note> {
        match r {
            Read::Found(_, _, _, n) | Read::None(n) | Read::Failed(n) => n.clone(),
            _ => vec![],
        }
    }

    /// The values of the type, from UBL: positions, payment, taxes,
    /// allowances and charges, references.
    #[test]
    fn ubl_gives_positions_payment_taxes_and_references() {
        let r = read(UBL.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![]);
        let (i, _, _) = found(r);
        assert_eq!((i.buyer_reference.as_deref(), i.order_number.as_deref(), i.delivery_date.as_deref()), (Some("04011000-12345-34"), Some("PO-4711"), Some("2026-11-28")));
        assert_eq!(i.preceding, Some(vec![fields::Preceding { number: "R-2026-16".into(), issue_date: Some("2026-11-01".into()) }]));
        assert_eq!((i.line_total.as_deref(), i.prepaid.as_deref(), i.rounding.as_deref()), (Some("110.00"), None, None));
        assert_eq!(i.taxes, Some(vec![fields::Tax { category: "S".into(), rate: Some("19".into()), base: "100.00".into(), amount: "19.00".into(), reason: None }]));
        assert_eq!(i.adjustments, Some(vec![fields::Adjustment { charge: false, amount: "10.00".into(), category: Some("S".into()), rate: Some("19".into()), reason: Some("Rabatt".into()) }]));
        assert_eq!((i.payment_means.as_deref(), i.payment_reference.as_deref(), i.payee_name.as_deref()), (Some("58"), Some("R-2026-17"), None));
        assert!(i.payment_terms.as_deref().unwrap().contains("#SKONTO#"));
        assert_eq!(i.discounts, Some(vec![fields::Discount { days: 14, percent: "2.00".into(), base: None }]));
        // the IBAN without spaces, else as given
        assert_eq!(i.accounts, Some(vec![fields::Account { iban: "DE02120300000000202051".into(), holder: Some("Seller GmbH".into()), bic: Some("BYLADEM1001".into()) }]));
        let l = i.lines.clone().unwrap();
        assert_eq!(l.len(), 2);
        assert_eq!(
            l[0],
            fields::Line {
                id: "1".into(),
                name: "Widget".into(),
                description: Some("Blue, size M".into()),
                seller_article: Some("S-1".into()),
                buyer_article: Some("B-1".into()),
                gtin: Some("4012345000009".into()),
                order_line: Some("10".into()),
                quantity: "2".into(),
                unit: "H87".into(),
                price: "40.00".into(),
                price_base: Some("1".into()),
                allowance: Some("7.50".into()),
                charge: Some("7.50".into()),
                net: "80.00".into(),
                category: "S".into(),
                rate: Some("19".into()),
            }
        );
        assert_eq!((l[1].quantity.as_str(), l[1].unit.as_str(), l[1].allowance.as_deref(), l[1].description.as_deref()), ("1.5", "HUR", None, None));
        // the attributes: the names of the type, absent members left out of a list
        let a = i.attributes("ubl", "xml", "sha256:00");
        assert_eq!((a["einvoiceNumber"].as_str(), a["einvoiceSellerTaxNumber"].as_str(), a["einvoiceLineCount"].as_u64()), (Some("R-2026-17"), Some("201/113/40209"), Some(2)));
        assert_eq!((a["einvoiceContentHash"].as_str(), a["einvoiceSyntax"].as_str(), a["einvoiceSource"].as_str()), (Some("sha256:00"), Some("ubl"), Some("xml")));
        assert_eq!(a["einvoiceLines"][1], json!({"id": "2", "name": "Service", "quantity": "1.5", "unit": "HUR", "price": "20.00", "net": "30.00", "category": "S", "rate": "19"}));
        assert_eq!(a["einvoiceDiscounts"], json!([{"days": 14, "percent": "2.00"}]));
        assert!(a["einvoicePrepaidAmount"].is_null() && a.keys().all(|k| k.starts_with("einvoice")));
        assert_eq!(a.len(), 34);
    }

    #[test]
    fn cii_gives_positions_payment_taxes_and_references() {
        let r = read(CII_XML.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![]);
        let (i, _, _) = found(r);
        assert_eq!((i.seller_tax_number.as_deref(), i.buyer_reference.as_deref(), i.order_number.as_deref(), i.delivery_date.as_deref()), (Some("201/113/40209"), Some("LW-1"), Some("PO-9"), Some("2026-11-30")));
        assert_eq!((i.payment_means.as_deref(), i.payment_reference.as_deref(), i.payment_terms.as_deref()), (Some("58"), Some("471102"), Some("Zahlbar binnen 30 Tagen")));
        assert_eq!(i.discounts, Some(vec![fields::Discount { days: 10, percent: "3.00".into(), base: Some("235.62".into()) }]));
        assert_eq!(i.accounts.as_ref().unwrap()[0].iban, "DE75512108001245126199");
        assert_eq!(i.taxes.as_ref().unwrap()[0].base, "198.00");
        // a leading + goes
        assert_eq!(i.adjustments, Some(vec![fields::Adjustment { charge: true, amount: "5.00".into(), category: None, rate: None, reason: Some("Fracht".into()) }]));
        let l = &i.lines.as_ref().unwrap()[0];
        assert_eq!((l.id.as_str(), l.name.as_str(), l.quantity.as_str(), l.unit.as_str(), l.price.as_str(), l.price_base.as_deref(), l.net.as_str()), ("1", "Kaffee", "20", "KGM", "9.90", Some("1"), "198.00"));
        assert_eq!((l.gtin.as_deref(), l.seller_article.as_deref(), l.order_line.as_deref(), l.rate.as_deref()), (Some("4012345000009"), Some("S-9"), Some("3"), Some("19.00")));
    }

    /// Optional values that are malformed are left out with a note; the
    /// reading stays found. A position that cannot be read takes the
    /// positions out as a whole; BT-44 is optional.
    #[test]
    fn malformed_optional_values_are_left_out_with_a_note() {
        let x = UBL
            .replace("<cbc:ActualDeliveryDate>2026-11-28</cbc:ActualDeliveryDate>", "<cbc:ActualDeliveryDate>28.11.2026</cbc:ActualDeliveryDate>")
            .replace(r#"<cbc:TaxAmount currencyID="EUR">19.00</cbc:TaxAmount>
  <cac:TaxSubtotal>"#, r#"<cbc:TaxAmount currencyID="EUR">19.001</cbc:TaxAmount>
  <cac:TaxSubtotal>"#)
            .replace("<cbc:Name>Service</cbc:Name>", "")
            .replace("<cac:PartyLegalEntity><cbc:RegistrationName>Buyer AG</cbc:RegistrationName></cac:PartyLegalEntity>", "")
            .replace("<cbc:IssueDate>2026-11-01</cbc:IssueDate>", "<cbc:IssueDate>1.11.2026</cbc:IssueDate>")
            .replace("<cbc:BaseQuantity unitCode=\"H87\">1</cbc:BaseQuantity>", "<cbc:BaseQuantity unitCode=\"H87\">1,0</cbc:BaseQuantity>");
        let r = read(x.as_bytes(), Media::Xml, &limits());
        let n = notes_of(&r);
        let (i, _, _) = found(r);
        assert_eq!(n, vec![Note::at("einvoice.value_left_out", "BT-26"), Note::at("einvoice.value_left_out", "BG-25"), Note::at("einvoice.value_left_out", "BT-72"), Note::at("einvoice.value_left_out", "BT-110")]);
        assert_eq!((i.delivery_date, i.tax, i.buyer_name, i.lines, i.line_count), (None, None, None, None, 2));
        assert_eq!(i.preceding.unwrap()[0].issue_date, None);
        // a required value of the type with more than two decimals fails
        let x = UBL.replace(r#"<cbc:PayableAmount currencyID="EUR">119.00</cbc:PayableAmount>"#, r#"<cbc:PayableAmount currencyID="EUR">119.001</cbc:PayableAmount>"#).replace("<cbc:ActualDeliveryDate>2026-11-28", "<cbc:ActualDeliveryDate>x");
        assert_eq!(read(x.as_bytes(), Media::Xml, &limits()), Read::Failed(vec![Note::at("einvoice.invalid", "BT-115"), Note::at("einvoice.value_left_out", "BT-72")]));
        // without positions: noted, still found
        let x = UBL.split(" <cac:InvoiceLine>").next().unwrap().to_string() + "</Invoice>";
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BG-25")]);
        assert_eq!(found(r).0.line_count, 0);
    }

    /// More than 2000 positions: none is written, the count is true.
    #[test]
    fn more_than_2000_positions_are_left_out_as_a_whole() {
        let line = UBL.split(" <cac:InvoiceLine>").nth(2).unwrap().trim_end_matches("</Invoice>");
        let head = UBL.split(" <cac:InvoiceLine>").next().unwrap();
        for (n, kept) in [(2000, true), (2001, false)] {
            let x = format!("{head}{}</Invoice>", format!(" <cac:InvoiceLine>{line}").repeat(n));
            let r = read(x.as_bytes(), Media::Xml, &Limits::with_deadline(16 << 20, 16 << 20, Instant::now() + Duration::from_secs(30)));
            let notes = notes_of(&r);
            let (i, _, _) = found(r);
            assert_eq!((i.line_count, i.lines.as_ref().map(Vec::len)), (n, kept.then_some(n)));
            if kept {
                assert_eq!(notes, vec![]);
                // the child's answer of it goes both ways
                let r = Read::Found(Box::new(i), Syntax::Ubl, "xml", vec![]);
                assert_eq!(from_answer(&answer(&r).to_string()).as_ref(), Some(&r));
            } else {
                assert_eq!(notes, vec![Note { code: "einvoice.lines_left_out", path: Some("BG-25"), count: Some(2001) }]);
                assert!(i.attributes("ubl", "xml", "h")["einvoiceLines"].is_null());
            }
        }
    }

    /// An answer beyond the budget loses its positions; the parent takes
    /// no answer with more positions than allowed, or than counted.
    #[test]
    fn the_answer_stays_within_its_budget() {
        let r = read(UBL.as_bytes(), Media::Xml, &limits());
        match within_budget(r, 100) {
            Read::Found(i, _, _, n) => assert_eq!((i.lines, n), (None, vec![Note { code: "einvoice.lines_left_out", path: Some("BG-25"), count: Some(2) }])),
            other => panic!("{other:?}"),
        }
        let mut v = answer(&read(UBL.as_bytes(), Media::Xml, &limits()));
        v["invoice"]["line_count"] = json!(3);
        assert_eq!(from_answer(&v.to_string()), None);
        v["invoice"]["line_count"] = json!(2);
        v["invoice"]["lines"][0]["name"] = json!("x".repeat(MAX_TEXT + 1));
        assert_eq!(from_answer(&v.to_string()), None);
        v["invoice"]["lines"][0]["name"] = json!({"deep": [1]});
        assert_eq!(from_answer(&v.to_string()), None);
        // L2: formats checked again, unknown fields and long lists refused
        let good = answer(&read(UBL.as_bytes(), Media::Xml, &limits()));
        assert!(from_answer(&good.to_string()).is_some());
        for (k, bad) in [("issue_date", json!("01.12.2026")), ("payable", json!("119.001")), ("due_date", json!("2026-12-31Z")), ("number", json!("")), ("secret", json!("x"))] {
            let mut v = good.clone();
            v["invoice"][k] = bad;
            assert_eq!(from_answer(&v.to_string()), None, "{k}");
        }
        let mut v = good.clone();
        v["invoice"]["taxes"] = json!(vec![v["invoice"]["taxes"][0].clone(); fields::MAX_ENTRIES + 1]);
        assert_eq!(from_answer(&v.to_string()), None);
        let mut v = good.clone();
        v["notes"] = json!(vec![json!({"code": "einvoice.none"}); MAX_NOTES + 1]);
        assert_eq!(from_answer(&v.to_string()), None);
        let mut v = good.clone();
        v["extra"] = json!(1);
        assert_eq!(from_answer(&v.to_string()), None);
        let mut v = good;
        v["invoice"]["lines"][0]["unknown"] = json!(1);
        assert_eq!(from_answer(&v.to_string()), None);
    }

    /// M1: a value with a comment or an element inside is malformed: a
    /// required one fails, an optional one is left out; CDATA is text.
    #[test]
    fn a_value_with_a_comment_or_an_element_inside_is_malformed() {
        let x = UBL.replace(r#"<cbc:PayableAmount currencyID="EUR">119.00</cbc:PayableAmount>"#, r#"<cbc:PayableAmount currencyID="EUR">1<!-- -->19.00</cbc:PayableAmount>"#);
        assert_eq!(read(x.as_bytes(), Media::Xml, &limits()), Read::Failed(vec![Note::at("einvoice.invalid", "BT-115")]));
        let x = UBL.replace("<cbc:BuyerReference>04011000-12345-34</cbc:BuyerReference>", "<cbc:BuyerReference>0401<b>1</b></cbc:BuyerReference>").replace("<cbc:ID>PO-4711</cbc:ID>", "<cbc:ID><![CDATA[PO-]]>4711</cbc:ID>");
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BT-10")]);
        let (i, _, _) = found(r);
        assert_eq!((i.buyer_reference, i.order_number.as_deref()), (None, Some("PO-4711")));
    }

    /// The tax total in the invoice's currency among two; BT-32 is FC
    /// first, else the first scheme other than VAT, never one without an
    /// id; BT-81 only when all payment means name it.
    #[test]
    fn currencies_schemes_and_payment_means_are_picked() {
        let x = UBL.replace(r#" <cac:TaxTotal><cbc:TaxAmount currencyID="EUR">19.00</cbc:TaxAmount>"#, r#" <cac:TaxTotal><cbc:TaxAmount currencyID="USD">21.00</cbc:TaxAmount></cac:TaxTotal>
 <cac:TaxTotal><cbc:TaxAmount currencyID="EUR">19.00</cbc:TaxAmount>"#);
        assert_eq!(found(read(x.as_bytes(), Media::Xml, &limits())).0.tax.as_deref(), Some("19.00"));
        let scheme = |id: &str, s: &str| format!("<cac:PartyTaxScheme><cbc:CompanyID>{id}</cbc:CompanyID><cac:TaxScheme>{s}</cac:TaxScheme></cac:PartyTaxScheme>");
        let fc = scheme("201/113/40209", "<cbc:ID>FC</cbc:ID>");
        for (extra, want) in [(scheme("X-1", "<cbc:ID>TAX</cbc:ID>"), Some("X-1")), (scheme("X-2", ""), None)] {
            let x = UBL.replace(&fc, &extra);
            assert_eq!(found(read(x.as_bytes(), Media::Xml, &limits())).0.seller_tax_number.as_deref(), want);
        }
        let x = UBL.replace(&fc, &format!("{}{fc}", scheme("X-1", "<cbc:ID>TAX</cbc:ID>")));
        assert_eq!(found(read(x.as_bytes(), Media::Xml, &limits())).0.seller_tax_number.as_deref(), Some("201/113/40209"));
        let second = "<cac:PaymentMeans><cbc:PaymentMeansCode>30</cbc:PaymentMeansCode></cac:PaymentMeans>\n <cac:PaymentTerms>";
        let x = UBL.replacen(" <cac:PaymentTerms>", &format!(" {second}"), 1);
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BT-81")]);
        let (i, _, _) = found(r);
        assert_eq!((i.payment_means, i.payment_reference.as_deref()), (None, Some("R-2026-17")));
    }

    /// A position whose price base, allowance or charge is given but
    /// unreadable takes the positions out; a bad rate goes alone.
    #[test]
    fn an_unreadable_price_base_allowance_or_charge_takes_the_positions_out() {
        for (from, to) in [
            ("<cbc:BaseQuantity unitCode=\"H87\">1</cbc:BaseQuantity>", "<cbc:BaseQuantity unitCode=\"H87\">one</cbc:BaseQuantity>"),
            ("<cbc:ChargeIndicator>true</cbc:ChargeIndicator><cbc:Amount currencyID=\"EUR\">7.50</cbc:Amount>", "<cbc:ChargeIndicator>true</cbc:ChargeIndicator><cbc:Amount currencyID=\"EUR\">7,50</cbc:Amount>"),
            // BG-27/BG-28 neither allowance nor charge
            ("<cbc:ChargeIndicator>true</cbc:ChargeIndicator><cbc:Amount currencyID=\"EUR\">7.50</cbc:Amount>", "<cbc:ChargeIndicator>maybe</cbc:ChargeIndicator><cbc:Amount currencyID=\"EUR\">7.50</cbc:Amount>"),
        ] {
            let x = UBL.replacen(from, to, 1);
            assert_ne!(x, UBL);
            let r = read(x.as_bytes(), Media::Xml, &limits());
            assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BG-25")], "{to}");
            assert_eq!(found(r).0.lines, None);
        }
        let x = UBL.replacen("<cbc:ID>S</cbc:ID><cbc:Percent>19</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory></cac:Item>\n  <cac:Price><cbc:PriceAmount currencyID=\"EUR\">40.00", "<cbc:ID>S</cbc:ID><cbc:Percent>x</cbc:Percent><cac:TaxScheme><cbc:ID>VAT</cbc:ID></cac:TaxScheme></cac:ClassifiedTaxCategory></cac:Item>\n  <cac:Price><cbc:PriceAmount currencyID=\"EUR\">40.00", 1);
        assert_ne!(x, UBL);
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BT-152")]);
        let l = found(r).0.lines.unwrap();
        assert_eq!((l[0].rate.as_deref(), l[1].rate.as_deref()), (None, Some("19")));
    }

    /// CII discount terms in another unit than days take the list out.
    #[test]
    fn cii_discount_terms_in_other_units_are_left_out() {
        let x = CII_XML.replace(r#"unitCode="DAY">10"#, r#"unitCode="WEE">2"#);
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BT-20")]);
        assert_eq!(found(r).0.discounts, None);
    }

    /// L4: the budget's note fits among the notes kept.
    #[test]
    fn the_budget_note_is_kept_with_many_notes() {
        let r = read(UBL.as_bytes(), Media::Xml, &limits());
        let Read::Found(i, s, src, _) = r else { panic!() };
        let many = vec![Note::code("einvoice.attachment_skipped"); MAX_NOTES];
        match within_budget(Read::Found(i, s, src, many), 100) {
            Read::Found(_, _, _, n) => assert_eq!((n.len(), n.last().map(|n| n.code)), (MAX_NOTES, Some("einvoice.lines_left_out"))),
            other => panic!("{other:?}"),
        }
    }

    /// A value given twice is malformed; terms left out take their
    /// discounts; a malformed scheme id is no "other than VAT"; a sum of
    /// allowances beyond a decimal takes the positions out.
    #[test]
    fn values_given_twice_and_dependent_values_are_consistent() {
        let pay = r#"<cbc:PayableAmount currencyID="EUR">119.00</cbc:PayableAmount>"#;
        let x = UBL.replace(pay, &format!("{pay}{pay}"));
        assert_eq!(read(x.as_bytes(), Media::Xml, &limits()), Read::Failed(vec![Note::at("einvoice.invalid", "BT-115")]));
        let br = "<cbc:BuyerReference>04011000-12345-34</cbc:BuyerReference>";
        let x = UBL.replace(br, &format!("{br}{br}"));
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BT-10")]);
        assert_eq!(found(r).0.buyer_reference, None);
        // terms with a comment inside: left out, and their discounts too
        let x = UBL.replace("Zahlbar innerhalb von 30 Tagen", "Zahlbar <!-- x --> innerhalb von 30 Tagen");
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note { code: "einvoice.value_left_out", path: Some("BT-20"), count: Some(2) }]);
        let (i, _, _) = found(r);
        assert_eq!((i.payment_terms, i.discounts), (None, None));
        let x = CII_XML.replace("Zahlbar binnen 30 Tagen", "Zahlbar <b/> binnen 30 Tagen\n#SKONTO#TAGE=5#PROZENT=1#");
        let (i, _, _) = found(read(x.as_bytes(), Media::Xml, &limits()));
        assert_eq!((i.payment_terms, i.discounts), (None, None));
        // the structured terms go too: what the terms said is not known
        let x = CII_XML.replace("Zahlbar binnen 30 Tagen", "Zahlbar <b/> binnen 30 Tagen");
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note { code: "einvoice.value_left_out", path: Some("BT-20"), count: Some(2) }]);
        assert_eq!(found(r).0.discounts, None);
        // BT-32: a scheme whose id is malformed is skipped
        let fc = "<cac:PartyTaxScheme><cbc:CompanyID>201/113/40209</cbc:CompanyID><cac:TaxScheme><cbc:ID>FC</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>";
        let x = UBL.replace(fc, "<cac:PartyTaxScheme><cbc:CompanyID>X-1</cbc:CompanyID><cac:TaxScheme><cbc:ID>V<!-- -->AT</cbc:ID></cac:TaxScheme></cac:PartyTaxScheme>");
        assert_eq!(found(read(x.as_bytes(), Media::Xml, &limits())).0.seller_tax_number, None);
        // allowances whose sum has more digits than a decimal may
        let big = "9".repeat(30);
        let x = UBL.replacen(r#"<cbc:Amount currencyID="EUR">5.00</cbc:Amount>"#, &format!(r#"<cbc:Amount currencyID="EUR">{big}</cbc:Amount>"#), 1).replacen(r#"<cbc:Amount currencyID="EUR">2.5</cbc:Amount>"#, &format!(r#"<cbc:Amount currencyID="EUR">{big}</cbc:Amount>"#), 1);
        let r = read(x.as_bytes(), Media::Xml, &limits());
        assert_eq!(notes_of(&r), vec![Note::at("einvoice.value_left_out", "BG-25")]);
        assert_eq!(found(r).0.lines, None);
    }

    #[test]
    fn other_encodings_are_read() {
        let latin = UBL.replace("encoding=\"UTF-8\"", "encoding=\"ISO-8859-1\"").replace("Buyer AG", "K\u{fc}nde AG");
        let bytes = encoding_rs::WINDOWS_1252.encode(&latin).0.into_owned();
        let (i, _, _) = found(read(&bytes, Media::Xml, &limits()));
        assert_eq!(i.buyer_name.as_deref(), Some("K\u{fc}nde AG"));
        let mut utf16 = vec![0xFF, 0xFE];
        for u in UBL.replace("encoding=\"UTF-8\"", "encoding=\"UTF-16\"").encode_utf16() {
            utf16.extend_from_slice(&u.to_le_bytes());
        }
        assert_eq!(found(read(&utf16, Media::Xml, &limits())).0.number, "R-2026-17");
    }
}
