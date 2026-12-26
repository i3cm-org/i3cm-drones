//! The values of an invoice, from UBL or CII, checked by their business
//! terms of EN 16931. A required value missing or malformed makes the
//! reading `failed`; an optional one malformed is left out with the note
//! `einvoice.value_left_out` and its path, and the reading stays `found`.
//! A list with a member that lacks a required value is left out as a
//! whole.

use super::fields::{Account, Adjustment, Discount, Invoice, Line, Preceding, Tax, MAX_ENTRIES, MAX_LINES};
use super::read::{Note, MAX_TEXT};

const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";
const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
const RSM: &str = super::read::CII;
const RAM: &str = "urn:un:unece:uncefact:data:standard:ReusableAggregateBusinessInformationEntity:100";

/// Elements of one kind looked at, where only a few are expected.
const FEW: usize = 16;

pub type Node<'a, 'i> = roxmltree::Node<'a, 'i>;

/// The invoice and the notes of what was left out; or, when a required
/// value is missing, the notes alone.
pub type Extracted = Result<(Invoice, Vec<Note>), Vec<Note>>;

fn child<'a, 'i>(n: Node<'a, 'i>, ns: &str, name: &str) -> Option<Node<'a, 'i>> {
    n.children().find(|c| c.is_element() && c.tag_name().name() == name && c.tag_name().namespace() == Some(ns))
}

fn children<'a, 'i>(n: Node<'a, 'i>, ns: &'a str, name: &'a str) -> impl Iterator<Item = Node<'a, 'i>> + 'a {
    n.children().filter(move |c| c.is_element() && c.tag_name().name() == name && c.tag_name().namespace() == Some(ns))
}

/// The children of `n` of one kind, `n` itself absent or not.
fn all<'a, 'i: 'a>(n: Option<Node<'a, 'i>>, ns: &'a str, name: &'a str) -> impl Iterator<Item = Node<'a, 'i>> + 'a {
    n.into_iter().flat_map(move |n| children(n, ns, name))
}

fn path<'a, 'i>(n: Option<Node<'a, 'i>>, steps: &[(&str, &str)]) -> Option<Node<'a, 'i>> {
    let mut n = n?;
    for (ns, name) in steps {
        n = child(n, ns, name)?;
    }
    Some(n)
}

/// Stands for a value that is not plain text (an element, a comment or a
/// processing instruction inside it): every check fails on it, as XML
/// text cannot hold U+0000.
const MALFORMED: &str = "\u{0}";

/// The text of a leaf that is given once: its text nodes (CDATA joined),
/// trimmed; none when empty; [`MALFORMED`] when it has other children, or
/// a sibling of its own name (a value given twice).
fn text(n: Option<Node>) -> Option<String> {
    let n = n?;
    let same = |x: &Node| x.is_element() && x.tag_name() == n.tag_name();
    if n.next_siblings().skip(1).any(|x| same(&x)) || n.prev_siblings().skip(1).any(|x| same(&x)) {
        return Some(MALFORMED.into());
    }
    plain(Some(n))
}

/// The text of a leaf among others of its name (notes joined, amounts in
/// several currencies).
fn plain(n: Option<Node>) -> Option<String> {
    let mut t = String::new();
    for c in n?.children() {
        if !c.is_text() {
            return Some(MALFORMED.into());
        }
        t.push_str(c.text().unwrap_or(""));
    }
    let t = t.trim();
    (!t.is_empty()).then(|| t.to_string())
}

/// An amount or a quantity: a leading `+` goes.
fn amt(n: Option<Node>) -> Option<String> {
    text(n).map(|t| t.strip_prefix('+').map(str::to_string).unwrap_or(t))
}

/// Texts of several elements, one per line.
fn joined<'a, 'i: 'a>(nodes: impl Iterator<Item = Node<'a, 'i>>) -> Option<String> {
    let t: Vec<String> = nodes.take(FEW).filter_map(|n| plain(Some(n))).collect();
    (!t.is_empty()).then(|| t.join("\n"))
}

fn add(list: &mut Vec<Note>, code: &'static str, path: &'static str, count: u64) {
    match list.iter_mut().find(|n| n.code == code && n.path == Some(path)) {
        Some(n) => n.count = Some(n.count.unwrap_or(0) + count),
        None => list.push(Note { code, path: Some(path), count: Some(count) }),
    }
}

/// The values, checked: `bad` names required values missing or
/// malformed, `notes` what was left out.
#[derive(Default)]
struct Check {
    bad: Vec<Note>,
    notes: Vec<Note>,
}

impl Check {
    fn need(&mut self, bt: &'static str, v: Option<String>, ok: fn(&str) -> bool) -> String {
        match req(v, ok) {
            Some(v) => v,
            None => {
                add(&mut self.bad, "einvoice.invalid", bt, 1);
                String::new()
            }
        }
    }

    fn may(&mut self, bt: &'static str, v: Option<String>, ok: fn(&str) -> bool) -> Option<String> {
        let v = v?;
        if fits(&v) && ok(&v) {
            Some(v)
        } else {
            self.left_out(bt);
            None
        }
    }

    fn left_out(&mut self, path: &'static str) {
        add(&mut self.notes, "einvoice.value_left_out", path, 1);
    }

    /// A list: none when empty; left out as a whole, with a note, when a
    /// member lacks a required value or there are more than `max`.
    fn list<T>(&mut self, path: &'static str, items: Vec<Option<T>>, max: usize) -> Option<Vec<T>> {
        if items.len() > max {
            self.left_out(path);
            return None;
        }
        match items.into_iter().collect::<Option<Vec<T>>>() {
            Some(v) if v.is_empty() => None,
            Some(v) => Some(v),
            None => {
                self.left_out(path);
                None
            }
        }
    }

    /// The positions: all, or none with a note when they are more than
    /// [`MAX_LINES`] or one cannot be read.
    fn lines<'a, 'i: 'a>(&mut self, nodes: impl Iterator<Item = Node<'a, 'i>>, count: usize, line: impl FnMut(&mut Check, Node<'a, 'i>) -> Option<Line>) -> Option<Vec<Line>> {
        let mut line = line;
        if count > MAX_LINES {
            add(&mut self.notes, "einvoice.lines_left_out", "BG-25", count as u64);
            return None;
        }
        if count == 0 {
            // EN 16931 asks for one at least: noted, the reading stays found
            self.left_out("BG-25");
            return None;
        }
        let items: Vec<Option<Line>> = nodes.map(|n| line(self, n)).collect();
        self.list("BG-25", items, MAX_LINES)
    }

    fn finish(self, inv: Invoice) -> Extracted {
        if self.bad.is_empty() {
            Ok((inv, self.notes))
        } else {
            let mut n = self.bad;
            n.extend(self.notes);
            Err(n)
        }
    }
}

/// A required value of a list member.
fn req(v: Option<String>, ok: fn(&str) -> bool) -> Option<String> {
    v.filter(|v| fits(v) && ok(v))
}

fn fits(s: &str) -> bool {
    s.chars().count() <= MAX_TEXT && !s.contains('\0')
}

/// An optional member that, when given, must be readable: `None` when it
/// is given and is not (the member cannot be read), else what it is.
fn given(v: Option<String>, ok: fn(&str) -> bool) -> Option<Option<String>> {
    match v {
        None => Some(None),
        v => req(v, ok).map(Some),
    }
}

fn any(_: &str) -> bool {
    true
}

fn digits(s: &str, max: usize) -> bool {
    !s.is_empty() && s.len() <= max && s.bytes().all(|b| b.is_ascii_digit())
}

fn decimal(s: &str, int: usize, frac: usize) -> bool {
    let u = s.strip_prefix('-').unwrap_or(s);
    match u.split_once('.') {
        Some((i, f)) => digits(i, int) && digits(f, frac),
        None => digits(u, int),
    }
}

/// An amount of the document level (`Decimal<18, 2>`): two decimals at
/// most, nothing rounded.
pub fn is_head_amount(s: &str) -> bool {
    decimal(s, 16, 2)
}

/// An amount, a quantity, a rate or a percentage in a list member: no
/// bound on its decimals but the length.
pub fn is_decimal(s: &str) -> bool {
    decimal(s, 30, 30)
}

/// A date `YYYY-MM-DD`, its digits checked before the calendar. A date
/// with a zone (`2026-12-01Z`, `…+01:00`) is not taken: EN 16931 dates
/// carry none.
pub fn is_date(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10 && b.iter().enumerate().all(|(i, c)| if i == 4 || i == 7 { *c == b'-' } else { c.is_ascii_digit() }) && chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
}

fn is_currency(s: &str) -> bool {
    s.len() == 3 && s.bytes().all(|b| b.is_ascii_uppercase())
}

fn is_type_code(s: &str) -> bool {
    (1..=3).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())
}

/// A code of a code list (tax category, unit, payment means).
fn is_code(s: &str) -> bool {
    (1..=16).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))
}

/// The sum of decimals, exactly; none for none, or when it does not fit.
fn sum(v: &[String]) -> Option<String> {
    let scale = v.iter().map(|s| s.split_once('.').map_or(0, |(_, f)| f.len())).max()?;
    let mut t: i128 = 0;
    for s in v {
        let (neg, u) = match s.strip_prefix('-') {
            Some(u) => (true, u),
            None => (false, s.as_str()),
        };
        let (i, f) = u.split_once('.').unwrap_or((u, ""));
        let d = format!("{i}{f:0<scale$}");
        if d.len() > 36 {
            return None;
        }
        let n: i128 = d.parse().ok()?;
        t = t.checked_add(if neg { -n } else { n })?;
    }
    let a = format!("{:0>width$}", t.unsigned_abs(), width = scale + 1);
    let (i, f) = a.split_at(a.len() - scale);
    let sign = if t < 0 { "-" } else { "" };
    Some(if scale == 0 { format!("{sign}{i}") } else { format!("{sign}{i}.{f}") })
}

/// The sums of a position's allowances and charges (BT-136, BT-141), from
/// its allowance or charge elements: (charge?, amount). `None` when one
/// cannot be read: without it the price would be wrong.
fn sums(items: Vec<(Option<bool>, Option<String>)>) -> Option<(Option<String>, Option<String>)> {
    let mut out = (None, None);
    for charge in [false, true] {
        let these: Vec<String> = items.iter().filter(|(k, _)| *k == Some(charge)).map(|(_, a)| req(a.clone(), is_decimal)).collect::<Option<_>>()?;
        if these.is_empty() {
            continue;
        }
        // a sum beyond the decimals of a member: the position cannot be read
        let s = Some(sum(&these).filter(|s| is_decimal(s))?);
        if charge {
            out.1 = s;
        } else {
            out.0 = s;
        }
    }
    if items.iter().any(|(k, _)| k.is_none()) {
        return None;
    }
    Some(out)
}

fn indicator(t: Option<String>) -> Option<bool> {
    match t?.to_ascii_lowercase().as_str() {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

/// The cash discounts of XRechnung's lines in BT-20
/// (`#SKONTO#TAGE=14#PROZENT=2.00#`, optionally `BASISBETRAG=…#`); other
/// text is not read.
fn skonto(c: &mut Check, terms: &str) -> Vec<Option<Discount>> {
    let mut out = vec![];
    for line in terms.lines().map(str::trim) {
        let Some(rest) = line.strip_prefix("#SKONTO#") else { continue };
        if out.len() > MAX_ENTRIES {
            break;
        }
        let (mut days, mut percent, mut base, mut ok) = (None, None, None, rest.ends_with('#'));
        for kv in rest.split('#').filter(|s| !s.is_empty()) {
            match kv.split_once('=') {
                Some(("TAGE", v)) if days.is_none() => days = Some(v.trim().to_string()),
                Some(("PROZENT", v)) if percent.is_none() => percent = Some(v.trim().to_string()),
                Some(("BASISBETRAG", v)) if base.is_none() => base = Some(v.trim().to_string()),
                _ => ok = false,
            }
        }
        out.push(discount(c, ok, days, percent, base));
    }
    out
}

/// The payment terms (BT-20) and the discounts of their `#SKONTO#` lines.
/// Terms left out take every discount with them (a second note at BT-20),
/// also CII's structured ones: what the terms said cannot be known, and
/// the two must not disagree. The flag says whether discounts went so.
fn terms_and_skonto(c: &mut Check, terms: Option<String>) -> (Option<String>, Vec<Option<Discount>>, bool) {
    let kept = c.may("BT-20", terms.clone(), any);
    if terms.is_some() && kept.is_none() {
        c.left_out("BT-20");
        return (None, vec![], true);
    }
    let found = kept.as_deref().map(|t| skonto(c, t)).unwrap_or_default();
    (kept, found, false)
}

fn discount(c: &mut Check, ok: bool, days: Option<String>, percent: Option<String>, base: Option<String>) -> Option<Discount> {
    if !ok {
        return None;
    }
    let days = req(days, |d| digits(d, 4))?.parse().ok()?;
    let percent = req(percent.map(|p| p.strip_prefix('+').map(str::to_string).unwrap_or(p)), is_decimal)?;
    let base = c.may("BT-20", base.map(|b| b.strip_prefix('+').map(str::to_string).unwrap_or(b)), is_decimal);
    Some(Discount { days, percent, base })
}

/// A date of CII (`DateTimeString`, format 102: `YYYYMMDD`) as
/// `YYYY-MM-DD`; another format as given (and so not a date).
fn cii_date(n: Option<Node>) -> Option<String> {
    let s = n?.children().find(|c| c.is_element() && c.tag_name().name() == "DateTimeString");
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
    let all: Vec<Node> = nodes.take(FEW).collect();
    let pick = all.iter().find(|n| n.attribute("currencyID") == Some(currency)).or(all.first());
    plain(pick.copied()).map(|t| t.strip_prefix('+').map(str::to_string).unwrap_or(t))
}

/// The code all payment means name (BT-81); [`MALFORMED`] when they name
/// different ones, or some none (left out with a note), none without any.
fn one_code(codes: impl Iterator<Item = Option<String>>) -> Option<String> {
    let codes: Vec<Option<String>> = codes.collect();
    let first = codes.iter().flatten().next()?.clone();
    if codes.iter().all(|c| c.as_deref() == Some(first.as_str())) {
        Some(first)
    } else {
        Some(MALFORMED.into())
    }
}

fn iban(v: Option<String>) -> Option<String> {
    v.map(|v| v.chars().filter(|c| !c.is_whitespace()).collect::<String>()).filter(|v| !v.is_empty())
}

pub fn ubl(root: Node, credit: bool) -> Extracted {
    let mut c = Check::default();
    let r = Some(root);
    let party = |role: &str| path(r, &[(CAC, role), (CAC, "Party")]);
    let name = |p: Option<Node>| text(path(p, &[(CAC, "PartyLegalEntity"), (CBC, "RegistrationName")])).or_else(|| text(path(p, &[(CAC, "PartyName"), (CBC, "Name")])));
    // (scheme, id) of the tax schemes of a party
    let schemes = |p: Option<Node>| -> Vec<(Option<String>, Option<String>)> { all(p, CAC, "PartyTaxScheme").take(8).map(|s| (text(path(Some(s), &[(CAC, "TaxScheme"), (CBC, "ID")])), text(child(s, CBC, "CompanyID")))).collect() };
    let seller = party("AccountingSupplierParty");
    let buyer = party("AccountingCustomerParty");
    let ss = schemes(seller);
    let seller_vat = ss.iter().find(|(s, _)| s.as_deref() == Some("VAT")).and_then(|(_, id)| id.clone());
    // FC first, else the first other than VAT; a scheme without an id is none
    let seller_tax = ss.iter().find(|(s, _)| s.as_deref() == Some("FC")).or_else(|| ss.iter().find(|(s, _)| s.as_deref().is_some_and(|s| s != "VAT" && fits(s)))).and_then(|(_, id)| id.clone());
    let bs = schemes(buyer);
    let buyer_vat = bs.iter().find(|(s, _)| s.as_deref() == Some("VAT")).or(bs.first()).and_then(|(_, id)| id.clone());
    let total = child(root, CAC, "LegalMonetaryTotal");
    let at = |n: &str| amt(total.and_then(|t| child(t, CBC, n)));
    let currency = c.need("BT-5", text(child(root, CBC, "DocumentCurrencyCode")), is_currency);
    let means: Vec<Node> = children(root, CAC, "PaymentMeans").take(FEW).collect();
    let due = text(child(root, CBC, "DueDate")).or_else(|| means.iter().find_map(|m| text(child(*m, CBC, "PaymentDueDate"))));
    let terms = joined(children(root, CAC, "PaymentTerms").take(FEW).flat_map(|t| children(t, CBC, "Note")));

    let preceding = children(root, CAC, "BillingReference").filter_map(|b| child(b, CAC, "InvoiceDocumentReference")).take(MAX_ENTRIES + 1).map(|d| Some(Preceding { number: req(text(child(d, CBC, "ID")), any)?, issue_date: c.may("BT-26", text(child(d, CBC, "IssueDate")), is_date) })).collect();
    let preceding = c.list("BG-3", preceding, MAX_ENTRIES);
    let tax_total = children(root, CAC, "TaxTotal").take(FEW).find(|t| child(*t, CAC, "TaxSubtotal").is_some());
    let taxes = all(tax_total, CAC, "TaxSubtotal")
        .take(MAX_ENTRIES + 1)
        .map(|s| {
            let cat = child(s, CAC, "TaxCategory");
            Some(Tax {
                base: req(amt(child(s, CBC, "TaxableAmount")), is_decimal)?,
                amount: req(amt(child(s, CBC, "TaxAmount")), is_decimal)?,
                category: req(text(path(cat, &[(CBC, "ID")])), is_code)?,
                rate: c.may("BT-119", amt(path(cat, &[(CBC, "Percent")])), is_decimal),
                reason: c.may("BT-120", text(path(cat, &[(CBC, "TaxExemptionReason")])), any),
            })
        })
        .collect();
    let taxes = c.list("BG-23", taxes, MAX_ENTRIES);
    let adjustments = children(root, CAC, "AllowanceCharge")
        .take(MAX_ENTRIES + 1)
        .map(|a| {
            let charge = indicator(text(child(a, CBC, "ChargeIndicator")))?;
            let cat = child(a, CAC, "TaxCategory");
            let bt = |allowance: &'static str, charge_bt: &'static str| if charge { charge_bt } else { allowance };
            Some(Adjustment {
                charge,
                amount: req(amt(child(a, CBC, "Amount")), is_decimal)?,
                category: c.may(bt("BT-95", "BT-102"), text(path(cat, &[(CBC, "ID")])), is_code),
                rate: c.may(bt("BT-96", "BT-103"), amt(path(cat, &[(CBC, "Percent")])), is_decimal),
                reason: c.may(bt("BT-97", "BT-104"), text(child(a, CBC, "AllowanceChargeReason")), any),
            })
        })
        .collect();
    let adjustments = c.list("BG-20", adjustments, MAX_ENTRIES);
    let (payment_terms, discounts, _) = terms_and_skonto(&mut c, terms);
    let discounts = c.list("BT-20", discounts, MAX_ENTRIES);
    let accounts = means
        .iter()
        .flat_map(|m| children(*m, CAC, "PayeeFinancialAccount"))
        .take(MAX_ENTRIES + 1)
        .map(|a| Some(Account { iban: iban(req(text(child(a, CBC, "ID")), any))?, holder: c.may("BT-85", text(child(a, CBC, "Name")), any), bic: c.may("BT-86", text(path(Some(a), &[(CAC, "FinancialInstitutionBranch"), (CBC, "ID")])), any) }))
        .collect();
    let accounts = c.list("BG-17", accounts, MAX_ENTRIES);
    let line_name = if credit { "CreditNoteLine" } else { "InvoiceLine" };
    let line_count = children(root, CAC, line_name).count();
    let lines = c.lines(children(root, CAC, line_name), line_count, |c, l| ubl_line(c, l, credit));
    let payee = path(r, &[(CAC, "PayeeParty")]);

    let inv = Invoice {
        number: c.need("BT-1", text(child(root, CBC, "ID")), any),
        issue_date: c.need("BT-2", text(child(root, CBC, "IssueDate")), is_date),
        type_code: c.need("BT-3", text(child(root, CBC, if credit { "CreditNoteTypeCode" } else { "InvoiceTypeCode" })), is_type_code),
        buyer_reference: c.may("BT-10", text(child(root, CBC, "BuyerReference")), any),
        order_number: c.may("BT-13", text(path(r, &[(CAC, "OrderReference"), (CBC, "ID")])), any),
        delivery_date: c.may("BT-72", text(path(r, &[(CAC, "Delivery"), (CBC, "ActualDeliveryDate")])), is_date),
        preceding,
        seller_name: c.need("BT-27", name(seller), any),
        seller_vat: c.may("BT-31", seller_vat, any),
        seller_tax_number: c.may("BT-32", seller_tax, any),
        buyer_name: c.may("BT-44", name(buyer), any),
        buyer_vat: c.may("BT-48", buyer_vat, any),
        line_total: c.may("BT-106", at("LineExtensionAmount"), is_head_amount),
        net: c.need("BT-109", at("TaxExclusiveAmount"), is_head_amount),
        tax: c.may("BT-110", amount_in(children(root, CAC, "TaxTotal").filter_map(|t| child(t, CBC, "TaxAmount")), &currency), is_head_amount),
        gross: c.need("BT-112", at("TaxInclusiveAmount"), is_head_amount),
        prepaid: c.may("BT-113", at("PrepaidAmount"), is_head_amount),
        rounding: c.may("BT-114", at("PayableRoundingAmount"), is_head_amount),
        payable: c.need("BT-115", at("PayableAmount"), is_head_amount),
        taxes,
        adjustments,
        due_date: c.may("BT-9", due, is_date),
        payment_terms,
        discounts,
        payment_means: c.may("BT-81", one_code(means.iter().map(|m| text(child(*m, CBC, "PaymentMeansCode")))), is_code),
        payment_reference: c.may("BT-83", means.iter().find_map(|m| text(child(*m, CBC, "PaymentID"))), any),
        payee_name: c.may("BT-59", name(payee), any),
        accounts,
        line_count,
        lines,
        currency,
    };
    c.finish(inv)
}

fn ubl_line(c: &mut Check, l: Node, credit: bool) -> Option<Line> {
    let item = child(l, CAC, "Item");
    let qty = child(l, CBC, if credit { "CreditedQuantity" } else { "InvoicedQuantity" });
    let price = child(l, CAC, "Price");
    let cat = path(item, &[(CAC, "ClassifiedTaxCategory")]);
    let id = req(text(child(l, CBC, "ID")), any)?;
    let name = req(text(path(item, &[(CBC, "Name")])), any)?;
    let quantity = req(amt(qty), is_decimal)?;
    let unit = req(qty.and_then(|q| q.attribute("unitCode")).map(|u| u.trim().to_string()), is_code)?;
    let price_v = req(amt(path(price, &[(CBC, "PriceAmount")])), is_decimal)?;
    let net = req(amt(child(l, CBC, "LineExtensionAmount")), is_decimal)?;
    let category = req(text(path(cat, &[(CBC, "ID")])), is_code)?;
    let price_base = given(amt(path(price, &[(CBC, "BaseQuantity")])), is_decimal)?;
    let adj = children(l, CAC, "AllowanceCharge").take(FEW).map(|a| (indicator(text(child(a, CBC, "ChargeIndicator"))), amt(child(a, CBC, "Amount")))).collect();
    let (allowance, charge) = sums(adj)?;
    Some(Line {
        id,
        name,
        description: c.may("BT-154", text(path(item, &[(CBC, "Description")])), any),
        seller_article: c.may("BT-155", text(path(item, &[(CAC, "SellersItemIdentification"), (CBC, "ID")])), any),
        buyer_article: c.may("BT-156", text(path(item, &[(CAC, "BuyersItemIdentification"), (CBC, "ID")])), any),
        gtin: c.may("BT-157", text(path(item, &[(CAC, "StandardItemIdentification"), (CBC, "ID")])), any),
        order_line: c.may("BT-132", text(path(Some(l), &[(CAC, "OrderLineReference"), (CBC, "LineID")])), any),
        quantity,
        unit,
        price: price_v,
        price_base,
        allowance,
        charge,
        net,
        category,
        rate: c.may("BT-152", amt(path(cat, &[(CBC, "Percent")])), is_decimal),
    })
}

pub fn cii(root: Node) -> Extracted {
    let mut c = Check::default();
    let doc = child(root, RSM, "ExchangedDocument");
    let tx = child(root, RSM, "SupplyChainTradeTransaction");
    let agreement = path(tx, &[(RAM, "ApplicableHeaderTradeAgreement")]);
    let settlement = path(tx, &[(RAM, "ApplicableHeaderTradeSettlement")]);
    let party = |role: &str| path(agreement, &[(RAM, role)]);
    let regs = |p: Option<Node>, scheme: &str| text(all(p, RAM, "SpecifiedTaxRegistration").take(8).filter_map(|r| child(r, RAM, "ID")).find(|r| r.attribute("schemeID") == Some(scheme)));
    let seller = party("SellerTradeParty");
    let buyer = party("BuyerTradeParty");
    let sum_ = path(settlement, &[(RAM, "SpecifiedTradeSettlementHeaderMonetarySummation")]);
    let at = |n: &str| amt(path(sum_, &[(RAM, n)]));
    let currency = c.need("BT-5", text(path(settlement, &[(RAM, "InvoiceCurrencyCode")])), is_currency);
    let pterms: Vec<Node> = all(settlement, RAM, "SpecifiedTradePaymentTerms").take(FEW).collect();
    let means: Vec<Node> = all(settlement, RAM, "SpecifiedTradeSettlementPaymentMeans").take(FEW).collect();
    let due = pterms.iter().find_map(|t| cii_date(child(*t, RAM, "DueDateDateTime")));
    let terms = joined(pterms.iter().flat_map(|t| children(*t, RAM, "Description")));

    let preceding = all(settlement, RAM, "InvoiceReferencedDocument").take(MAX_ENTRIES + 1).map(|d| Some(Preceding { number: req(text(child(d, RAM, "IssuerAssignedID")), any)?, issue_date: c.may("BT-26", cii_date(child(d, RAM, "FormattedIssueDateTime")), is_date) })).collect();
    let preceding = c.list("BG-3", preceding, MAX_ENTRIES);
    let taxes = all(settlement, RAM, "ApplicableTradeTax")
        .take(MAX_ENTRIES + 1)
        .map(|t| {
            Some(Tax {
                base: req(amt(child(t, RAM, "BasisAmount")), is_decimal)?,
                amount: req(amt(child(t, RAM, "CalculatedAmount")), is_decimal)?,
                category: req(text(child(t, RAM, "CategoryCode")), is_code)?,
                rate: c.may("BT-119", amt(child(t, RAM, "RateApplicablePercent")), is_decimal),
                reason: c.may("BT-120", text(child(t, RAM, "ExemptionReason")), any),
            })
        })
        .collect();
    let taxes = c.list("BG-23", taxes, MAX_ENTRIES);
    let adjustments = all(settlement, RAM, "SpecifiedTradeAllowanceCharge")
        .take(MAX_ENTRIES + 1)
        .map(|a| {
            let charge = indicator(text(path(Some(a), &[(RAM, "ChargeIndicator")]).and_then(|i| i.children().find(|x| x.is_element() && x.tag_name().name() == "Indicator"))))?;
            let tax = child(a, RAM, "CategoryTradeTax");
            let bt = |allowance: &'static str, charge_bt: &'static str| if charge { charge_bt } else { allowance };
            Some(Adjustment {
                charge,
                amount: req(amt(child(a, RAM, "ActualAmount")), is_decimal)?,
                category: c.may(bt("BT-95", "BT-102"), text(path(tax, &[(RAM, "CategoryCode")])), is_code),
                rate: c.may(bt("BT-96", "BT-103"), amt(path(tax, &[(RAM, "RateApplicablePercent")])), is_decimal),
                reason: c.may(bt("BT-97", "BT-104"), text(child(a, RAM, "Reason")), any),
            })
        })
        .collect();
    let adjustments = c.list("BG-20", adjustments, MAX_ENTRIES);
    // XRechnung's lines in BT-20; else the structured discount terms
    let (payment_terms, mut discounts, dropped) = terms_and_skonto(&mut c, terms);
    if discounts.is_empty() && !dropped {
        discounts = pterms
            .iter()
            .flat_map(|t| children(*t, RAM, "ApplicableTradePaymentDiscountTerms"))
            .take(MAX_ENTRIES + 1)
            .map(|d| {
                let period = child(d, RAM, "BasisPeriodMeasure");
                let in_days = period.and_then(|p| p.attribute("unitCode")).is_none_or(|u| u == "DAY");
                discount(&mut c, in_days, text(period), text(child(d, RAM, "CalculationPercent")), text(child(d, RAM, "BasisAmount")))
            })
            .collect();
    }
    let discounts = c.list("BT-20", discounts, MAX_ENTRIES);
    let accounts = means
        .iter()
        .filter_map(|m| child(*m, RAM, "PayeePartyCreditorFinancialAccount").map(|a| (a, path(Some(*m), &[(RAM, "PayeeSpecifiedCreditorFinancialInstitution"), (RAM, "BICID")]))))
        .take(MAX_ENTRIES + 1)
        .map(|(a, bic)| Some(Account { iban: iban(req(text(child(a, RAM, "IBANID")).or_else(|| text(child(a, RAM, "ProprietaryID"))), any))?, holder: c.may("BT-85", text(child(a, RAM, "AccountName")), any), bic: c.may("BT-86", text(bic), any) }))
        .collect();
    let accounts = c.list("BG-17", accounts, MAX_ENTRIES);
    let line_count = all(tx, RAM, "IncludedSupplyChainTradeLineItem").count();
    let lines = c.lines(all(tx, RAM, "IncludedSupplyChainTradeLineItem"), line_count, cii_line);

    let inv = Invoice {
        number: c.need("BT-1", text(path(doc, &[(RAM, "ID")])), any),
        issue_date: c.need("BT-2", cii_date(path(doc, &[(RAM, "IssueDateTime")])), is_date),
        type_code: c.need("BT-3", text(path(doc, &[(RAM, "TypeCode")])), is_type_code),
        buyer_reference: c.may("BT-10", text(path(agreement, &[(RAM, "BuyerReference")])), any),
        order_number: c.may("BT-13", text(path(agreement, &[(RAM, "BuyerOrderReferencedDocument"), (RAM, "IssuerAssignedID")])), any),
        delivery_date: c.may("BT-72", cii_date(path(tx, &[(RAM, "ApplicableHeaderTradeDelivery"), (RAM, "ActualDeliverySupplyChainEvent"), (RAM, "OccurrenceDateTime")])), is_date),
        preceding,
        seller_name: c.need("BT-27", text(path(seller, &[(RAM, "Name")])), any),
        seller_vat: c.may("BT-31", regs(seller, "VA"), any),
        seller_tax_number: c.may("BT-32", regs(seller, "FC"), any),
        buyer_name: c.may("BT-44", text(path(buyer, &[(RAM, "Name")])), any),
        buyer_vat: c.may("BT-48", regs(buyer, "VA"), any),
        line_total: c.may("BT-106", at("LineTotalAmount"), is_head_amount),
        net: c.need("BT-109", at("TaxBasisTotalAmount"), is_head_amount),
        tax: c.may("BT-110", amount_in(all(sum_, RAM, "TaxTotalAmount"), &currency), is_head_amount),
        gross: c.need("BT-112", at("GrandTotalAmount"), is_head_amount),
        prepaid: c.may("BT-113", at("TotalPrepaidAmount"), is_head_amount),
        rounding: c.may("BT-114", at("RoundingAmount"), is_head_amount),
        payable: c.need("BT-115", at("DuePayableAmount"), is_head_amount),
        taxes,
        adjustments,
        due_date: c.may("BT-9", due, is_date),
        payment_terms,
        discounts,
        payment_means: c.may("BT-81", one_code(means.iter().map(|m| text(child(*m, RAM, "TypeCode")))), is_code),
        payment_reference: c.may("BT-83", text(path(settlement, &[(RAM, "PaymentReference")])), any),
        payee_name: c.may("BT-59", text(path(settlement, &[(RAM, "PayeeTradeParty"), (RAM, "Name")])), any),
        accounts,
        line_count,
        lines,
        currency,
    };
    c.finish(inv)
}

fn cii_line(c: &mut Check, l: Node) -> Option<Line> {
    let l = Some(l);
    let product = path(l, &[(RAM, "SpecifiedTradeProduct")]);
    let agreement = path(l, &[(RAM, "SpecifiedLineTradeAgreement")]);
    let price = path(agreement, &[(RAM, "NetPriceProductTradePrice")]);
    let qty = path(l, &[(RAM, "SpecifiedLineTradeDelivery"), (RAM, "BilledQuantity")]);
    let settlement = path(l, &[(RAM, "SpecifiedLineTradeSettlement")]);
    let tax = path(settlement, &[(RAM, "ApplicableTradeTax")]);
    let id = req(text(path(l, &[(RAM, "AssociatedDocumentLineDocument"), (RAM, "LineID")])), any)?;
    let name = req(text(path(product, &[(RAM, "Name")])), any)?;
    let quantity = req(amt(qty), is_decimal)?;
    let unit = req(qty.and_then(|q| q.attribute("unitCode")).map(|u| u.trim().to_string()), is_code)?;
    let price_v = req(amt(path(price, &[(RAM, "ChargeAmount")])), is_decimal)?;
    let net = req(amt(path(settlement, &[(RAM, "SpecifiedTradeSettlementLineMonetarySummation"), (RAM, "LineTotalAmount")])), is_decimal)?;
    let category = req(text(path(tax, &[(RAM, "CategoryCode")])), is_code)?;
    let adj = all(settlement, RAM, "SpecifiedTradeAllowanceCharge")
        .take(FEW)
        .map(|a| (indicator(text(path(Some(a), &[(RAM, "ChargeIndicator")]).and_then(|i| i.children().find(|x| x.is_element() && x.tag_name().name() == "Indicator")))), amt(child(a, RAM, "ActualAmount"))))
        .collect();
    let price_base = given(amt(path(price, &[(RAM, "BasisQuantity")])), is_decimal)?;
    let (allowance, charge) = sums(adj)?;
    Some(Line {
        id,
        name,
        description: c.may("BT-154", text(path(product, &[(RAM, "Description")])), any),
        seller_article: c.may("BT-155", text(path(product, &[(RAM, "SellerAssignedID")])), any),
        buyer_article: c.may("BT-156", text(path(product, &[(RAM, "BuyerAssignedID")])), any),
        gtin: c.may("BT-157", text(path(product, &[(RAM, "GlobalID")])), any),
        order_line: c.may("BT-132", text(path(agreement, &[(RAM, "BuyerOrderReferencedDocument"), (RAM, "LineID")])), any),
        quantity,
        unit,
        price: price_v,
        price_base,
        allowance,
        charge,
        net,
        category,
        rate: c.may("BT-152", amt(path(tax, &[(RAM, "RateApplicablePercent")])), is_decimal),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_are_exact_and_values_are_checked() {
        let s = |v: &[&str]| sum(&v.iter().map(|x| x.to_string()).collect::<Vec<_>>());
        assert_eq!(s(&["1.5", "2.25", "-0.75"]).as_deref(), Some("3.00"));
        assert_eq!(s(&["-3", "1"]).as_deref(), Some("-2"));
        assert_eq!(s(&["0.001", "0.01"]).as_deref(), Some("0.011"));
        assert_eq!(s(&[]), None);
        assert!(is_head_amount("-12.5") && is_head_amount("100") && !is_head_amount("1.234") && !is_head_amount("1,00") && !is_head_amount("1.") && !is_head_amount(""));
        assert!(is_decimal("0.0001") && is_decimal("2.123456789012345") && !is_decimal("1 000.00") && !is_decimal("+1"));
        assert!(is_date("2026-12-01") && !is_date("2026-12-1") && !is_date("20261201"));
        // L1: the bytes before the calendar; no zone
        for d in ["2026- 1- 1", "+026-01-01", "2026-02-30", "2026-12-01Z", "\u{0}"] {
            assert!(!is_date(d), "{d}");
        }
    }

    #[test]
    fn skonto_lines_are_read_and_free_text_is_not() {
        let mut c = Check::default();
        let d = skonto(&mut c, "Zahlbar in 30 Tagen\n#SKONTO#TAGE=14#PROZENT=2.00#\n#SKONTO#TAGE=7#PROZENT=3#BASISBETRAG=100.00#\n2% Skonto bei Zahlung in 10 Tagen");
        assert_eq!(d, vec![Some(Discount { days: 14, percent: "2.00".into(), base: None }), Some(Discount { days: 7, percent: "3".into(), base: Some("100.00".into()) })]);
        assert!(c.notes.is_empty());
        let d = skonto(&mut c, "#SKONTO#TAGE=x#PROZENT=2#\n#SKONTO#TAGE=1#PROZENT=2#BASISBETRAG=1,0#");
        assert_eq!(d, vec![None, Some(Discount { days: 1, percent: "2".into(), base: None })]);
        assert_eq!(c.notes, vec![Note::at("einvoice.value_left_out", "BT-20")]);
    }
}
