//! The invoice data the drone writes: the attributes of the module's type
//! (`procurement:EInvoiceData` in the deployment it is made for), each
//! named with the prefix `einvoice`, and the members of its lists.
//!
//! Amounts and quantities are text with a point, no thousands separator,
//! a sign allowed; dates are `YYYY-MM-DD`. Nothing is rounded.

use super::extract::{is_date, is_decimal, is_head_amount};
use serde::de::{Deserializer, Error as _, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::marker::PhantomData;
use serde_json::{json, Map, Value};

/// Positions written at most; with more, no position is written (and the
/// note `einvoice.lines_left_out` says so).
pub const MAX_LINES: usize = 2000;

/// Members of another list at most; with more, the list is left out.
pub const MAX_ENTRIES: usize = 200;

/// A preceding invoice (BG-3).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Preceding {
    pub number: String,
    pub issue_date: Option<String>,
}

/// A VAT breakdown (BG-23).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Tax {
    pub category: String,
    pub rate: Option<String>,
    pub base: String,
    pub amount: String,
    pub reason: Option<String>,
}

/// An allowance (BG-20) or a charge (BG-21) on the document level.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Adjustment {
    pub charge: bool,
    pub amount: String,
    pub category: Option<String>,
    pub rate: Option<String>,
    pub reason: Option<String>,
}

/// A cash discount (Skonto) as the invoice states it in a structured form.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Discount {
    pub days: u32,
    pub percent: String,
    pub base: Option<String>,
}

/// A credit transfer account (BG-17).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Account {
    pub iban: String,
    pub holder: Option<String>,
    pub bic: Option<String>,
}

/// A position (BG-25).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Line {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub seller_article: Option<String>,
    pub buyer_article: Option<String>,
    pub gtin: Option<String>,
    pub order_line: Option<String>,
    pub quantity: String,
    pub unit: String,
    pub price: String,
    pub price_base: Option<String>,
    pub allowance: Option<String>,
    pub charge: Option<String>,
    pub net: String,
    pub category: String,
    pub rate: Option<String>,
}

/// An invoice as read (EN 16931). Deserialized (the reading child's
/// answer) with its lists bounded while they are read.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Invoice {
    pub number: String,
    pub issue_date: String,
    pub type_code: String,
    pub currency: String,
    pub buyer_reference: Option<String>,
    pub order_number: Option<String>,
    pub delivery_date: Option<String>,
    #[serde(default, deserialize_with = "entries")]
    pub preceding: Option<Vec<Preceding>>,
    pub seller_name: String,
    pub seller_vat: Option<String>,
    pub seller_tax_number: Option<String>,
    pub buyer_name: Option<String>,
    pub buyer_vat: Option<String>,
    pub line_total: Option<String>,
    pub net: String,
    pub tax: Option<String>,
    pub gross: String,
    pub prepaid: Option<String>,
    pub rounding: Option<String>,
    pub payable: String,
    #[serde(default, deserialize_with = "entries")]
    pub taxes: Option<Vec<Tax>>,
    #[serde(default, deserialize_with = "entries")]
    pub adjustments: Option<Vec<Adjustment>>,
    pub due_date: Option<String>,
    pub payment_terms: Option<String>,
    #[serde(default, deserialize_with = "entries")]
    pub discounts: Option<Vec<Discount>>,
    pub payment_means: Option<String>,
    pub payment_reference: Option<String>,
    pub payee_name: Option<String>,
    #[serde(default, deserialize_with = "entries")]
    pub accounts: Option<Vec<Account>>,
    pub line_count: usize,
    #[serde(default, deserialize_with = "lines")]
    pub lines: Option<Vec<Line>>,
}

/// A list as the value of an attribute: each member without its absent
/// values; `null` for no list.
fn list<T: Serialize>(v: &Option<Vec<T>>) -> Value {
    let Some(v) = v else { return Value::Null };
    let mut a = serde_json::to_value(v).unwrap_or(Value::Null);
    if let Value::Array(items) = &mut a {
        for i in items {
            if let Value::Object(m) = i {
                m.retain(|_, x| !x.is_null());
            }
        }
    }
    a
}

impl Invoice {
    /// The attributes of the data written, every key named (`null` for a
    /// value the invoice does not give).
    pub fn attributes(&self, syntax: &str, source: &str, content_hash: &str) -> Map<String, Value> {
        let o = |v: &Option<String>| v.as_ref().map(|s| json!(s)).unwrap_or(Value::Null);
        let v = json!({
            "einvoiceContentHash": content_hash,
            "einvoiceSyntax": syntax,
            "einvoiceSource": source,
            "einvoiceNumber": self.number,
            "einvoiceIssueDate": self.issue_date,
            "einvoiceTypeCode": self.type_code,
            "einvoiceCurrency": self.currency,
            "einvoiceBuyerReference": o(&self.buyer_reference),
            "einvoiceOrderNumber": o(&self.order_number),
            "einvoiceDeliveryDate": o(&self.delivery_date),
            "einvoicePreceding": list(&self.preceding),
            "einvoiceSellerName": self.seller_name,
            "einvoiceSellerVatId": o(&self.seller_vat),
            "einvoiceSellerTaxNumber": o(&self.seller_tax_number),
            "einvoiceBuyerName": o(&self.buyer_name),
            "einvoiceBuyerVatId": o(&self.buyer_vat),
            "einvoiceLineTotal": o(&self.line_total),
            "einvoiceNetAmount": self.net,
            "einvoiceTaxAmount": o(&self.tax),
            "einvoiceGrossAmount": self.gross,
            "einvoicePrepaidAmount": o(&self.prepaid),
            "einvoiceRoundingAmount": o(&self.rounding),
            "einvoicePayableAmount": self.payable,
            "einvoiceTaxes": list(&self.taxes),
            "einvoiceAdjustments": list(&self.adjustments),
            "einvoiceDueDate": o(&self.due_date),
            "einvoicePaymentTerms": o(&self.payment_terms),
            "einvoiceDiscounts": list(&self.discounts),
            "einvoicePaymentMeans": o(&self.payment_means),
            "einvoicePaymentReference": o(&self.payment_reference),
            "einvoicePayeeName": o(&self.payee_name),
            "einvoiceAccounts": list(&self.accounts),
            "einvoiceLineCount": self.line_count,
            "einvoiceLines": list(&self.lines),
        });
        match v {
            Value::Object(m) => m,
            _ => Map::new(),
        }
    }
}

/// A list of at most `max` members, refused while it is read when longer.
pub(super) fn upto<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D, max: usize) -> Result<Option<Vec<T>>, D::Error> {
    struct V<T> {
        max: usize,
        t: PhantomData<T>,
    }
    impl<'de, T: Deserialize<'de>> Visitor<'de> for V<T> {
        type Value = Option<Vec<T>>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            write!(f, "a list of at most {} members, or null", self.max)
        }
        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_some<D2: Deserializer<'de>>(self, d: D2) -> Result<Self::Value, D2::Error> {
            d.deserialize_seq(self)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut v = Vec::new();
            while let Some(x) = seq.next_element()? {
                if v.len() == self.max {
                    return Err(A::Error::invalid_length(self.max + 1, &self));
                }
                v.push(x);
            }
            Ok(Some(v))
        }
    }
    d.deserialize_option(V { max, t: PhantomData })
}

fn entries<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<Vec<T>>, D::Error> {
    upto(d, MAX_ENTRIES)
}

fn lines<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<Vec<T>>, D::Error> {
    upto(d, MAX_LINES)
}

/// Every member of a list fits; a list given is not empty.
fn each<T>(l: &Option<Vec<T>>, ok: impl Fn(&T) -> bool) -> bool {
    l.as_ref().is_none_or(|l| !l.is_empty() && l.iter().all(ok))
}

impl Invoice {
    /// The checks of the reader once more, for an invoice of the reading
    /// child's answer: texts of at most `max_text` characters, the
    /// formats of dates and amounts, required values given, positions
    /// as many as counted.
    pub fn valid(&self, max_text: usize) -> bool {
        let t = |s: &str| !s.is_empty() && s.chars().count() <= max_text && !s.contains('\0');
        let o = |s: &Option<String>| s.as_deref().is_none_or(t);
        let date = |s: &Option<String>| s.as_deref().is_none_or(is_date);
        let head = |s: &Option<String>| s.as_deref().is_none_or(is_head_amount);
        let dec = |s: &Option<String>| s.as_deref().is_none_or(is_decimal);
        let required = [&self.number, &self.issue_date, &self.type_code, &self.currency, &self.seller_name, &self.net, &self.gross, &self.payable];
        let optional = [&self.buyer_reference, &self.order_number, &self.delivery_date, &self.seller_vat, &self.seller_tax_number, &self.buyer_name, &self.buyer_vat, &self.line_total, &self.tax, &self.prepaid, &self.rounding, &self.due_date, &self.payment_terms, &self.payment_means, &self.payment_reference, &self.payee_name];
        required.iter().all(|s| t(s))
            && optional.iter().all(|s| o(s))
            && is_date(&self.issue_date)
            && date(&self.delivery_date)
            && date(&self.due_date)
            && [&self.net, &self.gross, &self.payable].iter().all(|a| is_head_amount(a))
            && [&self.line_total, &self.tax, &self.prepaid, &self.rounding].iter().all(|a| head(a))
            && each(&self.preceding, |p: &Preceding| t(&p.number) && o(&p.issue_date) && date(&p.issue_date))
            && each(&self.taxes, |x: &Tax| t(&x.category) && is_decimal(&x.base) && is_decimal(&x.amount) && dec(&x.rate) && o(&x.reason))
            && each(&self.adjustments, |x: &Adjustment| is_decimal(&x.amount) && o(&x.category) && dec(&x.rate) && o(&x.reason))
            && each(&self.discounts, |x: &Discount| is_decimal(&x.percent) && dec(&x.base))
            && each(&self.accounts, |x: &Account| t(&x.iban) && o(&x.holder) && o(&x.bic))
            && each(&self.lines, |x: &Line| {
                [&x.id, &x.name, &x.unit, &x.category].iter().all(|s| t(s))
                    && [&x.quantity, &x.price, &x.net].iter().all(|s| is_decimal(s))
                    && [&x.description, &x.seller_article, &x.buyer_article, &x.gtin, &x.order_line].iter().all(|s| o(s))
                    && [&x.price_base, &x.allowance, &x.charge, &x.rate].iter().all(|s| dec(s))
            })
            && self.lines.as_ref().is_none_or(|l| l.len() == self.line_count)
    }
}
