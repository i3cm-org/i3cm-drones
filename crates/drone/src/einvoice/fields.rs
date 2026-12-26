//! The invoice data the drone writes: the attributes of the module's type
//! (`procurement:EInvoiceData` in the deployment it is made for), each
//! named with the prefix `einvoice`, and the members of its lists.
//!
//! Amounts and quantities are text with a point, no thousands separator,
//! a sign allowed; dates are `YYYY-MM-DD`. Nothing is rounded.

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// Positions written at most; with more, no position is written (and the
/// note `einvoice.lines_left_out` says so).
pub const MAX_LINES: usize = 2000;

/// A preceding invoice (BG-3).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Preceding {
    pub number: String,
    pub issue_date: Option<String>,
}

/// A VAT breakdown (BG-23).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tax {
    pub category: String,
    pub rate: Option<String>,
    pub base: String,
    pub amount: String,
    pub reason: Option<String>,
}

/// An allowance (BG-20) or a charge (BG-21) on the document level.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Adjustment {
    pub charge: bool,
    pub amount: String,
    pub category: Option<String>,
    pub rate: Option<String>,
    pub reason: Option<String>,
}

/// A cash discount (Skonto) as the invoice states it in a structured form.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Discount {
    pub days: u32,
    pub percent: String,
    pub base: Option<String>,
}

/// A credit transfer account (BG-17).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    pub iban: String,
    pub holder: Option<String>,
    pub bic: Option<String>,
}

/// A position (BG-25).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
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

/// An invoice as read (EN 16931).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Invoice {
    pub number: String,
    pub issue_date: String,
    pub type_code: String,
    pub currency: String,
    pub buyer_reference: Option<String>,
    pub order_number: Option<String>,
    pub delivery_date: Option<String>,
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
    pub taxes: Option<Vec<Tax>>,
    pub adjustments: Option<Vec<Adjustment>>,
    pub due_date: Option<String>,
    pub payment_terms: Option<String>,
    pub discounts: Option<Vec<Discount>>,
    pub payment_means: Option<String>,
    pub payment_reference: Option<String>,
    pub payee_name: Option<String>,
    pub accounts: Option<Vec<Account>>,
    pub line_count: usize,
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

/// An invoice of the reading child's answer within bounds: texts of at
/// most `max_text` characters, lists of at most [`MAX_LINES`] members, no
/// deeper nesting than the type has.
pub fn bounded(v: &Value, max_text: usize) -> bool {
    fn walk(v: &Value, depth: u8, max_text: usize) -> bool {
        match v {
            Value::String(s) => s.chars().count() <= max_text,
            Value::Array(a) => depth == 1 && a.len() <= MAX_LINES && a.iter().all(|x| walk(x, 2, max_text)),
            Value::Object(o) => (depth == 0 || depth == 2) && o.len() <= 64 && o.values().all(|x| walk(x, depth + 1, max_text)),
            _ => true,
        }
    }
    v.is_object() && walk(v, 0, max_text)
}
