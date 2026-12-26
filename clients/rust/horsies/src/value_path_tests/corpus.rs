//! The types of the shared corpus of the value measures (`crossclient/bench_corpus`): orders of a shop, a document whose
//! sections hold sections, and events of mixed kinds. Each client reads the same files into its own types.

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

/// A decimal number, stored as its text (`"1249.90"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Decimal {
    digits: i64,
    /// The digits after the point.
    scale: usize,
}

impl std::fmt::Display for Decimal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let unit = 10_i64.pow(u32::try_from(self.scale).map_err(|_| std::fmt::Error)?);
        let (whole, part) = (self.digits / unit, self.digits % unit);
        write!(formatter, "{whole}.{part:0scale$}", scale = self.scale)
    }
}

impl Serialize for Decimal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

/// Reads a value from a JSON text without a copy of the text.
struct FromText<T>(fn(&str) -> Option<T>);

impl<T> serde::de::Visitor<'_> for FromText<T> {
    type Value = T;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("the text of the value")
    }

    fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<T, E> {
        (self.0)(text).ok_or_else(|| E::custom("not the text of the value"))
    }
}

impl<'de> Deserialize<'de> for Decimal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_str(FromText(|text| {
            let (whole, part) = text.split_once('.')?;
            let scale = part.len();
            let unit = 10_i64.checked_pow(u32::try_from(scale).ok()?)?;
            let digits =
                whole.parse::<i64>().ok()?.checked_mul(unit)? + part.parse::<i64>().ok()?;
            Some(Decimal { digits, scale })
        }))
    }
}

/// Bytes, stored as their base64 text.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Attachment(Vec<u8>);

impl Serialize for Attachment {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&base64::display::Base64Display::new(&self.0, &STANDARD))
    }
}

impl<'de> Deserialize<'de> for Attachment {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_str(FromText(|text| STANDARD.decode(text).ok().map(Attachment)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Region {
    EuCentral,
    UsEast,
    ApNortheast,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum OrderStatus {
    Pending,
    Confirmed,
    Shipped,
    Delivered,
    Cancelled,
}

/// Stored as its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
enum Priority {
    Low = 1,
    Medium = 2,
    High = 3,
}

impl From<Priority> for u8 {
    fn from(priority: Priority) -> Self {
        priority as u8
    }
}

impl TryFrom<u8> for Priority {
    type Error = String;

    fn try_from(number: u8) -> Result<Self, String> {
        match number {
            1 => Ok(Self::Low),
            2 => Ok(Self::Medium),
            3 => Ok(Self::High),
            other => Err(format!("no priority has the number {other}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum CustomerTier {
    Standard,
    Plus,
    Enterprise,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Address {
    line1: String,
    line2: Option<String>,
    city: String,
    postal_code: String,
    country: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Customer {
    customer_id: i64,
    email: String,
    display_name: String,
    tier: CustomerTier,
    billing_address: Address,
    shipping_address: Option<Address>,
    tags: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ProductVariant {
    color: String,
    size: Option<String>,
    weight_grams: u32,
    attributes: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Product {
    product_id: String,
    title: String,
    variant: ProductVariant,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TaxLine {
    jurisdiction: String,
    rate: Decimal,
    amount: Decimal,
    inclusive: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct LineItem {
    sku: String,
    quantity: u32,
    unit_price: Decimal,
    discount_rate: f64,
    product: Product,
    tax_lines: Vec<TaxLine>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Payment {
    Card {
        brand: String,
        last4: String,
        auth_code: String,
    },
    BankTransfer {
        iban_suffix: String,
        reference: String,
        settled: bool,
    },
    Wallet {
        provider: String,
        account_hint: String,
    },
}

/// Six levels deep.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Order {
    /// Also above 2^53, where a number that is read as a float loses digits.
    order_id: i64,
    external_ref: Uuid,
    status: OrderStatus,
    priority: Priority,
    created_at: DateTime<Utc>,
    updated_at: Option<DateTime<Utc>>,
    delivery_date: Option<NaiveDate>,
    /// Microseconds.
    sla_window: i64,
    customer: Customer,
    line_items: Vec<LineItem>,
    payment: Payment,
    attachment: Option<Attachment>,
    metadata: BTreeMap<String, String>,
    notes: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct OrderBatch {
    batch_id: Uuid,
    generated_at: DateTime<Utc>,
    region: Region,
    orders: Vec<Order>,
}

/// A part of a document. It holds the parts below it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Section {
    id: Uuid,
    heading: String,
    body: String,
    updated_at: Option<DateTime<Utc>>,
    labels: Vec<String>,
    meta: BTreeMap<String, String>,
    children: Vec<Section>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Document {
    doc_id: Uuid,
    title: String,
    created_at: DateTime<Utc>,
    root: Section,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum DomainEvent {
    OrderPlaced {
        event_id: Uuid,
        at: DateTime<Utc>,
        order_id: i64,
        total: Decimal,
        currency: String,
    },
    PaymentSettled {
        event_id: Uuid,
        at: DateTime<Utc>,
        payment_ref: String,
        amount: Decimal,
        fee: Decimal,
        provider: String,
    },
    ShipmentUpdated {
        event_id: Uuid,
        at: DateTime<Utc>,
        tracking: String,
        carrier: String,
        city: String,
        delivered: bool,
    },
    RefundIssued {
        event_id: Uuid,
        at: DateTime<Utc>,
        order_id: i64,
        refund_amount: Decimal,
        reason: String,
        metadata: BTreeMap<String, String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct EventBatch {
    batch_seq: i64,
    events: Vec<DomainEvent>,
}

/// An order as the generator of the corpus writes it.
const ORDER: &str = r#"{"order_id":9007199254740993,"external_ref":"1926f3b4-8140-4d50-917d-fcea47e48e4e","status":"PENDING","priority":1,"created_at":"2026-12-01T11:55:30+00:00","updated_at":"2026-12-02T18:13:07.356796+00:00","delivery_date":"2026-12-04","sla_window":259200000000,"customer":{"customer_id":9007199254741000,"email":"user0@example.test","display_name":"Aylin Öztürk \"VIP\"","tier":"STANDARD","billing_address":{"line1":"10 Main St","line2":"Suite 0","city":"東京","postal_code":"10000","country":"JP"},"shipping_address":null,"tags":["vip","repeat"]},"line_items":[{"sku":"SKU-000-00","quantity":5,"unit_price":"198.50","discount_rate":0.12,"product":{"product_id":"prod_0_0","title":"Precision Espresso Grinder","variant":{"color":"ivory","size":null,"weight_grams":820,"attributes":{"material":"steel","origin":"DE"}}},"tax_lines":[{"jurisdiction":"DE-VAT","rate":"0.19","amount":"37.71","inclusive":true}]}],"payment":{"kind":"card","brand":"visa","last4":"1000","auth_code":"AUTH-000000"},"attachment":"AAECAwQFBgc=","metadata":{"source":"checkout-web","trace":"tr-00000000"},"notes":"Leave at reception"}"#;

/// A batch of `count` equal orders.
pub(super) fn order_batch(count: usize) -> OrderBatch {
    let order: Order = serde_json::from_str(ORDER).expect("an order of the corpus reads");
    OrderBatch {
        batch_id: Uuid::nil(),
        generated_at: DateTime::UNIX_EPOCH,
        region: Region::EuCentral,
        orders: vec![order; count],
    }
}
