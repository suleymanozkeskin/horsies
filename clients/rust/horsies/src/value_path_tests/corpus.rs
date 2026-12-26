//! Values as a real app has them, for the measures of the path of a value: orders with their customer, addresses, line
//! items, prices and a payment of several kinds; documents whose sections hold sections; and events of mixed kinds.
//!
//! The values are random, from a fixed seed, so each run has the same ones.

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::random_value_tests::Dice;

/// A decimal number with two digits after its point, stored as its text (`"1249.90"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Money {
    cents: i64,
}

impl std::fmt::Display for Money {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{:02}", self.cents / 100, self.cents % 100)
    }
}

impl Serialize for Money {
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

impl<'de> Deserialize<'de> for Money {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_str(FromText(|text| {
            let (whole, hundredths) = text.split_once('.')?;
            let cents = whole.parse::<i64>().ok()?.checked_mul(100)?;
            Some(Money {
                cents: cents + hundredths.parse::<i64>().ok()?,
            })
        }))
    }
}

/// Bytes, stored as their base64 text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Attachment(Vec<u8>);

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
#[serde(rename_all = "snake_case")]
enum Currency {
    Eur,
    Usd,
    Try,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum OrderState {
    Placed,
    Paid,
    PartlyShipped,
    Delivered,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct GeoPoint {
    latitude: f64,
    longitude: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Address {
    street: String,
    city: String,
    postal_code: String,
    country: String,
    state: Option<String>,
    location: Option<GeoPoint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Customer {
    customer_id: u64,
    name: String,
    email: String,
    phone: Option<String>,
    member_since: DateTime<Utc>,
    billing: Address,
    shipping: Option<Address>,
    marketing_allowed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Variant {
    sku: String,
    options: BTreeMap<String, String>,
    weight_kg: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Product {
    product_id: Uuid,
    title: String,
    variant: Variant,
    tags: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct TaxLine {
    name: String,
    rate: f64,
    amount: Money,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct LineItem {
    line_id: i64,
    product: Product,
    quantity: u32,
    unit_price: Money,
    discount: Option<Money>,
    taxes: Vec<TaxLine>,
    /// The time from the order to the shipment of the line, in microseconds.
    ship_within_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Payment {
    Card {
        brand: String,
        last_four: String,
        authorized_at: DateTime<Utc>,
        risk_score: f64,
    },
    BankTransfer {
        iban: String,
        reference: String,
        received_at: Option<DateTime<Utc>>,
    },
    GiftCard {
        code: String,
        remaining: Money,
    },
}

/// An order of a shop: six levels deep.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Order {
    order_id: Uuid,
    number: u64,
    state: OrderState,
    currency: Currency,
    placed_at: DateTime<Utc>,
    customer: Customer,
    lines: Vec<LineItem>,
    payments: Vec<Payment>,
    total: Money,
    note: Option<String>,
    metadata: BTreeMap<String, String>,
    label: Option<Attachment>,
}

/// A part of a document. It holds the parts below it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Section {
    title: String,
    paragraphs: Vec<String>,
    reviewed_at: Option<DateTime<Utc>>,
    sections: Vec<Section>,
}

/// One event of a stream with several kinds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum Event {
    PageViewed {
        event_id: Uuid,
        at: DateTime<Utc>,
        path: String,
        referrer: Option<String>,
        load_seconds: f64,
    },
    StockChanged {
        event_id: Uuid,
        at: DateTime<Utc>,
        sku: String,
        change: i64,
        warehouse_id: u64,
    },
    CartUpdated {
        event_id: Uuid,
        at: DateTime<Utc>,
        customer_id: u64,
        quantities: BTreeMap<String, u32>,
        total: Money,
    },
}

const CITIES: [&str; 5] = ["Berlin", "İstanbul", "München", "São Paulo", "東京"];
const NAMES: [&str; 5] = [
    "Ada Lovelace",
    "Jürgen Groß",
    "Çağla Öz",
    "山田 太郎",
    "Zoë O'Neil",
];
const WORDS: [&str; 10] = [
    "cotton",
    "blue",
    "grüne",
    "large",
    "\"classic\"",
    "wool",
    "été",
    "travel",
    "bag",
    "🐎",
];
const TEXTS: [&str; 4] = [
    "Please leave the parcel with a neighbour if nobody is at home, and ring the bell two times.",
    "The first line of the note.\nThe second line has a tab\tand a \"quoted\" word.",
    "Die Lieferung erfolgt an die angegebene Adresse; bitte prüfen Sie die Maße vor dem Einbau.",
    "Each section names what was measured, under which conditions, and what follows from the numbers in the table.",
];

fn text_of(value: &str) -> String {
    value.to_owned()
}

fn instant(dice: &mut Dice) -> DateTime<Utc> {
    let seconds = i64::try_from(dice.below(60_000_000)).expect("fits");
    let micros = i64::try_from(dice.below(1_000_000)).expect("fits");
    DateTime::from_timestamp_micros((1_700_000_000 + seconds) * 1_000_000 + micros)
        .expect("an instant in range")
}

fn uuid(dice: &mut Dice) -> Uuid {
    let mut word = || u128::try_from(dice.below(1 << 31)).expect("fits");
    let bits = (word() << 96) | (word() << 64) | (word() << 32) | word();
    Uuid::from_u128(bits)
}

/// An id above 2^53: a client that reads numbers as floats would change it.
fn big_id(dice: &mut Dice) -> u64 {
    (1 << 60) + u64::try_from(dice.below(1 << 31)).expect("fits")
}

fn money(dice: &mut Dice) -> Money {
    Money {
        cents: i64::try_from(dice.below(500_000)).expect("fits"),
    }
}

/// A number with at most six digits after its point, from 0 to below `limit`.
fn fraction(dice: &mut Dice, limit: u32) -> f64 {
    let millionths = u32::try_from(dice.below(1_000_000)).expect("fits");
    f64::from(limit) * f64::from(millionths) / 1_000_000.0
}

fn maybe<T>(dice: &mut Dice, make: impl FnOnce(&mut Dice) -> T) -> Option<T> {
    match dice.below(2) {
        0 => None,
        _ => Some(make(dice)),
    }
}

fn several<T>(dice: &mut Dice, most: usize, make: impl Fn(&mut Dice) -> T) -> Vec<T> {
    (0..=dice.below(most)).map(|_| make(dice)).collect()
}

fn words(dice: &mut Dice, most: usize) -> String {
    several(dice, most, |dice| dice.one_of(&WORDS)).join(" ")
}

fn address(dice: &mut Dice) -> Address {
    Address {
        street: format!("{} {}", words(dice, 2), dice.below(200)),
        city: text_of(dice.one_of(&CITIES)),
        postal_code: format!("{:05}", dice.below(100_000)),
        country: text_of(dice.one_of(&["DE", "TR", "BR", "JP"])),
        state: maybe(dice, |_| text_of("Bayern")),
        location: maybe(dice, |dice| GeoPoint {
            latitude: fraction(dice, 90),
            longitude: fraction(dice, 180),
        }),
    }
}

fn customer(dice: &mut Dice) -> Customer {
    Customer {
        customer_id: big_id(dice),
        name: text_of(dice.one_of(&NAMES)),
        email: format!("customer.{}@example.com", dice.below(1_000_000)),
        phone: maybe(dice, |dice| format!("+49 30 {:07}", dice.below(10_000_000))),
        member_since: instant(dice),
        billing: address(dice),
        shipping: maybe(dice, address),
        marketing_allowed: dice.below(2) == 1,
    }
}

fn line_item(dice: &mut Dice) -> LineItem {
    LineItem {
        line_id: i64::try_from(big_id(dice)).expect("fits"),
        product: Product {
            product_id: uuid(dice),
            title: words(dice, 5),
            variant: Variant {
                sku: format!("SKU-{:08}", dice.below(100_000_000)),
                options: BTreeMap::from([
                    (text_of("color"), text_of(dice.one_of(&WORDS))),
                    (
                        text_of("size"),
                        text_of(dice.one_of(&["S", "M", "L", "XL"])),
                    ),
                ]),
                weight_kg: fraction(dice, 20),
            },
            tags: several(dice, 4, |dice| text_of(dice.one_of(&WORDS))),
        },
        quantity: u32::try_from(1 + dice.below(9)).expect("fits"),
        unit_price: money(dice),
        discount: maybe(dice, money),
        taxes: several(dice, 2, |dice| TaxLine {
            name: text_of(dice.one_of(&["VAT", "KDV", "city tax"])),
            rate: dice.one_of(&[0.07, 0.19, 0.2]),
            amount: money(dice),
        }),
        ship_within_micros: i64::try_from(dice.below(1 << 31)).expect("fits") * 1_000,
    }
}

fn payment(dice: &mut Dice) -> Payment {
    match dice.below(3) {
        0 => Payment::Card {
            brand: text_of("visa"),
            last_four: format!("{:04}", dice.below(10_000)),
            authorized_at: instant(dice),
            risk_score: fraction(dice, 1),
        },
        1 => Payment::BankTransfer {
            iban: format!("DE{:020}", dice.below(1 << 31)),
            reference: words(dice, 3),
            received_at: maybe(dice, instant),
        },
        _ => Payment::GiftCard {
            code: format!("GIFT-{:06}", dice.below(1_000_000)),
            remaining: money(dice),
        },
    }
}

/// An order with at most `most_lines` lines.
fn order(dice: &mut Dice, most_lines: usize) -> Order {
    Order {
        order_id: uuid(dice),
        number: big_id(dice),
        state: dice.one_of(&[
            OrderState::Placed,
            OrderState::Paid,
            OrderState::PartlyShipped,
            OrderState::Delivered,
        ]),
        currency: dice.one_of(&[Currency::Eur, Currency::Usd, Currency::Try]),
        placed_at: instant(dice),
        customer: customer(dice),
        lines: several(dice, most_lines, line_item),
        payments: several(dice, 2, payment),
        total: money(dice),
        note: maybe(dice, |dice| text_of(dice.one_of(&TEXTS))),
        metadata: BTreeMap::from([
            (text_of("campaign"), words(dice, 2)),
            (text_of("source"), text_of("web")),
            (text_of("trace"), format!("{:016x}", big_id(dice))),
        ]),
        label: maybe(dice, |dice| {
            Attachment(several(dice, 256, |dice| {
                u8::try_from(dice.below(256)).expect("a byte")
            }))
        }),
    }
}

/// A section with sections below it, down to `levels` levels.
fn section(dice: &mut Dice, levels: usize) -> Section {
    Section {
        title: words(dice, 6),
        paragraphs: several(dice, 4, |dice| text_of(dice.one_of(&TEXTS))),
        reviewed_at: maybe(dice, instant),
        sections: match levels {
            0 => Vec::new(),
            _ => several(dice, 3, |dice| section(dice, levels - 1)),
        },
    }
}

fn event(dice: &mut Dice) -> Event {
    let (event_id, at) = (uuid(dice), instant(dice));
    match dice.below(3) {
        0 => Event::PageViewed {
            event_id,
            at,
            path: format!("/products/{}", dice.below(100_000)),
            referrer: maybe(dice, |_| text_of("https://example.com/search?q=wool+bag")),
            load_seconds: fraction(dice, 3),
        },
        1 => Event::StockChanged {
            event_id,
            at,
            sku: format!("SKU-{:08}", dice.below(100_000_000)),
            change: i64::try_from(dice.below(200)).expect("fits") - 100,
            warehouse_id: big_id(dice),
        },
        _ => Event::CartUpdated {
            event_id,
            at,
            customer_id: big_id(dice),
            quantities: several(dice, 6, |dice| {
                (
                    format!("SKU-{:08}", dice.below(100_000_000)),
                    u32::try_from(1 + dice.below(9)).expect("fits"),
                )
            })
            .into_iter()
            .collect(),
            total: money(dice),
        },
    }
}

/// Items from `make` until their stored texts have at least `bytes` bytes.
fn items_of_size<T: Serialize>(bytes: usize, mut make: impl FnMut() -> T) -> Vec<T> {
    let mut items = Vec::new();
    let mut written = 0;
    while written < bytes {
        let item = make();
        written += serde_json::to_vec(&item).expect("the item encodes").len() + 1;
        items.push(item);
    }
    items
}

/// Orders of at least `bytes` stored bytes: one small order for about 1 KB, else orders of up to six lines.
pub(super) fn orders(bytes: usize) -> Vec<Order> {
    let most_lines = match bytes <= 1_024 {
        true => 1,
        false => 6,
    };
    let mut dice = Dice(20_261_226);
    items_of_size(bytes, || order(&mut dice, most_lines))
}

/// Documents of at least `bytes` stored bytes, with sections in up to five levels.
pub(super) fn documents(bytes: usize) -> Vec<Section> {
    let mut dice = Dice(20_261_227);
    let levels = match bytes <= 1_024 {
        true => 1,
        false => 4,
    };
    items_of_size(bytes, || section(&mut dice, levels))
}

/// Events of at least `bytes` stored bytes.
pub(super) fn events(bytes: usize) -> Vec<Event> {
    let mut dice = Dice(20_261_228);
    items_of_size(bytes, || event(&mut dice))
}
