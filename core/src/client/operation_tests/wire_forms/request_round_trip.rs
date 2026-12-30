//! The writer of each request is the inverse of its reader, for every
//! operation of [`OPERATION_SCHEMAS`].
//!
//! A sample request is made from the shape of the request of an operation:
//! each member gets a valid value, and each choice (an optional member, a
//! variant of a tagged union) takes each of its branches over the samples of
//! one operation. The sample is read and written again; the members and the
//! bytes of the value slots must come back as they went in.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::client::app_code;
use crate::client::operation_list::OPERATION_SCHEMAS;
use perennial_core_model::core::id_texts::ChangeToken;
use perennial_core_model::core::id_texts::{
    ChangeTokenText, FeedPositionText, PageCursorText, WorkerIdText,
};
use perennial_core_model::wire::shape::{Presence, WireField, WireShape, WireType};
use perennial_core_operations::operations::wire::families::{
    attempts, caller, commands, feed_ops, outbox, reads, repeat, sends,
};
use perennial_core_operations::operations::wire::match_key::MatchKeyWire;
use perennial_core_operations::operations::wire::schema::{OperationSchema, Rewrite};
use perennial_core_store::broker::ops::limits::LimitRunsCursor;
use perennial_core_store::broker::ops::list_runs::RunListCursor;
use perennial_core_store::broker::repeat::{OptionsOfLostSend, OutcomeUnknownTaskSend};
use perennial_core_store::broker::schedules::{FireCursorEntry, ScheduleFiresCursor};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};

/// How many choice counters one operation runs: each counter picks one branch
/// at each choice, so the counters together cover every branch of the
/// request.
const CHOICE_COUNTERS: usize = 600;

/// A hyphenated UUID of version 7, which every client-minted id must be.
const SAMPLE_UUID: &str = "01900000-0000-7000-8000-000000000001";

/// An instant: 2023-11-14 in microseconds since the epoch.
const SAMPLE_INSTANT_MICROS: i64 = 1_700_000_000_000_000;

/// The branches that the counter has not used yet: each choice takes one
/// digit of it.
struct Choices {
    counter: usize,
}

impl Choices {
    fn pick(&mut self, branches: usize) -> usize {
        let taken = self.counter % branches;
        self.counter /= branches;
        taken
    }
}

/// The value bytes that the slots of a sample name.
#[derive(Default)]
struct Area {
    bytes: Vec<u8>,
}

impl Area {
    fn slot(&mut self, content: &[u8]) -> Value {
        let offset = self.bytes.len();
        self.bytes.extend_from_slice(content);
        json!({"offset": offset, "length": content.len()})
    }
}

/// Where in the request of an operation a sample is made.
#[derive(Clone, Copy)]
struct Place<'a> {
    /// The wire name of the operation.
    op: &'a str,
    /// The name of the member of its record.
    member: &'a str,
}

/// A valid sample of `ty` at `place`. The key of a match key follows its
/// declaration, which the shape alone does not say.
fn sample(ty: &WireType, place: Place<'_>, choices: &mut Choices, area: &mut Area) -> Value {
    let name = place.member;
    if *ty == MatchKeyWire::SHAPE {
        return match choices.pick(2) {
            0 => json!({"declared": "NOT_TAKEN", "key": null}),
            _ => json!({"declared": "REQUIRED", "key": "sample"}),
        };
    }
    match *ty {
        WireType::Bool => Value::Bool(choices.pick(2) == 1),
        WireType::Text { max_bytes } => special_text(place).unwrap_or_else(|| {
            let text = "sample";
            Value::String(text[..text.len().min(max_bytes)].to_owned())
        }),
        WireType::Integer { min, max } => json!(small_inside(min, max)),
        WireType::DecimalText { min, max } => Value::String(small_inside(min, max).to_string()),
        WireType::Uuid => Value::String(SAMPLE_UUID.to_owned()),
        WireType::EpochMicros => json!(SAMPLE_INSTANT_MICROS),
        WireType::Micros { min, max } => json!(micros_of(place).clamp(min, max)),
        WireType::Slot { kind, max_bytes } => {
            let content = special_slot(place).unwrap_or_else(|| match kind {
                perennial_core_model::wire::shape::ValueSlot::UserJson => b"1".to_vec(),
                perennial_core_model::wire::shape::ValueSlot::RawBytes => b"x".to_vec(),
            });
            assert!(
                content.len() <= max_bytes,
                "the sample of {name} fits its slot"
            );
            area.slot(&content)
        }
        WireType::List { item, .. } => Value::Array(vec![sample(item, place, choices, area)]),
        WireType::Map { value, .. } => {
            let mut map = Map::new();
            map.insert("key".to_owned(), sample(value, place, choices, area));
            Value::Object(map)
        }
        WireType::Optional(inner) => match choices.pick(2) {
            0 => Value::Null,
            _ => sample(inner, place, choices, area),
        },
        WireType::Record(fields) => record(fields, place, Map::new(), choices, area),
        WireType::Choice(texts) => Value::String(texts[choices.pick(texts.len())].to_owned()),
        WireType::Tagged { tag, variants } => {
            let variant = &variants[choices.pick(variants.len())];
            let mut head = Map::new();
            head.insert(tag.to_owned(), Value::String(variant.tag.to_owned()));
            record(variant.fields, place, head, choices, area)
        }
        WireType::Document { name: document, .. } => special_document(document),
    }
}

/// The record of `fields` after the members of `head`. An optional member
/// that its choice leaves out is not written.
fn record(
    fields: &[WireField],
    place: Place<'_>,
    mut members: Map<String, Value>,
    choices: &mut Choices,
    area: &mut Area,
) -> Value {
    for field in fields {
        let at = Place {
            member: field.name,
            ..place
        };
        let value = sample(&field.ty, at, choices, area);
        let absent = field.presence == Presence::Optional && value.is_null();
        if !absent {
            members.insert(field.name.to_owned(), value);
        }
    }
    Value::Object(members)
}

/// The microseconds of a length of time at `place`: one second, and the least
/// that a feed reader may lag.
fn micros_of(place: Place<'_>) -> i64 {
    match place.member {
        "max_lag" => 60_000_000,
        _ => 1_000_000,
    }
}

/// A small number inside `min..=max`: 1 when it fits, else the bound that
/// is nearest to 1.
fn small_inside(min: i64, max: i64) -> i64 {
    1_i64.clamp(min, max)
}

/// The text of a member whose text has a form of its own, or none.
fn special_text(place: Place<'_>) -> Option<Value> {
    let text = match (place.op, place.member) {
        (_, "timezone") => "UTC".to_owned(),
        ("drain_worker", "worker") => WorkerIdText(1).to_text().ok()?,
        ("read_feed", "after") | (_, "position") => {
            FeedPositionText::end_of_group(1).to_text().ok()?
        }
        (op, "after") if op.ends_with("_after") => {
            let token = ChangeToken::of_state_change_seq(Uuid::from_u128(1), 1);
            ChangeTokenText(token.to_bytes().to_vec()).to_text().ok()?
        }
        (op, "after") => page_cursor_for(op)?,
        _ => return None,
    };
    Some(Value::String(text))
}

/// A page cursor that the list of the operation `op` reads.
fn page_cursor_for(op: &str) -> Option<String> {
    match op {
        "list_limit_runs" => LimitRunsCursor::sample().to_text().ok(),
        "list_schedule_fires" => ScheduleFiresCursor {
            fire_time: chrono::DateTime::from_timestamp_micros(SAMPLE_INSTANT_MICROS)?,
            entry: FireCursorEntry::Refused,
        }
        .to_text()
        .ok(),
        "list_runs" => RunListCursor::RunId {
            run_id: Uuid::from_u128(1),
            class: 1,
        }
        .to_text()
        .ok(),
        _ => PageCursorText(vec![1]).to_text().ok(),
    }
}

/// The bytes of a slot whose bytes have a form of their own, or none.
fn special_slot(place: Place<'_>) -> Option<Vec<u8>> {
    match (place.op, place.member) {
        ("repeat", "lost") => {
            let item = TaskSendItem::new("plain_task", 3, b"{}".to_vec());
            let send = prepare_task_send(&item, &PrepareSendConfig::default()).ok()?;
            let options = OptionsOfLostSend::AsTheCallReadThem;
            let text = OutcomeUnknownTaskSend { send, options }.to_text().ok()?;
            Some(text.into_bytes())
        }
        _ => None,
    }
}

/// The document of a type that another type of the core defines.
fn special_document(name: &str) -> Value {
    match name {
        "SchedulePattern" => json!({"kind": "interval", "every": "PT1H"}),
        other => panic!("no sample document for {other}"),
    }
}

/// Every rewrite of every family, by wire name.
fn all_rewrites() -> Vec<(&'static str, Rewrite)> {
    [
        sends::REWRITES,
        caller::REWRITES,
        reads::REWRITES,
        commands::REWRITES,
        feed_ops::REWRITES,
        app_code::REWRITES,
        outbox::REWRITES,
        attempts::REWRITES,
        repeat::REWRITES,
    ]
    .into_iter()
    .flat_map(|family| family.iter().copied())
    .collect()
}

/// The JSON of a sample with each slot replaced by its bytes, so that two
/// samples compare by content and not by the offset of their slots.
pub(super) fn resolved(json: &Value, area: &[u8]) -> Value {
    match json {
        Value::Object(members) if is_slot(members) => {
            let offset = members["offset"].as_u64().expect("an offset") as usize;
            let length = members["length"].as_u64().expect("a length") as usize;
            json!({"bytes": area[offset..offset + length].to_vec()})
        }
        Value::Object(members) => Value::Object(
            members
                .iter()
                .map(|(name, value)| (name.clone(), resolved(value, area)))
                .collect(),
        ),
        Value::Array(items) => {
            Value::Array(items.iter().map(|item| resolved(item, area)).collect())
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => json.clone(),
    }
}

fn is_slot(members: &Map<String, Value>) -> bool {
    members.len() == 2
        && members.get("offset").is_some_and(Value::is_u64)
        && members.get("length").is_some_and(Value::is_u64)
}

/// The first sample of an operation that its reader or its writer does not
/// carry back, as a sentence; the count of the samples that it ran.
type Checked = Result<usize, String>;

fn round_trip(schema: &OperationSchema, rewrite: Rewrite) -> Checked {
    let mut seen = BTreeSet::new();
    for counter in 0..CHOICE_COUNTERS {
        let mut area = Area::default();
        let mut choices = Choices { counter };
        let place = Place {
            op: schema.name,
            member: "",
        };
        let args = sample(&schema.request, place, &mut choices, &mut area);
        let key = resolved(&args, &area.bytes).to_string();
        if !seen.insert(key) {
            continue;
        }
        let (written, bytes) = match rewrite(&args, &area.bytes) {
            Ok(rewritten) => rewritten,
            Err(failure) => {
                return Err(format!(
                    "{} does not read its sample {args}: {failure:?}",
                    schema.name
                ))
            }
        };
        if resolved(&written, &bytes) != resolved(&args, &area.bytes) {
            return Err(format!(
                "{} writes {written}, and the sample was {args}",
                schema.name
            ));
        }
    }
    Ok(seen.len())
}

#[test]
fn every_operation_of_the_list_has_a_rewrite_and_each_rewrite_has_an_operation() {
    let rewrites: BTreeSet<&str> = all_rewrites().iter().map(|(name, _)| *name).collect();
    let schemas: BTreeSet<&str> = OPERATION_SCHEMAS.iter().map(|schema| schema.name).collect();
    assert_eq!(rewrites, schemas);
    assert_eq!(all_rewrites().len(), OPERATION_SCHEMAS.len());
}

#[test]
fn the_writer_of_the_request_of_every_operation_is_the_inverse_of_its_reader() {
    let rewrites = all_rewrites();
    let failures: Vec<String> = OPERATION_SCHEMAS
        .iter()
        .filter_map(|schema| {
            let (_, rewrite) = rewrites
                .iter()
                .find(|(name, _)| *name == schema.name)
                .unwrap_or_else(|| panic!("{} has a rewrite", schema.name));
            round_trip(schema, *rewrite).err()
        })
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
