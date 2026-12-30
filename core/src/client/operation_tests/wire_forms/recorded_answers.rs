//! The core reads each recorded answer (`tests/fixtures/wire_answers/outcomes.jsonl`) and writes the same answer again.
//!
//! So each answer that the clients are tested with is one that the core can write, and the reader of an answer takes
//! nothing else: an unknown member, tag or code is refused.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use super::answer_fixtures::fixture_path;
use super::request_round_trip::resolved;
use crate::client::app_code;
use crate::client::operation_list::OPERATION_SCHEMAS;
use perennial_core_model::core::id_texts::decode_base64url_nopad;
use perennial_core_model::wire::shape::{WireField, WireType};
use perennial_core_operations::operations::wire::families::{
    caller, commands, feed_ops, outbox, reads, repeat, sends,
};
use perennial_core_operations::operations::wire::schema::Rewrite;

/// One line of the record: an answer of `operation` with its value bytes.
struct RecordedAnswer {
    operation: String,
    answer: Value,
    values: Vec<u8>,
}

/// The bytes of `text` in the standard alphabet with its padding, as the writer of the record encodes them.
fn bytes_of_base64(text: &str) -> Vec<u8> {
    let url_text = text
        .trim_end_matches('=')
        .replace('+', "-")
        .replace('/', "_");
    decode_base64url_nopad(&url_text).expect("base64 text")
}

fn recorded_answers() -> Vec<RecordedAnswer> {
    let path = fixture_path("outcomes.jsonl");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    text.lines()
        .map(|line| {
            let mut line: Value = serde_json::from_str(line).expect("a line is JSON");
            let values = line["values"].as_str().expect("the value bytes");
            RecordedAnswer {
                operation: line["operation"].as_str().expect("a name").to_owned(),
                values: bytes_of_base64(values),
                answer: line["answer"].take(),
            }
        })
        .collect()
}

/// The rewrite of the answer of each operation that a client calls, by wire name.
fn rewrites() -> BTreeMap<&'static str, Rewrite> {
    [
        sends::ANSWER_REWRITES,
        caller::ANSWER_REWRITES,
        reads::ANSWER_REWRITES,
        commands::ANSWER_REWRITES,
        feed_ops::ANSWER_REWRITES,
        app_code::ANSWER_REWRITES,
        outbox::ANSWER_REWRITES,
        repeat::ANSWER_REWRITES,
    ]
    .into_iter()
    .flatten()
    .copied()
    .collect()
}

/// `json` without the members that hold no value: the writer of an answer writes such a member as `null`.
fn without_nulls(json: Value) -> Value {
    match json {
        Value::Object(members) => Value::Object(
            members
                .into_iter()
                .filter(|(_, value)| !value.is_null())
                .map(|(name, value)| (name, without_nulls(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(without_nulls).collect()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => json,
    }
}

/// Fails with the first failures of `failed`, and how many there are.
fn assert_none(failed: &BTreeSet<String>) {
    let first: Vec<&str> = failed.iter().take(40).map(String::as_str).collect();
    assert!(
        first.is_empty(),
        "{} failed:\n{}",
        failed.len(),
        first.join("\n")
    );
}

#[test]
fn each_recorded_answer_reads_and_writes_the_same_again() {
    let rewrites = rewrites();
    let mut failed = BTreeSet::new();
    for recorded in recorded_answers() {
        let operation = recorded.operation.as_str();
        match rewrites[operation](&recorded.answer, &recorded.values) {
            Err(failure) => {
                let _new = failed.insert(format!("{operation}: {failure:?}"));
            }
            Ok((written, values)) => {
                let expected = without_nulls(resolved(&recorded.answer, &recorded.values));
                let found = without_nulls(resolved(&written, &values));
                if found != expected {
                    let _new = failed.insert(format!("{operation}: {expected}\n  is {found}"));
                }
            }
        }
    }
    assert_none(&failed);
}

/// Each copy of `answer`, a value of the shape `ty`, with one thing that the shape does not have: a member of a record,
/// a tag, or a text of a closed choice.
fn with_something_unknown(ty: &WireType, answer: &Value) -> Vec<Value> {
    match *ty {
        WireType::Bool
        | WireType::Text { .. }
        | WireType::Integer { .. }
        | WireType::DecimalText { .. }
        | WireType::Uuid
        | WireType::EpochMicros
        | WireType::Micros { .. }
        | WireType::Slot { .. }
        | WireType::Document { .. } => Vec::new(),
        WireType::Choice(_) => vec![json!("NO_SUCH_CODE")],
        WireType::Optional(inner) => match answer {
            Value::Null => Vec::new(),
            Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Array(_)
            | Value::Object(_) => with_something_unknown(inner, answer),
        },
        WireType::List { item, .. } => answer
            .as_array()
            .expect("a list")
            .iter()
            .enumerate()
            .flat_map(|(index, one)| {
                with_something_unknown(item, one)
                    .into_iter()
                    .map(move |changed| (index, changed))
            })
            .map(|(index, changed)| {
                let mut copy = answer.clone();
                copy[index] = changed;
                copy
            })
            .collect(),
        WireType::Map { value, .. } => answer
            .as_object()
            .expect("a map")
            .iter()
            .flat_map(|(key, one)| {
                with_something_unknown(value, one)
                    .into_iter()
                    .map(move |changed| with_member(answer, key, changed))
            })
            .collect(),
        WireType::Record(fields) => with_an_unknown_member(fields, answer),
        WireType::Tagged { tag, variants } => {
            let variant = variants
                .iter()
                .find(|variant| Some(variant.tag) == answer[tag].as_str())
                .expect("a recorded tag is in the shape");
            let mut changed = with_an_unknown_member(variant.fields, answer);
            changed.push(with_member(answer, tag, json!("no_such_tag")));
            changed
        }
    }
}

fn with_an_unknown_member(fields: &[WireField], answer: &Value) -> Vec<Value> {
    let mut changed = vec![with_member(answer, "no_such_member", json!(true))];
    for field in fields {
        let member = &answer[field.name];
        if !member.is_null() {
            changed.extend(
                with_something_unknown(&field.ty, member)
                    .into_iter()
                    .map(|one| with_member(answer, field.name, one)),
            );
        }
    }
    changed
}

fn with_member(answer: &Value, name: &str, value: Value) -> Value {
    let mut copy = answer.clone();
    copy[name] = value;
    copy
}

#[test]
fn an_answer_with_an_unknown_member_tag_or_code_is_refused() {
    let rewrites = rewrites();
    let shapes: BTreeMap<&str, &WireType> = OPERATION_SCHEMAS
        .iter()
        .map(|schema| (schema.name, &schema.answer))
        .collect();
    let mut taken = BTreeSet::new();
    for recorded in recorded_answers() {
        let operation = recorded.operation.as_str();
        for changed in with_something_unknown(shapes[operation], &recorded.answer) {
            if rewrites[operation](&changed, &recorded.values).is_ok() {
                let _new = taken.insert(format!("{operation} takes {changed}"));
            }
        }
    }
    assert_none(&taken);
}
