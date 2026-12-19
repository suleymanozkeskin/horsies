//! Every vector of the core's golden fixtures that the Rust client decodes, decoded and compared.
//!
//! The fixtures are in `core/tests/fixtures/` (`stored_forms/`, `stored_forms_v57/`, `event_wire/`). The core's own
//! tests write or check each vector; this module reads the same files and decodes each with the client's decoders:
//!
//! - a stored value text: `decode_value` of the Rust type of the vector's type;
//! - the class of a stored error code: `failure_cause_from_str`, `cancel_cause_from_str`, `deadline_cause_from_str`;
//! - a feed event wire value: the core's `decode_event`, then `feed_event_of_notice`.
//!
//! A vector that the client decodes to another value is a client bug. Each one is named in a `*_WITHOUT_CLIENT_*`
//! list below. A listed vector must fail; when the client is fixed, the entry is stale and the test fails until it is
//! removed.
//!
//! The forms that no client decodes have no test here: `task_options.json`, `trace_carrier.json`,
//! `feed_packed_v57.json` and the bytes of an `HSTE` envelope (the core reads them).

use std::collections::BTreeMap;
use std::path::PathBuf;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use horsies_core::events::{AnyEvent, decode_event};
use horsies_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::error_codec::{
    cancel_cause_from_str, deadline_cause_from_str, decode_value, failure_cause_from_str,
};
use crate::events_map::feed_event_of_notice;

/// The vector types that the client has no Rust type for: the uuid, decimal, bytes and integer-enum notations, and
/// an integer above `u128::MAX`. A vector of one of these types names the type in this list.
const TYPES_WITHOUT_CLIENT_TYPE: [&str; 5] = ["uuid", "decimal", "bytes", "int_enum", "big_int"];

/// The vector names whose text the client decodes to another value, with the reason.
const VECTORS_THAT_DRIFT: [(&str, &str); 2] = [
    (
        "map_insertion_order",
        "a BTreeMap holds its keys sorted; the vector holds insertion order",
    ),
    (
        "map_integer_like_keys",
        "a BTreeMap holds its keys sorted; the vector holds insertion order",
    ),
];

/// The built-in codes that the core writes for an engine failure and that the client has no member for.
const CODES_WITHOUT_CLIENT_MEMBER: [&str; 15] = [
    "DATABASE_ERROR",
    "WORKER_CRASHED",
    "START_REFUSED",
    "RESULT_DESERIALIZATION_ERROR",
    "RUN_OUTPUT_SKIPPED",
    "RUN_ENQUEUE_FAILED",
    "CHILD_GRAPH_DEPTH_LIMIT_REACHED",
    "CHILD_GRAPH_LOAD_FAILED",
    "RUN_RECOVERY_LIMIT_REACHED",
    "RUN_START_INCOMPLETE",
    "RUN_EXPIRED",
    "WORKER_SERIALIZATION_ERROR",
    "CHILD_RUN_FAILED",
    "VALUE_TOO_LARGE_TO_RECORD",
    "VALUE_TOO_LARGE_TO_PUBLISH",
];

/// The codes of `result_envelope_v57.json` that a workflow declares: the core's own test names them
/// (`core/src/stored_form_vectors/workflow_ends.rs`).
const DECLARED_CODES_OF_V57: [&str; 2] = ["PAYMENT_DECLINED", "STEP_FAILED"];

fn fixture(relative: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../core/tests/fixtures")
        .join(relative);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read the fixture {}: {error}", path.display()));
    serde_json::from_str(&text).unwrap_or_else(|error| panic!("parse {}: {error}", path.display()))
}

fn rows<'a>(document: &'a Value, key: &str) -> &'a [Value] {
    document[key]
        .as_array()
        .unwrap_or_else(|| panic!("{key} is not a list"))
}

fn text_of_value<'a>(value: &'a Value, what: &str) -> &'a str {
    value
        .as_str()
        .unwrap_or_else(|| panic!("{what} is not a string"))
}

fn text<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key]
        .as_str()
        .unwrap_or_else(|| panic!("{key} is not a string"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Color {
    Red,
    Green,
}

#[derive(Debug, PartialEq, Deserialize)]
struct Order {
    id: i64,
    amount: f64,
}

/// The stored text of each member of a stored object, exactly as written. A member is never read into a `Value`:
/// a `Value` holds an integer above `u64::MAX` or below `i64::MIN` as an `f64`, so the text would change before the
/// client decodes it.
fn member_texts(object_text: &str) -> BTreeMap<String, Box<RawValue>> {
    serde_json::from_str(object_text)
        .unwrap_or_else(|error| panic!("the stored object does not parse: {error}"))
}

/// Decodes the stored text `raw_text` as the Rust type of `type_name` and compares it with the value of `notation`.
/// `Ok(false)`: the client decodes it to another value; `Err`: the client refuses the text; `None` type: no Rust
/// type.
fn decodes_to_value(type_name: &str, raw_text: &str, notation: &Value) -> Result<bool, String> {
    let bytes = raw_text.as_bytes();
    let notation_text = notation.as_str().unwrap_or_default();
    Ok(match type_name {
        "none" => decode_value::<()>(bytes).map(|()| notation.is_null())?,
        "bool" => decode_value::<bool>(bytes)? == notation.as_bool().expect("a bool"),
        "i64" => decode_value::<i64>(bytes)? == notation_text.parse::<i64>().expect("an i64"),
        "u64" => decode_value::<u64>(bytes)? == notation_text.parse::<u64>().expect("a u64"),
        "i128" => decode_value::<i128>(bytes)? == notation_text.parse::<i128>().expect("an i128"),
        "u128" => decode_value::<u128>(bytes)? == notation_text.parse::<u128>().expect("a u128"),
        "f64" => {
            let got = decode_value::<f64>(bytes)?;
            let wanted = notation_text.parse::<f64>().expect("an f64");
            got.to_bits() == wanted.to_bits()
        }
        "str" => decode_value::<String>(bytes)? == notation_text,
        "datetime_utc" => {
            decode_value::<DateTime<Utc>>(bytes)?
                == DateTime::parse_from_rfc3339(notation_text)
                    .expect("an instant")
                    .with_timezone(&Utc)
        }
        "datetime_offset" => {
            decode_value::<DateTime<FixedOffset>>(bytes)?
                == DateTime::parse_from_rfc3339(notation_text).expect("an instant")
        }
        "datetime_naive" => {
            decode_value::<NaiveDateTime>(bytes)?
                == NaiveDateTime::parse_from_str(notation_text, "%Y-%m-%dT%H:%M:%S%.f")
                    .expect("a naive instant")
        }
        "date" => {
            decode_value::<NaiveDate>(bytes)?
                == NaiveDate::parse_from_str(notation_text, "%Y-%m-%d").expect("a date")
        }
        "time" => {
            decode_value::<NaiveTime>(bytes)?
                == NaiveTime::parse_from_str(notation_text, "%H:%M:%S%.f").expect("a time")
        }
        "str_enum" => {
            decode_value::<Color>(bytes)?
                == match notation_text {
                    "red" => Color::Red,
                    "green" => Color::Green,
                    other => panic!("unknown color {other}"),
                }
        }
        "optional_i64" => {
            decode_value::<Option<i64>>(bytes)?
                == notation
                    .as_str()
                    .map(|item| item.parse::<i64>().expect("an i64"))
        }
        "list_i64" => {
            decode_value::<Vec<i64>>(bytes)?
                == notation
                    .as_array()
                    .expect("a list")
                    .iter()
                    .map(|item| {
                        item.as_str()
                            .expect("decimal text")
                            .parse::<i64>()
                            .expect("an i64")
                    })
                    .collect::<Vec<_>>()
        }
        "map_str_i64" => {
            let wanted: Vec<(String, i64)> = notation
                .as_object()
                .expect("an object")
                .iter()
                .map(|(key, item)| {
                    (
                        key.clone(),
                        item.as_str().expect("text").parse().expect("an i64"),
                    )
                })
                .collect();
            let got = decode_value::<BTreeMap<String, i64>>(bytes)?;
            got.into_iter().collect::<Vec<_>>() == wanted
        }
        "json" => decode_value::<Value>(bytes)? == *notation,
        "record_order" => {
            decode_value::<Order>(bytes)?
                == Order {
                    id: text(notation, "id").parse().expect("an i64"),
                    amount: text(notation, "amount").parse().expect("an f64"),
                }
        }
        other => return Err(format!("no Rust type for the vector type {other}")),
    })
}

fn typed_vector_decodes(name: &str, typed: &Value, raw_text: &str) -> bool {
    let type_name = text(typed, "type");
    if TYPES_WITHOUT_CLIENT_TYPE.contains(&type_name) {
        return false;
    }
    match decodes_to_value(type_name, raw_text, &typed["value"]) {
        Ok(same) => same,
        Err(refusal) => {
            eprintln!("{name}: {refusal}");
            false
        }
    }
}

/// Asserts that a vector decodes, or, when it is listed as drift, that it still does not.
fn assert_vector(name: &str, decodes: bool, drift_reason: Option<&str>) {
    match drift_reason {
        None => assert!(
            decodes,
            "{name}: the client decodes the vector to another value"
        ),
        Some(reason) => assert!(
            !decodes,
            "{name} decodes now ({reason}): remove it from the known drift"
        ),
    }
}

fn drift_of(name: &str, typed: &Value) -> Option<String> {
    let type_name = text(typed, "type");
    if TYPES_WITHOUT_CLIENT_TYPE.contains(&type_name) {
        return Some(format!("no Rust type for the vector type {type_name}"));
    }
    VECTORS_THAT_DRIFT
        .iter()
        .find(|(drifting, _)| *drifting == name)
        .map(|(_, reason)| (*reason).to_owned())
}

#[test]
fn each_task_input_member_decodes_to_its_value() {
    let form = fixture("stored_forms/task_input.json");
    for vector in rows(&form, "vectors") {
        let name = text(vector, "name");
        let members = member_texts(text(vector, "text"));
        for parameter in rows(vector, "parameters") {
            let member = &members[text(parameter, "name")];
            let decodes = typed_vector_decodes(name, parameter, member.get());
            assert_vector(name, decodes, drift_of(name, parameter).as_deref());
        }
    }
}

#[test]
fn each_task_input_text_that_does_not_fit_its_type_is_refused() {
    let form = fixture("stored_forms/task_input.json");
    for refused in rows(&form, "typed_refused_texts") {
        let name = text(refused, "name");
        if name == "unknown_member" {
            continue; // the input is one value; a member that no parameter names is not a decode of a type
        }
        let members = member_texts(text(refused, "text"));
        let refused_member = rows(refused, "parameters").iter().any(|parameter| {
            let member = &members[text(parameter, "name")];
            let notation = Value::Null;
            decodes_to_value(text(parameter, "type"), member.get(), &notation).is_err()
        });
        assert!(
            refused_member,
            "{name}: the client decoded a text that does not fit"
        );
    }
}

#[test]
fn each_ok_value_of_a_result_envelope_decodes_to_its_value() {
    let form = fixture("stored_forms/result_envelope.json");
    for vector in rows(&form, "vectors") {
        let Some(typed) = vector.get("ok") else {
            continue;
        };
        let name = text(vector, "name");
        let envelope = member_texts(text(vector, "text"));
        let decodes = typed_vector_decodes(name, typed, envelope["ok"].get());
        assert_vector(name, decodes, drift_of(name, typed).as_deref());
    }
}

/// The class of a built-in code text in the client: a failure, a cancel or a deadline cause.
fn code_has_client_member(code: &str) -> bool {
    failure_cause_from_str(code).is_some()
        || cancel_cause_from_str(code).is_some()
        || deadline_cause_from_str(code).is_some()
}

fn assert_built_in_code(code: &str) {
    let listed = CODES_WITHOUT_CLIENT_MEMBER.contains(&code);
    assert_eq!(
        code_has_client_member(code),
        !listed,
        "{code}: the client {} a member for the code",
        if listed { "now has" } else { "has no" }
    );
}

#[test]
fn each_built_in_code_of_a_stored_error_has_its_member_in_the_client() {
    for file in [
        "stored_forms/result_envelope.json",
        "stored_forms/error_data.json",
    ] {
        let form = fixture(file);
        for vector in rows(&form, "vectors") {
            let Some(error) = vector.get("err").or_else(|| vector.get("error")) else {
                continue;
            };
            if let Some(code) = error["error_code"]["built_in"].as_str() {
                assert_built_in_code(code);
            }
        }
    }
}

#[test]
fn each_code_of_a_step_or_workflow_end_is_classified_by_the_client() {
    let form = fixture("stored_forms_v57/result_envelope_v57.json");
    for vector in rows(&form, "vectors") {
        let code = text(vector, "code");
        if DECLARED_CODES_OF_V57.contains(&code) {
            assert!(
                !code_has_client_member(code),
                "{code}: a declared code is no built-in code"
            );
        } else {
            assert_built_in_code(code);
        }
    }
}

#[test]
fn each_feed_event_vector_decodes_to_an_event_that_names_its_run() {
    let form = fixture("event_wire/vectors.json");
    for vector in rows(&form, "vectors") {
        let name = text(vector, "name");
        let wire = &vector["wire"];
        // `AnyEvent` has one event type, the feed notice: the pattern is the whole type.
        let AnyEvent::FeedNotice(notice) =
            decode_event(wire).unwrap_or_else(|error| panic!("{name}: {error:?}"));
        let event = feed_event_of_notice(&notice);
        let feed = wire[1].as_array().expect("a feed event");
        let kind = feed[0].as_str().expect("a feed event kind");
        if matches!(kind, "TaskRun" | "WorkflowRun") {
            let uuid: uuid::Uuid = text_of_value(&feed[1][1], "a run id")
                .parse()
                .unwrap_or_else(|error| panic!("{name}: the run id is no uuid: {error}"));
            // The client writes a run id in the text form of the core, not as the raw uuid text.
            let subject = match kind {
                "TaskRun" => TaskRunIdText(uuid).to_text(),
                _ => WorkflowRunIdText(uuid).to_text(),
            }
            .unwrap_or_else(|error| {
                panic!("{name}: the core has no text form of the run: {error}")
            });
            assert!(
                format!("{event:?}").contains(&subject),
                "{name}: the event does not name the run {subject}"
            );
        }
    }
}
