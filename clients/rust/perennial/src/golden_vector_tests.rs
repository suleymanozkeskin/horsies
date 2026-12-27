//! Every vector of the core's golden fixtures that the Rust client decodes, decoded and compared.
//!
//! The fixtures are in `core/tests/fixtures/` (`stored_forms/`, `stored_forms_v57/`, `event_wire/`). The core's own
//! tests write or check each vector; this module reads the same files and decodes each with the client's decoders:
//!
//! - a stored value text: `value_of_json` of the Rust type of the vector's type;
//! - the class of a stored error code: `failure_cause_from_str`, `cancel_cause_from_str`, `deadline_cause_from_str`;
//! - a feed event wire value: the core's `decode_event`, then `feed_event_of_notice`.
//!
//! The other direction has the same vectors: the client writes the value of a stored value text with that text.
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
use perennial_core::events::{AnyEvent, decode_event};
use perennial_core::text_forms::{TaskRunIdText, WorkflowRunIdText};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::error_codec::{cancel_cause_from_str, deadline_cause_from_str, failure_cause_from_str};
use crate::events_map::feed_event_of_notice;
use crate::json_values::{json_text_of, value_of_json};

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
const CODES_WITHOUT_CLIENT_MEMBER: [&str; 0] = [];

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Color {
    Red,
    Green,
}

#[derive(Debug, PartialEq, serde::Serialize, Deserialize)]
struct Order {
    id: i64,
    amount: f64,
}

#[derive(Debug, PartialEq, serde::Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum Payment {
    Card { last4: String },
    Transfer { iban: String },
}

#[derive(Debug, PartialEq, serde::Serialize, Deserialize)]
struct Noted {
    id: i64,
    note: Option<String>,
}

#[derive(Debug, PartialEq, serde::Serialize, Deserialize)]
struct Section {
    title: String,
    children: Vec<Section>,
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
        "none" => value_of_json::<()>(bytes).map(|()| notation.is_null())?,
        "bool" => value_of_json::<bool>(bytes)? == notation.as_bool().expect("a bool"),
        "i64" => value_of_json::<i64>(bytes)? == notation_text.parse::<i64>().expect("an i64"),
        "u64" => value_of_json::<u64>(bytes)? == notation_text.parse::<u64>().expect("a u64"),
        "i128" => value_of_json::<i128>(bytes)? == notation_text.parse::<i128>().expect("an i128"),
        "u128" => value_of_json::<u128>(bytes)? == notation_text.parse::<u128>().expect("a u128"),
        "f64" => {
            let got = value_of_json::<f64>(bytes)?;
            let wanted = notation_text.parse::<f64>().expect("an f64");
            got.to_bits() == wanted.to_bits()
        }
        "str" => value_of_json::<String>(bytes)? == notation_text,
        "datetime_utc" => {
            value_of_json::<DateTime<Utc>>(bytes)?
                == DateTime::parse_from_rfc3339(notation_text)
                    .expect("an instant")
                    .with_timezone(&Utc)
        }
        "datetime_offset" => {
            value_of_json::<DateTime<FixedOffset>>(bytes)?
                == DateTime::parse_from_rfc3339(notation_text).expect("an instant")
        }
        "datetime_naive" => {
            value_of_json::<NaiveDateTime>(bytes)?
                == NaiveDateTime::parse_from_str(notation_text, "%Y-%m-%dT%H:%M:%S%.f")
                    .expect("a naive instant")
        }
        "date" => {
            value_of_json::<NaiveDate>(bytes)?
                == NaiveDate::parse_from_str(notation_text, "%Y-%m-%d").expect("a date")
        }
        "time" => {
            value_of_json::<NaiveTime>(bytes)?
                == NaiveTime::parse_from_str(notation_text, "%H:%M:%S%.f").expect("a time")
        }
        "str_enum" => {
            value_of_json::<Color>(bytes)?
                == match notation_text {
                    "red" => Color::Red,
                    "green" => Color::Green,
                    other => panic!("unknown color {other}"),
                }
        }
        "optional_i64" => {
            value_of_json::<Option<i64>>(bytes)?
                == notation
                    .as_str()
                    .map(|item| item.parse::<i64>().expect("an i64"))
        }
        "list_i64" => {
            value_of_json::<Vec<i64>>(bytes)?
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
            let got = value_of_json::<BTreeMap<String, i64>>(bytes)?;
            got.into_iter().collect::<Vec<_>>() == wanted
        }
        "json" => value_of_json::<Value>(bytes)? == *notation,
        "record_order" => {
            value_of_json::<Order>(bytes)?
                == Order {
                    id: text(notation, "id").parse().expect("an i64"),
                    amount: text(notation, "amount").parse().expect("an f64"),
                }
        }
        "record_optional" => {
            value_of_json::<Noted>(bytes)?
                == Noted {
                    id: text(notation, "id").parse().expect("an i64"),
                    note: notation["note"].as_str().map(str::to_owned),
                }
        }
        "record_union" => {
            value_of_json::<Payment>(bytes)?
                == serde_json::from_value::<Payment>(notation.clone()).expect("a payment")
        }
        "recursive_section" => {
            value_of_json::<Section>(bytes)?
                == serde_json::from_value::<Section>(notation.clone()).expect("a section")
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

/// The vectors whose value the client writes with another text, and that text: chrono writes a fraction of whole
/// milliseconds with three digits. Every client reads both texts as one value.
const WRITTEN_IN_ANOTHER_FORM: [(&str, &str); 4] = [
    (
        "datetime_utc_whole_milliseconds",
        r#""2026-08-12T09:10:12.500Z""#,
    ),
    (
        "datetime_offset_whole_milliseconds",
        r#""2026-08-12T09:10:12.500+02:00""#,
    ),
    (
        "datetime_naive_whole_milliseconds",
        r#""2026-08-12T09:10:12.500""#,
    ),
    ("time_whole_milliseconds", r#""09:10:12.500""#),
];

/// The text that the client writes for the value `V` of the text `raw_text`.
fn written_again<V: serde::Serialize + serde::de::DeserializeOwned>(
    raw_text: &str,
) -> Result<String, String> {
    let value = value_of_json::<V>(raw_text.as_bytes())?;
    json_text_of(&value).map(|text| text.get().to_owned())
}

/// The text that the client writes for the value of the text `raw_text`, a value of the vector type `type_name`.
fn written_text(type_name: &str, raw_text: &str) -> Result<String, String> {
    match type_name {
        "none" => written_again::<()>(raw_text),
        "bool" => written_again::<bool>(raw_text),
        "i64" => written_again::<i64>(raw_text),
        "u64" => written_again::<u64>(raw_text),
        "i128" => written_again::<i128>(raw_text),
        "u128" => written_again::<u128>(raw_text),
        "f64" => written_again::<f64>(raw_text),
        "str" => written_again::<String>(raw_text),
        "datetime_utc" => written_again::<DateTime<Utc>>(raw_text),
        "datetime_offset" => written_again::<DateTime<FixedOffset>>(raw_text),
        "datetime_naive" => written_again::<NaiveDateTime>(raw_text),
        "date" => written_again::<NaiveDate>(raw_text),
        "time" => written_again::<NaiveTime>(raw_text),
        "str_enum" => written_again::<Color>(raw_text),
        "optional_i64" => written_again::<Option<i64>>(raw_text),
        "list_i64" => written_again::<Vec<i64>>(raw_text),
        "map_str_i64" => written_again::<BTreeMap<String, i64>>(raw_text),
        "json" => written_again::<Value>(raw_text),
        "record_order" => written_again::<Order>(raw_text),
        "record_optional" => written_again::<Noted>(raw_text),
        "record_union" => written_again::<Payment>(raw_text),
        "recursive_section" => written_again::<Section>(raw_text),
        other => Err(format!("no Rust type for the vector type {other}")),
    }
}

#[test]
fn each_value_of_a_task_input_is_written_with_the_text_of_its_vector() {
    let form = fixture("stored_forms/task_input.json");
    let mut others = Vec::new();
    for vector in rows(&form, "vectors") {
        let name = text(vector, "name");
        let members = member_texts(text(vector, "text"));
        for parameter in rows(vector, "parameters") {
            if drift_of(name, parameter).is_some() {
                continue;
            }
            let member = &members[text(parameter, "name")];
            let expected = WRITTEN_IN_ANOTHER_FORM
                .iter()
                .find(|(other, _)| *other == name)
                .map_or(member.get(), |(_, written)| *written);
            let written = written_text(text(parameter, "type"), member.get());
            if written.as_deref() != Ok(expected) {
                others.push(format!("{name}: {written:?} is not {expected}"));
            }
        }
    }
    assert!(others.is_empty(), "{}", others.join("\n"));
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

/// The writer of this client refuses the outputs that the core refuses.
#[test]
fn each_returned_output_is_written_or_refused_as_the_core_judges_it() {
    let form = fixture("stored_forms/result_envelope.json");
    for output in rows(&form, "returned_outputs") {
        let (name, output_text) = (text(output, "name"), text(output, "text"));
        // A text that is no JSON of one value has no value in this client.
        let Ok(value) = value_of_json::<Value>(output_text.as_bytes()) else {
            assert_eq!(text(output, "judged"), "refused", "{name}");
            continue;
        };
        // A `Value` keeps the last of two members with one name, so it does not hold this fault.
        if name == "repeated_key" {
            continue;
        }
        let judged = match json_text_of(&value) {
            Ok(_) => "stored",
            Err(_) => "refused",
        };
        assert_eq!(judged, text(output, "judged"), "{name}");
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
