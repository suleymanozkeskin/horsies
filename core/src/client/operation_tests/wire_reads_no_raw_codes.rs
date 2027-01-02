//! No answer of a read carries a stored smallint code: every code of a record
//! crosses as a text of a closed set.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client::operation_list::OPERATION_SCHEMAS;
use perennial_core_model::wire::shape::{WireField, WireType};

/// The member names that hold a code of the stored smallint lists: the sources
/// of a schedule fire, a stop, an attempt end, a child process exit, an event
/// code and an ended-by.
const CODE_MEMBERS: [&str; 6] = [
    "fired_by",
    "stop_cause",
    "ended_how",
    "exit_kind",
    "code",
    "ended_by",
];

/// Whether `ty` is a number, or an optional number.
fn is_number(ty: &WireType) -> bool {
    match ty {
        WireType::Integer { .. } | WireType::DecimalText { .. } => true,
        WireType::Optional(inner) => is_number(inner),
        WireType::Bool
        | WireType::Text { .. }
        | WireType::Uuid
        | WireType::EpochMicros
        | WireType::Micros { .. }
        | WireType::Slot { .. }
        | WireType::List { .. }
        | WireType::Map { .. }
        | WireType::Record(_)
        | WireType::Choice(_)
        | WireType::Tagged { .. }
        | WireType::Document { .. } => false,
    }
}

/// The paths of the code members of `ty` that are numbers.
fn raw_codes_in(path: &str, ty: &WireType, found: &mut Vec<String>) {
    match ty {
        WireType::Record(fields) => raw_codes_of_fields(path, fields, found),
        WireType::Tagged { variants, .. } => {
            for variant in *variants {
                raw_codes_of_fields(&format!("{path}/{}", variant.tag), variant.fields, found);
            }
        }
        WireType::List { item, .. } => raw_codes_in(&format!("{path}[]"), item, found),
        WireType::Optional(inner) => raw_codes_in(path, inner, found),
        WireType::Map { value, .. } => raw_codes_in(&format!("{path}{{}}"), value, found),
        WireType::Bool
        | WireType::Text { .. }
        | WireType::Integer { .. }
        | WireType::DecimalText { .. }
        | WireType::Uuid
        | WireType::EpochMicros
        | WireType::Micros { .. }
        | WireType::Slot { .. }
        | WireType::Choice(_)
        | WireType::Document { .. } => {}
    }
}

fn raw_codes_of_fields(path: &str, fields: &[WireField], found: &mut Vec<String>) {
    for field in fields {
        let here = format!("{path}.{}", field.name);
        if CODE_MEMBERS.contains(&field.name) && is_number(&field.ty) {
            found.push(here.clone());
        }
        raw_codes_in(&here, &field.ty, found);
    }
}

/// The reads and the waits of the family.
const READS: [&str; 21] = [
    "read_task_state",
    "read_workflow_state",
    "read_workflow_definition",
    "read_task_input",
    "read_workflow_input",
    "read_task_published",
    "read_workflow_published",
    "read_attempts",
    "read_steps",
    "read_step",
    "read_run_end_hooks",
    "read_step_end_hooks",
    "read_history",
    "wait_task_run",
    "wait_workflow_run",
    "wait_change",
    "wait_change_after",
    "wait_task_published",
    "wait_workflow_published",
    "wait_reply",
    "wait_output",
];

#[test]
fn no_answer_of_a_read_carries_a_stored_code_as_a_number() {
    let mut found = Vec::new();
    for name in READS {
        let schema = OPERATION_SCHEMAS
            .iter()
            .find(|schema| schema.name == name)
            .unwrap_or_else(|| panic!("the schema has the operation {name}"));
        raw_codes_in(schema.name, &schema.answer, &mut found);
    }
    assert!(found.is_empty(), "stored codes as numbers: {found:?}");
}

#[test]
fn the_walk_finds_a_code_member_that_is_a_number() {
    static RAW: [WireField; 1] = [WireField {
        name: "ended_how",
        ty: WireType::Integer { min: 0, max: 25 },
        presence: perennial_core_model::wire::shape::Presence::Required,
    }];
    let mut found = Vec::new();
    raw_codes_in("probe", &WireType::Record(&RAW), &mut found);
    assert_eq!(found, vec!["probe.ended_how".to_owned()]);
}
