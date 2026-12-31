//! The kinds of the value slots of the answers, as the published schema states
//! them for the decoders of the clients.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client::operation_list::OPERATION_SCHEMAS;
use perennial_core_model::core::defaults::OUTPUT_CHUNK_BYTES_MAXIMUM;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::wire::shape::{ValueSlot, WireField, WireType};

/// The answer shape of the operation `name`.
fn answer_of(name: &str) -> &'static WireType {
    &OPERATION_SCHEMAS
        .iter()
        .find(|schema| schema.name == name)
        .unwrap_or_else(|| panic!("the schema has the operation {name}"))
        .answer
}

/// The members of the case `tag` of the tagged union `union`.
fn case<'a>(union: &'a WireType, tag: &str) -> &'a [WireField] {
    let WireType::Tagged { variants, .. } = union else {
        panic!("a tagged union is expected, got {union:?}");
    };
    variants
        .iter()
        .find(|variant| variant.tag == tag)
        .unwrap_or_else(|| panic!("the union has the case {tag}"))
        .fields
}

/// The type of the member `name` of `fields`.
fn member<'a>(fields: &'a [WireField], name: &str) -> &'a WireType {
    &fields
        .iter()
        .find(|field| field.name == name)
        .unwrap_or_else(|| panic!("the record has the member {name}"))
        .ty
}

#[test]
fn a_stored_value_is_a_user_json_slot_and_an_output_chunk_a_raw_bytes_slot_of_its_bound() {
    let user_value = WireType::Slot {
        kind: ValueSlot::UserJson,
        max_bytes: STORED_VALUE_MAXIMUM,
    };
    assert_eq!(*answer_of("read_task_input"), user_value);
    assert_eq!(*answer_of("read_workflow_input"), user_value);
    let replied = case(answer_of("wait_reply"), "replied");
    assert_eq!(*member(replied, "value"), user_value);
    let chunks = member(case(answer_of("wait_output"), "chunks"), "chunks");
    let WireType::List { item, .. } = chunks else {
        panic!("a list of chunks is expected, got {chunks:?}");
    };
    let WireType::Record(row) = item else {
        panic!("a chunk row is a record, got {item:?}");
    };
    let decoded = case(member(row, "data"), "decoded");
    assert_eq!(
        *member(decoded, "bytes"),
        WireType::Slot {
            kind: ValueSlot::RawBytes,
            max_bytes: OUTPUT_CHUNK_BYTES_MAXIMUM,
        }
    );
}
