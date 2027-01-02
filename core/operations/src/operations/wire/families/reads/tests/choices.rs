//! The texts of the stored enums whose variant list this family states: each
//! stored code crosses as a text of the choice of its shape.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::wire::code::{Code, WireCode};
use perennial_core_model::wire::shape::{WireShape, WireType};
use perennial_core_model::wire::write::{WireOut, WriteWire};
use perennial_core_store::broker::output_chunks::OutputChunkKind;
use perennial_core_store::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};

/// The texts that the stored codes `1..` of a column give, until the first
/// code that names no variant.
fn texts_of_stored<T: WireCode>(of_code: impl Fn(i16) -> Option<T>) -> Vec<String> {
    let mut texts = Vec::new();
    let mut code: i16 = 1;
    while let Some(variant) = of_code(code) {
        let written = Code(variant).write(&mut WireOut::new());
        texts.push(written.as_str().expect("a text").to_owned());
        code += 1;
    }
    texts
}

/// The texts of the choice of `T`.
fn choice_of<T: WireCode>() -> Vec<String> {
    let WireType::Choice(texts) = <Code<T> as WireShape>::SHAPE else {
        panic!("a stored enum is a choice");
    };
    texts.iter().map(|text| (*text).to_owned()).collect()
}

#[test]
fn every_stored_step_kind_step_state_and_output_row_kind_is_one_text_of_its_choice() {
    let kinds = texts_of_stored(WorkflowStepKind::from_db_code);
    assert_eq!(kinds.len(), 19);
    assert_eq!(kinds, choice_of::<WorkflowStepKind>());
    let states = texts_of_stored(WorkflowStepState::from_db_code);
    assert_eq!(states.len(), 8);
    assert_eq!(states, choice_of::<WorkflowStepState>());
    let rows = texts_of_stored(OutputChunkKind::from_db_code);
    assert_eq!(rows, choice_of::<OutputChunkKind>());
}
