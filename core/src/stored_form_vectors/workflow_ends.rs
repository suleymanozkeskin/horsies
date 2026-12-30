//! The workflow end vectors through the core: each result envelope, graph
//! shape and frontier record of the fixture round-trips.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::Deserialize;

use perennial_core_model::catalog::{
    DeadlineCause, QuarantineReason, WorkflowFailureCause, WorkflowRunState,
};
use perennial_core_store::workflow_engine::args_merge::{
    decode_step_error_envelope, encode_step_error_envelope, ArgsMergeError, StepErrorEnvelope,
};
use perennial_core_store::workflow_engine::stored_run::DurableStepKind;

/// The text of the vector file `name` of the workflow vector folder.
fn v57_vector_file(name: &str) -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/stored_forms_v57")
        .join(name);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read the vector file {}: {error}", path.display()))
}

#[derive(Deserialize)]
struct EnvelopeFile {
    vectors: Vec<EnvelopeVector>,
    refused_envelopes: Vec<RefusedEnvelope>,
}

#[derive(Deserialize)]
struct EnvelopeVector {
    name: String,
    code: String,
    message: Option<String>,
    data_stored_hex: Option<String>,
    envelope_hex: String,
}

#[derive(Deserialize)]
struct RefusedEnvelope {
    name: String,
    hex: String,
    refusal: String,
}

fn bytes_of(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0, "hex text of odd length: {text}");
    (0..text.len() / 2)
        .map(|index| {
            u8::from_str_radix(&text[2 * index..2 * index + 2], 16)
                .unwrap_or_else(|error| panic!("hex byte of {text}: {error}"))
        })
        .collect()
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn each_result_envelope_of_the_fixture_round_trips_through_the_core() {
    let file: EnvelopeFile = serde_json::from_str(&v57_vector_file("result_envelope_v57.json"))
        .expect("result_envelope_v57.json parses");
    assert!(!file.vectors.is_empty());
    for vector in file.vectors {
        let name = vector.name.as_str();
        let data = vector.data_stored_hex.as_deref().map(bytes_of);
        let written =
            encode_step_error_envelope(&vector.code, vector.message.as_deref(), data.as_deref());
        assert_eq!(
            hex_of(&written),
            vector.envelope_hex,
            "{name}: the core writes the text"
        );
        let read = decode_step_error_envelope(&bytes_of(&vector.envelope_hex))
            .unwrap_or_else(|error| panic!("{name}: the core refused the stored text: {error}"));
        assert_eq!(
            read,
            StepErrorEnvelope {
                code: vector.code.clone(),
                message: vector.message.clone(),
                data_stored: data,
            },
            "{name}: the core reads the text"
        );
    }
}

#[test]
fn each_code_that_a_workflow_end_names_is_a_code_of_the_catalog_or_a_step_code_of_the_engine() {
    let file: EnvelopeFile = serde_json::from_str(&v57_vector_file("result_envelope_v57.json"))
        .expect("result_envelope_v57.json parses");
    for vector in file.vectors {
        let code = vector.code.as_str();
        let is_failure_cause = WorkflowFailureCause::from_str_code(code).is_some();
        let is_deadline_cause = DeadlineCause::from_str_code(code).is_some();
        let is_engine_step_code = [
            perennial_core_durable::durable::ERROR_CODE_STOPPED_BY_WORKFLOW_CODE,
            perennial_core_durable::durable::ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING,
            perennial_core_model::catalog::ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD,
            perennial_core_model::catalog::ERROR_CODE_VALUE_TOO_LARGE_TO_PUBLISH,
        ]
        .contains(&code);
        let is_custom = matches!(code, "PAYMENT_DECLINED" | "STEP_FAILED");
        assert!(
            is_failure_cause || is_deadline_cause || is_engine_step_code || is_custom,
            "{}: the code {code} is not written by the core",
            vector.name
        );
    }
}

#[test]
fn each_refused_envelope_of_the_fixture_is_refused_with_its_own_reason() {
    let file: EnvelopeFile = serde_json::from_str(&v57_vector_file("result_envelope_v57.json"))
        .expect("result_envelope_v57.json parses");
    for refused in file.refused_envelopes {
        let name = refused.name.as_str();
        match decode_step_error_envelope(&bytes_of(&refused.hex)) {
            Err(ArgsMergeError::MalformedEnvelope { reason }) => assert!(
                reason.contains(&refused.refusal),
                "{name}: the reason {reason:?} does not name {:?}",
                refused.refusal
            ),
            other => panic!("{name}: expected a malformed envelope, got {other:?}"),
        }
    }
}

#[derive(Deserialize)]
struct ShapeFile {
    step_kinds: Vec<CodedLabel>,
    quarantine_reasons: Vec<CodedName>,
    run_states: Vec<CodedName>,
    refused_codes: RefusedCodes,
}

#[derive(Deserialize)]
struct CodedLabel {
    code: i16,
    label: String,
}

#[derive(Deserialize)]
struct CodedName {
    code: i16,
    name: String,
}

#[derive(Deserialize)]
struct RefusedCodes {
    step_kind: Vec<i16>,
    quarantine_reason: Vec<i16>,
    run_state: Vec<i16>,
}

#[test]
fn each_graph_shape_and_frontier_record_of_the_fixture_round_trips() {
    let file: ShapeFile = serde_json::from_str(&v57_vector_file("workflow_shape_v57.json"))
        .expect("workflow_shape_v57.json parses");
    assert_eq!(file.step_kinds.len(), 19, "step kinds 1 to 19 with no gap");
    for kind in &file.step_kinds {
        let read = DurableStepKind::from_db_code(kind.code)
            .unwrap_or_else(|| panic!("the core does not read step kind {}", kind.code));
        assert_eq!(
            read.label(),
            kind.label,
            "the label of step kind {}",
            kind.code
        );
        assert_eq!(read.to_db_code(), kind.code);
    }
    assert_eq!(file.quarantine_reasons.len(), QuarantineReason::ALL.len());
    for reason in &file.quarantine_reasons {
        let read = QuarantineReason::from_db_code(reason.code)
            .unwrap_or_else(|| panic!("the core does not read reason {}", reason.code));
        assert_eq!(
            read.as_str(),
            reason.name,
            "the name of reason {}",
            reason.code
        );
        assert_eq!(QuarantineReason::from_str_code(&reason.name), Some(read));
        assert_eq!(read.to_db_code(), reason.code);
    }
    assert_eq!(file.run_states.len(), 10, "run states 1 to 10 with no gap");
    for state in &file.run_states {
        let read = WorkflowRunState::from_db_code(state.code)
            .unwrap_or_else(|| panic!("the core does not read state {}", state.code));
        let written = serde_json::to_value(read).expect("a state is written as its name");
        assert_eq!(
            written,
            state.name.as_str(),
            "the name of state {}",
            state.code
        );
        assert_eq!(read.to_db_code(), state.code);
    }
    for code in &file.refused_codes.step_kind {
        assert!(
            DurableStepKind::from_db_code(*code).is_none(),
            "step kind {code}"
        );
    }
    for code in &file.refused_codes.quarantine_reason {
        assert!(
            QuarantineReason::from_db_code(*code).is_none(),
            "reason {code}"
        );
    }
    for code in &file.refused_codes.run_state {
        assert!(
            WorkflowRunState::from_db_code(*code).is_none(),
            "state {code}"
        );
    }
}
