//! Pure tests of the end hook input text: its members for a run end and a
//! step end, each outcome form, and the codec failures.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, TimeZone, Utc};
use uuid::Uuid;

use super::input_text::{end_hook_input_text, EndHookInputTextError, EndHookInputValue};
use super::resolve::{
    ResolvedEndHookInput, ResolvedEndRequest, ResolvedRunEnd, ResolvedStepEnd, ResolvedStepOutcome,
    ResolvedStepState, ResolvedStepWork,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::catalog::RunEndKind;
use crate::core::value_codec::{CodecContext, CodecRole, ValueCodec};
use crate::workflow_engine::args_merge::encode_step_error_envelope;

/// A codec that adds 1 to each byte, and erases the values of the output role.
struct ShiftCodec;

impl ValueCodec for ShiftCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte.wrapping_add(1)).collect()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        match context.role {
            CodecRole::Output => None,
            CodecRole::Input
            | CodecRole::ErrorData
            | CodecRole::SignalPayload
            | CodecRole::Reply
            | CodecRole::PublishedValue
            | CodecRole::RecordedValue
            | CodecRole::OutputChunk
            | CodecRole::StoredScheduleInput
            | CodecRole::KeyText
            | CodecRole::MatchKeyText => Some(data.iter().map(|b| b.wrapping_sub(1)).collect()),
        }
    }
}

fn plain(json: &str) -> Vec<u8> {
    let mut stored = vec![0_u8];
    stored.extend_from_slice(json.as_bytes());
    stored
}

fn shifted(json: &str) -> Vec<u8> {
    let mut stored = vec![1_u8];
    stored.extend(json.bytes().map(|byte| byte.wrapping_add(1)));
    stored
}

fn ids() -> (Uuid, Uuid, Uuid) {
    (
        Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001),
        Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0002),
        Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0003),
    )
}

fn ended_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 9, 10, 30, 0)
        .single()
        .expect("instant")
}

fn run_end(end: RunEndKind, stored: Option<Vec<u8>>, input: Vec<u8>) -> ResolvedEndHookInput {
    let (root, run, _) = ids();
    ResolvedEndHookInput::Run(ResolvedRunEnd {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: 3,
        },
        root_workflow_run_id: root,
        workflow_version_id: 9,
        workflow_name: "wf.orders".to_owned(),
        workflow_version: 2,
        stored_input: input,
        end,
        stored_result_or_error: stored,
        ended_at: ended_at(),
        end_request: ResolvedEndRequest::WindowEndsAt(ended_at()),
    })
}

fn step_end(state: ResolvedStepState, outcome: ResolvedStepOutcome) -> ResolvedEndHookInput {
    let (root, run, task) = ids();
    ResolvedEndHookInput::Step(ResolvedStepEnd {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: 3,
        },
        root_workflow_run_id: root,
        step_seq: 4,
        step_state: state,
        work: ResolvedStepWork::TaskRun(task),
        stored_input: plain("[1,2]"),
        outcome,
    })
}

fn text(resolved: &ResolvedEndHookInput, codec: Option<&dyn ValueCodec>) -> String {
    let bytes = end_hook_input_text(resolved, codec).expect("text");
    String::from_utf8(bytes).expect("UTF-8")
}

#[test]
fn a_run_end_text_holds_its_members_in_order_with_the_plain_values_byte_for_byte() {
    let resolved = run_end(
        RunEndKind::Completed,
        Some(plain("1.50")),
        plain(r#"{"order":7}"#),
    );
    let (_, run, _) = ids();
    let expected = format!(
        r#"{{"end_hook_input":1,"subject":"RUN_END","run_id":"{run}","workflow_name":"wf.orders","workflow_version":2,"input":{{"order":7}},"end_kind":"COMPLETED","outcome":{{"kind":"VALUE","value":1.50}},"ended_at":"2026-12-09T10:30:00.000000Z","end_request":{{"kind":"REQUESTED","window_ends_at":"2026-12-09T10:30:00.000000Z"}}}}"#
    );
    assert_eq!(text(&resolved, None), expected);
    let cancelled = run_end(RunEndKind::Cancelled, None, plain("{}"));
    let parsed: serde_json::Value =
        serde_json::from_str(&text(&cancelled, None)).expect("JSON text");
    assert_eq!(parsed["end_kind"], "CANCELLED");
    assert_eq!(parsed["outcome"], serde_json::json!({"kind": "NONE"}));
}

#[test]
fn a_failed_run_and_a_failed_step_give_their_error_with_the_decoded_data_and_no_absent_member() {
    let with_data = encode_step_error_envelope("BOOM", Some("it broke"), Some(&shifted("[3]")));
    let failed_run = run_end(RunEndKind::Failed, Some(with_data), shifted(r#""in""#));
    let parsed: serde_json::Value =
        serde_json::from_str(&text(&failed_run, Some(&ShiftCodec))).expect("JSON text");
    assert_eq!(parsed["input"], "in");
    assert_eq!(
        parsed["outcome"],
        serde_json::json!({"kind": "ERROR", "code": "BOOM", "message": "it broke", "data": [3]})
    );
    let bare = encode_step_error_envelope("PLAIN", None, None);
    let failed_step = step_end(
        ResolvedStepState::Failed,
        ResolvedStepOutcome::Failed {
            error_code_id: 40,
            stored_envelope: Some(bare),
        },
    );
    let parsed: serde_json::Value =
        serde_json::from_str(&text(&failed_step, None)).expect("JSON text");
    assert_eq!(
        parsed["outcome"],
        serde_json::json!({"kind": "ERROR", "code": "PLAIN"})
    );
}

#[test]
fn a_step_end_text_names_the_step_its_state_its_work_and_its_outcome() {
    let (_, run, task) = ids();
    let succeeded = step_end(
        ResolvedStepState::Succeeded,
        ResolvedStepOutcome::Succeeded {
            stored_envelope: Some(plain(r#""ok""#)),
        },
    );
    let expected = format!(
        r#"{{"end_hook_input":1,"subject":"STEP_END","run_id":"{run}","step_seq":4,"step_state":"SUCCEEDED","work":{{"kind":"TASK_RUN","id":"{task}"}},"input":[1,2],"outcome":{{"kind":"VALUE","value":"ok"}}}}"#
    );
    assert_eq!(text(&succeeded, None), expected);
    for (state, name) in [
        (ResolvedStepState::Cancelled, "CANCELLED"),
        (ResolvedStepState::Released, "RELEASED"),
    ] {
        let ended = step_end(state, ResolvedStepOutcome::NoOutcomeRow);
        let parsed: serde_json::Value =
            serde_json::from_str(&text(&ended, None)).expect("JSON text");
        assert_eq!(parsed["step_state"], name);
        assert_eq!(parsed["outcome"], serde_json::json!({"kind": "NONE"}));
    }
}

#[test]
fn a_value_that_the_codec_cannot_decode_or_erased_names_the_value_and_builds_no_text() {
    let no_codec = run_end(RunEndKind::Completed, None, shifted("{}"));
    assert!(matches!(
        end_hook_input_text(&no_codec, None),
        Err(EndHookInputTextError::ValueNotDecoded {
            value: EndHookInputValue::Input,
            ..
        })
    ));
    let erased_result = run_end(RunEndKind::Completed, Some(shifted("1")), shifted("{}"));
    assert!(matches!(
        end_hook_input_text(&erased_result, Some(&ShiftCodec)),
        Err(EndHookInputTextError::ValueErased {
            value: EndHookInputValue::Result,
            ..
        })
    ));
}
