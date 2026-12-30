//! Pure tests of the end hook input text: its members for a run end and a
//! step end, each end cause and each outcome form, and the codec failures.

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

use super::end_cause::{FailCommandIssuer, ResolvedEndCause, ResolvedStepEndCause};
use super::input_text::{end_hook_input_text, EndHookInputTextError, EndHookInputValue};
use super::refused_step::{RefusedStepEnd, RefusedStepInput};
use super::resolve::{
    ResolvedEndHookInput, ResolvedEndRequest, ResolvedRunEnd, ResolvedRunInput, ResolvedStepEnd,
    ResolvedStepOutcome, ResolvedStepState, ResolvedStepWork,
};
use crate::broker::ops::list_runs::RunForm;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::workflow_engine::args_merge::encode_step_error_envelope;
use perennial_core_model::catalog::{CancelCause, DeadlineCause, RunEndKind};
use perennial_core_model::core::value_codec::{CodecContext, CodecRole, CodecRoot, ValueCodec};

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
    let cause = match end {
        RunEndKind::Completed => ResolvedEndCause::NoCause,
        RunEndKind::Failed => ResolvedEndCause::StoredError,
        RunEndKind::Cancelled => ResolvedEndCause::Cancel(CancelCause::CancelledByOperator),
        RunEndKind::DeadlinePassed => {
            ResolvedEndCause::Deadline(DeadlineCause::WorkflowRunDeadlinePassed)
        }
    };
    run_end_with(end, cause, stored, input)
}

fn run_end_with(
    end: RunEndKind,
    end_cause: ResolvedEndCause,
    stored: Option<Vec<u8>>,
    input: Vec<u8>,
) -> ResolvedEndHookInput {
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
        form: RunForm::DurableFunction,
        input: ResolvedRunInput::Value {
            stored: input,
            context: CodecContext::new(CodecRole::Input, CodecRoot::workflow_run(root)),
        },
        end,
        end_cause,
        stored_result_or_error: stored,
        ended_at: ended_at(),
        end_request: ResolvedEndRequest::WindowEndsAt(ended_at()),
    })
}

fn step_end(state: ResolvedStepState, outcome: ResolvedStepOutcome) -> ResolvedEndHookInput {
    let ended = ResolvedStepEndCause::WorkEnded;
    let cause = match state {
        ResolvedStepState::Succeeded => ended(ResolvedEndCause::NoCause),
        ResolvedStepState::Failed => ended(ResolvedEndCause::StoredError),
        ResolvedStepState::Cancelled => ended(ResolvedEndCause::Cancel(
            CancelCause::CancelledByWorkflowEnding,
        )),
        ResolvedStepState::KeptRunning => ResolvedStepEndCause::ChildKeptRunning,
    };
    step_end_with(state, cause, outcome)
}

fn step_end_with(
    state: ResolvedStepState,
    end_cause: ResolvedStepEndCause,
    outcome: ResolvedStepOutcome,
) -> ResolvedEndHookInput {
    let (root, run, task) = ids();
    ResolvedEndHookInput::Step(ResolvedStepEnd {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: 3,
        },
        root_workflow_run_id: root,
        step_seq: 4,
        step_state: state,
        end_cause,
        work: ResolvedStepWork::TaskRun {
            id: task,
            superseded_attempts: 2,
        },
        stored_input: plain("[1,2]"),
        outcome,
        ended_at: ended_at(),
    })
}

fn text(resolved: &ResolvedEndHookInput, codec: Option<&dyn ValueCodec>) -> String {
    let bytes = end_hook_input_text(resolved, codec)
        .expect("a whole end")
        .expect("text");
    String::from_utf8(bytes).expect("UTF-8")
}

fn refused_step(code: &str, input: RefusedStepInput) -> ResolvedEndHookInput {
    let (root, run, _) = ids();
    ResolvedEndHookInput::RefusedStep(RefusedStepEnd {
        run: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: 3,
        },
        root_workflow_run_id: root,
        step_seq: 4,
        ended_at: ended_at(),
        error: encode_step_error_envelope(code, Some("refused"), None),
        input,
    })
}

#[test]
fn a_refused_step_text_holds_the_decoded_input_and_the_code_of_the_refusal() {
    let (_, run, _) = ids();
    let expected = format!(
        r#"{{"end_hook_input":2,"subject":"STEP_END","run_id":"{run}","step_seq":4,"step_state":"FAILED","end_cause":{{"kind":"STORED_ERROR"}},"work":{{"kind":"NO_RUN"}},"input":[1,2],"outcome":{{"kind":"ERROR","code":"RUN_LIMIT_FULL","message":"refused"}},"ended_at":"2026-12-09T10:30:00.000000Z"}}"#
    );
    let input = RefusedStepInput::Stored(shifted("[1,2]"));
    let resolved = refused_step("RUN_LIMIT_FULL", input);
    assert_eq!(text(&resolved, Some(&ShiftCodec)), expected);
    let no_codec = end_hook_input_text(&resolved, None).expect("a whole end");
    assert!(
        matches!(
            no_codec,
            Err(EndHookInputTextError::ValueNotDecoded {
                value: EndHookInputValue::Input,
                ..
            })
        ),
        "{no_codec:?}"
    );
}

#[test]
fn a_refused_step_text_names_a_passed_deadline_and_leaves_out_an_input_that_no_row_holds() {
    let late = refused_step(
        "DEADLINE_PASSED_BEFORE_ATTEMPT",
        RefusedStepInput::NotStored,
    );
    let read: serde_json::Value = serde_json::from_str(&text(&late, None)).expect("JSON");
    assert_eq!(
        read["end_cause"],
        serde_json::json!({"kind": "DEADLINE", "code": "DEADLINE_PASSED_BEFORE_ATTEMPT"})
    );
    assert_eq!(read.get("input"), None);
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
        r#"{{"end_hook_input":2,"subject":"RUN_END","run_id":"{run}","workflow_name":"wf.orders","workflow_version":2,"form":"DURABLE_FUNCTION","input":{{"order":7}},"end_kind":"COMPLETED","end_cause":{{"kind":"NONE"}},"outcome":{{"kind":"VALUE","value":1.50}},"ended_at":"2026-12-09T10:30:00.000000Z","end_request":{{"kind":"REQUESTED","window_ends_at":"2026-12-09T10:30:00.000000Z"}}}}"#
    );
    assert_eq!(text(&resolved, None), expected);
    let cancelled = run_end(RunEndKind::Cancelled, None, plain("{}"));
    let parsed: serde_json::Value =
        serde_json::from_str(&text(&cancelled, None)).expect("JSON text");
    assert_eq!(parsed["end_kind"], "CANCELLED");
    assert_eq!(parsed["outcome"], serde_json::json!({"kind": "NONE"}));
}

#[test]
fn a_run_end_text_names_the_form_of_the_run_for_each_form() {
    for (form, named) in [
        (RunForm::DurableFunction, "DURABLE_FUNCTION"),
        (RunForm::Graph, "GRAPH"),
    ] {
        let resolved = match run_end(RunEndKind::Completed, None, plain("{}")) {
            ResolvedEndHookInput::Run(run) => {
                ResolvedEndHookInput::Run(ResolvedRunEnd { form, ..run })
            }
            step @ (ResolvedEndHookInput::Step(_) | ResolvedEndHookInput::RefusedStep(_)) => {
                panic!("a run end was built: {step:?}")
            }
        };
        let parsed: serde_json::Value =
            serde_json::from_str(&text(&resolved, None)).expect("JSON text");
        assert_eq!(parsed["form"], named);
    }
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
fn a_step_end_text_names_the_step_its_state_its_cause_its_work_its_outcome_and_its_end_time() {
    let (_, run, task) = ids();
    let succeeded = step_end(
        ResolvedStepState::Succeeded,
        ResolvedStepOutcome::Succeeded {
            stored_envelope: Some(plain(r#""ok""#)),
        },
    );
    let expected = format!(
        r#"{{"end_hook_input":2,"subject":"STEP_END","run_id":"{run}","step_seq":4,"step_state":"SUCCEEDED","end_cause":{{"kind":"NONE"}},"work":{{"kind":"TASK_RUN","id":"{task}","superseded_attempts":2}},"input":[1,2],"outcome":{{"kind":"VALUE","value":"ok"}},"ended_at":"2026-12-09T10:30:00.000000Z"}}"#
    );
    assert_eq!(text(&succeeded, None), expected);
    for (state, name) in [
        (ResolvedStepState::Cancelled, "CANCELLED"),
        (ResolvedStepState::KeptRunning, "KEPT_RUNNING"),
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
        Ok(Err(EndHookInputTextError::ValueNotDecoded {
            value: EndHookInputValue::Input,
            ..
        }))
    ));
    let erased_result = run_end(RunEndKind::Completed, Some(shifted("1")), shifted("{}"));
    assert!(matches!(
        end_hook_input_text(&erased_result, Some(&ShiftCodec)),
        Ok(Err(EndHookInputTextError::ValueErased {
            value: EndHookInputValue::Result,
            ..
        }))
    ));
}

/// A stored end that its writers never write (a value on a cancelled end, an
/// outcome with no envelope, an error that is no envelope) builds no text and
/// is refused with its run or its step.
#[test]
fn a_stored_end_that_breaks_its_contract_is_refused_with_its_run_or_step() {
    let (_, run, _) = ids();
    let no_envelope = step_end(
        ResolvedStepState::Succeeded,
        ResolvedStepOutcome::Succeeded {
            stored_envelope: None,
        },
    );
    for (resolved, refusal) in [
        (
            run_end(RunEndKind::Cancelled, Some(plain("1")), plain("{}")),
            format!(
                "workflow run {run} breaks its contract: it ended CANCELLED with a stored result \
                 or error"
            ),
        ),
        (
            no_envelope,
            format!("the outcome of step 4 of workflow run {run} has no envelope"),
        ),
    ] {
        let refused = end_hook_input_text(&resolved, None).expect_err("a broken end");
        assert_eq!(refused.to_string(), refusal);
    }
    let no_error = run_end(RunEndKind::Failed, Some(b"{".to_vec()), plain("{}"));
    let refused = end_hook_input_text(&no_error, None).expect_err("a broken error");
    assert_eq!(
        refused.subject(),
        format!("the stored error of workflow run {run}")
    );
}

/// Each end cause with the `end_cause` member that the text writes for it.
fn causes_and_members() -> Vec<(ResolvedEndCause, serde_json::Value)> {
    let mut causes = vec![
        (
            ResolvedEndCause::NoCause,
            serde_json::json!({"kind": "NONE"}),
        ),
        (
            ResolvedEndCause::StoredError,
            serde_json::json!({"kind": "STORED_ERROR"}),
        ),
        (
            ResolvedEndCause::FailedByCommand {
                issuer: FailCommandIssuer::Operator,
                reason: r#"a "quoted" reason"#.to_owned(),
            },
            serde_json::json!({
                "kind": "WORKFLOW_FAILURE", "code": "FAILED_BY_OPERATOR",
                "reason": r#"a "quoted" reason"#
            }),
        ),
        (
            ResolvedEndCause::FailedByCommand {
                issuer: FailCommandIssuer::Run,
                reason: "from the run".to_owned(),
            },
            serde_json::json!({
                "kind": "WORKFLOW_FAILURE", "code": "FAILED_BY_RUN", "reason": "from the run"
            }),
        ),
    ];
    for cancel in CancelCause::ALL {
        let member = serde_json::json!({"kind": "CANCEL", "code": cancel.as_str()});
        causes.push((ResolvedEndCause::Cancel(cancel), member));
    }
    for deadline in DeadlineCause::ALL {
        let member = serde_json::json!({"kind": "DEADLINE", "code": deadline.as_str()});
        causes.push((ResolvedEndCause::Deadline(deadline), member));
    }
    causes
}

#[test]
fn each_end_cause_is_written_in_the_text_of_a_run_end_and_of_a_step_end() {
    let causes = causes_and_members();
    assert_eq!(
        causes.len(),
        4 + CancelCause::ALL.len() + DeadlineCause::ALL.len()
    );
    for (cause, member) in causes {
        let run = run_end_with(RunEndKind::Failed, cause.clone(), None, plain("{}"));
        let parsed: serde_json::Value = serde_json::from_str(&text(&run, None)).expect("JSON text");
        assert_eq!(parsed["end_cause"], member, "run end, {cause:?}");
        let step = step_end_with(
            ResolvedStepState::Failed,
            ResolvedStepEndCause::WorkEnded(cause.clone()),
            ResolvedStepOutcome::NoOutcomeRow,
        );
        let parsed: serde_json::Value =
            serde_json::from_str(&text(&step, None)).expect("JSON text");
        assert_eq!(parsed["end_cause"], member, "step end, {cause:?}");
    }
    let released = step_end_with(
        ResolvedStepState::KeptRunning,
        ResolvedStepEndCause::ChildKeptRunning,
        ResolvedStepOutcome::NoOutcomeRow,
    );
    let parsed: serde_json::Value =
        serde_json::from_str(&text(&released, None)).expect("JSON text");
    assert_eq!(
        parsed["end_cause"],
        serde_json::json!({"kind": "CHILD_KEPT_RUNNING"})
    );
}

/// `end` with the end `inner` as its input: the end of a run that is itself
/// a hook run.
fn hook_run_end(end: ResolvedEndHookInput, inner: ResolvedEndHookInput) -> ResolvedEndHookInput {
    match end {
        ResolvedEndHookInput::Run(run) => ResolvedEndHookInput::Run(ResolvedRunEnd {
            input: ResolvedRunInput::EndHookInput(Box::new(inner)),
            ..run
        }),
        step @ (ResolvedEndHookInput::Step(_) | ResolvedEndHookInput::RefusedStep(_)) => {
            panic!("a step end has no run input: {step:?}")
        }
    }
}

#[test]
fn the_run_end_of_a_hook_run_holds_its_subjects_end_hook_input_text_as_its_input() {
    let step = step_end(
        ResolvedStepState::Succeeded,
        ResolvedStepOutcome::Succeeded {
            stored_envelope: Some(plain("5")),
        },
    );
    let middle = hook_run_end(
        run_end(RunEndKind::Completed, Some(plain("8")), plain("0")),
        step.clone(),
    );
    let outer = hook_run_end(
        run_end(RunEndKind::Failed, None, plain("0")),
        middle.clone(),
    );
    let parsed: serde_json::Value = serde_json::from_str(&text(&outer, None)).expect("JSON text");
    let middle_text: serde_json::Value =
        serde_json::from_str(&text(&middle, None)).expect("JSON text");
    let step_text: serde_json::Value = serde_json::from_str(&text(&step, None)).expect("JSON text");
    assert_eq!(parsed["end_kind"], "FAILED");
    assert_eq!(parsed["input"], middle_text, "the subject's own input text");
    assert_eq!(parsed["input"]["input"], step_text, "two levels down");
    assert_eq!(
        parsed["input"]["outcome"],
        serde_json::json!({"kind": "VALUE", "value": 8})
    );
}
