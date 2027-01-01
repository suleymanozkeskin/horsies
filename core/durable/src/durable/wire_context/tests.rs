//! The context wire without a database: the closed call set, the derived
//! metadata bound, the choice texts, and the reading of call members.

use serde_json::{json, Value};
use uuid::Uuid;

use super::calls::{CALL_TAG, CONTEXT_CALL_SCHEMAS};
use super::members::{RunEndKindWire, TaskRunStateWire, WorkflowRunStateWire};
use super::request_members::{StepDatumWire, TraceWire};
use super::requests::{
    ChildCall, PublishCall, SendCall, SignalCall, SignalOrStartCall, StartStepsCall, TaskStepCall,
    WaitAllCall, WaitFirstCall,
};
use super::scalars::ReadArguments;
use super::CONTEXT_WIRE_META_MAXIMUM;
use crate::durable::DurableTaskBatch;
use perennial_core_model::catalog::{
    InvalidCallCode, RunEndKind, TaskRunStateCode, WorkflowRunState,
};
use perennial_core_model::core::defaults::{TRACE_CARRIER_MAXIMUM, WAIT_MEMBER_MAXIMUM};
use perennial_core_model::refusal::CallField;
use perennial_core_model::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause, ValueArea};
use perennial_core_model::wire::shape::{WireType, WireVariant};
use perennial_core_model::wire::write::WireOut;

/// The bound of the metadata of a context call, as the schema derives it
/// today. A changed bound of any call member changes it: this test then shows
/// the new number.
const PINNED_CONTEXT_WIRE_META_MAXIMUM: usize = 92_910_527;

/// The most bytes of the metadata of a call of `schema` alone. Test only: it
/// leaks one variant to give the shape its static slice.
fn meta_bytes_of(
    name: &'static str,
    members: &'static [perennial_core_model::wire::shape::WireField],
) -> usize {
    let variants: &'static [WireVariant] = Box::leak(Box::new([WireVariant {
        tag: name,
        fields: members,
    }]));
    WireType::Tagged {
        tag: CALL_TAG,
        variants,
    }
    .max_json_bytes()
}

#[test]
fn every_call_of_the_closed_set_has_one_schema_with_a_unique_name() {
    let names: Vec<&str> = CONTEXT_CALL_SCHEMAS
        .iter()
        .map(|schema| schema.name)
        .collect();
    assert_eq!(
        names,
        vec![
            "run_step",
            "start_step",
            "start_steps",
            "await_step",
            "run_inline_step",
            "run_database_step",
            "step_statement",
            "run_child",
            "start_child",
            "sleep",
            "stop_steps",
            "record_begin",
            "record_finish",
            "patch_applies",
            "now",
            "new_id",
            "publish",
            "send",
            "start",
            "signal",
            "signal_or_start",
            "reply",
            "request_end",
            "command_workflow_run",
            "cancel_task_run",
            "read_other_run",
            "wait_first",
            "wait_all",
        ]
    );
    let mut unique = names.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), names.len());
}

#[test]
fn the_metadata_bound_is_the_widest_call_and_a_wait_all_is_the_widest() {
    let widest = CONTEXT_CALL_SCHEMAS
        .iter()
        .map(|schema| (meta_bytes_of(schema.name, schema.members), schema.name))
        .max()
        .expect("the set has calls");
    assert_eq!(widest.0, CONTEXT_WIRE_META_MAXIMUM);
    assert_eq!(widest.1, "wait_all");
    assert_eq!(
        CONTEXT_WIRE_META_MAXIMUM, PINNED_CONTEXT_WIRE_META_MAXIMUM,
        "the derived bound changed: pin the new value"
    );
}

#[test]
fn a_wait_all_of_the_most_members_with_escaped_texts_fits_the_metadata_bound() {
    let control_text: String = "\u{1}".repeat(255);
    let member = json!({
        "kind": "signal",
        "arrival": {
            "kind": "declared",
            "name": control_text,
            "match_key": {"declared": "REQUIRED", "key": control_text},
        },
    });
    let early = json!({
        "kind": "declared",
        "name": control_text,
        "match_key": {"declared": "REQUIRED", "key": control_text},
    });
    let meta = json!({
        "call": "wait_all",
        "members": vec![member; WAIT_MEMBER_MAXIMUM],
        "early": vec![early; WAIT_MEMBER_MAXIMUM],
        "until": {"kind": "bound", "target": {"kind": "after_duration", "duration_micros": 1}},
    });
    let bytes = serde_json::to_vec(&meta).expect("the metadata writes");
    assert!(
        bytes.len() <= CONTEXT_WIRE_META_MAXIMUM,
        "{} bytes are above {CONTEXT_WIRE_META_MAXIMUM}",
        bytes.len()
    );
}

#[test]
fn the_state_choices_use_the_texts_of_their_catalogs() {
    let workflow: Vec<&str> = WorkflowRunState::ALL
        .iter()
        .map(|state| state.as_str())
        .collect();
    let wire: Vec<&str> = WorkflowRunState::ALL
        .iter()
        .map(|state| WorkflowRunStateWire::TEXTS[WorkflowRunStateWire::from(*state) as usize])
        .collect();
    assert_eq!(wire, workflow);
    let task: Vec<&str> = TaskRunStateCode::ALL
        .iter()
        .map(|state| state.as_str())
        .collect();
    let task_wire: Vec<&str> = TaskRunStateCode::ALL
        .iter()
        .map(|state| TaskRunStateWire::TEXTS[TaskRunStateWire::from(*state) as usize])
        .collect();
    assert_eq!(task_wire, task);
    let ends: Vec<&str> = RunEndKind::ALL.iter().map(|end| end.as_str()).collect();
    let ends_wire: Vec<&str> = RunEndKind::ALL
        .iter()
        .map(|end| RunEndKindWire::TEXTS[RunEndKindWire::from(*end) as usize])
        .collect();
    assert_eq!(ends_wire, ends);
}

/// Reads `members` as the record `R`, with the value area `values`.
fn read_record<R: ReadWire>(members: &Value, values: &[u8]) -> Result<R, ReadFailure> {
    R::read(&Reader::root(members, ValueArea::new(values)))
}

#[test]
fn a_member_that_the_call_lacks_is_a_shape_failure_with_its_path() {
    let mut out = WireOut::new();
    let value = out.slot(b"\"s\"");
    let members = json!({"name": "status", "plain_value": value, "colour": "red"});
    let failure = read_record::<PublishCall>(&members, &out.into_values())
        .expect_err("an unknown member is refused");
    match failure {
        ReadFailure::Shape(shape) => {
            assert_eq!(shape.path, "args.colour");
            assert_eq!(shape.cause, ShapeCause::MemberUnknown);
        }
        ReadFailure::Value(value) => panic!("a shape failure was expected, got {value:?}"),
    }
}

#[test]
fn a_task_step_call_has_no_max_attempts_member_and_the_old_form_is_refused_at_it() {
    assert!(!TaskStepCall::NAMES.contains(&"max_attempts"));
    let mut out = WireOut::new();
    let input = out.slot(b"1");
    let members = json!({
        "task_name": "t",
        "plain_input": {"kind": "json", "value": input},
        "max_attempts": 1,
        "end_hooks": [],
    });
    let failure = read_record::<TaskStepCall>(&members, &out.into_values())
        .expect_err("the old form with max_attempts is refused");
    match failure {
        ReadFailure::Shape(shape) => {
            assert_eq!(shape.path, "args.max_attempts");
            assert_eq!(shape.cause, ShapeCause::MemberUnknown);
        }
        ReadFailure::Value(value) => panic!("a shape failure was expected, got {value:?}"),
    }
}

#[test]
fn a_name_over_its_bound_is_a_value_refusal_and_not_a_shape_failure() {
    let mut out = WireOut::new();
    let input = out.slot(b"1");
    let members = json!({
        "task_name": "t".repeat(256),
        "plain_input": {"kind": "json", "value": input},
        "end_hooks": [],
    });
    let failure = read_record::<TaskStepCall>(&members, &out.into_values())
        .expect_err("a long name is refused");
    match failure {
        ReadFailure::Value(value) => {
            assert_eq!(value.code, InvalidCallCode::TextSizeOutOfRange);
            assert!(
                value.detail.starts_with("args.task_name"),
                "{}",
                value.detail
            );
        }
        ReadFailure::Shape(shape) => panic!("a value refusal was expected, got {shape:?}"),
    }
}

#[test]
fn a_raw_bytes_parameter_is_read_as_bytes_and_never_parsed() {
    let raw: &[u8] = &[0xff, 0x00, b'{', 0xfe];
    let mut out = WireOut::new();
    let slot = out.slot(raw);
    let datum =
        read_record::<StepDatumWire>(&json!({"kind": "bytes", "value": slot}), &out.into_values())
            .expect("raw bytes read");
    let StepDatumWire::Bytes { value } = datum else {
        panic!("a bytes parameter was expected, got {datum:?}");
    };
    assert_eq!(value.0, raw);
}

#[test]
fn a_user_value_slot_that_is_not_json_is_a_value_refusal() {
    let mut out = WireOut::new();
    let value = out.slot(b"{not json");
    let members = json!({"name": "status", "plain_value": value});
    let failure = read_record::<PublishCall>(&members, &out.into_values())
        .expect_err("a value that is not JSON is refused");
    match failure {
        ReadFailure::Value(value) => assert_eq!(value.code, InvalidCallCode::InputNotJson),
        ReadFailure::Shape(shape) => panic!("a value refusal was expected, got {shape:?}"),
    }
}

fn refused_field<R: ReadArguments>(members: &Value, values: &[u8]) -> Option<CallField> {
    let root = Reader::root(members, ValueArea::new(values));
    match R::read_arguments(&root) {
        Err(ReadFailure::Value(refused)) => refused.field,
        Err(ReadFailure::Shape(shape)) => panic!("a value refusal was expected, got {shape:?}"),
        Ok(_) => panic!("the call was expected to refuse a value"),
    }
}

#[test]
fn a_value_refused_in_a_member_that_states_an_argument_names_that_argument() {
    let mut out = WireOut::new();
    let value = out.slot(b"{not json");
    let members = json!({"name": "status", "plain_value": value});
    assert_eq!(
        refused_field::<PublishCall>(&members, &out.into_values()),
        Some(CallField::Value)
    );
    let mut out = WireOut::new();
    let value = out.slot(b"1");
    let members = json!({"name": "n".repeat(256), "plain_value": value});
    assert_eq!(
        refused_field::<PublishCall>(&members, &out.into_values()),
        Some(CallField::Published)
    );
}

/// The reason of a command that a durable function gives is checked as the one
/// of an app call: a NUL never reaches a statement of the wake-up.
/// The refusal of the call `R`: its code and its argument.
fn refused_value<R: ReadArguments>(
    members: &Value,
    values: &[u8],
) -> (InvalidCallCode, Option<CallField>) {
    match R::read_arguments(&Reader::root(members, ValueArea::new(values))) {
        Err(ReadFailure::Value(refused)) => (refused.code, refused.field),
        Err(ReadFailure::Shape(shape)) => panic!("a value refusal was expected, got {shape:?}"),
        Ok(_) => panic!("the call was expected to refuse a value"),
    }
}

/// Every call of a durable body that names a signal compares the match key with
/// the declaration of the signal.
#[test]
fn a_signal_or_a_wait_of_the_wrong_match_key_form_is_refused_with_the_code_of_its_cause() {
    let until =
        json!({"kind": "bound", "target": {"kind": "after_duration", "duration_micros": 1}});
    for (match_key, code) in [
        (
            json!({"declared": "REQUIRED", "key": null}),
            InvalidCallCode::SignalMatchKeyMissing,
        ),
        (
            json!({"declared": "NOT_TAKEN", "key": "order-7"}),
            InvalidCallCode::SignalMatchKeyNotTaken,
        ),
    ] {
        let mut out = WireOut::new();
        let payload = out.slot(b"{}");
        let values = out.into_values();
        let signal = json!({
            "target": {
                "workflow_run_id": Uuid::from_u128(1).to_string(),
                "retention": {"kind": "not_known"},
            },
            "expected": {"definition": {"kind": "not_known"}, "form": "DURABLE_FUNCTION"},
            "signal_name": "approval",
            "payload": payload,
            "match_key": match_key,
            "dedup": {"kind": "by_request_id"},
            "request_id": Uuid::from_u128(2).to_string(),
        });
        assert_eq!(
            refused_value::<SignalCall>(&signal, &values),
            (code, Some(CallField::MatchKey))
        );
        let arrival = json!({"kind": "declared", "name": "approval", "match_key": match_key});
        let wait_first = json!({
            "members": [{"kind": "signal", "arrival": arrival}],
            "until": until,
            "others": "LET_RUN",
        });
        assert_eq!(
            refused_value::<WaitFirstCall>(&wait_first, &[]),
            (code, Some(CallField::Members))
        );
        let wait_all = json!({"members": [], "early": [arrival], "until": until});
        assert_eq!(refused_value::<WaitAllCall>(&wait_all, &[]).0, code);
    }
}

#[test]
fn a_recorded_task_cancel_with_a_nul_in_its_reason_is_refused_on_the_reason() {
    let out = WireOut::new();
    let members = json!({
        "target": {
            "task_run_id": uuid::Uuid::from_u128(1).to_string(),
            "retention": {"kind": "days", "days": 14},
        },
        "expected": {"kind": "not_known"},
        "scope": "ONLY_IF_NOT_RUNNING",
        "reason": "import failed: \u{0}",
    });
    assert_eq!(
        refused_field::<super::requests::CancelTaskCall>(&members, &out.into_values()),
        Some(CallField::Reason)
    );
}

#[test]
fn a_value_refused_in_a_member_that_the_engine_writes_names_no_argument() {
    let out = WireOut::new();
    let members = json!({
        "task_run_id": null,
        "task_name": "t",
        "queue_override": null,
        "queue_priority": 50,
        "max_attempts": 32_768,
    });
    assert_eq!(
        refused_field::<SendCall>(&members, &out.into_values()),
        None
    );
}

#[test]
fn a_limit_key_that_is_not_a_canonical_key_text_is_refused_as_input_refused() {
    for raw in [
        b"null".as_slice(),
        b"1.5".as_slice(),
        b"true".as_slice(),
        b"[1]".as_slice(),
        b"9223372036854775808".as_slice(),
        b"{not json".as_slice(),
    ] {
        let mut out = WireOut::new();
        let input = out.slot(b"1");
        let key = out.slot(raw);
        let members = json!({
            "task_name": "t",
            "plain_input": {"kind": "json", "value": input},
            "max_attempts": 1,
            "limit_key": key,
            "end_hooks": [],
        });
        assert_eq!(
            refused_field::<TaskStepCall>(&members, &out.into_values()),
            Some(CallField::Input),
            "{raw:?}"
        );
    }
    let mut out = WireOut::new();
    let input = out.slot(b"{}");
    let key = out.slot(b"null");
    let members = json!({
        "workflow_name": "w",
        "plain_input": {"kind": "json", "value": input},
        "when_parent_ends": "CANCEL",
        "limit_key": key,
        "end_hooks": [],
    });
    assert_eq!(
        refused_field::<ChildCall>(&members, &out.into_values()),
        Some(CallField::Input)
    );
}

#[test]
fn a_value_refused_in_the_start_of_a_signal_or_start_names_the_argument_of_the_start() {
    let mut out = WireOut::new();
    let bad_input = out.slot(b"{not json");
    let payload = out.slot(b"1");
    let start = json!({
        "workflow_run_id": null,
        "workflow_name": "w",
        "version": null,
        "priority_override": null,
        "retention": {"kind": "days", "days": 14},
        "plain_input": bad_input,
        "due": {"kind": "now"},
        "deadline": {"kind": "none"},
        "once": null,
        "run_limit": null,
        "trace": null,
        "started_at": null,
    });
    let members = json!({
        "start": start,
        "signal_name": "s",
        "payload": payload,
        "match_key": {"declared": "NOT_TAKEN", "key": null},
        "dedup": {"kind": "none"},
    });
    assert_eq!(
        refused_field::<SignalOrStartCall>(&members, &out.into_values()),
        Some(CallField::Input)
    );
}

#[test]
fn a_priority_outside_one_to_one_hundred_of_a_task_step_is_refused_and_never_clamped() {
    for priority in [0, 101, -3] {
        let mut out = WireOut::new();
        let input = out.slot(b"1");
        let members = json!({
            "task_name": "t",
            "plain_input": {"kind": "json", "value": input},
            "priority_override": priority,
            "end_hooks": [],
        });
        assert_eq!(
            refused_field::<TaskStepCall>(&members, &out.into_values()),
            Some(CallField::Priority),
            "priority {priority}"
        );
    }
    let mut out = WireOut::new();
    let input = out.slot(b"1");
    let members = json!({
        "task_name": "t",
        "plain_input": {"kind": "json", "value": input},
        "priority_override": 100,
        "end_hooks": [],
    });
    let values = out.into_values();
    let root = Reader::root(&members, ValueArea::new(&values));
    assert!(TaskStepCall::read_arguments(&root).is_ok());
}

#[test]
fn a_priority_outside_one_to_one_hundred_of_a_child_run_is_refused() {
    let mut out = WireOut::new();
    let input = out.slot(b"1");
    let members = json!({
        "workflow_name": "w",
        "version": null,
        "plain_input": {"kind": "json", "value": input},
        "priority_override": 0,
        "when_parent_ends": "CANCEL",
        "limit_key": null,
        "end_hooks": [],
    });
    assert_eq!(
        refused_field::<ChildCall>(&members, &out.into_values()),
        Some(CallField::Priority)
    );
}

/// The longest window of a key in a body is the longest one of an app call.
#[test]
fn a_key_window_of_a_recorded_call_has_the_bound_of_an_app_call() {
    use crate::durable::wire_context::request_members::OnceWire;
    use perennial_core_model::core::task::SendOnce;
    use perennial_core_model::wire::shape::JSON_INTEGER_MAXIMUM;

    let read = |micros: i64| {
        let keep = json!({"kind": "after_end", "micros": micros.to_string()});
        read_record::<OnceWire>(&json!({"key": "k", "keep": keep}), &[])
    };
    let longest: SendOnce = read(JSON_INTEGER_MAXIMUM)
        .expect("the longest window")
        .into();
    assert_eq!(
        longest.keep_micros,
        Some(JSON_INTEGER_MAXIMUM.unsigned_abs())
    );
    assert!(read(JSON_INTEGER_MAXIMUM + 1).is_err());
}

#[test]
fn a_child_call_reads_its_optional_deadline_into_a_durable_child_request() {
    use std::time::Duration;

    use crate::durable::DurableChildRequest;
    use perennial_core_store::workflow_engine::start::ChildRunDeadline;

    let mut out = WireOut::new();
    let input = out.slot(b"{}");
    let members = json!({
        "workflow_name": "child.flow",
        "plain_input": {"kind": "json", "value": input},
        "when_parent_ends": "CANCEL",
        "end_hooks": [],
        "deadline": {"kind": "after_due", "duration": 45_000_000},
    });
    let call = read_record::<ChildCall>(&members, &out.into_values()).expect("child call");
    let req: DurableChildRequest = call.into();
    assert_eq!(
        req.deadline,
        ChildRunDeadline::AfterDue(Duration::from_secs(45))
    );

    let mut out = WireOut::new();
    let input = out.slot(b"{}");
    let members_none = json!({
        "workflow_name": "child.flow",
        "plain_input": {"kind": "json", "value": input},
        "when_parent_ends": "CANCEL",
        "end_hooks": [],
        "deadline": {"kind": "no_deadline"},
    });
    let call_none = read_record::<ChildCall>(&members_none, &out.into_values())
        .expect("no-deadline child call");
    let req_none: DurableChildRequest = call_none.into();
    assert_eq!(req_none.deadline, ChildRunDeadline::NoDeadline);

    let mut out = WireOut::new();
    let input = out.slot(b"{}");
    let members_default = json!({
        "workflow_name": "child.flow",
        "plain_input": {"kind": "json", "value": input},
        "when_parent_ends": "CANCEL",
        "end_hooks": [],
    });
    let call_default =
        read_record::<ChildCall>(&members_default, &out.into_values()).expect("default child call");
    let req_default: DurableChildRequest = call_default.into();
    assert_eq!(req_default.deadline, ChildRunDeadline::OfVersion);

    // A child deadline names no instant.
    let mut out = WireOut::new();
    let input = out.slot(b"{}");
    let members_at = json!({
        "workflow_name": "child.flow",
        "plain_input": {"kind": "json", "value": input},
        "when_parent_ends": "CANCEL",
        "end_hooks": [],
        "deadline": {"kind": "at", "instant": 1_000_000},
    });
    assert!(read_record::<ChildCall>(&members_at, &out.into_values()).is_err());
}

fn sample_public_workflow_state(
    wf_id: uuid::Uuid,
    ts: chrono::DateTime<chrono::Utc>,
) -> perennial_core_store::broker::public_state::PublicWorkflowRunState {
    use perennial_core_model::catalog::{LimitPlace, WorkflowRunStateCode};
    use perennial_core_model::core::declarations::WorkflowForm;
    use perennial_core_store::broker::public_state::{
        PublicRunOrigin, PublicWorkflowRunEnd, PublicWorkflowRunFacts, PublicWorkflowRunState,
    };
    use perennial_core_store::history::reads::detail::DecodedValue;
    PublicWorkflowRunState {
        run: PublicWorkflowRunFacts {
            workflow_run_id: wf_id,
            root_workflow_run_id: wf_id,
            workflow_name: "wf.full".to_owned(),
            version: 2,
            form: WorkflowForm::DurableFunction,
            origin: PublicRunOrigin::SentByCaller,
            idempotency_key: None,
            depth: 0,
            state: WorkflowRunState::Completed,
            state_code: WorkflowRunStateCode::Ended,
            allowed_commands: Vec::new(),
            end_kind: Some(RunEndKind::Completed),
            limit_place: LimitPlace::NoRunLimit,
            build_stage: None,
            segment: Some(1),
            segment_first_seq: Some(0),
            open_steps: 0,
            failed_steps: 0,
            pause_reason: None,
            pause_event_seq: None,
            quarantine: None,
            pending_version: None,
            end_requested_at: None,
            intended_end: None,
            ending_task_policy: None,
            trace_id: None,
            started_at: ts,
            due_at: ts,
            ended_at: Some(ts),
            ending_started_at: None,
            deadline: None,
            end_window_ends_at: None,
            wake_up_began_at: None,
            wake_up_worker_id: None,
            wake_up_crash_count: 0,
            wake_up_suspect_count: 0,
        },
        live_wake_up: None,
        end: Some(PublicWorkflowRunEnd::Completed {
            value: Some(DecodedValue::Decoded(b"{\"ok\":true}".to_vec())),
            ended_at: ts,
        }),
    }
}

fn sample_public_task_state(
    task_id: uuid::Uuid,
    ts: chrono::DateTime<chrono::Utc>,
) -> perennial_core_store::broker::public_state::PublicTaskRunState {
    use perennial_core_model::catalog::LimitPlace;
    use perennial_core_model::core::task::info::{InvocationKind, TaskRunOrigin};
    use perennial_core_store::broker::public_state::{
        OperationKey, PublicRunOrigin, PublicTaskRunEnd, PublicTaskRunFacts,
        PublicTaskRunLifecycle, PublicTaskRunState,
    };
    use perennial_core_store::history::reads::detail::{DecodedValue, RunQueue};
    PublicTaskRunState {
        run: PublicTaskRunFacts {
            task_run_id: task_id,
            task_name: "t.full".to_owned(),
            queue: RunQueue::Named("default".to_owned()),
            operation_key: OperationKey::of_chain_root(task_id),
            idempotency_key: None,
            priority: 50,
            max_attempts: 1,
            origin: PublicRunOrigin::SentByCaller,
            invocation: InvocationKind::Queued,
            trace_id: None,
            sent_at: ts,
            due_at: ts,
            deadline: None,
            deadline_scope: None,
        },
        state: PublicTaskRunLifecycle::Ended(Box::new(PublicTaskRunEnd {
            task_run_id: task_id,
            origin: TaskRunOrigin::Send,
            outcome: RunEndKind::Completed,
            ended_by: perennial_core_model::catalog::EndedBy::Worker,
            ended_at: ts,
            final_attempt: Some(1),
            claims: Some(1),
            worker_id: Some(7),
            claimed_at: Some(ts),
            began_at: Some(ts),
            ended_how: None,
            exit_kind: None,
            exit_value: None,
            cause: perennial_core_store::feed::event::TaskRunEndCause::NoCause,
            error_code: None,
            error_message: None,
            result: Some(DecodedValue::Decoded(b"42".to_vec())),
            error_data: None,
        })),
        limit_place: LimitPlace::NoRunLimit,
    }
}

#[test]
fn recorded_read_and_observed_state_wire_emit_full_public_state() {
    use chrono::DateTime;
    use uuid::Uuid;

    use super::wait_answers::{ObservedFactWire, RecordedReadWire};
    use crate::durable::recorded_calls::RecordedRead;
    use perennial_core_model::wire::write::WriteWire;
    use perennial_core_store::workflow_engine::change_waiters::ObservedFact;

    let ts = DateTime::from_timestamp_micros(1_700_000_000_123_456).expect("ts");
    let wf_state = sample_public_workflow_state(Uuid::from_u128(11), ts);
    let task_state = sample_public_task_state(Uuid::from_u128(22), ts);
    let mut out = WireOut::new();

    let read_wf = RecordedReadWire::from(RecordedRead::WorkflowState {
        state: Box::new(wf_state.clone()),
    })
    .write(&mut out);
    assert_eq!(read_wf["kind"], "workflow_state");
    assert_eq!(read_wf["state"]["run"]["workflow_name"], "wf.full");
    assert_eq!(read_wf["state"]["end"]["kind"], "completed");

    let read_task = RecordedReadWire::from(RecordedRead::TaskState {
        state: Box::new(task_state),
    })
    .write(&mut out);
    assert_eq!(read_task["kind"], "task_state");
    assert_eq!(read_task["state"]["run"]["task_name"], "t.full");

    let obs_state = ObservedFactWire::from(ObservedFact::WorkflowState {
        state: Box::new(wf_state),
        state_change_seq: 4,
    })
    .write(&mut out);
    assert_eq!(obs_state["kind"], "workflow_state");
    assert_eq!(obs_state["state"]["run"]["workflow_name"], "wf.full");
    assert_eq!(obs_state["state_change_seq"], 4);
}

#[test]
fn a_published_fact_and_a_refused_read_or_signal_carry_what_a_client_needs_for_its_next_call() {
    use super::answers::SignalRefusalWire;
    use super::members::ReadRefusalWire;
    use super::wait_answers::ObservedFactWire;
    use crate::durable::recorded_calls::RecordedReadRefusal;
    use perennial_core_model::core::value_codec::{CodecRole, CodecRoot};
    use perennial_core_model::refusal::RegisteredName;
    use perennial_core_model::wire::write::WriteWire;
    use perennial_core_store::workflow_engine::change_waiters::ObservedFact;
    use perennial_core_store::workflow_engine::signals::SignalRefusal;
    use uuid::Uuid;
    let mut out = WireOut::new();
    let workflow = ObservedFactWire::from(ObservedFact::WorkflowPublished {
        step_seq: 3,
        publish_count: 2,
        value_name_id: 41,
        stored_value: b"w".to_vec(),
        codec_role: CodecRole::SignalPayload,
        codec_root: Uuid::from_u128(1),
    })
    .write(&mut out);
    assert_eq!(workflow["kind"], "workflow_published");
    assert_eq!(workflow["value_name_id"], 41);
    assert_eq!(workflow["codec_role"], "SIGNAL_PAYLOAD");
    let task = ObservedFactWire::from(ObservedFact::TaskPublished {
        publish_count: 5,
        value_name_id: 42,
        stored_value: b"t".to_vec(),
        codec_root: CodecRoot::workflow_run(Uuid::from_u128(2)),
    })
    .write(&mut out);
    assert_eq!(task["value_name_id"], 42);
    assert_eq!(task["codec_root"]["kind"], "workflow_run");

    let found = || RegisteredName::new("wf.other".to_owned()).expect("a name");
    let read =
        ReadRefusalWire::from(RecordedReadRefusal::RunOfAnotherDefinition { found: found() })
            .write(&mut out);
    assert_eq!(read["kind"], "run_of_another_definition");
    assert_eq!(read["found"], "wf.other");
    let absent = ReadRefusalWire::from(RecordedReadRefusal::RunNotFound).write(&mut out);
    assert_eq!(absent["kind"], "run_not_found");
    let signal = SignalRefusalWire::from(SignalRefusal::RunOfAnotherDefinition { found: found() })
        .write(&mut out);
    assert_eq!(signal["kind"], "run_of_another_definition");
    assert_eq!(signal["found"], "wf.other");
}

#[test]
fn a_command_and_an_end_request_refused_by_a_graph_run_name_the_graph() {
    use super::wait_answers::{CommandRefusalWire, EndRequestRefusalWire};
    use perennial_core_model::refusal::RegisteredName;
    use perennial_core_model::wire::write::WriteWire;
    use perennial_core_store::workflow_engine::lifecycle::CommandRefusal;
    use perennial_core_store::workflow_engine::signals::EndRequestRefusal;

    let found = || RegisteredName::new("wf.graph".to_owned()).expect("a name");
    let mut out = WireOut::new();
    let command =
        CommandRefusalWire::from(CommandRefusal::RunOfAnotherDefinition { found: found() })
            .write(&mut out);
    assert_eq!(command["kind"], "run_of_another_definition");
    assert_eq!(command["found"], "wf.graph");
    let end_request =
        EndRequestRefusalWire::from(EndRequestRefusal::RunOfAnotherDefinition { found: found() })
            .write(&mut out);
    assert_eq!(end_request["kind"], "run_of_another_definition");
    assert_eq!(end_request["found"], "wf.graph");
}

#[test]
fn observed_ended_fact_and_step_outcome_wire_emit_ended_at_and_causes() {
    use chrono::DateTime;
    use uuid::Uuid;

    use super::members::StepOutcomeWire;
    use super::wait_answers::ObservedFactWire;
    use crate::durable::DurableStepOutcome;
    use perennial_core_model::catalog::{CancelCause, DeadlineCause};
    use perennial_core_model::wire::write::WriteWire;
    use perennial_core_store::workflow_engine::change_waiters::{ObservedFact, TaskEndOutcome};

    let ts = DateTime::from_timestamp_micros(1_700_000_000_123_456).expect("ts");
    let mut out = WireOut::new();

    let obs_wf_end = ObservedFactWire::from(ObservedFact::WorkflowEnded {
        state: WorkflowRunState::Cancelled,
        ended_at: ts,
        cancel_cause: Some(CancelCause::CancelledByRun),
        deadline_cause: None,
        failure: None,
        stored_result: None,
        codec_root: Uuid::from_u128(11),
    })
    .write(&mut out);
    assert_eq!(obs_wf_end["ended_at"], ts.timestamp_micros());
    assert_eq!(obs_wf_end["cancel_cause"], "CANCELLED_BY_RUN");
    assert_eq!(obs_wf_end["deadline_cause"], Value::Null);

    let obs_task_end = ObservedFactWire::from(ObservedFact::TaskEnded {
        outcome: TaskEndOutcome::Expired,
        ended_at: ts,
        cancel_cause: None,
        deadline_cause: Some(DeadlineCause::DeadlinePassedBeforeAttempt),
        failure: None,
        stored_result: None,
        codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::from_u128(
            12,
        )),
    })
    .write(&mut out);
    assert_eq!(obs_task_end["ended_at"], ts.timestamp_micros());
    assert_eq!(
        obs_task_end["deadline_cause"],
        "DEADLINE_PASSED_BEFORE_ATTEMPT"
    );

    let step_cancelled = StepOutcomeWire::from(DurableStepOutcome::Cancelled {
        ended_at: Some(ts),
        cancel_cause: Some(CancelCause::StoppedByWorkflowCode),
        deadline_cause: None,
    })
    .write(&mut out);
    assert_eq!(step_cancelled["ended_at"], ts.timestamp_micros());
    assert_eq!(step_cancelled["cancel_cause"], "STOPPED_BY_WORKFLOW_CODE");

    let step_failed = StepOutcomeWire::from(DurableStepOutcome::Failed {
        error_code: "DEADLINE_PASSED_BEFORE_ATTEMPT".to_owned(),
        error_message: None,
        error_data: None,
        ended_at: Some(ts),
        deadline_cause: Some(DeadlineCause::DeadlinePassedBeforeAttempt),
    })
    .write(&mut out);
    assert_eq!(step_failed["ended_at"], ts.timestamp_micros());
    assert_eq!(
        step_failed["deadline_cause"],
        "DEADLINE_PASSED_BEFORE_ATTEMPT"
    );
}

#[test]
fn an_ended_fact_with_a_failure_writes_its_code_and_its_message_state() {
    use crate::durable::wire_context::wait_answers::ObservedFactWire;
    use chrono::DateTime;
    use perennial_core_model::catalog::WorkflowRunState;
    use perennial_core_model::wire::write::WriteWire;
    use perennial_core_store::workflow_engine::change_waiters::{
        EndFailure, FailureMessage, ObservedFact, TaskEndFailure, TaskEndOutcome,
    };
    use uuid::Uuid;
    let ts = DateTime::from_timestamp_micros(1_700_000_000_123_456).expect("ts");
    let mut out = WireOut::new();

    let workflow = ObservedFactWire::from(ObservedFact::WorkflowEnded {
        state: WorkflowRunState::Failed,
        ended_at: ts,
        cancel_cause: None,
        deadline_cause: None,
        failure: Some(EndFailure {
            code: "MY_ERROR".to_owned(),
            message: FailureMessage::Given("it broke".to_owned()),
        }),
        stored_result: None,
        codec_root: Uuid::from_u128(11),
    })
    .write(&mut out);
    assert_eq!(workflow["failure"]["error_code"], "MY_ERROR");
    assert_eq!(workflow["failure"]["message"]["kind"], "given");
    assert_eq!(workflow["failure"]["message"]["text"], "it broke");

    let task = ObservedFactWire::from(ObservedFact::TaskEnded {
        outcome: TaskEndOutcome::Failed,
        ended_at: ts,
        cancel_cause: None,
        deadline_cause: None,
        failure: Some(TaskEndFailure {
            failure: EndFailure {
                code: "TASK_TIMEOUT".to_owned(),
                message: FailureMessage::NotGiven,
            },
            stored_error_data: Some(vec![0, 1, 2]),
        }),
        stored_result: None,
        codec_root: perennial_core_model::core::value_codec::CodecRoot::task_run(Uuid::from_u128(
            12,
        )),
    })
    .write(&mut out);
    assert_eq!(task["codec_root"]["kind"], "task_run");
    assert_eq!(task["failure"]["error_code"], "TASK_TIMEOUT");
    assert_eq!(task["failure"]["message"]["kind"], "not_given");
    assert_eq!(task["failure"]["stored_error_data"]["length"], 3);
}

/// The members of a recorded send of the task `t` with the run limit
/// `run_limit` (a send's run limit form), and the slots that they name.
fn recorded_send(run_limit: impl FnOnce(&mut WireOut) -> Value) -> (Value, WireOut) {
    let mut out = WireOut::new();
    let input = out.slot(br#"{"tenant":"acme"}"#);
    let run_limit = run_limit(&mut out);
    let members = json!({
        "task_run_id": null,
        "task_name": "t",
        "queue_override": null,
        "queue_priority": 50,
        "max_attempts": 1,
        "retention": {"kind": "days", "days": 14},
        "plain_input": input,
        "due": {"kind": "immediate"},
        "deadline": null,
        "once": null,
        "run_limit": run_limit,
        "trace": null,
        "sent_at": null,
    });
    (members, out)
}

/// A recorded send names its run limit as a send does, and the core makes its
/// key with the recording run as the creating run: the key of a send of the
/// same limit and key value. The Python and TypeScript clients once sent their
/// own digest (the nil UUID for a whole and a creating-run limit, SHA-256 of
/// the key text for a keyed limit), so a recorded run shared no place with a
/// sent run of the same key.
#[test]
fn a_recorded_send_takes_the_key_of_a_send_with_the_recording_run_as_its_creating_run() {
    use super::requests::SendCall;
    use perennial_core_store::history::enqueue::DeclaredRunLimitBinding;

    let recording_run = uuid::Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_00aa);
    type RunLimitMembers = Box<dyn FnOnce(&mut WireOut) -> Value>;
    let cases: [(RunLimitMembers, DeclaredRunLimitBinding); 3] = [
        (
            Box::new(|_| json!({"kind": "whole", "limit": "lim"})),
            DeclaredRunLimitBinding::whole("lim"),
        ),
        (
            Box::new(|_| json!({"kind": "creating_run", "limit": "lim"})),
            DeclaredRunLimitBinding::creating_run("lim", Some(recording_run)),
        ),
        (
            Box::new(|out: &mut WireOut| {
                let value = out.slot(br#""acme""#);
                json!({"kind": "input_field", "limit": "lim", "field": "tenant", "value": value})
            }),
            DeclaredRunLimitBinding::input_field("lim", "tenant", br#""acme""#),
        ),
    ];
    for (run_limit, expected) in cases {
        let (members, out) = recorded_send(run_limit);
        let values = out.into_values();
        let root = Reader::root(&members, ValueArea::new(&values));
        let call = SendCall::read_arguments(&root).expect("a recorded send");
        let item = call.into_item(1, recording_run);
        assert_eq!(item.declared_run_limit, Some(expected));
    }
}

/// The options that a recorded send leaves out come from the definition: its run
/// has the priority of its queue, and its request does not name one.
#[test]
fn a_recorded_send_tells_the_options_that_its_call_names_from_the_ones_of_the_definition() {
    use perennial_core_store::history::enqueue::OptionSource;

    let recording_run = uuid::Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_00aa);
    let options_of = |change: fn(&mut Value)| {
        let (mut members, out) = recorded_send(|_| Value::Null);
        change(&mut members);
        let values = out.into_values();
        let item = SendCall::read_arguments(&Reader::root(&members, ValueArea::new(&values)))
            .expect("a recorded send")
            .into_item(1, recording_run);
        (item.priority, item.priority_source, item.retention_source)
    };
    assert_eq!(
        options_of(|members| members["retention"] = Value::Null),
        (50, OptionSource::Definition, OptionSource::Definition)
    );
    assert_eq!(
        options_of(|members| members["priority_override"] = json!(5)),
        (5, OptionSource::Caller, OptionSource::Caller)
    );
}

/// The trace member of a recorded send whose carrier has `bytes` bytes, as the
/// core reads it.
fn trace_of_a_recorded_send(bytes: usize) -> Option<TraceWire> {
    let (mut members, out) = recorded_send(|_| Value::Null);
    members["trace"] = json!({
        "trace_id": uuid::Uuid::from_u128(7).to_string(),
        "trace_carrier": "x".repeat(bytes),
    });
    let values = out.into_values();
    let root = Reader::root(&members, ValueArea::new(&values));
    SendCall::read_arguments(&root)
        .expect("a trace refuses no send")
        .trace
        .0
}

/// A refused member of a recorded call that the body did not write ends the
/// run in quarantine, so a carrier above its bound is left out.
#[test]
fn a_recorded_send_with_a_trace_carrier_above_its_bound_is_read_with_no_trace() {
    let kept = trace_of_a_recorded_send(TRACE_CARRIER_MAXIMUM).expect("a carrier at the bound");
    assert_eq!(kept.trace_carrier.as_str().len(), TRACE_CARRIER_MAXIMUM);
    assert_eq!(trace_of_a_recorded_send(TRACE_CARRIER_MAXIMUM + 1), None);
}

#[test]
fn a_recorded_send_start_and_signal_or_start_accept_null_retention() {
    use super::requests::StartCall;

    let mut out = WireOut::new();
    let input = out.slot(br#"{"tenant":"acme"}"#);
    let payload = out.slot(br#"{"ok":true}"#);
    let values = out.into_values();

    let send_members = json!({
        "task_run_id": null,
        "task_name": "t",
        "queue_override": null,
        "queue_priority": 50,
        "max_attempts": 1,
        "retention": null,
        "plain_input": input,
        "due": {"kind": "immediate"},
        "deadline": null,
        "once": null,
        "run_limit": null,
        "trace": null,
        "sent_at": null,
    });
    let send = SendCall::read_arguments(&Reader::root(&send_members, ValueArea::new(&values)))
        .expect("a send with null retention");
    assert!(send.retention.is_none());

    let start_members = json!({
        "workflow_run_id": null,
        "workflow_name": "wf",
        "version": 1,
        "priority_override": null,
        "retention": null,
        "plain_input": input,
        "due": {"kind": "immediate"},
        "deadline": {"kind": "of_version"},
        "once": null,
        "run_limit": null,
        "trace": null,
        "started_at": null,
    });
    let start = StartCall::read_arguments(&Reader::root(&start_members, ValueArea::new(&values)))
        .expect("a start with null retention");
    assert!(start.retention.is_none());

    let sos_members = json!({
        "start": start_members,
        "signal_name": "ping",
        "payload": payload,
        "match_key": {"declared": "NOT_TAKEN", "key": null},
        "dedup": {"kind": "by_request_id"},
    });
    let sos =
        SignalOrStartCall::read_arguments(&Reader::root(&sos_members, ValueArea::new(&values)))
            .expect("a signal_or_start with null retention");
    assert!(sos.start.retention.is_none());
}

#[test]
fn a_start_of_many_steps_reads_into_one_batch_with_an_item_for_each() {
    let mut out = WireOut::new();
    let (first, second) = (out.slot(b"1"), out.slot(b"2"));
    let members = json!({
        "task_name": "t",
        "items": [
            {"plain_input": {"kind": "json", "value": first}, "end_hooks": []},
            {"plain_input": {"kind": "json", "value": second}, "priority_override": 7, "end_hooks": []},
        ],
        "items_after": 9,
    });
    let call: StartStepsCall =
        read_record(&members, &out.into_values()).expect("the members are the call");
    let batch = DurableTaskBatch::from(call);
    assert_eq!((batch.task_name.as_str(), batch.items_after), ("t", 9));
    let items: Vec<(&[u8], Option<i16>)> = batch
        .items
        .iter()
        .map(|item| (item.plain_input.replay_bytes(), item.priority_override))
        .collect();
    let expected: [(&[u8], Option<i16>); 2] = [(b"1", None), (b"2", Some(7))];
    assert_eq!(items, expected);
}

#[test]
fn a_recorded_refusal_of_an_argument_writes_its_code_and_its_field() {
    use super::answers::{RecordedSendWire, SignalOrStartRefusalWire};
    use super::failures::DeferredCauseWire;
    use crate::durable::recorded_calls::{
        RecordedRunRefusal, RecordedSend, RecordedSignalOrStartRefusal,
        RecordedStartWithSignalRefusal,
    };
    use crate::durable::DeferredCallCause;
    use perennial_core_model::wire::write::WriteWire;

    let mut out = WireOut::new();
    let sent = RecordedSendWire::of(RecordedSend::Refused(RecordedRunRefusal::InvalidCall {
        code: InvalidCallCode::DeadlineNotAfterDueTime,
        field: CallField::StartBy,
        cause: "start_by is not after the due time".to_owned(),
    }))
    .write(&mut out);
    assert_eq!(
        sent,
        json!({
            "kind": "refused",
            "refusal": {
                "kind": "invalid_call",
                "code": "DEADLINE_NOT_AFTER_DUE_TIME",
                "field": "start_by",
                "cause": "start_by is not after the due time",
            },
        })
    );
    let refused = SignalOrStartRefusalWire::of(RecordedSignalOrStartRefusal::Start(
        RecordedStartWithSignalRefusal::InvalidCall {
            code: InvalidCallCode::NameInvalid,
            field: CallField::Payload,
            cause: "signal name of 0 bytes".to_owned(),
        },
    ))
    .write(&mut out);
    assert_eq!(
        refused,
        json!({
            "kind": "start",
            "refusal": {
                "kind": "invalid_call",
                "code": "NAME_INVALID",
                "field": "payload",
                "cause": "signal name of 0 bytes",
            },
        })
    );
    let deferred = DeferredCauseWire::from(DeferredCallCause::IdGenerationFailed).write(&mut out);
    assert_eq!(deferred, json!({ "kind": "id_generation_failed" }));
}
