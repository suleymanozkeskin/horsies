//! The context wire without a database: the closed call set, the derived
//! metadata bound, the choice texts, and the reading of call members.

use serde_json::{json, Value};

use super::calls::{CALL_TAG, CONTEXT_CALL_SCHEMAS};
use super::members::{RunEndKindWire, TaskRunStateWire, WorkflowRunStateWire};
use super::request_members::StepDatumWire;
use super::requests::{ChildCall, PublishCall, SignalOrStartCall, TaskStepCall};
use super::scalars::ReadArguments;
use super::CONTEXT_WIRE_META_MAXIMUM;
use crate::catalog::{InvalidCallCode, RunEndKind, TaskRunStateCode, WorkflowRunState};
use crate::core::defaults::WAIT_MEMBER_MAXIMUM;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader, ShapeCause, ValueArea};
use crate::operations::wire::shape::{WireType, WireVariant};
use crate::operations::wire::write::WireOut;
use crate::refusal::CallField;

/// The bound of the metadata of a context call, as the schema derives it
/// today. A changed bound of any call member changes it: this test then shows
/// the new number.
const PINNED_CONTEXT_WIRE_META_MAXIMUM: usize = 75_120_527;

/// The most bytes of the metadata of a call of `schema` alone. Test only: it
/// leaks one variant to give the shape its static slice.
fn meta_bytes_of(
    name: &'static str,
    members: &'static [crate::operations::wire::shape::WireField],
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
            "match_key": {"kind": "key", "key": control_text},
        },
    });
    let early = json!({
        "kind": "declared",
        "name": control_text,
        "match_key": {"kind": "key", "key": control_text},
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
fn a_name_over_its_bound_is_a_value_refusal_and_not_a_shape_failure() {
    let mut out = WireOut::new();
    let input = out.slot(b"1");
    let members = json!({
        "task_name": "t".repeat(256),
        "plain_input": input,
        "max_attempts": 1,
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
        ReadFailure::Value(value) => assert_eq!(value.code, InvalidCallCode::InputRefused),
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

#[test]
fn a_value_refused_in_a_member_that_the_engine_writes_names_no_argument() {
    let mut out = WireOut::new();
    let input = out.slot(b"1");
    let members = json!({
        "task_name": "t",
        "plain_input": input,
        "max_attempts": 32_768,
        "end_hooks": [],
    });
    assert_eq!(
        refused_field::<TaskStepCall>(&members, &out.into_values()),
        None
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
        "declared_run_limit": null,
        "trace": null,
        "started_at": null,
    });
    let members = json!({
        "start": start,
        "signal_name": "s",
        "payload": payload,
        "match_key": {"kind": "none"},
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
            "plain_input": input,
            "priority_override": priority,
            "max_attempts": 1,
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
        "plain_input": input,
        "priority_override": 100,
        "max_attempts": 1,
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
        "plain_input": input,
        "priority_override": 0,
        "when_parent_ends": "CANCEL",
        "limit_key_text": null,
        "end_hooks": [],
    });
    assert_eq!(
        refused_field::<ChildCall>(&members, &out.into_values()),
        Some(CallField::Priority)
    );
}

#[test]
fn a_child_call_reads_its_optional_deadline_into_a_durable_child_request() {
    use std::time::Duration;

    use crate::workflow_engine::durable::DurableChildRequest;
    use crate::workflow_engine::start::WorkflowStartDeadline;

    let mut out = WireOut::new();
    let input = out.slot(b"{}");
    let members = json!({
        "workflow_name": "child.flow",
        "plain_input": input,
        "when_parent_ends": "CANCEL",
        "end_hooks": [],
        "deadline": {"kind": "after_due", "duration": 45_000_000},
    });
    let call = read_record::<ChildCall>(&members, &out.into_values()).expect("child call");
    let req: DurableChildRequest = call.into();
    assert_eq!(
        req.deadline,
        WorkflowStartDeadline::AfterDue(Duration::from_secs(45))
    );

    let mut out = WireOut::new();
    let input = out.slot(b"{}");
    let members_default = json!({
        "workflow_name": "child.flow",
        "plain_input": input,
        "when_parent_ends": "CANCEL",
        "end_hooks": [],
    });
    let call_default =
        read_record::<ChildCall>(&members_default, &out.into_values()).expect("default child call");
    let req_default: DurableChildRequest = call_default.into();
    assert_eq!(req_default.deadline, WorkflowStartDeadline::OfVersion);
}
