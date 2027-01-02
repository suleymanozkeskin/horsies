//! The wire against a database: the shared paths of every operation.

mod answer_fixtures;
mod creating_run;
mod lost_call_texts;
mod recorded_answers;
mod request_round_trip;
mod time_bounds;

use serde_json::json;

use crate::client::operation_tests::wire_support::{answered, refused, slot_bytes, WireFixture};
use perennial_core_operations::client_calls::call_form::CallForm;
use perennial_core_operations::operations::wire::{run, AppCall, WireCall};

#[tokio::test]
async fn a_wire_read_answers_the_stored_input_in_a_value_slot() {
    let fixture = WireFixture::new().await;
    let run = fixture.send_task_run("plain_task", b"{\"n\":7}").await;
    let reply = fixture
        .call(
            "read_task_input",
            json!({"run": run.uuid().to_string(), "expected": null}),
            &[],
        )
        .await;
    let (answer, values) = answered(reply);
    assert_eq!(slot_bytes(&answer, &values), b"{\"n\":7}");
}

#[tokio::test]
async fn a_wire_refusal_is_a_record_with_class_code_retry_and_subject() {
    let fixture = WireFixture::new().await;
    let reply = fixture
        .call(
            "read_task_input",
            json!({"run": "0192f6b0-0000-7000-8000-000000000000", "expected": null}),
            &[],
        )
        .await;
    let record = refused(reply);
    assert_eq!(record["class"], "RunNotFound");
    assert_eq!(record["code"], "RUN_NOT_FOUND");
    assert_eq!(record["subject"]["call"], "INPUT");
    assert!(record["retry"].is_string());
}

fn call_of(meta: &serde_json::Value) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(meta).expect("writes"),
        values: Vec::new(),
    }
}

#[tokio::test]
async fn a_member_that_the_shape_lacks_raises_call_shape_refused_with_its_path() {
    let fixture = WireFixture::new().await;
    let call = call_of(&json!({"op": "read_task_input", "args": {"expected": null}}));
    let raised = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        fixture.client.run_wire(call, CallForm::Async),
    ))
    .await;
    let payload = raised.expect_err("a shape error is a defect");
    let defect = perennial_core_model::refusal::defect_of_panic(
        payload,
        perennial_core_model::refusal::DefectSubject::Component(
            perennial_core_model::refusal::CoreComponent::Dispatch,
        ),
    );
    let perennial_core_model::refusal::DefectCause::CallShapeRefused { path } = &defect.cause
    else {
        panic!("expected CallShapeRefused, got {:?}", defect.cause);
    };
    assert!(path.as_str().starts_with("args.run"), "{}", path.as_str());
}

const ABSENT_RUN: &str = "0192f6b0-0000-7000-8000-000000000000";

#[tokio::test]
async fn a_call_that_names_its_own_give_up_after_runs_and_answers_as_without_it() {
    let fixture = WireFixture::new().await;
    for give_up_after in [serde_json::Value::Null, json!(0), json!(5_000_000)] {
        let call = call_of(&json!({
            "op": "read_task_input",
            "args": {"run": ABSENT_RUN, "expected": null},
            "give_up_after": give_up_after,
        }));
        let record = refused(fixture.client.run_wire(call, CallForm::Async).await);
        assert_eq!(record["code"], "RUN_NOT_FOUND", "{give_up_after}");
    }
}

#[tokio::test]
async fn a_negative_give_up_after_raises_call_shape_refused_with_its_path() {
    let fixture = WireFixture::new().await;
    let call = call_of(&json!({
        "op": "read_task_input",
        "args": {"run": ABSENT_RUN, "expected": null},
        "give_up_after": -1,
    }));
    let raised = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        fixture.client.run_wire(call, CallForm::Async),
    ))
    .await;
    let payload = raised.expect_err("a negative bound is a defect");
    let defect = perennial_core_model::refusal::defect_of_panic(
        payload,
        perennial_core_model::refusal::DefectSubject::Component(
            perennial_core_model::refusal::CoreComponent::Dispatch,
        ),
    );
    let perennial_core_model::refusal::DefectCause::CallShapeRefused { path } = &defect.cause
    else {
        panic!("expected CallShapeRefused, got {:?}", defect.cause);
    };
    assert!(
        path.as_str().starts_with("meta.give_up_after"),
        "{}",
        path.as_str()
    );
}

/// The operations of the app that only read: the reads, the waits, the lists
/// and the checks. Every other operation of the app may change database state.
const READING_OPERATIONS: &[&str] = &[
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
    "wait_task_published_after",
    "wait_workflow_published",
    "wait_workflow_published_after",
    "wait_reply",
    "wait_output",
    "read_schedule_state",
    "list_schedule_fires",
    "read_queue_state",
    "read_task_placement",
    "read_limit_state",
    "list_limit_runs",
    "read_feed",
    "read_feed_position",
    "list_runs",
    "read_health",
    "read_registered_workflow",
    "read_database_time",
    "replay_test",
    "check_live",
    "task_run_for_key",
    "workflow_run_for_key",
    "call_answer",
    "read_published_from_attempt",
];

#[test]
fn an_operation_is_a_read_exactly_when_it_only_reads() {
    use crate::client::operation_list::OPERATION_SCHEMAS;
    use perennial_core_operations::operations::wire::WireCallKind;
    for schema in OPERATION_SCHEMAS {
        let expected = match READING_OPERATIONS.contains(&schema.name) {
            true => WireCallKind::Read,
            false => WireCallKind::Write,
        };
        assert_eq!(schema.kind, expected, "{}", schema.name);
    }
}

#[test]
fn the_kind_of_a_call_is_the_kind_of_the_operation_that_its_metadata_names() {
    use perennial_core_operations::operations::wire::WireCallKind;
    for (op, expected) in [
        ("wait_task_run", WireCallKind::Read),
        ("send_task", WireCallKind::Write),
        ("cancel_task_run", WireCallKind::Write),
        ("read_queue_state", WireCallKind::Read),
    ] {
        let call = call_of(&json!({"op": op, "args": {}}));
        assert_eq!(AppCall::read(call).kind(), expected, "{op}");
    }
}

/// A client asks for the kind of a call and then runs it: the metadata is
/// parsed one time.
#[tokio::test]
async fn a_call_that_tells_its_kind_and_then_runs_parses_its_metadata_one_time() {
    let fixture = WireFixture::new().await;
    let call = call_of(&json!({
        "op": "read_task_input",
        "args": {"run": ABSENT_RUN, "expected": null},
    }));
    let before = run::META_PARSES.get();
    let call = AppCall::read(call);
    assert_eq!(
        call.kind(),
        perennial_core_operations::operations::wire::WireCallKind::Read
    );
    let record = refused(fixture.client.run_app_call(call, CallForm::Async).await);
    assert_eq!(record["code"], "RUN_NOT_FOUND");
    assert_eq!(run::META_PARSES.get() - before, 1);
}

#[test]
fn the_kind_of_a_call_of_an_unknown_operation_is_the_defect_call_shape_refused() {
    let call = call_of(&json!({"op": "no_such_operation", "args": {}}));
    let payload = std::panic::catch_unwind(|| AppCall::read(call).kind())
        .expect_err("an unknown operation is a defect");
    let defect = perennial_core_model::refusal::defect_of_panic(
        payload,
        perennial_core_model::refusal::DefectSubject::Component(
            perennial_core_model::refusal::CoreComponent::Dispatch,
        ),
    );
    let perennial_core_model::refusal::DefectCause::CallShapeRefused { path } = &defect.cause
    else {
        panic!("expected CallShapeRefused, got {:?}", defect.cause);
    };
    assert!(path.as_str().starts_with("meta.op"), "{}", path.as_str());
}
