//! Every operation of the family through `run_wire`: each one that takes a
//! reason refuses an empty one on the argument `reason`, and each one that
//! takes a registered name refuses an empty one on the argument `name`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use serde_json::{json, Value};

use crate::client::operation_list::OPERATION_SCHEMAS;
use crate::client::operation_tests::wire_commands_test_support::{invalid_call_of, REASON};
use crate::client::operation_tests::wire_support::{refused, WireFixture};
use crate::client::{refuse_app_call, ClientFamily};
use perennial_core_model::refusal::RefusalCode;
use perennial_core_operations::operations::wire::families::attempts::refuse_attempt_call;
use perennial_core_operations::operations::wire::run::{
    AppCall, CallHolder, FullCallQueue, OnFullQueue,
};
use perennial_core_operations::operations::wire::schema::WireEntry;
use perennial_core_operations::operations::wire::WireCall;

/// The input of the schedule definitions, in the first value slot.
const INPUT: &[u8] = br#"{"k":"v"}"#;

/// A schedule definition with valid members.
fn definition() -> Value {
    json!({
        "name": "wire.every",
        "target": {"kind": "task", "name": "plain_task", "priority": null, "deadline_after": null},
        "input": {"offset": 0, "length": INPUT.len()},
        "pattern": {"kind": "interval", "every": "PT1H"},
        "timezone": "UTC",
        "catch_up": 1,
        "retention": {"kind": "days", "count": 14},
        "reason": REASON,
    })
}

/// The arguments of every operation of the family, each member valid, with
/// `run` as the run of the run commands.
fn every_call(run: &str) -> Vec<(&'static str, Value)> {
    let named = json!({"name": "default", "reason": REASON});
    let name = json!({"name": "default"});
    vec![
        (
            "cancel_task_run",
            json!({"run": run, "scope": "STOP_IF_RUNNING", "reason": REASON}),
        ),
        (
            "cancel_workflow_run",
            json!({"form": "ANY", "run": run, "running_steps": "STOP_RUNNING_STEPS", "reason": REASON}),
        ),
        (
            "pause_workflow_run",
            json!({"form": "ANY", "run": run, "reason": REASON}),
        ),
        (
            "resume_workflow_run",
            json!({"form": "ANY", "run": run, "reason": REASON}),
        ),
        (
            "unblock_workflow_run",
            json!({"form": "ANY", "run": run, "quarantine": "1", "reason": REASON}),
        ),
        (
            "fail_workflow_run",
            json!({"form": "ANY", "run": run, "running_steps": "STOP_RUNNING_STEPS", "reason": REASON}),
        ),
        (
            "request_workflow_end",
            json!({"form": "ANY", "run": run, "window": 60_000_000, "reason": REASON}),
        ),
        (
            "move_workflow_to_version",
            json!({"form": "ANY", "run": run, "version": 1, "reason": REASON}),
        ),
        ("create_schedule", definition()),
        ("change_schedule", definition()),
        ("remove_schedule", named.clone()),
        ("pause_schedule", named.clone()),
        ("resume_schedule", named.clone()),
        (
            "fire_schedule",
            json!({"name": "default", "fire_time": 0, "reason": REASON}),
        ),
        ("read_schedule_state", name.clone()),
        (
            "list_schedule_fires",
            json!({"name": "default", "page_size": 1, "after": null, "from_at": null, "to_at": null}),
        ),
        ("read_queue_state", name.clone()),
        ("pause_queue", named.clone()),
        ("resume_queue", named.clone()),
        ("read_task_placement", name.clone()),
        ("run_task_alone", named.clone()),
        ("share_task_again", named),
        (
            "set_max_open",
            json!({"name": "default", "max_open": 1, "reason": REASON}),
        ),
        ("read_limit_state", name),
        (
            "list_limit_runs",
            json!({"name": "default", "key": {"kind": "every_key"}, "role": null, "page_size": 1, "after": null}),
        ),
    ]
}

#[tokio::test]
async fn every_call_refuses_an_empty_reason_and_an_empty_name_on_its_own_argument() {
    let fixture = WireFixture::new().await;
    let calls = every_call("0192f6b0-0000-7000-8000-000000000000");
    let listed: BTreeSet<&str> = calls.iter().map(|(op, _)| *op).collect();
    let schemas: BTreeSet<&str> =
        perennial_core_operations::operations::wire::families::commands::SCHEMAS
            .iter()
            .map(|schema| schema.name)
            .collect();
    assert_eq!(
        listed, schemas,
        "the test lists every operation of the family"
    );
    for (op, args) in calls {
        for (member, code) in [
            ("reason", "TEXT_SIZE_OUT_OF_RANGE"),
            ("name", "NAME_INVALID"),
        ] {
            if args.get(member).is_none() {
                continue;
            }
            let mut emptied = args.clone();
            emptied[member] = json!("");
            let record = refused(fixture.call(op, emptied, INPUT).await);
            assert_eq!(invalid_call_of(&record), (code, member), "{op}: {record}");
            assert!(record["subject"]["call"].is_string(), "{op}: {record}");
        }
    }
}

/// The target that each operation of the family names when its database does
/// not answer: the run of a run command, the schedule, queue or run limit of
/// the others. The expectation is written here, not read from the operation.
fn expected_target(op: &str, run: &str) -> Value {
    let run_target = |kind: &str| json!({"kind": "run", "run": {"kind": kind, "id": run}});
    let named = |kind: &str, name: &str| json!({"kind": "named", "named": {"name_kind": kind, "name": name}});
    match op {
        "cancel_task_run" => run_target("task"),
        "cancel_workflow_run"
        | "pause_workflow_run"
        | "resume_workflow_run"
        | "unblock_workflow_run"
        | "fail_workflow_run"
        | "request_workflow_end"
        | "move_workflow_to_version" => run_target("workflow"),
        "create_schedule" | "change_schedule" => named("SCHEDULE", "wire.every"),
        "remove_schedule"
        | "pause_schedule"
        | "resume_schedule"
        | "fire_schedule"
        | "read_schedule_state"
        | "list_schedule_fires" => named("SCHEDULE", "default"),
        "read_queue_state" | "pause_queue" | "resume_queue" => named("QUEUE", "default"),
        "read_task_placement" | "run_task_alone" | "share_task_again" => named("TASK", "default"),
        "set_max_open" | "read_limit_state" | "list_limit_runs" => named("RUN_LIMIT", "default"),
        other => panic!("the test names no target for {other}"),
    }
}

#[tokio::test]
async fn every_call_names_its_target_when_the_database_does_not_answer() {
    let client = crate::client::operation_tests::wire_support::unreachable_client();
    let run = "0192f6b0-0000-7000-8000-000000000000";
    for (op, args) in every_call(run) {
        let target = crate::client::operation_tests::wire_support::refusal_target_of(
            &client, op, args, INPUT,
        )
        .await;
        assert_eq!(target, expected_target(op, run), "{op}");
    }
}

/// The queue of an event loop that has the most calls in flight.
const FULL: FullCallQueue = FullCallQueue {
    holder: CallHolder::EventLoop,
    limit: 65_536,
};

/// The wire call of the operation `op` with `args` and the values `values`.
fn call_of(op: &str, args: &Value, values: &[u8]) -> WireCall {
    WireCall {
        meta: serde_json::to_vec(&json!({"op": op, "args": args})).expect("the metadata writes"),
        values: values.to_vec(),
    }
}

#[test]
fn a_call_on_a_full_queue_names_its_target_and_the_bound_and_reaches_no_database() {
    let run = "0192f6b0-0000-7000-8000-000000000000";
    for (op, args) in every_call(run) {
        let call = call_of(op, &args, INPUT);
        let of_the_app = refuse_app_call(&AppCall::read(call.clone()), ClientFamily::Python, FULL);
        let of_an_attempt = refuse_attempt_call(&call, ClientFamily::Python, FULL);
        assert_eq!(
            OnFullQueue::Refused(of_the_app.clone()),
            of_an_attempt,
            "{op}"
        );
        let record = refused(of_the_app);
        assert_eq!(
            record["code"], "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED",
            "{op}: {record}"
        );
        assert_eq!(
            record["subject"]["target"],
            expected_target(op, run),
            "{op}"
        );
        let detail = record["detail"].as_str().expect("a detail");
        assert!(
            detail.contains("event loop has 65536 calls in flight"),
            "{op}: {detail}"
        );
    }
}

#[test]
fn a_call_on_a_full_queue_with_a_wrong_value_gets_the_refusal_of_the_value() {
    let args = json!({"name": "", "reason": REASON});
    let call = AppCall::read(call_of("pause_queue", &args, &[]));
    let record = refused(refuse_app_call(&call, ClientFamily::Python, FULL));
    assert_eq!(
        invalid_call_of(&record),
        ("NAME_INVALID", "name"),
        "{record}"
    );
}

#[test]
fn an_operation_of_the_app_code_on_a_full_queue_is_refused_too() {
    let call = AppCall::read(call_of("check_live", &json!({}), &[]));
    let record = refused(refuse_app_call(&call, ClientFamily::TypeScript, FULL));
    assert_eq!(
        record["code"], "CLIENT_CALLS_IN_FLIGHT_LIMIT_REACHED",
        "{record}"
    );
}

#[test]
fn only_the_progress_writes_of_an_attempt_have_no_refusal_for_a_full_queue_and_they_start() {
    let without: BTreeSet<&str> = OPERATION_SCHEMAS
        .iter()
        .filter(|schema| schema.entry == WireEntry::Client)
        .filter(|schema| {
            !schema
                .refusals
                .contains(&RefusalCode::ClientCallsInFlightLimitReached)
        })
        .map(|schema| schema.name)
        .collect();
    assert_eq!(
        without,
        BTreeSet::from(["publish_from_attempt", "write_output"])
    );
    for op in without {
        let call = call_of(op, &json!({}), &[]);
        assert_eq!(
            refuse_attempt_call(&call, ClientFamily::Python, FULL),
            OnFullQueue::Starts,
            "{op}"
        );
    }
}
