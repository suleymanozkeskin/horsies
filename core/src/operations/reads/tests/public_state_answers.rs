//! The answer of a state read holds the facts of the public state and no fact
//! that exists only inside the database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::Value;

use super::support::{connect_plain, run, send_task_run};
use super::workflow_world::{run_id, world};
use crate::operations::reads::{ExpectedDefinition, ReadTaskState, ReadWorkflowState};
use crate::operations::wire::run::encode_answer;
use crate::test_support::task_send_fixture::TaskSendFixture;

/// The facts of a task run that exist only inside the database.
const TASK_DATABASE_ONLY_FACTS: [&str; 15] = [
    "task_name_id",
    "route_id",
    "queue_id",
    "options_id",
    "run_limit_id",
    "error_code_id",
    "schedule_name_id",
    "retention_class_id",
    "limit_key_digest",
    "request_digest",
    "key_digest",
    "xact_id",
    "claim_generation",
    "limit_wait_seq",
    "trace_carrier",
];

/// The facts of a workflow run that exist only inside the database.
const WORKFLOW_DATABASE_ONLY_FACTS: [&str; 18] = [
    "workflow_version_id",
    "shape_id",
    "pending_version_id",
    "run_limit_id",
    "route_id",
    "error_code_id",
    "retention_class_id",
    "limit_key_digest",
    "request_digest",
    "key_digest",
    "ended_xact_id",
    "wake_up_state",
    "wake_up_generation",
    "wake_up_placement",
    "claim_generation",
    "limit_wait_seq",
    "next_ended_rank",
    "trace_carrier",
];

/// Every member name of `document`, at any depth.
fn member_names(document: &Value, names: &mut Vec<String>) {
    match document {
        Value::Object(members) => {
            for (name, member) in members {
                names.push(name.clone());
                member_names(member, names);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| member_names(item, names)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn held_of(document: &Value, database_only: &[&str]) -> Vec<String> {
    let mut names = Vec::new();
    member_names(document, &mut names);
    names
        .into_iter()
        .filter(|name| database_only.contains(&name.as_str()))
        .collect()
}

#[tokio::test]
async fn the_state_of_a_task_run_holds_no_fact_that_exists_only_in_the_database() {
    let fx = TaskSendFixture::new().await;
    let on = connect_plain(fx.pool.url()).await;
    let id = send_task_run(&fx, "plain_task").await;
    let live = run(
        &on,
        ReadTaskState {
            run: id,
            expected: ExpectedDefinition::Any,
        },
    )
    .await
    .expect("the live state");
    assert_eq!(
        held_of(&encode_answer(&live).json, &TASK_DATABASE_ONLY_FACTS),
        Vec::<String>::new()
    );
    fx.end_task_run_completed(id.uuid(), fx.period_14d_class)
        .await;
    let ended = run(
        &on,
        ReadTaskState {
            run: id,
            expected: ExpectedDefinition::Any,
        },
    )
    .await
    .expect("the ended state");
    assert_eq!(
        held_of(&encode_answer(&ended).json, &TASK_DATABASE_ONLY_FACTS),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn the_state_of_a_workflow_run_holds_no_fact_that_exists_only_in_the_database() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let state = run(
        &on,
        ReadWorkflowState {
            run: run_id(id),
            expected: ExpectedDefinition::Any,
        },
    )
    .await
    .expect("the state");
    assert_eq!(
        held_of(&encode_answer(&state).json, &WORKFLOW_DATABASE_ONLY_FACTS),
        Vec::<String>::new()
    );
    h.teardown().await;
}

#[test]
fn the_walk_finds_a_database_only_member_at_any_depth() {
    let document = serde_json::json!({ "run": { "items": [{ "xact_id": "1" }] } });
    assert_eq!(
        held_of(&document, &TASK_DATABASE_ONLY_FACTS),
        vec!["xact_id".to_owned()]
    );
}
