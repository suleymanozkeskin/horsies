//! The refusal of a query value outside its closed set: one shape for each parameter of each route.

use serde_json::json;

use super::closed_values::names_of;
use super::db_tests::{get, handler_on};
use super::StatusCode;
use perennial_core_model::catalog::{
    QuarantineReason, RunEndKind, WorkflowOrigin, WorkflowRunState,
};
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

const FLAG: &[&str] = &["true", "false"];
const OPEN_TASK_STATES: &[&str] = &[
    "WAITING",
    "WAITS_FOR_WORKFLOW_RUN",
    "CLAIMED",
    "RUNNING",
    "CANCELLING",
];
const RUN_LISTS: &[&str] = &[
    "OPEN_TASK_RUNS",
    "ENDED_TASK_RUNS",
    "OPEN_WORKFLOW_RUNS",
    "ENDED_WORKFLOW_RUNS",
    "QUARANTINED_WORKFLOW_RUNS",
    "CHILDREN_OF",
    "STEPS_OF",
    "RERUNS_OF",
];
const RUN_STATUSES: &[&str] = &[
    "WAITING",
    "WAITS_FOR_PLACE",
    "WAITS_FOR_WORKFLOW_RUN",
    "CLAIMED",
    "RUNNING",
    "CANCELLING",
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "DEADLINE_PASSED",
];
const SORT_KEYS: &[&str] = &[
    "SENT_AT", "ENDED_AT", "TASK", "QUEUE", "WORKER", "STATUS", "ATTEMPT", "WAIT", "RUN_TIME",
];
const LIMIT_KEYS: &[&str] = &[
    "EVERY_KEY",
    "INPUT_VALUE",
    "CREATED_BY_NO_RUN",
    "CREATING_RUN",
];
const RUN: &str = "0190a3c0-0000-7000-8000-000000000001";

/// One parameter: the address up to its value, its name, and the values that it accepts.
type Parameter = (String, &'static str, &'static [&'static str]);

fn task_and_workflow_parameters() -> Vec<Parameter> {
    vec![
        (
            "/api/tasks?origin=".into(),
            "origin",
            names_of::<TaskRunOrigin>(),
        ),
        ("/api/tasks?live_only=".into(), "live_only", FLAG),
        (
            "/api/tasks/recent-summary?status=".into(),
            "status",
            RUN_STATUSES,
        ),
        ("/api/tasks/recent-summary?sort=".into(), "sort", SORT_KEYS),
        (
            "/api/tasks/recent-summary?dir=".into(),
            "dir",
            &["ASC", "DESC"],
        ),
        ("/api/tasks/recent-summary?retried=".into(), "retried", FLAG),
        (
            "/api/workflows?form=".into(),
            "form",
            &["GRAPH", "DURABLE_FUNCTION"],
        ),
        (
            "/api/workflows?state=".into(),
            "state",
            names_of::<WorkflowRunState>(),
        ),
        (
            "/api/workflows?origin=".into(),
            "origin",
            names_of::<WorkflowOrigin>(),
        ),
        ("/api/workflows?open_only=".into(), "open_only", FLAG),
        (
            "/api/quarantines?reason=".into(),
            "reason",
            names_of::<QuarantineReason>(),
        ),
    ]
}

fn run_list_parameters() -> Vec<Parameter> {
    let list = |rest: &str| format!("/api/runs?list={rest}=");
    vec![
        ("/api/runs?list=".into(), "list", RUN_LISTS),
        (list("OPEN_TASK_RUNS&state"), "state", OPEN_TASK_STATES),
        (
            list("OPEN_WORKFLOW_RUNS&state"),
            "state",
            &["ACTIVE", "PAUSED", "ENDING"],
        ),
        (list("ENDED_TASK_RUNS&end"), "end", names_of::<RunEndKind>()),
        (
            list("ENDED_WORKFLOW_RUNS&children"),
            "children",
            &["INCLUDED", "LEFT_OUT"],
        ),
        (
            list("QUARANTINED_WORKFLOW_RUNS&reason"),
            "reason",
            names_of::<QuarantineReason>(),
        ),
        (
            list(&format!("RERUNS_OF&of={RUN}&of_kind")),
            "of_kind",
            &["TASK_RUN", "WORKFLOW_RUN"],
        ),
    ]
}

fn other_parameters() -> Vec<Parameter> {
    vec![
        ("/api/schedules?owner=".into(), "owner", &["CODE", "DATA"]),
        (
            "/api/schedules?firing_state=".into(),
            "firing_state",
            &["FIRING", "PAUSED"],
        ),
        (
            "/api/run-limits/any/runs?role=".into(),
            "role",
            &["HOLDS_PLACE", "WAITS_FOR_PLACE"],
        ),
        ("/api/run-limits/any/runs?key=".into(), "key", LIMIT_KEYS),
        ("/api/names?kind=".into(), "kind", &["TASK", "WORKFLOW"]),
        ("/api/workers?dead=".into(), "dead", FLAG),
        (
            "/api/workers/1/history?window=".into(),
            "window",
            &["HOUR", "DAY", "WEEK"],
        ),
    ]
}

/// Each parameter answers the same shape for a text outside its set, for an empty text, and for a
/// name in small letters.
async fn assert_one_shape(parameters: Vec<Parameter>) {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    for (address, parameter, accepted) in parameters {
        for value in [
            "LOST",
            "",
            &accepted[0].to_lowercase().replace("true", "True"),
        ] {
            let (status, body) = get(&handler, &format!("{address}{value}")).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{address}{value}: {body}");
            let accepted_text = accepted.join(", ");
            let expected = json!({
                "code": "QUERY_VALUE_NOT_ACCEPTED",
                "detail": format!(
                    "{parameter} {value:?} is not accepted; accepted values: {accepted_text}"
                ),
                "parameter": parameter,
                "value": value,
                "accepted": accepted,
            });
            assert_eq!(body, expected, "{address}{value}");
        }
    }
}

#[tokio::test]
async fn the_task_and_workflow_routes_refuse_a_value_outside_its_set_in_one_shape() {
    assert_one_shape(task_and_workflow_parameters()).await;
}

#[tokio::test]
async fn the_run_lists_refuse_a_value_outside_its_set_in_one_shape() {
    assert_one_shape(run_list_parameters()).await;
}

#[tokio::test]
async fn the_schedule_limit_name_and_worker_routes_refuse_a_value_outside_its_set_in_one_shape() {
    assert_one_shape(other_parameters()).await;
}

/// Of several refused members the answer names the first one of the request, and an accepted
/// member before it does not hide it.
#[tokio::test]
async fn a_list_of_values_names_its_first_refused_member() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    for (members, refused) in [("PAUSED,LOST,GONE", "LOST"), ("GONE,PAUSED,LOST", "GONE")] {
        let path = format!("/api/runs?list=OPEN_WORKFLOW_RUNS&state={members}");
        let (status, body) = get(&handler, &path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["value"], refused, "{body}");
    }
}

/// Another refusal of the request text has its code and its detail, and no more fields.
#[tokio::test]
async fn a_refusal_with_another_code_has_no_field_of_a_query_value() {
    let fx = TaskSendFixture::new().await;
    let handler = handler_on(fx.pool.url());
    let (status, body) = get(&handler, "/api/tasks?size=0").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "INVALID_INPUT", "{body}");
    assert_eq!(
        body.as_object().map(serde_json::Map::len),
        Some(2),
        "{body}"
    );
}
