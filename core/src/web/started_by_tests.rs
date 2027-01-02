//! The starter of a run for each origin, from one stored record of each run
//! kind whose origin columns the tests vary.

use serde_json::{json, Value};
use uuid::Uuid;

use super::common::ApiCode;
use super::db_tests::send_plain_task;
use super::started_by::{task_run_starter, workflow_run_starter, StartedByView};
use super::time_text::{task_run_text, workflow_run_text};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig,
};
use perennial_core_durable::durable_test_support::run_end::durable_spec;
use perennial_core_model::catalog::WorkflowOrigin;
use perennial_core_model::core::task::TaskRunOrigin;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::history_reads::read_task_run_detail;
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run, WorkflowReadOutcome, WorkflowRunRecord,
};
use perennial_core_store::history::reads::{TaskReadOutcome, TaskRunRecord};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::LogCapture;

fn json_of(view: &StartedByView) -> Value {
    serde_json::to_value(view).expect("the view as JSON")
}

/// The JSON of a workflow run starter.
fn workflow_starter(id: Uuid, step_seq: Option<i32>) -> Value {
    let run_id = workflow_run_text(id).expect("the text of a workflow run id");
    json!({"kind": "WORKFLOW_RUN", "run_id": run_id, "step_seq": step_seq})
}

/// The JSON of a task run starter.
fn task_starter(id: Uuid) -> Value {
    let run_id = task_run_text(id).expect("the text of a task run id");
    json!({"kind": "TASK_RUN", "run_id": run_id})
}

async fn sent_task_run() -> TaskRunRecord {
    let fx = TaskSendFixture::new().await;
    let id = send_plain_task(&fx).await;
    match read_task_run_detail(&fx.core, StatementLog::Off, id, None, None, None)
        .await
        .expect("the task run read")
    {
        TaskReadOutcome::Found(detail) => detail.run,
        other @ TaskReadOutcome::Absent { .. } => panic!("expected the task run, got {other:?}"),
    }
}

/// A started workflow run, and an id of another workflow run.
async fn started_workflow_run() -> (WorkflowRunRecord, Uuid) {
    let spec = durable_spec("dur.plain");
    let h = GraphTestHarness::new(HarnessConfig::default().with_workflow(spec)).await;
    let id = h.start_graph("dur.plain", 1, b"{}").await;
    let other_id = h.start_graph("dur.plain", 1, b"{}").await;
    let run = match read_workflow_run(&h.pool, StatementLog::Off, id, None, None)
        .await
        .expect("the workflow run read")
    {
        WorkflowReadOutcome::Found(detail) => detail.run,
        WorkflowReadOutcome::Absent(reason) => panic!("expected the run, got {reason:?}"),
    };
    h.teardown().await;
    (run, other_id)
}

#[tokio::test]
async fn each_origin_of_a_task_run_names_its_starter_by_kind() {
    let sent = sent_task_run().await;
    let (_, workflow) = started_workflow_run().await;
    let task = sent.task_run_id;
    let owned = |origin, step_seq| TaskRunRecord {
        origin,
        workflow_run_id: Some(workflow),
        step_seq,
        ..sent.clone()
    };
    let made_by = |origin, sender, step| TaskRunRecord {
        origin,
        sent_by_workflow_run_id: sender,
        sent_by_step_seq: step,
        ..sent.clone()
    };
    let fired = TaskRunRecord {
        origin: TaskRunOrigin::ScheduleFire,
        schedule_name: Some("nightly".to_owned()),
        ..sent.clone()
    };
    let cases = [
        (sent.clone(), json!({"kind": "APP"})),
        (fired, json!({"kind": "SCHEDULE", "name": "nightly"})),
        (
            owned(TaskRunOrigin::WorkflowStep, Some(3)),
            workflow_starter(workflow, Some(3)),
        ),
        (
            owned(TaskRunOrigin::StepHook, Some(4)),
            workflow_starter(workflow, Some(4)),
        ),
        (
            owned(TaskRunOrigin::RunHook, None),
            workflow_starter(workflow, None),
        ),
        (
            made_by(
                TaskRunOrigin::SentByDurableFunction,
                Some(workflow),
                Some(2),
            ),
            workflow_starter(workflow, Some(2)),
        ),
        (
            made_by(TaskRunOrigin::SentByTaskRun, Some(task), None),
            task_starter(task),
        ),
        (
            made_by(TaskRunOrigin::Rerun, Some(workflow), Some(5)),
            workflow_starter(workflow, Some(5)),
        ),
        (
            made_by(TaskRunOrigin::Rerun, None, None),
            json!({"kind": "NONE"}),
        ),
    ];

    for (run, expected) in cases {
        let starter = task_run_starter(&run).expect("a starter");
        assert_eq!(json_of(&starter), expected, "{:?}", run.origin);
    }
}

#[tokio::test]
async fn each_origin_of_a_workflow_run_names_its_starter_by_kind() {
    let (started, other) = started_workflow_run().await;
    let task = sent_task_run().await.task_run_id;
    let started_by = |origin, starter, step| WorkflowRunRecord {
        origin,
        started_by_workflow_run_id: starter,
        started_by_step_seq: step,
        ..started.clone()
    };
    let fired = WorkflowRunRecord {
        origin: WorkflowOrigin::ScheduleFire,
        schedule_name: Some("nightly".to_owned()),
        ..started.clone()
    };
    let child = WorkflowRunRecord {
        origin: WorkflowOrigin::ChildStart,
        parent_workflow_run_id: Some(other),
        parent_step_seq: Some(3),
        ..started.clone()
    };
    let hook = WorkflowRunRecord {
        origin: WorkflowOrigin::EndHook,
        hook_of_workflow_run_id: Some(other),
        hook_of_step_seq: None,
        ..started.clone()
    };
    let cases = [
        (started.clone(), json!({"kind": "APP"})),
        (fired, json!({"kind": "SCHEDULE", "name": "nightly"})),
        (child, workflow_starter(other, Some(3))),
        (hook, workflow_starter(other, None)),
        (
            started_by(WorkflowOrigin::DurableStart, Some(other), Some(2)),
            workflow_starter(other, Some(2)),
        ),
        (
            started_by(WorkflowOrigin::StartedByTaskRun, Some(task), None),
            task_starter(task),
        ),
        (
            started_by(WorkflowOrigin::Rerun, Some(other), Some(5)),
            workflow_starter(other, Some(5)),
        ),
        (
            started_by(WorkflowOrigin::Rerun, None, None),
            json!({"kind": "NONE"}),
        ),
    ];

    for (run, expected) in cases {
        let starter = workflow_run_starter(&run).expect("a starter");
        assert_eq!(json_of(&starter), expected, "{:?}", run.origin);
    }
}

/// A row that lacks the fact of its origin is refused, and never shown as a
/// run with no starter. The log names the missing fact.
#[tokio::test]
async fn a_run_without_the_fact_of_its_origin_is_refused() {
    let sent = TaskRunRecord {
        origin: TaskRunOrigin::SentByTaskRun,
        sent_by_workflow_run_id: None,
        ..sent_task_run().await
    };
    let child = WorkflowRunRecord {
        origin: WorkflowOrigin::ChildStart,
        parent_workflow_run_id: None,
        ..started_workflow_run().await.0
    };

    let capture = LogCapture::new();
    let logging = capture.set_default();
    let refusals = [
        task_run_starter(&sent).expect_err("no sender"),
        workflow_run_starter(&child).expect_err("no parent"),
    ];
    drop(logging);

    for refusal in refusals {
        assert_eq!(refusal.code(), ApiCode::StoredRowRefused);
    }
    let causes: Vec<String> = capture
        .lines_starting(tracing::Level::WARN, "a web request was answered")
        .into_iter()
        .map(|line| line.message)
        .collect();
    assert_eq!(causes.len(), 2, "{causes:?}");
    assert!(causes[0].contains("no sender"), "{causes:?}");
    assert!(causes[1].contains("no parent run"), "{causes:?}");
}
