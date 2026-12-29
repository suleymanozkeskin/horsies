//! A child run that its parent keeps running: when the parent enters its ending, it
//! releases the step, and does not wait for the child. The end of the child reaches
//! the parent while another step of it still runs, and is no duplicate delivery.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::json;
use uuid::Uuid;

use crate::catalog::{EndingTaskPolicy, WorkflowEventKind, WorkflowRunState};
use crate::workflow_engine::durable::{
    DurableBodyResult, DurableChildRequest, DurableContext, DurableTaskRequest,
};
use crate::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec,
    GraphTaskNodeSpec,
};
use crate::workflow_engine::lifecycle::WorkflowRunCommandAction;
use crate::workflow_engine::port_tests::run_end_support::{durable_spec, pump_graph_until_idle};
use crate::workflow_engine::port_tests::support::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, RunningTestAttempt, TaskHandlerOutcome,
    WorkflowSpecConfig,
};

const GRAPH_PARENT: &str = "wf.lets_go";
const DURABLE_PARENT: &str = "dur.lets_go";
const CHILD: &str = "wf.let_go";
/// The task of the parent, which runs until the child has ended.
const PARENT_TASK: &str = "t.slow";
const CHILD_TASK: &str = "t.a";

async fn harness() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph(GRAPH_PARENT))
        .with_workflow(WorkflowSpecConfig::graph(CHILD))
        .with_workflow(durable_spec(DURABLE_PARENT));
    let mut h = GraphTestHarness::new(config).await;
    h.register_builder(GRAPH_PARENT, 1, |_| {
        let mut child = GraphChildNodeSpec::new(CHILD);
        child.when_parent_ends = ChildAtParentEnd::KeepRunning;
        let task = GraphTaskNodeSpec::new(PARENT_TASK);
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::child(1, "child", child, vec![]),
                GraphNodeSpec::task(2, "task", task, vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });
    h.register_builder(CHILD, 1, |_| {
        let task = GraphTaskNodeSpec::new(CHILD_TASK);
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(1, "only", task, vec![])],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

/// The code of the durable parent: it waits for its task.
fn starts_a_child_and_a_task(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let mut child = DurableChildRequest::new(CHILD, b"{}".to_vec());
        child.when_parent_ends = ChildAtParentEnd::KeepRunning;
        let _child = ctx.start_child(child).await?;
        let task = ctx
            .start_task(DurableTaskRequest::new(PARENT_TASK, b"{}".to_vec()))
            .await?;
        ctx.await_step(task)?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// Runs the due wake-up of the parent `workflow`.
async fn parent_turn(h: &GraphTestHarness, workflow: &str) {
    if workflow == DURABLE_PARENT {
        let _report = h.durable_turn_of(workflow, starts_a_child_and_a_task).await;
    } else {
        let _turns = pump_graph_until_idle(h, workflow).await;
    }
}

/// Begins the two waiting task attempts: the one of the parent, then the one of the
/// child.
async fn begin_both_tasks(h: &GraphTestHarness) -> (RunningTestAttempt, RunningTestAttempt) {
    let first = h.claim_and_begin_one_task().await.expect("a task");
    let second = h.claim_and_begin_one_task().await.expect("another task");
    match first.ctx.task_name == PARENT_TASK {
        true => (first, second),
        false => (second, first),
    }
}

/// The events of `run` that say that an inbox item was a duplicate.
async fn duplicates_of(h: &GraphTestHarness, run: Uuid) -> i64 {
    let kind = WorkflowEventKind::DuplicateInboxDropped.to_db_code();
    h.db.client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_events \
             WHERE workflow_run_id = $1 AND kind = $2",
            &[&run, &kind],
        )
        .await
        .expect("count the events")
        .get(0)
}

/// Cancels a run of `parent` while its child and its task run. The child ends first.
async fn the_end_of_the_child_is_no_duplicate(parent: &str) {
    let h = harness().await;
    let run = h.start_graph(parent, 1, b"{}").await;
    parent_turn(&h, parent).await;
    let _built = pump_graph_until_idle(&h, CHILD).await;
    let (parent_task, child_task) = begin_both_tasks(&h).await;
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::WaitingOrClaimedOnly,
    };
    h.command_applies(run, cancel).await;
    parent_turn(&h, parent).await;

    let done = || TaskHandlerOutcome::ok_json(&json!(1));
    h.finish_running_attempt(&child_task, done(), None).await;
    let _ended = pump_graph_until_idle(&h, CHILD).await;
    parent_turn(&h, parent).await;
    assert_eq!(duplicates_of(&h, run).await, 0);

    h.finish_running_attempt(&parent_task, done(), None).await;
    parent_turn(&h, parent).await;
    assert_eq!(
        h.read_run(run, None).await.run.state,
        WorkflowRunState::Cancelled
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_end_of_a_child_that_a_graph_let_go_is_no_duplicate() {
    Box::pin(the_end_of_the_child_is_no_duplicate(GRAPH_PARENT)).await;
}

#[tokio::test]
async fn the_end_of_a_child_that_a_durable_function_let_go_is_no_duplicate() {
    Box::pin(the_end_of_the_child_is_no_duplicate(DURABLE_PARENT)).await;
}
