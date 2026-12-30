//! The reason of a graph run that fails by its end rule: it comes from the final
//! states of the steps, and it names the failure that the rule does not take.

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

use crate::broker::core_rows::StatementLog;
use crate::durable::graph_steps::{execute_graph_wake_up, GraphWakeUpOutcome};
use crate::history::reads::DecodedValue;
use crate::workflow_engine::args_merge::EndJoinNotMetDetail;
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::gated_wake_ups::overtaken_after_commit;
use crate::workflow_engine::port_tests::run_end_support::pump_graph_until_idle;
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, RunningTestAttempt, TaskHandlerOutcome,
};
use perennial_core_model::catalog::WorkflowRunState;

const GRAPH: &str = "wf.main";
const CHILD: &str = "wf.child";
const FAILING_TASK: &str = "t.fail";
const CHILD_TASK: &str = "t.a";

fn task(step_seq: i32, node_id: &str, name: &str) -> GraphNodeSpec {
    GraphNodeSpec::task(step_seq, node_id, GraphTaskNodeSpec::new(name), vec![])
}

/// The detail of the failure of `run`, which failed by its end rule.
async fn failure_detail_of(h: &GraphTestHarness, run: Uuid) -> EndJoinNotMetDetail {
    let read = h.read_run(run, None).await;
    assert_eq!(read.run.state, WorkflowRunState::Failed);
    let failure = read.failure.expect("a failed run names its failure");
    let Some(DecodedValue::Decoded(bytes)) = &failure.data else {
        panic!("an end rule that does not hold gives its detail: {failure:?}");
    };
    serde_json::from_slice(bytes).expect("the detail of the end rule")
}

/// The end rule waits for the end of the first step, and needs the success of the
/// second one.
#[tokio::test]
async fn a_run_does_not_carry_the_error_of_a_step_that_its_end_rule_lets_fail() {
    let mut h = GraphTestHarness::default_harness().await;
    h.on_task(FAILING_TASK, |_| TaskHandlerOutcome::fail("BOOM", "no"));
    h.on_task("t.b", |_| TaskHandlerOutcome::fail("USER_ERR", "no"));
    h.register_builder(GRAPH, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![task(1, "may_fail", FAILING_TASK), task(2, "needed", "t.b")],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::succeeded(2)]),
        })
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _driven = h.drive_until_quiescent(None, 10).await;
    let detail = failure_detail_of(&h, run).await;
    assert_eq!(detail.primary_error_code.as_deref(), Some("USER_ERR"));
    assert_eq!(detail.not_completed_node_ids, ["needed"]);
    h.teardown().await;
}

/// Begins the two waiting task attempts: the one of the parent, then the one of the
/// child.
async fn begin_both_tasks(h: &GraphTestHarness) -> (RunningTestAttempt, RunningTestAttempt) {
    let first = h.claim_and_begin_one_task().await.expect("a task");
    let second = h.claim_and_begin_one_task().await.expect("another task");
    match first.ctx.task_name == FAILING_TASK {
        true => (first, second),
        false => (second, first),
    }
}

/// The child has decided its end, and has not written it, when a step of its parent
/// fails. The parent enters its ending, and the child completes.
#[tokio::test]
async fn a_failed_run_does_not_name_a_child_that_completed_after_its_end_rule_failed() {
    let mut h = GraphTestHarness::default_harness().await;
    h.register_builder(GRAPH, 1, |_| {
        let child = GraphChildNodeSpec::new(CHILD);
        Ok(GraphBlueprint {
            nodes: vec![
                task(1, "fails", FAILING_TASK),
                GraphNodeSpec::child(2, "child", child, vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });
    h.register_builder(CHILD, 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![task(1, "only", CHILD_TASK)],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    let run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = pump_graph_until_idle(&h, GRAPH).await;
    let _built = pump_graph_until_idle(&h, CHILD).await;
    let (failing, of_the_child) = begin_both_tasks(&h).await;
    h.finish_running_attempt(&of_the_child, TaskHandlerOutcome::ok_json(&json!(1)), None)
        .await;

    let begun = h.begin_next_wake_up_of(CHILD).await;
    let options = h.wake_up_options.clone();
    let child_ends = execute_graph_wake_up(
        &h.pool,
        StatementLog::Off,
        None,
        &begun,
        &h.builders,
        options,
        None,
    );
    let parent_fails = async {
        h.finish_running_attempt(&failing, TaskHandlerOutcome::fail("BOOM", "no"), None)
            .await;
        let _ending = pump_graph_until_idle(&h, GRAPH).await;
    };
    let child = Box::pin(overtaken_after_commit(1, child_ends, parent_fails)).await;
    assert!(
        matches!(child, Ok(GraphWakeUpOutcome::Completed { .. })),
        "{child:?}"
    );
    let _ended = pump_graph_until_idle(&h, GRAPH).await;
    let detail = failure_detail_of(&h, run).await;
    assert_eq!(detail.not_completed_node_ids, ["fails"]);
    assert_eq!(detail.total_not_completed, 1);
    h.teardown().await;
}
