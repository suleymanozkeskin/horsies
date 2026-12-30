//! The end hooks of a step whose start is refused: they start in the transaction that writes the end of the step, as for each other end.

use crate::durable::frontier::{DurableChildRequest, DurableTaskRequest};
use crate::durable::{DurableBodyResult, DurableStepOutcome};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::hooks::{harness, hook_task_runs, task_target};
use crate::durable_test_support::hooks_refused_start::{hold_the_place, late_task, run_of};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use uuid::Uuid;

/// The code of a step that failed.
fn failure_of(outcome: &DurableStepOutcome) -> &str {
    let DurableStepOutcome::Failed { error_code, .. } = outcome else {
        panic!("the start is refused, got {outcome:?}");
    };
    error_code
}

/// The steps of `run` whose hook `t.hook` started, in step order.
async fn hooked_steps(h: &GraphTestHarness, run: Uuid) -> Vec<Option<i32>> {
    hook_task_runs(h, run)
        .await
        .into_iter()
        .map(|(_, step_seq, ..)| step_seq)
        .collect()
}

#[tokio::test]
async fn a_task_step_whose_deadline_passed_before_its_start_starts_its_hooks() {
    let h = harness().await;
    let run = run_of(&h, 0, |ctx| {
        Box::pin(async move {
            let ended = ctx.run_task(late_task(b"1", "t.hook")).await?;
            assert_eq!(failure_of(&ended), "DEADLINE_PASSED_BEFORE_ATTEMPT");
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    assert_eq!(hooked_steps(&h, run).await, [Some(1)]);
    h.teardown().await;
}

/// The hook task has the run limit of the refused step: one lock order takes
/// both keys.
#[tokio::test]
async fn a_task_step_that_a_full_run_limit_refuses_starts_its_hooks() {
    let h = harness().await;
    hold_the_place(&h).await;
    let run = run_of(&h, 0, |ctx| {
        Box::pin(async move {
            let mut refused = DurableTaskRequest::new("t.refused", b"1".to_vec());
            refused.end_hooks = vec![task_target("t.hook", None), task_target("t.refused", None)];
            let ended = ctx.run_task(refused).await?;
            assert_eq!(failure_of(&ended), "RUN_LIMIT_FULL");
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    // The limit refuses the hook `t.refused` too, so only `t.hook` starts.
    assert_eq!(hooked_steps(&h, run).await, [Some(1)]);
    h.teardown().await;
}

#[tokio::test]
async fn a_child_step_that_the_nesting_depth_refuses_starts_its_hooks() {
    let h = harness().await;
    let run = run_of(&h, 32, |ctx| {
        Box::pin(async move {
            let mut deep = DurableChildRequest::new("wf.plain", b"{}".to_vec());
            deep.end_hooks = vec![task_target("t.hook", None)];
            let ended = ctx.run_child(deep).await?;
            assert_eq!(failure_of(&ended), "CHILD_DEPTH_LIMIT_REACHED");
            Ok(DurableBodyResult::Completed(b"1".to_vec()))
        })
    })
    .await;
    assert_eq!(hooked_steps(&h, run).await, [Some(1)]);
    h.teardown().await;
}

/// The place of the limit goes to the first node. The start of the second one
/// is refused in the build, or in a later slice when it waits for the first.
#[tokio::test]
async fn a_graph_node_that_a_full_run_limit_refuses_starts_its_hooks() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let hooked = || {
            let mut node = GraphTaskNodeSpec::new("t.refused");
            node.end_hooks = vec![task_target("t.hook", None)];
            node
        };
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "holder", GraphTaskNodeSpec::new("t.refused"), vec![]),
                GraphNodeSpec::task(2, "at_build", hooked(), vec![]),
                GraphNodeSpec::task(3, "later", hooked(), vec![GraphEdge::ended(2)]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::ended(3)]),
        })
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    assert_eq!(hooked_steps(&h, run).await, [Some(2), Some(3)]);
    h.teardown().await;
}

/// A node that is skipped had no start to refuse: its hooks do not start.
#[tokio::test]
async fn a_graph_node_that_is_skipped_starts_no_hook() {
    let mut h = harness().await;
    h.register_builder("wf.plain", 1, |_| {
        let mut skipped = GraphTaskNodeSpec::new("t.a");
        skipped.end_hooks = vec![task_target("t.hook", None)];
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "holder", GraphTaskNodeSpec::new("t.refused"), vec![]),
                GraphNodeSpec::task(2, "refused", GraphTaskNodeSpec::new("t.refused"), vec![]),
                GraphNodeSpec::task(3, "skipped", skipped, vec![GraphEdge::succeeded(2)]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::ended(1), GraphEdge::ended(3)]),
        })
    });
    let run = h.start_graph("wf.plain", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build");
    let hooked = hooked_steps(&h, run).await;
    assert!(hooked.is_empty(), "{hooked:?}");
    h.teardown().await;
}
