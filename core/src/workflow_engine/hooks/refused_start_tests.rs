//! The end hooks of a step whose start is refused: they start in the
//! transaction that writes the end of the step, as for each other end.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use super::tests::{begin_durable, harness, hook_task_runs, task_target, BodyFuture};
use crate::broker::core_rows::StatementLog;
use crate::core::history::enqueue::TaskSendDeadline;
use crate::core::task::DeadlineScope;
use crate::workflow_engine::durable::{
    run_durable_wake_up, DurableBodyResult, DurableChildRequest, DurableContext, DurableRunOptions,
    DurableStepOutcome, DurableTaskRequest, DurableTurnOutcome,
};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use crate::workflow_engine::port_tests::support::GraphTestHarness;

/// Runs one wake-up of a new `dur.main` run with `body`. The run completes.
pub(super) async fn run_of(
    h: &GraphTestHarness,
    depth: i16,
    body: impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
) -> Uuid {
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let client = crate::test_support::connect(h.db.url()).await;
    crate::test_support::set_run_depth(&client, run, depth).await;
    run_begun_with(h, &DurableRunOptions::for_test_url(h.db.url()), body).await;
    run
}

/// Runs the next due durable wake-up with `body` and `options`. Its run completes.
pub(super) async fn run_begun_with(
    h: &GraphTestHarness,
    options: &DurableRunOptions,
    body: impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
) {
    let begun = begin_durable(h).await;
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        options,
        body,
    )
    .await
    .expect("the wake-up runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Completed { .. }),
        "{:?}",
        report.outcome
    );
}

/// A run of `t.a` with `input` whose deadline has passed, with the end hook `hook`.
pub(super) fn late_task(input: &[u8], hook: &str) -> DurableTaskRequest {
    let mut late = DurableTaskRequest::new("t.a", input.to_vec());
    late.deadline = Some(TaskSendDeadline::At {
        instant: chrono::Utc::now() - chrono::Duration::hours(1),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    late.end_hooks = vec![task_target(hook, None)];
    late
}

/// A new run takes the one place of the limit of `t.refused`, and keeps it.
pub(super) async fn hold_the_place(h: &GraphTestHarness) {
    let holder = h.start_graph("dur.main", 1, b"{}").await;
    let begun = begin_durable(h).await;
    let held = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        |ctx| {
            Box::pin(async move {
                let place = DurableTaskRequest::new("t.refused", b"1".to_vec());
                let _open = ctx.run_task(place).await?;
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up of the holder");
    assert!(
        matches!(held.outcome, DurableTurnOutcome::Suspend { .. }),
        "{holder} holds the place: {:?}",
        held.outcome
    );
}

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
