//! Helpers of the tests of `workflow_engine::hooks::refused_start_tests`.

use crate::durable::frontier::{
    run_durable_wake_up, DurableContext, DurableRunOptions, DurableTaskRequest,
};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::hooks::{begin_durable, task_target, BodyFuture};
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::history::enqueue::TaskSendDeadline;
use std::sync::Arc;
use uuid::Uuid;

/// Runs one wake-up of a new `dur.main` run with `body`. The run completes.
pub(crate) async fn run_of(
    h: &GraphTestHarness,
    depth: i16,
    body: impl for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
) -> Uuid {
    let run = h.start_graph("dur.main", 1, b"{}").await;
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    perennial_core_store::test_support::set_run_depth(&client, run, depth).await;
    run_begun_with(h, &DurableRunOptions::for_test_url(h.db.url()), body).await;
    run
}

/// Runs the next due durable wake-up with `body` and `options`. Its run completes.
pub(crate) async fn run_begun_with(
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
pub(crate) fn late_task(input: &[u8], hook: &str) -> DurableTaskRequest {
    let mut late = DurableTaskRequest::new("t.a", input.to_vec());
    late.deadline = Some(TaskSendDeadline::At {
        instant: chrono::Utc::now() - chrono::Duration::hours(1),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    late.end_hooks = vec![task_target(hook, None)];
    late
}

/// A new run takes the one place of the limit of `t.refused`, and keeps it.
pub(crate) async fn hold_the_place(h: &GraphTestHarness) {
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
