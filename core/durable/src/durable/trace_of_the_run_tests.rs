//! The rows that a step call starts take the trace of their run from the wake-up of
//! the call.
//!
//! The begin of a wake-up reads the trace of its run. The inserts of the task run of a
//! queued step, of the task runs of a batch start and of a child run write that value:
//! they read no row of the run.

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

use super::step_batch_tests::{batch, numbered};
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_store::broker::core_rows::StatementLog;

/// Starts one queued step, one child run and a batch of two queued steps.
async fn starts_of_each_kind(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
    let _step = ctx.start_task(request).await?;
    let request = DurableChildRequest::new("dur.child", b"{}".to_vec());
    let _child = ctx.start_child(request).await?;
    let _steps = ctx.start_tasks(batch(numbered(2), 0)).await?;
    Ok(DurableBodyResult::Yield)
}

/// The task runs and the child run that one wake-up starts have the trace of the run
/// of the wake-up, and a carrier of that trace with the span of their step.
#[tokio::test]
async fn the_rows_that_a_step_call_starts_have_the_trace_of_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;

    let report = run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &long_wake_up(&fx),
        |ctx| Box::pin(async move { starts_of_each_kind(ctx).await }),
    )
    .await
    .expect("the turn runs");
    assert!(
        matches!(report.outcome, DurableTurnOutcome::Yield { .. }),
        "{:?}",
        report.outcome
    );

    let row = fx
        .db
        .client()
        .query_one(
            "SELECT w.run_trace_id, \
                    (SELECT count(*) FROM perennial.perennial_task_runs t \
                     WHERE t.workflow_run_id = w.id), \
                    (SELECT count(*) FROM perennial.perennial_task_runs t \
                     WHERE t.workflow_run_id = w.id AND t.trace_id = w.run_trace_id \
                       AND t.trace_carrier = perennial.perennial_span_carrier( \
                           w.run_trace_id, perennial.perennial_step_span_id(w.id, t.step_seq))), \
                    (SELECT count(*) FROM perennial.perennial_workflow_runs c \
                     WHERE c.parent_workflow_run_id = w.id), \
                    (SELECT count(*) FROM perennial.perennial_workflow_runs c \
                     WHERE c.parent_workflow_run_id = w.id AND c.trace_id = w.run_trace_id \
                       AND c.run_trace_id = w.run_trace_id \
                       AND c.trace_carrier = perennial.perennial_span_carrier( \
                           w.run_trace_id, \
                           perennial.perennial_step_span_id(w.id, c.parent_step_seq))) \
             FROM perennial.perennial_workflow_runs w WHERE w.id = $1",
            &[&run],
        )
        .await
        .expect("read the traces");
    let trace_of_the_run: Uuid = row.get(0);
    let task_runs: (i64, i64) = (row.get(1), row.get(2));
    let child_runs: (i64, i64) = (row.get(3), row.get(4));
    assert_eq!(
        begun.run_trace_id, trace_of_the_run,
        "the wake-up holds the trace of its run"
    );
    assert_eq!(
        task_runs,
        (3, 3),
        "the task runs of the queued steps, and those with the trace of the run"
    );
    assert_eq!(
        child_runs,
        (1, 1),
        "the child runs, and those with the trace of the run"
    );
}
