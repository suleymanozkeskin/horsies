//! The step rows that a wake-up writes take the span of the wake-up from the wake-up.
//!
//! The begin of a wake-up stores its span in the row of the run, where it stays while the
//! wake-up holds its claim, and gives it to the worker. Each statement that writes a step
//! row takes that value as a parameter. None of them asks the database for it: the
//! function `perennial_active_wake_up_span_id` reads the row of the run with a statement
//! that the server plans at each call.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::step_batch_tests::{batch, numbered};
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::long_wake_up;
use perennial_core_store::broker::core_rows::StatementLog;

/// The function of the baseline that reads the span of the active wake-up of a run.
const SPAN_FUNCTION: &str = "perennial_active_wake_up_span_id";

/// The sources that hold the statements which write a step row.
const SOURCES_OF_STEP_ROW_WRITES: [(&str, &str); 8] = [
    ("durable/frontier.rs", include_str!("frontier.rs")),
    (
        "durable/frontier/step_batch_rows.rs",
        include_str!("frontier/step_batch_rows.rs"),
    ),
    ("durable/inline_step.rs", include_str!("inline_step.rs")),
    ("durable/database_step.rs", include_str!("database_step.rs")),
    (
        "durable/recorded_calls.rs",
        include_str!("recorded_calls.rs"),
    ),
    ("durable/waits/store.rs", include_str!("waits/store.rs")),
    ("durable/mod.rs", include_str!("mod.rs")),
    (
        "steps/step_flush.rs",
        include_str!("graph_steps/step_flush.rs"),
    ),
];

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

/// The step rows of a queued step, of a child run and of a batch start have the span of
/// the wake-up that wrote them.
#[tokio::test]
async fn the_step_rows_that_a_wake_up_starts_have_the_span_of_the_wake_up() {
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
            "SELECT count(*), count(*) FILTER (WHERE s.wake_up_span_id = $2) \
             FROM perennial.perennial_workflow_run_steps s WHERE s.workflow_run_id = $1",
            &[&run, &begun.wake_up_span_id],
        )
        .await
        .expect("read the step rows");
    let step_rows: (i64, i64) = (row.get(0), row.get(1));
    assert_eq!(
        step_rows,
        (4, 4),
        "the step rows of the run, and those with the span of the wake-up"
    );
}

/// No source of a statement that writes a step row names the function that reads the
/// span of the active wake-up.
#[test]
fn no_statement_that_writes_a_step_row_asks_a_function_for_the_span_of_its_wake_up() {
    let named: Vec<&str> = SOURCES_OF_STEP_ROW_WRITES
        .iter()
        .filter(|(_file, source)| source.contains(SPAN_FUNCTION))
        .map(|(file, _source)| *file)
        .collect();
    assert_eq!(
        named,
        Vec::<&str>::new(),
        "sources that name {SPAN_FUNCTION}"
    );
}
