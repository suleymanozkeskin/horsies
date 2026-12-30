//! Tests of the end of a step that a turn reads and writes later
//! ([`PendingStepEnd`]), on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::*;
use crate::durable::tests::DurableFixture;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The queued steps of the body, one after the other.
const STEPS: u8 = 3;

/// Which turn of its wake-up a turn is. Only a later one lets an end wait.
#[derive(Clone, Copy)]
enum Turn {
    First,
    Later,
}

async fn steps_in_a_row(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let mut outputs = Vec::new();
    for _ in 0..STEPS {
        let request = DurableTaskRequest::new("work.echo", b"1".to_vec());
        match ctx.run_task(request).await? {
            DurableStepOutcome::Succeeded(output) => outputs.extend(output),
            ended @ (DurableStepOutcome::Failed { .. }
            | DurableStepOutcome::Cancelled { .. }
            | DurableStepOutcome::KeptRunning { .. }) => panic!("the step ended {ended:?}"),
        }
    }
    Ok(DurableBodyResult::Completed(outputs))
}

async fn turn(fx: &DurableFixture, begun: &BegunWakeUp, which: Turn) -> DurableTurnOutcome {
    let options = DurableRunOptions {
        linger: LingerWindow::open_for(Duration::from_secs(60)),
        steps_recorded_before: match which {
            Turn::First => 0,
            Turn::Later => 1,
        },
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        &options,
        |ctx| Box::pin(steps_in_a_row(ctx)),
    )
    .await
    .expect("the turn runs")
    .outcome
}

/// A step row: its number, its state, its rank, and the transaction that wrote it last.
type StepFacts = (i32, i16, Option<i32>, String);

async fn steps_of(fx: &DurableFixture, run: Uuid) -> Vec<StepFacts> {
    fx.db
        .client()
        .query(
            "SELECT step_seq, state, ended_rank, xmin::text FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the steps")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// The inbox items of the run, and its counters.
async fn open_facts(fx: &DurableFixture, run: Uuid) -> (i64, i32, i32) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_workflow_run_inbox \
                     WHERE workflow_run_id = $1), open_steps, next_ended_rank \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run");
    (row.get(0), row.get(1), row.get(2))
}

/// Runs the body to the end of its second step, each turn after the first as `later`.
/// Gives the run and the steps after the turn that took the first end.
async fn after_the_first_end(later: Turn) -> (DurableFixture, Uuid, BegunWakeUp) {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let _first = turn(&fx, &begun, Turn::First).await;
    let _task = fx.complete_one_queued_task(b"1").await;
    let second = turn(&fx, &begun, later).await;
    assert!(
        matches!(second, DurableTurnOutcome::Lingering { .. }),
        "{second:?}"
    );
    (fx, run, begun)
}

/// The end of the awaited step and the start of the next one are one transaction in a
/// later turn, and two in the first turn. Both give the same record.
#[tokio::test]
async fn the_end_of_a_step_and_the_start_of_the_next_are_one_transaction() {
    let (joined, joined_run, _) = after_the_first_end(Turn::Later).await;
    let (apart, apart_run, _) = after_the_first_end(Turn::First).await;

    let with = steps_of(&joined, joined_run).await;
    let without = steps_of(&apart, apart_run).await;
    assert_eq!(with[0].3, with[1].3, "one transaction: {with:?}");
    assert_ne!(without[0].3, without[1].3, "two transactions: {without:?}");
    let facts = |steps: &[StepFacts]| -> Vec<(i32, i16, Option<i32>)> {
        steps.iter().map(|step| (step.0, step.1, step.2)).collect()
    };
    assert_eq!(facts(&with), facts(&without));
    let (inbox, open_steps, _) = open_facts(&joined, joined_run).await;
    assert_eq!((inbox, open_steps), (0, 1));
    assert_eq!(
        open_facts(&joined, joined_run).await,
        open_facts(&apart, apart_run).await
    );
}

/// The end of the last step has no start after it: the end of the body writes it.
#[tokio::test]
async fn the_end_of_the_last_step_is_written_before_the_end_of_the_run() {
    let (fx, run, begun) = after_the_first_end(Turn::Later).await;
    let _second = fx.complete_one_queued_task(b"2").await;
    let _third_started = turn(&fx, &begun, Turn::Later).await;
    let _third = fx.complete_one_queued_task(b"3").await;

    let last = turn(&fx, &begun, Turn::Later).await;

    assert!(
        matches!(last, DurableTurnOutcome::Completed { .. }),
        "{last:?}"
    );
    let steps = steps_of(&fx, run).await;
    let ranks: Vec<Option<i32>> = steps.iter().map(|step| step.2).collect();
    assert_eq!(steps.len(), usize::from(STEPS));
    assert!(steps.iter().all(|step| step.1 == 4), "{steps:?}");
    assert!(ranks.windows(2).all(|pair| pair[0] < pair[1]), "{ranks:?}");
    let (inbox, open_steps, _) = open_facts(&fx, run).await;
    assert_eq!((inbox, open_steps), (0, 0));
}
