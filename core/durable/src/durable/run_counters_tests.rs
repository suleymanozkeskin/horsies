//! The counters of a durable run whose inline steps leave its row alone
//! ([`perennial_core_store::broker::run_counters`]): what the row stores, and what a reader computes, at each
//! point of a run. The computed counters are always those of a count over all its steps.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::tests::{flaky_retry_options, DurableFixture};
use super::*;
use crate::durable_test_support::step_attempts::{flaky_inline_failure, long_wake_up, turn};
use perennial_core_store::broker::run_counters::counters_now_join;

/// The open steps of a run and the rank of its next ended step.
pub(super) type Counters = (i32, i32);

/// The counters of `run` as its row stores them and as a reader computes them.
///
/// # Panics
///
/// When the computed counters are not those of a count over all steps of the run.
pub(super) async fn stored_and_now(client: &Client, run: Uuid) -> (Counters, Counters) {
    let counters_now = counters_now_join("r", "perennial_workflow_run_steps");
    let row = client
        .query_one(
            &format!(
                "SELECT r.open_steps, r.next_ended_rank, \
                        counters_now.open_steps, counters_now.next_ended_rank, \
                        counted.open_steps, counted.next_ended_rank \
                 FROM perennial.perennial_workflow_runs r {counters_now} \
                 CROSS JOIN LATERAL ( \
                     SELECT count(*) FILTER (WHERE s.state = 3)::integer AS open_steps, \
                            coalesce(max(s.ended_rank), 0) + 1 AS next_ended_rank \
                     FROM perennial.perennial_workflow_run_steps s \
                     WHERE s.workflow_run_id = r.id \
                 ) counted \
                 WHERE r.id = $1"
            ),
            &[&run],
        )
        .await
        .expect("read the counters of the run");
    let now = (row.get(2), row.get(3));
    assert_eq!(now, (row.get(4), row.get(5)), "a count over all steps");
    ((row.get(0), row.get(1)), now)
}

/// Runs one inline step that succeeds.
async fn step_that_succeeds(ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
    let config = InlineStepConfig::default();
    let step = ctx
        .inline_step("work.inline", b"1".to_vec(), config, &[], |input| async {
            Ok(input)
        })
        .await?;
    assert!(matches!(step, DurableStepOutcome::Succeeded(_)), "{step:?}");
    Ok(())
}

/// Three inline steps that succeed write no new version of the row of their run: it is at the
/// same place before and after them. A reader has the counters of now all the same.
#[tokio::test]
async fn inline_steps_that_succeed_write_nothing_to_the_row_of_their_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let reader = fx.db.connect().await;

    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            const PLACE: &str =
                "SELECT ctid::text FROM perennial.perennial_workflow_runs WHERE id = $1";
            let before: String = reader.query_one(PLACE, &[&run]).await.expect("read").get(0);
            for _step in 0..3 {
                step_that_succeeds(ctx).await?;
            }
            let after: String = reader.query_one(PLACE, &[&run]).await.expect("read").get(0);
            assert_eq!(before, after, "the row of the run has no new version");
            assert_eq!(stored_and_now(&reader, run).await, ((0, 1), (0, 4)));
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "{outcome:?}"
    );
}

/// Inline steps and a queued step in one run, over two wake-ups: the start of the queued step
/// stores the rank that the inline step before it left behind, and each rank is given once.
#[tokio::test]
async fn inline_and_queued_steps_of_one_run_get_each_rank_once() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    for wake_up in 1..=2 {
        let reader = fx.db.connect().await;
        let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
            Box::pin(async move {
                step_that_succeeds(ctx).await?;
                let queued = DurableTaskRequest::new("work.echo", b"\"q\"".to_vec());
                let handle = ctx.start_task(queued).await?;
                if wake_up == 1 {
                    assert_eq!(stored_and_now(&reader, run).await, ((1, 2), (1, 2)));
                }
                step_that_succeeds(ctx).await?;
                if wake_up == 1 {
                    assert_eq!(stored_and_now(&reader, run).await, ((1, 2), (1, 3)));
                }
                let _ended = ctx.await_step(handle)?;
                step_that_succeeds(ctx).await?;
                assert_eq!(stored_and_now(&reader, run).await, ((0, 4), (0, 5)));
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        })
        .await
        .expect("the wake-up runs");
        match wake_up {
            1 => {
                assert!(
                    matches!(outcome, DurableTurnOutcome::Suspend { .. }),
                    "{outcome:?}"
                );
                let _task_run = fx.complete_one_queued_task(b"\"q\"").await;
            }
            _ => assert!(
                matches!(outcome, DurableTurnOutcome::Completed { .. }),
                "{outcome:?}"
            ),
        }
    }
    let ranks: Vec<(i32, i32)> = fx
        .db
        .client()
        .query(
            "SELECT step_seq, ended_rank FROM perennial.perennial_workflow_run_steps \
             WHERE workflow_run_id = $1 ORDER BY step_seq",
            &[&run],
        )
        .await
        .expect("read the ranks")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(ranks, [(1, 1), (2, 3), (3, 2), (4, 4)]);
}

/// A step that fails and is retried is in the stored count while it waits, and out of it while
/// an attempt runs. A reader sees one open step at both times, and none after the end.
#[tokio::test]
async fn a_step_that_waits_for_its_retry_is_in_the_stored_count_until_the_next_attempt() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let in_the_bodies = Arc::new(Mutex::new(Vec::new()));
    for fails in [true, false] {
        let reader = Arc::new(fx.db.connect().await);
        let seen = Arc::clone(&in_the_bodies);
        let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
            Box::pin(async move {
                let config = InlineStepConfig {
                    retry: StepRetry::from_stored_options(&flaky_retry_options(1, 1)),
                    ..InlineStepConfig::default()
                };
                let _step = ctx
                    .inline_step("work.inline", b"1".to_vec(), config, &[], |input| {
                        let (reader, seen) = (Arc::clone(&reader), Arc::clone(&seen));
                        async move {
                            let counters = stored_and_now(&reader, run).await;
                            seen.lock().expect("the counters").push(counters);
                            match fails {
                                true => Err(flaky_inline_failure()),
                                false => Ok(input),
                            }
                        }
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        })
        .await
        .expect("the wake-up runs");
        let after = stored_and_now(fx.db.client(), run).await;
        match fails {
            true => {
                assert!(
                    matches!(outcome, DurableTurnOutcome::Suspend { .. }),
                    "{outcome:?}"
                );
                assert_eq!(after, ((1, 1), (1, 1)), "the step waits for its retry");
                // The retry is due one second after the failed attempt.
                tokio::time::sleep(Duration::from_millis(1_500)).await;
            }
            false => {
                assert!(
                    matches!(outcome, DurableTurnOutcome::Completed { .. }),
                    "{outcome:?}"
                );
                assert_eq!(after, ((0, 1), (0, 2)), "the step ended");
            }
        }
    }
    let seen = in_the_bodies.lock().expect("the counters").clone();
    assert_eq!(seen, [((0, 1), (1, 1)); 2], "while an attempt runs");
}
