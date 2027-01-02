//! A step call of a run whose leaf is gone.
//!
//! The look for an accepted stop and the lock statement of a begin name the
//! leaf of the run. A run with no leaf has no row: the look then reads the
//! inbox alone, the begin rolls back the transaction that its failed lock
//! statement left, and the call answers that the run is absent, as it does for
//! every run with no row.
//!
//! The begin of a step that waits for its next attempt reads the superseded
//! attempts of its task run in their leaf. When that leaf is gone, the period
//! of the task run was dropped: the call answers that the run is absent too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex};

use tokio_postgres::Client;
use uuid::Uuid;

use super::stop_in_the_begin_tests::ACCEPT_A_STOP;
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::{
    flaky_inline_failure, long_wake_up, pass_a_minute, retry_in_a_minute, turn,
};
use perennial_core_store::workflow_engine::port_tests::dropped_leaf::leaf_of;

/// A wake-up reads its run, and then the leaf of the run is dropped. An
/// inline step call after that starts nothing and answers that the run is
/// absent: the look for an accepted stop does not fail the call, and the begin
/// does not commit the transaction of its failed lock statement.
#[tokio::test]
async fn an_inline_step_call_of_a_run_whose_leaf_is_gone_answers_that_the_run_is_absent() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let dropper = Arc::new(fx.db.connect().await);
    let leaf = leaf_of(&dropper, run).await;
    let answer_of_the_call = Arc::new(Mutex::new(None));
    let answered = Arc::clone(&answer_of_the_call);

    // The wake-up cannot write its end to a run with no row, so its own
    // outcome is not the subject of this test.
    let _turn = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            dropper
                .batch_execute(&format!("DROP TABLE perennial.{leaf} CASCADE"))
                .await
                .expect("drop the leaf of the run");
            let config = InlineStepConfig::default();
            let called = ctx
                .inline_step(
                    "work.inline",
                    b"1".to_vec(),
                    config,
                    &[],
                    |input| async move { Ok(input) },
                )
                .await;
            *answered.lock().expect("the answer") = Some(called.map(|_ended| ()));
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    let answer = answer_of_the_call.lock().expect("the answer").take();
    assert!(
        matches!(answer, Some(Err(DurableBodyError::RunAbsent))),
        "the call of a run with no leaf: {answer:?}"
    );
}

/// The leaf of `perennial_task_run_superseded_attempts` that holds the superseded
/// attempt of the one step of `run`.
async fn superseded_leaf_of(client: &Client, run: Uuid) -> String {
    client
        .query_one(
            "SELECT c.relname::text FROM perennial.perennial_task_run_superseded_attempts a \
             JOIN perennial.perennial_task_runs t \
               ON t.id = a.task_run_id AND t.retention_class_id = a.retention_class_id \
             JOIN pg_class c ON c.oid = a.tableoid WHERE t.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the leaf of the superseded attempts")
        .get(0)
}

/// The code of the inline step of the test below: `FLAKY` is retried once.
fn step_with_a_retry() -> InlineStepConfig {
    InlineStepConfig {
        retry: retry_in_a_minute(),
        ..InlineStepConfig::default()
    }
}

/// What the run of the step accepts before the call of the next attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BeforeTheNextAttempt {
    Nothing,
    /// A cancel in the inbox of the run, as the cascade of its parent writes it.
    AStop,
}

/// A new run whose inline step failed its first attempt and waits for the next
/// one, which is due. Gives the run.
async fn run_whose_step_waits_for_its_next_attempt(fx: &DurableFixture) -> Uuid {
    let run = fx.start_parent(b"{}").await;
    let waits = turn(fx, &long_wake_up(fx), |ctx| {
        Box::pin(async move {
            let _step = ctx
                .inline_step(
                    "work.inline",
                    b"{}".to_vec(),
                    step_with_a_retry(),
                    &[],
                    |_input| async move { Err(flaky_inline_failure()) },
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(
            waits,
            Ok(DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            })
        ),
        "the function waits for the next attempt: {waits:?}"
    );
    pass_a_minute(fx).await;
    run
}

/// The first attempt of an inline step fails and leaves a retry. In the next
/// wake-up the run accepts `before`, the leaf of the superseded attempts of the
/// step is dropped, and the body calls the step again. Gives the answer of that
/// call.
async fn next_attempt_with_no_attempts_leaf(
    before: BeforeTheNextAttempt,
) -> Result<(), DurableBodyError> {
    let fx = DurableFixture::new().await;
    let run = run_whose_step_waits_for_its_next_attempt(&fx).await;
    let dropper = Arc::new(fx.db.connect().await);
    let leaf = superseded_leaf_of(&dropper, run).await;
    let answer_of_the_call = Arc::new(Mutex::new(None));
    let answered = Arc::clone(&answer_of_the_call);

    // The wake-up cannot go on after the call, so its own outcome is not the
    // subject of these tests.
    let _turn = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            match before {
                BeforeTheNextAttempt::Nothing => {}
                BeforeTheNextAttempt::AStop => {
                    let accepted = dropper
                        .execute(ACCEPT_A_STOP, &[&run])
                        .await
                        .expect("the run accepts a stop");
                    assert_eq!(accepted, 1);
                }
            }
            dropper
                .batch_execute(&format!("DROP TABLE perennial.{leaf} CASCADE"))
                .await
                .expect("drop the leaf of the superseded attempts");
            let called = ctx
                .inline_step(
                    "work.inline",
                    b"{}".to_vec(),
                    step_with_a_retry(),
                    &[],
                    |input| async move { Ok(input) },
                )
                .await;
            *answered.lock().expect("the answer") = Some(called.map(|_ended| ()));
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    let answer = answer_of_the_call.lock().expect("the answer").take();
    answer.expect("the body made its call")
}

/// The first attempt of an inline step fails and leaves a retry. Then the leaf
/// of its superseded attempts is dropped. The call of the step in the next
/// wake-up begins no attempt and answers that the run is absent: the read of
/// the attempts before does not let the begin go on in the transaction that
/// its failure aborted.
#[tokio::test]
async fn an_inline_step_whose_attempts_leaf_is_gone_answers_that_the_run_is_absent() {
    let answer = next_attempt_with_no_attempts_leaf(BeforeTheNextAttempt::Nothing).await;

    assert!(
        matches!(answer, Err(DurableBodyError::RunAbsent)),
        "the call of a step whose attempts leaf is gone: {answer:?}"
    );
}

/// The same step on a run that accepted a stop: the call answers the stop. The
/// read of the attempts before, which also looks for the stop, fails for the
/// leaf that is gone. The run is then looked at once more, in a read of its
/// own, and the stop comes before the answer that the run is absent.
#[tokio::test]
async fn an_inline_step_whose_attempts_leaf_is_gone_answers_the_stop_that_its_run_accepted() {
    let answer = next_attempt_with_no_attempts_leaf(BeforeTheNextAttempt::AStop).await;

    assert!(
        matches!(
            &answer,
            Err(DurableBodyError::Suspend(signal))
                if signal.reason == DurableSuspendReason::StopPending
        ),
        "the call of a step whose attempts leaf is gone, on a run that accepted a stop: {answer:?}"
    );
}
