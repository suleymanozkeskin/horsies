//! The tests of `workflow_engine::signals::wait_rule_tests` that use the layer durable.

use crate::durable::frontier::DurableContext;
use crate::durable::waits::WaitFirstAnswer;
use crate::durable::{DurableBodyError, DurableBodyResult};
use crate::durable_test_support::graph_harness::GraphTestHarness;
use crate::durable_test_support::signals::{approval, fixture, turn, until_hour};
use crate::durable_test_support::signals_wait_rule::{suspends, told, FIRST_APPROVAL, WAITER};
use perennial_core_store::workflow_engine::signals::SignalDelivery;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// The seconds that pass a wait of one hour.
const PAST_THE_HOUR_SECONDS: i64 = 3_601;

// ---------------------------------------------------------------------------
// A signal against the time of its wait
// ---------------------------------------------------------------------------

/// Waits for an approval for an hour, twice.
async fn waits_twice_for_an_approval(
    ctx: &mut DurableContext,
    answers: Arc<Mutex<Vec<WaitFirstAnswer>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    for _wait in 0..2 {
        let answer = ctx.wait_first(&[approval()], until_hour()).await?;
        answers.lock().expect("the answers").push(answer);
    }
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// A run under the test clock with an open wait of one hour for an approval.
async fn run_that_waits_an_hour(h: &GraphTestHarness) -> Uuid {
    h.install_test_clock().await;
    let run = h.start_graph(WAITER, 1, b"{}").await;
    suspends(h, |ctx| {
        Box::pin(waits_twice_for_an_approval(ctx, Arc::default()))
    })
    .await;
    run
}

/// The answers of both waits in the next wake-up.
async fn next_answers_of_both_waits(h: &GraphTestHarness) -> Vec<WaitFirstAnswer> {
    let answers: Arc<Mutex<Vec<WaitFirstAnswer>>> = Arc::default();
    let slot = Arc::clone(&answers);
    let _report = turn(h, move |ctx| {
        Box::pin(waits_twice_for_an_approval(ctx, slot))
    })
    .await;
    let seen = answers.lock().expect("the answers").clone();
    seen
}

#[tokio::test]
async fn a_signal_that_arrived_before_the_time_of_its_wait_answers_it_after_that_time() {
    let h = fixture().await;
    let run = run_that_waits_an_hour(&h).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Delivered, 0)
    );
    h.advance_clock(PAST_THE_HOUR_SECONDS).await;
    let answers = next_answers_of_both_waits(&h).await;
    assert!(
        matches!(
            answers.as_slice(),
            [WaitFirstAnswer::SignalReceived { signal, .. }]
                if signal.payload == FIRST_APPROVAL
        ),
        "the signal arrived in time: {answers:?}"
    );
}

#[tokio::test]
async fn a_signal_that_arrives_after_the_time_of_its_wait_stays_buffered_for_the_next_wait() {
    let h = fixture().await;
    let run = run_that_waits_an_hour(&h).await;
    h.advance_clock(PAST_THE_HOUR_SECONDS).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1)
    );
    let answers = next_answers_of_both_waits(&h).await;
    assert!(
        matches!(
            answers.as_slice(),
            [
                WaitFirstAnswer::TimeReached { .. },
                WaitFirstAnswer::SignalReceived { signal, .. }
            ] if signal.payload == FIRST_APPROVAL
        ),
        "the time answers its wait and the next wait takes the signal: {answers:?}"
    );
}
