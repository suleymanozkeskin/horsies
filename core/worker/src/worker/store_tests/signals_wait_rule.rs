//! The tests of `workflow_engine::signals::wait_rule_tests` that use the layer worker.

use crate::worker_test_support::signals_wait_rule::{keep, kept, Slot, SECOND_APPROVAL};
use perennial_core_durable::durable::frontier::{DurableContext, DurableTaskRequest};
use perennial_core_durable::durable::waits::{WaitAllAnswer, WaitFirstAnswer, WaitMember};
use perennial_core_durable::durable::{DurableBodyError, DurableBodyResult};
use perennial_core_durable::durable_test_support::graph_harness::GraphTestHarness;
use perennial_core_durable::durable_test_support::signals::{
    approval, count, finish_step_tasks, fixture, turn, until_hour,
};
use perennial_core_durable::durable_test_support::signals_wait_rule::{
    early_approval, send_approval, suspends, told, FIRST_APPROVAL, WAITER,
};
use perennial_core_store::workflow_engine::signals::{SignalDelivery, SignalSendAnswer};
use std::sync::Arc;
use uuid::Uuid;

const THIRD_APPROVAL: &[u8] = b"\"third\"";

const UNCONSUMED_SIGNALS: &str = "SELECT count(*) FROM perennial.perennial_workflow_run_signals \
     WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NULL";

// ---------------------------------------------------------------------------
// The members of a wait for all against its early signal
// ---------------------------------------------------------------------------

/// Starts one step and waits for `members` members that all name it, or an
/// early approval; then waits for an approval.
async fn waits_for_its_step_then_for_an_approval(
    ctx: &mut DurableContext,
    members: usize,
    all: Slot<WaitAllAnswer>,
    next: Slot<WaitFirstAnswer>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let step = ctx
        .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
        .await?;
    let members = vec![WaitMember::Step(step); members];
    let waited = ctx
        .wait_all(&members, &[early_approval()], until_hour())
        .await?;
    keep(&all, waited);
    keep(&next, ctx.wait_first(&[approval()], until_hour()).await?);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Starts a run of [`WAITER`] with an open wait for all on one step.
async fn run_that_waits_for_its_step(h: &GraphTestHarness, members: usize) -> Uuid {
    let run = h.start_graph(WAITER, 1, b"{}").await;
    suspends(h, move |ctx| {
        Box::pin(waits_for_its_step_then_for_an_approval(
            ctx,
            members,
            Arc::default(),
            Arc::default(),
        ))
    })
    .await;
    run
}

/// The answer of the wait for all in the next wake-up, and of the wait after it.
async fn next_answers(
    h: &GraphTestHarness,
    members: usize,
) -> (Option<WaitAllAnswer>, Option<WaitFirstAnswer>) {
    let all: Slot<WaitAllAnswer> = Arc::default();
    let next: Slot<WaitFirstAnswer> = Arc::default();
    let (all_slot, next_slot) = (Arc::clone(&all), Arc::clone(&next));
    let _report = turn(h, move |ctx| {
        Box::pin(waits_for_its_step_then_for_an_approval(
            ctx, members, all_slot, next_slot,
        ))
    })
    .await;
    (kept(&all), kept(&next))
}

#[tokio::test]
async fn a_wait_for_all_ends_by_a_last_member_that_ended_before_the_early_signal_arrived() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step(&h, 1).await;
    finish_step_tasks(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1),
        "the last member ended first"
    );
    let (all, next) = next_answers(&h, 1).await;
    assert!(
        matches!(all, Some(WaitAllAnswer::AllEnded { .. })),
        "the last member answers the wait: {all:?}"
    );
    assert!(
        matches!(
            &next,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == FIRST_APPROVAL
        ),
        "the next wait takes the approval: {next:?}"
    );
}

#[tokio::test]
async fn an_early_signal_that_was_answered_delivered_answers_a_wait_for_all_before_a_later_end() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Delivered, 0)
    );
    finish_step_tasks(&h, 1).await;
    let (all, _next) = next_answers(&h, 1).await;
    assert!(
        matches!(
            &all,
            Some(WaitAllAnswer::EarlySignal { member: 0, signal })
                if signal.payload == FIRST_APPROVAL
        ),
        "the signal came first: {all:?}"
    );
}

#[tokio::test]
async fn the_end_of_a_step_that_a_wait_for_all_names_twice_ends_both_members() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step(&h, 2).await;
    finish_step_tasks(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1),
        "one end answers both members"
    );
    let (all, _next) = next_answers(&h, 2).await;
    assert!(
        matches!(&all, Some(WaitAllAnswer::AllEnded { members }) if members.len() == 2),
        "both members answer the wait: {all:?}"
    );
}

// ---------------------------------------------------------------------------
// The member of a wait for first against its signal
// ---------------------------------------------------------------------------

/// Starts one step and waits for it or an approval; then waits for an approval.
async fn waits_for_its_step_or_an_approval(
    ctx: &mut DurableContext,
    first: Slot<WaitFirstAnswer>,
    next: Slot<WaitFirstAnswer>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let step = ctx
        .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
        .await?;
    let waited = ctx
        .wait_first(&[WaitMember::Step(step), approval()], until_hour())
        .await?;
    keep(&first, waited);
    keep(&next, ctx.wait_first(&[approval()], until_hour()).await?);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Starts a run of [`WAITER`] with an open wait for its step or an approval.
async fn run_that_waits_for_its_step_or_an_approval(h: &GraphTestHarness) -> Uuid {
    let run = h.start_graph(WAITER, 1, b"{}").await;
    suspends(h, |ctx| {
        Box::pin(waits_for_its_step_or_an_approval(
            ctx,
            Arc::default(),
            Arc::default(),
        ))
    })
    .await;
    run
}

/// The answer of the wait for first in the next wake-up, and of the wait after it.
async fn next_first_answers(
    h: &GraphTestHarness,
) -> (Option<WaitFirstAnswer>, Option<WaitFirstAnswer>) {
    let first: Slot<WaitFirstAnswer> = Arc::default();
    let next: Slot<WaitFirstAnswer> = Arc::default();
    let (first_slot, next_slot) = (Arc::clone(&first), Arc::clone(&next));
    let _report = turn(h, move |ctx| {
        Box::pin(waits_for_its_step_or_an_approval(
            ctx, first_slot, next_slot,
        ))
    })
    .await;
    (kept(&first), kept(&next))
}

#[tokio::test]
async fn a_wait_for_first_ends_by_a_member_that_ended_before_the_signal_arrived() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step_or_an_approval(&h).await;
    finish_step_tasks(&h, 1).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Buffered, 1),
        "the member ended first"
    );
    let (first, next) = next_first_answers(&h).await;
    assert!(
        matches!(first, Some(WaitFirstAnswer::StepEnded { member: 0, .. })),
        "the member answers the wait: {first:?}"
    );
    assert!(
        matches!(
            &next,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == FIRST_APPROVAL
        ),
        "the next wait takes the approval: {next:?}"
    );
}

#[tokio::test]
async fn a_delivered_signal_takes_no_place_in_the_buffer_when_a_member_ends_after_it() {
    let h = fixture().await;
    let run = run_that_waits_for_its_step_or_an_approval(&h).await;
    assert_eq!(
        told(&h, run, FIRST_APPROVAL).await,
        (SignalDelivery::Delivered, 0)
    );
    finish_step_tasks(&h, 1).await;
    let second = send_approval(&h, run, SECOND_APPROVAL).await;
    let third = send_approval(&h, run, THIRD_APPROVAL).await;
    assert!(
        matches!(
            &third,
            Ok(SignalSendAnswer::Accepted {
                delivery: SignalDelivery::Buffered,
                buffered: 2,
                ..
            })
        ),
        "two approvals fit the buffer of two: {third:?}, after {second:?}"
    );
    let (first, next) = next_first_answers(&h).await;
    assert!(
        matches!(
            &first,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == FIRST_APPROVAL
        ),
        "the wait takes the delivered approval: {first:?}"
    );
    assert!(
        matches!(
            &next,
            Some(WaitFirstAnswer::SignalReceived { signal, .. })
                if signal.payload == SECOND_APPROVAL
        ),
        "the next wait takes the older of the buffered approvals: {next:?}"
    );
    assert_eq!(count(&h, UNCONSUMED_SIGNALS, run).await, 1);
}
