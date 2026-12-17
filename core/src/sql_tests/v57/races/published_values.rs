//! Races of a wait on another run's published value against that run's
//! publish. A publishing frontier takes lock X of its run, and the wait's
//! registration takes lock S of it, so they serialize: a registration first
//! is followed by the publish's notice, which the change-waiter pass
//! delivers; a publish first is read by the registration, which answers the
//! new publish at once and leaves no waiter row.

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

use super::change_waits::{pass_delivers, register, registration_first, waiters_and_notices};
use super::harness::{wait_until_blocked_by, wait_until_blocked_count, Holder, LockWait};
use super::support::{at, durable, hand_off, HandOff, APPROVAL, DURABLE};
use crate::broker::core_rows::StatementLog;
use crate::workflow_engine::change_waiters::{
    MemberFactRead, ObservedFact, SeenToken, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext,
    DurablePublishOutcome, DurableRunOptions, DurableTurnOutcome, DurableWakeUpReport,
};
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};
use crate::workflow_engine::wake_up::BegunWakeUp;

/// A durable function that publishes [`PROGRESS`].
const PUBLISHER: &str = "dur.pub";
/// The published value of [`PUBLISHER`].
const PROGRESS: &str = "progress";
/// The fact kind of one published value (`fact_kind` 3).
const VALUE_FACT: i16 = 3;

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(durable(PUBLISHER).with_published_value(PROGRESS))
        .with_workflow(durable(DURABLE).with_signal(APPROVAL, 8))
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

/// The code of [`PUBLISHER`]: `count` publishes of [`PROGRESS`] (a replay
/// repeats none of the earlier ones), then a yield.
async fn publishes_then_yields(
    ctx: &mut DurableContext,
    count: u8,
) -> Result<DurableBodyResult, DurableBodyError> {
    for value in 1..=count {
        publish(ctx, value).await?;
    }
    Ok(DurableBodyResult::Yield)
}

async fn publish(ctx: &mut DurableContext, value: u8) -> Result<(), DurableBodyError> {
    let published = ctx.publish(PROGRESS, value.to_string().as_bytes()).await?;
    assert!(
        matches!(published, DurablePublishOutcome::Published { .. }),
        "got {published:?}"
    );
    Ok(())
}

/// The code of [`PUBLISHER`]: `replayed` publishes that an earlier wake-up
/// recorded, the hand-off, one new publish, then a yield.
async fn publishes_after_the_hand_off(
    ctx: &mut DurableContext,
    replayed: u8,
    hand_off: HandOff,
) -> Result<DurableBodyResult, DurableBodyError> {
    for value in 1..=replayed {
        publish(ctx, value).await?;
    }
    hand_off.meet().await;
    publish(ctx, replayed + 1).await?;
    Ok(DurableBodyResult::Yield)
}

/// Runs the begun wake-up of [`PUBLISHER`] with one new publish after
/// `replayed` recorded ones and the hand-off before it.
async fn turn_on(
    h: &GraphTestHarness,
    begun: &BegunWakeUp,
    replayed: u8,
    hand_off: HandOff,
) -> DurableWakeUpReport {
    run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        move |ctx| Box::pin(publishes_after_the_hand_off(ctx, replayed, hand_off)),
    )
    .await
    .expect("the wake-up")
}

/// The published value [`PROGRESS`] of `publisher`, as a wait watches it.
async fn progress_of(h: &GraphTestHarness, publisher: Uuid) -> WatchedFact {
    let observer = h.db.connect().await;
    let value_name_id: i32 = observer
        .query_one(
            "SELECT value_name_id FROM horsies.horsies_value_names WHERE owner_kind = 2 AND name = $1",
            &[&PROGRESS],
        )
        .await
        .expect("the value name")
        .get(0);
    WatchedFact::WorkflowRun {
        run: at(h, publisher),
        fact: WorkflowRunFact::PublishedValue { value_name_id },
    }
}

/// The step of the last publish of [`PROGRESS`] by `publisher`.
async fn published_step(h: &GraphTestHarness, publisher: Uuid) -> i32 {
    let observer = h.db.connect().await;
    observer
        .query_one(
            "SELECT step_seq FROM horsies.horsies_workflow_run_published_values WHERE workflow_run_id = $1",
            &[&publisher],
        )
        .await
        .expect("the published value")
        .get(0)
}

#[tokio::test]
async fn a_publish_that_waits_for_a_value_wait_registration_writes_the_notice_and_the_pass_wakes_the_waiter(
) {
    let h = fixture().await;
    let publisher = h.start_graph(PUBLISHER, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let progress = progress_of(&h, publisher).await;
    let begun = h.begin_next_wake_up_of(PUBLISHER).await;
    let (hand_off, ready, go) = hand_off();
    let (turn, ()) = tokio::join!(turn_on(&h, &begun, 0, hand_off), async {
        ready.await.expect("the code reached its publish");
        let let_the_publish_go = async { go.send(()).expect("the code waits") };
        registration_first(
            &h,
            progress,
            SeenToken::NotSeenYet,
            waiter,
            let_the_publish_go,
            LockWait::Advisory,
        )
        .await;
    });
    assert!(
        matches!(turn.outcome, DurableTurnOutcome::Yield { .. }),
        "got {:?}",
        turn.outcome
    );
    assert_eq!(
        waiters_and_notices(&h, publisher, VALUE_FACT).await,
        (1, 1),
        "the publish's notice statement saw the waiter row"
    );
    assert_eq!(pass_delivers(&h, waiter, VALUE_FACT).await, (1, 1));
    h.teardown().await;
}

#[tokio::test]
async fn a_value_wait_registration_that_waits_for_a_publish_answers_the_new_publish_and_leaves_no_row(
) {
    let h = fixture().await;
    let publisher = h.start_graph(PUBLISHER, 1, b"{}").await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    let _first = h
        .durable_turn_of(PUBLISHER, |ctx| Box::pin(publishes_then_yields(ctx, 1)))
        .await;
    let seen = published_step(&h, publisher).await;
    let progress = progress_of(&h, publisher).await;
    let begun = h.begin_next_wake_up_of(PUBLISHER).await;
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    let (hand_off, ready, go) = hand_off();
    let (turn, read) = tokio::join!(turn_on(&h, &begun, 1, hand_off), async {
        ready.await.expect("the code reached its second publish");
        gate.begin().await;
        gate.lock_run_exclusive(publisher).await;
        go.send(()).expect("the code waits");
        let _publish_waits = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
        let token = SeenToken::PublishCount(1);
        let (read, ()) = tokio::join!(register(&h, progress, token, waiter), async {
            let _registration_queues_behind_the_publish =
                wait_until_blocked_count(&observer, gate.pid(), LockWait::Advisory, 2).await;
            gate.rollback().await;
        });
        read
    });
    assert!(
        matches!(turn.outcome, DurableTurnOutcome::Yield { .. }),
        "got {:?}",
        turn.outcome
    );
    let newer = published_step(&h, publisher).await;
    assert!(newer > seen, "the second publish moved the value");
    assert!(
        matches!(
            &read,
            MemberFactRead::Changed(
                crate::workflow_engine::durable::journal_state::StoredObservedFact::WorkflowPublished {
                    step_seq,
                    value_name_id,
                    ..
                }
            ) if *step_seq == newer && matches!(progress, WatchedFact::WorkflowRun { fact: WorkflowRunFact::PublishedValue { value_name_id: watched }, .. } if watched == *value_name_id)
        ),
        "the registration read the publish that held the run: {read:?}"
    );
    assert_eq!(waiters_and_notices(&h, publisher, VALUE_FACT).await, (0, 0));
    h.teardown().await;
}
