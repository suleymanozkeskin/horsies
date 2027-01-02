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
use std::time::Duration;

use uuid::Uuid;

use super::change_waits::{pass_delivers, register, registration_first, waiters_and_notices};
use super::harness::{wait_until_blocked_by, wait_until_blocked_count, Holder, LockWait};
use super::support::{at, durable, hand_off, HandOff, APPROVAL, DURABLE};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
    DurableTurnOutcome, DurableWakeUpReport,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_durable::durable_test_support::run_end::send_test_signal;
use perennial_core_model::core::value_codec::CodecRole;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::change_waiters::{
    MemberFactRead, ObservedFact, SeenToken, WatchedFact, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTaskNodeSpec, GraphTimerTarget,
};
use perennial_core_store::workflow_engine::stored_run::StoredObservedFact;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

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
    ctx.publish(PROGRESS, value.to_string().as_bytes()).await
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
    value_of(h, publisher, PROGRESS).await
}

/// The published value `name` of the workflow run `publisher`, as a wait watches it.
async fn value_of(h: &GraphTestHarness, publisher: Uuid, name: &str) -> WatchedFact {
    let observer = h.db.connect().await;
    let value_name_id: i32 = observer
        .query_one(
            "SELECT value_name_id FROM perennial.perennial_value_names WHERE owner_kind = 2 AND name = $1",
            &[&name],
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
            "SELECT step_seq FROM perennial.perennial_workflow_run_published_values WHERE workflow_run_id = $1",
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
                perennial_core_store::workflow_engine::stored_run::StoredObservedFact::WorkflowPublished {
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

/// A graph whose signal wait and whose task each publish a value.
const GRAPH_PUBLISHER: &str = "wf.pub";
const DECISION: &str = "decision";
const RECEIPT: &str = "receipt";

async fn publishing_graph() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(
            WorkflowSpecConfig::graph(GRAPH_PUBLISHER)
                .with_signal(APPROVAL, 8)
                .with_published_value(DECISION)
                .with_published_value(RECEIPT),
        )
        .with_workflow(durable(DURABLE))
        .observing_all_definitions();
    let mut h = GraphTestHarness::new(cfg).await;
    h.on_task("t.a", |_| TaskHandlerOutcome::Completed(b"42".to_vec()));
    h.register_builder(GRAPH_PUBLISHER, 1, |_| {
        let wait = GraphSignalWaitNodeSpec {
            signal_name: APPROVAL.to_owned(),
            match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
            match_key: perennial_core_store::workflow_engine::signals::WaitMatchKey::NotGiven,
            until: GraphTimerTarget::after_duration(Duration::from_secs(3_600)),
            publish_as: Some(DECISION.to_owned()),
        };
        let mut task = GraphTaskNodeSpec::new("t.a");
        task.publish_as = Some(RECEIPT.to_owned());
        Ok(GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::signal_wait(1, "approval", wait, vec![]),
                GraphNodeSpec::task(2, "pay", task, vec![]),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)]),
        })
    });
    h
}

/// The stored form of a published value is the one of its step: the payload of a signal
/// and the output of a task have other codec roles than a value that a body publishes.
#[tokio::test]
async fn a_published_value_names_the_codec_role_of_the_step_that_published_it() {
    let h = publishing_graph().await;
    let publisher = h.start_graph(GRAPH_PUBLISHER, 1, b"{}").await;
    send_test_signal(&h, publisher, GRAPH_PUBLISHER, APPROVAL, b"\"yes\"")
        .await
        .expect("the signal is accepted");
    let _ = h.drive_until_quiescent(None, 20).await;
    let waiter = h.start_graph(DURABLE, 1, b"{}").await;
    for (name, role) in [
        (DECISION, CodecRole::SignalPayload),
        (RECEIPT, CodecRole::Output),
    ] {
        let watched = value_of(&h, publisher, name).await;
        let read = register(&h, watched, SeenToken::NotSeenYet, waiter).await;
        let MemberFactRead::Changed(StoredObservedFact::WorkflowPublished {
            codec_role,
            codec_root,
            ..
        }) = read
        else {
            panic!("the published value {name}, got {read:?}");
        };
        assert_eq!((codec_role, codec_root), (role, publisher), "{name}");
    }
    h.teardown().await;
}
