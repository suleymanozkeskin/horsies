//! Races of the workflow run lock order.
//!
//! - Two durable function runs that signal each other in frontiers that
//!   overlap. Each frontier takes its own run row, then lock X of both runs in
//!   ascending lock key, so the two serialize and neither deadlocks.
//! - A run that commands another run while that run signals it. The command
//!   takes the run rows of both in ascending id order, then lock X of both in
//!   ascending lock key: it holds no lock X while it waits for a row, and no
//!   higher lock X while it waits for a lower one.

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

use super::harness::{
    run_lock_key, wait_until_blocked_by, wait_until_blocked_count, wait_until_lock_waiters, Holder,
    LockWait,
};
use super::support::{
    at, declared, hand_off, signals_fixture, until_hour, HandOff, APPROVAL, DURABLE, GO,
};
use perennial_core_durable::durable::recorded_calls::{RecordedEndRequest, RecordedSignal};
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTurnOutcome,
    DurableWakeUpReport,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness,
};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::signals::{
    EndRequestAnswer, SignalDedup, SignalMatchKey, SignalSendRequest,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// A body that signals `peer` once (a recorded signal), then waits for
/// [`APPROVAL`]: its run stays open, so the peer's signal to it never meets
/// an ended run, whichever frontier commits first.
fn signals(
    h: &GraphTestHarness,
    peer: Uuid,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let request = SignalSendRequest {
        target: at(h, peer),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            DURABLE.to_owned(),
        ),
        signal_name: GO.to_owned(),
        payload: b"1".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("a request id"),
    };
    move |ctx| {
        Box::pin(async move {
            let sent = ctx.signal(request).await?;
            assert!(
                matches!(sent, RecordedSignal::Accepted { .. }),
                "the recorded signal: {sent:?}"
            );
            ctx.wait_first(&[declared(APPROVAL)], until_hour()).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

async fn turn(
    h: &GraphTestHarness,
    begun: &BegunWakeUp,
    peer: Uuid,
) -> perennial_core_durable::durable::DurableWakeUpReport {
    run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        signals(h, peer),
    )
    .await
    .expect("the wake-up")
}

#[tokio::test]
async fn two_frontiers_that_signal_each_other_at_once_take_lock_x_in_key_order_and_both_commit() {
    let h = signals_fixture().await;
    let run_a = h.start_graph(DURABLE, 1, b"{}").await;
    let run_b = h.start_graph(DURABLE, 1, b"{}").await;
    let begun_one = h.begin_next_wake_up_of(DURABLE).await;
    let begun_two = h.begin_next_wake_up_of(DURABLE).await;
    let (begun_a, begun_b) = if begun_one.workflow_run_id == run_a {
        (begun_one, begun_two)
    } else {
        (begun_two, begun_one)
    };
    assert_eq!(
        (begun_a.workflow_run_id, begun_b.workflow_run_id),
        (run_a, run_b)
    );
    let observer = h.db.connect().await;
    let lower = if run_lock_key(&observer, run_a).await <= run_lock_key(&observer, run_b).await {
        run_a
    } else {
        run_b
    };
    let gate = Holder::connect(h.db.url()).await;
    gate.begin().await;
    gate.lock_run_exclusive(lower).await;
    let (report_a, report_b, ()) = tokio::join!(
        turn(&h, &begun_a, run_b),
        turn(&h, &begun_b, run_a),
        async {
            let _both_wait =
                wait_until_blocked_count(&observer, gate.pid(), LockWait::Advisory, 2).await;
            gate.rollback().await;
        }
    );
    for report in [&report_a, &report_b] {
        assert!(
            matches!(report.outcome, DurableTurnOutcome::Suspend { .. }),
            "got {:?}",
            report.outcome
        );
    }
    for run in [run_a, run_b] {
        let signals = super::harness::count(
            &observer,
            "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
            &[&run],
        )
        .await;
        assert_eq!(signals, 1, "one signal from the other run");
    }
    h.teardown().await;
}

// ---------------------------------------------------------------------------
// A recorded command
// ---------------------------------------------------------------------------

/// The end window of the recorded end requests: no race sees it pass.
const END_WINDOW: Duration = Duration::from_secs(3_600);

/// Starts two runs of [`DURABLE`] and begins the wake-up of each.
async fn two_begun(h: &GraphTestHarness) -> [BegunWakeUp; 2] {
    let _one = h.start_graph(DURABLE, 1, b"{}").await;
    let _two = h.start_graph(DURABLE, 1, b"{}").await;
    [
        h.begin_next_wake_up_of(DURABLE).await,
        h.begin_next_wake_up_of(DURABLE).await,
    ]
}

/// A body that waits at the hand-off, requests the end of `target` as a
/// recorded command, then waits for [`APPROVAL`].
fn commands_the_end_of(
    h: &GraphTestHarness,
    target: Uuid,
    hand_off: HandOff,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let location = at(h, target);
    move |ctx| {
        Box::pin(async move {
            hand_off.meet().await;
            let answer = ctx.request_end(location, END_WINDOW, "a race test").await?;
            assert!(
                matches!(
                    answer,
                    RecordedEndRequest::Answered(EndRequestAnswer::Recorded { .. })
                ),
                "the recorded end request: {answer:?}"
            );
            ctx.wait_first(&[declared(APPROVAL)], until_hour()).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// A body that waits at the hand-off, then does what [`signals`] does.
fn signals_after(
    h: &GraphTestHarness,
    peer: Uuid,
    hand_off: HandOff,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let body = signals(h, peer);
    move |ctx| {
        Box::pin(async move {
            hand_off.meet().await;
            body(ctx).await
        })
    }
}

/// Runs the begun wake-up with `body`; a failed statement is its error.
async fn turn_of<F>(
    h: &GraphTestHarness,
    begun: &BegunWakeUp,
    body: F,
) -> Result<DurableWakeUpReport, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
}

fn assert_suspended(who: &str, report: &Result<DurableWakeUpReport, BrokerError>) {
    assert!(
        matches!(
            report,
            Ok(DurableWakeUpReport {
                outcome: DurableTurnOutcome::Suspend { .. },
                ..
            })
        ),
        "the wake-up of {who}: {report:?}"
    );
}

/// The commander has the lower id, so its own row comes first. It waits at the
/// gate for its own lock X; then the frontier of its target starts, which
/// takes the row of the target and needs the commander's lock X.
#[tokio::test]
async fn a_command_and_a_signal_from_its_target_to_the_commander_at_once_both_commit() {
    let h = signals_fixture().await;
    let mut pair = two_begun(&h).await;
    pair.sort_by_key(|begun| begun.workflow_run_id);
    let [commander, target] = pair;
    let observer = h.db.connect().await;
    let gate = Holder::connect(h.db.url()).await;
    let (command_point, command_ready, command_go) = hand_off();
    let (signal_point, signal_ready, signal_go) = hand_off();
    let command = commands_the_end_of(&h, target.workflow_run_id, command_point);
    let signal = signals_after(&h, commander.workflow_run_id, signal_point);
    let (command, signal, ()) = tokio::join!(
        turn_of(&h, &commander, command),
        turn_of(&h, &target, signal),
        async {
            command_ready.await.expect("the commander's code runs");
            signal_ready.await.expect("the target's code runs");
            gate.begin().await;
            gate.lock_run_exclusive(commander.workflow_run_id).await;
            command_go.send(()).expect("the commander's code waits");
            let _command = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
            signal_go.send(()).expect("the target's code waits");
            wait_until_lock_waiters(&observer, LockWait::AnyLock, 2).await;
            gate.rollback().await;
        }
    );
    assert_suspended("the commander", &command);
    assert_suspended("the target", &signal);
    h.teardown().await;
}

/// The commander has the higher lock key. The gate holds lock X of its target,
/// so the command waits for it: the commander's own lock X is still free.
#[tokio::test]
async fn a_command_that_waits_for_the_lower_lock_x_of_its_target_holds_no_lock_x_of_its_own_run() {
    let h = signals_fixture().await;
    let observer = h.db.connect().await;
    let [one, two] = two_begun(&h).await;
    let key_one = run_lock_key(&observer, one.workflow_run_id).await;
    let key_two = run_lock_key(&observer, two.workflow_run_id).await;
    let (commander, target) = if key_one > key_two {
        (one, two)
    } else {
        (two, one)
    };
    let gate = Holder::connect(h.db.url()).await;
    let (point, ready, go) = hand_off();
    let command = commands_the_end_of(&h, target.workflow_run_id, point);
    let (command, own_lock_is_free) = tokio::join!(turn_of(&h, &commander, command), async {
        ready.await.expect("the commander's code runs");
        gate.begin().await;
        gate.lock_run_exclusive(target.workflow_run_id).await;
        go.send(()).expect("the commander's code waits");
        let _command = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
        let free: bool = gate
            .query(
                "SELECT pg_try_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
                &[&LOCK_NS_WORKFLOW_RUN, &commander.workflow_run_id],
            )
            .await
            .first()
            .map(|row| row.get(0))
            .expect("one row");
        gate.rollback().await;
        free
    });
    assert!(
        own_lock_is_free,
        "the command waits for the lower lock X and holds the higher one"
    );
    assert_suspended("the commander", &command);
    h.teardown().await;
}
