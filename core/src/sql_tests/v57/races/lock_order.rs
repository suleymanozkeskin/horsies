//! A race of the workflow run lock order: two durable function runs that
//! signal each other in frontiers that overlap. Each frontier takes its own
//! run row, then lock X of both runs in ascending lock key, so the two
//! serialize and neither deadlocks.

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

use super::harness::{run_lock_key, wait_until_blocked_count, Holder, LockWait};
use super::support::{at, declared, signals_fixture, until_hour, APPROVAL, DURABLE, GO};
use crate::broker::core_rows::StatementLog;
use crate::core::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::durable::recorded_calls::RecordedSignal;
use crate::workflow_engine::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, DurableTurnOutcome,
};
use crate::workflow_engine::port_tests::support::{DurableBodyFuture, GraphTestHarness};
use crate::workflow_engine::signals::{SignalDedup, SignalMatchKey, SignalSendRequest};
use crate::workflow_engine::wake_up::BegunWakeUp;

/// A body that signals `peer` once (a recorded signal), then waits for
/// [`APPROVAL`]: its run stays open, so the peer's signal to it never meets
/// an ended run, whichever frontier commits first.
fn signals(
    h: &GraphTestHarness,
    peer: Uuid,
) -> impl for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> {
    let request = SignalSendRequest {
        target: at(h, peer),
        expected_workflow_name: Some(DURABLE.to_owned()),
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
) -> crate::workflow_engine::durable::DurableWakeUpReport {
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
            "SELECT count(*) FROM horsies.horsies_workflow_run_signals WHERE workflow_run_id = $1",
            &[&run],
        )
        .await;
        assert_eq!(signals, 1, "one signal from the other run");
    }
    h.teardown().await;
}
