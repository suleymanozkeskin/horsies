//! Helpers of the tests of `workflow_engine::signals::calls_tests`.

use crate::durable::frontier::{DurableContext, DurableTaskRequest};
use crate::durable::waits::{ChangeOfMember, SignalArrival, WaitMember};
use crate::durable::{DurableBodyError, DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, RunningTestAttempt,
};
use crate::durable_test_support::signals::{
    at, durable, request, send, turn, until_hour, BodyFuture,
};
use perennial_core_db::db::TypedStatement;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::change_waiters::{
    run_change_waiter_pass, SeenToken, WatchedFact, WorkflowRunFact,
};
use perennial_core_store::workflow_engine::signals::SignalMatchKey;
use perennial_core_store::workflow_engine::start::WorkflowStartItem;
use std::time::Duration;
use uuid::Uuid;

pub(crate) static TEST_CHECKOUT: TypedStatement =
    TypedStatement::new("calls_tests_checkout", "SELECT 1", &[]);

/// The workflows of these tests: `dur.sig` (signals approval and ask),
/// `dur.peer` (signal ask) and `dur.pub` (signal ask, published value progress).
pub(crate) async fn calls_fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(
            durable("dur.sig")
                .with_signal("approval", 2)
                .with_signal("ask", 4),
        )
        .with_workflow(
            durable("dur.peer")
                .with_signal("ask", 4)
                .with_published_value("stage"),
        )
        .with_workflow(
            durable("dur.pub")
                .with_signal("ask", 4)
                .with_published_value("progress"),
        )
        .observing_all_definitions();
    GraphTestHarness::new(cfg).await
}

pub(crate) async fn execute(h: &GraphTestHarness, sql: &str, run: Uuid) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let _rows = client.execute(sql, &[&run]).await.expect("execute");
}

pub(crate) async fn pass(h: &GraphTestHarness) -> usize {
    run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("pass")
        .waiters_woken
}

pub(crate) fn keyed_start(
    h: &GraphTestHarness,
    workflow: &str,
    key: &str,
    input: &[u8],
) -> WorkflowStartItem {
    let mut item = WorkflowStartItem::new(workflow, Some(1), h.workflow_class_id, input.to_vec());
    item.once = Some(SendOnce::new(key, 3600).expect("once"));
    item
}

pub(crate) fn state_member(
    h: &GraphTestHarness,
    run: Uuid,
    seen_state_change_seq: i32,
) -> WaitMember {
    WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: at(h, run),
            fact: WorkflowRunFact::State,
        },
        after: SeenToken::StateChangeSeq(seen_state_change_seq),
    })
}

pub(crate) fn end_member(h: &GraphTestHarness, run: Uuid) -> WaitMember {
    WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: at(h, run),
            fact: WorkflowRunFact::End,
        },
        after: SeenToken::NotSeenYet,
    })
}

pub(crate) async fn park<F>(h: &GraphTestHarness, body: F)
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let parked = turn(h, body).await;
    assert!(
        matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }),
        "expected a suspend, got {:?}",
        parked.outcome
    );
}

/// Waits for `ask`, starts a step, waits for the second `ask` (keyed
/// "second") and returns: with the step running, the run enters ending.
pub(crate) async fn asks_then_ends_with_an_open_step(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    waits_for_ask_only(ctx).await?;
    let _open = ctx
        .start_task(DurableTaskRequest::new("t.echo", b"\"x\"".to_vec()))
        .await?;
    ctx.wait_first(&[second_ask()], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

/// Sends the second `ask` (match key "second") to a run.
pub(crate) async fn send_second_ask(h: &GraphTestHarness, run: Uuid, workflow: &str) {
    let mut second = request(h, run, workflow, "ask", b"2");
    second.match_key = SignalMatchKey::Key("second".to_owned());
    let _delivered = send(h, second).await.expect("delivered");
}

/// Drives a parked `asks_then_ends_with_an_open_step` run into ending: its
/// step task begins, then the second `ask` lets the body return.
pub(crate) async fn drive_into_ending(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
) -> RunningTestAttempt {
    park(h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    let running = h
        .claim_and_begin_one_task()
        .await
        .expect("the step task is due");
    send_second_ask(h, run, workflow).await;
    let ending = turn(h, |ctx| Box::pin(asks_then_ends_with_an_open_step(ctx))).await;
    assert!(
        matches!(ending.outcome, DurableTurnOutcome::Ending { .. }),
        "expected ending, got {:?}",
        ending.outcome
    );
    running
}

pub(crate) async fn waits_for_ask_only(ctx: &mut DurableContext) -> Result<(), DurableBodyError> {
    let ask = WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    ctx.wait_first(&[ask], until_hour()).await?;
    Ok(())
}

pub(crate) fn second_ask() -> WaitMember {
    WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::Key("second".to_owned()),
    })
}

/// Waits (bounded) until one session of the test database waits on a lock.
pub(crate) async fn wait_for_lock_waiter(h: &GraphTestHarness) -> bool {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    for _poll in 0..100 {
        let waiting: i64 = client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("activity")
            .get(0);
        if waiting > 0 {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}
