//! Races at one key of a run limit with one place that a full key waits
//! for. Every path that moves a place takes the key's limit key lock before
//! its first row: an end of the holder, an arrival, a cancel of a waiter and
//! the deadline pass serialize on it, and none of them deadlocks. The lease
//! expiry pass moves no place and takes no limit key lock.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{finishes_without_waiting, wait_until_blocked_by, LockWait};
use super::support::{checkout_statement, pid_in};
use super::task_support::{
    end_row, entry_state, key_rows, limited_item, place_holder, register_built_in_codes, sent,
    take_entry, KeyRows,
};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    apply_send_items_on_tx, SendItemOutcome, SendLimitDisposition, SendMode,
};
use perennial_core_store::broker::expiry_and_orphans::{run_deadline_pass, run_lease_expiry_pass};
use perennial_core_store::broker::task_run_cancel::test_cancels::cancel_of;
use perennial_core_store::broker::task_run_cancel::{
    cancel_task_run, CancelScope, CancelTaskRunCause, CancelTaskRunOutcome,
};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, TaskSendDeadline,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The largest batch of one pass in these races.
const PASS_BATCH: i32 = 64;

/// A begun holder of the key's place and, when `with_waiter`, a waiter
/// behind it. Returns the holder's fence and the waiter.
async fn holder_and_waiter(
    fx: &TaskSendFixture,
    observer: &Client,
    with_waiter: bool,
) -> (AttemptFence, Option<Uuid>) {
    let (holder, holds) = sent(fx, &limited_item(fx, "holder")).await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "got {holds:?}"
    );
    let waiter = if with_waiter {
        let (waiter, waits) = sent(fx, &limited_item(fx, "waiter")).await;
        assert!(
            matches!(waits, SendLimitDisposition::WaitingForPlace { .. }),
            "got {waits:?}"
        );
        Some(waiter)
    } else {
        None
    };
    (take_entry(fx, observer, holder, 3).await, waiter)
}

/// Runs `waiter` while `end` holds the key's limit key lock with its end
/// written and not committed; commits the end once `waiter` waits for it.
async fn beside_a_held_end<T>(
    fx: &TaskSendFixture,
    observer: &Client,
    end: &EndTaskRunItem,
    waiter: impl std::future::Future<Output = T>,
) -> T {
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ender = pid_in(&mut tx, deadline).await;
    let written = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(end),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the end");
    assert!(written
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_applied_or_already()));
    let (output, ()) = tokio::join!(waiter, async {
        let _waits = wait_until_blocked_by(observer, ender, LockWait::Advisory).await;
        tx.commit(deadline).await.expect("commit the end");
    });
    output
}

/// Sends one more run of the limited task and returns its id and disposition.
async fn arrival(fx: &TaskSendFixture) -> (Uuid, SendLimitDisposition) {
    sent(fx, &limited_item(fx, "arrival")).await
}

fn completed(fx: &TaskSendFixture, fence: AttemptFence) -> EndTaskRunItem {
    EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()))
}

/// One batch ends the holder of the place and the first waiter of the line, as
/// the ending of a workflow run does with its open steps: the place goes to the
/// next waiter that still runs, and to no run of the batch.
#[tokio::test]
async fn a_batch_that_ends_a_holder_and_a_waiter_gives_the_place_to_a_run_that_still_waits() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    register_built_in_codes(&observer).await;
    let (holder, _holds) = sent(&fx, &limited_item(&fx, "holder")).await;
    let (first, _waits) = sent(&fx, &limited_item(&fx, "first")).await;
    let (second, _waits) = sent(&fx, &limited_item(&fx, "second")).await;
    assert!(holder < first, "the batch ends its items in run id order");
    end_batch(&fx, &[cancelled(&fx, holder), cancelled(&fx, first)]).await;
    assert_eq!(place_holder(&observer).await, Some(second));
    assert_eq!(entry_state(&observer, second).await, Some(1));
    assert_eq!(
        key_rows(&observer).await,
        KeyRows {
            places_held: 1,
            waiters: 0,
            keys: 1
        }
    );
    end_batch(&fx, &[cancelled(&fx, second)]).await;
    assert_eq!(
        key_rows(&observer).await,
        KeyRows {
            places_held: 0,
            waiters: 0,
            keys: 0
        }
    );
}

fn cancelled(fx: &TaskSendFixture, run: Uuid) -> EndTaskRunItem {
    let cause = CancelTaskRunCause::Operator;
    let (by, code) = (cause.ended_by(), cause.error_code());
    EndTaskRunItem::cancelled(run, fx.period_14d_class, by, code)
}

/// Ends `items` in one batch and commits it.
async fn end_batch(fx: &TaskSendFixture, items: &[EndTaskRunItem]) {
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let options = EndBatchOptions::default();
    let written =
        end_task_run_batch_in_tx(&mut tx, StatementLog::Off, None, items, options, deadline)
            .await
            .expect("the ends");
    assert!(written
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_applied_or_already()));
    tx.commit(deadline).await.expect("commit the ends");
}

#[tokio::test]
async fn an_arrival_that_waits_for_a_held_end_joins_the_line_behind_the_promoted_waiter() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (holder, waiter) = holder_and_waiter(&fx, &observer, true).await;
    let waiter = waiter.expect("a waiter");
    let (arrived, waits) =
        beside_a_held_end(&fx, &observer, &completed(&fx, holder), arrival(&fx)).await;
    assert!(
        matches!(waits, SendLimitDisposition::WaitingForPlace { .. }),
        "the arrival waits behind the earlier waiter: {waits:?}"
    );
    assert_eq!(
        place_holder(&observer).await,
        Some(waiter),
        "the waiter is promoted"
    );
    assert_eq!(entry_state(&observer, waiter).await, Some(1));
    assert_eq!(entry_state(&observer, arrived).await, Some(6));
    assert_eq!(
        key_rows(&observer).await,
        KeyRows {
            places_held: 1,
            waiters: 1,
            keys: 1
        }
    );
}

#[tokio::test]
async fn a_cancel_of_a_waiter_that_waits_for_a_held_end_cancels_the_promoted_run_and_frees_the_key()
{
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (holder, waiter) = holder_and_waiter(&fx, &observer, true).await;
    let waiter = waiter.expect("a waiter");
    let cancel = cancel_of(
        waiter,
        Some(fx.period_14d_class),
        CancelTaskRunCause::Operator,
        CancelScope::StopIfRunning,
    );
    let answer = beside_a_held_end(
        &fx,
        &observer,
        &completed(&fx, holder),
        cancel_task_run(&fx.core, StatementLog::Off, &cancel, None),
    )
    .await;
    assert!(
        matches!(answer, Ok(CancelTaskRunOutcome::Cancelled { .. })),
        "the cancel finds the waiter promoted and not begun: {answer:?}"
    );
    assert_eq!(end_row(&observer, waiter).await.outcome, 3);
    assert_eq!(end_row(&observer, holder.task_run_id).await.outcome, 1);
    assert_eq!(
        key_rows(&observer).await,
        KeyRows {
            places_held: 0,
            waiters: 0,
            keys: 0
        },
        "no holder and no waiter: the key's rows are deleted"
    );
}

#[tokio::test]
async fn an_arrival_that_waits_for_a_held_end_of_the_only_holder_takes_the_freed_place() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (holder, _no_waiter) = holder_and_waiter(&fx, &observer, false).await;
    let (arrived, holds) =
        beside_a_held_end(&fx, &observer, &completed(&fx, holder), arrival(&fx)).await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "no waiter is left beside a free place: {holds:?}"
    );
    assert_eq!(place_holder(&observer).await, Some(arrived));
    assert_eq!(
        key_rows(&observer).await,
        KeyRows {
            places_held: 1,
            waiters: 0,
            keys: 1
        }
    );
}

#[tokio::test]
async fn a_deadline_pass_that_waits_for_a_held_reaper_end_expires_the_promoted_waiter_and_frees_the_key(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (holder, holds) = sent(&fx, &limited_item(&fx, "holder")).await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "got {holds:?}"
    );
    let mut late = limited_item(&fx, "waiter with a deadline");
    late.deadline = Some(TaskSendDeadline::AfterDue {
        duration: Duration::from_secs(30),
        scope: DeadlineScope::BeforeFirstAttempt,
    });
    let (waiter, waits) = sent(&fx, &late).await;
    assert!(
        matches!(waits, SendLimitDisposition::WaitingForPlace { .. }),
        "got {waits:?}"
    );
    let holder = take_entry(&fx, &observer, holder, 3).await;
    register_built_in_codes(&observer).await;
    let _now = fx.advance_clock(Duration::from_secs(60)).await;
    let reaper_end = EndTaskRunItem::recovery_worker_lost(holder, fx.period_14d_class, None);
    let report = beside_a_held_end(
        &fx,
        &observer,
        &reaper_end,
        run_deadline_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::try_from(PASS_BATCH)
                .expect("positive batch"),
        ),
    )
    .await
    .expect("the deadline pass");
    assert_eq!(report.total_expired(), 1);
    let holder_end = end_row(&observer, holder.task_run_id).await;
    assert_eq!((holder_end.outcome, holder_end.ended_by), (2, 2));
    let waiter_end = end_row(&observer, waiter).await;
    assert_eq!((waiter_end.outcome, waiter_end.ended_by), (4, 5));
    assert_eq!(
        key_rows(&observer).await,
        KeyRows {
            places_held: 0,
            waiters: 0,
            keys: 0
        },
        "the place moved to the waiter, then its expiry freed it"
    );
}

#[tokio::test]
async fn a_lease_expiry_pass_returns_a_claimed_holder_to_waiting_without_waiting_for_a_held_key_lock(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (holder, holds) = sent(&fx, &limited_item(&fx, "holder")).await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "got {holds:?}"
    );
    let _claimed = take_entry(&fx, &observer, holder, 2).await;
    let _now = fx.advance_clock(Duration::from_secs(120)).await;
    let arrival = prepare_task_send(&limited_item(&fx, "arrival"), &PrepareSendConfig::default())
        .expect("a valid send");
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let applied = apply_send_items_on_tx(
        &mut tx,
        StatementLog::Off,
        std::slice::from_ref(&arrival),
        SendMode::Repeat,
        deadline,
    )
    .await
    .expect("an arrival that holds the key's limit key lock");
    assert!(
        matches!(
            applied.answer.items.as_slice(),
            [SendItemOutcome::Sent {
                limit: SendLimitDisposition::WaitingForPlace { .. },
                ..
            }]
        ),
        "got {:?}",
        applied.answer
    );
    let returned = finishes_without_waiting(
        "the lease expiry pass",
        run_lease_expiry_pass(
            &fx.core,
            StatementLog::Off,
            perennial_core_model::core::config::bounded::PassBatchSize::try_from(PASS_BATCH)
                .expect("positive batch"),
        ),
    )
    .await
    .expect("the lease expiry pass");
    tx.commit(deadline).await.expect("commit the arrival");
    assert_eq!(returned, 1);
    assert_eq!(entry_state(&observer, holder).await, Some(1));
    assert_eq!(
        place_holder(&observer).await,
        Some(holder),
        "the holder keeps its place"
    );
    assert_eq!(
        key_rows(&observer).await,
        KeyRows {
            places_held: 1,
            waiters: 1,
            keys: 1
        }
    );
}
