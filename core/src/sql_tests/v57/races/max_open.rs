//! Races of a `max_open` change of a run limit against the wait line of its
//! key. The change takes no limit key lock: an arrival and a place move read
//! `max_open` in their statements under the key lock, and each applies the
//! grow rule first (the oldest waiters take the new places), so a raise
//! never lets an arrival pass an older waiter, whether the arrival, the
//! grow pass or a holder's end reaches the key first. An arrival that read the
//! old maximum and commits after the raise is a waiter that the grow pass
//! still has to reach.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;
use uuid::Uuid;

use super::harness::{count, finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use super::support::{checkout_statement, pid_in};
use super::task_support::{limited_item, sent, take_entry, LIMIT};
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::enqueue_task::SendLimitDisposition;
use perennial_core_store::broker::run_limits::{
    run_grow_pass, set_max_open, GrowPassReport, SetMaxOpenOutcome, SetMaxOpenRequest,
    DEFAULT_GROW_BATCH,
};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch_in_tx, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The waiters behind the holder in each race.
const WAITERS: usize = 3;

/// The holder of the key's one place and the waiters behind it, oldest first.
struct Line {
    holder: Uuid,
    waiters: Vec<Uuid>,
}

/// One limited run that holds the key's place and [`WAITERS`] runs behind it.
async fn holder_and_waiters(fx: &TaskSendFixture) -> Line {
    let (holder, holds) = sent(fx, &limited_item(fx, "holder")).await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "got {holds:?}"
    );
    let mut waiters = Vec::with_capacity(WAITERS);
    for tag in ["w1", "w2", "w3"] {
        let (waiter, waits) = sent(fx, &limited_item(fx, tag)).await;
        assert!(
            matches!(waits, SendLimitDisposition::WaitingForPlace { .. }),
            "got {waits:?}"
        );
        waiters.push(waiter);
    }
    Line { holder, waiters }
}

/// The operator command that sets the `max_open` of [`LIMIT`] to `max_open`.
async fn set_to(fx: &TaskSendFixture, max_open: i32) -> SetMaxOpenRequest {
    SetMaxOpenRequest {
        command_id: fx.mint_id_at_db_now().await,
        limit_name: LIMIT.to_owned(),
        new_max_open: max_open,
        operator_reason: "a race test".to_owned(),
    }
}

fn raised(outcome: &SetMaxOpenOutcome, from: i32, to: i32) -> bool {
    matches!(
        outcome,
        SetMaxOpenOutcome::Applied { old_max_open, new_max_open, holders_over_new_maximum: 0, .. }
            if *old_max_open == from && *new_max_open == to
    )
}

/// The holders of the places of [`LIMIT`], sorted.
async fn holders(observer: &Client) -> Vec<Uuid> {
    let rows = observer
        .query(
            "SELECT p.holder_id FROM perennial.perennial_run_limit_places p \
             JOIN perennial.perennial_run_limits l ON l.run_limit_id = p.run_limit_id \
             WHERE l.name = $1 AND p.holder_id IS NOT NULL ORDER BY p.holder_id",
            &[&LIMIT],
        )
        .await
        .expect("read the holders");
    rows.iter().map(|row| row.get(0)).collect()
}

/// The waiters of [`LIMIT`] in arrival order.
async fn waiters(observer: &Client) -> Vec<Uuid> {
    let rows = observer
        .query(
            "SELECT w.subject_id FROM perennial.perennial_run_limit_waiters w \
             JOIN perennial.perennial_run_limits l ON l.run_limit_id = w.run_limit_id \
             WHERE l.name = $1 ORDER BY w.arrival_seq",
            &[&LIMIT],
        )
        .await
        .expect("read the waiters");
    rows.iter().map(|row| row.get(0)).collect()
}

async fn growth_rows(observer: &Client) -> i64 {
    count(
        observer,
        "SELECT count(*) FROM perennial.perennial_run_limit_growths g \
         JOIN perennial.perennial_run_limits l ON l.run_limit_id = g.run_limit_id WHERE l.name = $1",
        &[&LIMIT],
    )
    .await
}

fn sorted(mut ids: Vec<Uuid>) -> Vec<Uuid> {
    ids.sort_unstable();
    ids
}

/// A session that holds the limit key lock of the one key of [`LIMIT`].
async fn gate_on_key_lock(fx: &TaskSendFixture) -> Holder {
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let locked = gate
        .query(
            "SELECT pg_advisory_xact_lock(1213354828, perennial.perennial_run_limit_lock_key(k.run_limit_id, k.key_digest)) \
             FROM perennial.perennial_run_limit_keys k \
             JOIN perennial.perennial_run_limits l ON l.run_limit_id = k.run_limit_id WHERE l.name = $1",
            &[&LIMIT],
        )
        .await;
    assert_eq!(locked.len(), 1, "the limit has one key");
    gate
}

#[tokio::test]
async fn a_raise_that_commits_while_an_arrival_waits_for_the_key_lock_gives_the_new_places_to_the_oldest_waiters(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let line = holder_and_waiters(&fx).await;
    let raise = set_to(&fx, 3).await;
    let gate = gate_on_key_lock(&fx).await;
    let arrival = limited_item(&fx, "arrival");
    let ((arrived, waits), changed) = tokio::join!(sent(&fx, &arrival), async {
        let _arrival_waits = wait_until_blocked_by(&observer, gate.pid(), LockWait::Advisory).await;
        let changed = finishes_without_waiting(
            "the max_open change",
            set_max_open(&fx.core, StatementLog::Off, &raise),
        )
        .await;
        gate.rollback().await;
        changed
    });
    let changed = changed.expect("the change");
    assert!(raised(&changed, 1, 3), "got {changed:?}");
    assert!(
        matches!(waits, SendLimitDisposition::WaitingForPlace { .. }),
        "the arrival waits behind the older waiters: {waits:?}"
    );
    let promoted = sorted(vec![line.holder, line.waiters[0], line.waiters[1]]);
    assert_eq!(holders(&observer).await, promoted);
    assert_eq!(waiters(&observer).await, vec![line.waiters[2], arrived]);
}

#[tokio::test]
async fn a_raise_after_an_arrival_joined_the_line_gives_the_new_places_to_the_oldest_waiters_by_the_grow_pass(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let line = holder_and_waiters(&fx).await;
    let (arrived, waits) = sent(&fx, &limited_item(&fx, "arrival")).await;
    assert!(
        matches!(waits, SendLimitDisposition::WaitingForPlace { .. }),
        "got {waits:?}"
    );
    let changed = set_max_open(&fx.core, StatementLog::Off, &set_to(&fx, 3).await)
        .await
        .expect("the change");
    assert!(raised(&changed, 1, 3), "got {changed:?}");
    assert_eq!(growth_rows(&observer).await, 1);
    let grown = run_grow_pass(&fx.core, StatementLog::Off, DEFAULT_GROW_BATCH)
        .await
        .expect("the grow pass");
    assert_eq!((grown.waiters_promoted, grown.growths_completed), (2, 1));
    let promoted = sorted(vec![line.holder, line.waiters[0], line.waiters[1]]);
    assert_eq!(holders(&observer).await, promoted);
    assert_eq!(waiters(&observer).await, vec![line.waiters[2], arrived]);
    assert_eq!(growth_rows(&observer).await, 0);
}

/// The end of the holder of `fence` written in a transaction that holds the
/// key lock; the grow pass runs while it waits; then the end commits.
async fn grow_pass_beside_a_held_end(
    fx: &TaskSendFixture,
    observer: &Client,
    fence: AttemptFence,
) -> GrowPassReport {
    let end = EndTaskRunItem::worker_completed(fence, fx.period_14d_class, Some(b"{}".to_vec()));
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");
    let ender = pid_in(&mut tx, deadline).await;
    let _written = end_task_run_batch_in_tx(
        &mut tx,
        StatementLog::Off,
        None,
        std::slice::from_ref(&end),
        EndBatchOptions::default(),
        deadline,
    )
    .await
    .expect("the holder's end");
    let (grown, ()) = tokio::join!(
        run_grow_pass(&fx.core, StatementLog::Off, DEFAULT_GROW_BATCH),
        async {
            let _pass_waits = wait_until_blocked_by(observer, ender, LockWait::Advisory).await;
            tx.commit(deadline).await.expect("commit the end");
        }
    );
    grown.expect("the grow pass")
}

#[tokio::test]
async fn a_grow_pass_that_waits_for_a_held_end_of_a_holder_keeps_the_places_at_max_open_and_the_line_in_order(
) {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let line = holder_and_waiters(&fx).await;
    let fence = take_entry(&fx, &observer, line.holder, 3).await;
    let changed = set_max_open(&fx.core, StatementLog::Off, &set_to(&fx, 2).await)
        .await
        .expect("the change");
    assert!(raised(&changed, 1, 2), "got {changed:?}");
    let grown = grow_pass_beside_a_held_end(&fx, &observer, fence).await;
    assert_eq!(
        (grown.waiters_promoted, grown.growths_completed),
        (0, 1),
        "the end applied the grow rule under the key lock first"
    );
    let promoted = sorted(vec![line.waiters[0], line.waiters[1]]);
    assert_eq!(holders(&observer).await, promoted, "two places, max_open 2");
    assert_eq!(waiters(&observer).await, vec![line.waiters[2]]);
    assert_eq!(growth_rows(&observer).await, 0);
}

/// A session that lets no new entry into the task queue: a send goes on to the
/// insert of its entry, after its arrival, and stays open there.
async fn gate_on_new_entries(fx: &TaskSendFixture) -> Holder {
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    gate.batch("LOCK TABLE perennial.perennial_attempt_queue IN SHARE MODE")
        .await;
    gate
}

#[tokio::test]
async fn an_arrival_that_read_the_old_maximum_and_commits_after_the_raise_gets_a_new_place() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let (holder, holds) = sent(&fx, &limited_item(&fx, "holder")).await;
    assert!(
        matches!(holds, SendLimitDisposition::HoldsPlace { .. }),
        "got {holds:?}"
    );
    let raise = set_to(&fx, 2).await;
    let arrival = limited_item(&fx, "arrival");
    let gate = gate_on_new_entries(&fx).await;
    let ((arrived, waits), (changed, beside)) = tokio::join!(sent(&fx, &arrival), async {
        let _arrival_is_open =
            wait_until_blocked_by(&observer, gate.pid(), LockWait::Relation).await;
        let changed = set_max_open(&fx.core, StatementLog::Off, &raise).await;
        let beside = run_grow_pass(&fx.core, StatementLog::Off, DEFAULT_GROW_BATCH).await;
        gate.rollback().await;
        (changed, beside)
    });
    let changed = changed.expect("the change");
    assert!(raised(&changed, 1, 2), "got {changed:?}");
    let _beside = beside.expect("a grow pass beside the open arrival");
    assert!(
        matches!(waits, SendLimitDisposition::WaitingForPlace { .. }),
        "the arrival read the old maximum: {waits:?}"
    );

    let _grown = run_grow_pass(&fx.core, StatementLog::Off, DEFAULT_GROW_BATCH)
        .await
        .expect("the grow pass after the arrival");

    assert_eq!(
        holders(&observer).await,
        sorted(vec![holder, arrived]),
        "two places, max_open 2"
    );
    assert_eq!(waiters(&observer).await, Vec::<Uuid>::new());
    assert_eq!(growth_rows(&observer).await, 0);
}
