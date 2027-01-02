//! The lock statements of an inline step behind another session that holds a
//! lock of the run. [`lock_run_rows_in`] reads its clock after the exclusive lock
//! of the run and after the row lock of the run, and it reads the row as it is
//! after its wait. [`lock_claimed_run_rows_in`] waits for no lock when its
//! wake-up does not hold the claim, and it gives no row when the claim is lost
//! while it waits.
//!
//! The order of the parts of one statement, and the second compare of a
//! condition after a wait, are facts of the server. So each PostgreSQL version
//! that runs these tests proves them for itself.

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

use chrono::{DateTime, Utc};
use tokio_postgres::Client;
use uuid::Uuid;

use super::{
    claimed_run_lock_of, lock_claimed_run_rows_in, lock_run_rows_in, run_lock_of, ClaimedRunLock,
    LockedRun, RunLock, LOCK_RUN_CHECKOUT,
};
use crate::durable::tests::DurableFixture;
use perennial_core_db::db::{CorePool, IsolationLevel};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;

/// The longest wait for a lock statement: to reach the lock of the holder, or
/// to end when it must not wait.
const WAIT_BOUND: Duration = Duration::from_secs(10);

/// The pause between two looks at the sessions of the database.
const LOOK_EVERY: Duration = Duration::from_millis(20);

/// The run `run` with its retention class, and the leaf that holds its row.
async fn run_and_leaf(client: &Client, run: Uuid) -> (WorkflowRunLocation, String) {
    let row = client
        .query_one(
            "SELECT r.retention_class_id, c.relname::text \
             FROM perennial.perennial_workflow_runs r JOIN pg_class c ON c.oid = r.tableoid \
             WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("the row of the run");
    let location = WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: row.get(0),
    };
    (location, row.get(1))
}

/// Runs the lock statement of `run` in a transaction of its own on `pool`, and
/// gives what the statement read.
async fn locked_run(pool: Arc<CorePool>, run: WorkflowRunLocation, leaf: String) -> LockedRun {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(&pool, &LOCK_RUN_CHECKOUT, deadline)
        .await
        .expect("a connection of the pool");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("the transaction begins");
    let rows = lock_run_rows_in(&mut tx, StatementLog::Off, (run, &leaf), deadline)
        .await
        .expect("the lock statement runs");
    let lock = run_lock_of(&rows).expect("the row of the lock statement decodes");
    tx.commit(deadline).await.expect("the transaction commits");
    match lock {
        RunLock::Held(locked) => locked,
        RunLock::RunAbsent => panic!("the run has a row"),
    }
}

/// Runs the lock statement of a claimed run for the wake-up `fence` in a
/// transaction of its own on `pool`, and gives what the statement found.
async fn claimed_run_lock(
    pool: Arc<CorePool>,
    run: WorkflowRunLocation,
    leaf: String,
    fence: WakeUpFence,
) -> ClaimedRunLock {
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(&pool, &LOCK_RUN_CHECKOUT, deadline)
        .await
        .expect("a connection of the pool");
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("the transaction begins");
    let rows = lock_claimed_run_rows_in(&mut tx, StatementLog::Off, (run, &leaf), fence, deadline)
        .await
        .expect("the lock statement runs");
    let lock = claimed_run_lock_of(&rows).expect("the row of the lock statement decodes");
    tx.commit(deadline).await.expect("the transaction commits");
    lock
}

/// Waits until one session of the database of `observer` waits for a lock.
///
/// `observer` has no open transaction. A transaction keeps the list of the
/// sessions that its first look gave, so a look from inside the transaction of
/// the holder does not see a session that connected after that look.
async fn a_session_waits_for_a_lock(observer: &Client) {
    let looks = WAIT_BOUND.as_millis() / LOOK_EVERY.as_millis();
    for _look in 0..looks {
        let waiting: i64 = observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
                &[],
            )
            .await
            .expect("read the sessions of the database")
            .get(0);
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(LOOK_EVERY).await;
    }
    panic!("no session waited for a lock within {WAIT_BOUND:?}");
}

/// Waits until a session waits for a lock of `holder`, which has an open
/// transaction, and commits that transaction. Gives the time that `holder`
/// read just before its commit.
async fn let_go_when_a_session_waits(holder: &Client, observer: &Client) -> DateTime<Utc> {
    a_session_waits_for_a_lock(observer).await;
    let let_go_after: DateTime<Utc> = holder
        .query_one("SELECT perennial.perennial_clock_timestamp()", &[])
        .await
        .expect("the clock of the database")
        .get(0);
    holder
        .batch_execute("COMMIT")
        .await
        .expect("the holder commits");
    let_go_after
}

/// Starts the lock statement of `run` while `holder` holds a lock of the run in
/// its open transaction. Gives the time that `holder` read while the statement
/// waited, just before `holder` committed, and what the statement read.
async fn lock_behind(
    holder: &Client,
    fx: &DurableFixture,
    run: WorkflowRunLocation,
    leaf: &str,
) -> (DateTime<Utc>, LockedRun) {
    let waiter = tokio::spawn(locked_run(Arc::clone(&fx.pool), run, leaf.to_owned()));
    let let_go_after = let_go_when_a_session_waits(holder, fx.db.client()).await;
    let locked = waiter.await.expect("the lock statement ends");
    (let_go_after, locked)
}

/// Takes the exclusive lock of `run` in the open transaction of `holder`.
async fn take_the_exclusive_lock(holder: &Client, run: Uuid) {
    let _locked = holder
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("the holder takes the exclusive lock of the run");
}

/// Takes the row lock of `run`, whose row is in `leaf`, in the open transaction
/// of `holder`.
async fn take_the_row_lock(holder: &Client, run: Uuid, leaf: &str) {
    let _locked = holder
        .execute(
            &format!("SELECT id FROM perennial.{leaf} WHERE id = $1 FOR UPDATE"),
            &[&run],
        )
        .await
        .expect("the holder takes the row lock of the run");
}

/// Another session holds the exclusive lock of the run. The lock statement
/// waits for it, and its clock is of a time after the holder let the lock go.
#[tokio::test]
async fn the_lock_statement_reads_its_clock_after_the_exclusive_lock_of_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let holder = fx.db.connect().await;
    let (location, leaf) = run_and_leaf(&holder, run).await;
    holder
        .batch_execute("BEGIN")
        .await
        .expect("the holder begins");
    take_the_exclusive_lock(&holder, run).await;

    let (let_go_after, locked) = lock_behind(&holder, &fx, location, &leaf).await;

    assert!(
        locked.locked_at >= let_go_after,
        "the clock {} is of a time before the holder let its lock go ({let_go_after})",
        locked.locked_at
    );
}

/// Another session holds the row lock of the run. The lock statement waits for
/// it, and its clock is of a time after the holder let the lock go.
#[tokio::test]
async fn the_lock_statement_reads_its_clock_after_the_row_lock_of_the_run() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let holder = fx.db.connect().await;
    let (location, leaf) = run_and_leaf(&holder, run).await;
    holder
        .batch_execute("BEGIN")
        .await
        .expect("the holder begins");
    take_the_row_lock(&holder, run, &leaf).await;

    let (let_go_after, locked) = lock_behind(&holder, &fx, location, &leaf).await;

    assert!(
        locked.locked_at >= let_go_after,
        "the clock {} is of a time before the holder let its lock go ({let_go_after})",
        locked.locked_at
    );
}

/// Another session changes the row of the run under its row lock, and commits
/// while the lock statement waits. The statement reads the row as that commit
/// left it: the compare of the claim, which the caller makes with this row,
/// sees what is true under the lock.
#[tokio::test]
async fn the_lock_statement_reads_the_row_as_it_is_after_its_wait() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let holder = fx.db.connect().await;
    let (location, leaf) = run_and_leaf(&holder, run).await;
    holder
        .batch_execute("BEGIN")
        .await
        .expect("the holder begins");
    // Through the table, not through the leaf by its name: the scan of the
    // partition seeds (`tests/partition_seed_guard.rs`) reads a write of test code
    // only when its table has a name that the scan knows.
    let changed_to: i32 = holder
        .query_one(
            "UPDATE perennial.perennial_workflow_runs SET next_ended_rank = next_ended_rank + 1 \
             WHERE id = $1 RETURNING next_ended_rank",
            &[&run],
        )
        .await
        .expect("the holder changes the row of the run")
        .get(0);

    let (_let_go_after, locked) = lock_behind(&holder, &fx, location, &leaf).await;

    assert_eq!(locked.next_ended_rank, changed_to);
}

/// The wake-up that holds the claim of the run gets the row of the run from
/// the lock statement of a claimed run.
#[tokio::test]
async fn the_lock_statement_of_a_claimed_run_gives_the_row_to_the_wake_up_with_the_claim() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let (location, leaf) = run_and_leaf(fx.db.client(), run).await;
    let with_the_claim = WakeUpFence {
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
    };

    let lock = claimed_run_lock(Arc::clone(&fx.pool), location, leaf, with_the_claim).await;

    let ClaimedRunLock::Held(locked) = lock else {
        panic!("the wake-up holds the claim of the run: {lock:?}");
    };
    assert_eq!(
        (locked.wake_up_worker_id, locked.wake_up_generation),
        (Some(begun.worker_id), Some(begun.claim_generation))
    );
}

/// Another session holds the row lock and the exclusive lock of the run. A
/// wake-up that does not hold the claim gets no row from the lock statement of
/// a claimed run while that session holds both locks: the statement takes no
/// lock and waits for none.
#[tokio::test]
async fn the_lock_statement_of_a_claimed_run_waits_for_no_lock_without_the_claim() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let holder = fx.db.connect().await;
    let (location, leaf) = run_and_leaf(&holder, run).await;
    holder
        .batch_execute("BEGIN")
        .await
        .expect("the holder begins");
    take_the_exclusive_lock(&holder, run).await;
    take_the_row_lock(&holder, run, &leaf).await;
    // The claim generation of a run only grows: this is the claim of a wake-up
    // before the one that holds the run now.
    let of_an_earlier_wake_up = WakeUpFence {
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation - 1,
    };

    let pool = Arc::clone(&fx.pool);
    let statement = claimed_run_lock(pool, location, leaf, of_an_earlier_wake_up);
    let lock = tokio::time::timeout(WAIT_BOUND, statement)
        .await
        .expect("the statement ends while the holder has its locks");

    assert_eq!(lock, ClaimedRunLock::ClaimNotHeld);
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("the holder ends its transaction");
}

/// Another session takes the claim of the run under its row lock, and commits
/// while the lock statement of the wake-up that held the claim waits for that
/// lock. The statement gives no row: the server compares the claim again with
/// the row as that commit left it.
#[tokio::test]
async fn the_lock_statement_of_a_claimed_run_gives_no_row_when_its_claim_is_lost_in_its_wait() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let holder = fx.db.connect().await;
    let (location, leaf) = run_and_leaf(&holder, run).await;
    let held_before_the_wait = WakeUpFence {
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
    };
    holder
        .batch_execute("BEGIN")
        .await
        .expect("the holder begins");
    // Through the table, as in the test of the row after the wait.
    let changed = holder
        .execute(
            "UPDATE perennial.perennial_workflow_runs SET wake_up_generation = wake_up_generation + 1 \
             WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the holder takes the claim of the run");
    assert_eq!(changed, 1, "the run has one row");

    let pool = Arc::clone(&fx.pool);
    let waiter = tokio::spawn(claimed_run_lock(pool, location, leaf, held_before_the_wait));
    let _let_go_after = let_go_when_a_session_waits(&holder, fx.db.client()).await;
    let lock = waiter.await.expect("the lock statement ends");

    assert_eq!(lock, ClaimedRunLock::ClaimNotHeld);
}
