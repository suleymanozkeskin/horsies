//! The order of the row locks of a transaction that ends more task runs than
//! one end batch holds. A batch gives the queue permits of its claimed
//! attempts back after it locked its entries, and the release of a claimed
//! attempt locks its entry before its permit row. With the entries of a later
//! batch locked after the permit rows of an earlier one, the two could wait
//! for each other; so the transaction takes every entry before the first
//! permit row, and the commit command returns the permits of every batch.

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

use super::harness::{count, wait_until_blocked_by, Holder, LockWait};
use super::support::checkout_statement;
use super::task_support::sent;
use perennial_core_db::db::IsolationLevel;
use perennial_core_model::catalog::AttemptEndedBy;
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::defaults::END_BATCH_MAXIMUM;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::{
    claim_attempts, ClaimAttemptsRequest, ClaimRouteInput, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::{checkout_batch, StatementLog};
use perennial_core_store::broker::terminalization::{
    end_task_runs_in_tx, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::history::enqueue::TaskSendItem;
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

/// The queue of the fixture with a permit limit.
const CAPPED_QUEUE: &str = "capped";
/// The task of [`CAPPED_QUEUE`] with no run limit.
const CAPPED_TASK: &str = "capped_task";

/// Sends one run of [`CAPPED_TASK`] more than one end batch holds; gives their
/// ids in descending order.
async fn send_runs_of_two_batches(fx: &TaskSendFixture) -> Vec<Uuid> {
    let mut runs = Vec::with_capacity(END_BATCH_MAXIMUM + 1);
    for _run in 0..=END_BATCH_MAXIMUM {
        let item = TaskSendItem::new(CAPPED_TASK, fx.period_14d_class, b"1".to_vec());
        let (run, _limit) = sent(fx, &item).await;
        runs.push(run);
    }
    runs.sort_unstable_by(|one, other| other.cmp(one));
    runs
}

/// Claims attempts of [`CAPPED_QUEUE`]: each of them holds a permit.
async fn claim_attempts_with_permits(fx: &TaskSendFixture) {
    let queue_id = fx.ids.queues[CAPPED_QUEUE];
    let execution_mode = ExecutionMode::Isolated;
    let request = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![ClaimRouteInput {
            route_id: fx.ids.attempt_routes[&(queue_id, execution_mode)],
            queue_id,
            queue_priority: 30,
            execution_mode,
        }],
        limit: ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let claimed = claim_attempts(&fx.core, StatementLog::Off, &request)
        .await
        .expect("the claim")
        .claimed;
    assert!(
        claimed.len() >= 2,
        "one claimed attempt is in the first batch, whichever runs are claimed: {}",
        claimed.len()
    );
}

/// The permit rows that no transaction has locked now.
async fn free_permit_rows(observer: &Client) -> i64 {
    count(
        observer,
        "SELECT count(*) FROM ( \
             SELECT 1 FROM perennial.perennial_queue_permit_stripes FOR UPDATE SKIP LOCKED \
         ) AS free",
        &[],
    )
    .await
}

/// The permits that the stripes count as taken.
async fn permits_in_use(observer: &Client) -> i64 {
    count(
        observer,
        "SELECT coalesce(sum(capacity - free), 0)::int8 \
         FROM perennial.perennial_queue_permit_stripes",
        &[],
    )
    .await
}

/// The second batch ends the run with the highest id, whose entry another
/// session holds, as the release of its claimed attempt does before it takes
/// the permit row. While the ends wait for that entry they hold no permit
/// row; then every run ends, answered in the order of the call.
#[tokio::test]
async fn the_ends_of_two_batches_take_every_entry_before_a_permit_row() {
    let fx = TaskSendFixture::new().await;
    let observer = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let runs = send_runs_of_two_batches(&fx).await;
    claim_attempts_with_permits(&fx).await;
    let permit_rows = free_permit_rows(&observer).await;
    let releaser = Holder::connect(fx.pool.url()).await;
    releaser.begin().await;
    let _entry = releaser
        .query(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&runs[0]],
        )
        .await;
    let items: Vec<EndTaskRunItem> = runs
        .iter()
        .map(|&run| {
            let ended_by = AttemptEndedBy::TaskRunCancel;
            EndTaskRunItem::cancelled(run, fx.period_14d_class, ended_by, "TASK_CANCELLED")
        })
        .collect();
    let deadline = fx.core.caller_work_deadline();
    let mut conn = checkout_batch(&fx.core, checkout_statement(), deadline)
        .await
        .expect("a connection");
    let mut tx = conn
        .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
        .await
        .expect("begin");

    let options = EndBatchOptions::default();
    let (ended, free_while_waiting) = tokio::join!(
        end_task_runs_in_tx(&mut tx, StatementLog::Off, None, &items, options, deadline),
        async {
            let _waits = wait_until_blocked_by(&observer, releaser.pid(), LockWait::Row).await;
            let free = free_permit_rows(&observer).await;
            releaser.rollback().await;
            free
        }
    );
    let ended = ended.expect("the ends of two batches");
    assert_eq!(
        free_permit_rows(&observer).await,
        permit_rows,
        "a permit row is held before the commit"
    );
    assert!(
        permits_in_use(&observer).await >= 2,
        "the claims hold permits"
    );
    tx.commit(deadline).await.expect("commit the ends");
    assert_eq!(
        permits_in_use(&observer).await,
        0,
        "the commit returned the permits of both batches"
    );

    assert_eq!(
        free_while_waiting, permit_rows,
        "a permit row is held while the ends wait for an entry"
    );
    let answered: Vec<Uuid> = ended.results.iter().map(|(run, _)| *run).collect();
    assert_eq!(answered, runs);
    assert!(ended
        .results
        .iter()
        .all(|(_, outcome)| outcome.is_applied_or_already()));
}
