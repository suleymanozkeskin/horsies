//! The tests of `broker::registries::permit_pools` that use the layer worker.

use crate::worker::recovery::owner_gone::{reap_unreaped_workers, ReapWorkersOptions};
use perennial_core_model::core::config::bounded::{ClaimLimit, PassBatchSize};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_store::broker::claims::ClaimedAttempt;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::expiry_and_orphans::run_lease_expiry_pass;
use perennial_core_store::broker::registries::permit_pools::tests::{
    claim, give_back, pool_permits, register, send, Bounded, PoolPermits, TestQueue,
};
use perennial_core_store::broker::terminalization::{
    end_task_run_batch, EndBatchOptions, EndTaskRunItem,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use std::time::Duration;
use tokio_postgres::Client;

/// The fixture registers it with a cap.
const CAPPED: TestQueue = TestQueue {
    name: "capped",
    priority: 30,
    task: "capped_task",
};

/// The most attempts that one claim of these tests asks for: more than every
/// cap and than every count of due attempts here.
const CLAIM_LIMIT: ClaimLimit = ClaimLimit::from_constant(16);

async fn connect(fx: &TaskSendFixture) -> Client {
    perennial_core_store::test_support::connect(fx.pool.url()).await
}

const fn permits(capacity: i64, free: i64) -> Option<PoolPermits> {
    Some(PoolPermits { capacity, free })
}

async fn declare_dead(client: &Client, worker_id: i32) {
    let declared = client
        .execute(
            "UPDATE perennial.perennial_workers SET dead_at = greatest(perennial.perennial_now(), alive_at) \
             WHERE worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("declare a worker dead");
    assert_eq!(declared, 1);
}

/// A path that returns the permit of a claimed entry.
#[derive(Debug, Clone, Copy)]
enum ReturnPath {
    /// The release of a claimed attempt.
    Release,
    /// The end batch of a worker.
    End,
    /// The lease expiry pass.
    LeaseExpiry,
    /// The reap of a dead worker.
    Reap,
    /// The function that every release of a wake-up calls.
    WakeUp,
}

/// Returns the permit of the claimed attempt `held` by `path`.
async fn return_by(fx: &TaskSendFixture, client: &Client, path: ReturnPath, held: &ClaimedAttempt) {
    match path {
        ReturnPath::Release => give_back(fx, std::slice::from_ref(held)).await,
        ReturnPath::End => end_completed(fx, client, held).await,
        ReturnPath::LeaseExpiry => {
            let _now = fx.advance_clock(Duration::from_secs(61)).await;
            let batch = PassBatchSize::from_constant(16);
            let returned = run_lease_expiry_pass(&fx.core, StatementLog::Off, batch)
                .await
                .expect("the lease expiry pass");
            assert_eq!(returned, 1);
        }
        ReturnPath::Reap => {
            declare_dead(client, fx.ids.worker_id).await;
            let options = ReapWorkersOptions::default();
            let report = reap_unreaped_workers(&fx.core, StatementLog::Off, options, None)
                .await
                .expect("the reap");
            assert_eq!(report.total_permits_returned(), 1);
        }
        ReturnPath::WakeUp => {
            let _returned = client
                .execute(
                    "SELECT perennial.perennial_return_wake_up_permits($1, $2, $3)",
                    &[&held.route_id, &held.queue_stripe, &held.cluster_stripe],
                )
                .await
                .expect("return the permit of a wake-up");
        }
    }
}

/// Begins the claimed attempt `held` and ends it completed.
async fn end_completed(fx: &TaskSendFixture, client: &Client, held: &ClaimedAttempt) {
    let begun = client
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET state = 3, begun_at = claimed_at \
             WHERE task_run_id = $1 AND state = 2",
            &[&held.task_run_id],
        )
        .await
        .expect("begin the attempt");
    assert_eq!(begun, 1);
    let fence = AttemptFence::new(
        held.task_run_id,
        held.claim_generation,
        fx.ids.worker_id,
        held.attempt,
    )
    .expect("a valid fence");
    let end = EndTaskRunItem::worker_completed(fence, held.retention_class_id, None);
    let _ended = end_task_run_batch(
        &fx.core,
        StatementLog::Off,
        None,
        &[end],
        EndBatchOptions::default(),
        None,
    )
    .await
    .expect("the end");
}

/// Lowers a cap of 2 to 1 while both permits are in use, and returns one of
/// them by `path`: the pool gives it up, so no claim takes it.
async fn a_return_above_a_lowered_cap_frees_no_permit(path: ReturnPath) {
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    let _two = register(&fx, CAPPED, Bounded::Queue, Some(2)).await;
    send(&fx, CAPPED, 1).await;
    let claimed = claim(&fx, CAPPED).await;
    let [held] = claimed.as_slice() else {
        panic!("one run was sent, {} are claimed", claimed.len());
    };
    // The second permit, which no path here returns.
    let taken = client
        .execute(
            "UPDATE perennial.perennial_queue_permit_stripes s SET free = 0 \
             FROM perennial.perennial_queue_permit_pools p \
             WHERE p.pool_id = s.pool_id AND p.kind = 1 AND s.free > 0",
            &[],
        )
        .await
        .expect("take the second permit");
    assert_eq!(taken, 1);
    let _one = register(&fx, CAPPED, Bounded::Queue, Some(1)).await;
    let lowered = pool_permits(&client, Bounded::Queue).await;
    assert_eq!(lowered, permits(2, 0));

    return_by(&fx, &client, path, held).await;

    let returned = pool_permits(&client, Bounded::Queue).await;
    assert_eq!(
        returned,
        permits(1, 0),
        "one permit is in use, the cap is 1"
    );
}

#[tokio::test]
async fn a_released_claim_above_a_lowered_cap_frees_no_permit() {
    a_return_above_a_lowered_cap_frees_no_permit(ReturnPath::Release).await;
}

#[tokio::test]
async fn an_ended_run_above_a_lowered_cap_frees_no_permit() {
    a_return_above_a_lowered_cap_frees_no_permit(ReturnPath::End).await;
}

#[tokio::test]
async fn an_expired_lease_above_a_lowered_cap_frees_no_permit() {
    a_return_above_a_lowered_cap_frees_no_permit(ReturnPath::LeaseExpiry).await;
}

#[tokio::test]
async fn a_claim_of_a_dead_worker_above_a_lowered_cap_frees_no_permit() {
    a_return_above_a_lowered_cap_frees_no_permit(ReturnPath::Reap).await;
}

#[tokio::test]
async fn a_released_wake_up_above_a_lowered_cap_frees_no_permit() {
    a_return_above_a_lowered_cap_frees_no_permit(ReturnPath::WakeUp).await;
}
