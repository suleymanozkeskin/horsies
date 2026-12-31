//! Live PostgreSQL tests of the writers that return the permits of claims, under
//! a cluster cap and a queue cap.
//!
//! The count: after each writer, the permits in use of every pool equal the
//! entries that hold a stripe of the pool. The order: a writer returns its
//! permits as its last lock, so it does not wait for a writer that waits for one
//! of its stripes. The writers of these tests are one statement each; those that
//! send several statements in one transaction are in `owed_permit_tests.rs`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use tokio_postgres::Client;

use super::kept_claim_tests::{
    both_end, claim_one_wake_up, durable_workflow, told, two_steps_side_by_side, StripeHolder,
    DURABLE, GRAPH, PASS_BATCH, PAST_THE_LEASE,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    GraphTestHarness, HarnessConfig, TaskHandlerOutcome,
};
use perennial_core_model::core::config::bounded::ClaimLimit;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::claims::{
    claim_attempts, release_attempt_to_isolated_route, ClaimAttemptsRequest, ClaimedAttempt,
    ReleaseAttemptOutcome, SkippedTaskNameIds,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::expiry_and_orphans::run_lease_expiry_pass;
use perennial_core_store::test_support::registries::registration_of;

/// A queue with a cap of its own.
const CAPPED_QUEUE: &str = "capped";

/// The use of one permit pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PoolUse {
    /// The permits that its stripes count as taken.
    in_use: i64,
    /// The attempts and wake-ups that hold a stripe of it.
    holders: i64,
}

/// The use of each permit pool of the database, in the order of the pool ids,
/// from one snapshot.
pub(super) async fn use_of_each_pool(h: &GraphTestHarness) -> Vec<PoolUse> {
    h.db.client()
        .query(
            "WITH held AS ( \
                 SELECT r.queue_id, e.queue_stripe, e.cluster_stripe \
                 FROM ( \
                     SELECT route_id, queue_stripe, cluster_stripe \
                     FROM perennial.perennial_attempt_queue \
                     UNION ALL \
                     SELECT route_id, queue_stripe, cluster_stripe \
                     FROM perennial.perennial_wake_up_queue \
                 ) e \
                 JOIN perennial.perennial_claim_routes r ON r.route_id = e.route_id \
             ) \
             SELECT ( \
                        SELECT coalesce(sum(s.capacity - s.free), 0)::int8 \
                        FROM perennial.perennial_queue_permit_stripes s \
                        WHERE s.pool_id = p.pool_id \
                    ), \
                    ( \
                        SELECT count(*) \
                        FROM held h \
                        WHERE (p.kind = 1 AND h.queue_id = p.queue_id AND h.queue_stripe IS NOT NULL) \
                           OR (p.kind = 2 AND h.cluster_stripe IS NOT NULL) \
                    ) \
             FROM perennial.perennial_queue_permit_pools p \
             ORDER BY p.pool_id",
            &[],
        )
        .await
        .expect("the use of the permit pools")
        .iter()
        .map(|row| PoolUse {
            in_use: row.get(0),
            holders: row.get(1),
        })
        .collect()
}

/// `pools` pools, each with `permits` permits in use and as many holders. Pure.
pub(super) fn each_of(pools: usize, permits: i64) -> Vec<PoolUse> {
    let pool = PoolUse {
        in_use: permits,
        holders: permits,
    };
    vec![pool; pools]
}

/// A harness of `config` with a test clock and one graph run whose two task
/// steps wait to be claimed. No wake-up is due and no permit is in use.
pub(super) async fn with_two_due_steps(config: HarnessConfig) -> GraphTestHarness {
    let mut h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    h.register_builder(GRAPH, 1, |_| Ok(two_steps_side_by_side()));
    let _run = h.start_graph(GRAPH, 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("the build wake-up");
    h
}

/// The permit stripes that another transaction has locked now.
pub(super) async fn locked_stripes(client: &Client) -> i64 {
    client
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_queue_permit_stripes) \
                  - (SELECT count(*) FROM ( \
                         SELECT 1 FROM perennial.perennial_queue_permit_stripes \
                         FOR UPDATE SKIP LOCKED \
                     ) free)",
            &[],
        )
        .await
        .expect("read the locked stripes")
        .get(0)
}

/// Claims one due attempt as the claim pass does, and does not begin it.
pub(super) async fn claim_one_attempt(h: &GraphTestHarness) -> ClaimedAttempt {
    let request = ClaimAttemptsRequest {
        registration: registration_of(&h.pool, h.ids.worker_id).await,
        routes: h.all_attempt_routes(),
        limit: ClaimLimit::from_constant(1),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    claim_attempts(&h.pool, StatementLog::Off, &request)
        .await
        .expect("the claim of the attempt")
        .claimed
        .into_iter()
        .next()
        .expect("one attempt is due")
}

#[tokio::test]
async fn the_end_of_a_step_returns_the_permit_of_its_attempt() {
    let h = with_two_due_steps(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    let first = h.claim_and_begin_one_task().await.expect("the first step");
    let second = h.claim_and_begin_one_task().await.expect("the second step");
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));

    let done = TaskHandlerOutcome::ok_json(&json!({}));
    h.finish_running_attempt(&first, done.clone(), None).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));

    h.finish_running_attempt(&second, done, None).await;
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

/// Two claimed wake-ups on the cluster stripes `stripes`, with one stripe of
/// the cap of their queue for both. One expiry pass gives both claims back, and
/// with them the permits of both pools.
async fn the_expiry_pass_returns_the_permits_of_two_claims(
    cluster_stripes: i16,
    stripes: [Option<i16>; 2],
) {
    let config = HarnessConfig::default()
        .with_capped_queue(CAPPED_QUEUE, 2)
        .with_workflow(durable_workflow().with_wake_ups_on(CAPPED_QUEUE, 50))
        .with_cluster_cap(2, cluster_stripes);
    let h = GraphTestHarness::new(config).await;
    h.install_test_clock().await;
    let _one = h.start_graph(DURABLE, 1, b"{}").await;
    let _other = h.start_graph(DURABLE, 1, b"{}").await;
    let claims = [claim_one_wake_up(&h).await, claim_one_wake_up(&h).await];
    assert_eq!(claims.each_ref().map(|claim| claim.cluster_stripe), stripes);
    assert_eq!(
        claims.each_ref().map(|claim| claim.queue_stripe),
        [Some(1), Some(1)]
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(2, 2));
    h.advance_clock(PAST_THE_LEASE).await;

    let given_back: i32 =
        h.db.client()
            .query_one(
                "SELECT perennial.perennial_wake_up_claim_expiry_pass(10)",
                &[],
            )
            .await
            .expect("the expiry pass")
            .get(0);

    assert_eq!(given_back, 2);
    assert_eq!(use_of_each_pool(&h).await, each_of(2, 0));
    h.teardown().await;
}

#[tokio::test]
async fn the_expiry_pass_returns_the_permits_of_two_claims_on_two_stripes() {
    the_expiry_pass_returns_the_permits_of_two_claims(2, [Some(1), Some(2)]).await;
}

#[tokio::test]
async fn the_expiry_pass_returns_the_permits_of_two_claims_on_one_stripe() {
    the_expiry_pass_returns_the_permits_of_two_claims(1, [Some(1), Some(1)]).await;
}

/// Releases the claim `claimed` of the worker of `h` to the `ISOLATED` route.
async fn release_to_isolated(
    h: &GraphTestHarness,
    claimed: &ClaimedAttempt,
) -> Result<ReleaseAttemptOutcome, BrokerError> {
    release_attempt_to_isolated_route(
        &h.pool,
        StatementLog::Off,
        claimed.task_run_id,
        h.ids.worker_id,
        claimed.claim_generation,
        NoticeDrain::LeaveInOutbox,
    )
    .await
}

/// The `ISOLATED` attempt route of the queue of `claimed`.
fn isolated_route_of(h: &GraphTestHarness, claimed: &ClaimedAttempt) -> i32 {
    h.ids.attempt_routes[&(claimed.queue_id, ExecutionMode::Isolated)]
}

/// The route and the state of the queue entry of `claimed`.
async fn route_and_state_of(h: &GraphTestHarness, claimed: &ClaimedAttempt) -> (i32, i16) {
    let row = h
        .db
        .client()
        .query_one(
            "SELECT route_id, state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&claimed.task_run_id],
        )
        .await
        .expect("the entry of the attempt");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn the_release_to_the_isolated_route_returns_the_permit_of_its_attempt() {
    let h = with_two_due_steps(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    let claimed = claim_one_attempt(&h).await;
    let isolated = isolated_route_of(&h, &claimed);
    assert_ne!(claimed.route_id, isolated, "the claim is on a shared route");
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 1));

    let released = release_to_isolated(&h, &claimed)
        .await
        .expect("the release");

    assert_eq!(released, ReleaseAttemptOutcome::Released);
    assert_eq!(route_and_state_of(&h, &claimed).await, (isolated, 1));
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

/// Another transaction writes the pair of the `ISOLATED` route and the
/// priority of the claim, and then returns a permit to the stripe of the claim.
/// The release writes the same pair, so it waits for that transaction. It must
/// not hold the stripe while it waits.
#[tokio::test]
async fn the_release_to_the_isolated_route_holds_no_stripe_while_it_waits_for_the_route_priority() {
    let h = with_two_due_steps(HarnessConfig::default().with_cluster_cap(8, 1)).await;
    let claimed = claim_one_attempt(&h).await;
    assert_eq!(claimed.cluster_stripe, Some(1));
    let isolated = isolated_route_of(&h, &claimed);
    let _pairs = h
        .db
        .client()
        .execute(
            "DELETE FROM perennial.perennial_route_priorities WHERE route_id = $1 AND priority = $2",
            &[&isolated, &claimed.priority],
        )
        .await
        .expect("no writer wrote the pair before");
    let watcher = h.db.connect().await;
    let other = StripeHolder::begin(&h).await;
    let written = other
        .client()
        .execute(
            "INSERT INTO perennial.perennial_route_priorities (route_id, priority) VALUES ($1, $2)",
            &[&isolated, &claimed.priority],
        )
        .await
        .expect("the other transaction writes the pair");
    assert_eq!(written, 1);

    let release = release_to_isolated(&h, &claimed);
    let needle = "perennial_release_attempt_to_isolated_route";
    let return_to_the_stripe = other.hold_beside_a_wait_and_end(&watcher, needle, 1);
    let (released, returned) =
        both_end(async { tokio::join!(release, return_to_the_stripe) }).await;

    let report = format!(
        "the release: {released:?}; the return to the stripe: {:?}",
        returned.as_ref().map_err(told)
    );
    assert!(
        matches!(released, Ok(ReleaseAttemptOutcome::Released)) && returned.is_ok(),
        "{report}"
    );
    assert_eq!(route_and_state_of(&h, &claimed).await, (isolated, 1));
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

/// A harness with an expired wake-up claim on stripe 1 and an expired attempt
/// claim on stripe 2 of the cluster pool.
async fn with_two_expired_claims() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_workflow(durable_workflow())
        .with_cluster_cap(2, 2);
    let h = with_two_due_steps(config).await;
    let run = h.start_graph(DURABLE, 1, b"{}").await;
    let wake_up = claim_one_wake_up(&h).await;
    assert_eq!(wake_up.workflow_run_id, run);
    let attempt = claim_one_attempt(&h).await;
    assert_eq!(
        (wake_up.cluster_stripe, attempt.cluster_stripe),
        (Some(1), Some(2)),
        "the stripes of the two claims"
    );
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 2));
    h.advance_clock(PAST_THE_LEASE).await;
    h
}

#[tokio::test]
async fn both_parts_of_the_lease_expiry_pass_return_their_permits() {
    let h = with_two_expired_claims().await;

    let given_back = run_lease_expiry_pass(&h.pool, StatementLog::Off, PASS_BATCH)
        .await
        .expect("the lease expiry pass");

    assert_eq!(given_back, 2);
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}

/// The part for attempts returns a permit to stripe 2, and the part for
/// wake-ups returns one to stripe 1. Another transaction returns permits to
/// stripe 1 and then to stripe 2: the ascending order of every permit return.
/// The second part waits for stripe 1. The pass must not hold stripe 2 then.
#[tokio::test]
async fn the_lease_expiry_pass_holds_no_stripe_of_attempts_while_it_returns_those_of_wake_ups() {
    let h = with_two_expired_claims().await;
    let watcher = h.db.connect().await;
    let other = StripeHolder::begin(&h).await;
    other.hold(1).await.expect("the return to stripe 1");

    let pass = run_lease_expiry_pass(&h.pool, StatementLog::Off, PASS_BATCH);
    let return_to_stripe_2 =
        other.hold_beside_a_wait_and_end(&watcher, "perennial_wake_up_claim_expiry_pass", 2);
    let (given_back, returned) = both_end(async { tokio::join!(pass, return_to_stripe_2) }).await;

    let report = format!(
        "the lease expiry pass: {given_back:?}; the return to stripe 2 after stripe 1: {:?}",
        returned.as_ref().map_err(told)
    );
    assert!(matches!(given_back, Ok(2)) && returned.is_ok(), "{report}");
    assert_eq!(use_of_each_pool(&h).await, each_of(1, 0));
    h.teardown().await;
}
