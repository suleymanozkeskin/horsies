//! The caps that a later registration lowers, raises, removes or adds, against
//! the entries that run, on PostgreSQL.
#![cfg_attr(
    not(test),
    allow(
        clippy::unwrap_used,
        clippy::wildcard_enum_match_arm,
        clippy::large_futures,
        clippy::large_stack_frames,
        unused_macros,
        reason = "test helpers, open to the tests of another crate"
    )
)]
#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::time::Duration;

use tokio_postgres::Client;
use uuid::Uuid;

use super::{lock_running_sql, planned_stripes, InUse, PermitCap, QueueTable, StripePermits};
use crate::broker::claims::{
    claim_attempts, release_attempt, ClaimAttemptsRequest, ClaimRouteInput, ClaimedAttempt,
    ReleaseAttemptOutcome, SkippedTaskNameIds,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendMode};
use crate::test_support::registries::registration_of;

use crate::broker::registries::refresh::{
    do_registry_duty, RefreshDone, ScheduleSetWrite, WrittenRows,
};
use crate::broker::registries::{register_worker, RegisteredIds};
use crate::broker::terminalization::{end_task_run_batch, EndBatchOptions, EndTaskRunItem};
use crate::test_support::isolation::until_sessions_wait;
use crate::test_support::registries::{
    cap_of, empty_request, queued_task, simple_version, simple_workflow, uncapped_queue,
};
use crate::test_support::round_trip_ceilings::send_item;
use perennial_core_model::catalog::AttemptEndedBy;

use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use crate::test_support::queue_plans::{
    fill_attempt_queue, fill_wake_up_queue, plan_in_a_core_session, reads_index,
    whole_relation_reads,
};
use crate::test_support::task_send_fixture::TaskSendFixture;

use perennial_core_model::core::config::bounded::ClaimLimit;

use perennial_core_model::core::declarations::{QueueDeclaration, WorkflowForm};

use perennial_core_model::core::task::execution::ExecutionMode;

/// A queue of the send fixture, with a task of it.
#[derive(Debug, Clone, Copy)]
pub struct TestQueue {
    pub name: &'static str,
    pub priority: i16,
    pub task: &'static str,
}

/// The fixture registers it with a cap.
const CAPPED: TestQueue = TestQueue {
    name: "capped",
    priority: 30,
    task: "capped_task",
};

/// The fixture registers it with no cap.
const UNCAPPED: TestQueue = TestQueue {
    name: "default",
    priority: 50,
    task: "plain_task",
};

/// The most attempts that one claim of these tests asks for: more than every
/// cap and than every count of due attempts here.
const CLAIM_LIMIT: ClaimLimit = ClaimLimit::from_constant(16);

/// What a cap of these tests bounds.
#[derive(Debug, Clone, Copy)]
pub enum Bounded {
    Queue,
    Cluster,
}

impl Bounded {
    /// The queue of a test of this cap: a cluster cap is tested on a queue that
    /// has no cap of its own.
    const fn queue(self) -> TestQueue {
        match self {
            Self::Queue => CAPPED,
            Self::Cluster => UNCAPPED,
        }
    }
}

async fn connect(fx: &TaskSendFixture) -> Client {
    crate::test_support::connect(fx.pool.url()).await
}

/// Registers a worker that declares `queue` and the cluster, with `cap` (none:
/// no cap) on what `bounded` names and no cap on the other one.
pub async fn register(
    fx: &TaskSendFixture,
    queue: TestQueue,
    bounded: Bounded,
    cap: Option<i32>,
) -> RegisteredIds {
    let (queue_cap, cluster_cap) = match bounded {
        Bounded::Queue => (cap, None),
        Bounded::Cluster => (None, cap),
    };
    let mut request = empty_request("cap-change");
    request.queues.push(QueueDeclaration {
        name: queue.name.to_owned(),
        priority: queue.priority,
        permit_limit: queue_cap,
        stripe_count: None,
    });
    request.cluster_settings.cluster_cap = cluster_cap.map(|limit| cap_of(limit, None));
    register_worker(&mut connect(fx).await, &request)
        .await
        .expect("register the caps")
}

/// Sends `count` runs of the task of `queue`.
pub async fn send(fx: &TaskSendFixture, queue: TestQueue, count: usize) {
    for n in 0..count {
        let item = TaskSendItem::new(queue.task, fx.period_14d_class, n.to_string().into_bytes());
        let prepared =
            prepare_task_send(&item, &PrepareSendConfig::default()).expect("a valid send");
        let _sent = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepared,
            SendMode::Fresh,
        )
        .await
        .expect("the send");
    }
}

/// One claim of the due runs of `queue` for the fixture's worker.
pub async fn claim(fx: &TaskSendFixture, queue: TestQueue) -> Vec<ClaimedAttempt> {
    let queue_id = fx.ids.queues[queue.name];
    let route_id = fx.ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)];
    let answer = claim_attempts(
        &fx.core,
        StatementLog::Off,
        &ClaimAttemptsRequest {
            registration: registration_of(&fx.core, fx.ids.worker_id).await,
            routes: vec![ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority: queue.priority,
                execution_mode: ExecutionMode::Isolated,
            }],
            limit: CLAIM_LIMIT,
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        },
    )
    .await
    .expect("the claim");
    assert!(answer.worker_live);
    answer.claimed
}

/// Gives the claims `claimed` back with their permits. The runs are not due
/// again in the test.
pub async fn give_back(fx: &TaskSendFixture, claimed: &[ClaimedAttempt]) {
    for attempt in claimed {
        let released = release_attempt(
            &fx.core,
            StatementLog::Off,
            attempt.task_run_id,
            fx.ids.worker_id,
            attempt.claim_generation,
            Some(Duration::from_secs(3_600)),
            NoticeDrain::LeaveInOutbox,
        )
        .await
        .expect("the release");
        assert_eq!(released, ReleaseAttemptOutcome::Released);
    }
}

/// The permits of a pool: all, and the free ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolPermits {
    pub capacity: i64,
    pub free: i64,
}

const fn permits(capacity: i64, free: i64) -> Option<PoolPermits> {
    Some(PoolPermits { capacity, free })
}

/// The permits of the pool that bounds what `bounded` names; `None`: no pool.
pub async fn pool_permits(client: &Client, bounded: Bounded) -> Option<PoolPermits> {
    let kind: i16 = match bounded {
        Bounded::Queue => 1,
        Bounded::Cluster => 2,
    };
    client
        .query_opt(
            "SELECT sum(s.capacity)::int8, sum(s.free)::int8 \
             FROM perennial.perennial_queue_permit_pools p \
             JOIN perennial.perennial_queue_permit_stripes s ON s.pool_id = p.pool_id \
             WHERE p.kind = $1 GROUP BY p.pool_id",
            &[&kind],
        )
        .await
        .expect("read the permits of a pool")
        .map(|row| PoolPermits {
            capacity: row.get(0),
            free: row.get(1),
        })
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

/// Lowers a cap from 8 to 2 while 8 runs are claimed: no run is claimed before
/// fewer than 2 of them are, and never more than 2 after that.
async fn a_cap_lowered_from_8_to_2_bounds_the_claims(bounded: Bounded) {
    let queue = bounded.queue();
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    let _high = register(&fx, queue, bounded, Some(8)).await;
    send(&fx, queue, 12).await;
    let old = claim(&fx, queue).await;
    assert_eq!(old.len(), 8, "the high cap");

    let _low = register(&fx, queue, bounded, Some(2)).await;

    let beside_eight = claim(&fx, queue).await;
    assert_eq!(beside_eight, vec![], "8 runs are claimed, the cap is 2");
    give_back(&fx, &old[..5]).await;
    let beside_three = claim(&fx, queue).await;
    assert_eq!(beside_three, vec![], "3 runs are claimed, the cap is 2");
    give_back(&fx, &old[5..6]).await;
    let beside_two = claim(&fx, queue).await;
    assert_eq!(beside_two, vec![], "2 runs are claimed, the cap is 2");
    give_back(&fx, &old[6..7]).await;
    let beside_one = claim(&fx, queue).await;
    assert_eq!(beside_one.len(), 1, "1 run is claimed, the cap is 2");
    give_back(&fx, &old[7..]).await;
    give_back(&fx, &beside_one).await;
    let alone = claim(&fx, queue).await;
    assert_eq!(alone.len(), 2, "no run is claimed, the cap is 2");
    assert_eq!(pool_permits(&client, bounded).await, permits(2, 0));
}

#[tokio::test]
async fn a_lowered_queue_cap_counts_the_runs_that_the_old_cap_let_in() {
    a_cap_lowered_from_8_to_2_bounds_the_claims(Bounded::Queue).await;
}

#[tokio::test]
async fn a_lowered_cluster_cap_counts_the_runs_that_the_old_cap_let_in() {
    a_cap_lowered_from_8_to_2_bounds_the_claims(Bounded::Cluster).await;
}

#[tokio::test]
async fn a_raised_cap_gives_its_new_permits_beside_the_runs_of_the_old_cap() {
    let fx = TaskSendFixture::new().await;
    let _low = register(&fx, CAPPED, Bounded::Queue, Some(2)).await;
    send(&fx, CAPPED, 8).await;
    assert_eq!(claim(&fx, CAPPED).await.len(), 2);

    let _high = register(&fx, CAPPED, Bounded::Queue, Some(5)).await;

    let more = claim(&fx, CAPPED).await;
    assert_eq!(more.len(), 3, "2 runs are claimed, the cap is 5");
    assert_eq!(claim(&fx, CAPPED).await, vec![]);
}

/// Removes a cap of 2 while 2 runs are claimed.
async fn a_removed_cap_bounds_no_claim(bounded: Bounded) {
    let queue = bounded.queue();
    let fx = TaskSendFixture::new().await;
    let _capped = register(&fx, queue, bounded, Some(2)).await;
    send(&fx, queue, 6).await;
    let old = claim(&fx, queue).await;
    assert_eq!(old.len(), 2);

    let ids = register(&fx, queue, bounded, None).await;

    let rest = claim(&fx, queue).await;
    assert_eq!(rest.len(), 4, "every due run is claimed at once");
    assert!(ids.queue_permit_pools.is_empty());
    assert_eq!(ids.cluster_permit_pool, None);
    // The runs of the old cap still name a stripe of the removed pool.
    give_back(&fx, &old).await;
}

#[tokio::test]
async fn a_queue_whose_newest_registration_has_no_cap_is_claimed_without_a_bound() {
    a_removed_cap_bounds_no_claim(Bounded::Queue).await;
}

#[tokio::test]
async fn a_cluster_whose_newest_registration_has_no_cap_is_claimed_without_a_bound() {
    a_removed_cap_bounds_no_claim(Bounded::Cluster).await;
}

#[tokio::test]
async fn a_registry_that_a_worker_with_no_cluster_cap_writes_again_has_no_cluster_cap() {
    let fx = TaskSendFixture::new().await;
    let mut client = connect(&fx).await;
    let registrant = register(&fx, UNCAPPED, Bounded::Cluster, Some(2)).await;
    declare_dead(&client, registrant.worker_id).await;
    let no_cap = empty_request("no-cap");
    assert_eq!(no_cap.cluster_settings.cluster_cap, None);

    let registration = registration_of(&fx.core, fx.ids.worker_id).await;
    let done = do_registry_duty(
        &mut client,
        Duration::from_secs(30),
        registration,
        &no_cap,
        None,
    )
    .await
    .expect("the refresh");

    assert!(
        matches!(
            done,
            RefreshDone::Done {
                rows: WrittenRows::WholeDeclaration,
                schedule_set: ScheduleSetWrite::NotOwed,
            }
        ),
        "got {done:?}"
    );
    assert_eq!(pool_permits(&client, Bounded::Cluster).await, None);
}

/// Adds a cap of 2 while 3 runs are claimed.
async fn an_added_cap_of_2_counts_3_claimed_runs(bounded: Bounded) {
    let fx = TaskSendFixture::new().await;
    send(&fx, UNCAPPED, 3).await;
    let running = claim(&fx, UNCAPPED).await;
    assert_eq!(running.len(), 3, "no cap yet");
    send(&fx, UNCAPPED, 4).await;

    let _added = register(&fx, UNCAPPED, bounded, Some(2)).await;

    let beside_three = claim(&fx, UNCAPPED).await;
    assert_eq!(
        beside_three,
        vec![],
        "3 runs are claimed, the added cap is 2"
    );
    give_back(&fx, &running[..2]).await;
    let beside_one = claim(&fx, UNCAPPED).await;
    assert_eq!(beside_one.len(), 1, "1 run is claimed, the added cap is 2");
}

#[tokio::test]
async fn an_added_queue_cap_counts_the_runs_that_run_already() {
    an_added_cap_of_2_counts_3_claimed_runs(Bounded::Queue).await;
}

#[tokio::test]
async fn an_added_cluster_cap_counts_the_runs_that_run_already() {
    an_added_cap_of_2_counts_3_claimed_runs(Bounded::Cluster).await;
}

/// Inserts one claimed wake-up entry of `worker_id` on `route_id`, with no run
/// row.
async fn insert_claimed_wake_up(client: &Client, route_id: i32, worker_id: i32) {
    let inserted = client
        .execute(
            "INSERT INTO perennial.perennial_wake_up_queue ( \
                 workflow_run_id, limit_key_digest, due_at, arrives_at, claimed_at, parked_at, \
                 claim_generation, limit_wait_seq, deadline, route_id, worker_id, run_limit_id, \
                 priority, state, retention_class_id, queue_stripe, cluster_stripe \
             ) \
             SELECT $1, NULL, perennial.perennial_now(), NULL, perennial.perennial_now(), NULL, \
                    nextval('perennial.perennial_claim_generation'), NULL, NULL, $2, $3, NULL, \
                    50, 2, c.retention_class_id, NULL, NULL \
             FROM perennial.perennial_retention_classes c WHERE c.family = 2 LIMIT 1",
            &[&Uuid::new_v4(), &route_id, &worker_id],
        )
        .await
        .expect("insert a claimed wake-up");
    assert_eq!(inserted, 1);
}

#[tokio::test]
async fn an_added_queue_cap_counts_the_claimed_wake_ups_of_the_queue_too() {
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    let mut request = empty_request("wake-ups");
    request.queues.push(QueueDeclaration {
        name: UNCAPPED.name.to_owned(),
        priority: UNCAPPED.priority,
        permit_limit: None,
        stripe_count: None,
    });
    let workflow = simple_workflow("wf.capped", WorkflowForm::DurableFunction);
    request.workflows.push(workflow);
    let version = simple_version("wf.capped", 1, UNCAPPED.name, ExecutionMode::Isolated);
    request.workflow_versions.push(version);
    let ids = register_worker(&mut connect(&fx).await, &request)
        .await
        .expect("register the workflow");
    let version_id = ids.workflow_versions[&("wf.capped".to_owned(), 1)];
    let queue_id = ids.queues[UNCAPPED.name];
    let route_id = ids.wake_up_routes[&(queue_id, version_id, ExecutionMode::Isolated)];
    insert_claimed_wake_up(&client, route_id, fx.ids.worker_id).await;
    send(&fx, UNCAPPED, 3).await;

    let _added = register(&fx, UNCAPPED, Bounded::Queue, Some(2)).await;

    let beside_the_wake_up = claim(&fx, UNCAPPED).await;
    assert_eq!(
        beside_the_wake_up.len(),
        1,
        "one wake-up is claimed, the added cap is 2"
    );
}

#[tokio::test]
async fn a_cap_that_comes_back_gives_the_running_entries_stripes_of_the_new_pool() {
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    let _first = register(&fx, CAPPED, Bounded::Queue, Some(8)).await;
    send(&fx, CAPPED, 8).await;
    let running = claim(&fx, CAPPED).await;
    assert_eq!(running.len(), 8, "each run holds a stripe of its own");
    let _removed = register(&fx, CAPPED, Bounded::Queue, None).await;

    let _back = register(&fx, CAPPED, Bounded::Queue, Some(2)).await;

    let in_use = pool_permits(&client, Bounded::Queue).await;
    assert_eq!(in_use, permits(8, 0), "the new pool counts the 8 runs");
    give_back(&fx, &running).await;
    let returned = pool_permits(&client, Bounded::Queue).await;
    assert_eq!(returned, permits(2, 2), "each permit came back once");
}

/// The longest time that a registration which changes no cap may take beside
/// held stripes.
const NO_WAIT_LIMIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn a_registration_that_changes_no_cap_waits_for_no_stripe() {
    let fx = TaskSendFixture::new().await;
    let first = register(&fx, CAPPED, Bounded::Queue, Some(8)).await;
    let holder = connect(&fx).await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let held = holder
        .query(
            "SELECT stripe FROM perennial.perennial_queue_permit_stripes WHERE pool_id = $1 FOR UPDATE",
            &[&first.queue_permit_pools[CAPPED.name]],
        )
        .await
        .expect("hold the stripes");
    assert_eq!(held.len(), 8);

    let same = register(&fx, CAPPED, Bounded::Queue, Some(8));
    let again = tokio::time::timeout(NO_WAIT_LIMIT, same)
        .await
        .expect("the same cap locks no stripe");

    assert_eq!(again.queue_permit_pools, first.queue_permit_pools);
    holder.batch_execute("ROLLBACK").await.expect("roll back");
}

fn in_use_of(entries: &[(i16, i32)]) -> InUse {
    entries.iter().copied().collect()
}

#[test]
fn a_plan_keeps_the_permits_in_use_and_gives_out_the_rest_of_the_limit() {
    let caps = [
        (1, 1),
        (2, 2),
        (4, 2),
        (8, 8),
        (100, 6),
        (100, 64),
        (1_000, 64),
    ];
    let in_use = [
        in_use_of(&[]),
        in_use_of(&[(1, 1)]),
        in_use_of(&[(1, 0), (2, 0)]),
        in_use_of(&[(5, 1), (6, 1), (7, 1), (8, 1)]),
        in_use_of(&[(1, 3), (2, 0), (64, 2)]),
        in_use_of(&[(3, 100)]),
        in_use_of(&[(1, 700), (2, 700)]),
    ];
    for (limit, stripe_count) in caps {
        for used in &in_use {
            let cap = PermitCap {
                limit,
                stripe_count,
            };
            let plan = planned_stripes(cap, used);

            let running: i32 = used.values().sum();
            let capacity: i32 = plan.values().map(|stripe| stripe.capacity).sum();
            let free: i32 = plan.values().map(|stripe| stripe.free).sum();
            let name = format!("{cap:?} with {used:?} in use");
            assert_eq!(capacity, limit.max(running), "{name}");
            assert_eq!(free, (limit - running).max(0), "{name}");
            for (number, stripe) in &plan {
                let kept = used.get(number).copied().unwrap_or(0);
                assert_eq!(stripe.in_use(), kept, "stripe {number}: {name}");
                assert!(stripe.capacity > 0, "stripe {number}: {name}");
                assert!(
                    stripe.free == 0 || *number <= stripe_count,
                    "stripe {number}: {name}"
                );
            }
        }
    }
}

#[test]
fn a_plan_with_no_permit_in_use_is_the_even_share_of_the_limit() {
    let cap = PermitCap {
        limit: 7,
        stripe_count: 3,
    };
    let share = |permits: i32| StripePermits {
        capacity: permits,
        free: permits,
    };
    let even = BTreeMap::from([(1, share(3)), (2, share(2)), (3, share(2))]);
    assert_eq!(planned_stripes(cap, &InUse::new()), even);
}

/// The lock of the entries for a new pool reads the claimed entries of `table` by `index`, which
/// holds only those, and then each one by its id. It reads no other part of the queue.
async fn assert_lock_reads_only(client: &Client, table: QueueTable, index: &str) {
    let plan = plan_in_a_core_session(client, &lock_running_sql(table)).await;
    assert!(reads_index(&plan, index), "{plan:#?}");
    let queue = table.names().table;
    let other_reads: Vec<&str> = whole_relation_reads(&plan)
        .into_iter()
        .filter(|line| line.contains(queue) && !line.contains(index))
        .collect();
    assert_eq!(other_reads, Vec::<&str>::new(), "{plan:#?}");
}

#[tokio::test]
async fn the_lock_for_a_new_pool_reads_the_claimed_wake_ups_by_their_index() {
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    fill_wake_up_queue(&client).await;
    let index = "perennial_wake_up_queue_claimed_by_worker";
    assert_lock_reads_only(&client, QueueTable::WakeUps, index).await;
}

#[tokio::test]
async fn the_lock_for_a_new_pool_reads_the_claimed_attempts_by_their_index() {
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    fill_attempt_queue(&client).await;
    let index = "perennial_attempt_queue_lease";
    assert_lock_reads_only(&client, QueueTable::Attempts, index).await;
}

/// A worker gives its claim back while a registration that adds a cap waits for the entry. The
/// entry holds no permit then, so the new pool does not count it.
#[tokio::test]
async fn an_added_cap_does_not_count_a_claim_that_was_given_back_during_its_wait() {
    let fx = TaskSendFixture::new().await;
    send(&fx, UNCAPPED, 1).await;
    let running = claim(&fx, UNCAPPED).await;
    assert_eq!(running.len(), 1);
    let observer = connect(&fx).await;
    let mut holder = connect(&fx).await;
    let first = holder.transaction().await.expect("a transaction");
    let held = first
        .execute(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&running[0].task_run_id],
        )
        .await
        .expect("the claimed entry");
    assert_eq!(held, 1);

    let registration = async {
        until_sessions_wait(&observer, 1).await;
        register(&fx, UNCAPPED, Bounded::Queue, Some(2)).await
    };
    let release = async {
        until_sessions_wait(&observer, 2).await;
        first.commit().await.expect("the release");
    };
    let ((), _registered, ()) = tokio::join!(give_back(&fx, &running), registration, release);

    send(&fx, UNCAPPED, 2).await;
    let beside_none = claim(&fx, UNCAPPED).await;
    assert_eq!(
        beside_none.len(),
        2,
        "no run is claimed, the added cap is 2"
    );
}

/// The channels of the owed notices of free permits, in their order; they are taken.
async fn told_permits(client: &Client) -> Vec<String> {
    client
        .query(
            "WITH told AS (DELETE FROM perennial.perennial_notice_outbox \
                 WHERE channel LIKE 'perennial\\_permits\\_%' RETURNING id, channel) \
             SELECT channel FROM told ORDER BY id",
            &[],
        )
        .await
        .expect("take the notices")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A changed cap that leaves permits free and a removed cap free a permit for an entry that was
/// refused, or held every permit row while a claim passed over them.
async fn a_changed_cap_tells_that_permits_are_free(bounded: Bounded) {
    let queue = bounded.queue();
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    let channel = match bounded {
        Bounded::Queue => format!("perennial_permits_queue_{}", fx.ids.queues[queue.name]),
        Bounded::Cluster => "perennial_permits_cluster".to_owned(),
    };
    let _first = register(&fx, queue, bounded, Some(4)).await;
    let _made = told_permits(&client).await;
    for (cap, told) in [
        (Some(4), Vec::new()),
        (Some(8), vec![channel.clone()]),
        (Some(3), vec![channel.clone()]),
        (None, vec![channel.clone()]),
    ] {
        let _registered = register(&fx, queue, bounded, cap).await;
        assert_eq!(told_permits(&client).await, told, "{bounded:?} {cap:?}");
    }
}

#[tokio::test]
async fn a_changed_queue_cap_tells_the_workers_of_the_queue() {
    a_changed_cap_tells_that_permits_are_free(Bounded::Queue).await;
}

#[tokio::test]
async fn a_changed_cluster_cap_tells_every_worker() {
    a_changed_cap_tells_that_permits_are_free(Bounded::Cluster).await;
}

#[tokio::test]
async fn a_lowered_cap_with_no_free_permit_and_a_return_above_it_tell_nothing() {
    let fx = TaskSendFixture::new().await;
    let client = connect(&fx).await;
    let _high = register(&fx, CAPPED, Bounded::Queue, Some(4)).await;
    send(&fx, CAPPED, 4).await;
    let held = claim(&fx, CAPPED).await;
    assert_eq!(held.len(), 4);
    let _before = told_permits(&client).await;
    let _low = register(&fx, CAPPED, Bounded::Queue, Some(2)).await;
    assert_eq!(told_permits(&client).await, Vec::<String>::new());
    give_back(&fx, &held[..2]).await;
    assert_eq!(told_permits(&client).await, Vec::<String>::new());
    give_back(&fx, &held[2..3]).await;
    let queue_id = fx.ids.queues[CAPPED.name];
    assert_eq!(
        told_permits(&client).await,
        [format!("perennial_permits_queue_{queue_id}")]
    );
}

/// Two queues with a task each and no cap.
const TWO_QUEUES: [&str; 2] = ["pool-a", "pool-b"];

/// Registers [`TWO_QUEUES`], each with the cap `cap` (none: no cap).
async fn register_two_queues(fx: &TaskSendFixture, cap: Option<i32>) -> RegisteredIds {
    let mut request = empty_request("two-queues");
    for queue in TWO_QUEUES {
        request.queues.push(QueueDeclaration {
            permit_limit: cap,
            ..uncapped_queue(queue, 50)
        });
        request
            .tasks
            .push(queued_task(queue, queue, ExecutionMode::Isolated));
    }
    register_worker(&mut connect(fx).await, &request)
        .await
        .expect("register the two queues")
}

/// A deploy adds a cap to two queues while an end batch ends one running attempt of each.
/// The attempt with the lower id is of the queue with the higher id. A registration that
/// locked the attempts queue by queue would hold the higher one and wait for the lower one,
/// which the batch takes first: a deadlock.
#[tokio::test]
async fn a_registration_that_makes_two_pools_waits_for_an_end_batch_of_both_queues() {
    let fx = TaskSendFixture::new().await;
    let ids = register_two_queues(&fx, None).await;
    let mut by_id = TWO_QUEUES.map(|queue| (ids.queues[queue], queue));
    by_id.sort_unstable();
    let [(_, low_queue), (_, high_queue)] = by_id;
    for queue in [high_queue, low_queue] {
        let item = TaskSendItem::new(queue, fx.period_14d_class, b"{}".to_vec());
        let _sent = send_item(&fx, &item).await;
        // An id starts with its millisecond, so the next one is higher.
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let route_of = |queue: &str| {
        let queue_id = ids.queues[queue];
        ClaimRouteInput {
            route_id: ids.attempt_routes[&(queue_id, ExecutionMode::Isolated)],
            queue_id,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        }
    };
    let request = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, ids.worker_id).await,
        routes: TWO_QUEUES.map(route_of).to_vec(),
        limit: CLAIM_LIMIT,
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let answer = claim_attempts(&fx.core, StatementLog::Off, &request).await;
    let mut claimed = answer.expect("the claims").claimed;
    claimed.sort_unstable_by_key(|attempt| attempt.task_run_id);
    let runs: Vec<Uuid> = claimed.iter().map(|attempt| attempt.task_run_id).collect();
    assert_eq!(runs.len(), 2);
    assert_eq!(
        claimed[0].route_id,
        route_of(high_queue).route_id,
        "the lower id is of the higher queue"
    );
    let mut holder = connect(&fx).await;
    let items: Vec<EndTaskRunItem> = runs
        .iter()
        .map(|&run| {
            let class = fx.period_14d_class;
            EndTaskRunItem::cancelled(run, class, AttemptEndedBy::TaskRunCancel, "TASK_CANCELLED")
        })
        .collect();
    let observer = connect(&fx).await;
    let first = holder.transaction().await.expect("a transaction");
    let held = first
        .execute(
            "SELECT 1 FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR UPDATE",
            &[&runs[0]],
        )
        .await
        .expect("the attempt with the lower id");
    assert_eq!(held, 1);

    let options = EndBatchOptions::default();
    let batch = end_task_run_batch(&fx.core, StatementLog::Off, None, &items, options, None);
    let registration = async {
        until_sessions_wait(&observer, 1).await;
        register_two_queues(&fx, Some(4)).await
    };
    let release = async {
        until_sessions_wait(&observer, 2).await;
        first.commit().await.expect("the release");
    };
    let (ended, registered, ()) = tokio::join!(batch, registration, release);

    assert_eq!(ended.expect("the end batch").results.len(), 2);
    assert_eq!(registered.queue_permit_pools.len(), 2, "both have a pool");
}
