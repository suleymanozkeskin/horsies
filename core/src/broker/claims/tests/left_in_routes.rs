//! Tests of what a claim pass tells about the entries that it left in its
//! routes ([`LeftInRoutes`]): the first later due time, by which the claim loop
//! of a worker waits, or that more due entries can wait.

use tokio::time::Instant;

use super::*;
use crate::core::history::enqueue::TaskSendDue;
use crate::workflow_engine::port_tests::run_end_support::durable_spec;
use crate::workflow_engine::port_tests::support::{GraphTestHarness, HarnessConfig};

/// The time that a test can need from a write to its last claim.
const TEST_TIME: Duration = Duration::from_secs(20);
/// Two later due times, more than [`TEST_TIME`] apart.
const SOONER: Duration = Duration::from_secs(60);
const LATER: Duration = Duration::from_secs(600);

/// Sends `task_name` on `core`, due after `delay`.
async fn send_due_after(core: &CorePool, class: i16, task_name: &str, delay: Duration) {
    let mut item = TaskSendItem::new(task_name, class, b"{}".to_vec());
    item.due = TaskSendDue::AfterDelay(delay);
    let send = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare send");
    let _sent = send_task(
        core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &send,
        SendMode::Fresh,
    )
    .await
    .expect("the delayed send");
}

/// Asserts that `left` names the due time of an entry that was written with the
/// delay `delay` in this test.
fn assert_next_due(left: LeftInRoutes, delay: Duration) {
    let LeftInRoutes::NoneDue(NextDue::At(due_at)) = left else {
        panic!("a later due time in at most {delay:?}, not {left:?}");
    };
    let away = due_at.saturating_duration_since(Instant::now());
    assert!(
        away <= delay && away + TEST_TIME > delay,
        "the entry was written with a delay of {delay:?} and is due in {away:?}"
    );
}

#[tokio::test]
async fn a_claim_with_room_left_answers_the_first_later_due_time_of_its_routes() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let route = default_isolated_route(&fx, &client).await;
    let claim = |limit| {
        let request = claim_request(&fx, route, limit);
        let core = &fx.core;
        async move {
            let outcome = claim_attempts(core, StatementLog::Off, &request)
                .await
                .expect("the claim");
            (outcome.claimed.len(), outcome.left)
        }
    };
    assert_eq!(
        claim(5).await,
        (0, LeftInRoutes::NoneDue(NextDue::NoneWaits)),
        "no entry waits"
    );

    let _due_now = send_plain(&fx, "plain_task", b"{}").await;
    for delay in [LATER, SOONER] {
        send_due_after(&fx.core, fx.period_14d_class, "plain_task", delay).await;
    }
    assert_eq!(
        claim(1).await,
        (1, LeftInRoutes::MoreCanBeDue),
        "the claim took as many entries as it may"
    );
    let (claimed, left) = claim(5).await;
    assert_eq!(claimed, 0, "the two entries that are left are due later");
    assert_next_due(left, SOONER);

    let _due_now = send_plain(&fx, "plain_task", b"{}").await;
    let (claimed, left) = claim(5).await;
    assert_eq!(claimed, 1);
    assert_next_due(left, SOONER);
}

#[tokio::test]
async fn a_claim_answers_no_later_due_time_of_a_paused_queue() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let route = default_isolated_route(&fx, &client).await;
    send_due_after(&fx.core, fx.period_14d_class, "plain_task", SOONER).await;
    let _paused = client
        .execute(
            "INSERT INTO perennial.perennial_queue_pauses (command_id, paused_at, queue_id) \
             VALUES ($1, perennial.perennial_now(), $2)",
            &[&mint_task_id().expect("a command id"), &route.queue_id],
        )
        .await
        .expect("pause the queue");
    let outcome = claim_attempts(&fx.core, StatementLog::Off, &claim_request(&fx, route, 5))
        .await
        .expect("the claim");
    assert_eq!(outcome.left, LeftInRoutes::NoneDue(NextDue::NoneWaits));
}

/// The queue has two permits. A claim that took an entry can have left a due
/// one, because it takes only the permits that no other session had locked.
#[tokio::test]
async fn a_claim_under_permits_says_that_more_can_be_due_as_long_as_it_claims() {
    let fx = setup_cap_fixture(None).await;
    let queue_id = fx.ids.queues["capped_q"];
    let route = ClaimRouteInput {
        route_id: route_id_for(&fx.client, queue_id, 1).await,
        queue_id,
        queue_priority: 10,
        execution_mode: ExecutionMode::Isolated,
    };
    let claim = || {
        let request = ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: vec![route],
            limit: ClaimLimit::from_constant(5),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        };
        let core = &fx.core;
        async move {
            let outcome = claim_attempts(core, StatementLog::Off, &request)
                .await
                .expect("the claim");
            (outcome.claimed.len(), outcome.left)
        }
    };
    send_due_after(&fx.core, fx.task_class, "cap_task", SOONER).await;
    let (claimed, left) = claim().await;
    assert_eq!(claimed, 0);
    assert_next_due(left, SOONER);

    let _due_now = send_cap_task(&fx, "cap_task", b"{}").await;
    assert_eq!(
        claim().await,
        (1, LeftInRoutes::MoreCanBeDue),
        "one permit is left"
    );
    let _due_now = send_cap_task(&fx, "cap_task", b"{}").await;
    let (claimed, left) = claim().await;
    let LeftInRoutes::QueueWithoutPermit(next_due) = left else {
        panic!("the claim used the last permit, so none can follow, not {left:?}");
    };
    assert_eq!(claimed, 1);
    assert_next_due(LeftInRoutes::NoneDue(next_due), SOONER);

    let _due_now = send_cap_task(&fx, "cap_task", b"{}").await;
    assert_eq!(
        claim().await,
        (0, LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits)),
        "nothing of the queue is read while its permits are taken"
    );
}

/// The queue `capped` (4 permits) comes before the queue `default` (no cap).
struct TwoQueues {
    fx: TaskSendFixture,
    routes: Vec<ClaimRouteInput>,
}

impl TwoQueues {
    async fn new() -> Self {
        let fx = TaskSendFixture::new().await;
        let client = crate::test_support::connect(fx.pool.url()).await;
        let mut routes = Vec::new();
        for (queue, queue_priority) in [("capped", 30), ("default", 50)] {
            let queue_id = fx.ids.queues[queue];
            routes.push(ClaimRouteInput {
                route_id: route_id_for(&client, queue_id, 1).await,
                queue_id,
                queue_priority,
                execution_mode: ExecutionMode::Isolated,
            });
        }
        Self { fx, routes }
    }

    async fn claim(&self, limit: u32) -> (usize, LeftInRoutes) {
        let request = ClaimAttemptsRequest {
            worker_id: self.fx.ids.worker_id,
            routes: self.routes.clone(),
            limit: ClaimLimit::from_constant(limit),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        };
        let outcome = claim_attempts(&self.fx.core, StatementLog::Off, &request)
            .await
            .expect("the claim");
        (outcome.claimed.len(), outcome.left)
    }
}

const LOCK_FREE_STRIPES: &str =
    "SELECT 1 FROM perennial.perennial_queue_permit_stripes WHERE free > 0 FOR UPDATE";
const LOCK_WAITING_ENTRIES: &str =
    "SELECT 1 FROM perennial.perennial_attempt_queue WHERE claimed_at IS NULL FOR UPDATE";

/// The first queue has more due entries than one claim takes, and no free permit.
#[tokio::test]
async fn a_queue_without_a_permit_hides_no_due_entry_of_another_queue() {
    let queues = TwoQueues::new().await;
    for _ in 0..12 {
        let _sent = send_plain(&queues.fx, "capped_task", b"{}").await;
    }
    assert_eq!(
        queues.claim(4).await,
        (4, LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits))
    );
    let _sent = send_plain(&queues.fx, "plain_task", b"{}").await;
    assert_eq!(
        queues.claim(2).await,
        (1, LeftInRoutes::MoreCanBeDue),
        "the queue without a cap gives its due work in the same claim"
    );
}

#[tokio::test]
async fn a_claim_tells_a_free_permit_in_a_locked_row_from_no_free_permit() {
    let queues = TwoQueues::new().await;
    let _sent = send_plain(&queues.fx, "capped_task", b"{}").await;
    let mut other = crate::test_support::connect(queues.fx.pool.url()).await;
    let holder = other.transaction().await.expect("begin");
    let _locked = holder.query(LOCK_FREE_STRIPES, &[]).await.expect("lock");
    assert_eq!(
        queues.claim(5).await,
        (0, LeftInRoutes::FreePermitHeld(NextDue::NoneWaits))
    );
    holder.rollback().await.expect("let go");
    assert_eq!(queues.claim(5).await, (1, LeftInRoutes::MoreCanBeDue));
}

/// The claim holds what it needs for the second queue, whose entry another session has locked.
#[tokio::test]
async fn a_claim_that_reads_one_queue_tells_the_held_permit_of_the_other_one() {
    let queues = TwoQueues::new().await;
    for task in ["capped_task", "plain_task"] {
        let _sent = send_plain(&queues.fx, task, b"{}").await;
    }
    let mut other = crate::test_support::connect(queues.fx.pool.url()).await;
    let holder = other.transaction().await.expect("begin");
    for lock in [LOCK_WAITING_ENTRIES, LOCK_FREE_STRIPES] {
        let _locked = holder.query(lock, &[]).await.expect("lock");
    }
    assert_eq!(
        queues.claim(5).await,
        (0, LeftInRoutes::FreePermitHeld(NextDue::NoneWaits))
    );
}

/// The session that holds the entry can let go of it unclaimed.
async fn a_claim_that_passes_over_a_locked_due_entry(task: &str, route: usize) {
    let mut queues = TwoQueues::new().await;
    queues.routes = vec![queues.routes[route]];
    let _sent = send_plain(&queues.fx, task, b"{}").await;
    let mut other = crate::test_support::connect(queues.fx.pool.url()).await;
    let holder = other.transaction().await.expect("begin");
    let _locked = holder.query(LOCK_WAITING_ENTRIES, &[]).await.expect("lock");
    assert_eq!(
        queues.claim(5).await,
        (0, LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits))
    );
}

#[tokio::test]
async fn a_locked_due_entry_of_a_capped_queue_is_not_told_as_nothing_due() {
    a_claim_that_passes_over_a_locked_due_entry("capped_task", 0).await;
}

#[tokio::test]
async fn a_locked_due_entry_of_a_queue_without_a_cap_is_not_told_as_nothing_due() {
    a_claim_that_passes_over_a_locked_due_entry("plain_task", 1).await;
}

/// Another session holds every permit row, and the claim does not notice: it asks for none.
#[tokio::test]
async fn a_claim_with_nothing_due_touches_no_permit() {
    let queues = TwoQueues::new().await;
    send_due_after(
        &queues.fx.core,
        queues.fx.period_14d_class,
        "capped_task",
        SOONER,
    )
    .await;
    let mut other = crate::test_support::connect(queues.fx.pool.url()).await;
    let holder = other.transaction().await.expect("begin");
    let _locked = holder.query(LOCK_FREE_STRIPES, &[]).await.expect("lock");
    let _warm = queues.claim(5).await;
    let before = queues.fx.core.statements_sent();
    let (claimed, left) = queues.claim(5).await;
    let sent = queues.fx.core.statements_sent() - before;
    assert_eq!(claimed, 0);
    assert_next_due(left, SOONER);
    assert_eq!(
        sent,
        crate::broker::round_trip_ceilings::CLAIM_CAPPED_NOTHING_DUE
    );
}

/// A queue whose permits are all taken is left out of the claim. When the other queues
/// hold nothing due, the claim must not say that nothing is due: a due entry can wait
/// for a permit. The later due time of the other queues stays known.
#[tokio::test]
async fn a_claim_that_leaves_out_a_queue_without_a_permit_says_so() {
    let fx = TaskSendFixture::new().await;
    let client = crate::test_support::connect(fx.pool.url()).await;
    let mut routes = Vec::new();
    for (queue, queue_priority) in [("capped", 30), ("default", 50)] {
        let queue_id = fx.ids.queues[queue];
        routes.push(ClaimRouteInput {
            route_id: route_id_for(&client, queue_id, 1).await,
            queue_id,
            queue_priority,
            execution_mode: ExecutionMode::Isolated,
        });
    }
    let claim = || {
        let request = ClaimAttemptsRequest {
            worker_id: fx.ids.worker_id,
            routes: routes.clone(),
            limit: ClaimLimit::from_constant(16),
            lease: Duration::from_secs(60),
            skipped_task_name_ids: SkippedTaskNameIds::none(),
            runs_held_by_worker: Vec::new(),
        };
        let core = &fx.core;
        async move {
            let outcome = claim_attempts(core, StatementLog::Off, &request)
                .await
                .expect("the claim");
            (outcome.claimed.len(), outcome.left)
        }
    };
    // The cap of the queue is 4: the fifth attempt waits for a permit.
    for _ in 0..5 {
        let _sent = send_plain(&fx, "capped_task", b"{}").await;
    }
    for claimed in [4, 0] {
        assert_eq!(
            claim().await,
            (
                claimed,
                LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits)
            )
        );
    }

    send_due_after(&fx.core, fx.period_14d_class, "plain_task", SOONER).await;
    let (claimed, left) = claim().await;
    let LeftInRoutes::QueueWithoutPermit(next_due @ NextDue::At(_)) = left else {
        panic!("the later due time of the other queue, not {left:?}");
    };
    assert_eq!(claimed, 0);
    assert_next_due(LeftInRoutes::NoneDue(next_due), SOONER);
}

#[tokio::test]
async fn a_claim_of_wake_ups_answers_the_first_later_due_time_of_its_routes() {
    let cfg = HarnessConfig::default().with_workflow(durable_spec("dur.sleeps"));
    let h = GraphTestHarness::new(cfg).await;
    let sleeps = h.start_graph("dur.sleeps", 1, b"{}").await;
    let moved =
        h.db.client()
            .execute(
                "UPDATE perennial.perennial_wake_up_queue \
             SET due_at = perennial.perennial_now() + interval '60 seconds' WHERE workflow_run_id = $1",
                &[&sleeps],
            )
            .await
            .expect("the run is due later");
    assert_eq!(moved, 1);
    let claim = |limit: usize| {
        let request = ClaimWakeUpsRequest {
            worker_id: h.ids.worker_id,
            routes: h.all_wake_up_routes(),
            limit: ClaimLimit::try_from(limit).expect("a positive limit"),
            runs_held_by_worker: Vec::new(),
        };
        let pool = &h.pool;
        async move {
            let outcome = claim_wake_ups(pool, StatementLog::Off, &request)
                .await
                .expect("the claim");
            (outcome.claimed.len(), outcome.left)
        }
    };
    let (claimed, left) = claim(5).await;
    assert_eq!(claimed, 0, "the run is due later");
    assert_next_due(left, SOONER);

    let _due_now = h.start_graph("dur.sleeps", 1, b"{}").await;
    assert_eq!(claim(1).await, (1, LeftInRoutes::MoreCanBeDue));
    let (claimed, left) = claim(1).await;
    assert_eq!(claimed, 0);
    assert_next_due(left, SOONER);
    h.teardown().await;
}

/// Every permit is taken and tasks are due: one statement tells it.
#[tokio::test]
async fn a_claim_of_a_full_queue_takes_one_round_trip() {
    let mut queues = TwoQueues::new().await;
    queues.routes = vec![queues.routes[0]];
    for _ in 0..6 {
        let _sent = send_plain(&queues.fx, "capped_task", b"{}").await;
    }
    let full = LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits);
    assert_eq!(queues.claim(5).await, (4, full));
    let _warm = queues.claim(5).await;
    let before = queues.fx.core.statements_sent();
    assert_eq!(queues.claim(5).await, (0, full));
    assert_eq!(
        queues.fx.core.statements_sent() - before,
        crate::broker::round_trip_ceilings::CLAIM_WITHOUT_A_PERMIT
    );
}

/// A permit comes back between the snapshot of the claim and the wait of the worker. The claim
/// cannot see it, so the notice must come after that snapshot: it commits with the permit.
#[tokio::test]
async fn a_permit_that_comes_back_after_the_snapshot_of_a_claim_is_told() {
    let mut queues = TwoQueues::new().await;
    queues.routes = vec![queues.routes[0]];
    for _ in 0..5 {
        let _sent = send_plain(&queues.fx, "capped_task", b"{}").await;
    }
    let full = LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits);
    assert_eq!(queues.claim(4).await, (4, full));
    let told = format!("perennial_permits_queue_{}", queues.routes[0].queue_id);
    let mut other = crate::test_support::connect(queues.fx.pool.url()).await;
    let observer = crate::test_support::connect(queues.fx.pool.url()).await;
    let notices = || async {
        observer
            .query_one(
                "SELECT count(*) FROM perennial.perennial_notice_outbox WHERE channel = $1",
                &[&told],
            )
            .await
            .expect("count the notices")
            .get::<_, i64>(0)
    };
    let returning = other.transaction().await.expect("begin");
    let _returned = returning
        .execute(
            "SELECT perennial.perennial_return_permits( \
                 ARRAY[s.pool_id], ARRAY[s.stripe], ARRAY[1]) \
             FROM perennial.perennial_queue_permit_stripes s \
             JOIN perennial.perennial_queue_permit_pools p USING (pool_id) \
             WHERE p.queue_id = $1 LIMIT 1",
            &[&queues.routes[0].queue_id],
        )
        .await
        .expect("a permit comes back");
    assert_eq!(
        queues.claim(5).await,
        (0, full),
        "the return is not visible"
    );
    assert_eq!(notices().await, 0, "and it has told nobody yet");
    returning.commit().await.expect("commit");
    assert_eq!(notices().await, 1);
    assert_eq!(queues.claim(5).await.0, 1);
}

/// The one permit of the cluster keeps every queue, also one without a cap of its own. The queue
/// with a cap says nothing about the cluster.
#[tokio::test]
async fn a_claim_tells_a_full_cluster_from_a_full_queue() {
    let fx = setup_cap_fixture(Some(1)).await;
    let queue_id = fx.ids.queues["capped_q"];
    let request = ClaimAttemptsRequest {
        worker_id: fx.ids.worker_id,
        routes: vec![ClaimRouteInput {
            route_id: route_id_for(&fx.client, queue_id, 1).await,
            queue_id,
            queue_priority: 10,
            execution_mode: ExecutionMode::Isolated,
        }],
        limit: ClaimLimit::from_constant(5),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    for _ in 0..2 {
        let _sent = send_cap_task(&fx, "cap_task", b"{}").await;
    }
    for claimed in [1, 0] {
        let outcome = claim_attempts(&fx.core, StatementLog::Off, &request)
            .await
            .expect("the claim");
        assert_eq!(
            (outcome.claimed.len(), outcome.left),
            (
                claimed,
                LeftInRoutes::ClusterWithoutPermit(NextDue::NoneWaits)
            ),
            "the queue has two permits, the cluster one"
        );
    }
}
