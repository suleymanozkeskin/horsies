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
            "INSERT INTO horsies.horsies_queue_pauses (command_id, paused_at, queue_id) \
             VALUES ($1, horsies.horsies_now(), $2)",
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
    assert_eq!(claim().await, (1, LeftInRoutes::MoreCanBeDue));
    let _due_now = send_cap_task(&fx, "cap_task", b"{}").await;
    assert_eq!(claim().await, (1, LeftInRoutes::MoreCanBeDue));
    assert_eq!(
        claim().await,
        (0, LeftInRoutes::NotRead),
        "no permit is free: the claim read no entry"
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
    assert_eq!(claim().await, (4, LeftInRoutes::MoreCanBeDue));
    assert_eq!(
        claim().await,
        (0, LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits))
    );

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
                "UPDATE horsies.horsies_wake_up_queue \
             SET due_at = horsies.horsies_now() + interval '60 seconds' WHERE workflow_run_id = $1",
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
