//! The round trips of the one-statement writes of a worker and of its
//! children, counted at the wire.
//!
//! Each test calls the broker method that the worker or the child calls
//! (the Python child calls the same methods through its core handle,
//! `clients/python/bridge/src/operations/start.rs`, `finalizing.rs`,
//! `stop_before_start.rs`), on a broker whose core pools connect through a
//! counting proxy. A first call of the same statement opens the connection,
//! runs the client family check and prepares the statement, so the counted
//! call is in the steady state of the statement cache. A call of the same
//! statement comes directly before the counted call, with no statement of
//! another pool between them, so the counted call is within the 1 s idle
//! ping limit of the pool also when the server is slow.
//!
//! The end of each write of the broker pokes the pump of the owed notices,
//! which drains on the same pool, one statement per drain. A test settles
//! the pump after each call of the broker ([`Counted::settle`]), so a drain
//! never runs beside a call: the pool keeps one connection, and each
//! statement is prepared on it once. The count of a call is the round trips
//! at the proxy less the drains of the pump in the same span.

use std::time::Duration;

use serial_test::serial;
use uuid::Uuid;

use super::support::*;
use crate::broker::claims::{
    ClaimPassRequest, StartAttempt, StartMiss, StartOutcome, StartWindow, WindowedStart,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::listener::notify_task_queue;
use crate::broker::pools::unpinged_single_connection_core_pool_for_url;
use crate::broker::{OrphanSelfHeal, PostgresBroker, StopBeforeStart, StopMove};
use crate::db::WorkDeadline;
use crate::test_support::owed_notices::pump_until_idle;
use crate::test_support::sql::{self, TestPool};
use crate::worker::execution::FinalizingMark;

const QUEUE: &str = "lifecycle_one_statement_writes";
/// A queue with no task: the claim pass on it, directly before the counted
/// claim pass, claims nothing.
const EMPTY_QUEUE: &str = "lifecycle_one_statement_writes_empty";
/// The window of a start whose run has a deadline a minute away (Python
/// `StartWithin(milliseconds=60_000)`, a seat of a shared thread child).
const A_MINUTE: Duration = Duration::from_secs(60);

/// A broker whose core pools connect through a proxy that counts round
/// trips.
struct Counted {
    proxy: WireProxy,
    proxied: TestPool,
    broker: PostgresBroker,
}

impl Counted {
    async fn open(pool: &TestPool) -> Self {
        let upstream = pool.url();
        let proxy = WireProxy::start(upstream).await;
        let proxied = single_session_pool(&proxy.url(upstream)).await;
        let broker = PostgresBroker::from_test_url(proxied.url(), crate::ClientFamily::Rust);
        Self {
            proxy,
            proxied,
            broker,
        }
    }

    async fn close(self) {
        self.proxied.close().await;
    }

    /// Waits until the pump of the owed notices of the broker runs no drain,
    /// and returns the drains that it ran so far.
    async fn settle(&self) -> u64 {
        let open = self
            .broker
            .core_pools_for_read()
            .expect("the pools of the counted broker");
        pump_until_idle(open.notices()).await;
        open.notices().counts().drains
    }

    /// Starts a count once the pump is settled. Returns the drains of the
    /// pump at the start, for [`Counted::round_trips_since`].
    async fn start_count(&self) -> u64 {
        let drains = self.settle().await;
        self.proxy.reset_round_trips();
        drains
    }

    /// The round trips of the calls of the broker since the count that
    /// returned `drains_at_start`, once the pump is settled: the round trips
    /// at the proxy less one per drain of the pump since then.
    async fn round_trips_since(&self, drains_at_start: u64) -> u32 {
        let drains = self.settle().await - drains_at_start;
        let drains = u32::try_from(drains).expect("the drains of one count fit a u32");
        self.proxy
            .round_trips()
            .checked_sub(drains)
            .expect("the proxy counts each drain of the pump")
    }
}

fn claimed(origin: Origin) -> TaskSeed {
    TaskSeed {
        queue_name: QUEUE,
        origin,
        ..TaskSeed::claimed()
    }
}

fn start(task_id: Uuid) -> StartAttempt {
    StartAttempt {
        task_id,
        fence: owned_claim(),
        worker_pid: 4242,
        worker_hostname: "lifecycle-host".to_owned(),
        worker_process_name: "lifecycle-process".to_owned(),
    }
}

async fn start_on(broker: &PostgresBroker, task_id: Uuid, window: StartWindow) -> WindowedStart {
    broker
        .start_attempt(&start(task_id), window, WorkDeadline::start_attempt())
        .await
        .expect("the start statement")
}

fn started(outcome: WindowedStart) -> bool {
    matches!(outcome, WindowedStart::Ran(StartOutcome::Started { .. }))
}

async fn finalizing_at_is_set(pool: &TestPool, task_id: Uuid) -> bool {
    sql::query_scalar("SELECT finalizing_at IS NOT NULL FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the marker")
}

/// Python `test_a_sync_running_update_is_one_statement` (cases `isolated`
/// and `shared_thread`) and `test_a_shared_async_running_update_is_one_statement`:
/// the start of a plain task is one round trip,
/// with an open window and with a window of a minute.
#[tokio::test]
#[serial(timing)]
async fn a_start_is_one_statement_in_either_window() {
    let pool = pool().await;
    let counted = Counted::open(&pool).await;
    let warm_up = start_on(&counted.broker, Uuid::new_v4(), StartWindow::Open).await;
    assert_eq!(
        warm_up,
        WindowedStart::Ran(StartOutcome::Missed(StartMiss::NotHeld))
    );
    let _warm_up_drains = counted.settle().await;
    for window in [
        StartWindow::Open,
        StartWindow::Until(std::time::Instant::now() + A_MINUTE),
    ] {
        let task_id = seed_task(&pool, &claimed(Origin::Send)).await;
        let _just_before = start_on(&counted.broker, Uuid::new_v4(), window).await;

        let count = counted.start_count().await;
        let outcome = start_on(&counted.broker, task_id, window).await;
        let round_trips = counted.round_trips_since(count).await;

        assert_eq!(round_trips, 1, "{window:?}");
        assert!(started(outcome), "{outcome:?}");
        assert_eq!(status_of(&pool, task_id).await, "RUNNING");
        cleanup_tasks(&pool, &[task_id]).await;
    }
    counted.close().await;
}

/// Python `test_a_sync_workflow_start_is_one_statement` and
/// `test_a_shared_async_workflow_start_is_one_statement`: the start of a
/// workflow task and the write of its node are one statement.
#[tokio::test]
#[serial(timing)]
async fn a_workflow_task_start_is_one_statement() {
    let pool = pool().await;
    let counted = Counted::open(&pool).await;
    let task_id = seed_task(&pool, &claimed(Origin::WorkflowNode)).await;
    let workflow_id = link_workflow_task(&pool, task_id, "ENQUEUED", "RUNNING").await;
    let _warm_up = start_on(&counted.broker, Uuid::new_v4(), StartWindow::Open).await;

    let count = counted.start_count().await;
    let outcome = start_on(&counted.broker, task_id, StartWindow::Open).await;
    let round_trips = counted.round_trips_since(count).await;

    assert_eq!(round_trips, 1);
    assert!(started(outcome), "{outcome:?}");
    assert_eq!(status_of(&pool, task_id).await, "RUNNING");
    let (node_status, linked) = node_state(&pool, workflow_id).await;
    assert_eq!((node_status.as_str(), linked), ("RUNNING", Some(task_id)));
    counted.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
    cleanup_workflows(&pool, &[workflow_id]).await;
}

/// Python `test_a_stop_before_start_is_one_statement_after_the_start`: a
/// claimed workflow task with no node misses its start with
/// `NODE_NOT_LINKED`, and the stop before start cancels the orphan (the
/// orphan self-heal on): two statements in all, and the task is CANCELLED.
#[tokio::test]
#[serial(timing)]
async fn a_stop_before_start_is_one_statement_after_the_start() {
    let pool = pool().await;
    let counted = Counted::open(&pool).await;
    let warm_up_task = seed_task(&pool, &claimed(Origin::WorkflowNode)).await;
    let task_id = seed_task(&pool, &claimed(Origin::WorkflowNode)).await;
    let _warm_up_start = start_on(&counted.broker, warm_up_task, StartWindow::Open).await;
    let _warm_up_start_drains = counted.settle().await;
    let _warm_up_stop = counted
        .broker
        .stop_workflow_task_before_start(
            warm_up_task,
            &owned_claim(),
            OrphanSelfHeal::On,
            WorkDeadline::start_attempt(),
        )
        .await
        .expect("warm up the stop");

    let count = counted.start_count().await;
    let outcome = start_on(&counted.broker, task_id, StartWindow::Open).await;
    let _start_drains = counted.settle().await;
    let stopped = counted
        .broker
        .stop_workflow_task_before_start(
            task_id,
            &owned_claim(),
            OrphanSelfHeal::On,
            WorkDeadline::start_attempt(),
        )
        .await
        .expect("the stop before start");
    let round_trips = counted.round_trips_since(count).await;

    assert_eq!(
        outcome,
        WindowedStart::Ran(StartOutcome::Missed(StartMiss::NodeNotLinked))
    );
    assert_eq!(stopped, StopBeforeStart::OrphanCancelled(StopMove::Applied));
    assert_eq!(round_trips, 2);
    let image = history_row(&pool, task_id).await.expect("history row");
    assert_eq!(image.status, "CANCELLED");
    counted.close().await;
    cleanup_tasks(&pool, &[warm_up_task, task_id]).await;
}

/// Python `test_a_sync_finalizing_marker_is_one_statement` and
/// `test_a_shared_async_finalizing_marker_is_one_statement`: the finalizing
/// marker of a run is one round trip.
#[tokio::test]
#[serial(timing)]
async fn a_finalizing_marker_is_one_statement() {
    let pool = pool().await;
    let counted = Counted::open(&pool).await;
    let task_id = seed_task(
        &pool,
        &TaskSeed {
            queue_name: QUEUE,
            ..TaskSeed::running()
        },
    )
    .await;
    let warm_up = counted
        .broker
        .mark_finalizing(Uuid::new_v4(), &owned_claim())
        .await
        .expect("warm up");
    assert_eq!(warm_up, FinalizingMark::NotHeld);

    let count = counted.start_count().await;
    let marked = counted
        .broker
        .mark_finalizing(task_id, &owned_claim())
        .await
        .expect("the marker");
    let round_trips = counted.round_trips_since(count).await;

    assert_eq!(round_trips, 1);
    assert_eq!(marked, FinalizingMark::Marked);
    assert!(finalizing_at_is_set(&pool, task_id).await);
    counted.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
}

/// Python `test_a_claim_pass_is_one_statement`: `horsies_claim` claims and
/// commits in one round trip.
#[tokio::test]
#[serial(timing)]
async fn a_claim_pass_is_one_statement() {
    let pool = pool().await;
    let counted = Counted::open(&pool).await;
    let request = claim_request(QUEUE);
    let warm_up = counted.broker.claim_pass(&request).await.expect("warm up");
    let _warm_up_drains = counted.settle().await;
    let warmed: Vec<Uuid> = warm_up.claimed.iter().map(|row| row.id).collect();
    cleanup_tasks(&pool, &warmed).await;
    let task_id = seed_task(
        &pool,
        &TaskSeed {
            queue_name: QUEUE,
            ..TaskSeed::pending()
        },
    )
    .await;
    let just_before = counted
        .broker
        .claim_pass(&claim_request(EMPTY_QUEUE))
        .await
        .expect("the claim pass on the empty queue");
    assert!(just_before.claimed.is_empty());

    let count = counted.start_count().await;
    let pass = counted
        .broker
        .claim_pass(&request)
        .await
        .expect("the claim");
    let round_trips = counted.round_trips_since(count).await;

    assert_eq!(round_trips, 1);
    assert_eq!(
        pass.claimed.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![task_id]
    );
    assert_eq!(status_of(&pool, task_id).await, "CLAIMED");
    counted.close().await;
    cleanup_tasks(&pool, &[task_id]).await;
}

/// A claim pass over three capped queues with nothing to claim takes its
/// queue locks, counts the rows in flight and claims in one statement.
#[tokio::test]
async fn an_empty_capped_claim_pass_is_one_statement() {
    let pool = pool().await;
    let counted = Counted::open(&pool).await;
    let queues: Vec<String> = (0..3)
        .map(|index| format!("lifecycle_capped_empty_{index}"))
        .collect();
    let request = ClaimPassRequest {
        queues: queues.clone(),
        queue_priority: queues.iter().cloned().zip(0..).collect(),
        queue_max_concurrency: queues.iter().map(|queue| (queue.clone(), 4)).collect(),
        lock_keys: vec![7_340_001, 7_340_002, 7_340_003],
        ..claim_request(QUEUE)
    };
    let _warm_up = counted.broker.claim_pass(&request).await.expect("warm up");

    let count = counted.start_count().await;
    let pass = counted
        .broker
        .claim_pass(&request)
        .await
        .expect("the claim");
    let round_trips = counted.round_trips_since(count).await;

    assert_eq!(round_trips, 1);
    assert!(pass.claimed.is_empty(), "{:?}", pass.take);
    counted.close().await;
}

/// Python `test_the_delayed_retry_wake_is_one_statement`: the wake of a
/// queue when a retry comes due is one statement in autocommit.
#[tokio::test]
async fn the_delayed_retry_wake_is_one_statement() {
    let pool = pool().await;
    let upstream = pool.url();
    let proxy = WireProxy::start(upstream).await;
    let proxied = unpinged_single_connection_core_pool_for_url(&proxy.url(upstream));
    notify_task_queue(&proxied, StatementLog::Off, QUEUE, Uuid::new_v4())
        .await
        .expect("warm up");

    proxy.reset_round_trips();
    notify_task_queue(&proxied, StatementLog::Off, QUEUE, Uuid::new_v4())
        .await
        .expect("the wake");
    let round_trips = proxy.round_trips();

    assert_eq!(round_trips, 1);
    proxied.close();
}
