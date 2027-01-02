//! Tests of the cancel of a database step whose body goes on past its bound.
//! The watchdog of the step ends the statement that runs, also when the steps
//! hold every connection of their pool. A cancel request that comes after its
//! statement costs no end of an attempt and no later work of the connection.
//! Each test runs the engine's production path (`run_durable_wake_up`) on
//! PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use perennial_core_db::db::CorePool;
use perennial_core_durable::durable::claim_fence_tests::{database_target, written_by};
use perennial_core_durable::durable::database_step::{
    DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTarget, DatabaseStepTx,
};
use perennial_core_durable::durable::frontier::{run_durable_wake_up, DurableRunOptions};
use perennial_core_durable::durable::tests::DurableFixture;
use perennial_core_durable::durable::wake_up::DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS;
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::proxy_pools::warm_plaintext_proxy_pool;
use perennial_core_durable::durable_test_support::step_attempts::{
    assert_timeout_recorded, long_wake_up, turn,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::session_core_pool_for_test_url_with_timeout;
use perennial_core_store::test_support::fault_proxy::{CancelRequestRule, TaskFaultProxy};
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// The longest that a body may go on after its stop: the default cancel grace
/// of a wake-up. A body that runs longer makes its wake-up a stuck occupant of
/// its seat.
const STOP_BOUND: Duration = Duration::from_micros(DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS);

/// The wait for a connection of the pools of these tests: far above
/// [`STOP_BOUND`], so a stop that waits for a connection does not end in time.
const POOL_WAIT_SECONDS: u32 = 20;

/// The timeout of a step that its body passes.
const STEP_TIMEOUT: Duration = Duration::from_millis(500);

/// The time limit of a wake-up that a body passes: the engine needs a part of
/// it before the body starts.
const WAKE_UP_LIMIT: Duration = Duration::from_secs(2);

/// The longest wait for a fact that another session shows.
const FACT_BOUND: Duration = Duration::from_secs(20);
const FACT_POLL: Duration = Duration::from_millis(20);

/// The advisory lock that a test holds while the bodies of its steps wait.
const HELD_LOCK: i64 = 88_142;

/// A step target on a pool of `connections` connections: the pool of a child
/// whose steps can hold every connection of it.
fn target_with(fx: &DurableFixture, connections: u32) -> DatabaseStepTarget {
    DatabaseStepTarget {
        pool: Arc::new(session_core_pool_for_test_url_with_timeout(
            fx.db.url(),
            connections,
            POOL_WAIT_SECONDS,
        )),
        ..database_target(fx)
    }
}

/// Waits until `holds` answers `true`, for at most `bound`.
async fn until_fact<F, Fut>(what: &str, bound: Duration, holds: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    let waited = tokio::time::timeout(bound, async {
        while !holds().await {
            tokio::time::sleep(FACT_POLL).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{what}: not within {bound:?}");
}

/// Waits until `count` sessions of the test database wait for a lock of the
/// kind `wait_event` (`pg_stat_activity.wait_event`).
async fn until_sessions_wait(fx: &DurableFixture, wait_event: &str, count: usize) {
    let expected = i64::try_from(count).expect("a small count");
    until_fact(
        "the sessions wait for the held lock",
        FACT_BOUND,
        || async {
            let waiting: i64 = fx
                .db
                .client()
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock' \
                   AND wait_event = $1",
                    &[&wait_event],
                )
                .await
                .expect("read the waiting sessions")
                .get(0);
            waiting == expected
        },
    )
    .await;
}

fn timed_step() -> DatabaseStepConfig {
    DatabaseStepConfig {
        step_timeout: Some(STEP_TIMEOUT),
        ..DatabaseStepConfig::default()
    }
}

/// Waits for [`HELD_LOCK`] in one statement, with no time bound of the server:
/// only a cancel request or the release of the lock ends the statement.
async fn wait_for_the_held_lock(
    db_tx: &mut DatabaseStepTx<'_, '_>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    for bound in ["statement_timeout", "lock_timeout"] {
        db_tx
            .execute_sql("unbound", &format!("SET LOCAL {bound} = 0"), &[], &[])
            .await?;
    }
    let wait = format!("SELECT pg_advisory_xact_lock({HELD_LOCK})");
    db_tx.execute_sql("wait", &wait, &[], &[]).await?;
    Ok(b"\"done\"".to_vec())
}

/// Runs the begun wake-up `begun` on the pool of `target`. Its body runs one
/// database step on that pool, which waits for the held lock.
async fn waiting_turn(
    target: &DatabaseStepTarget,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    config: DatabaseStepConfig,
) -> Result<DurableTurnOutcome, BrokerError> {
    let step_target = target.clone();
    run_durable_wake_up(
        Arc::clone(&target.pool),
        StatementLog::Off,
        begun,
        options,
        move |ctx| {
            Box::pin(async move {
                let input = b"{}".to_vec();
                let _step = ctx
                    .database_step(&step_target, "work.db", input, config, &[], |mut db_tx| {
                        Box::pin(async move { wait_for_the_held_lock(&mut db_tx).await })
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .map(|report| report.outcome)
}

/// Starts and begins `count` runs of the fixture.
async fn begun_runs(fx: &DurableFixture, count: usize) -> Vec<BegunWakeUp> {
    let mut begun = Vec::with_capacity(count);
    for _run in 0..count {
        let _started = fx.start_parent(b"{}").await;
        begun.push(fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await);
    }
    begun
}

async fn hold_the_lock(fx: &DurableFixture) {
    let _locked = fx
        .db
        .client()
        .execute("SELECT pg_advisory_lock($1)", &[&HELD_LOCK])
        .await
        .expect("take the held lock");
}

async fn release_the_lock(fx: &DurableFixture) {
    let released: bool = fx
        .db
        .client()
        .query_one("SELECT pg_advisory_unlock($1)", &[&HELD_LOCK])
        .await
        .expect("release the held lock")
        .get(0);
    assert!(released, "the test held the lock");
}

/// Stops the wake-ups of `connections` database steps that hold every
/// connection of their pool and wait for a lock. Asserts that each body ends
/// within [`STOP_BOUND`], and that nothing of its attempt stays.
async fn assert_a_stop_ends_every_waiting_step(connections: u32) {
    let fx = DurableFixture::new().await;
    let target = target_with(&fx, connections);
    let steps = usize::try_from(connections).expect("a small count");
    let begun = begun_runs(&fx, steps).await;
    let stop = CancellationToken::new();
    let options = DurableRunOptions {
        cancel: stop.clone(),
        ..long_wake_up(&fx)
    };
    hold_the_lock(&fx).await;
    let turns = join_all(
        begun
            .iter()
            .map(|begun| waiting_turn(&target, begun, &options, DatabaseStepConfig::default())),
    );
    tokio::pin!(turns);
    tokio::select! {
        ended = &mut turns => panic!("a step ended before the stop: {ended:?}"),
        () = until_sessions_wait(&fx, "advisory", steps) => {}
    }

    stop.cancel();
    let ended = tokio::time::timeout(STOP_BOUND, &mut turns)
        .await
        .expect("the stop ends each step within the cancel grace of its wake-up");

    for outcome in ended {
        assert!(
            matches!(outcome, Ok(DurableTurnOutcome::WakeUpTimeLimit { .. })),
            "the stopped step ends its wake-up: {outcome:?}"
        );
    }
    assert_eq!(
        target.pool.status().open,
        0,
        "a cancelled session serves no later work"
    );
    for begun in &begun {
        let (steps, task_runs, ends, superseded, _) = written_by(&fx, begun.workflow_run_id).await;
        assert_eq!((steps, task_runs, ends, superseded), (0, 0, 0, 0));
    }
    release_the_lock(&fx).await;
}

/// The step of an isolated child holds the only connection of the child.
#[tokio::test]
async fn a_stop_ends_a_waiting_step_that_holds_the_only_connection_of_its_pool() {
    assert_a_stop_ends_every_waiting_step(1).await;
}

/// The steps of a shared child hold every connection of the child, and a stop
/// of the worker cancels each wake-up at one moment.
#[tokio::test]
async fn a_stop_ends_every_waiting_step_that_together_hold_their_pool() {
    assert_a_stop_ends_every_waiting_step(2).await;
}

/// The server counts the timeout of a statement from the start of the
/// statement, so a statement that starts late in its step can run past the
/// timeout of the step. Here the server ends none (the body turns its timeout
/// off): the watchdog ends the statement at the timeout of the step, which is
/// recorded, although the step holds the only connection of its pool.
#[tokio::test]
async fn a_statement_that_runs_past_the_timeout_of_its_step_is_cancelled() {
    let fx = DurableFixture::new().await;
    let target = target_with(&fx, 1);
    let begun = begun_runs(&fx, 1).await.remove(0);
    let options = long_wake_up(&fx);
    hold_the_lock(&fx).await;

    let outcome = tokio::time::timeout(
        STEP_TIMEOUT + STOP_BOUND,
        waiting_turn(&target, &begun, &options, timed_step()),
    )
    .await
    .expect("the timeout of the step ends its statement");

    assert_timeout_recorded(&fx, begun.workflow_run_id, &outcome).await;
    release_the_lock(&fx).await;
}

/// The same statement at the time limit of its wake-up: the body stops within
/// the cancel grace, so the wake-up is not stuck, and nothing of the attempt
/// stays.
#[tokio::test]
async fn a_statement_that_runs_past_the_time_limit_of_its_wake_up_is_cancelled() {
    let fx = DurableFixture::new().await;
    let target = target_with(&fx, 1);
    let begun = begun_runs(&fx, 1).await.remove(0);
    let options = DurableRunOptions {
        wake_up_time_limit: WAKE_UP_LIMIT,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    hold_the_lock(&fx).await;

    let (outcome, ()) = tokio::join!(
        tokio::time::timeout(
            WAKE_UP_LIMIT + STOP_BOUND,
            waiting_turn(&target, &begun, &options, DatabaseStepConfig::default()),
        ),
        until_sessions_wait(&fx, "advisory", 1)
    );
    let outcome =
        outcome.expect("the time limit of the wake-up ends the statement within the cancel grace");

    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::WakeUpTimeLimit { .. })),
        "{outcome:?}"
    );
    let (steps, task_runs, ends, superseded, _) = written_by(&fx, begun.workflow_run_id).await;
    assert_eq!((steps, task_runs, ends, superseded), (0, 0, 0, 0));
    release_the_lock(&fx).await;
}

/// A session that keeps every writer of task run ends waiting.
async fn block_the_task_run_ends(fx: &DurableFixture) -> tokio_postgres::Client {
    let blocker = perennial_core_store::test_support::connect(fx.db.url()).await;
    blocker
        .batch_execute("BEGIN; LOCK TABLE perennial.perennial_task_run_ends IN SHARE MODE")
        .await
        .expect("lock the task run ends");
    blocker
}

/// Lets a cancel request of a step arrive after its statement ended, while the
/// end of the attempt is written: the proxy holds the request, the body ends by
/// itself, and the request goes on when the write waits for the task run ends.
async fn deliver_the_request_in_the_end_write(
    fx: &DurableFixture,
    proxy: &TaskFaultProxy,
    blocker: &tokio_postgres::Client,
) {
    until_fact(
        "the step past its timeout sends a request",
        STEP_TIMEOUT + STOP_BOUND,
        || async { proxy.cancel_requests_taken() == 1 },
    )
    .await;
    release_the_lock(fx).await;
    until_sessions_wait(fx, "relation", 1).await;
    proxy.release_cancel_requests();
    until_fact(
        "the server handles the held request",
        FACT_BOUND,
        || async { proxy.cancel_requests_delivered() == 1 },
    )
    .await;
    blocker
        .batch_execute("COMMIT")
        .await
        .expect("release the task run ends");
}

/// A cancel request names a session and not a statement. One that arrives after
/// the statement that it was for meets no statement and no commit of the
/// attempt's end: the end is written on another connection, and the connection of
/// the body leaves its pool.
#[tokio::test]
async fn a_cancel_request_that_comes_late_costs_no_end_of_the_attempt() {
    let fx = DurableFixture::new().await;
    let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
    let proxied: Arc<CorePool> = warm_plaintext_proxy_pool(&proxy, fx.db.url()).await;
    let target = DatabaseStepTarget {
        pool: Arc::clone(&proxied),
        ..database_target(&fx)
    };
    proxy.on_cancel_requests(CancelRequestRule::Hold);
    let run: Uuid = fx.start_parent(b"{}").await;
    hold_the_lock(&fx).await;
    let blocker = block_the_task_run_ends(&fx).await;
    let options = long_wake_up(&fx);
    let step = turn(&fx, &options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let _timed_out = ctx
                .database_step(&target, "work.db", input, timed_step(), &[], |mut db_tx| {
                    Box::pin(async move { wait_for_the_held_lock(&mut db_tx).await })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    });

    let (outcome, ()) = tokio::join!(
        step,
        deliver_the_request_in_the_end_write(&fx, &proxy, &blocker)
    );

    assert_timeout_recorded(&fx, run, &outcome).await;
    assert_eq!(
        proxied.status().open,
        1,
        "the connection of the end stays, and the one of the body is gone"
    );
}
