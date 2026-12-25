//! The grow pass of a raised run limit that has more waiting keys than one
//! batch. The pass goes on with the next keys in the same recovery turn. No new
//! place is lost when the worker stops, a newer raise commits, an arrival is
//! still open, or the time of the pass ends meanwhile.
//!
//! The run limit of the tests has one key for each tenant. The first run of a
//! tenant holds its place, and the others wait.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use tokio_postgres::Client;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::harness::{count, finishes_without_waiting, wait_until_blocked_by, Holder, LockWait};
use crate::broker::core_rows::{query_on, StatementLog};
use crate::broker::enqueue_task::{send_task_batch, NoticeDrain, SendMode};
use crate::broker::pools::{
    open_pools_with_held_pump_for_test_url, session_core_pool_for_test_url_with_timeout,
};
use crate::broker::run_limits::{
    run_grow_pass, set_max_open, SetMaxOpenOutcome, SetMaxOpenRequest, DEFAULT_GROW_BATCH,
};
use crate::core::defaults::LOCK_NS_LIMIT_KEY;
use crate::core::history::enqueue::{
    prepare_task_send_batch, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendBatch,
    TaskSendItem,
};
use crate::db::{CheckoutClass, ParameterType, TypedStatement};
use crate::test_support::sql;
use crate::test_support::task_send_fixture::TaskSendFixture;
use crate::worker::recovery::{
    run_reaper_pass, PassEnd, ReaperPassContext, ReaperPassMemory, ReaperPassOptions,
    ReaperPassReport, ReaperRelayInputs, StepOutcome, TaskEndDeadWorkerReleaser,
};

/// The run limit of the tests: one place for each tenant at the start, and a
/// run of a tenant with no free place waits.
const LIMIT: &str = "wait_per_field";
/// The task that names [`LIMIT`].
const LIMITED_TASK: &str = "wait_per_field_task";

/// Sends `runs` runs for each of `tenants` tenants.
async fn send_runs(fx: &TaskSendFixture, tenants: usize, runs: usize) {
    let mut items = Vec::with_capacity(tenants * runs);
    for tenant in 0..tenants {
        let key = format!(r#""tenant-{tenant:03}""#);
        let limit = DeclaredRunLimitBinding::input_field(LIMIT, "tenant", key.as_bytes());
        for run in 0..runs {
            let input = format!(r#"{{"tenant":{key},"run":{run}}}"#).into_bytes();
            let mut item = TaskSendItem::new(LIMITED_TASK, fx.period_14d_class, input);
            item.declared_run_limit = Some(limit.clone());
            items.push(item);
        }
    }
    let batch = prepare_task_send_batch(&TaskSendBatch::new(items), &PrepareSendConfig::default())
        .expect("a valid batch");
    let _sent = send_task_batch(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &batch,
        SendMode::Fresh,
    )
    .await
    .expect("the batch");
}

/// Raises the maximum of [`LIMIT`] to `max_open` places for each tenant.
async fn raise_to(fx: &TaskSendFixture, max_open: i32) {
    let request = SetMaxOpenRequest {
        command_id: fx.mint_id_at_db_now().await,
        limit_name: LIMIT.to_owned(),
        new_max_open: max_open,
        operator_reason: "a grow pass test".to_owned(),
    };
    let raised = set_max_open(&fx.core, StatementLog::Off, &request)
        .await
        .expect("the raise");
    assert!(
        matches!(raised, SetMaxOpenOutcome::Applied { new_max_open, .. } if new_max_open == max_open),
        "got {raised:?}"
    );
}

/// The runs that wait for a place.
async fn waiting_runs(observer: &Client) -> i64 {
    let waiters = "SELECT count(*) FROM horsies.horsies_run_limit_waiters";
    count(observer, waiters, &[]).await
}

/// The cursor of each raise that is not complete.
async fn growth_cursors(observer: &Client) -> Vec<Option<Uuid>> {
    observer
        .query(
            "SELECT grown_below FROM horsies.horsies_run_limit_growths ORDER BY run_limit_id",
            &[],
        )
        .await
        .expect("read the growth rows")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A session that holds the row of the last tenant key: a pass grows the keys
/// before it and waits there. It holds no limit key lock, so the pass does not
/// take it for an open arrival.
async fn gate_on_the_last_key(fx: &TaskSendFixture) -> Holder {
    let gate = Holder::connect(fx.pool.url()).await;
    gate.begin().await;
    let held = gate
        .query(
            "SELECT key_digest FROM horsies.horsies_run_limit_keys \
             ORDER BY key_digest DESC LIMIT 1 FOR UPDATE",
            &[],
        )
        .await;
    assert_eq!(held.len(), 1, "the limit has a key");
    gate
}

/// One recovery turn of the fixture's worker, with the default options.
async fn recovery_turn(fx: &TaskSendFixture, stop: &CancellationToken) -> ReaperPassReport {
    let releaser =
        TaskEndDeadWorkerReleaser::new(open_pools_with_held_pump_for_test_url(fx.pool.url()));
    let mut memory = ReaperPassMemory::new();
    let options = ReaperPassOptions::default();
    run_reaper_pass(
        ReaperPassContext {
            main_pool: &fx.core,
            session_pool: &fx.core,
            log: StatementLog::Off,
            self_worker_id: Some(fx.ids.worker_id),
            release_hook: &releaser,
            relay_inputs: ReaperRelayInputs { codec: None },
            stop,
        },
        &mut memory,
        Instant::now(),
        &options,
    )
    .await
}

#[tokio::test]
async fn one_recovery_turn_starts_every_run_that_a_raise_allows_on_more_keys_than_one_batch() {
    let fx = TaskSendFixture::new().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let tenants = 2 * DEFAULT_GROW_BATCH + 1;
    send_runs(&fx, tenants, 2).await;
    raise_to(&fx, 2).await;

    let report = recovery_turn(&fx, &CancellationToken::new()).await;

    assert_eq!(report.end, PassEnd::Completed);
    assert_eq!(
        waiting_runs(&observer).await,
        0,
        "each of the {tenants} tenants has two places for its two runs"
    );
    let claimable = "SELECT count(*) FROM horsies.horsies_attempt_queue WHERE state = 1";
    assert_eq!(
        usize::try_from(count(&observer, claimable, &[]).await).expect("a count"),
        2 * tenants
    );
    assert_eq!(
        growth_cursors(&observer).await,
        Vec::<Option<Uuid>>::new(),
        "the raise is complete"
    );
}

#[tokio::test]
async fn the_worker_stop_cuts_a_grow_pass_and_the_next_turn_goes_on_with_the_raise() {
    let fx = TaskSendFixture::new().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    send_runs(&fx, 1, 2).await;
    raise_to(&fx, 2).await;
    let gate = gate_on_the_last_key(&fx).await;
    let stop = CancellationToken::new();

    let (cut, ()) = tokio::join!(
        finishes_without_waiting("the stopped recovery turn", recovery_turn(&fx, &stop)),
        async {
            let _pass_waits = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
            stop.cancel();
        }
    );
    gate.rollback().await;

    assert_eq!(cut.end, PassEnd::StoppedByWorker);
    assert!(
        matches!(cut.grow_pass, StepOutcome::NotReached),
        "got {:?}",
        cut.grow_pass
    );
    let _next = recovery_turn(&fx, &CancellationToken::new()).await;
    assert_eq!(waiting_runs(&observer).await, 0);
}

#[tokio::test]
async fn a_newer_raise_beside_a_grow_pass_starts_the_sweep_again() {
    let fx = TaskSendFixture::new().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    send_runs(&fx, 2, 3).await;
    raise_to(&fx, 2).await;
    let gate = gate_on_the_last_key(&fx).await;

    let (beside, ()) = tokio::join!(run_grow_pass(&fx.core, StatementLog::Off, 1), async {
        let _pass_waits = wait_until_blocked_by(&observer, gate.pid(), LockWait::Row).await;
        raise_to(&fx, 3).await;
        gate.rollback().await;
    });
    let _beside = beside.expect("the pass beside the newer raise");
    assert_eq!(
        growth_cursors(&observer).await,
        vec![None::<Uuid>],
        "the newer raise has every key before it"
    );

    let _grown = run_grow_pass(&fx.core, StatementLog::Off, 1)
        .await
        .expect("the pass of the newer raise");
    assert_eq!(
        waiting_runs(&observer).await,
        0,
        "each tenant has three places for its three runs"
    );
    assert_eq!(
        growth_cursors(&observer).await,
        Vec::<Option<Uuid>>::new(),
        "the newer raise is complete"
    );
}

#[tokio::test]
async fn a_grow_pass_beside_an_open_arrival_grows_every_key_that_it_sees_and_keeps_the_raise() {
    let fx = TaskSendFixture::new().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    send_runs(&fx, 3, 2).await;
    raise_to(&fx, 2).await;
    let arrival = Holder::connect(fx.pool.url()).await;
    arrival.begin().await;
    let limit: i32 = fx.ids.run_limits[LIMIT];
    let _key_of_no_tenant = arrival
        .query(
            "SELECT pg_advisory_xact_lock($1, horsies.horsies_run_limit_lock_key($2, $3))",
            &[&LOCK_NS_LIMIT_KEY, &limit, &Uuid::nil()],
        )
        .await;

    let beside = run_grow_pass(&fx.core, StatementLog::Off, 1)
        .await
        .expect("the pass beside the open arrival");
    assert_eq!(
        beside.waiters_promoted, 3,
        "one new place for each of the three tenants"
    );
    assert_eq!(
        growth_cursors(&observer).await,
        vec![None::<Uuid>],
        "the waiter that the arrival may commit is still before the sweep"
    );

    arrival.rollback().await;
    let after = run_grow_pass(&fx.core, StatementLog::Off, 1)
        .await
        .expect("the pass after the arrival");
    assert_eq!(after.growths_completed, 1);
    assert_eq!(
        growth_cursors(&observer).await,
        Vec::<Option<Uuid>>::new(),
        "the raise is complete"
    );
}

/// A limit key lock whose key is negative, as half of the keys are. No arrival of
/// the test takes it.
const KEPT_KEY: i32 = -5;

static TAKE_KEY_LOCK_OF_THE_SESSION: TypedStatement = TypedStatement::new(
    "test_take_key_lock_of_the_session",
    "SELECT pg_advisory_lock($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

/// PostgreSQL can grant a key lock at the moment when `lock_timeout` ends the wait
/// for it: the session of the pass then holds the lock after the refusal `55P03`.
/// The test makes that state itself: the one connection of the pool holds a key
/// lock, and the wait of the pass ends at another key that an arrival keeps. The
/// connection goes back to the pool with no key lock, so the next caller of the
/// key does not wait.
#[tokio::test]
async fn a_grow_pass_whose_lock_wait_times_out_leaves_no_key_lock_on_its_connection() {
    let fx = TaskSendFixture::new().await;
    send_runs(&fx, 1, 2).await;
    raise_to(&fx, 2).await;
    let pool = session_core_pool_for_test_url_with_timeout(fx.pool.url(), 1, PASS_SECONDS);
    let deadline = pool.worker_parent_work_deadline();
    let mut conn = pool
        .checkout(CheckoutClass::Reserved)
        .await
        .expect("the one connection");
    let kept = TAKE_KEY_LOCK_OF_THE_SESSION
        .bind()
        .value(&LOCK_NS_LIMIT_KEY)
        .value(&KEPT_KEY)
        .finish();
    let _taken = query_on(&mut conn, StatementLog::Off, &kept, deadline)
        .await
        .expect("the session takes the key lock");
    drop(conn);
    let next_caller = Holder::connect(fx.pool.url()).await;
    assert!(!key_lock_is_free(&next_caller).await, "the pool holds it");
    let arrival = Holder::connect(fx.pool.url()).await;
    arrival.begin().await;
    let _other_key = arrival
        .query("SELECT pg_advisory_xact_lock($1, 7)", &[&LOCK_NS_LIMIT_KEY])
        .await;

    let beside = run_grow_pass(&pool, StatementLog::Off, 1)
        .await
        .expect("the pass beside the open arrival");

    assert_eq!(
        beside.growths_completed, 0,
        "the wait for the arrival ended at its timeout"
    );
    assert!(
        key_lock_is_free(&next_caller).await,
        "the connection of the pool still holds the key lock"
    );
    arrival.rollback().await;
    pool.close();
}

/// Whether another session can take the lock of [`KEPT_KEY`] now. It keeps none.
async fn key_lock_is_free(session: &Holder) -> bool {
    session.begin().await;
    let rows = session
        .query(
            "SELECT pg_try_advisory_xact_lock($1, $2)",
            &[&LOCK_NS_LIMIT_KEY, &KEPT_KEY],
        )
        .await;
    session.rollback().await;
    rows[0].get(0)
}

/// The time of one pass in the test of a slow database: the pool timeout.
const PASS_SECONDS: u32 = 4;

/// The tenants of that test. Each new place takes at least 0.3 seconds
/// ([`SLOW_PLACES`]), so the places of all of them need 4.5 seconds.
const SLOW_TENANTS: usize = 15;

/// Each statement that writes a place takes 0.3 seconds more: a database that
/// answers slowly.
const SLOW_PLACES: &str = "\
CREATE FUNCTION horsies.test_slow_place() RETURNS trigger LANGUAGE plpgsql AS $$ \
BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $$; \
CREATE TRIGGER test_slow_place AFTER INSERT ON horsies.horsies_run_limit_places \
FOR EACH STATEMENT EXECUTE FUNCTION horsies.test_slow_place();";

#[tokio::test]
async fn a_raise_that_needs_more_time_than_one_pass_has_grows_over_several_passes() {
    let fx = TaskSendFixture::new().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    send_runs(&fx, SLOW_TENANTS, 2).await;
    raise_to(&fx, 2).await;
    let _made = sql::raw_sql(SLOW_PLACES)
        .execute(&fx.pool)
        .await
        .expect("make the new places slow");
    let pool = session_core_pool_for_test_url_with_timeout(fx.pool.url(), 1, PASS_SECONDS);

    let mut promoted_by_pass = Vec::new();
    for pass in 0..=SLOW_TENANTS {
        let grown = run_grow_pass(&pool, StatementLog::Off, 1)
            .await
            .unwrap_or_else(|error| panic!("pass {pass} lost its last batch: {error}"));
        promoted_by_pass.push(grown.waiters_promoted);
        if grown.growths_completed == 1 {
            break;
        }
    }
    pool.close();

    assert!(promoted_by_pass.len() > 1, "got {promoted_by_pass:?}");
    assert_eq!(
        promoted_by_pass.iter().sum::<usize>(),
        SLOW_TENANTS,
        "one new place for each tenant, got {promoted_by_pass:?}"
    );
    assert_eq!(waiting_runs(&observer).await, 0);
}
