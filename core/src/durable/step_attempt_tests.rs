//! Tests of the attempts of the steps that run inside their wake-up (an
//! inline step and a database step): the time that the end of an attempt has,
//! the write of a begin and of an end that a database failure stopped, the end
//! of a step whose run ends before its next attempt, and a step whose
//! declaration a deploy changes between two attempts. Each test runs the engine's
//! production path (`run_durable_wake_up`) on PostgreSQL. Time that a body
//! uses passes on the client clock alone ([`pass_time`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use uuid::Uuid;

use super::claim_fence_tests::{create_ledger, database_target, ledger_rows};
use super::database_step_fault_tests::warm_plaintext_proxy_pool;
use super::started_step_tests::cancel;
use super::tests::{flaky_retry_options, DurableFixture};
use super::*;
use crate::broker::core_rows::StatementLog;
use crate::broker::pools::session_core_pool_for_test_url_with_timeout;
use crate::broker::run_counters::counters_now_join;
use crate::durable::wake_up::{yield_wake_up, EngineStopCause, WakeUpPolicy, YieldWakeUpRequest};
use crate::host::running_body::run_work::run_cancel_signal;
use crate::host::running_body::wake_up_host::{
    BodyHosting, HostedWakeUp, PostgresWakeUpCommitter, WakeUpBodyDecision, WakeUpBodyPlace,
    WakeUpCommitOutcome, WakeUpCommitRequest, WakeUpCommitter, WakeUpControlSignal, WakeUpHost,
    WakeUpSeatKind,
};
use crate::host::running_body::wake_up_report::WakeUpCancelCause;
use crate::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use crate::test_support::pass_time;
use crate::workflow_engine::port_tests::support::DurableBodyFuture;
use crate::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};
use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, RunEndKind, SeatEndCode, WorkflowRunState,
};
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};

/// More time than one unit of database work has on the pools of the fixture
/// (30 s, the default `pool_timeout_seconds`).
const LONGER_THAN_A_UNIT: Duration = Duration::from_secs(35);

/// A wake-up time limit above [`LONGER_THAN_A_UNIT`].
pub(super) const WAKE_UP_LIMIT: Duration = Duration::from_secs(120);

/// The timeout of a database step whose body does not end in time.
const STEP_TIMEOUT: Duration = Duration::from_millis(200);

/// The seat end of a wake-up that a failed database call ended, for a cause
/// that may clear.
const DATABASE_FAILURE: SeatEndCode = SeatEndCode::DatabaseCallFailed;

/// The error code of an inline attempt that such a wake-up left in flight.
const LEFT_BY_A_DATABASE_FAILURE: BuiltInCode = BuiltInCode::InlineStepStoppedByDatabaseFailure;

/// The wait for a connection on the pool with one connection: far above
/// [`STEP_TIMEOUT`], so an end that waits for a connection shows in the time
/// of the test.
const LONE_POOL_WAIT_SECONDS: u32 = 20;

pub(super) fn long_wake_up(fx: &DurableFixture) -> DurableRunOptions {
    DurableRunOptions {
        wake_up_time_limit: WAKE_UP_LIMIT,
        ..DurableRunOptions::for_test_url(fx.db.url())
    }
}

/// Runs the next wake-up of the parent run with `body`.
pub(super) async fn turn<F>(
    fx: &DurableFixture,
    options: &DurableRunOptions,
    body: F,
) -> Result<DurableTurnOutcome, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    turn_of(fx, &begun, options, body).await
}

/// Runs the begun wake-up `begun` of the parent run with `body`.
pub(super) async fn turn_of<F>(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    body: F,
) -> Result<DurableTurnOutcome, BrokerError>
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> DurableBodyFuture<'a> + Send,
{
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        begun,
        options,
        body,
    )
    .await
    .map(|report| report.outcome)
}

/// The body of a wake-up that must run no code of its function.
pub(super) fn runs_no_code(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { panic!("a run in its ending runs no code of its function") })
}

/// The end of the task run of the only step of a run.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct StepRunEnd {
    pub(super) outcome: i16,
    pub(super) ended_by: i16,
    pub(super) final_attempt: Option<i16>,
    pub(super) seat_end: Option<i16>,
    pub(super) error_code: Option<String>,
}

impl StepRunEnd {
    /// The end that the wake-up of the first attempt wrote.
    fn of_first_attempt(outcome: RunEndKind, seat_end: SeatEndCode, code: Option<&str>) -> Self {
        Self {
            outcome: outcome.to_db_code(),
            ended_by: AttemptEndedBy::Worker.to_db_code(),
            final_attempt: Some(1),
            seat_end: Some(seat_end.to_db_code()),
            error_code: code.map(str::to_owned),
        }
    }
}

/// The end of the task run of the only step of `run`; `None` while it has
/// none.
pub(super) async fn step_run_end(fx: &DurableFixture, run: Uuid) -> Option<StepRunEnd> {
    fx.db
        .client()
        .query_opt(
            "SELECT e.outcome, e.ended_by, e.final_attempt, e.ended_how, c.code \
             FROM perennial.perennial_task_runs r \
             JOIN perennial.perennial_task_run_ends e \
               ON e.task_run_id = r.id AND e.retention_class_id = r.retention_class_id \
             LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id \
             WHERE r.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the end of the step's task run")
        .map(|row| StepRunEnd {
            outcome: row.get(0),
            ended_by: row.get(1),
            final_attempt: row.get(2),
            seat_end: row.get(3),
            error_code: row.get(4),
        })
}

async fn insert_row(step: &mut DatabaseStepTx<'_, '_>, id: i32) -> Result<(), StatementFailure> {
    step.execute_sql(
        "ledger",
        "INSERT INTO app_ledger (id, label) VALUES ($1, 'row')",
        &[ParameterType::Int4],
        &[&id],
    )
    .await
}

// ---------------------------------------------------------------------------
// The time of the end of an attempt
// ---------------------------------------------------------------------------

/// An inline body can run for any time up to its bounds, also for more time
/// than one unit of database work has: its result is recorded.
#[tokio::test]
async fn an_inline_body_longer_than_a_unit_of_database_work_records_its_result() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let outcome = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let step = ctx
                .inline_step(
                    "work.inline",
                    b"{}".to_vec(),
                    InlineStepConfig::default(),
                    &[],
                    |_input| async {
                        pass_time(LONGER_THAN_A_UNIT).await;
                        Ok(b"\"done\"".to_vec())
                    },
                )
                .await?;
            assert_eq!(step, DurableStepOutcome::Succeeded(b"\"done\"".to_vec()));
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "the end of the attempt has its own time: {outcome:?}"
    );
    assert_eq!(
        step_run_end(&fx, run).await,
        Some(StepRunEnd::of_first_attempt(
            RunEndKind::Completed,
            SeatEndCode::BodyEnded,
            None,
        ))
    );
}

/// What ends the time of a wake-up while its body is between two calls.
#[derive(Clone, Copy, Debug)]
enum WakeUpIsOver {
    WorkerStops,
    TimeLimitPassed,
}

/// The body that runs one inline step and returns its output.
async fn one_inline_step(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let config = InlineStepConfig::default();
    let step = ctx
        .inline_step("work.inline", b"1".to_vec(), config, &[], |input| async {
            Ok(input)
        })
        .await?;
    match step {
        DurableStepOutcome::Succeeded(output) => Ok(DurableBodyResult::Completed(output)),
        other @ (DurableStepOutcome::Failed { .. }
        | DurableStepOutcome::Cancelled { .. }
        | DurableStepOutcome::KeptRunning { .. }) => panic!("the inline step ended {other:?}"),
    }
}

/// The steps and the task runs in the record of `run`.
async fn steps_and_task_runs(fx: &DurableFixture, run: Uuid) -> (i64, i64) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_workflow_run_steps \
                     WHERE workflow_run_id = $1), \
                    (SELECT count(*) FROM perennial.perennial_task_runs \
                     WHERE workflow_run_id = $1)",
            &[&run],
        )
        .await
        .expect("count the steps and the task runs");
    (row.get(0), row.get(1))
}

/// Gives `begun` back as its host does after the stop of the worker.
pub(super) async fn give_back(fx: &DurableFixture, begun: &BegunWakeUp) {
    let request = YieldWakeUpRequest {
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        steps_recorded: 0,
        next_route_id: None,
    };
    let released = yield_wake_up(&fx.pool, StatementLog::Off, &request)
        .await
        .expect("the release runs");
    assert_eq!(released, WakeUpReleaseOutcome::Released);
}

/// The worker stops, or the time limit passes, while the body of a wake-up is
/// between two calls. The next inline step does not begin: the record has nothing
/// of it, and the next wake-up runs it.
#[tokio::test]
async fn an_inline_step_does_not_begin_in_a_wake_up_that_is_over_and_the_next_one_runs_it() {
    for over in [WakeUpIsOver::WorkerStops, WakeUpIsOver::TimeLimitPassed] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let options = long_wake_up(&fx);
        let stop = options.cancel.clone();
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let stopped = turn_of(&fx, &begun, &options, move |ctx| {
            Box::pin(async move {
                match over {
                    WakeUpIsOver::WorkerStops => stop.cancel(),
                    WakeUpIsOver::TimeLimitPassed => pass_time(WAKE_UP_LIMIT).await,
                }
                one_inline_step(ctx).await
            })
        })
        .await;
        assert!(
            matches!(stopped, Ok(DurableTurnOutcome::WakeUpTimeLimit { .. })),
            "{over:?}: {stopped:?}"
        );
        assert_eq!(steps_and_task_runs(&fx, run).await, (0, 0), "{over:?}");

        give_back(&fx, &begun).await;
        let next = turn(&fx, &long_wake_up(&fx), |ctx| {
            Box::pin(one_inline_step(ctx))
        })
        .await;
        assert!(
            matches!(next, Ok(DurableTurnOutcome::Completed { .. })),
            "{over:?}: {next:?}"
        );
        assert_eq!(
            step_run_end(&fx, run).await,
            Some(StepRunEnd::of_first_attempt(
                RunEndKind::Completed,
                SeatEndCode::BodyEnded,
                None,
            )),
            "{over:?}"
        );
    }
}

/// An inline body that the wake-up time limit stops after more time than one
/// unit of database work has: its wake-up records the stop.
#[tokio::test]
async fn an_inline_body_stopped_after_a_unit_of_database_work_records_its_stop() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let outcome = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let _step = ctx
                .inline_step(
                    "work.inline",
                    b"{}".to_vec(),
                    InlineStepConfig::default(),
                    &[],
                    |_input| async {
                        pass_time(WAKE_UP_LIMIT).await;
                        std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
                    },
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::WakeUpTimeLimit { .. })),
        "the end of the attempt has its own time: {outcome:?}"
    );
    assert_eq!(
        step_run_end(&fx, run).await,
        Some(StepRunEnd::of_first_attempt(
            RunEndKind::Failed,
            SeatEndCode::InlineStepStoppedByWakeUpTimeLimit,
            Some(BuiltInCode::InlineStepStoppedByWakeUpTimeLimit.as_str()),
        ))
    );
}

/// The body of a database step can run for any time up to its budget, also
/// for more time than one unit of database work has: a statement after that
/// time runs, and the step commits its writes with its end.
#[tokio::test]
async fn a_database_step_longer_than_a_unit_of_database_work_commits_its_writes() {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let target = database_target(&fx);
    let run = fx.start_parent(b"{}").await;
    let outcome = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let step = ctx
                .database_step(
                    &target,
                    "work.db",
                    b"{}".to_vec(),
                    DatabaseStepConfig::default(),
                    &[],
                    |mut db_tx| {
                        Box::pin(async move {
                            insert_row(&mut db_tx, 1).await?;
                            pass_time(LONGER_THAN_A_UNIT).await;
                            insert_row(&mut db_tx, 2).await?;
                            pass_time(LONGER_THAN_A_UNIT).await;
                            Ok(b"\"done\"".to_vec())
                        })
                    },
                )
                .await?;
            assert_eq!(step, DurableStepOutcome::Succeeded(b"\"done\"".to_vec()));
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "each statement and the end of the attempt have their own time: {outcome:?}"
    );
    assert_eq!(ledger_rows(&fx).await, 2);
    assert_eq!(
        step_run_end(&fx, run).await,
        Some(StepRunEnd::of_first_attempt(
            RunEndKind::Completed,
            SeatEndCode::BodyEnded,
            None,
        ))
    );
}

/// The target of a database step on a pool with one connection, as the pool
/// of a child that runs one attempt at a time: the step holds the
/// connection, so the pool gives none to the end of the step.
fn lone_connection_target(fx: &DurableFixture) -> DatabaseStepTarget {
    DatabaseStepTarget {
        pool: Arc::new(session_core_pool_for_test_url_with_timeout(
            fx.db.url(),
            1,
            LONE_POOL_WAIT_SECONDS,
        )),
        ..database_target(fx)
    }
}

fn timed_step() -> DatabaseStepConfig {
    DatabaseStepConfig {
        step_timeout: Some(STEP_TIMEOUT),
        ..DatabaseStepConfig::default()
    }
}

/// Asserts that `outcome` is the turn of a run whose step passed its own
/// timeout, and that the end of the attempt is recorded so.
pub(super) async fn assert_timeout_recorded(
    fx: &DurableFixture,
    run: Uuid,
    outcome: &Result<DurableTurnOutcome, BrokerError>,
) {
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "the function receives the timeout of its step and goes on: {outcome:?}"
    );
    assert_eq!(
        step_run_end(fx, run).await,
        Some(StepRunEnd::of_first_attempt(
            RunEndKind::Failed,
            SeatEndCode::TimeLimitAloneInOwnCode,
            Some(BuiltInCode::TaskTimeout.as_str()),
        ))
    );
}

/// A database step that holds the only connection of its pool and passes its
/// timeout in a statement: the server ends the statement, and the end of the
/// attempt waits for no other connection.
#[tokio::test]
async fn a_timed_out_database_step_that_holds_the_only_connection_of_its_pool_ends_at_once() {
    let fx = DurableFixture::new().await;
    let target = lone_connection_target(&fx);
    let run = fx.start_parent(b"{}").await;
    let started = Instant::now();
    let outcome = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let _timed_out = ctx
                .database_step(
                    &target,
                    "work.db",
                    b"{}".to_vec(),
                    timed_step(),
                    &[],
                    |mut db_tx| {
                        Box::pin(async move {
                            db_tx
                                .execute_sql("wait", "SELECT pg_sleep(60)", &[], &[])
                                .await?;
                            Ok(b"\"done\"".to_vec())
                        })
                    },
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    let elapsed = started.elapsed();
    assert_timeout_recorded(&fx, run, &outcome).await;
    assert!(
        elapsed < Duration::from_secs(u64::from(LONE_POOL_WAIT_SECONDS)),
        "the end waited {elapsed:?}"
    );
}

/// The body of a database step that goes on after the timeout of the step:
/// each statement is far below the timeout, so neither the server nor a cancel
/// request ends the body. The next statement is refused, and the timeout is
/// recorded.
#[tokio::test]
async fn a_database_step_body_starts_no_statement_after_its_timeout() {
    /// Far more statements of 50 ms than [`STEP_TIMEOUT`] has room for.
    const STATEMENTS: usize = 100;
    let fx = DurableFixture::new().await;
    let target = lone_connection_target(&fx);
    let run = fx.start_parent(b"{}").await;
    let ran = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&ran);
    let outcome = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let _timed_out = ctx
                .database_step(
                    &target,
                    "work.db",
                    b"{}".to_vec(),
                    timed_step(),
                    &[],
                    move |mut db_tx| {
                        let counted = Arc::clone(&counted);
                        Box::pin(async move {
                            for _statement in 0..STATEMENTS {
                                db_tx
                                    .execute_sql("short", "SELECT pg_sleep(0.05)", &[], &[])
                                    .await?;
                                let _before = counted.fetch_add(1, Ordering::SeqCst);
                            }
                            Ok(b"\"done\"".to_vec())
                        })
                    },
                )
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    let ran = ran.load(Ordering::SeqCst);
    assert!(
        ran < STATEMENTS,
        "all {ran} statements ran, also after the timeout"
    );
    assert_timeout_recorded(&fx, run, &outcome).await;
}

/// Runs a wake-up whose database step body holds the thread of the runtime for
/// longer than the timeout of the step, and then gives `late`: the watchdog of
/// the step cannot wake before the body ends. Asserts that the step ends with
/// its timeout.
async fn assert_timeout_after_a_late_answer(late: Result<Vec<u8>, String>) {
    let fx = DurableFixture::new().await;
    let target = database_target(&fx);
    let run = fx.start_parent(b"{}").await;
    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let _timed_out = ctx
                .database_step(&target, "work.db", input, timed_step(), &[], move |_tx| {
                    let late = late.clone();
                    Box::pin(async move {
                        std::thread::sleep(STEP_TIMEOUT + Duration::from_millis(20));
                        late.map_err(DatabaseStepBodyError::Unhandled)
                    })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert_timeout_recorded(&fx, run, &outcome).await;
}

/// The server refuses the statement of a body at the timeout of the step
/// before the watchdog of the step wakes, and a host program gives that as an
/// error of its body: the step still ends with its timeout.
#[tokio::test]
async fn a_database_step_that_fails_at_its_timeout_ends_with_the_timeout() {
    let refused = "canceling statement due to statement timeout".to_owned();
    assert_timeout_after_a_late_answer(Err(refused)).await;
}

/// A result that a body returns after the whole timeout of its step is late,
/// also when the watchdog of the step did not wake yet.
#[tokio::test]
async fn a_database_step_that_returns_after_its_timeout_ends_with_the_timeout() {
    assert_timeout_after_a_late_answer(Ok(b"\"late\"".to_vec())).await;
}

// ---------------------------------------------------------------------------
// The write of an end that a database failure stopped
// ---------------------------------------------------------------------------

/// How the inline body of a write test ends.
#[derive(Debug, Clone, Copy)]
enum InlineBodyEnd {
    Returns,
    Fails,
}

impl InlineBodyEnd {
    fn result(self) -> Result<Vec<u8>, InlineStepBodyError> {
        match self {
            Self::Returns => Ok(b"\"done\"".to_vec()),
            Self::Fails => Err(flaky_inline_failure()),
        }
    }

    /// The `failed_steps` of the run after the step.
    const fn failed_steps(self) -> i32 {
        match self {
            Self::Returns => 0,
            Self::Fails => 1,
        }
    }
}

/// The counters of `run` after its one step ended: its open steps, its failed
/// steps, the ranks between the one of the step and the next one, and the
/// hook runs that the step started.
async fn counters_after_the_step(fx: &DurableFixture, run: Uuid) -> (i32, i32, i32, i64) {
    let counters_now = counters_now_join("r", "perennial_workflow_run_steps");
    let row = fx
        .db
        .client()
        .query_one(
            &format!(
                "SELECT counters_now.open_steps, r.failed_steps, \
                     counters_now.next_ended_rank - s.ended_rank, \
                     (SELECT count(*) FROM perennial.perennial_task_runs h WHERE h.origin = 5) \
                 FROM perennial.perennial_workflow_runs r {counters_now} \
                 JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id \
                 WHERE r.id = $1"
            ),
            &[&run],
        )
        .await
        .expect("read the counters of the run");
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

/// Runs a wake-up whose inline step has `config` and the end hooks `hooks`.
/// Its body arms `fault`, which the write of its own end meets first, and then
/// ends by `body`.
async fn turn_with_a_fault_at_the_end_write(
    fx: &DurableFixture,
    proxy: &Arc<TaskFaultProxy>,
    fault: WireFaultRule,
    body: InlineBodyEnd,
    config: InlineStepConfig,
    hooks: Vec<HookTargetSpec>,
) -> Result<DurableTurnOutcome, BrokerError> {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = warm_plaintext_proxy_pool(proxy, fx.db.url()).await;
    let proxy = Arc::clone(proxy);
    run_durable_wake_up(
        pool,
        StatementLog::Off,
        &begun,
        &long_wake_up(fx),
        move |ctx| {
            Box::pin(async move {
                let input = b"{}".to_vec();
                let _step = ctx
                    .inline_step("work.inline", input, config, &hooks, move |_input| {
                        let proxy = Arc::clone(&proxy);
                        async move {
                            proxy.arm(fault);
                            body.result()
                        }
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .map(|report| report.outcome)
}

/// The first write of the end of an inline attempt loses its connection,
/// before the server committed it or after (its reply is lost): the wake-up
/// writes the end again, and the record holds the end, its counters and its
/// hook run once.
#[tokio::test]
async fn an_inline_end_that_lost_its_connection_is_written_again_and_recorded_once() {
    for fault in [
        WireFaultRule::ResetBeforeNextCommitSend,
        WireFaultRule::ResetOnNextCommitReply,
    ] {
        for body in [InlineBodyEnd::Returns, InlineBodyEnd::Fails] {
            let fx = DurableFixture::new().await;
            let run = fx.start_parent(b"{}").await;
            let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);

            let config = InlineStepConfig::default();
            let hooks = Vec::from(step_end_hook("work.echo"));
            let outcome =
                turn_with_a_fault_at_the_end_write(&fx, &proxy, fault, body, config, hooks).await;

            assert!(
                matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
                "{fault:?} {body:?}: the end is written again: {outcome:?}"
            );
            let (lost_replies, lost_commits, _silenced) = proxy.fired();
            assert_eq!(lost_replies + lost_commits, 1, "{fault:?} {body:?}");
            let expected = match body {
                InlineBodyEnd::Returns => StepRunEnd::of_first_attempt(
                    RunEndKind::Completed,
                    SeatEndCode::BodyEnded,
                    None,
                ),
                InlineBodyEnd::Fails => StepRunEnd::of_first_attempt(
                    RunEndKind::Failed,
                    SeatEndCode::BodyEnded,
                    Some("FLAKY"),
                ),
            };
            assert_eq!(
                step_run_end(&fx, run).await,
                Some(expected),
                "{fault:?} {body:?}"
            );
            assert_eq!(
                counters_after_the_step(&fx, run).await,
                (0, body.failed_steps(), 1, 1),
                "{fault:?} {body:?}: open steps, failed steps, ranks, hook runs"
            );
        }
    }
}

/// What the record holds of a run whose one step waits for its next attempt.
#[derive(Debug, PartialEq, Eq)]
struct RunThatWaitsForARetry {
    step_state: i16,
    /// The live facts of an attempt that the step row holds, of its three.
    live_facts: i32,
    superseded_attempts: i64,
    open_steps: i32,
    failed_steps: i32,
    next_ended_rank: i32,
    step_outcomes: i64,
}

/// Reads `run`, which has one step.
async fn run_that_waits_for_a_retry(fx: &DurableFixture, run: Uuid) -> RunThatWaitsForARetry {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT s.state, \
                 num_nonnulls(s.inline_attempt_claimed_at, s.inline_attempt_began_at, \
                     s.inline_attempt_claim_generation), \
                 (SELECT count(*) FROM perennial.perennial_task_runs t \
                  JOIN perennial.perennial_task_run_superseded_attempts a \
                    ON a.task_run_id = t.id AND a.retention_class_id = t.retention_class_id \
                  WHERE t.workflow_run_id = r.id), \
                 r.open_steps, r.failed_steps, r.next_ended_rank, \
                 (SELECT count(*) FROM perennial.perennial_workflow_run_step_outcomes o \
                  WHERE o.workflow_run_id = r.id) \
             FROM perennial.perennial_workflow_runs r \
             JOIN perennial.perennial_workflow_run_steps s ON s.workflow_run_id = r.id \
             WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the run that waits for a retry");
    RunThatWaitsForARetry {
        step_state: row.get(0),
        live_facts: row.get(1),
        superseded_attempts: row.get(2),
        open_steps: row.get(3),
        failed_steps: row.get(4),
        next_ended_rank: row.get(5),
        step_outcomes: row.get(6),
    }
}

/// The first write of the end of an inline attempt that leaves a retry loses
/// its connection, before the server committed it or after (its reply is lost):
/// the wake-up writes the end again and waits for the next attempt, and the
/// record holds one superseded attempt and a step that is still open.
#[tokio::test]
async fn an_inline_end_with_a_retry_that_lost_its_connection_is_written_again_and_leaves_one_retry()
{
    for fault in [
        WireFaultRule::ResetBeforeNextCommitSend,
        WireFaultRule::ResetOnNextCommitReply,
    ] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
        let config = InlineStepConfig {
            retry: retry_in_a_minute(),
            ..InlineStepConfig::default()
        };
        let fails = InlineBodyEnd::Fails;

        let outcome =
            turn_with_a_fault_at_the_end_write(&fx, &proxy, fault, fails, config, Vec::new()).await;

        assert!(
            matches!(
                outcome,
                Ok(DurableTurnOutcome::Suspend {
                    next_due_at: Some(_),
                    ..
                })
            ),
            "{fault:?}: the function waits for the next attempt: {outcome:?}"
        );
        let (lost_replies, lost_commits, _silenced) = proxy.fired();
        assert_eq!(lost_replies + lost_commits, 1, "{fault:?}");
        assert_eq!(
            run_that_waits_for_a_retry(&fx, run).await,
            RunThatWaitsForARetry {
                step_state: DurableStepState::Started.to_db_code(),
                live_facts: 0,
                superseded_attempts: 1,
                open_steps: 1,
                failed_steps: 0,
                next_ended_rank: 1,
                step_outcomes: 0,
            },
            "{fault:?}"
        );
    }
}

/// Runs a wake-up whose code arms `fault` and then makes the call of an inline
/// step with one retry: the begin of the attempt meets the fault at its commit.
/// The body counts itself in `bodies`, and ends by `body`.
async fn turn_with_a_fault_at_the_begin(
    fx: &DurableFixture,
    proxy: &Arc<TaskFaultProxy>,
    fault: WireFaultRule,
    bodies: &Arc<AtomicUsize>,
    body: InlineBodyEnd,
) -> Result<DurableTurnOutcome, BrokerError> {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let pool = warm_plaintext_proxy_pool(proxy, fx.db.url()).await;
    let (proxy, bodies) = (Arc::clone(proxy), Arc::clone(bodies));
    run_durable_wake_up(
        pool,
        StatementLog::Off,
        &begun,
        &long_wake_up(fx),
        move |ctx| {
            Box::pin(async move {
                let config = InlineStepConfig {
                    retry: retry_in_a_minute(),
                    ..InlineStepConfig::default()
                };
                proxy.arm(fault);
                let _step = ctx
                    .inline_step("work.inline", b"{}".to_vec(), config, &[], move |_input| {
                        let _before = bodies.fetch_add(1, Ordering::SeqCst);
                        async move { body.result() }
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        },
    )
    .await
    .map(|report| report.outcome)
}

/// The commit of the begin of an inline attempt loses its connection, before the
/// server got it or after (its reply is lost): the wake-up begins the same attempt
/// again, and its body runs once. It is so for the first attempt of a step and for
/// its retry.
#[tokio::test]
async fn an_inline_begin_that_lost_its_connection_is_sent_again_and_its_body_runs_once() {
    for fault in [
        WireFaultRule::ResetBeforeNextCommitSend,
        WireFaultRule::ResetOnNextCommitReply,
    ] {
        for attempt in [1_i16, 2] {
            let fx = DurableFixture::new().await;
            let run = fx.start_parent(b"{}").await;
            let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
            let bodies = Arc::new(AtomicUsize::new(0));
            if attempt == 2 {
                let (none, fails) = (WireFaultRule::PassThrough, InlineBodyEnd::Fails);
                let first = turn_with_a_fault_at_the_begin(&fx, &proxy, none, &bodies, fails).await;
                assert!(
                    matches!(first, Ok(DurableTurnOutcome::Suspend { .. })),
                    "the function waits for the next attempt: {first:?}"
                );
                pass_a_minute(&fx).await;
                bodies.store(0, Ordering::SeqCst);
            }

            let returns = InlineBodyEnd::Returns;
            let outcome =
                turn_with_a_fault_at_the_begin(&fx, &proxy, fault, &bodies, returns).await;

            assert!(
                matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
                "{fault:?} attempt {attempt}: the begin is sent again: {outcome:?}"
            );
            let (lost_replies, lost_commits, _silenced) = proxy.fired();
            assert_eq!(
                lost_replies + lost_commits,
                1,
                "{fault:?} attempt {attempt}"
            );
            assert_eq!(
                bodies.load(Ordering::SeqCst),
                1,
                "{fault:?} attempt {attempt}: the runs of the body"
            );
            assert_eq!(
                step_run_end(&fx, run).await,
                Some(StepRunEnd {
                    final_attempt: Some(attempt),
                    ..StepRunEnd::of_first_attempt(
                        RunEndKind::Completed,
                        SeatEndCode::BodyEnded,
                        None,
                    )
                }),
                "{fault:?} attempt {attempt}"
            );
            assert_eq!(
                counters_after_the_step(&fx, run).await,
                (0, 0, 1, 0),
                "{fault:?} attempt {attempt}: open steps, failed steps, ranks, hook runs"
            );
        }
    }
}

/// The wake-up `begun` on an isolated seat, whose body has 10 s to stop.
pub(super) fn hosted_alone(begun: &BegunWakeUp) -> HostedWakeUp {
    HostedWakeUp {
        dispatch: None,
        workflow_run_id: begun.workflow_run_id,
        retention_class_id: begun.retention_class_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        seat_kind: WakeUpSeatKind::Alone,
        body_place: WakeUpBodyPlace::RuntimeTask,
        body_hosting: BodyHosting::RuntimeTasks,
        policy: WakeUpPolicy::new(
            WAKE_UP_LIMIT,
            Duration::from_secs(10),
            Duration::ZERO,
            Duration::from_secs(10),
            3,
        )
        .expect("a valid policy"),
    }
}

/// Runs the engine of `begun` in the turn `context` of its host. The body of
/// its inline step cuts the database off, has the worker stop through `worker`,
/// and returns at its stop request.
async fn engine_stopped_without_a_database(
    begun: BegunWakeUp,
    options: DurableRunOptions,
    proxy: Arc<TaskFaultProxy>,
    url: String,
    worker: mpsc::Sender<WakeUpControlSignal>,
) -> WakeUpBodyDecision {
    let pool = warm_plaintext_proxy_pool(&proxy, &url).await;
    let report = run_durable_wake_up(pool, StatementLog::Off, &begun, &options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = InlineStepConfig::default();
            let _step = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let (proxy, worker) = (Arc::clone(&proxy), worker.clone());
                    async move {
                        proxy.cut_connections();
                        worker
                            .send(WakeUpControlSignal::Cancel(WakeUpCancelCause::WorkerStop))
                            .await
                            .expect("the host reads its control channel");
                        let signal = run_cancel_signal().expect("the body runs in its attempt");
                        signal.cancelled().await;
                        Ok(b"\"done\"".to_vec())
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    match report {
        Err(error) if error.is_retryable() => WakeUpBodyDecision::EngineStopped {
            cause: EngineStopCause::DatabaseCallFailed,
            steps_recorded: 0,
        },
        other => panic!("the end of the inline attempt cannot be written: {other:?}"),
    }
}

/// A worker stops while the body of an inline step runs, and the database
/// cannot be reached when the body returns: the end of the attempt is not written, so
/// the wake-up does not end as a clean yield, and the next wake-up records
/// the end of the attempt and goes on.
#[tokio::test]
async fn a_wake_up_stopped_without_a_database_ends_as_a_database_failure() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let proxy = Arc::new(TaskFaultProxy::start_for_url(fx.db.url()).await);
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&fx.pool), StatementLog::Off);
    let (worker, mut control) = mpsc::channel(1);

    let hosted = hosted_alone(&begun);
    let _ended = WakeUpHost::run_turn(&hosted, &committer, &mut control, |context| {
        let options = DurableRunOptions {
            wake_up_time_limit: context.remaining_wake_up_time(),
            phase: context.phase.clone(),
            cancel: context.cancel.clone(),
            ..DurableRunOptions::for_test_url(fx.db.url())
        };
        engine_stopped_without_a_database(
            begun.clone(),
            options,
            Arc::clone(&proxy),
            fx.db.url().to_owned(),
            worker.clone(),
        )
    })
    .await
    .expect("the end of the wake-up is written");

    let ended_how: i16 = fx
        .db
        .client()
        .query_one(
            "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("the wake-up has its record")
        .get(0);
    assert_eq!(
        ended_how,
        DATABASE_FAILURE.to_db_code(),
        "the wake-up left an attempt in flight, so its end is not a clean one"
    );

    let next = turn(&fx, &long_wake_up(&fx), |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = InlineStepConfig::default();
            let _stopped = ctx
                .inline_step("work.inline", input, config, &[], |_input| async {
                    Ok(b"\"again\"".to_vec())
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(next, Ok(DurableTurnOutcome::Completed { .. })),
        "the next wake-up records the end of the attempt and goes on: {next:?}"
    );
    let end = step_run_end(&fx, run)
        .await
        .expect("the attempt has its end");
    assert_eq!(end.ended_by, AttemptEndedBy::Recovery.to_db_code());
}

// ---------------------------------------------------------------------------
// The end of a step whose run ends before its next attempt
// ---------------------------------------------------------------------------

/// The kind of a step that runs inside its wake-up.
#[derive(Debug, Clone, Copy)]
enum StepInWakeUp {
    Inline,
    Database,
}

/// The policy of the steps below: `FLAKY` is retried once, 60 s later.
pub(super) fn retry_in_a_minute() -> StepRetry {
    retries_in_a_minute(1)
}

/// `FLAKY` is retried `retries` times, each 60 s after the failed attempt.
fn retries_in_a_minute(retries: u32) -> StepRetry {
    StepRetry::from_stored_options(&flaky_retry_options(retries, 60))
}

/// The end hook of a step that runs the queued task `task_name`.
pub(super) fn step_end_hook(task_name: &str) -> [HookTargetSpec; 1] {
    [HookTargetSpec::Task {
        task_name: task_name.to_owned(),
        deadline: EndHookDeadline::AfterEnd(Duration::from_secs(3_600)),
    }]
}

/// How one attempt of a step ends.
#[derive(Debug, Clone, Copy)]
enum AttemptGives {
    AValue,
    /// The declared error `FLAKY`.
    Flaky,
}

/// What the code of one deploy declares for a step, and how the attempt that it
/// runs ends.
#[derive(Debug, Clone, Copy)]
struct Deploy {
    /// The retries of `FLAKY` after the first attempt, 60 s apart.
    retries: u32,
    /// The queued task that the end hook of the step runs.
    hook_task: &'static str,
    attempt: AttemptGives,
}

/// The declared error `FLAKY` of an inline body, which a retry policy can
/// retry.
pub(super) fn flaky_inline_failure() -> InlineStepBodyError {
    InlineStepBodyError::Declared {
        error_code: "FLAKY".to_owned(),
        error_message: None,
        error_data: None,
        retryable: true,
    }
}

/// Runs one step of `kind` with one end hook, whose attempt fails with
/// `FLAKY`.
async fn flaky_step(
    ctx: &mut DurableContext,
    kind: StepInWakeUp,
    target: &DatabaseStepTarget,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let deploy = Deploy {
        retries: 1,
        hook_task: "work.echo",
        attempt: AttemptGives::Flaky,
    };
    step_of_deploy(ctx, kind, target, deploy).await
}

/// Runs one step of `kind` as the code of `deploy` declares it.
async fn step_of_deploy(
    ctx: &mut DurableContext,
    kind: StepInWakeUp,
    target: &DatabaseStepTarget,
    deploy: Deploy,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let input = b"{}".to_vec();
    let hooks = step_end_hook(deploy.hook_task);
    let retry = retries_in_a_minute(deploy.retries);
    match kind {
        StepInWakeUp::Inline => {
            let config = InlineStepConfig {
                retry,
                ..InlineStepConfig::default()
            };
            ctx.inline_step(
                "work.inline",
                input,
                config,
                &hooks,
                move |_input| async move {
                    match deploy.attempt {
                        AttemptGives::AValue => Ok(b"1".to_vec()),
                        AttemptGives::Flaky => Err(flaky_inline_failure()),
                    }
                },
            )
            .await
        }
        StepInWakeUp::Database => {
            let config = DatabaseStepConfig {
                retry,
                ..DatabaseStepConfig::default()
            };
            ctx.database_step(target, "work.db", input, config, &hooks, move |_db_tx| {
                Box::pin(async move {
                    match deploy.attempt {
                        AttemptGives::AValue => Ok(b"1".to_vec()),
                        AttemptGives::Flaky => Err(DatabaseStepBodyError::Declared {
                            error_code: "FLAKY".to_owned(),
                            error_message: None,
                            error_data: None,
                        }),
                    }
                })
            })
            .await
        }
    }
}

/// The state of `run`, the states of its steps, and the count of the hook
/// runs that its steps started.
pub(super) async fn states_after_the_ending(
    fx: &DurableFixture,
    run: Uuid,
) -> (i16, Vec<i16>, i64) {
    let row = fx
        .db
        .client()
        .query_one(
            "SELECT r.state, \
                 ARRAY(SELECT s.state FROM perennial.perennial_workflow_run_steps s \
                       WHERE s.workflow_run_id = r.id ORDER BY s.step_seq), \
                 (SELECT count(*) FROM perennial.perennial_task_runs h WHERE h.origin = 5) \
             FROM perennial.perennial_workflow_runs r WHERE r.id = $1",
            &[&run],
        )
        .await
        .expect("read the run, its steps and its hook runs");
    (row.get(0), row.get(1), row.get(2))
}

/// An inline step and a database step that wait for their next attempt when
/// an operator cancels the run: the ending starts no attempt, so it ends the
/// task run and the step cancelled, starts the end hook of the step, and
/// ends the run in the same wake-up.
#[tokio::test]
async fn an_ending_cancels_a_step_that_waits_for_its_next_attempt() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let target = database_target(&fx);
        let options = DurableRunOptions::for_test_url(fx.db.url());
        let run = fx.start_parent(b"{}").await;
        let failed = turn(&fx, &options, move |ctx| {
            Box::pin(async move {
                let _ended = flaky_step(ctx, kind, &target).await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        })
        .await;
        assert!(
            matches!(
                failed,
                Ok(DurableTurnOutcome::Suspend {
                    next_due_at: Some(_),
                    ..
                })
            ),
            "{kind:?}: the function waits for the next attempt: {failed:?}"
        );
        cancel(&fx, run).await;

        let ended = turn(&fx, &options, runs_no_code).await;

        assert!(
            matches!(ended, Ok(DurableTurnOutcome::Cancelled { .. })),
            "{kind:?}: the ending ends the step and the run: {ended:?}"
        );
        assert_eq!(
            step_run_end(&fx, run).await,
            Some(StepRunEnd {
                outcome: RunEndKind::Cancelled.to_db_code(),
                ended_by: AttemptEndedBy::WorkflowRunEnding.to_db_code(),
                final_attempt: None,
                seat_end: None,
                error_code: Some(ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING.to_owned()),
            }),
            "{kind:?}"
        );
        assert_eq!(
            states_after_the_ending(&fx, run).await,
            (
                WorkflowRunState::Cancelled.to_db_code(),
                vec![DurableStepState::Cancelled.to_db_code()],
                1
            ),
            "{kind:?}: the run, its step and the end hook"
        );
        let _events = crate::feed::support::assert_pending_events_known(fx.db.url()).await;
    }
}

/// Asserts that `ended` is the turn that ended the cancelled `run`, that no
/// step of it is started, and that the task run of its step has an end.
async fn assert_cancelled_with_no_open_step(
    fx: &DurableFixture,
    run: Uuid,
    ended: &Result<DurableTurnOutcome, BrokerError>,
) {
    assert!(
        matches!(ended, Ok(DurableTurnOutcome::Cancelled { .. })),
        "the ending ends the step and the run: {ended:?}"
    );
    let (state, steps, _hook_runs) = states_after_the_ending(fx, run).await;
    assert_eq!(state, WorkflowRunState::Cancelled.to_db_code());
    assert!(
        !steps.contains(&DurableStepState::Started.to_db_code()),
        "{steps:?}"
    );
    assert!(step_run_end(fx, run).await.is_some());
}

/// An operator cancels the run while the body of its inline step runs, and
/// the body then fails with a code that its policy retries: the run ends.
#[tokio::test]
async fn a_run_cancelled_during_an_inline_body_that_fails_ends() {
    let fx = Arc::new(DurableFixture::new().await);
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let run = fx.start_parent(b"{}").await;
    let operator = Arc::clone(&fx);
    let during = turn(&fx, &options, move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry: retry_in_a_minute(),
                ..InlineStepConfig::default()
            };
            let input = b"{}".to_vec();
            let _ended = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let operator = Arc::clone(&operator);
                    async move {
                        cancel(&operator, run).await;
                        Err::<Vec<u8>, _>(flaky_inline_failure())
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    // The failure ends the step, or the next wake-up of the ending ends it.
    let ended = match during {
        Ok(DurableTurnOutcome::Suspend { .. }) => turn(&fx, &options, runs_no_code).await,
        settled => settled,
    };
    assert_cancelled_with_no_open_step(&fx, run, &ended).await;
}

/// Makes `options` the stored options of the task `work.inline`.
pub(super) async fn store_inline_task_options(fx: &DurableFixture, options: &[u8]) {
    let changed = fx
        .db
        .client()
        .execute(
            "UPDATE perennial.perennial_task_options o SET options = $1 \
             FROM perennial.perennial_task_names n \
             WHERE n.name = 'work.inline' AND o.options_id = n.options_id",
            &[&options],
        )
        .await
        .expect("store the options");
    assert_eq!(changed, 1);
}

/// Gives `work.inline` a stored policy that retries an attempt that a wake-up
/// left at a database failure, and gives that policy.
async fn retry_attempts_left_by_a_database_failure(fx: &DurableFixture) -> StepRetry {
    let left = LEFT_BY_A_DATABASE_FAILURE.as_str();
    let options = String::from_utf8(flaky_retry_options(1, 60))
        .expect("the options are text")
        .replace("FLAKY", left)
        .into_bytes();
    store_inline_task_options(fx, &options).await;
    StepRetry::from_stored_options(&options)
}

/// Runs the wake-up `begun` up to the body of its inline step, whose policy
/// is `retry`, and drops it there, as the loss of its process does.
async fn lose_the_wake_up_in_an_inline_body(
    fx: &DurableFixture,
    begun: &BegunWakeUp,
    options: &DurableRunOptions,
    retry: StepRetry,
) {
    let running = Arc::new(tokio::sync::Notify::new());
    let tell = Arc::clone(&running);
    let lost = turn_of(fx, begun, options, move |ctx| {
        Box::pin(async move {
            let config = InlineStepConfig {
                retry,
                ..InlineStepConfig::default()
            };
            let input = b"{}".to_vec();
            let _ended = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let tell = Arc::clone(&tell);
                    async move {
                        tell.notify_one();
                        std::future::pending::<Result<Vec<u8>, InlineStepBodyError>>().await
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    });
    tokio::select! {
        ended = lost => panic!("the body of the inline step does not end: {ended:?}"),
        () = running.notified() => {}
    }
}

/// A run whose wake-up is lost during the body of an inline step, and that an
/// operator cancels before the next wake-up: the wake-up of the ending
/// records the end of the lost attempt and ends the run, although the policy
/// of the step retries such an end.
#[tokio::test]
async fn an_ending_that_recovers_a_lost_inline_attempt_ends_the_run() {
    let fx = DurableFixture::new().await;
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let retry = retry_attempts_left_by_a_database_failure(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    lose_the_wake_up_in_an_inline_body(&fx, &begun, &options, retry).await;
    let lost = WakeUpCommitRequest {
        workflow_run_id: run,
        retention_class_id: fx.wf_rc_id,
        worker_id: begun.worker_id,
        claim_generation: begun.claim_generation,
        ended_how: DATABASE_FAILURE,
        steps_recorded: 0,
        next_due_at: None,
        next_route_id: None,
        crash_limit: 3,
    };
    let recorded = PostgresWakeUpCommitter::new(Arc::clone(&fx.pool), StatementLog::Off)
        .commit(&lost)
        .await
        .expect("record the end of the lost wake-up");
    assert_eq!(
        recorded,
        WakeUpCommitOutcome::Committed(WakeUpReleaseOutcome::Released)
    );
    cancel(&fx, run).await;

    let ended = turn(&fx, &options, runs_no_code).await;

    assert_cancelled_with_no_open_step(&fx, run, &ended).await;
}

// ---------------------------------------------------------------------------
// A deploy between two attempts of a step
// ---------------------------------------------------------------------------

/// Moves the clock of the database past the retry delay of
/// [`retry_in_a_minute`].
pub(super) async fn pass_a_minute(fx: &DurableFixture) {
    let _now = fx
        .db
        .client()
        .query_one(
            "SELECT perennial.perennial_test_clock_advance(interval '61 seconds')",
            &[],
        )
        .await
        .expect("advance the clock");
}

/// Runs the first attempt of a step of `kind` with the code of `first`, and the
/// second one, 61 s later, with the code of `second`. Gives the end of the
/// second wake-up, whose function returns after the step.
async fn attempts_over_a_deploy(
    fx: &DurableFixture,
    kind: StepInWakeUp,
    [first, second]: [Deploy; 2],
) -> Result<DurableTurnOutcome, BrokerError> {
    let options = DurableRunOptions::for_test_url(fx.db.url());
    let target = database_target(fx);
    let of_deploy = |deploy: Deploy| {
        let target = target.clone();
        turn(fx, &options, move |ctx| {
            Box::pin(async move {
                let _ended = step_of_deploy(ctx, kind, &target, deploy).await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        })
    };
    let waits = of_deploy(first).await;
    assert!(
        matches!(
            waits,
            Ok(DurableTurnOutcome::Suspend {
                next_due_at: Some(_),
                ..
            })
        ),
        "{kind:?}: the function waits for the next attempt: {waits:?}"
    );
    pass_a_minute(fx).await;
    of_deploy(second).await
}

/// The tasks of the hook runs that the steps of a run started.
async fn hook_tasks(fx: &DurableFixture) -> Vec<String> {
    fx.db
        .client()
        .query(
            "SELECT n.name FROM perennial.perennial_task_runs r \
             JOIN perennial.perennial_task_names n ON n.task_name_id = r.task_name_id \
             WHERE r.origin = 5 ORDER BY n.name",
            &[],
        )
        .await
        .expect("read the hook runs")
        .into_iter()
        .map(|row| row.get(0))
        .collect()
}

/// A step keeps the end hook that its first attempt stored: a deploy that names
/// another task between two attempts changes new steps only.
#[tokio::test]
async fn a_deploy_between_two_attempts_does_not_change_the_hook_of_the_step() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let _run = fx.start_parent(b"{}").await;
        let first = Deploy {
            retries: 1,
            hook_task: "work.echo",
            attempt: AttemptGives::Flaky,
        };
        let second = Deploy {
            hook_task: "work.retry",
            attempt: AttemptGives::AValue,
            ..first
        };

        let ended = attempts_over_a_deploy(&fx, kind, [first, second]).await;

        assert!(
            matches!(ended, Ok(DurableTurnOutcome::Completed { .. })),
            "{kind:?}: {ended:?}"
        );
        assert_eq!(hook_tasks(&fx).await, ["work.echo"], "{kind:?}");
    }
}

/// A step keeps the number of attempts that its first attempt stored: after a
/// deploy that allows more, the last attempt of the old number ends the step.
#[tokio::test]
async fn a_deploy_between_two_attempts_does_not_change_the_attempts_of_the_step() {
    for kind in [StepInWakeUp::Inline, StepInWakeUp::Database] {
        let fx = DurableFixture::new().await;
        let run = fx.start_parent(b"{}").await;
        let first = Deploy {
            retries: 1,
            hook_task: "work.echo",
            attempt: AttemptGives::Flaky,
        };
        let second = Deploy {
            retries: 4,
            ..first
        };

        let ended = attempts_over_a_deploy(&fx, kind, [first, second]).await;

        assert!(
            matches!(ended, Ok(DurableTurnOutcome::Completed { .. })),
            "{kind:?}: {ended:?}"
        );
        let end = step_run_end(&fx, run)
            .await
            .expect("the task run of the step has its end");
        assert_eq!(
            (end.outcome, end.final_attempt, end.error_code.as_deref()),
            (RunEndKind::Failed.to_db_code(), Some(2), Some("FLAKY")),
            "{kind:?}"
        );
    }
}
