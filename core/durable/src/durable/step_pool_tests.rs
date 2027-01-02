//! Tests of the connection of a database step: the pool that it comes from, how
//! long the step waits for it, and the phase of the wake-up around the code of
//! the step. A time limit that passes in a database call of Perennial is not
//! blamed on the run. Each test runs the engine's production path on
//! PostgreSQL. Time passes on the client clock alone ([`pass_time`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::claim_fence_tests::{create_ledger, database_target};
use super::end_statement_tests::{options_with, phase_at_the_lock, turn_with};
use super::tests::DurableFixture;
use super::*;
use crate::durable::wake_up::{EngineStopCause, DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS};
use crate::durable_test_support::step_attempts::{hosted_alone, long_wake_up, WAKE_UP_LIMIT};
use crate::host::running_body::wake_up_host::{
    PostgresWakeUpCommitter, WakeUpBodyDecision, WakeUpHost, WakeUpPhaseTracker,
};
use crate::host::running_body::wake_up_report::WakeUpPhase;
use crate::host::{
    AppCode, AppCodeParts, ChildStartHook, DatabaseStepBody, DatabaseStepCall, DatabaseStepFuture,
    DurableBody, DurableBodyFuture, DurableContextHandle, HostedCode, WorkflowCode,
};
use perennial_core_db::db::{CheckoutClass, CorePool, PooledConnection};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::TaskRegistry;
use perennial_core_model::refusal::RegisteredName;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::handle_for_test_url;
use perennial_core_store::test_support::pass_time;
use perennial_core_store::workflow_engine::unbegun_wake_up::BegunWakeUp;

/// More time than one unit of database work has on the pools of the fixture
/// (30 s, the default `pool_timeout_seconds`).
const LONGER_THAN_A_UNIT: Duration = Duration::from_secs(35);

/// The longest that a body may go on after its stop: the default cancel grace
/// of a wake-up.
const STOP_BOUND: Duration = Duration::from_micros(DEFAULT_WAKE_UP_CANCEL_GRACE_MICROS);

/// The longest wait for a step that must wait for its connection.
const SEEN_WITHIN: Duration = Duration::from_secs(20);

/// The time that a wake-up has to act on the timers that just passed.
const TIMERS_RUN: Duration = Duration::from_millis(200);

/// The pool of the database steps of a child, with one connection.
fn step_pool(fx: &DurableFixture) -> Arc<CorePool> {
    let pool = handle_for_test_url(fx.db.url())
        .database_step_pool(NonZeroU32::MIN, false)
        .expect("the settings of a test database are accepted");
    Arc::new(pool)
}

/// The pool of the database steps of a child, whose only connection the test
/// holds.
struct HeldStepPool {
    steps: Arc<CorePool>,
    held: PooledConnection,
}

impl HeldStepPool {
    async fn of(fx: &DurableFixture) -> Self {
        let steps = step_pool(fx);
        let held = steps
            .checkout(CheckoutClass::Batch)
            .await
            .expect("take the only connection of the steps");
        Self { steps, held }
    }

    /// The target of a step that takes its connection from this pool.
    fn target(&self, fx: &DurableFixture) -> DatabaseStepTarget {
        DatabaseStepTarget {
            pool: Arc::clone(&self.steps),
            ..database_target(fx)
        }
    }

    async fn until_a_step_waits(&self) {
        let waits = async {
            while self.steps.status().waiting == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(SEEN_WITHIN, waits)
            .await
            .expect("the step waits for a connection of its pool");
    }

    /// Starts a wake-up on a task of its own, and gives the task when its
    /// database step waits for a connection.
    async fn waiting_turn(
        &self,
        fx: &DurableFixture,
        options: DurableRunOptions,
    ) -> JoinHandle<Result<DurableTurnOutcome, BrokerError>> {
        let _run = fx.start_parent(b"{}").await;
        let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
        let turn = tokio::spawn(turn_with_a_step(
            Arc::clone(&fx.pool),
            begun,
            options,
            self.target(fx),
        ));
        self.until_a_step_waits().await;
        turn
    }
}

/// Runs the wake-up `begun`, whose body runs one database step on `target`.
/// The body of the step returns at once.
async fn turn_with_a_step(
    pool: Arc<CorePool>,
    begun: BegunWakeUp,
    options: DurableRunOptions,
    target: DatabaseStepTarget,
) -> Result<DurableTurnOutcome, BrokerError> {
    run_durable_wake_up(pool, StatementLog::Off, &begun, &options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = DatabaseStepConfig::default();
            let _step = ctx
                .database_step(&target, "work.db", input, config, &[], |_db_tx| {
                    Box::pin(async { Ok(b"\"done\"".to_vec()) })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await
    .map(|report| report.outcome)
}

/// A step waits for its connection for as long as its wake-up runs, also for
/// more time than one unit of database work has, and then runs. The pool opens
/// no second connection for it.
#[tokio::test]
async fn a_step_waits_for_its_connection_for_longer_than_a_unit_of_database_work() {
    let fx = DurableFixture::new().await;
    let pool = HeldStepPool::of(&fx).await;
    let turn = pool.waiting_turn(&fx, long_wake_up(&fx)).await;

    pass_time(LONGER_THAN_A_UNIT).await;
    tokio::time::sleep(TIMERS_RUN).await;

    assert_eq!(
        pool.steps.status().waiting,
        1,
        "the step still waits for its connection"
    );
    drop(pool.held);
    let outcome = turn.await.expect("the wake-up ends");
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "{outcome:?}"
    );
    assert_eq!(
        pool.steps.status().open,
        1,
        "the pool has its one connection"
    );
}

/// The stop of a wake-up ends the wait of its step, so the wake-up stops within
/// its cancel grace and is not stuck.
#[tokio::test]
async fn a_stop_ends_the_wait_of_a_step_for_its_connection() {
    let fx = DurableFixture::new().await;
    let pool = HeldStepPool::of(&fx).await;
    let stop = CancellationToken::new();
    let options = DurableRunOptions {
        cancel: stop.clone(),
        ..long_wake_up(&fx)
    };
    let turn = pool.waiting_turn(&fx, options).await;

    stop.cancel();
    let outcome = tokio::time::timeout(STOP_BOUND, turn)
        .await
        .expect("the stop ends the wait of the step within the cancel grace")
        .expect("the wake-up ends");

    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::WakeUpTimeLimit { .. })),
        "{outcome:?}"
    );
    assert_eq!(pool.steps.status().waiting, 0);
    drop(pool.held);
}

/// The engine of `begun` under its host. A stopped engine gives its decision
/// after the stop, as in a child process.
async fn engine_under_its_host(
    pool: Arc<CorePool>,
    begun: BegunWakeUp,
    options: DurableRunOptions,
    target: DatabaseStepTarget,
) -> WakeUpBodyDecision {
    let stop = options.cancel.clone();
    match turn_with_a_step(pool, begun, options, target).await {
        Ok(DurableTurnOutcome::WakeUpTimeLimit { steps_recorded }) => {
            stop.cancelled().await;
            WakeUpBodyDecision::Yield { steps_recorded }
        }
        Err(error) if error.is_retryable() => WakeUpBodyDecision::EngineStopped {
            cause: EngineStopCause::DatabaseCallFailed,
            steps_recorded: 0,
        },
        other => panic!("the step got no connection: {other:?}"),
    }
}

/// How the ended wake-ups of `run` ended, by their codes in the database.
async fn seat_ends(fx: &DurableFixture, run: Uuid) -> Vec<i16> {
    fx.db
        .client()
        .query(
            "SELECT ended_how FROM perennial.perennial_workflow_run_wake_ups \
             WHERE workflow_run_id = $1 ORDER BY wake_up_generation",
            &[&run],
        )
        .await
        .expect("read the wake-up records")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The time limit of a wake-up passes while its step waits for a connection:
/// the code of the run did not run then, so the wake-up ends as a time limit in
/// a database call, which blames no run.
#[tokio::test]
async fn a_time_limit_that_passes_in_the_wait_for_a_connection_is_not_blamed_on_the_run() {
    let fx = DurableFixture::new().await;
    let pool = HeldStepPool::of(&fx).await;
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let committer = PostgresWakeUpCommitter::new(Arc::clone(&fx.pool), StatementLog::Off);
    let (_worker, mut control) = mpsc::channel(1);
    let hosted = hosted_alone(&begun);

    let turn = WakeUpHost::run_turn(&hosted, &committer, &mut control, |context| {
        let options = DurableRunOptions {
            wake_up_time_limit: context.remaining_wake_up_time(),
            phase: context.phase.clone(),
            cancel: context.cancel.clone(),
            ..DurableRunOptions::for_test_url(fx.db.url())
        };
        engine_under_its_host(
            Arc::clone(&fx.pool),
            begun.clone(),
            options,
            pool.target(&fx),
        )
    });
    let (ended, ()) = tokio::join!(turn, async {
        pool.until_a_step_waits().await;
        pass_time(WAKE_UP_LIMIT).await;
    });
    let _outcome = ended.expect("the end of the wake-up is written");

    assert_eq!(
        seat_ends(&fx, run).await,
        [SeatEndCode::TimeLimitInDatabaseCall.to_db_code()]
    );
    drop(pool.held);
}

/// The database step that keeps the process id of the server session that it
/// runs on.
struct KeepsItsBackend {
    seen: Arc<AtomicI32>,
}

impl DatabaseStepBody for KeepsItsBackend {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        self.seen.store(tx.backend_pid(), Ordering::SeqCst);
        Box::pin(async move { Ok(plain_input) })
    }
}

/// The code of an app with the database step `work.db`.
fn code_with_the_step(step: KeepsItsBackend) -> AppCode {
    let mut database_steps: BTreeMap<RegisteredName, Arc<dyn DatabaseStepBody>> = BTreeMap::new();
    let name = RegisteredName::new("work.db".to_owned()).expect("a step name");
    let _first = database_steps.insert(name, Arc::new(step));
    AppCode::new(AppCodeParts {
        tasks: TaskRegistry::new(),
        database_steps,
        workflows: WorkflowCode::new(),
        value_types: BTreeMap::new(),
        child_start: ChildStartHook::NoHook,
        codec: AppCodec::PlainValues,
    })
}

/// Runs the next wake-up of the parent with the hosted code `body` of the app
/// `code`.
async fn hosted_turn(
    fx: &DurableFixture,
    options: DurableRunOptions,
    code: AppCode,
    body: &dyn DurableBody,
) -> Result<DurableWakeUpReport, BrokerError> {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let hosted = HostedCode::of_test(Arc::new(code));
    run_hosted_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        hosted,
        body,
    )
    .await
}

/// A database step of the code of an app runs on a connection of the step pool
/// that the wake-up has.
#[tokio::test]
async fn a_hosted_step_runs_on_a_connection_of_the_step_pool_of_its_wake_up() {
    let fx = DurableFixture::new().await;
    let steps = step_pool(&fx);
    let mut only = steps
        .checkout(CheckoutClass::Batch)
        .await
        .expect("open the only connection of the steps");
    let rows = only
        .query_unnamed(
            "backend_of_the_steps",
            perennial_core_db::db::CommitOfRun::ShowsNothing,
            "SELECT pg_backend_pid()",
            &[],
            &[],
            steps.caller_work_deadline(),
        )
        .await
        .expect("read the session");
    let backend: i32 = rows.rows.first().expect("one row").get(0);
    drop(only);
    let _run = fx.start_parent(b"{}").await;
    let options = DurableRunOptions {
        step_pool: StepPool::Separate {
            pool: Arc::clone(&steps),
        },
        ..long_wake_up(&fx)
    };
    let seen = Arc::new(AtomicI32::new(0));
    let code = code_with_the_step(KeepsItsBackend {
        seen: Arc::clone(&seen),
    });
    let body = |ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            let _step = ctx
                .run_database_step(DatabaseStepCall {
                    task_name: "work.db".to_owned(),
                    plain_input: b"{}".to_vec().into(),
                    config: DatabaseStepConfig::default(),
                    end_hooks: Vec::new(),
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    };

    let ended = hosted_turn(&fx, options, code, &body).await;

    assert!(
        matches!(&ended, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Completed { .. })),
        "{ended:?}"
    );
    assert_eq!(
        seen.load(Ordering::SeqCst),
        backend,
        "the step runs on the connection of the step pool"
    );
}

/// The place in a database step that waits for the lock of another session.
#[derive(Debug, Clone, Copy)]
enum LockMet {
    Open,
    Code,
    End,
}

impl LockMet {
    const ALL: [Self; 3] = [Self::Open, Self::Code, Self::End];

    /// Takes the lock of a table that this place meets first.
    const fn take(self) -> &'static str {
        match self {
            Self::Open => {
                "BEGIN; LOCK TABLE perennial.perennial_task_run_superseded_attempts \
                 IN ACCESS EXCLUSIVE MODE"
            }
            Self::Code => "BEGIN; LOCK TABLE app_ledger IN ACCESS EXCLUSIVE MODE",
            Self::End => "BEGIN; LOCK TABLE perennial.perennial_task_run_ends IN SHARE MODE",
        }
    }

    const fn phase(self) -> WakeUpPhase {
        match self {
            Self::Code => WakeUpPhase::DatabaseStepUserSql,
            Self::Open | Self::End => WakeUpPhase::PerennialDbCall,
        }
    }
}

/// The statements of Perennial before and after the code of a step are a database
/// call, and the statements of the code are the code of the run.
#[tokio::test]
async fn a_step_is_a_database_call_except_in_its_own_code() {
    for met in LockMet::ALL {
        let fx = DurableFixture::new().await;
        create_ledger(&fx).await;
        let _run = fx.start_parent(b"{}").await;
        let target = database_target(&fx);
        let holder = Arc::new(fx.db.connect().await);
        let phase = WakeUpPhaseTracker::new(WakeUpPhase::ReplayOrUserCode);
        let in_the_code = Arc::clone(&holder);
        let turn = turn_with(&fx, options_with(&fx, &phase), move |ctx| {
            Box::pin(async move {
                in_the_code
                    .batch_execute(met.take())
                    .await
                    .expect("take the lock");
                let input = b"{}".to_vec();
                let config = DatabaseStepConfig::default();
                let _step = ctx
                    .database_step(&target, "work.db", input, config, &[], |mut db_tx| {
                        Box::pin(async move {
                            let insert = "INSERT INTO app_ledger (id, label) VALUES (1, 'row')";
                            db_tx.execute_sql("ledger", insert, &[], &[]).await?;
                            Ok(b"\"done\"".to_vec())
                        })
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        });

        let (seen, ended) = phase_at_the_lock(&fx, &holder, &phase, turn).await;

        assert_eq!(seen, met.phase(), "{met:?}");
        assert!(
            matches!(&ended, Ok(report) if matches!(report.outcome, DurableTurnOutcome::Completed { .. })),
            "{met:?}: {ended:?}"
        );
    }
}

/// A call of the code of an app waits for the run row before it starts new
/// work: that wait is a database call, not the code of the run.
#[tokio::test]
async fn a_call_that_waits_for_the_run_row_is_a_database_call() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let holder = Arc::new(fx.db.connect().await);
    let phase = WakeUpPhaseTracker::new(WakeUpPhase::ReplayOrUserCode);
    let in_the_code = Arc::clone(&holder);
    let body = move |ctx: DurableContextHandle| -> DurableBodyFuture {
        let in_the_code = Arc::clone(&in_the_code);
        Box::pin(async move {
            let hold = format!(
                "BEGIN; SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = '{run}' FOR UPDATE"
            );
            in_the_code
                .batch_execute(&hold)
                .await
                .expect("hold the run row");
            let step = DurableTaskRequest::new("work.echo", b"1".to_vec());
            let _started = ctx.start_step(step).await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    };
    let code = AppCode::of_tasks(TaskRegistry::new());
    let turn = hosted_turn(&fx, options_with(&fx, &phase), code, &body);

    let (seen, ended) = phase_at_the_lock(&fx, &holder, &phase, turn).await;

    assert!(seen.is_database_call_phase(), "{seen:?}");
    assert!(ended.is_ok(), "{ended:?}");
}

/// What stops the database step of [`phase_of_the_limit_after_a_step`].
#[derive(Debug, Clone, Copy)]
enum StopOfTheStep {
    TheLimit,
    /// The cancel of the wake-up, with nearly all of its time left.
    ACancel,
}

/// Moves the clock of the timers by [`WAKE_UP_LIMIT`], and gives no other task a turn. So the
/// body ends before its watchdog sees that the limit passed, as it can on a busy machine.
async fn pass_time_with_no_turn_for_others() {
    let mut passing = Box::pin(pass_time(WAKE_UP_LIMIT));
    // The first poll moves the clock, and its rest would only wait for the other tasks.
    std::future::poll_fn(|context| {
        let _the_clock_moved = passing.as_mut().poll(context);
        std::task::Poll::Ready(())
    })
    .await;
}

/// The phase that a wake-up keeps as the one of its limit, after `stop` stopped its database
/// step. The tracker sees its limit a day later, so only the step can say that the limit
/// stopped its SQL. The body ends with an error, after which the step sends no statement that
/// gives its watchdog a turn: the stop comes before whatever the body gave.
async fn phase_of_the_limit_after_a_step(stop: StopOfTheStep) -> WakeUpPhase {
    let fx = DurableFixture::new().await;
    create_ledger(&fx).await;
    let _run = fx.start_parent(b"{}").await;
    let target = database_target(&fx);
    let a_day_later = tokio::time::Instant::now() + Duration::from_secs(86_400);
    let code = WakeUpPhase::ReplayOrUserCode;
    let phase = WakeUpPhaseTracker::with_limit(code, a_day_later.into_std());
    let cancel = CancellationToken::new();
    let options = DurableRunOptions {
        wake_up_time_limit: WAKE_UP_LIMIT,
        cancel: cancel.clone(),
        ..options_with(&fx, &phase)
    };
    let ended = turn_with(&fx, options, move |ctx| {
        Box::pin(async move {
            let (input, config) = (b"{}".to_vec(), DatabaseStepConfig::default());
            let _step = ctx
                .database_step(&target, "work.db", input, config, &[], |_db_tx| {
                    let cancel = cancel.clone();
                    Box::pin(async move {
                        match stop {
                            StopOfTheStep::TheLimit => pass_time_with_no_turn_for_others().await,
                            StopOfTheStep::ACancel => cancel.cancel(),
                        }
                        Err(DatabaseStepBodyError::Unhandled("late".to_owned()))
                    })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await
    .expect("the end of the wake-up is written");
    assert!(
        matches!(ended.outcome, DurableTurnOutcome::WakeUpTimeLimit { .. }),
        "{stop:?}: {ended:?}"
    );
    assert_eq!(phase.current(), code);
    phase.at_the_time_limit()
}

/// The limit of the wake-up stops a database step a moment before it passes: the budget of
/// the step is rounded down. A host that wakes after the step reads that its SQL held the
/// wake-up at the limit.
#[tokio::test]
async fn a_database_step_that_the_limit_stops_early_is_the_phase_of_the_limit() {
    let kept = phase_of_the_limit_after_a_step(StopOfTheStep::TheLimit).await;
    assert_eq!(kept, WakeUpPhase::DatabaseStepUserSql);
}

/// A cancel stops the step long before the limit, which can still pass in any other phase.
#[tokio::test]
async fn a_database_step_that_a_cancel_stops_is_not_the_phase_of_the_limit() {
    let kept = phase_of_the_limit_after_a_step(StopOfTheStep::ACancel).await;
    assert_eq!(kept, WakeUpPhase::ReplayOrUserCode);
}

/// The body sets a `lock_timeout` of its own and writes a row with a deferred foreign key.
/// Another session holds the row that the key names, so the check of the constraint after
/// the body gets no lock. This is an error of the step, for its retry policy. It is not the
/// limit of the wake-up, which would hold the seat until that limit, and not the timeout of
/// the step.
#[tokio::test]
async fn a_lock_timeout_of_the_app_at_a_deferred_constraint_is_the_error_of_its_step() {
    for step_timeout in [None, Some(Duration::from_secs(60))] {
        let fx = DurableFixture::new().await;
        fx.db
            .client()
            .batch_execute(
                "CREATE TABLE app_orders (id integer PRIMARY KEY); \
                 INSERT INTO app_orders VALUES (1); \
                 CREATE TABLE app_lines (order_id integer NOT NULL \
                     REFERENCES app_orders (id) DEFERRABLE INITIALLY DEFERRED)",
            )
            .await
            .expect("create the tables of the app");
        let holder = fx.db.connect().await;
        holder
            .batch_execute("BEGIN; SELECT 1 FROM app_orders WHERE id = 1 FOR UPDATE")
            .await
            .expect("hold the order");
        let run = fx.start_parent(b"{}").await;
        let target = database_target(&fx);
        let phase = WakeUpPhaseTracker::new(WakeUpPhase::ReplayOrUserCode);
        let ended = turn_with(&fx, options_with(&fx, &phase), move |ctx| {
            Box::pin(async move {
                let config = DatabaseStepConfig {
                    step_timeout,
                    ..DatabaseStepConfig::default()
                };
                let input = b"{}".to_vec();
                let _step = ctx
                    .database_step(&target, "work.db", input, config, &[], |mut db_tx| {
                        Box::pin(async move {
                            let wait = "SET LOCAL lock_timeout = '200ms'";
                            db_tx.execute_sql("lock_timeout", wait, &[], &[]).await?;
                            let insert = "INSERT INTO app_lines (order_id) VALUES (1)";
                            db_tx.execute_sql("line", insert, &[], &[]).await?;
                            Ok(b"\"written\"".to_vec())
                        })
                    })
                    .await?;
                Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        })
        .await
        .expect("the end of the wake-up is written");

        assert!(
            !matches!(ended.outcome, DurableTurnOutcome::WakeUpTimeLimit { .. }),
            "{step_timeout:?}: {ended:?}"
        );
        let code: String = fx
            .db
            .client()
            .query_one(
                "SELECT ec.code FROM perennial.perennial_task_runs r \
                 JOIN perennial.perennial_task_run_ends e \
                   ON e.task_run_id = r.id AND e.retention_class_id = r.retention_class_id \
                 JOIN perennial.perennial_error_codes ec ON ec.error_code_id = e.error_code_id \
                 WHERE r.workflow_run_id = $1 AND r.step_seq = 1",
                &[&run],
            )
            .await
            .expect("the failed end of the step")
            .get(0);
        assert_eq!(code, "UNHANDLED_EXCEPTION", "{step_timeout:?}");
        holder.batch_execute("ROLLBACK").await.expect("release");
    }
}
