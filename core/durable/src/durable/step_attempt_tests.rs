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

use crate::durable_test_support::step_attempts::{
    assert_timeout_recorded, flaky_inline_failure, give_back, long_wake_up, pass_a_minute,
    retries_in_a_minute, retry_in_a_minute, runs_no_code, states_after_the_ending, step_end_hook,
    step_run_end, store_inline_task_options, turn, turn_of, StepRunEnd, WAKE_UP_LIMIT,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use uuid::Uuid;

use super::claim_fence_tests::{create_ledger, database_target, ledger_rows};

use super::started_step_tests::cancel;
use super::tests::{flaky_retry_options, DurableFixture};
use super::*;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url_with_timeout;

use crate::host::running_body::wake_up_host::{
    PostgresWakeUpCommitter, WakeUpCommitOutcome, WakeUpCommitRequest, WakeUpCommitter,
};

use perennial_core_store::test_support::pass_time;

use perennial_core_model::catalog::{
    AttemptEndedBy, BuiltInCode, RunEndKind, SeatEndCode, WorkflowRunState,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};

/// More time than one unit of database work has on the pools of the fixture
/// (30 s, the default `pool_timeout_seconds`).
const LONGER_THAN_A_UNIT: Duration = Duration::from_secs(35);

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

/// The timeout of a database step counts from the begin of its body: a body that
/// waited longer than that for a busy event loop completes.
#[tokio::test]
async fn a_database_step_whose_body_waits_for_its_host_past_the_timeout_completes() {
    let fx = DurableFixture::new().await;
    let target = database_target(&fx);
    let run = fx.start_parent(b"{}").await;
    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let _ended = ctx
                .database_step(&target, "work.db", input, timed_step(), &[], |tx| {
                    Box::pin(async move {
                        let wait = tx.waits_for_its_host();
                        tokio::time::sleep(STEP_TIMEOUT * 3).await;
                        drop(wait);
                        tokio::time::sleep(STEP_TIMEOUT / 4).await;
                        Ok(b"\"done\"".to_vec())
                    })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    assert!(
        matches!(outcome, Ok(DurableTurnOutcome::Completed { .. })),
        "{outcome:?}"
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

/// The body of a database step has its timeout after its wait, not more.
#[tokio::test]
async fn a_database_step_that_waited_for_its_host_still_ends_at_its_timeout() {
    let fx = DurableFixture::new().await;
    let target = database_target(&fx);
    let run = fx.start_parent(b"{}").await;
    let outcome = turn(&fx, &long_wake_up(&fx), move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let _ended = ctx
                .database_step(&target, "work.db", input, timed_step(), &[], |tx| {
                    Box::pin(async move {
                        let wait = tx.waits_for_its_host();
                        tokio::time::sleep(STEP_TIMEOUT * 3).await;
                        drop(wait);
                        tokio::time::sleep(STEP_TIMEOUT * 5).await;
                        Ok(b"\"done\"".to_vec())
                    })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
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
// The end of a step whose run ends before its next attempt
// ---------------------------------------------------------------------------

/// The kind of a step that runs inside its wake-up.
#[derive(Debug, Clone, Copy)]
enum StepInWakeUp {
    Inline,
    Database,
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
        let _events =
            perennial_core_store::feed::support::assert_pending_events_known(fx.db.url()).await;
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
