//! Tests of the stop request that a workflow run gives to the inline step or to
//! the database step that runs in its wake-up. Each test runs the engine on
//! PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use uuid::Uuid;

use super::claim_fence_tests::database_target;
use super::started_step_tests::{cancel, cancel_with};
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::{
    long_wake_up, runs_no_code, states_after_the_ending, step_end_hook, step_run_end, turn,
    turn_of, StepRunEnd,
};
use crate::host::running_body::run_work::{run_cancel_signal, CancelCause, RunStopRequest};
use crate::host::running_body::wake_up_host::WakeUpWorkBell;
use crate::host::{
    answer_step_statement, StepStatement, StepStatementOutcome, StepStatementRefusal,
};
use perennial_core_model::catalog::{
    AttemptEndedBy, EndingTaskPolicy, RunEndKind, SeatEndCode, WorkflowRunState,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::pools::handle_for_test_url;

/// What asks the run to stop while the body of its inline step runs.
#[derive(Debug, Clone, Copy)]
enum RunStop {
    /// An operator cancels the run, running tasks included, and the worker
    /// tells the wake-up that work came.
    Cancel,
    /// The deadline of the run passes. Nothing tells the wake-up.
    Deadline,
}

impl RunStop {
    async fn happens(self, fx: &DurableFixture, run: Uuid, work_came: &WakeUpWorkBell) {
        match self {
            Self::Cancel => {
                cancel(fx, run).await;
                work_came.ring();
            }
            Self::Deadline => {
                fx.db
                    .client()
                    .execute(
                        "UPDATE perennial.perennial_workflow_runs \
                         SET deadline = perennial.perennial_now() + interval '50 milliseconds' \
                         WHERE id = $1",
                        &[&run],
                    )
                    .await
                    .expect("the run gets a deadline");
            }
        }
    }

    const fn run_state(self) -> WorkflowRunState {
        match self {
            Self::Cancel => WorkflowRunState::Cancelled,
            Self::Deadline => WorkflowRunState::Expired,
        }
    }
}

/// The body of an inline step reads the stop of its run as a stop request. The
/// attempt and its step end cancelled by the ending when the body stopped, with
/// the end hook of the step. The function suspends, and the next wake-up ends the
/// run.
#[tokio::test]
async fn a_running_inline_step_gets_the_stop_request_of_its_run() {
    for stop in [RunStop::Cancel, RunStop::Deadline] {
        let fx = Arc::new(DurableFixture::new().await);
        let options = long_wake_up(&fx);
        let work_came = options.work_came.clone();
        let run = fx.start_parent(b"{}").await;
        let during = Arc::clone(&fx);
        let suspended = turn(&fx, &options, move |ctx| {
            Box::pin(async move {
                let input = b"{}".to_vec();
                let config = InlineStepConfig::default();
                let hooks = step_end_hook("work.echo");
                ctx.inline_step("work.inline", input, config, &hooks, move |_input| {
                    let (during, work_came) = (Arc::clone(&during), work_came.clone());
                    async move {
                        stop.happens(&during, run, &work_came).await;
                        let signal = run_cancel_signal().expect("the body runs in its attempt");
                        signal.cancelled().await;
                        let RunStopRequest::Requested { cause, .. } = signal.stop_request() else {
                            panic!("the body sees no stop request");
                        };
                        assert_eq!(cause, CancelCause::WorkflowEnding);
                        Err(InlineStepBodyError::StopRequested)
                    }
                })
                .await
                .map(|ended| -> DurableBodyResult {
                    panic!("the code after the step runs, and the step gave {ended:?}")
                })
            })
        })
        .await;
        assert!(
            matches!(suspended, Ok(DurableTurnOutcome::Suspend { .. })),
            "{stop:?}: {suspended:?}"
        );
        let of_the_step = step_run_end(&fx, run).await;
        let ended = turn(&fx, &options, runs_no_code).await;
        assert!(ended.is_ok(), "{stop:?}: {ended:?}");
        assert_eq!(
            of_the_step,
            Some(StepRunEnd {
                outcome: RunEndKind::Cancelled.to_db_code(),
                ended_by: AttemptEndedBy::WorkflowRunEnding.to_db_code(),
                final_attempt: Some(1),
                seat_end: Some(SeatEndCode::StoppedAtStopRequest.to_db_code()),
                error_code: Some(ERROR_CODE_CANCELLED_BY_WORKFLOW_ENDING.to_owned()),
            }),
            "{stop:?}"
        );
        assert_eq!(
            states_after_the_ending(&fx, run).await,
            (
                stop.run_state().to_db_code(),
                vec![DurableStepState::Cancelled.to_db_code()],
                1
            ),
            "{stop:?}: the run, its step and the end hook"
        );
    }
}

/// A cancel that lets the running tasks finish gives no stop request to the
/// inline step that runs: its result is recorded, and then the run ends.
#[tokio::test]
async fn a_cancel_that_lets_running_tasks_finish_leaves_the_inline_step_alone() {
    let fx = Arc::new(DurableFixture::new().await);
    let options = long_wake_up(&fx);
    let work_came = options.work_came.clone();
    let run = fx.start_parent(b"{}").await;
    let during = Arc::clone(&fx);
    let _first = turn(&fx, &options, move |ctx| {
        Box::pin(async move {
            let input = b"{}".to_vec();
            let config = InlineStepConfig::default();
            let _step = ctx
                .inline_step("work.inline", input, config, &[], move |_input| {
                    let (during, work_came) = (Arc::clone(&during), work_came.clone());
                    async move {
                        cancel_with(&during, run, EndingTaskPolicy::WaitingOrClaimedOnly).await;
                        work_came.ring();
                        // Longer than the first look that nothing asks for.
                        tokio::time::sleep(Duration::from_millis(1_500)).await;
                        let signal = run_cancel_signal().expect("the body runs in its attempt");
                        assert!(!matches!(
                            signal.stop_request(),
                            RunStopRequest::Requested { .. }
                        ));
                        Ok(b"\"done\"".to_vec())
                    }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
        })
    })
    .await
    .expect("the turn runs");
    let end = step_run_end(&fx, run).await.expect("the step ended");
    assert_eq!(
        (end.outcome, end.final_attempt),
        (RunEndKind::Completed.to_db_code(), Some(1))
    );
}

/// Where the database step takes its connection from.
#[derive(Debug, Clone, Copy)]
enum StepConnection {
    /// A pool of one connection, which the wake-up uses too: an isolated child.
    TheOnlyOneOfTheWakeUp,
    /// A pool of the steps: a shared child.
    OfTheStepPool,
}

/// What the body of the database step does around the stop of its run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepBody {
    /// It writes a row, and its next statement runs for longer than the test.
    RunsAStatementAtTheStop,
    /// It returns, and the stop comes after it.
    ReturnsBeforeTheStop,
}

/// The longest time from the stop of the run to the end of the wake-up: far
/// below the statement of the body, and above the first look with a slow server.
const STOPPED_WITHIN: Duration = Duration::from_secs(15);

/// Runs one wake-up of a run whose database step meets `stop`, on `connection`.
/// Gives how the wake-up ended, and the run.
async fn database_step_that_meets(
    fx: &Arc<DurableFixture>,
    stop: RunStop,
    connection: StepConnection,
    step_body: StepBody,
) -> (Result<DurableTurnOutcome, BrokerError>, Uuid) {
    let one = NonZeroU32::MIN;
    let steps = handle_for_test_url(fx.db.url())
        .database_step_pool(one, false)
        .expect("the settings of a test database are accepted");
    let steps = Arc::new(steps);
    let (wake_up_pool, step_pool) = match connection {
        StepConnection::TheOnlyOneOfTheWakeUp => (Arc::clone(&steps), StepPool::SameAsWakeUp),
        StepConnection::OfTheStepPool => (
            Arc::clone(&fx.pool),
            StepPool::Separate {
                pool: Arc::clone(&steps),
            },
        ),
    };
    let options = DurableRunOptions {
        step_pool,
        ..long_wake_up(fx)
    };
    let work_came = options.work_came.clone();
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let target = DatabaseStepTarget {
        pool: steps,
        ..database_target(fx)
    };
    let during = Arc::clone(fx);
    let turn = run_durable_wake_up(wake_up_pool, StatementLog::Off, &begun, &options, |ctx| {
        Box::pin(async move {
            let config = DatabaseStepConfig::default();
            let hooks = step_end_hook("work.echo");
            let _step = ctx
                .database_step(
                    &target,
                    "work.db",
                    b"{}".to_vec(),
                    config,
                    &hooks,
                    |mut tx| {
                        let (during, work_came) = (Arc::clone(&during), work_came.clone());
                        Box::pin(async move {
                            tx.execute_sql(
                                "probe_write",
                                "INSERT INTO stop_probe VALUES (1)",
                                &[],
                                &[],
                            )
                            .await?;
                            if step_body == StepBody::RunsAStatementAtTheStop {
                                stop.happens(&during, run, &work_came).await;
                                tx.execute_sql("probe_sleep", "SELECT pg_sleep(60)", &[], &[])
                                    .await?;
                            }
                            Ok(b"\"done\"".to_vec())
                        })
                    },
                )
                .await?;
            stop.happens(&during, run, &work_came).await;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    });
    let report = tokio::time::timeout(STOPPED_WITHIN, turn)
        .await
        .expect("the wake-up ends soon after the stop of its run");
    (report.map(|report| report.outcome), run)
}

async fn fixture_with_a_probe_table() -> Arc<DurableFixture> {
    let fx = Arc::new(DurableFixture::new().await);
    fx.db
        .client()
        .batch_execute("CREATE TABLE stop_probe (id integer)")
        .await
        .expect("the table of the body");
    fx
}

async fn probe_rows(fx: &DurableFixture) -> i64 {
    fx.db
        .client()
        .query_one("SELECT count(*) FROM stop_probe", &[])
        .await
        .expect("read the rows of the body")
        .get(0)
}

/// The stop of the run cancels the statement of a database step that runs, also
/// where the step holds the only connection of its child. The transaction rolls
/// back, the step leaves no row and starts no hook, and the next wake-up ends
/// the run.
#[tokio::test]
async fn a_running_database_step_stops_with_its_run_and_writes_nothing() {
    for connection in [
        StepConnection::TheOnlyOneOfTheWakeUp,
        StepConnection::OfTheStepPool,
    ] {
        for stop in [RunStop::Cancel, RunStop::Deadline] {
            let fx = fixture_with_a_probe_table().await;
            let body = StepBody::RunsAStatementAtTheStop;
            let (turned, run) = database_step_that_meets(&fx, stop, connection, body).await;
            assert!(
                matches!(turned, Ok(DurableTurnOutcome::Suspend { .. })),
                "{connection:?}, {stop:?}: {turned:?}"
            );
            let ended = turn(&fx, &long_wake_up(&fx), runs_no_code).await;
            assert!(ended.is_ok(), "{connection:?}, {stop:?}: {ended:?}");
            assert_eq!(probe_rows(&fx).await, 0, "{connection:?}, {stop:?}");
            assert_eq!(
                states_after_the_ending(&fx, run).await,
                (stop.run_state().to_db_code(), Vec::new(), 0),
                "{connection:?}, {stop:?}: the run, its steps and the hook runs"
            );
        }
    }
}

/// A database step whose body returned before the stop of its run keeps its end:
/// its writes and its output commit.
#[tokio::test]
async fn a_database_step_that_returned_before_the_stop_of_its_run_commits() {
    let fx = fixture_with_a_probe_table().await;
    let (_turned, run) = database_step_that_meets(
        &fx,
        RunStop::Cancel,
        StepConnection::TheOnlyOneOfTheWakeUp,
        StepBody::ReturnsBeforeTheStop,
    )
    .await;
    assert_eq!(probe_rows(&fx).await, 1);
    let end = step_run_end(&fx, run).await.expect("the step ended");
    assert_eq!(
        (end.outcome, end.final_attempt),
        (RunEndKind::Completed.to_db_code(), Some(1))
    );
}

/// What stops the wake-up while the body of its database step runs.
#[derive(Debug, Clone, Copy)]
enum StopOfTheBody {
    /// The run ends with its running steps.
    ByTheRun(RunStop),
    /// The time limit of the wake-up passes.
    ByTheWakeUpLimit,
}

/// The time limit of the wake-up that [`StopOfTheBody::ByTheWakeUpLimit`] meets.
const SHORT_WAKE_UP_LIMIT: Duration = Duration::from_secs(2);

/// Runs a database step whose body goes on after `stop`, and gives the answer of
/// the statement that the body runs then.
async fn answer_after(fx: &Arc<DurableFixture>, stop: StopOfTheBody) -> StepStatementOutcome {
    let options = match stop {
        StopOfTheBody::ByTheRun(_) => long_wake_up(fx),
        StopOfTheBody::ByTheWakeUpLimit => DurableRunOptions {
            wake_up_time_limit: SHORT_WAKE_UP_LIMIT,
            ..DurableRunOptions::for_test_url(fx.db.url())
        },
    };
    let work_came = options.work_came.clone();
    let run = fx.start_parent(b"{}").await;
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let target = database_target(fx);
    let during = Arc::clone(fx);
    let (told, heard) = oneshot::channel();
    let mut told = Some(told);
    let turn = turn_of(fx, &begun, &options, |ctx| {
        Box::pin(async move {
            let config = DatabaseStepConfig::default();
            let input = b"{}".to_vec();
            let _step = ctx
                .database_step(&target, "work.db", input, config, &[], |mut tx| {
                    let (during, work_came) = (Arc::clone(&during), work_came.clone());
                    let told = told.take().expect("one run of the body");
                    Box::pin(async move {
                        match stop {
                            StopOfTheBody::ByTheRun(by) => {
                                by.happens(&during, run, &work_came).await;
                            }
                            StopOfTheBody::ByTheWakeUpLimit => {}
                        }
                        while tx.stopped_by().is_none() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        let late = StepStatement {
                            sql: "SELECT 1".to_owned(),
                            params: Vec::new(),
                        };
                        let answer = answer_step_statement(&mut tx, &late).await?;
                        told.send(answer).expect("the test waits for the answer");
                        Ok(b"\"done\"".to_vec())
                    })
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    });
    let _ended = tokio::time::timeout(STOPPED_WITHIN, turn)
        .await
        .expect("the wake-up ends soon after the stop");
    heard.await.expect("the body ran its late statement")
}

/// A body that goes on after a stop learns from its next statement what stopped
/// it: the end of its run, or its wake-up.
#[tokio::test]
async fn a_statement_after_a_stop_is_refused_with_the_cause_of_the_stop() {
    for (stop, by) in [
        (
            StopOfTheBody::ByTheRun(RunStop::Cancel),
            StepStopCause::RunEnding,
        ),
        (
            StopOfTheBody::ByTheRun(RunStop::Deadline),
            StepStopCause::RunEnding,
        ),
        (
            StopOfTheBody::ByTheWakeUpLimit,
            StepStopCause::WakeUpStopped,
        ),
    ] {
        let fx = Arc::new(DurableFixture::new().await);
        assert_eq!(
            answer_after(&fx, stop).await,
            StepStatementOutcome::Refused(StepStatementRefusal::StepStopped { by }),
            "{stop:?}"
        );
    }
}
