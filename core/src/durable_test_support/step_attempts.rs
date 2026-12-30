//! Attempts of inline steps and database steps: the options of a wake-up, one turn, and what the database holds after it.

use crate::durable::frontier::{run_durable_wake_up, DurableContext, DurableRunOptions};
use crate::durable::inline_step::InlineStepBodyError;
use crate::durable::tests::{flaky_retry_options, DurableFixture};
use crate::durable::wake_up::{yield_wake_up, WakeUpPolicy, YieldWakeUpRequest};
use crate::durable::{DurableTurnOutcome, StepRetry};
use crate::durable_test_support::graph_harness::DurableBodyFuture;
use crate::host::running_body::wake_up_host::{
    BodyHosting, HostedWakeUp, WakeUpBodyPlace, WakeUpSeatKind,
};
use perennial_core_model::catalog::{AttemptEndedBy, BuiltInCode, RunEndKind, SeatEndCode};
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::unbegun_wake_up::{BegunWakeUp, WakeUpReleaseOutcome};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// A wake-up time limit above [`LONGER_THAN_A_UNIT`].
pub(crate) const WAKE_UP_LIMIT: Duration = Duration::from_secs(120);

pub(crate) fn long_wake_up(fx: &DurableFixture) -> DurableRunOptions {
    DurableRunOptions {
        wake_up_time_limit: WAKE_UP_LIMIT,
        ..DurableRunOptions::for_test_url(fx.db.url())
    }
}

/// Runs the next wake-up of the parent run with `body`.
pub(crate) async fn turn<F>(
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
pub(crate) async fn turn_of<F>(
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
pub(crate) fn runs_no_code(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { panic!("a run in its ending runs no code of its function") })
}

/// The end of the task run of the only step of a run.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct StepRunEnd {
    pub(crate) outcome: i16,
    pub(crate) ended_by: i16,
    pub(crate) final_attempt: Option<i16>,
    pub(crate) seat_end: Option<i16>,
    pub(crate) error_code: Option<String>,
}

impl StepRunEnd {
    /// The end that the wake-up of the first attempt wrote.
    pub(crate) fn of_first_attempt(
        outcome: RunEndKind,
        seat_end: SeatEndCode,
        code: Option<&str>,
    ) -> Self {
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
pub(crate) async fn step_run_end(fx: &DurableFixture, run: Uuid) -> Option<StepRunEnd> {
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

/// Gives `begun` back as its host does after the stop of the worker.
pub(crate) async fn give_back(fx: &DurableFixture, begun: &BegunWakeUp) {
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

/// Asserts that `outcome` is the turn of a run whose step passed its own
/// timeout, and that the end of the attempt is recorded so.
pub(crate) async fn assert_timeout_recorded(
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

// ---------------------------------------------------------------------------
// The write of an end that a database failure stopped
// ---------------------------------------------------------------------------

/// How the inline body of a write test ends.
#[derive(Debug, Clone, Copy)]
pub(crate) enum InlineBodyEnd {
    Returns,
    Fails,
}

impl InlineBodyEnd {
    pub(crate) fn result(self) -> Result<Vec<u8>, InlineStepBodyError> {
        match self {
            Self::Returns => Ok(b"\"done\"".to_vec()),
            Self::Fails => Err(flaky_inline_failure()),
        }
    }

    /// The `failed_steps` of the run after the step.
    pub(crate) const fn failed_steps(self) -> i32 {
        match self {
            Self::Returns => 0,
            Self::Fails => 1,
        }
    }
}

/// The wake-up `begun` on an isolated seat, whose body has 10 s to stop.
pub(crate) fn hosted_alone(begun: &BegunWakeUp) -> HostedWakeUp {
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

/// The policy of the steps below: `FLAKY` is retried once, 60 s later.
pub(crate) fn retry_in_a_minute() -> StepRetry {
    retries_in_a_minute(1)
}

/// `FLAKY` is retried `retries` times, each 60 s after the failed attempt.
pub(crate) fn retries_in_a_minute(retries: u32) -> StepRetry {
    StepRetry::from_stored_options(&flaky_retry_options(retries, 60))
}

/// The end hook of a step that runs the queued task `task_name`.
pub(crate) fn step_end_hook(task_name: &str) -> [HookTargetSpec; 1] {
    [HookTargetSpec::Task {
        task_name: task_name.to_owned(),
        deadline: EndHookDeadline::AfterEnd(Duration::from_secs(3_600)),
    }]
}

/// The declared error `FLAKY` of an inline body, which a retry policy can
/// retry.
pub(crate) fn flaky_inline_failure() -> InlineStepBodyError {
    InlineStepBodyError::Declared {
        error_code: "FLAKY".to_owned(),
        error_message: None,
        error_data: None,
        retryable: true,
    }
}

/// The state of `run`, the states of its steps, and the count of the hook
/// runs that its steps started.
pub(crate) async fn states_after_the_ending(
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

/// Makes `options` the stored options of the task `work.inline`.
pub(crate) async fn store_inline_task_options(fx: &DurableFixture, options: &[u8]) {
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

// ---------------------------------------------------------------------------
// A deploy between two attempts of a step
// ---------------------------------------------------------------------------

/// Moves the clock of the database past the retry delay of
/// [`retry_in_a_minute`].
pub(crate) async fn pass_a_minute(fx: &DurableFixture) {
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
