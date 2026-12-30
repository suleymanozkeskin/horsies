//! The body that a run of the walk executes in one turn.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::run_table::{Does, OwnStep};
use super::run_world::{AWAITED_SIGNAL, A_WHILE, SIGNAL_LIMIT};
use perennial_core_db::db::CorePool;
use perennial_core_durable::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use perennial_core_durable::durable::{
    database_step_app_database, DatabaseStepBodyError, DatabaseStepConfig, DatabaseStepTarget,
    DurableBodyError, DurableBodyResult, DurableContext, DurableSleepRequest, DurableTaskRequest,
    InlineStepBodyError, InlineStepConfig, StepRetry,
};
use perennial_core_model::core::fault_seam::IdClock;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::graph_runtime::GraphTimerTarget;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, WorkflowRunCommand,
};
use perennial_core_store::workflow_engine::quarantine::{
    CodePlace, QuarantineDetail, UnreadableRecord,
};
use perennial_core_store::workflow_engine::signals::SignalMatchKey;

/// The task of the queued step. Its policy retries `RETRIED_CODE`.
pub(super) const STEP_TASK: &str = "t.a";
/// The task of the inline step.
const INLINE_TASK: &str = "t.b";
/// The task of the database step.
pub(super) const DATABASE_TASK: &str = "walk.database";
/// A declared error of the test definitions.
const DECLARED_ERROR: &str = "USER_ERR";

/// What the body does in one turn.
pub(super) struct BodyOfOneTurn {
    /// The recorded calls of the turns before, in order.
    pub(super) calls: Vec<Does>,
    /// What the code does after them.
    pub(super) does: Does,
    /// A command on the run itself that comes while the body runs.
    pub(super) meets: Option<WorkflowRunCommand>,
    pub(super) pool: Arc<CorePool>,
}

/// Runs the body of one turn.
///
/// Errors: the suspend of a call with no answer, and the refusals of the
/// engine, as the code of a durable function passes them on.
pub(super) async fn run_body(
    ctx: &mut DurableContext,
    body: BodyOfOneTurn,
) -> Result<DurableBodyResult, DurableBodyError> {
    if let Some(command) = &body.meets {
        let _answer = Box::pin(run_workflow_run_command(
            &body.pool,
            StatementLog::Off,
            None,
            command,
        ))
        .await
        .expect("the command that comes in the turn");
    }
    for &call in &body.calls {
        recorded_call(ctx, &body.pool, call, AttemptOfOwnStep::Completes).await?;
    }
    match body.does {
        Does::WaitForSignal | Does::Sleep | Does::RunStep | Does::RunFlakyStep(_) => {
            recorded_call(ctx, &body.pool, body.does, AttemptOfOwnStep::Fails).await?;
            panic!("{:?} has its answer at once", body.does)
        }
        Does::NewSegment => ctx.new_segment(b"null".to_vec(), None),
        Does::Yield => Ok(DurableBodyResult::Yield),
        Does::Return => Ok(DurableBodyResult::Completed(b"null".to_vec())),
        Does::ReturnError => Ok(DurableBodyResult::Failed {
            error_code: DECLARED_ERROR.to_owned(),
            error_message: None,
            error_data: None,
        }),
        Does::Raise => Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            "the code of the walk raises",
        ))),
        Does::MeetsAnUnreadableRecord => Err(DurableBodyError::Quarantine(
            QuarantineDetail::record_unreadable(
                UnreadableRecord::EngineRow,
                "the walk cannot read this record",
            ),
        )),
    }
}

/// What the next attempt of a step that the wake-up runs itself does, when one runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptOfOwnStep {
    Completes,
    Fails,
}

/// Makes one call that the journal records, or replays it.
async fn recorded_call(
    ctx: &mut DurableContext,
    pool: &Arc<CorePool>,
    call: Does,
    attempt: AttemptOfOwnStep,
) -> Result<(), DurableBodyError> {
    match call {
        Does::WaitForSignal => {
            let awaited = WaitMember::Signal(SignalArrival::Declared {
                name: AWAITED_SIGNAL.to_owned(),
                match_key: SignalMatchKey::NoKey,
            });
            let until = WaitUntil::Bound(GraphTimerTarget::after_duration(SIGNAL_LIMIT));
            let _answer = ctx.wait_first(&[awaited], until).await?;
        }
        Does::Sleep => ctx.sleep(DurableSleepRequest::after(A_WHILE)).await?,
        Does::RunStep => {
            let step = ctx
                .start_task(DurableTaskRequest::new(STEP_TASK, b"1".to_vec()))
                .await?;
            let _outcome = ctx.await_step(step)?;
        }
        Does::RunFlakyStep(OwnStep::Inline) => run_the_inline_step(ctx, attempt).await?,
        Does::RunFlakyStep(OwnStep::Database) => run_the_database_step(ctx, pool, attempt).await?,
        Does::NewSegment
        | Does::Yield
        | Does::Return
        | Does::ReturnError
        | Does::Raise
        | Does::MeetsAnUnreadableRecord => panic!("the journal records no {call:?}"),
    }
    Ok(())
}

async fn run_the_inline_step(
    ctx: &mut DurableContext,
    attempt: AttemptOfOwnStep,
) -> Result<(), DurableBodyError> {
    let config = InlineStepConfig {
        retry: StepRetry::from_stored_options(&retries_after_a_while()),
        ..InlineStepConfig::default()
    };
    let _outcome = ctx
        .inline_step(INLINE_TASK, b"1".to_vec(), config, &[], move |_input| {
            let end = end_of_inline_attempt(attempt);
            async move { end }
        })
        .await?;
    Ok(())
}

async fn run_the_database_step(
    ctx: &mut DurableContext,
    pool: &Arc<CorePool>,
    attempt: AttemptOfOwnStep,
) -> Result<(), DurableBodyError> {
    let target = DatabaseStepTarget {
        pool: Arc::clone(pool),
        app_database: database_step_app_database(),
        ids: IdClock::Wall,
    };
    let config = DatabaseStepConfig {
        retry: StepRetry::from_stored_options(&retries_after_a_while()),
        ..DatabaseStepConfig::default()
    };
    let input = b"1".to_vec();
    let _outcome = ctx
        .database_step(&target, DATABASE_TASK, input, config, &[], move |_step| {
            let end = end_of_database_attempt(attempt);
            Box::pin(async move { end })
        })
        .await?;
    Ok(())
}

fn end_of_inline_attempt(attempt: AttemptOfOwnStep) -> Result<Vec<u8>, InlineStepBodyError> {
    match attempt {
        AttemptOfOwnStep::Completes => Ok(b"1".to_vec()),
        AttemptOfOwnStep::Fails => Err(InlineStepBodyError::Declared {
            error_code: DECLARED_ERROR.to_owned(),
            error_message: None,
            error_data: None,
            retryable: true,
        }),
    }
}

fn end_of_database_attempt(attempt: AttemptOfOwnStep) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match attempt {
        AttemptOfOwnStep::Completes => Ok(b"1".to_vec()),
        AttemptOfOwnStep::Fails => Err(DatabaseStepBodyError::Declared {
            error_code: DECLARED_ERROR.to_owned(),
            error_message: None,
            error_data: None,
        }),
    }
}

/// The stored options of a task that retries [`DECLARED_ERROR`] once, after
/// [`A_WHILE`].
fn retries_after_a_while() -> Vec<u8> {
    let micros = u64::try_from(A_WHILE.as_micros()).expect("half an hour in microseconds");
    serde_json::json!({
        "retry_policy": {
            "max_retries": 1,
            "intervals_micros": [micros],
            "backoff_strategy": "fixed",
            "jitter_percent": 0,
            "max_delay_micros": null,
            "retry_for": [DECLARED_ERROR],
        },
        "good_until": null,
        "timeout_micros": null,
        "execution": "SHARED_ASYNC",
        "cancel_grace_micros": 1_000_000,
    })
    .to_string()
    .into_bytes()
}
