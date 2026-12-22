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

use super::run_table::Does;
use super::run_world::{AWAITED_SIGNAL, A_WHILE, SIGNAL_LIMIT};
use crate::broker::core_rows::StatementLog;
use crate::db::CorePool;
use crate::workflow_engine::durable::waits::{SignalArrival, WaitMember, WaitUntil};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableBodyResult, DurableContext, DurableSleepRequest, DurableTaskRequest,
    InlineStepBodyError, InlineStepConfig, StepRetry,
};
use crate::workflow_engine::graph_runtime::GraphTimerTarget;
use crate::workflow_engine::lifecycle::{run_workflow_run_command, WorkflowRunCommand};
use crate::workflow_engine::quarantine::{CodePlace, QuarantineDetail};
use crate::workflow_engine::signals::SignalMatchKey;

/// The task of the queued step. Its policy retries `RETRIED_CODE`.
pub(super) const STEP_TASK: &str = "t.a";
/// The task of the inline step.
const INLINE_TASK: &str = "t.b";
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
        recorded_call(ctx, call, InlineAttempt::Completes).await?;
    }
    match body.does {
        Does::WaitForSignal | Does::Sleep | Does::RunStep | Does::RunFlakyInlineStep => {
            recorded_call(ctx, body.does, InlineAttempt::Fails).await?;
            panic!("{:?} has its answer at once", body.does)
        }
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
    }
}

/// What the next attempt of an inline step does, when one runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InlineAttempt {
    Completes,
    Fails,
}

/// Makes one call that the journal records, or replays it.
async fn recorded_call(
    ctx: &mut DurableContext,
    call: Does,
    attempt: InlineAttempt,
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
        Does::RunFlakyInlineStep => {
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
        }
        Does::Yield | Does::Return | Does::ReturnError | Does::Raise => {
            panic!("the journal records no {call:?}")
        }
    }
    Ok(())
}

fn end_of_inline_attempt(attempt: InlineAttempt) -> Result<Vec<u8>, InlineStepBodyError> {
    match attempt {
        InlineAttempt::Completes => Ok(b"1".to_vec()),
        InlineAttempt::Fails => Err(InlineStepBodyError::Declared {
            error_code: DECLARED_ERROR.to_owned(),
            error_message: None,
            error_data: None,
            retryable: true,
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
