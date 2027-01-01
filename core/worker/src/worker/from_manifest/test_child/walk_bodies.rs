//! The body of the core test child for the walks over the statements of a worker
//! (`worker::from_manifest::site_walk`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use super::step_bodies::LOCK_STEP;
use super::{
    code_raised, input_value, register_test_durable, succeeded, ECHO_TASK, FLOW_OUTPUT, LEAF_FLOW,
    STEP_INPUT,
};
use perennial_core_durable::durable::DurableStepOutcome;
use perennial_core_durable::host::running_body::run_work::run_cancel_signal;
use perennial_core_durable::host::{
    DatabaseStepCall, DatabaseStepConfig, DurableBody, DurableBodyError, DurableBodyFuture,
    DurableBodyResult, DurableChildRequest, DurableContextHandle, DurableSleepRequest,
    DurableTaskRequest, GraphTimerTarget, InlineStepCall, InlineStepConfig, RecordedSend,
    RecordedStart, TaskRunLocation, TaskSendItem, WaitAllAnswer, WaitFirstAnswer, WaitMember,
    WaitUntil, WorkflowCode, WorkflowRunCommandAction, WorkflowStartItem,
};
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::registry::task::TaskRegistry;
use perennial_core_model::core::task::fn_trait::{AsyncTaskFn, TaskMetadata};
use perennial_core_model::core::task::{RawTaskResult, RegisteredTask};
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;

/// The durable function that makes one call of each kind and returns
/// [`FLOW_OUTPUT`]: recorded values, a published value, an inline step, a
/// database step, queued steps with both waits, a child run, a sleep, a stop of
/// a step, and calls on other runs. Its input names the retention classes of the
/// runs that it sends and starts (`{"task_class": n, "workflow_class": n}`).
pub(in crate::worker::from_manifest) const EVERY_CALL_FLOW: &str = "app.flows.every_call";

/// The published value of [`EVERY_CALL_FLOW`].
pub(in crate::worker::from_manifest) const EVERY_CALL_STATUS: &str = "status";

/// The bound of the waits and of the requested end: longer than each walk.
const ONE_HOUR: Duration = Duration::from_secs(3_600);
/// The sleep of [`EVERY_CALL_FLOW`]: long enough that its wake-up ends.
const SHORT_SLEEP: Duration = Duration::from_millis(300);
/// The task that runs until its attempt is asked to stop. The timeout of the
/// task bounds it.
pub(in crate::worker::from_manifest) const UNTIL_STOPPED_TASK: &str = "app.tasks.until_stopped";
/// A part of the text of each refusal that a walk makes
/// ([`perennial_core_db::db::statement_sites`]).
const REFUSED_BY_THE_WALK: &str = "the walk refuses this statement";

/// Registers the bodies of this module in the app of the core test child.
///
/// # Panics
///
/// When a name is registered twice: a defect of the test app.
pub(super) fn register(registry: &mut TaskRegistry, workflows: &mut WorkflowCode) {
    registry
        .register(
            UNTIL_STOPPED_TASK,
            RegisteredTask::Async {
                task: Arc::new(UntilStopped),
                metadata: TaskMetadata::default(),
            },
        )
        .expect("the task that runs until its stop registers");
    register_test_durable(workflows, EVERY_CALL_FLOW, every_call_flow());
}

struct UntilStopped;

impl AsyncTaskFn for UntilStopped {
    fn execute(&self, _args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            let stop = run_cancel_signal().expect("the body runs in a run");
            stop.cancelled().await;
            RawTaskResult::StopRequested
        })
    }
}

/// Checks the end of a step that runs in the wake-up. A step whose own statement
/// the database refuses ends failed, and the function goes on.
///
/// Errors: the quarantine of a step that ended otherwise.
fn succeeded_or_refused(what: &str, outcome: DurableStepOutcome) -> Result<(), DurableBodyError> {
    let refused = match &outcome {
        DurableStepOutcome::Failed {
            error_code,
            error_message,
            ..
        } => {
            error_code == BuiltInCode::InlineStepStoppedByDatabaseFailure.as_str()
                || error_message
                    .as_ref()
                    .is_some_and(|text| text.contains(REFUSED_BY_THE_WALK))
        }
        DurableStepOutcome::Succeeded(_)
        | DurableStepOutcome::Cancelled { .. }
        | DurableStepOutcome::KeptRunning { .. } => false,
    };
    match refused {
        true => Ok(()),
        false => succeeded(what, outcome).map(drop),
    }
}

fn every_call_flow() -> Arc<dyn DurableBody> {
    Arc::new(|ctx: DurableContextHandle| -> DurableBodyFuture {
        Box::pin(async move {
            recorded_values(&ctx).await?;
            steps_in_the_wake_up(&ctx).await?;
            steps_beside_the_wake_up(&ctx).await?;
            calls_on_other_runs(&ctx).await?;
            Ok(DurableBodyResult::Completed(FLOW_OUTPUT.to_vec()))
        })
    })
}

async fn recorded_values(ctx: &DurableContextHandle) -> Result<(), DurableBodyError> {
    let _now = ctx.now().await?;
    let _id = ctx.new_id().await?;
    let _applies = ctx.patch_applies("every_call".to_owned()).await?;
    let recorded = ctx.record(|| br#""recorded""#.to_vec()).await?;
    let _value = succeeded("the recorded value", recorded)?;
    ctx.publish(EVERY_CALL_STATUS.to_owned(), br#""begun""#.to_vec())
        .await
}

/// The inline step and the database step.
async fn steps_in_the_wake_up(ctx: &DurableContextHandle) -> Result<(), DurableBodyError> {
    let inline = InlineStepCall {
        task_name: ECHO_TASK.to_owned(),
        plain_input: STEP_INPUT.to_vec().into(),
        config: InlineStepConfig::default(),
        end_hooks: Vec::new(),
    };
    succeeded_or_refused("the inline step", ctx.run_inline_step(inline).await?)?;
    let in_database = DatabaseStepCall {
        task_name: LOCK_STEP.to_owned(),
        plain_input: br#"{"lock":1}"#.to_vec().into(),
        config: DatabaseStepConfig::default(),
        end_hooks: Vec::new(),
    };
    succeeded_or_refused(
        "the database step",
        ctx.run_database_step(in_database).await?,
    )
}

/// Queued steps with both waits, a child run, a sleep, and the stop of a step.
async fn steps_beside_the_wake_up(ctx: &DurableContextHandle) -> Result<(), DurableBodyError> {
    let until = || WaitUntil::Bound(GraphTimerTarget::after_duration(ONE_HOUR));
    let echo = || DurableTaskRequest::new(ECHO_TASK, STEP_INPUT.to_vec());
    let step = ctx.start_step(echo()).await?;
    let child = ctx
        .start_child(DurableChildRequest::new(LEAF_FLOW, b"{}".to_vec()))
        .await?;
    let both = vec![WaitMember::Step(step), WaitMember::Step(child)];
    let ended = ctx.wait_all(both, Vec::new(), until()).await?;
    if !matches!(ended, WaitAllAnswer::AllEnded { .. }) {
        return Err(code_raised(&format!("the wait for both ended {ended:?}")));
    }
    ctx.sleep(DurableSleepRequest::after(SHORT_SLEEP)).await?;
    let first = ctx.start_step(echo()).await?;
    let stopped = ctx
        .start_step(DurableTaskRequest::new(
            UNTIL_STOPPED_TASK,
            STEP_INPUT.to_vec(),
        ))
        .await?;
    let one = ctx
        .wait_first(vec![WaitMember::Step(first)], until())
        .await?;
    if !matches!(one, WaitFirstAnswer::StepEnded { .. }) {
        return Err(code_raised(&format!("the wait for one ended {one:?}")));
    }
    ctx.stop_steps(vec![stopped]).await
}

/// A send and a start, the cancel of the sent run, and an end request and a
/// command for the started one.
async fn calls_on_other_runs(ctx: &DurableContextHandle) -> Result<(), DurableBodyError> {
    let input = input_value(&ctx.facts().input);
    let class = |name: &str| {
        input
            .get(name)
            .and_then(Value::as_i64)
            .and_then(|class| i16::try_from(class).ok())
            .ok_or_else(|| code_raised(&format!("the input names no {name}")))
    };
    let (task_class, workflow_class) = (class("task_class")?, class("workflow_class")?);
    let sent = ctx
        .send(TaskSendItem::new(ECHO_TASK, task_class, b"{}".to_vec()))
        .await?;
    let RecordedSend::Sent { task_run_id, .. } = sent else {
        return Err(code_raised(&format!("the send answered {sent:?}")));
    };
    let sent_run = TaskRunLocation {
        task_run_id,
        retention_class_id: task_class,
    };
    let _cancelled = ctx
        .cancel_task_run(
            sent_run,
            CancelScope::OnlyIfNotRunning,
            "every call".to_owned(),
        )
        .await?;
    let item = WorkflowStartItem::new(LEAF_FLOW, Some(1), workflow_class, b"{}".to_vec());
    let started = ctx.start(item).await?;
    let RecordedStart::Started {
        workflow_run_id, ..
    } = started
    else {
        return Err(code_raised(&format!("the start answered {started:?}")));
    };
    let started_run = WorkflowRunLocation {
        workflow_run_id,
        retention_class_id: workflow_class,
    };
    let _requested = ctx
        .request_end(started_run, ONE_HOUR, "every call".to_owned())
        .await?;
    let resume = WorkflowRunCommandAction::Resume;
    let _answered = ctx
        .command_workflow_run(started_run, resume, "every call".to_owned())
        .await?;
    Ok(())
}
