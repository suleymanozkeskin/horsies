//! The commands on one run, on a queue and on a run limit. Each builds its request, runs it through the
//! [`Link`](crate::link::Link) and maps the answer to the v10 facts: `Ok(applied)`, `NotApplied(reason)` (nothing was
//! written), or `MaybeApplied` (the reply was lost; the same call again is safe: a command is repeatable). A command
//! on a run takes `(shared, id, name, ..)` like the reads: the id of the run and the name of its definition.

use std::time::Duration;

use horsies_core::operations::commands::types::CommandApplied as CoreCommandApplied;
use horsies_core::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, EndRequestRecorded as CoreEndRequestRecorded, FailWorkflowRun, ListLimitRuns,
    MoveWorkflowToVersion, PauseQueue, PauseWorkflowRun, QueueClaiming, ReadLimitState, ReadQueueState,
    RequestWorkflowEnd, ResumeQueue, ResumeWorkflowRun, SetMaxOpen, UnblockWorkflowRun,
    VersionMoveRecorded as CoreVersionMoveRecorded,
};
use horsies_core::operations::wire::families::commands::{
    CancelTaskRunArgs, EndingArgs, LimitRunsArgs, MoveToVersionArgs, NameArgs, NamedCommandArgs, RequestEndArgs,
    SetMaxOpenArgs, UnblockArgs, WorkflowRunArgs,
};
use serde_json::{json, Value};

use crate::calls::reason_of_invalid;
use crate::client::{ClientShared, LimitKey, PageRequest};
use crate::code_sets::*;
use crate::definitions::WhenFull;
use crate::outcomes::*;
use crate::reasons::*;
use crate::refusal_map::{any_refusal, from_any, refusal_of, AnyRefusal, FromAnyRefusal};
use crate::runs::*;
use crate::state_map::command_applied_of;
use crate::wire::{self, Args};

/// The refusal of a command as its two facts. A lost reply is `MaybeApplied`: the same call again repairs it. Any
/// other refusal is a reason of the command's own set.
pub(crate) fn command_error<N: FromAnyRefusal>(refusal: horsies_core::refusal::Refusal) -> CommandError<N> {
    match any_refusal(refusal) {
        AnyRefusal::LostReplySameCall(reply) => CommandError::MaybeApplied(MaybeApplied { reason: reply }),
        AnyRefusal::LostReplyRepeatable { .. } => crate::link::defect(
            "command".to_owned(),
            "the core gave a lost reply that only repeat repairs for a command".to_owned(),
        ),
        other => CommandError::NotApplied(from_any(other)),
    }
}

/// A request that failed its checks: nothing was written.
fn not_applied<N: FromAnyRefusal>(invalid: InvalidCall) -> CommandError<N> {
    CommandError::NotApplied(reason_of_invalid(invalid))
}

fn request_of<R, N: FromAnyRefusal>(read: Result<R, InvalidCall>) -> Result<R, CommandError<N>> {
    read.map_err(not_applied)
}

// ---------------------------------------------------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------------------------------------------------

/// `Queues::state`.
pub(crate) async fn queue_state(shared: &ClientShared, name: &str) -> Result<QueueState, QueueReadReason> {
    let name = wire::registered_name(CallName::QueueState, "name", name)
        .map_err(reason_of_invalid::<QueueReadReason>)?;
    match shared.link.run::<ReadQueueState>(NameArgs { name }).await {
        Ok(state) => Ok(QueueState {
            state: match state.claiming {
                QueueClaiming::Claiming => QueueStateCode::Claiming,
                QueueClaiming::Paused { .. } => QueueStateCode::Paused,
            },
            waiting: state.waiting,
            claimed: state.claimed,
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

async fn queue_command<O>(
    shared: &ClientShared,
    call: CallName,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, CommandError<QueueCommandReason>>
where
    O: horsies_core::operations::wire::operation::WireOperation<
        Request = NamedCommandArgs,
        Answer = CoreCommandApplied,
    >,
{
    let name = wire::registered_name(call, "name", name).map_err(not_applied::<QueueCommandReason>)?;
    let reason = wire::operator_reason(call, reason).map_err(not_applied::<QueueCommandReason>)?;
    match shared.link.run::<O>(NamedCommandArgs { name, reason }).await {
        Ok(answer) => Ok(command_applied_of(answer)),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Queues::pause`.
pub(crate) async fn queue_pause(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, CommandError<QueueCommandReason>> {
    queue_command::<PauseQueue>(shared, CallName::PauseQueue, name, reason).await
}

/// `Queues::resume`.
pub(crate) async fn queue_resume(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, CommandError<QueueCommandReason>> {
    queue_command::<ResumeQueue>(shared, CallName::ResumeQueue, name, reason).await
}

// ---------------------------------------------------------------------------------------------------------------------
// Run limits
// ---------------------------------------------------------------------------------------------------------------------

/// `Limits::set_max_open`.
pub(crate) async fn limit_set_max_open(
    shared: &ClientShared,
    name: &str,
    max_open: u32,
    reason: &str,
) -> Result<MaxOpenChanged, CommandError<LimitCommandReason>> {
    let call = CallName::SetMaxOpen;
    let read = Args::new()
        .plain("name", json!(name))
        .plain("max_open", json!(max_open))
        .plain("reason", json!(reason))
        .read::<SetMaxOpenArgs>(call);
    let request = request_of::<_, LimitCommandReason>(read)?;
    match shared.link.run::<SetMaxOpen>(request).await {
        Ok(changed) => Ok(MaxOpenChanged { max_open: changed.max_open.get(), holders_above: changed.holders_above }),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Limits::state`.
pub(crate) async fn limit_state(shared: &ClientShared, name: &str) -> Result<RunLimitState, LimitReadReason> {
    let name = wire::registered_name(CallName::LimitState, "name", name)
        .map_err(reason_of_invalid::<LimitReadReason>)?;
    match shared.link.run::<ReadLimitState>(NameArgs { name }).await {
        Ok(state) => Ok(RunLimitState {
            max_open: state.max_open.get(),
            initial_max_open: state.initial_max_open.get(),
            when_full: match state.when_full {
                horsies_core::definitions::RunLimitWhenFull::Wait => WhenFull::Wait,
                horsies_core::definitions::RunLimitWhenFull::Refuse => WhenFull::Refuse,
            },
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

/// `Limits::list_runs`.
pub(crate) async fn limit_list_runs(
    shared: &ClientShared,
    name: &str,
    key: LimitKey<'_>,
    role: Option<LimitRole>,
    page: PageRequest,
) -> Result<RunPage, LimitRunsReadReason> {
    let call = CallName::LimitRuns;
    let mut args = Args::new().plain("name", json!(name));
    args = match key {
        LimitKey::All => args.plain("key", json!({"kind": "every_key"})),
        LimitKey::Text(text) => args.limit_key_value(&Value::String(text.to_owned())),
        LimitKey::Int(number) => args.limit_key_value(&json!(number)),
        LimitKey::CreatingRun(run) => args.limit_key_run(&wire::core_run_id(&run)),
        LimitKey::CreatedByNoRun => args.plain("key", json!({"kind": "created_by_no_run"})),
    };
    args = args
        .plain(
            "role",
            match role {
                None => Value::Null,
                Some(LimitRole::HoldsPlace) => json!("HOLDS_PLACE"),
                Some(LimitRole::WaitsForPlace) => json!("WAITS_FOR_PLACE"),
            },
        )
        .plain("page_size", json!(page.size()))
        .plain("after", page.after_cursor().map_or(Value::Null, |cursor| json!(cursor.as_text())));
    let request = args.read::<LimitRunsArgs>(call).map_err(reason_of_invalid::<LimitRunsReadReason>)?;
    match shared.link.run::<ListLimitRuns>(request).await {
        Ok(page) => {
            let mut items = Vec::with_capacity(page.runs.len());
            for limited in &page.runs {
                items.push(crate::surfaces::run_summary_of(shared, &limited.summary).await);
            }
            Ok(RunPage {
                items,
                next_page: page.next.map(|cursor| PageCursor::of_text(crate::link::text_of(cursor.to_text()))),
                position: FeedPosition::of_core(page.position),
                scan_limit_reached: false,
            })
        }
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Commands on one run
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::cancel` of a task run.
pub(crate) async fn cancel_task(
    shared: &ClientShared,
    id: &TaskRunId,
    name: &str,
    how: CancelScope,
    reason: &str,
) -> Result<CommandApplied, CommandError<TaskCancelReason>> {
    let call = CallName::CancelRun;
    let scope = match how {
        CancelScope::StopIfRunning => "STOP_IF_RUNNING",
        CancelScope::OnlyIfNotRunning => "ONLY_IF_NOT_RUNNING",
    };
    let read = Args::new()
        .typed("run", &id.to_core())
        .plain("expected", wire::expected_member(name))
        .plain("scope", json!(scope))
        .plain("reason", json!(reason))
        .read::<CancelTaskRunArgs>(call);
    let request = request_of::<_, TaskCancelReason>(read)?;
    match shared.link.run::<CancelTaskRun>(request).await {
        Ok(answer) => Ok(command_applied_of(answer)),
        Err(refusal) => Err(command_error(refusal)),
    }
}

fn workflow_args(id: &WorkflowRunId, name: &str, reason: &str) -> Args {
    Args::new()
        .typed("run", &id.to_core())
        .plain("expected", wire::expected_member(name))
        .plain("reason", json!(reason))
}

fn running_steps_text(steps: RunningSteps) -> &'static str {
    match steps {
        RunningSteps::StopRunningSteps => "STOP_RUNNING_STEPS",
        RunningSteps::LetRunningStepsFinish => "LET_RUNNING_STEPS_FINISH",
    }
}

/// `Client::cancel` of a workflow run.
pub(crate) async fn cancel_workflow(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    how: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, CommandError<WorkflowCommandReason>> {
    let args = workflow_args(id, name, reason).plain("running_steps", json!(running_steps_text(how)));
    let request = request_of::<_, WorkflowCommandReason>(args.read::<EndingArgs>(CallName::CancelRun))?;
    match shared.link.run::<CancelWorkflowRun>(request).await {
        Ok(answer) => Ok(command_applied_of(answer)),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Client::fail`.
pub(crate) async fn fail_workflow(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    running_steps: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, CommandError<WorkflowCommandReason>> {
    let args = workflow_args(id, name, reason).plain("running_steps", json!(running_steps_text(running_steps)));
    let request = request_of::<_, WorkflowCommandReason>(args.read::<EndingArgs>(CallName::FailWorkflowRun))?;
    match shared.link.run::<FailWorkflowRun>(request).await {
        Ok(answer) => Ok(command_applied_of(answer)),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Client::pause`.
pub(crate) async fn pause_workflow(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, CommandError<WorkflowCommandReason>> {
    let read = workflow_args(id, name, reason).read::<WorkflowRunArgs>(CallName::PauseWorkflowRun);
    let request = request_of::<_, WorkflowCommandReason>(read)?;
    match shared.link.run::<PauseWorkflowRun>(request).await {
        Ok(answer) => Ok(command_applied_of(answer)),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Client::resume`.
pub(crate) async fn resume_workflow(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, CommandError<WorkflowCommandReason>> {
    let read = workflow_args(id, name, reason).read::<WorkflowRunArgs>(CallName::ResumeWorkflowRun);
    let request = request_of::<_, WorkflowCommandReason>(read)?;
    match shared.link.run::<ResumeWorkflowRun>(request).await {
        Ok(answer) => Ok(command_applied_of(answer)),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Client::unblock`.
pub(crate) async fn unblock_workflow(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    quarantine: &QuarantineId,
    reason: &str,
) -> Result<CommandApplied, CommandError<UnblockReason>> {
    let args = workflow_args(id, name, reason).typed("quarantine", &quarantine.to_core());
    let request = request_of::<_, UnblockReason>(args.read::<UnblockArgs>(CallName::UnblockWorkflowRun))?;
    match shared.link.run::<UnblockWorkflowRun>(request).await {
        Ok(answer) => Ok(command_applied_of(answer)),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Client::request_end`. The window is sent in microseconds, as the wire holds it.
pub(crate) async fn request_end(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    window: Duration,
    reason: &str,
) -> Result<EndRequestAnswer, CommandError<RequestEndReason>> {
    let call = CallName::RequestWorkflowEnd;
    let window = wire::duration_micros(call, "window", window).map_err(not_applied::<RequestEndReason>)?;
    let args = workflow_args(id, name, reason).plain("window", window);
    let request = request_of::<_, RequestEndReason>(args.read::<RequestEndArgs>(call))?;
    match shared.link.run::<RequestWorkflowEnd>(request).await {
        Ok(CoreEndRequestRecorded { window_ends_at, earlier_request_kept, .. }) => Ok(match earlier_request_kept {
            true => EndRequestAnswer::EarlierEndRequestKept { window_ends_at },
            false => EndRequestAnswer::EndRequestRecorded { window_ends_at },
        }),
        Err(refusal) => Err(command_error(refusal)),
    }
}

/// `Client::move_to_version`.
pub(crate) async fn move_to_version(
    shared: &ClientShared,
    id: &WorkflowRunId,
    name: &str,
    version: u16,
    reason: &str,
) -> Result<VersionMoveRecorded, CommandError<VersionMoveReason>> {
    let args = workflow_args(id, name, reason).plain("version", json!(version));
    let request = request_of::<_, VersionMoveReason>(args.read::<MoveToVersionArgs>(CallName::MoveWorkflowToVersion))?;
    match shared.link.run::<MoveWorkflowToVersion>(request).await {
        Ok(CoreVersionMoveRecorded { version, .. }) => Ok(VersionMoveRecorded { version: version.get() }),
        Err(refusal) => Err(command_error(refusal)),
    }
}
