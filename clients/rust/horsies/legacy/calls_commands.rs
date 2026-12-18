//! The calls of queues, run limits and the commands on one run: each builds its request (`wire::Args`), runs it through
//! the link and maps the answer and the refusal to the v9 types.

use std::time::Duration;

use horsies_core::operations::commands::types::CommandApplied as CoreCommandApplied;
use horsies_core::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, EndRequestRecorded as CoreEndRequestRecorded,
    FailWorkflowRun, ListLimitRuns, MoveWorkflowToVersion, PauseQueue, PauseWorkflowRun,
    QueueClaiming, ReadLimitState, ReadQueueState, RequestWorkflowEnd, ResumeQueue,
    ResumeWorkflowRun, SetMaxOpen, UnblockWorkflowRun,
    VersionMoveRecorded as CoreVersionMoveRecorded,
};
use horsies_core::operations::wire::families::commands::{
    CancelTaskRunArgs, EndingArgs, LimitRunsArgs, MoveToVersionArgs, NameArgs, NamedCommandArgs,
    RequestEndArgs, SetMaxOpenArgs, UnblockArgs, WorkflowRunArgs,
};
use serde_json::{json, Value};

use crate::app::*;
use crate::convert;
use crate::link::Link;
use crate::refusal_map::{
    any_refusal_of_struct, refusal_of, refusal_of_repairable, FromAnyRefusal,
};
use crate::repair;
use crate::results::*;
use crate::runs::*;
use crate::wire::{self, Args};

fn invalid<R: FromAnyRefusal>(invalid: InvalidCall) -> R {
    any_refusal_of_struct(crate::refusal_map::AnyRefusal::InvalidCall(invalid))
}

fn applied_of(answer: CoreCommandApplied) -> CommandApplied {
    convert::command_applied_of(answer)
}

/// The request record of `call` or the refusal of its first value outside its bound.
fn request_of<R, E: FromAnyRefusal>(read: Result<R, InvalidCall>) -> Result<R, E> {
    read.map_err(invalid)
}

// ---------------------------------------------------------------------------------------------------------------------
// queues
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn queue_state(
    link: &Link,
    name: &str,
) -> Result<QueueState, InfrastructureRefusal> {
    let name = wire::registered_name(CallName::QueueState, "name", name)
        .map_err(invalid::<InfrastructureRefusal>)?;
    match link.run::<ReadQueueState>(NameArgs { name }).await {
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
    link: &Link,
    call: CallName,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, OperatorCommandError<CommandApplied>>
where
    O: horsies_core::operations::wire::operation::WireOperation<
        Request = NamedCommandArgs,
        Answer = CoreCommandApplied,
    >,
{
    let name = wire::registered_name(call, "name", name)
        .map_err(invalid::<OperatorCommandError<CommandApplied>>)?;
    let reason = wire::operator_reason(call, reason)
        .map_err(invalid::<OperatorCommandError<CommandApplied>>)?;
    match link.run::<O>(NamedCommandArgs { name, reason }).await {
        Ok(answer) => Ok(applied_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(refusal, &repair::applied(call))),
    }
}

pub(crate) async fn queue_pause(
    link: &Link,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> {
    queue_command::<PauseQueue>(link, CallName::PauseQueue, name, reason).await
}

pub(crate) async fn queue_resume(
    link: &Link,
    name: &str,
    reason: &str,
) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> {
    queue_command::<ResumeQueue>(link, CallName::ResumeQueue, name, reason).await
}

// ---------------------------------------------------------------------------------------------------------------------
// run limits
// ---------------------------------------------------------------------------------------------------------------------

pub(crate) async fn limit_set_max_open(
    link: &Link,
    name: &str,
    max_open: u32,
    reason: &str,
) -> Result<MaxOpenChanged, OperatorCommandError<MaxOpenChanged>> {
    let call = CallName::SetMaxOpen;
    let read = Args::new()
        .plain("name", json!(name))
        .plain("max_open", json!(max_open))
        .plain("reason", json!(reason))
        .read::<SetMaxOpenArgs>(call);
    let request = request_of::<_, OperatorCommandError<MaxOpenChanged>>(read)?;
    match link.run::<SetMaxOpen>(request).await {
        Ok(changed) => Ok(MaxOpenChanged {
            max_open: changed.max_open.get(),
            holders_above: changed.holders_above,
        }),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &repair::max_open_changed(call),
        )),
    }
}

pub(crate) async fn limit_state(
    link: &Link,
    name: &str,
) -> Result<RunLimitState, InfrastructureRefusal> {
    let name = wire::registered_name(CallName::LimitState, "name", name)
        .map_err(invalid::<InfrastructureRefusal>)?;
    match link.run::<ReadLimitState>(NameArgs { name }).await {
        Ok(state) => Ok(RunLimitState {
            max_open: state.max_open.get(),
            initial_max_open: state.initial_max_open.get(),
            when_full: convert::when_full_of(state.when_full),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

pub(crate) async fn limit_list_runs(
    link: &Link,
    name: &str,
    key: LimitKey<'_>,
    role: Option<LimitRole>,
    page: PageRequest,
) -> Result<RunPage, InfrastructureRefusal> {
    let call = CallName::LimitRuns;
    let mut args = Args::new().plain("name", json!(name));
    args = match key {
        LimitKey::All => args.plain("key", json!({"kind": "every_key"})),
        LimitKey::Text(text) => {
            let value = Value::String(text.to_owned());
            args.limit_key_value(&value)
        }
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
        .plain("page_size", json!(page.size))
        .plain(
            "after",
            page.after
                .as_ref()
                .map_or(Value::Null, |cursor| json!(cursor.as_text())),
        );
    let request = request_of::<_, InfrastructureRefusal>(args.read::<LimitRunsArgs>(call))?;
    match link.run::<ListLimitRuns>(request).await {
        Ok(page) => Ok(RunPage {
            items: page
                .runs
                .iter()
                .map(|limited| convert::run_summary_of(&limited.summary))
                .collect(),
            next_page: page
                .next
                .map(|cursor| PageCursor::of_text(crate::link::text_of(cursor.to_text()))),
            position: FeedPosition::of_core(page.position),
            scan_limit_reached: false,
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// commands on one run
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::cancel` of a task run.
pub(crate) async fn cancel_task<In, T, E>(
    client: &Client,
    run: &TaskRunRef<In, T, E>,
    how: CancelScope,
    reason: &str,
) -> Result<CommandApplied, CommandError<CommandApplied, TaskCancelRefusal>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    cancel_task_on(&runner, run, how, reason).await
}

pub(crate) async fn cancel_task_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &TaskRunRef<In, T, E>,
    how: CancelScope,
    reason: &str,
) -> Result<CommandApplied, Err> {
    let call = CallName::CancelRun;
    let scope = match how {
        CancelScope::StopIfRunning => "STOP_IF_RUNNING",
        CancelScope::OnlyIfNotRunning => "ONLY_IF_NOT_RUNNING",
    };
    let read = Args::new()
        .typed("run", &run.id().to_core())
        .plain("expected", wire::expected_member(run.task_name()))
        .plain("scope", json!(scope))
        .plain("reason", json!(reason))
        .read::<CancelTaskRunArgs>(call);
    let request = request_of::<_, Err>(read)?;
    match runner.run::<CancelTaskRun>(request).await {
        Ok(answer) => Ok(applied_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(refusal, &repair::applied(call))),
    }
}

fn workflow_args<In, T, E>(run: &WorkflowRunRef<In, T, E>, reason: &str) -> Args {
    Args::new()
        .typed("run", &run.id().to_core())
        .plain("expected", wire::expected_member(run.workflow_name()))
        .plain("reason", json!(reason))
}

fn running_steps_text(steps: RunningSteps) -> &'static str {
    match steps {
        RunningSteps::StopRunningSteps => "STOP_RUNNING_STEPS",
        RunningSteps::LetRunningStepsFinish => "LET_RUNNING_STEPS_FINISH",
    }
}

/// `Client::cancel` of a workflow run.
pub(crate) async fn cancel_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    how: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    cancel_workflow_on(&runner, run, how, reason).await
}

pub(crate) async fn cancel_workflow_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    how: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, Err> {
    let args = workflow_args(run, reason).plain("running_steps", json!(running_steps_text(how)));
    let request = request_of::<_, Err>(args.read::<EndingArgs>(CallName::CancelRun))?;
    match runner.run::<CancelWorkflowRun>(request).await {
        Ok(answer) => Ok(applied_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &repair::applied(CallName::CancelRun),
        )),
    }
}

/// `Client::fail`.
pub(crate) async fn fail_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    running_steps: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    fail_workflow_on(&runner, run, running_steps, reason).await
}

pub(crate) async fn fail_workflow_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    running_steps: RunningSteps,
    reason: &str,
) -> Result<CommandApplied, Err> {
    let args =
        workflow_args(run, reason).plain("running_steps", json!(running_steps_text(running_steps)));
    let request = request_of::<_, Err>(args.read::<EndingArgs>(CallName::FailWorkflowRun))?;
    match runner.run::<FailWorkflowRun>(request).await {
        Ok(answer) => Ok(applied_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &repair::applied(CallName::FailWorkflowRun),
        )),
    }
}

/// `Client::pause`.
pub(crate) async fn pause_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    pause_workflow_on(&runner, run, reason).await
}

pub(crate) async fn pause_workflow_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<CommandApplied, Err> {
    let request = request_of::<_, Err>(
        workflow_args(run, reason).read::<WorkflowRunArgs>(CallName::PauseWorkflowRun),
    )?;
    match runner.run::<PauseWorkflowRun>(request).await {
        Ok(answer) => Ok(applied_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &repair::applied(CallName::PauseWorkflowRun),
        )),
    }
}

/// `Client::resume`.
pub(crate) async fn resume_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    resume_workflow_on(&runner, run, reason).await
}

pub(crate) async fn resume_workflow_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    reason: &str,
) -> Result<CommandApplied, Err> {
    let request = request_of::<_, Err>(
        workflow_args(run, reason).read::<WorkflowRunArgs>(CallName::ResumeWorkflowRun),
    )?;
    match runner.run::<ResumeWorkflowRun>(request).await {
        Ok(answer) => Ok(applied_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &repair::applied(CallName::ResumeWorkflowRun),
        )),
    }
}

/// `Client::unblock`.
pub(crate) async fn unblock_workflow<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    quarantine: &QuarantineId,
    reason: &str,
) -> Result<CommandApplied, CommandError<CommandApplied, UnblockRefusal>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    unblock_workflow_on(&runner, run, quarantine, reason).await
}

pub(crate) async fn unblock_workflow_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    quarantine: &QuarantineId,
    reason: &str,
) -> Result<CommandApplied, Err> {
    let args = workflow_args(run, reason).typed("quarantine", &quarantine.to_core());
    let request = request_of::<_, Err>(args.read::<UnblockArgs>(CallName::UnblockWorkflowRun))?;
    match runner.run::<UnblockWorkflowRun>(request).await {
        Ok(answer) => Ok(applied_of(answer)),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &repair::applied(CallName::UnblockWorkflowRun),
        )),
    }
}

/// `Client::request_end`. The window is sent in microseconds, as the wire holds it.
pub(crate) async fn request_end<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    window: Duration,
    reason: &str,
) -> Result<EndRequestRecorded, CommandError<EndRequestRecorded, RequestEndRefusal>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    request_end_on(&runner, run, window, reason).await
}

pub(crate) async fn request_end_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    window: Duration,
    reason: &str,
) -> Result<EndRequestRecorded, Err> {
    let call = CallName::RequestWorkflowEnd;
    let window = wire::duration_micros(call, "window", window).map_err(invalid::<Err>)?;
    let args = workflow_args(run, reason).plain("window", window);
    let request = request_of::<_, Err>(args.read::<RequestEndArgs>(call))?;
    match runner.run::<RequestWorkflowEnd>(request).await {
        Ok(CoreEndRequestRecorded {
            window_ends_at,
            earlier_request_kept,
            ..
        }) => Ok(EndRequestRecorded {
            window_ends_at,
            earlier_request_kept,
        }),
        Err(refusal) => Err(refusal_of_repairable(refusal, &repair::end_request(call))),
    }
}

/// `Client::move_to_version`.
pub(crate) async fn move_to_version<In, T, E>(
    client: &Client,
    run: &WorkflowRunRef<In, T, E>,
    version: u16,
    reason: &str,
) -> Result<VersionMoveRecorded, CommandError<VersionMoveRecorded, VersionMoveRefusal>> {
    let runner = crate::link::CallRunner::client(client.shared.link.clone());
    move_to_version_on(&runner, run, version, reason).await
}

pub(crate) async fn move_to_version_on<In, T, E, Err: FromAnyRefusal>(
    runner: &crate::link::CallRunner,
    run: &WorkflowRunRef<In, T, E>,
    version: u16,
    reason: &str,
) -> Result<VersionMoveRecorded, Err> {
    let args = workflow_args(run, reason).plain("version", json!(version));
    let request =
        request_of::<_, Err>(args.read::<MoveToVersionArgs>(CallName::MoveWorkflowToVersion))?;
    match runner.run::<MoveWorkflowToVersion>(request).await {
        Ok(CoreVersionMoveRecorded { version, .. }) => Ok(VersionMoveRecorded {
            version: version.get(),
        }),
        Err(refusal) => Err(refusal_of_repairable(
            refusal,
            &repair::version_move(CallName::MoveWorkflowToVersion),
        )),
    }
}
