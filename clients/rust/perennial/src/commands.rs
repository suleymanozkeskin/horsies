//! The commands on one run, on a queue and on a run limit. Each builds its request, runs it through the
//! [`Link`](crate::link::Link) and maps the answer to the v10 facts: `Applied`, `NotApplied(reason)` (nothing was
//! written), or `MaybeApplied` (the reply was lost; the same call again is safe: a command is repeatable). A command
//! on a run takes `(shared, id, name, ..)` like the reads: the id of the run and the name of its definition.

use std::time::Duration;

use perennial_core::operations::commands::types::CommandApplied as CoreCommandApplied;
use perennial_core::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, EndRequestRecorded as CoreEndRequestRecorded,
    FailWorkflowRun, ListLimitRuns, MoveWorkflowToVersion, PauseQueue, PauseWorkflowRun,
    QueueClaiming, ReadLimitState, ReadQueueState, ReadTaskPlacement, RequestWorkflowEnd,
    ResumeQueue, ResumeWorkflowRun, RunTaskAlone, RunsAloneCause as CoreRunsAloneCause, SetMaxOpen,
    ShareTaskAgain, TaskSharing, UnblockWorkflowRun,
    VersionMoveRecorded as CoreVersionMoveRecorded,
};
use perennial_core::operations::wire::families::commands::{
    CancelTaskRunArgs, EndingArgs, LimitRunsArgs, MoveToVersionArgs, NameArgs, NamedCommandArgs,
    RequestEndArgs, SetMaxOpenArgs, UnblockArgs, WorkflowRunArgs,
};
use serde_json::{Value, json};

use crate::calls::reason_of_invalid;
use crate::client::{LimitKey, PageRequest};
use crate::client_shared::ClientShared;
use crate::code_sets::*;
use crate::definitions::WhenFull;
use crate::link::CallRunner;
use crate::outcomes::*;
use crate::reasons::*;
use crate::refusal_map::{
    AnyRefusal, FromAnyRefusal, RefusalForm, any_refusal, from_any, refusal_of,
};
use crate::run_ops::NamedWorkflow;
use crate::runs::*;
use crate::state_map::command_applied_of;
use crate::wire::{self, Args};

/// The two facts of a refused command: nothing was written (`NotApplied`), or the reply was lost (`MaybeApplied`; the
/// same call again repairs it). Each command outcome enum is made from it.
pub(crate) enum CommandRefused<N> {
    NotApplied(N),
    MaybeApplied(MaybeApplied),
}

impl<N> From<CommandRefused<N>> for CommandOutcome<N> {
    fn from(refused: CommandRefused<N>) -> Self {
        match refused {
            CommandRefused::NotApplied(reason) => CommandOutcome::NotApplied(reason),
            CommandRefused::MaybeApplied(maybe) => CommandOutcome::MaybeApplied(maybe),
        }
    }
}

impl<N> From<CommandRefused<N>> for RequestEndOutcome<N> {
    fn from(refused: CommandRefused<N>) -> Self {
        match refused {
            CommandRefused::NotApplied(reason) => RequestEndOutcome::NotApplied(reason),
            CommandRefused::MaybeApplied(maybe) => RequestEndOutcome::MaybeApplied(maybe),
        }
    }
}

impl<N> From<CommandRefused<N>> for VersionMoveOutcome<N> {
    fn from(refused: CommandRefused<N>) -> Self {
        match refused {
            CommandRefused::NotApplied(reason) => VersionMoveOutcome::NotApplied(reason),
            CommandRefused::MaybeApplied(maybe) => VersionMoveOutcome::MaybeApplied(maybe),
        }
    }
}

impl From<CommandRefused<LimitSetMaxOpenReason>> for LimitSetMaxOpenOutcome {
    fn from(refused: CommandRefused<LimitSetMaxOpenReason>) -> Self {
        match refused {
            CommandRefused::NotApplied(reason) => LimitSetMaxOpenOutcome::NotApplied(reason),
            CommandRefused::MaybeApplied(maybe) => LimitSetMaxOpenOutcome::MaybeApplied(maybe),
        }
    }
}

impl<N> From<CommandApplied> for CommandOutcome<N> {
    fn from(applied: CommandApplied) -> Self {
        match applied {
            CommandApplied::Applied { applied_at } => CommandOutcome::Applied { applied_at },
            CommandApplied::AlreadyInTargetState => CommandOutcome::AlreadyInTargetState,
        }
    }
}

/// The refusal of a command as its two facts. A lost reply is `MaybeApplied`: the same call again repairs it. Any
/// other refusal is a reason of the command's own set.
pub(crate) fn command_error<N: FromAnyRefusal>(
    refusal: perennial_core::refusal::Refusal,
) -> CommandRefused<N> {
    command_error_of(any_refusal(refusal))
}

pub(crate) fn command_error_of<N: FromAnyRefusal>(any: AnyRefusal) -> CommandRefused<N> {
    match any.form() {
        RefusalForm::LostReplyReadsTheState(reply) => {
            CommandRefused::MaybeApplied(MaybeApplied { reason: reply })
        }
        RefusalForm::LostReplyRepeatable { reply, .. } => another_repair("command", reply.retry()),
        RefusalForm::LostReplySameCall(reply) => another_repair("command", reply.retry()),
        other @ (RefusalForm::KeyConflict { .. }
        | RefusalForm::ScheduleNameTaken
        | RefusalForm::CoreOnly(_)
        | RefusalForm::Reason(_)) => CommandRefused::NotApplied(from_any(other.into())),
    }
}

/// The defect of a lost command, schedule create or schedule fire whose repair is not the same call that reads the
/// state.
pub(crate) fn another_repair(subject: &str, retry: RetryCondition) -> ! {
    crate::link::defect(
        subject.to_owned(),
        format!("expected a lost reply with retry SAME_CALL_READS_THE_STATE, got {retry:?}"),
    )
}

/// A request that failed its checks: nothing was written.
pub(crate) fn not_applied<N: FromAnyRefusal>(invalid: InvalidCall) -> CommandRefused<N> {
    CommandRefused::NotApplied(reason_of_invalid(invalid))
}

fn request_of<R, N: FromAnyRefusal>(read: Result<R, InvalidCall>) -> Result<R, CommandRefused<N>> {
    read.map_err(not_applied)
}

// ---------------------------------------------------------------------------------------------------------------------
// Queues
// ---------------------------------------------------------------------------------------------------------------------

/// `Queues::state`.
pub(crate) async fn queue_state(
    shared: &ClientShared,
    name: &str,
) -> Result<QueueState, QueueReadReason> {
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

/// Sends the command `O`, which names one object and gives a reason. `N` is the reason set of its refusals.
async fn named_command<O, N: FromAnyRefusal>(
    shared: &ClientShared,
    call: CallName,
    name: &str,
    reason: &str,
) -> CommandOutcome<N>
where
    O: perennial_core::operations::wire::operation::WireOperation<
            Request = NamedCommandArgs,
            Answer = CoreCommandApplied,
        >,
{
    let name = match wire::registered_name(call, "name", name) {
        Ok(value) => value,
        Err(invalid) => return not_applied::<N>(invalid).into(),
    };
    let reason = match wire::operator_reason(call, reason) {
        Ok(value) => value,
        Err(invalid) => return not_applied::<N>(invalid).into(),
    };
    match shared
        .link
        .run::<O>(NamedCommandArgs { name, reason })
        .await
    {
        Ok(answer) => command_applied_of(answer).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Queues::pause`.
pub(crate) async fn queue_pause(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> CommandOutcome<QueueCommandReason> {
    named_command::<PauseQueue, _>(shared, CallName::PauseQueue, name, reason).await
}

/// `Queues::resume`.
pub(crate) async fn queue_resume(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> CommandOutcome<QueueCommandReason> {
    named_command::<ResumeQueue, _>(shared, CallName::ResumeQueue, name, reason).await
}

// ---------------------------------------------------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------------------------------------------------

/// `Tasks::state`.
pub(crate) async fn task_state(
    shared: &ClientShared,
    name: &str,
) -> Result<TaskState, TaskStateReadReason> {
    let name = wire::registered_name(CallName::TaskState, "name", name)
        .map_err(reason_of_invalid::<TaskStateReadReason>)?;
    match shared
        .link
        .run::<ReadTaskPlacement>(NameArgs { name })
        .await
    {
        Ok(state) => Ok(match state.sharing {
            TaskSharing::SharesProcess => TaskState::SharesProcess,
            TaskSharing::OnTest { runs_left, since } => TaskState::OnTest { runs_left, since },
            TaskSharing::RunsAlone {
                cause,
                since,
                runs_without_crash,
            } => TaskState::RunsAlone {
                cause: runs_alone_cause_of(cause),
                since,
                runs_without_crash,
            },
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

fn runs_alone_cause_of(cause: CoreRunsAloneCause) -> RunsAloneCause {
    let run_of = TaskRunId::of_core;
    match cause {
        CoreRunsAloneCause::CrashedAlone { task_run } => RunsAloneCause::CrashedAlone {
            run_id: run_of(task_run),
        },
        CoreRunsAloneCause::BlockedEventLoop { task_run } => RunsAloneCause::BlockedEventLoop {
            run_id: run_of(task_run),
        },
        CoreRunsAloneCause::Stuck { task_run } => RunsAloneCause::Stuck {
            run_id: run_of(task_run),
        },
        CoreRunsAloneCause::PassedMemoryLimitAlone { task_run } => {
            RunsAloneCause::PassedMemoryLimitAlone {
                run_id: run_of(task_run),
            }
        }
        CoreRunsAloneCause::SetByOperator { reason } => RunsAloneCause::SetByOperator { reason },
    }
}

/// `Tasks::run_alone`.
pub(crate) async fn task_run_alone(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> CommandOutcome<TaskCommandReason> {
    named_command::<RunTaskAlone, _>(shared, CallName::RunTaskAlone, name, reason).await
}

/// `Tasks::share_again`.
pub(crate) async fn task_share_again(
    shared: &ClientShared,
    name: &str,
    reason: &str,
) -> CommandOutcome<TaskCommandReason> {
    named_command::<ShareTaskAgain, _>(shared, CallName::ShareTaskAgain, name, reason).await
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
) -> LimitSetMaxOpenOutcome {
    let call = CallName::SetMaxOpen;
    let read = Args::new()
        .plain("name", json!(name))
        .plain("max_open", json!(max_open))
        .plain("reason", json!(reason))
        .read::<SetMaxOpenArgs>(call);
    let request = match request_of::<_, LimitSetMaxOpenReason>(read) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match shared.link.run::<SetMaxOpen>(request).await {
        Ok(changed) => LimitSetMaxOpenOutcome::MaxOpenChanged(MaxOpenChanged {
            max_open: changed.max_open.get(),
            holders_above: changed.holders_above,
        }),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Limits::state`.
pub(crate) async fn limit_state(
    shared: &ClientShared,
    name: &str,
) -> Result<RunLimitState, LimitReadReason> {
    let name = wire::registered_name(CallName::LimitState, "name", name)
        .map_err(reason_of_invalid::<LimitReadReason>)?;
    match shared.link.run::<ReadLimitState>(NameArgs { name }).await {
        Ok(state) => Ok(RunLimitState {
            max_open: state.max_open.get(),
            initial_max_open: state.initial_max_open.get(),
            when_full: match state.when_full {
                perennial_core::definitions::RunLimitWhenFull::Wait => WhenFull::Wait,
                perennial_core::definitions::RunLimitWhenFull::Refuse => WhenFull::Refuse,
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
        .plain(
            "after",
            page.after_cursor()
                .map_or(Value::Null, |cursor| json!(cursor.as_text())),
        );
    let request = args
        .read::<LimitRunsArgs>(call)
        .map_err(reason_of_invalid::<LimitRunsReadReason>)?;
    match shared.link.run::<ListLimitRuns>(request).await {
        Ok(page) => Ok(RunPage {
            items: page
                .runs
                .iter()
                .map(|limited| crate::surfaces::run_summary_of(&limited.summary))
                .collect(),
            next_page: page
                .next
                .map(|cursor| PageCursor::of_text(crate::link::text_of(cursor.to_text()))),
            position: FeedPosition::of_core(page.position),
        }),
        Err(refusal) => Err(refusal_of(refusal)),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Commands on one run
// ---------------------------------------------------------------------------------------------------------------------

/// `Client::cancel` of a task run.
pub(crate) async fn cancel_task<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &TaskRunId,
    name: &str,
    how: CancelScope,
    reason: &str,
) -> CommandOutcome<N> {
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
    let request = match request_of::<_, N>(read) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match runner.run::<CancelTaskRun>(request).await {
        Ok(answer) => command_applied_of(answer).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

fn workflow_args(id: &WorkflowRunId, named: NamedWorkflow<'_>, reason: &str) -> Args {
    Args::new()
        .typed("run", &id.to_core())
        .plain("expected", wire::expected_member(named.name))
        .typed("form", &named.form)
        .plain("reason", json!(reason))
}

fn running_steps_text(steps: RunningSteps) -> &'static str {
    match steps {
        RunningSteps::StopRunningSteps => "STOP_RUNNING_STEPS",
        RunningSteps::LetRunningStepsFinish => "LET_RUNNING_STEPS_FINISH",
    }
}

/// `Client::cancel` of a workflow run.
pub(crate) async fn cancel_workflow<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    how: RunningSteps,
    reason: &str,
) -> CommandOutcome<N> {
    let args =
        workflow_args(id, named, reason).plain("running_steps", json!(running_steps_text(how)));
    let request = match request_of::<_, N>(args.read::<EndingArgs>(CallName::CancelRun)) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match runner.run::<CancelWorkflowRun>(request).await {
        Ok(answer) => command_applied_of(answer).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Client::fail`.
pub(crate) async fn fail_workflow<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    running_steps: RunningSteps,
    reason: &str,
) -> CommandOutcome<N> {
    let args = workflow_args(id, named, reason)
        .plain("running_steps", json!(running_steps_text(running_steps)));
    let request = match request_of::<_, N>(args.read::<EndingArgs>(CallName::FailWorkflowRun)) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match runner.run::<FailWorkflowRun>(request).await {
        Ok(answer) => command_applied_of(answer).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Client::pause`.
pub(crate) async fn pause_workflow<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    reason: &str,
) -> CommandOutcome<N> {
    let read = workflow_args(id, named, reason).read::<WorkflowRunArgs>(CallName::PauseWorkflowRun);
    let request = match request_of::<_, N>(read) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match runner.run::<PauseWorkflowRun>(request).await {
        Ok(answer) => command_applied_of(answer).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Client::resume`.
pub(crate) async fn resume_workflow<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    reason: &str,
) -> CommandOutcome<N> {
    let read =
        workflow_args(id, named, reason).read::<WorkflowRunArgs>(CallName::ResumeWorkflowRun);
    let request = match request_of::<_, N>(read) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match runner.run::<ResumeWorkflowRun>(request).await {
        Ok(answer) => command_applied_of(answer).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Client::unblock`.
pub(crate) async fn unblock_workflow<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    quarantine: &QuarantineId,
    reason: &str,
) -> CommandOutcome<N> {
    let args = workflow_args(id, named, reason).typed("quarantine", &quarantine.to_core());
    let request = match request_of::<_, N>(args.read::<UnblockArgs>(CallName::UnblockWorkflowRun)) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match runner.run::<UnblockWorkflowRun>(request).await {
        Ok(answer) => command_applied_of(answer).into(),
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Client::request_end`. The window is sent in microseconds, as the wire holds it.
pub(crate) async fn request_end<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    window: Duration,
    reason: &str,
) -> RequestEndOutcome<N> {
    let call = CallName::RequestWorkflowEnd;
    let window = match wire::duration_micros(call, "window", window) {
        Ok(value) => value,
        Err(invalid) => return not_applied::<N>(invalid).into(),
    };
    let args = workflow_args(id, named, reason).plain("window", window);
    let request = match request_of::<_, N>(args.read::<RequestEndArgs>(call)) {
        Ok(request) => request,
        Err(refused) => return refused.into(),
    };
    match runner.run::<RequestWorkflowEnd>(request).await {
        Ok(CoreEndRequestRecorded {
            window_ends_at,
            earlier_request_kept,
            ..
        }) => match earlier_request_kept {
            true => RequestEndOutcome::EarlierEndRequestKept { window_ends_at },
            false => RequestEndOutcome::EndRequestRecorded { window_ends_at },
        },
        Err(refusal) => command_error(refusal).into(),
    }
}

/// `Client::move_to_version`.
pub(crate) async fn move_to_version<N: FromAnyRefusal>(
    runner: &CallRunner,
    id: &WorkflowRunId,
    named: NamedWorkflow<'_>,
    version: u16,
    reason: &str,
) -> VersionMoveOutcome<N> {
    let args = workflow_args(id, named, reason).plain("version", json!(version));
    let request =
        match request_of::<_, N>(args.read::<MoveToVersionArgs>(CallName::MoveWorkflowToVersion)) {
            Ok(request) => request,
            Err(refused) => return refused.into(),
        };
    match runner.run::<MoveWorkflowToVersion>(request).await {
        Ok(CoreVersionMoveRecorded { version, .. }) => {
            VersionMoveOutcome::VersionMoveRecorded(VersionMoveRecorded {
                version: version.get(),
            })
        }
        Err(refusal) => command_error(refusal).into(),
    }
}

#[cfg(test)]
mod lost_reply_reason_tests {
    use super::*;
    use crate::refusal_map::any_refusal_parts;
    use perennial_core::operations::{
        CallName as CoreCallName, LostCallKeying, LostCallRecord, LostCallText,
    };
    use perennial_core::refusal::{BoundedRunIds, RefusalKind, RefusalSubject, SubjectTarget};

    fn lost_repeat(call: CoreCallName, keying: LostCallKeying) -> AnyRefusal {
        let subject = RefusalSubject {
            call,
            target: SubjectTarget::NoTarget,
        };
        any_refusal_parts(
            RefusalKind::OutcomeUnknown {
                why: perennial_core::refusal::WhyUnknown::ReplyLost,
                lost_call: LostCallRecord::new(
                    call,
                    BoundedRunIds::new(Vec::new()).expect("empty runs"),
                    LostCallText::new("text".to_owned()).expect("short text"),
                    keying,
                ),
            },
            &subject,
            "lost",
        )
    }

    fn lost_reads_the_state(call: CoreCallName) -> AnyRefusal {
        let subject = RefusalSubject {
            call,
            target: SubjectTarget::NoTarget,
        };
        any_refusal_parts(RefusalKind::OutcomeUnknownReadsTheState, &subject, "lost")
    }

    fn lost_call_again(call: CoreCallName) -> AnyRefusal {
        let subject = RefusalSubject {
            call,
            target: SubjectTarget::NoTarget,
        };
        any_refusal_parts(RefusalKind::OutcomeUnknownCallAgain, &subject, "lost")
    }

    #[test]
    fn a_command_accepts_same_call_reads_the_state_and_rejects_each_other_retry_as_a_defect() {
        let refused: CommandRefused<TaskCancelReason> =
            command_error_of(lost_reads_the_state(CoreCallName::CancelRun));
        match refused {
            CommandRefused::MaybeApplied(maybe) => {
                assert_eq!(maybe.reason.retry(), RetryCondition::SameCallReadsTheState);
            }
            CommandRefused::NotApplied(other) => panic!("unexpected refusal: {other:?}"),
        }

        for bad in [
            lost_call_again(CoreCallName::CancelRun),
            lost_repeat(CoreCallName::CancelRun, LostCallKeying::Keyed),
            lost_repeat(CoreCallName::CancelRun, LostCallKeying::Unkeyed),
        ] {
            let caught = std::panic::catch_unwind(|| {
                let _: CommandRefused<TaskCancelReason> = command_error_of(bad);
            });
            let defect = caught
                .expect_err("a defect")
                .downcast::<crate::PerennialDefect>()
                .expect("a PerennialDefect");
            assert!(defect.subject.contains("command"), "{}", defect.subject);
        }
    }
}
