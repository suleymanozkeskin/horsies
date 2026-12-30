//! The commands on one run on the wire: v9 `cancel` (task run and workflow
//! run), `pause`, `resume`, `unblock`, `fail`, `request_end` and
//! `move_to_version`.
//!
//! Each serves `app` and `attempt.app` with one wire name and one shape: the
//! attempt relay builds the same request into `NoWait<O>`, whose refusals add
//! `COMMAND_ON_OWN_RUN`. The build mints the command id; no client sends one.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::values::{new_command_id, RunningSteps};
use crate::client_calls::attempt::AttemptHandle;
use crate::operations::commands::types::CommandEffect;
use crate::operations::commands::types::{EndWindow, OperatorReason};
use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, EndRequestRecorded, FailWorkflowRun, MoveWorkflowToVersion,
    NoWait, PauseWorkflowRun, RequestWorkflowEnd, ResumeWorkflowRun, UnblockWorkflowRun,
    VersionMoveRecorded, WorkflowCommandFacts,
};
use crate::operations::reads::{ExpectedDefinition, ExpectedForm};
use crate::operations::wire::operation::{
    AttemptRunFuture, BuildContext, BuildFailure, BuildFuture, ReachedFrom, WireCallKind,
    WireOperation,
};
use crate::operations::{CoreOperation, NoWaitOperation};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::refusal::{
    CallField, RegisteredName, RunId, SubjectTarget, TaskRunId, WorkflowRunId,
};
use perennial_core_model::{wire_answer_rw, wire_request};
use perennial_core_store::broker::task_run_cancel::CancelScope;
use perennial_core_store::broker::wire_forms::commands_types::VersionNumber;

/// Each run command has its `attempt.app` form.
const _: fn() = || {
    fn no_wait<O: NoWaitOperation>() {}
    no_wait::<NoWait<CancelTaskRun>>();
    no_wait::<NoWait<CancelWorkflowRun>>();
    no_wait::<NoWait<PauseWorkflowRun>>();
    no_wait::<NoWait<ResumeWorkflowRun>>();
    no_wait::<NoWait<UnblockWorkflowRun>>();
    no_wait::<NoWait<FailWorkflowRun>>();
    no_wait::<NoWait<RequestWorkflowEnd>>();
    no_wait::<NoWait<MoveWorkflowToVersion>>();
};

/// The arguments of the cancel of a task run.
pub struct CancelTaskRunArgs {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
    pub scope: CancelScope,
    pub reason: OperatorReason,
}

wire_request!(CancelTaskRunArgs {
    run: TaskRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Task,
    scope: CancelScope => CallField::Scope,
    reason: OperatorReason => CallField::Reason,
});

/// The arguments of a command on a workflow run that has no argument of its
/// own: `pause`, `resume`.
pub struct WorkflowRunArgs {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub reason: OperatorReason,
}

wire_request!(WorkflowRunArgs {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    reason: OperatorReason => CallField::Reason,
});

/// The arguments of a command that ends a workflow run: `cancel`, `fail`.
pub struct EndingArgs {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub running_steps: RunningSteps,
    pub reason: OperatorReason,
}

wire_request!(EndingArgs {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    running_steps: RunningSteps => CallField::RunningSteps,
    reason: OperatorReason => CallField::Reason,
});

/// The arguments of `unblock`.
pub struct UnblockArgs {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub quarantine: QuarantineId,
    pub reason: OperatorReason,
}

wire_request!(UnblockArgs {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    quarantine: QuarantineId => CallField::Quarantine,
    reason: OperatorReason => CallField::Reason,
});

/// The arguments of `request_end`.
pub struct RequestEndArgs {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub window: EndWindow,
    pub reason: OperatorReason,
}

wire_request!(RequestEndArgs {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    window: EndWindow => CallField::Window,
    reason: OperatorReason => CallField::Reason,
});

/// The arguments of `move_to_version`.
pub struct MoveToVersionArgs {
    pub run: WorkflowRunId,
    pub expected: ExpectedDefinition,
    pub form: ExpectedForm,
    pub version: VersionNumber,
    pub reason: OperatorReason,
}

wire_request!(MoveToVersionArgs {
    run: WorkflowRunId => CallField::Run,
    expected: Option<RegisteredName> => CallField::Workflow,
    form: ExpectedForm => CallField::Workflow,
    version: VersionNumber => CallField::Version,
    reason: OperatorReason => CallField::Reason,
});

wire_answer_rw!(EndRequestRecorded {
    window_ends_at: DateTime<Utc> = |answer| answer.window_ends_at,
    earlier_request_kept: bool = |answer| answer.earlier_request_kept,
    effect: CommandEffect = |answer| answer.effect,
} reads EndRequestRecorded { window_ends_at, earlier_request_kept, effect });

wire_answer_rw!(VersionMoveRecorded {
    version: VersionNumber = |answer| answer.version,
    effect: CommandEffect = |answer| answer.effect,
} reads VersionMoveRecorded { version, effect });

/// The facts of a command of `O` on the workflow run `run`, with a new
/// command id.
///
/// Errors: the refusal of the command id (see [`new_command_id`]).
async fn workflow_facts<O: CoreOperation>(
    run: WorkflowRunId,
    (expected, form): (ExpectedDefinition, ExpectedForm),
    reason: OperatorReason,
    context: &BuildContext<'_>,
) -> Result<WorkflowCommandFacts, BuildFailure> {
    let target = SubjectTarget::Run(RunId::Workflow(run));
    let command_id = new_command_id::<O>(&target, context).await?;
    Ok(WorkflowCommandFacts {
        run,
        expected,
        form,
        command_id,
        reason,
    })
}

impl WireOperation for CancelTaskRun {
    const NAME: &'static str = "cancel_task_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = CancelTaskRunArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(
        request: CancelTaskRunArgs,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let target = SubjectTarget::Run(RunId::Task(request.run));
            let command_id = new_command_id::<Self>(&target, context).await?;
            Ok(CancelTaskRun {
                run: request.run,
                expected: request.expected,
                scope: request.scope,
                command_id,
                reason: request.reason,
            })
        })
    }
}

impl WireOperation for CancelWorkflowRun {
    const NAME: &'static str = "cancel_workflow_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = EndingArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(request: EndingArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            Ok(CancelWorkflowRun {
                facts: workflow_facts::<Self>(
                    request.run,
                    (request.expected, request.form),
                    request.reason,
                    context,
                )
                .await?,
                running_steps: request.running_steps.into(),
            })
        })
    }
}

impl WireOperation for PauseWorkflowRun {
    const NAME: &'static str = "pause_workflow_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = WorkflowRunArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(request: WorkflowRunArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            Ok(PauseWorkflowRun {
                facts: workflow_facts::<Self>(
                    request.run,
                    (request.expected, request.form),
                    request.reason,
                    context,
                )
                .await?,
            })
        })
    }
}

impl WireOperation for ResumeWorkflowRun {
    const NAME: &'static str = "resume_workflow_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = WorkflowRunArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(request: WorkflowRunArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            Ok(ResumeWorkflowRun {
                facts: workflow_facts::<Self>(
                    request.run,
                    (request.expected, request.form),
                    request.reason,
                    context,
                )
                .await?,
            })
        })
    }
}

impl WireOperation for UnblockWorkflowRun {
    const NAME: &'static str = "unblock_workflow_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = UnblockArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(request: UnblockArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            Ok(UnblockWorkflowRun {
                facts: workflow_facts::<Self>(
                    request.run,
                    (request.expected, request.form),
                    request.reason,
                    context,
                )
                .await?,
                quarantine: request.quarantine,
            })
        })
    }
}

impl WireOperation for FailWorkflowRun {
    const NAME: &'static str = "fail_workflow_run";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = EndingArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(request: EndingArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            Ok(FailWorkflowRun {
                facts: workflow_facts::<Self>(
                    request.run,
                    (request.expected, request.form),
                    request.reason,
                    context,
                )
                .await?,
                running_steps: request.running_steps.into(),
            })
        })
    }
}

impl WireOperation for RequestWorkflowEnd {
    const NAME: &'static str = "request_workflow_end";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = RequestEndArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(request: RequestEndArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            Ok(RequestWorkflowEnd {
                facts: workflow_facts::<Self>(
                    request.run,
                    (request.expected, request.form),
                    request.reason,
                    context,
                )
                .await?,
                window: request.window,
            })
        })
    }
}

impl WireOperation for MoveWorkflowToVersion {
    const NAME: &'static str = "move_workflow_to_version";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppAndAttempt;
    type Request = MoveToVersionArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(request.run))
    }

    fn run_in_attempt<'a>(self, handle: &'a AttemptHandle) -> AttemptRunFuture<'a, Self::Answer>
    where
        Self: 'a,
    {
        Box::pin(handle.run_writing_call(NoWait(self)))
    }

    fn build<'a>(
        request: MoveToVersionArgs,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            Ok(MoveWorkflowToVersion {
                facts: workflow_facts::<Self>(
                    request.run,
                    (request.expected, request.form),
                    request.reason,
                    context,
                )
                .await?,
                version: request.version,
            })
        })
    }
}
