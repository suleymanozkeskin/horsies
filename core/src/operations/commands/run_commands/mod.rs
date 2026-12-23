//! The commands on one run: cancel a task run, and cancel, pause, resume,
//! unblock, fail, request the end of, and move to a version one workflow run.
//!
//! Each command is one typed operation with its v9 call name and its v9
//! refusals. A command carries the id of its first copy (a client-made
//! UUIDv7): the repeat of a lost command runs the same value again, and the
//! database answers it with the stored answer of the first copy. The commands
//! of `attempt.app` are [`NoWait`] wrappers of the same values: they add the
//! refusals `COMMAND_ON_OWN_RUN` and `ATTEMPT_LOST_CLAIM`, and they take the
//! issuer from the fence of the attempt.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub(crate) mod convert;
mod lifecycle;
mod workflow;

#[cfg(test)]
mod tests;

use serde_json::json;

use self::convert::{cancel_outcome, CancelDone, OnRun};
use crate::broker::task_run_cancel::{cancel_task_run, CancelScope, TaskRunCancel};
use crate::client::Connected;
use crate::operations::commands::lost::{cancel_scope_text, member, LostCommandName};
use crate::operations::commands::refusal_sets::{refusal_set, INFRASTRUCTURE_CODES};
use crate::operations::commands::support::{command_record, command_site, issuer_of, open_pools};
use crate::operations::commands::types::{
    CommandApplied, CommandEffect, CommandId, OperatorReason,
};
use crate::operations::reads::{check_task_run_target, ExpectedDefinition, ExpectedForm};
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, NoWaitOperation, OperationFuture,
};
use crate::refusal::{
    Failure, RefusalCode, RefusalOf, RunId, SubjectTarget, TaskRunId, WorkflowRunId,
};
pub use workflow::{
    CancelWorkflowRun, EndRequestRecorded, FailWorkflowRun, MoveWorkflowToVersion,
    PauseWorkflowRun, RequestWorkflowEnd, ResumeWorkflowRun, UnblockWorkflowRun,
    VersionMoveRecorded,
};

/// What every command on one workflow run names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowCommandFacts {
    pub run: WorkflowRunId,
    /// The definition that the ref of the call names for the run. The
    /// command refuses `RunOfAnotherDefinition` for a run of another one.
    pub expected: ExpectedDefinition,
    /// The form that the ref names. A run of the other form is a run of another
    /// definition too, also for a ref made from an id alone.
    pub form: ExpectedForm,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

/// A run command that `attempt.app` also offers. Its `NO_WAIT_REFUSALS` are
/// its refusals with `COMMAND_ON_OWN_RUN` and `ATTEMPT_LOST_CLAIM`.
pub trait RunCommand: CoreOperation {
    /// The refusals of the command when a body of an attempt calls it.
    const NO_WAIT_REFUSALS: &'static [RefusalCode];
}

/// A run command as `attempt.app` calls it: the same value, the refusals with
/// `COMMAND_ON_OWN_RUN` and `ATTEMPT_LOST_CLAIM`, and the issuer of the attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoWait<O: RunCommand>(pub O);

impl<O: RunCommand> sealed::Sealed for NoWait<O> {}

impl<O: RunCommand> CoreOperation for NoWait<O> {
    const CALL: CallName = O::CALL;
    const REFUSALS: &'static [RefusalCode] = O::NO_WAIT_REFUSALS;
    type Answer = O::Answer;

    fn target(&self) -> SubjectTarget {
        self.0.target()
    }

    fn lost_reply(&self) -> LostReplyRepair {
        self.0.lost_reply()
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
        self.0.apply(on, mode)
    }
}

impl<O: RunCommand> NoWaitOperation for NoWait<O> {}

/// Cancels a task run (v9 `cancel` of a task run).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelTaskRun {
    pub run: TaskRunId,
    /// The definition that the ref of the call names for the run. The
    /// command refuses `RunOfAnotherDefinition` for a run of another one.
    pub expected: ExpectedDefinition,
    pub scope: CancelScope,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for CancelTaskRun {}

impl CoreOperation for CancelTaskRun {
    const CALL: CallName = CallName::CancelRun;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(
        INFRASTRUCTURE_CODES;
        RunAlreadyEnded, CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, OutcomeUnknown,
        CommandIdReused, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit,
        RunOfAnotherDefinition,
    );
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::CancelTaskRun.as_str(),
            json!({
                member::RUN: self.run.uuid(),
                member::SCOPE: cancel_scope_text(self.scope),
                member::COMMAND_ID: self.command_id.uuid(),
                member::REASON: self.reason.as_str(),
            }),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(self.cancel(on, mode))
    }
}

impl RunCommand for CancelTaskRun {
    const NO_WAIT_REFUSALS: &'static [RefusalCode] = refusal_set!(
        INFRASTRUCTURE_CODES;
        RunAlreadyEnded, CancelRefusedTaskRunning, TaskRunIsStepOfWorkflowRun, OutcomeUnknown,
        CommandIdReused, RunNotFound, RunDroppedByRetention, RunNotFoundMayStillCommit,
        RunOfAnotherDefinition,
        CommandOnOwnRun, AttemptLostClaim,
    );
}

impl CancelTaskRun {
    /// Runs the cancel in one transaction and reads its outcome.
    async fn cancel(self, on: &Connected, mode: CallMode) -> Result<CommandApplied, Failure> {
        let site = command_site(Self::CALL, self.lost_reply());
        check_task_run_target(on, Self::CALL, self.run, &self.expected).await?;
        let pools = open_pools(on, &site)?;
        let cancel = TaskRunCancel {
            task_run_id: self.run.uuid(),
            retention_class_id: None,
            scope: self.scope,
            command_id: self.command_id.uuid(),
            operator_reason: self.reason.as_str().to_owned(),
            issuer: issuer_of(mode.origin),
        };
        let outcome = cancel_task_run(pools.main(), on.statement_log(), &cancel, Some(&pools))
            .await
            .map_err(|error| {
                OnRun {
                    error,
                    run: RunId::Task(self.run),
                }
                .failure(&site)
            })?;
        let (at, effect) = match cancel_outcome(&outcome, self.run)? {
            CancelDone::Changed { at } => (at, CommandEffect::Applied),
            CancelDone::Repeated { at } => (at, CommandEffect::AlreadyApplied),
            CancelDone::AlreadyStopping { at } => (at, CommandEffect::AlreadyInTargetState),
        };
        Ok(CommandApplied::of_effect(effect, at))
    }
}
