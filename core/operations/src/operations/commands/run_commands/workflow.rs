//! The commands on one workflow run: cancel, pause, resume, unblock, fail,
//! request the end of, and move to a version.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::convert::OnRun;
use super::lifecycle::{applied_of, run_lifecycle, target_of_command, LifecycleRequest};
use super::{RunCommand, WorkflowCommandFacts};
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::refusal_sets::{command_refusals, INFRASTRUCTURE_CODES};
use crate::operations::commands::support::{command_site, issuer_of, open_pools};
use crate::operations::commands::types::{CommandApplied, CommandEffect, EndWindow};
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::catalog::EndingTaskPolicy;
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{Failure, RefusalCode, RunId, SubjectTarget};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::wire_forms::commands_types::VersionNumber;
use perennial_core_store::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use perennial_core_store::workflow_engine::signals::{
    request_end, EndRequestAnswer, EndRequestCommand,
};

/// The refusals of a command on a workflow run that has `own` as its own
/// refusals: the ended run, the read refusals of the run and the three kinds.
macro_rules! workflow_refusals {
    ($($code:ident),* $(,)?) => {
        command_refusals!(
            INFRASTRUCTURE_CODES;
            RunAlreadyEnded, OutcomeUnknownReadsTheState, CommandIdReused, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention,
            RunNotFoundMayStillCommit, RunOfAnotherDefinition, $($code),*
        )
    };
}

macro_rules! workflow_refusals_no_wait {
    ($($code:ident),* $(,)?) => {
        command_refusals!(
            INFRASTRUCTURE_CODES;
            RunAlreadyEnded, OutcomeUnknownReadsTheState, CommandIdReused, RunNotFound, RunDroppedByRetention, RunDroppedOutsideRetention,
            RunNotFoundMayStillCommit, RunOfAnotherDefinition, CommandOnOwnRun, AttemptLostClaim, $($code),*
        )
    };
}

/// A command whose answer is a [`CommandApplied`]: only its action differs.
macro_rules! applied_command {
    ($name:ident, $call:ident, $own:tt) => {
        impl perennial_core_model::core::operation_form::sealed::Sealed for $name {}

        impl CoreOperation for $name {
            const CALL: CallName = CallName::$call;
            const REFUSALS: &'static [RefusalCode] = workflow_refusals! $own;
            type Answer = CommandApplied;

            fn target(&self) -> SubjectTarget {
                SubjectTarget::Run(RunId::Workflow(self.facts.run))
            }

            fn lost_reply(&self) -> LostReplyRepair {
                LostReplyRepair::ReadsTheState
            }

            fn apply<'a>(
                self,
                on: &'a Connected,
                mode: CallMode,
            ) -> OperationFuture<'a, CommandApplied> {
                Box::pin(async move {
                    let site = command_site(Self::CALL);
                    let answer = run_lifecycle(LifecycleRequest {
                        on,
                        mode,
                        site: &site,
                        facts: &self.facts,
                        action: self.action(),
                    })
                    .await?;
                    applied_of(on, &site, answer).await
                })
            }
        }

        impl RunCommand for $name {
            const NO_WAIT_REFUSALS: &'static [RefusalCode] = workflow_refusals_no_wait! $own;
        }
    };
}

/// Cancels a workflow run (v9 `cancel` of a workflow run).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelWorkflowRun {
    pub facts: WorkflowCommandFacts,
    pub running_steps: EndingTaskPolicy,
}

impl CancelWorkflowRun {
    fn action(&self) -> WorkflowRunCommandAction {
        WorkflowRunCommandAction::Cancel {
            running_steps: self.running_steps,
        }
    }
}

applied_command!(CancelWorkflowRun, CancelRun, (CommandNotAllowedInState));

/// Pauses a workflow run: nothing new starts; running work finishes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseWorkflowRun {
    pub facts: WorkflowCommandFacts,
}

impl PauseWorkflowRun {
    fn action(&self) -> WorkflowRunCommandAction {
        WorkflowRunCommandAction::Pause
    }
}

applied_command!(
    PauseWorkflowRun,
    PauseWorkflowRun,
    (CommandNotAllowedInState)
);

/// Resumes a paused workflow run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeWorkflowRun {
    pub facts: WorkflowCommandFacts,
}

impl ResumeWorkflowRun {
    fn action(&self) -> WorkflowRunCommandAction {
        WorkflowRunCommandAction::Resume
    }
}

applied_command!(
    ResumeWorkflowRun,
    ResumeWorkflowRun,
    (CommandNotAllowedInState)
);

/// Unblocks a quarantined workflow run, if `quarantine` is its current one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnblockWorkflowRun {
    pub facts: WorkflowCommandFacts,
    pub quarantine: QuarantineId,
}

impl UnblockWorkflowRun {
    fn action(&self) -> WorkflowRunCommandAction {
        WorkflowRunCommandAction::Unblock {
            quarantine: self.quarantine,
        }
    }
}

applied_command!(
    UnblockWorkflowRun,
    UnblockWorkflowRun,
    (
        CommandNotAllowedInState,
        NotQuarantined,
        QuarantineNotCurrent
    )
);

/// Ends a workflow run as failed and cancels its open steps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailWorkflowRun {
    pub facts: WorkflowCommandFacts,
    pub running_steps: EndingTaskPolicy,
}

impl FailWorkflowRun {
    fn action(&self) -> WorkflowRunCommandAction {
        WorkflowRunCommandAction::Fail {
            running_steps: self.running_steps,
        }
    }
}

applied_command!(FailWorkflowRun, FailWorkflowRun, (CommandNotAllowedInState));

/// What a version move answers: v9 `VersionMoveRecorded`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionMoveRecorded {
    pub version: VersionNumber,
    pub effect: CommandEffect,
}

/// Schedules the replay of a durable function run on `version` at its next
/// wake-up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveWorkflowToVersion {
    pub facts: WorkflowCommandFacts,
    pub version: VersionNumber,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for MoveWorkflowToVersion {}

impl CoreOperation for MoveWorkflowToVersion {
    const CALL: CallName = CallName::MoveWorkflowToVersion;
    const REFUSALS: &'static [RefusalCode] = workflow_refusals!(
        CommandNotAllowedInState,
        VersionMoveChangesRunLimit,
        VersionMoveDropsBufferedSignal
    );
    type Answer = VersionMoveRecorded;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.facts.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadsTheState
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, VersionMoveRecorded> {
        Box::pin(async move {
            let site = command_site(Self::CALL);
            let answer = run_lifecycle(LifecycleRequest {
                on,
                mode,
                site: &site,
                facts: &self.facts,
                action: WorkflowRunCommandAction::MoveToVersion {
                    version: self.version.stored(),
                },
            })
            .await?;
            let effect = match answer {
                CommandAnswer::VersionMoveRecorded { .. } | CommandAnswer::Applied { .. } => {
                    CommandEffect::Applied
                }
                CommandAnswer::AlreadyApplied { .. } => CommandEffect::AlreadyApplied,
                CommandAnswer::AlreadyInTargetState { .. } => CommandEffect::AlreadyInTargetState,
            };
            Ok(VersionMoveRecorded {
                version: self.version,
                effect,
            })
        })
    }
}

impl RunCommand for MoveWorkflowToVersion {
    const NO_WAIT_REFUSALS: &'static [RefusalCode] = workflow_refusals_no_wait!(
        CommandNotAllowedInState,
        VersionMoveChangesRunLimit,
        VersionMoveDropsBufferedSignal
    );
}

/// What an end request answers: v9 `EndRequestRecorded`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndRequestRecorded {
    pub window_ends_at: DateTime<Utc>,
    /// An earlier request exists; its window stays.
    pub earlier_request_kept: bool,
    pub effect: CommandEffect,
}

/// Delivers the end request to a durable function run once, with `window`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestWorkflowEnd {
    pub facts: WorkflowCommandFacts,
    pub window: EndWindow,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for RequestWorkflowEnd {}

impl CoreOperation for RequestWorkflowEnd {
    const CALL: CallName = CallName::RequestWorkflowEnd;
    const REFUSALS: &'static [RefusalCode] = workflow_refusals!(CommandNotAllowedInState);
    type Answer = EndRequestRecorded;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.facts.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadsTheState
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, EndRequestRecorded> {
        Box::pin(self.request(on, mode))
    }
}

impl RunCommand for RequestWorkflowEnd {
    const NO_WAIT_REFUSALS: &'static [RefusalCode] =
        workflow_refusals_no_wait!(CommandNotAllowedInState);
}

impl RequestWorkflowEnd {
    async fn request(self, on: &Connected, mode: CallMode) -> Result<EndRequestRecorded, Failure> {
        let site = command_site(Self::CALL);
        let target = target_of_command(on, &site, &self.facts).await?;
        let pools = open_pools(on, &site)?;
        let log = on.statement_log();
        let command = EndRequestCommand {
            target,
            window: self.window.get(),
            command_id: self.facts.command_id.uuid(),
            operator_reason: self.facts.reason.as_str().to_owned(),
            issuer: issuer_of(mode.origin),
        };
        let codec = on.codec();
        let answer = request_end(
            pools.main(),
            log,
            Some(&pools),
            Some(codec.as_ref()),
            &command,
        )
        .await
        .map_err(|error| {
            OnRun {
                error,
                run: RunId::Workflow(self.facts.run),
            }
            .failure(&site)
        })?;
        Ok(recorded_of(answer))
    }
}

/// The answer of an end request.
pub fn recorded_of(answer: EndRequestAnswer) -> EndRequestRecorded {
    let (window_ends_at, earlier_request_kept, effect) = match answer {
        EndRequestAnswer::Recorded { window_ends_at } => {
            (window_ends_at, false, CommandEffect::Applied)
        }
        EndRequestAnswer::AlreadyRequested { window_ends_at } => {
            (window_ends_at, true, CommandEffect::AlreadyInTargetState)
        }
        EndRequestAnswer::AlreadyApplied { window_ends_at } => {
            (window_ends_at, false, CommandEffect::AlreadyApplied)
        }
    };
    EndRequestRecorded {
        window_ends_at,
        earlier_request_kept,
        effect,
    }
}
