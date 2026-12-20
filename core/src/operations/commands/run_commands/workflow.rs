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
use serde_json::{json, Value};

use super::convert::{absence_failure, locate_failure, OnRun};
use super::lifecycle::{applied_of, run_lifecycle, LifecycleRequest};
use super::{RunCommand, WorkflowCommandFacts};
use crate::broker::workflow_reads::{locate_workflow_run, WorkflowReadOutcome};
use crate::catalog::EndingTaskPolicy;
use crate::client::Connected;
use crate::operations::commands::lost::{member, LostCommandName};
use crate::operations::commands::refusal_sets::{refusal_set, INFRASTRUCTURE_CODES};
use crate::operations::commands::support::{command_record, command_site, issuer_of, open_pools};
use crate::operations::commands::types::{CommandApplied, CommandEffect, EndWindow, VersionNumber};
use crate::operations::reads::check_workflow_run_target;
use crate::operations::{
    sealed, CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::{Failure, RefusalCode, RefusalOf, RunId, SubjectTarget};
use crate::workflow_engine::lifecycle::{CommandAnswer, WorkflowRunCommandAction};
use crate::workflow_engine::quarantine::QuarantineId;
use crate::workflow_engine::signals::{request_end, EndRequestAnswer, EndRequestCommand};

fn facts_json(facts: &WorkflowCommandFacts) -> Value {
    json!({
        member::RUN: facts.run.uuid(),
        member::COMMAND_ID: facts.command_id.uuid(),
        member::REASON: facts.reason.as_str(),
    })
}

/// The refusals of a command on a workflow run that has `own` as its own
/// refusals: the ended run, the read refusals of the run and the three kinds.
macro_rules! workflow_refusals {
    ($($code:ident),* $(,)?) => {
        refusal_set!(
            INFRASTRUCTURE_CODES;
            RunAlreadyEnded, OutcomeUnknown, CommandIdReused, RunNotFound, RunDroppedByRetention,
            RunNotFoundMayStillCommit, RunOfAnotherDefinition, $($code),*
        )
    };
}

macro_rules! workflow_refusals_no_wait {
    ($($code:ident),* $(,)?) => {
        refusal_set!(
            INFRASTRUCTURE_CODES;
            RunAlreadyEnded, OutcomeUnknown, CommandIdReused, RunNotFound, RunDroppedByRetention,
            RunNotFoundMayStillCommit, RunOfAnotherDefinition, CommandOnOwnRun, $($code),*
        )
    };
}

/// A command whose answer is a [`CommandApplied`]: its action and its record
/// are all that differ.
macro_rules! applied_command {
    ($name:ident, $call:ident, $op:expr, $own:tt) => {
        impl sealed::Sealed for $name {}

        impl CoreOperation for $name {
            const CALL: CallName = CallName::$call;
            const REFUSALS: &'static [RefusalCode] = workflow_refusals! $own;
            type Answer = CommandApplied;

            fn target(&self) -> SubjectTarget {
                SubjectTarget::Run(RunId::Workflow(self.facts.run))
            }

            fn lost_reply(&self) -> LostReplyRepair {
                LostReplyRepair::Repeat(command_record(Self::CALL, $op, self.fields()))
            }

            fn apply<'a>(
                self,
                on: &'a Connected,
                mode: CallMode,
            ) -> OperationFuture<'a, CommandApplied> {
                Box::pin(async move {
                    let site = command_site(Self::CALL, self.lost_reply());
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

    fn fields(&self) -> Value {
        let mut fields = facts_json(&self.facts);
        fields[member::RUNNING_STEPS] = json!(self.running_steps.as_str());
        fields
    }
}

applied_command!(
    CancelWorkflowRun,
    CancelRun,
    LostCommandName::CancelWorkflowRun.as_str(),
    (CommandNotAllowedInState)
);

/// Pauses a workflow run: nothing new starts; running work finishes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseWorkflowRun {
    pub facts: WorkflowCommandFacts,
}

impl PauseWorkflowRun {
    fn action(&self) -> WorkflowRunCommandAction {
        WorkflowRunCommandAction::Pause
    }

    fn fields(&self) -> Value {
        facts_json(&self.facts)
    }
}

applied_command!(
    PauseWorkflowRun,
    PauseWorkflowRun,
    LostCommandName::PauseWorkflowRun.as_str(),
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

    fn fields(&self) -> Value {
        facts_json(&self.facts)
    }
}

applied_command!(
    ResumeWorkflowRun,
    ResumeWorkflowRun,
    LostCommandName::ResumeWorkflowRun.as_str(),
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

    fn fields(&self) -> Value {
        let mut fields = facts_json(&self.facts);
        fields[member::QUARANTINE] = json!(self.quarantine.event_seq());
        fields
    }
}

applied_command!(
    UnblockWorkflowRun,
    UnblockWorkflowRun,
    LostCommandName::UnblockWorkflowRun.as_str(),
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

    fn fields(&self) -> Value {
        let mut fields = facts_json(&self.facts);
        fields[member::RUNNING_STEPS] = json!(self.running_steps.as_str());
        fields
    }
}

applied_command!(
    FailWorkflowRun,
    FailWorkflowRun,
    LostCommandName::FailWorkflowRun.as_str(),
    (CommandNotAllowedInState)
);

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

impl sealed::Sealed for MoveWorkflowToVersion {}

impl CoreOperation for MoveWorkflowToVersion {
    const CALL: CallName = CallName::MoveWorkflowToVersion;
    const REFUSALS: &'static [RefusalCode] = workflow_refusals!(
        CommandNotAllowedInState,
        VersionMoveOfGraphRun,
        VersionMoveChangesRunLimit,
        VersionMoveDropsBufferedSignal
    );
    type Answer = VersionMoveRecorded;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.facts.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        let mut fields = facts_json(&self.facts);
        fields[member::VERSION] = json!(self.version.get());
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::MoveWorkflowToVersion.as_str(),
            fields,
        ))
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        mode: CallMode,
    ) -> OperationFuture<'a, VersionMoveRecorded> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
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
        VersionMoveOfGraphRun,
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

impl sealed::Sealed for RequestWorkflowEnd {}

impl CoreOperation for RequestWorkflowEnd {
    const CALL: CallName = CallName::RequestWorkflowEnd;
    const REFUSALS: &'static [RefusalCode] =
        workflow_refusals!(CommandNotAllowedInState, GraphRunRefusesEndRequest);
    type Answer = EndRequestRecorded;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Workflow(self.facts.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        let mut fields = facts_json(&self.facts);
        fields[member::WINDOW_MICROSECONDS] = json!(self.window.get().as_micros().to_string());
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::RequestWorkflowEnd.as_str(),
            fields,
        ))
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
        workflow_refusals_no_wait!(CommandNotAllowedInState, GraphRunRefusesEndRequest);
}

impl RequestWorkflowEnd {
    async fn request(self, on: &Connected, mode: CallMode) -> Result<EndRequestRecorded, Failure> {
        let site = command_site(Self::CALL, self.lost_reply());
        check_workflow_run_target(on, Self::CALL, self.facts.run, &self.facts.expected).await?;
        let pools = open_pools(on, &site)?;
        let log = on.statement_log();
        let target = match locate_workflow_run(pools.main(), log, self.facts.run.uuid()).await {
            Ok(WorkflowReadOutcome::Found(location)) => location,
            Ok(WorkflowReadOutcome::Absent(reason)) => return Err(absence_failure(reason)),
            Err(error) => return Err(locate_failure(error, &site)),
        };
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
pub(super) fn recorded_of(answer: EndRequestAnswer) -> EndRequestRecorded {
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
