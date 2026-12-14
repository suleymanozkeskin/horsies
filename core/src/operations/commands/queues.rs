//! The queue operations: the claim state of a queue, and its pause and
//! resume.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde_json::json;

use crate::broker::queue_pauses::{
    pause_queue, read_queue_entry_counts, read_queue_pause_state, resume_queue, QueuePauseError,
    QueuePauseOutcome, QueuePauseRequest, QueuePauseState, QueueResumeOutcome, QueueResumeRequest,
};
use crate::catalog::DeployCode;
use crate::client::Connected;
use crate::operations::commands::lost::{member, LostCommandName};
use crate::operations::commands::refusal_sets::{refusal_set, INFRASTRUCTURE_CODES};
use crate::operations::commands::support::{
    command_record, command_site, no_op_time, open_pools, read_site, record_lost_to_retention,
};
use crate::operations::commands::types::{
    CommandApplied, CommandEffect, CommandId, OperatorReason,
};
use crate::operations::{
    sealed, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture,
};
use crate::refusal::convert::database::defect;
use crate::refusal::{
    ContractDefect, CoreComponent, DefectCause, Failure, NameKind, NamedTarget, RefusalCode,
    RefusalKind, RefusalOf, RegisteredName, SubjectTarget,
};

fn queue_target(queue: &RegisteredName) -> SubjectTarget {
    SubjectTarget::Named(NamedTarget {
        kind: NameKind::Queue,
        name: queue.clone(),
    })
}

impl RefusalOf for QueuePauseError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            QueuePauseError::InvalidQueueName { .. }
            | QueuePauseError::InvalidOperatorReason { .. }
            | QueuePauseError::InvalidCommandId { .. } => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::TypedValueRefusedByBroker,
                },
                CoreComponent::Conversion,
            ),
            QueuePauseError::QueueNotRegistered { .. } => {
                Failure::refused(RefusalKind::Deploy(DeployCode::QueueNotRegistered), &detail)
            }
            QueuePauseError::CommandIdReused { .. } => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::CommandIdReused,
                },
                CoreComponent::Conversion,
            ),
            QueuePauseError::RequestRecordLostToRetention { .. } => {
                record_lost_to_retention(None, &detail)
            }
            QueuePauseError::OutcomeUnknown { source, .. } => source.failure(site),
            QueuePauseError::Broker(broker) => broker.failure(site),
        }
    }
}

/// Whether a queue lets workers claim from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueClaiming {
    /// Workers claim from the queue.
    Claiming,
    /// An operator paused the queue at `paused_at`: nothing new is claimed.
    Paused { paused_at: DateTime<Utc> },
}

/// The state of a queue: v9 `QueueState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueState {
    pub claiming: QueueClaiming,
    /// Attempts that wait for a claim.
    pub waiting: u64,
    /// Attempts that a worker holds.
    pub claimed: u64,
}

/// Reads the state of a queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadQueueState {
    pub queue: RegisteredName,
}

impl sealed::Sealed for ReadQueueState {}

impl CoreOperation for ReadQueueState {
    const CALL: CallName = CallName::QueueState;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES;);
    type Answer = QueueState;

    fn target(&self) -> SubjectTarget {
        queue_target(&self.queue)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, QueueState> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let log = on.statement_log();
            let pause = read_queue_pause_state(pools.main(), log, self.queue.as_str())
                .await
                .map_err(|error| error.failure(&site))?;
            let (queue_id, claiming) = match pause {
                QueuePauseState::Active { queue_id } => (queue_id, QueueClaiming::Claiming),
                QueuePauseState::Paused {
                    queue_id,
                    paused_at,
                    ..
                } => (queue_id, QueueClaiming::Paused { paused_at }),
            };
            let counts = read_queue_entry_counts(pools.main(), log, queue_id)
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(QueueState {
                claiming,
                waiting: counts.waiting,
                claimed: counts.claimed,
            })
        })
    }
}

fn queue_command_fields(
    queue: &RegisteredName,
    command_id: CommandId,
    reason: &OperatorReason,
) -> serde_json::Value {
    json!({
        member::QUEUE: queue.as_str(),
        member::COMMAND_ID: command_id.uuid(),
        member::REASON: reason.as_str(),
    })
}

fn applied(applied_at: DateTime<Utc>, effect: CommandEffect) -> CommandApplied {
    CommandApplied::of_effect(effect, applied_at)
}

/// Stops new claims from a queue; running attempts continue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseQueue {
    pub queue: RegisteredName,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for PauseQueue {}

impl CoreOperation for PauseQueue {
    const CALL: CallName = CallName::PauseQueue;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES; OutcomeUnknown);
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        queue_target(&self.queue)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::PauseQueue.as_str(),
            queue_command_fields(&self.queue, self.command_id, &self.reason),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
            let pools = open_pools(on, &site)?;
            let request = QueuePauseRequest {
                queue_name: self.queue.as_str().to_owned(),
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
            };
            let outcome = pause_queue(pools.main(), on.statement_log(), &request, Some(&pools))
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(match outcome {
                QueuePauseOutcome::Applied { paused_at, .. } => {
                    applied(paused_at, CommandEffect::Applied)
                }
                QueuePauseOutcome::AlreadyApplied { applied_at, .. } => {
                    applied(applied_at, CommandEffect::AlreadyApplied)
                }
                QueuePauseOutcome::AlreadyInTargetState { paused_at, .. } => {
                    applied(paused_at, CommandEffect::AlreadyInTargetState)
                }
            })
        })
    }
}

/// Lets workers claim from a paused queue again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeQueue {
    pub queue: RegisteredName,
    pub command_id: CommandId,
    pub reason: OperatorReason,
}

impl sealed::Sealed for ResumeQueue {}

impl CoreOperation for ResumeQueue {
    const CALL: CallName = CallName::ResumeQueue;
    const REFUSALS: &'static [RefusalCode] = refusal_set!(INFRASTRUCTURE_CODES; OutcomeUnknown);
    type Answer = CommandApplied;

    fn target(&self) -> SubjectTarget {
        queue_target(&self.queue)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::Repeat(command_record(
            Self::CALL,
            LostCommandName::ResumeQueue.as_str(),
            queue_command_fields(&self.queue, self.command_id, &self.reason),
        ))
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, CommandApplied> {
        Box::pin(async move {
            let site = command_site(Self::CALL, self.lost_reply());
            let pools = open_pools(on, &site)?;
            let request = QueueResumeRequest {
                queue_name: self.queue.as_str().to_owned(),
                command_id: self.command_id.uuid(),
                operator_reason: self.reason.as_str().to_owned(),
            };
            let outcome = resume_queue(pools.main(), on.statement_log(), &request, Some(&pools))
                .await
                .map_err(|error| error.failure(&site))?;
            match outcome {
                QueueResumeOutcome::Applied { resumed_at, .. } => {
                    Ok(applied(resumed_at, CommandEffect::Applied))
                }
                QueueResumeOutcome::AlreadyApplied { applied_at, .. } => {
                    Ok(applied(applied_at, CommandEffect::AlreadyApplied))
                }
                QueueResumeOutcome::AlreadyInTargetState { .. } => {
                    let at = no_op_time(on, &pools, &site).await?;
                    Ok(applied(at, CommandEffect::AlreadyInTargetState))
                }
            }
        })
    }
}
