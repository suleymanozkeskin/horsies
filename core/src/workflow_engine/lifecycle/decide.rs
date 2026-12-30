//! The decision of a command from the state of its run, read under the run
//! row lock and lock X(R). Pure: the writes of each transition live in
//! `transitions`.
//!
//! The state rules (each a compare-and-swap on the state that the row holds):
//!
//! | Command | From | To |
//! |---|---|---|
//! | pause | active | paused |
//! | resume | paused / quarantined while paused | active / quarantined |
//! | unblock (current quarantine) | quarantined / while paused / while ending | active / paused / ending |
//! | fail (policy) | active, paused, quarantined, quarantined while paused | ending, failed |
//! | cancel (policy) | active, paused, quarantined, quarantined while paused | ending, cancelled |
//! | cancel (policy) | ending / quarantined while ending | ending, intended end kept, policy widened |
//! | move to version (a durable function) | active, paused, quarantined, quarantined while paused | the same state, the static facts of the version checked next |
//!
//! A command in the state that it sets answers that the run is in its target
//! state; a command in any other state is refused with the state; an ended run
//! refuses every command; a graph run refuses every version move.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use super::{CommandIssuer, CommandRefusal, WorkflowRunCommandAction};
use perennial_core_model::catalog::{
    EndingTaskPolicy, QuarantineReason, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::QuarantineId;

/// The facts of a run's current quarantine that a command that lifts it needs:
/// its id, and the key of its current quarantine row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuarantineFacts {
    pub id: QuarantineId,
    pub reason: QuarantineReason,
    /// The quarantine time: the third key column of the current quarantine row.
    pub quarantined_at: DateTime<Utc>,
    pub workflow_version_id: i32,
}

/// The state of a run with the facts that each state carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunStanding {
    Active,
    Paused,
    Quarantined(QuarantineFacts),
    QuarantinedWhilePaused(QuarantineFacts),
    Ending {
        policy: EndingTaskPolicy,
    },
    QuarantinedWhileEnding {
        quarantine: QuarantineFacts,
        policy: EndingTaskPolicy,
    },
    Ended {
        state: WorkflowRunState,
        ended_at: DateTime<Utc>,
    },
}

impl RunStanding {
    /// The run state. Pure.
    pub(crate) const fn state(&self) -> WorkflowRunState {
        match self {
            Self::Active => WorkflowRunState::Active,
            Self::Paused => WorkflowRunState::Paused,
            Self::Quarantined(_) => WorkflowRunState::Quarantined,
            Self::QuarantinedWhilePaused(_) => WorkflowRunState::QuarantinedWhilePaused,
            Self::Ending { .. } => WorkflowRunState::Ending,
            Self::QuarantinedWhileEnding { .. } => WorkflowRunState::QuarantinedWhileEnding,
            Self::Ended { state, .. } => *state,
        }
    }
}

/// Where a resume goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResumeTransition {
    /// Paused to active.
    FromPaused,
    /// Quarantined while paused to quarantined: the quarantine stays.
    FromQuarantinedWhilePaused,
}

/// The state that an unblock goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnblockTarget {
    /// From quarantined.
    Active,
    /// From quarantined while paused.
    Paused,
    /// From quarantined while ending.
    Ending,
}

/// The end that an ending run is to reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntendedEnd {
    Failed,
    Cancelled,
}

impl IntendedEnd {
    /// The run state of the end. Pure.
    pub(crate) const fn run_state(self) -> WorkflowRunState {
        match self {
            Self::Failed => WorkflowRunState::Failed,
            Self::Cancelled => WorkflowRunState::Cancelled,
        }
    }
}

/// The state from which a run enters ending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EndingSource {
    Active,
    Paused,
    Quarantined(QuarantineFacts),
    QuarantinedWhilePaused(QuarantineFacts),
}

/// One state change that a command applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transition {
    Pause,
    Resume(ResumeTransition),
    Unblock {
        quarantine: QuarantineFacts,
        to: UnblockTarget,
    },
    EnterEnding {
        end: IntendedEnd,
        policy: EndingTaskPolicy,
        from: EndingSource,
    },
    /// An ending run whose policy lets running steps finish now stops them;
    /// the state does not change.
    WidenEndingPolicy,
    /// A run quarantined while ending goes back to ending with the widened
    /// policy; the intended end is kept.
    CancelQuarantineWhileEnding {
        quarantine: QuarantineFacts,
        policy: EndingTaskPolicy,
    },
}

/// Whether a transition lifts the run's current quarantine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuarantineChange {
    Untouched,
    Lifted(QuarantineFacts),
}

/// What the event of a transition records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransitionEvent {
    /// A state change (event kind 1) with its cause.
    StateChange(WorkflowStateChangeCause),
    /// A command that changed no state (event kind 7): the policy widening.
    NoStateChange,
}

/// The issuer of a command, as its cause names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CauseIssuer {
    Operator,
    Run,
}

impl CauseIssuer {
    const fn of(issuer: CommandIssuer) -> Self {
        match issuer {
            CommandIssuer::Operator => Self::Operator,
            CommandIssuer::DurableRun { .. } | CommandIssuer::TaskRun { .. } => Self::Run,
        }
    }
}

impl Transition {
    /// The state that the compare-and-swap names. Pure.
    pub(crate) const fn state_before(self) -> WorkflowRunState {
        match self {
            Self::Pause => WorkflowRunState::Active,
            Self::Resume(ResumeTransition::FromPaused) => WorkflowRunState::Paused,
            Self::Resume(ResumeTransition::FromQuarantinedWhilePaused)
            | Self::Unblock {
                to: UnblockTarget::Paused,
                ..
            } => WorkflowRunState::QuarantinedWhilePaused,
            Self::Unblock {
                to: UnblockTarget::Active,
                ..
            } => WorkflowRunState::Quarantined,
            Self::Unblock {
                to: UnblockTarget::Ending,
                ..
            }
            | Self::CancelQuarantineWhileEnding { .. } => WorkflowRunState::QuarantinedWhileEnding,
            Self::EnterEnding { from, .. } => match from {
                EndingSource::Active => WorkflowRunState::Active,
                EndingSource::Paused => WorkflowRunState::Paused,
                EndingSource::Quarantined(_) => WorkflowRunState::Quarantined,
                EndingSource::QuarantinedWhilePaused(_) => WorkflowRunState::QuarantinedWhilePaused,
            },
            Self::WidenEndingPolicy => WorkflowRunState::Ending,
        }
    }

    /// The state that the run is in after the transition. Pure.
    pub(crate) const fn state_after(self) -> WorkflowRunState {
        match self {
            Self::Pause
            | Self::Unblock {
                to: UnblockTarget::Paused,
                ..
            } => WorkflowRunState::Paused,
            Self::Resume(ResumeTransition::FromPaused)
            | Self::Unblock {
                to: UnblockTarget::Active,
                ..
            } => WorkflowRunState::Active,
            Self::Resume(ResumeTransition::FromQuarantinedWhilePaused) => {
                WorkflowRunState::Quarantined
            }
            Self::Unblock {
                to: UnblockTarget::Ending,
                ..
            }
            | Self::EnterEnding { .. }
            | Self::WidenEndingPolicy
            | Self::CancelQuarantineWhileEnding { .. } => WorkflowRunState::Ending,
        }
    }

    /// The current quarantine that the transition lifts. Pure.
    pub(crate) const fn quarantine_change(&self) -> QuarantineChange {
        match self {
            Self::Unblock { quarantine, .. }
            | Self::CancelQuarantineWhileEnding { quarantine, .. } => {
                QuarantineChange::Lifted(*quarantine)
            }
            Self::EnterEnding {
                from:
                    EndingSource::Quarantined(quarantine)
                    | EndingSource::QuarantinedWhilePaused(quarantine),
                ..
            } => QuarantineChange::Lifted(*quarantine),
            Self::Pause
            | Self::Resume(_)
            | Self::WidenEndingPolicy
            | Self::EnterEnding {
                from: EndingSource::Active | EndingSource::Paused,
                ..
            } => QuarantineChange::Untouched,
        }
    }

    /// The event of the transition for its issuer. Pure.
    pub(crate) const fn event(&self, issuer: CommandIssuer) -> TransitionEvent {
        let by = CauseIssuer::of(issuer);
        let cause = match (self, by) {
            (Self::WidenEndingPolicy, CauseIssuer::Operator | CauseIssuer::Run) => {
                return TransitionEvent::NoStateChange
            }
            (Self::Pause, CauseIssuer::Operator) => WorkflowStateChangeCause::PausedByOperator,
            (Self::Pause, CauseIssuer::Run) => WorkflowStateChangeCause::PausedByRun,
            (Self::Resume(_), CauseIssuer::Operator) => WorkflowStateChangeCause::ResumedByOperator,
            (Self::Resume(_), CauseIssuer::Run) => WorkflowStateChangeCause::ResumedByRun,
            (Self::Unblock { .. }, CauseIssuer::Operator) => {
                WorkflowStateChangeCause::UnblockedByOperator
            }
            (Self::Unblock { .. }, CauseIssuer::Run) => WorkflowStateChangeCause::UnblockedByRun,
            (
                Self::EnterEnding {
                    end: IntendedEnd::Failed,
                    ..
                },
                CauseIssuer::Operator,
            ) => WorkflowStateChangeCause::EndingByOperatorFail,
            (
                Self::EnterEnding {
                    end: IntendedEnd::Failed,
                    ..
                },
                CauseIssuer::Run,
            ) => WorkflowStateChangeCause::EndingByRunFail,
            (
                Self::EnterEnding {
                    end: IntendedEnd::Cancelled,
                    ..
                },
                CauseIssuer::Operator,
            ) => WorkflowStateChangeCause::EndingByOperatorCancel,
            (
                Self::EnterEnding {
                    end: IntendedEnd::Cancelled,
                    ..
                },
                CauseIssuer::Run,
            ) => WorkflowStateChangeCause::EndingByRunCancel,
            (Self::CancelQuarantineWhileEnding { .. }, CauseIssuer::Operator) => {
                WorkflowStateChangeCause::QuarantineLiftedByOperatorCancel
            }
            (Self::CancelQuarantineWhileEnding { .. }, CauseIssuer::Run) => {
                WorkflowStateChangeCause::QuarantineLiftedByRunCancel
            }
        };
        TransitionEvent::StateChange(cause)
    }
}

/// The decision of a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CommandDecision {
    Apply(Transition),
    AlreadyInTargetState(WorkflowRunState),
    Refuse(CommandRefusal),
    /// The run is a graph run and the command names a run of a durable
    /// function. The refusal names the graph, which the facts of the run hold.
    RefuseGraphRun,
    /// The state of the durable function run allows a version move; the
    /// static facts of the named version decide (`durable::version_move`).
    CheckVersionMove {
        version: i16,
    },
}

/// Decides a command from the state and the form of its run. Pure.
pub(crate) fn decide(
    action: WorkflowRunCommandAction,
    standing: &RunStanding,
    form: WorkflowForm,
) -> CommandDecision {
    match action {
        WorkflowRunCommandAction::Pause => decide_pause(standing),
        WorkflowRunCommandAction::Resume => decide_resume(standing),
        WorkflowRunCommandAction::Unblock { quarantine } => decide_unblock(quarantine, standing),
        WorkflowRunCommandAction::Fail { running_steps } => decide_fail(running_steps, standing),
        WorkflowRunCommandAction::Cancel { running_steps } => {
            decide_cancel(running_steps, standing)
        }
        WorkflowRunCommandAction::MoveToVersion { version } => {
            decide_move_to_version(version, standing, form)
        }
    }
}

/// A version move: an ended run refuses it as every command; a graph run
/// refuses it in every other state; a durable function run takes it in the
/// states whose wake-ups can replay the move later.
fn decide_move_to_version(
    version: i16,
    standing: &RunStanding,
    form: WorkflowForm,
) -> CommandDecision {
    match (standing, form) {
        (
            RunStanding::Ended { state, ended_at },
            WorkflowForm::Graph | WorkflowForm::DurableFunction,
        ) => ended(*state, *ended_at),
        (
            RunStanding::Active
            | RunStanding::Paused
            | RunStanding::Quarantined(_)
            | RunStanding::QuarantinedWhilePaused(_)
            | RunStanding::Ending { .. }
            | RunStanding::QuarantinedWhileEnding { .. },
            WorkflowForm::Graph,
        ) => CommandDecision::RefuseGraphRun,
        (
            RunStanding::Active
            | RunStanding::Paused
            | RunStanding::Quarantined(_)
            | RunStanding::QuarantinedWhilePaused(_),
            WorkflowForm::DurableFunction,
        ) => CommandDecision::CheckVersionMove { version },
        (
            RunStanding::Ending { .. } | RunStanding::QuarantinedWhileEnding { .. },
            WorkflowForm::DurableFunction,
        ) => not_allowed(standing),
    }
}

fn not_allowed(standing: &RunStanding) -> CommandDecision {
    CommandDecision::Refuse(CommandRefusal::NotAllowedInState {
        state: standing.state(),
    })
}

fn ended(state: WorkflowRunState, ended_at: DateTime<Utc>) -> CommandDecision {
    CommandDecision::Refuse(CommandRefusal::RunAlreadyEnded { state, ended_at })
}

fn decide_pause(standing: &RunStanding) -> CommandDecision {
    match standing {
        RunStanding::Active => CommandDecision::Apply(Transition::Pause),
        RunStanding::Paused => CommandDecision::AlreadyInTargetState(WorkflowRunState::Paused),
        RunStanding::Quarantined(_)
        | RunStanding::QuarantinedWhilePaused(_)
        | RunStanding::Ending { .. }
        | RunStanding::QuarantinedWhileEnding { .. } => not_allowed(standing),
        RunStanding::Ended { state, ended_at } => ended(*state, *ended_at),
    }
}

fn decide_resume(standing: &RunStanding) -> CommandDecision {
    match standing {
        RunStanding::Paused => {
            CommandDecision::Apply(Transition::Resume(ResumeTransition::FromPaused))
        }
        RunStanding::QuarantinedWhilePaused(_) => CommandDecision::Apply(Transition::Resume(
            ResumeTransition::FromQuarantinedWhilePaused,
        )),
        RunStanding::Active => CommandDecision::AlreadyInTargetState(WorkflowRunState::Active),
        RunStanding::Quarantined(_)
        | RunStanding::Ending { .. }
        | RunStanding::QuarantinedWhileEnding { .. } => not_allowed(standing),
        RunStanding::Ended { state, ended_at } => ended(*state, *ended_at),
    }
}

fn decide_unblock(expected: QuarantineId, standing: &RunStanding) -> CommandDecision {
    let (quarantine, to) = match standing {
        RunStanding::Quarantined(quarantine) => (*quarantine, UnblockTarget::Active),
        RunStanding::QuarantinedWhilePaused(quarantine) => (*quarantine, UnblockTarget::Paused),
        RunStanding::QuarantinedWhileEnding { quarantine, .. } => {
            (*quarantine, UnblockTarget::Ending)
        }
        RunStanding::Active | RunStanding::Paused | RunStanding::Ending { .. } => {
            return CommandDecision::Refuse(CommandRefusal::NotQuarantined {
                state: standing.state(),
            });
        }
        RunStanding::Ended { state, ended_at } => return ended(*state, *ended_at),
    };
    if quarantine.id != expected {
        return CommandDecision::Refuse(CommandRefusal::QuarantineNotCurrent {
            current: quarantine.id,
        });
    }
    CommandDecision::Apply(Transition::Unblock { quarantine, to })
}

fn decide_fail(policy: EndingTaskPolicy, standing: &RunStanding) -> CommandDecision {
    let enter = |from| {
        CommandDecision::Apply(Transition::EnterEnding {
            end: IntendedEnd::Failed,
            policy,
            from,
        })
    };
    match standing {
        RunStanding::Active => enter(EndingSource::Active),
        RunStanding::Paused => enter(EndingSource::Paused),
        RunStanding::Quarantined(quarantine) => enter(EndingSource::Quarantined(*quarantine)),
        RunStanding::QuarantinedWhilePaused(quarantine) => {
            enter(EndingSource::QuarantinedWhilePaused(*quarantine))
        }
        RunStanding::Ending { .. } | RunStanding::QuarantinedWhileEnding { .. } => {
            not_allowed(standing)
        }
        RunStanding::Ended { state, ended_at } => ended(*state, *ended_at),
    }
}

fn decide_cancel(policy: EndingTaskPolicy, standing: &RunStanding) -> CommandDecision {
    let enter = |from| {
        CommandDecision::Apply(Transition::EnterEnding {
            end: IntendedEnd::Cancelled,
            policy,
            from,
        })
    };
    match standing {
        RunStanding::Active => enter(EndingSource::Active),
        RunStanding::Paused => enter(EndingSource::Paused),
        RunStanding::Quarantined(quarantine) => enter(EndingSource::Quarantined(*quarantine)),
        RunStanding::QuarantinedWhilePaused(quarantine) => {
            enter(EndingSource::QuarantinedWhilePaused(*quarantine))
        }
        RunStanding::Ending { policy: stored } => match widened(*stored, policy) {
            PolicyChange::Widens => CommandDecision::Apply(Transition::WidenEndingPolicy),
            PolicyChange::Keeps => CommandDecision::AlreadyInTargetState(WorkflowRunState::Ending),
        },
        RunStanding::QuarantinedWhileEnding {
            quarantine,
            policy: stored,
        } => CommandDecision::Apply(Transition::CancelQuarantineWhileEnding {
            quarantine: *quarantine,
            policy: widest(*stored, policy),
        }),
        RunStanding::Ended { state, ended_at } => ended(*state, *ended_at),
    }
}

/// Whether a cancel's policy widens the stored policy of an ending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PolicyChange {
    Widens,
    Keeps,
}

const fn widened(stored: EndingTaskPolicy, asked: EndingTaskPolicy) -> PolicyChange {
    match (stored, asked) {
        (EndingTaskPolicy::WaitingOrClaimedOnly, EndingTaskPolicy::IncludeRunning) => {
            PolicyChange::Widens
        }
        (EndingTaskPolicy::WaitingOrClaimedOnly, EndingTaskPolicy::WaitingOrClaimedOnly)
        | (
            EndingTaskPolicy::IncludeRunning,
            EndingTaskPolicy::WaitingOrClaimedOnly | EndingTaskPolicy::IncludeRunning,
        ) => PolicyChange::Keeps,
    }
}

/// The wider of two ending policies: a cancel never narrows a stop. Pure.
pub(crate) const fn widest(stored: EndingTaskPolicy, asked: EndingTaskPolicy) -> EndingTaskPolicy {
    match widened(stored, asked) {
        PolicyChange::Widens => asked,
        PolicyChange::Keeps => stored,
    }
}
