//! The task operations: where the attempts of a task run, and the two commands
//! that change it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::refusal_sets::{command_refusals, INFRASTRUCTURE_CODES};
use crate::operations::commands::support::{
    command_site, open_pools, read_site, record_lost_to_retention,
};
use crate::operations::commands::types::{
    CommandApplied, CommandEffect, CommandId, OperatorReason,
};
use crate::operations::{
    CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture,
};
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::{
    Failure, NameKind, NamedTarget, RefusalCode, RefusalKind, RegisteredName, SubjectTarget,
    TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::task_placements::{
    place_task, read_task_placement, AloneCause, FoundBy, OperatorPlacement, PlaceTaskOutcome,
    PlaceTaskRequest, TaskPlacement, TaskPlacementError,
};

fn task_target(task: &RegisteredName) -> SubjectTarget {
    SubjectTarget::Named(NamedTarget {
        kind: NameKind::Task,
        name: task.clone(),
    })
}

impl RefusalOf for TaskPlacementError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            TaskPlacementError::TaskNotRegistered { .. } => {
                Failure::refused(RefusalKind::Deploy(DeployCode::TaskNotRegistered), &detail)
            }
            TaskPlacementError::CommandIdReused { .. } => {
                Failure::refused(RefusalKind::CommandIdReused, &detail)
            }
            TaskPlacementError::RequestRecordLostToRetention { .. } => {
                record_lost_to_retention(None, &detail)
            }
            TaskPlacementError::OutcomeUnknown { source, .. } => source.failure(site),
            TaskPlacementError::Broker(broker) => broker.failure(site),
        }
    }
}

/// Why each attempt of a task runs alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunsAloneCause {
    /// This run was alone in a fresh child process, and the process died.
    CrashedAlone { task_run: TaskRunId },
    /// This run held the event loop of its child process.
    BlockedEventLoop { task_run: TaskRunId },
    /// The body of this run did not stop.
    Stuck { task_run: TaskRunId },
    /// This run was alone in a fresh child process, and the process passed
    /// its memory limit.
    PassedMemoryLimitAlone { task_run: TaskRunId },
    /// An operator decided it, and only `share_again` ends it.
    SetByOperator { reason: String },
}

/// Where the attempts of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskSharing {
    /// On the seats of its declared mode.
    SharesProcess,
    /// It stood in a child process incident: `runs_left` of its attempts still
    /// have to end alone without a crash. The others share a process.
    OnTest {
        runs_left: u32,
        since: DateTime<Utc>,
    },
    /// Each attempt runs alone in a child process.
    RunsAlone {
        cause: RunsAloneCause,
        since: DateTime<Utc>,
        /// The runs alone in sequence without a crash. 0 for a task that an
        /// operator set: its runs are not counted.
        runs_without_crash: u32,
    },
}

/// The state of a task: `app.tasks.state`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskState {
    pub sharing: TaskSharing,
}

impl From<TaskPlacement> for TaskState {
    fn from(placement: TaskPlacement) -> Self {
        let sharing = match placement {
            TaskPlacement::SharesProcess => TaskSharing::SharesProcess,
            TaskPlacement::OnTest { runs_left, since } => TaskSharing::OnTest { runs_left, since },
            TaskPlacement::RunsAlone { cause, since } => {
                let (cause, runs_without_crash) = match cause {
                    AloneCause::Found {
                        by,
                        task_run_id,
                        runs_without_crash,
                    } => {
                        let task_run = TaskRunId::new(task_run_id);
                        let cause = match by {
                            FoundBy::CrashedAlone => RunsAloneCause::CrashedAlone { task_run },
                            FoundBy::BlockedEventLoop => {
                                RunsAloneCause::BlockedEventLoop { task_run }
                            }
                            FoundBy::Stuck => RunsAloneCause::Stuck { task_run },
                            FoundBy::PassedMemoryLimitAlone => {
                                RunsAloneCause::PassedMemoryLimitAlone { task_run }
                            }
                        };
                        (cause, u32::from(runs_without_crash))
                    }
                    AloneCause::SetByOperator { reason } => {
                        (RunsAloneCause::SetByOperator { reason }, 0)
                    }
                };
                TaskSharing::RunsAlone {
                    cause,
                    since,
                    runs_without_crash,
                }
            }
        };
        Self { sharing }
    }
}

/// Reads where the attempts of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadTaskPlacement {
    pub task: RegisteredName,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadTaskPlacement {}

impl CoreOperation for ReadTaskPlacement {
    const CALL: CallName = CallName::TaskState;
    const REFUSALS: &'static [RefusalCode] = command_refusals!(INFRASTRUCTURE_CODES;);
    type Answer = TaskState;

    fn target(&self) -> SubjectTarget {
        task_target(&self.task)
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, _mode: CallMode) -> OperationFuture<'a, TaskState> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            read_task_placement(pools.main(), on.statement_log(), self.task.as_str())
                .await
                .map(TaskState::from)
                .map_err(|error| error.failure(&site))
        })
    }
}

/// Sends the command `placement` for `task`, and gives its effect and its time.
///
/// Errors: the refusals of [`TaskPlacementError`], for the call of `site`.
async fn place(
    on: &Connected,
    site: &CallSite,
    placement: OperatorPlacement,
    (task, command_id, reason): (&RegisteredName, &CommandId, &OperatorReason),
) -> Result<CommandApplied, Failure> {
    let pools = open_pools(on, site)?;
    let request = PlaceTaskRequest {
        task_name: task.as_str().to_owned(),
        placement,
        command_id: command_id.uuid(),
        operator_reason: reason.as_str().to_owned(),
    };
    let outcome = place_task(pools.main(), on.statement_log(), &request)
        .await
        .map_err(|error| error.failure(site))?;
    let (effect, at): (CommandEffect, DateTime<Utc>) = match outcome {
        PlaceTaskOutcome::Applied { applied_at } => (CommandEffect::Applied, applied_at),
        PlaceTaskOutcome::AlreadyApplied { applied_at } => {
            (CommandEffect::AlreadyApplied, applied_at)
        }
        PlaceTaskOutcome::AlreadyInTargetState { at } => (CommandEffect::AlreadyInTargetState, at),
    };
    Ok(CommandApplied::of_effect(effect, at))
}

/// States a command on the placement of one task.
macro_rules! placement_command {
    ($(#[$meta:meta])* $op:ident, $placement:expr) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $op {
            pub task: RegisteredName,
            pub command_id: CommandId,
            pub reason: OperatorReason,
        }

        impl perennial_core_model::core::operation_form::sealed::Sealed for $op {}

        impl CoreOperation for $op {
            const CALL: CallName = CallName::$op;
            const REFUSALS: &'static [RefusalCode] =
                command_refusals!(INFRASTRUCTURE_CODES; OutcomeUnknownReadsTheState, CommandIdReused);
            type Answer = CommandApplied;

            fn target(&self) -> SubjectTarget {
                task_target(&self.task)
            }

            fn lost_reply(&self) -> LostReplyRepair {
                LostReplyRepair::ReadsTheState
            }

            fn apply<'a>(
                self,
                on: &'a Connected,
                _mode: CallMode,
            ) -> OperationFuture<'a, CommandApplied> {
                Box::pin(async move {
                    let site = command_site(Self::CALL);
                    place(on, &site, $placement, (&self.task, &self.command_id, &self.reason)).await
                })
            }
        }
    };
}

placement_command!(
    /// Each new attempt of the task runs alone, until [`ShareTaskAgain`].
    RunTaskAlone,
    OperatorPlacement::RunAlone
);

placement_command!(
    /// The attempts of the task share a process again, and nothing is known
    /// against it any more.
    ShareTaskAgain,
    OperatorPlacement::ShareAgain
);
