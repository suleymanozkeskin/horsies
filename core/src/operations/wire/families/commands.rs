//! The commands on the wire: the commands on one run (v9 `cancel`, `pause`,
//! `resume`, `unblock`, `fail`, `request_end`, `move_to_version`, also on
//! `attempt.app`), the schedules, the queues and the run limits.
//!
//! - `values`: the bounded values of a command request, the command id that
//!   the build mints, and the closed texts.
//! - `wire::shared`: the wire form of the core answers that other families also
//!   answer (`CommandApplied`, a run summary, a feed position, the run
//!   states).
//! - `run_commands`, `schedules`, `fires`, `queues_limits`: the operations.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod fires;
mod queues_limits;
mod run_commands;
mod schedules;
mod values;

#[cfg(test)]
mod every_call_tests;
#[cfg(test)]
mod queue_limit_tests;
#[cfg(test)]
mod run_command_tests;
#[cfg(test)]
mod schedule_tests;
#[cfg(test)]
pub(crate) mod test_support;

// The requests of the commands: a typed client builds them and passes them
// to `ClientCore::run_request`.
pub use fires::FiresArgs;
pub use queues_limits::{LimitRunsArgs, SetMaxOpenArgs};
pub use run_commands::{
    CancelTaskRunArgs, EndingArgs, MoveToVersionArgs, RequestEndArgs, UnblockArgs, WorkflowRunArgs,
};
pub use schedules::{DefinitionArgs, FireArgs};
pub use values::{NameArgs, NamedCommandArgs, RunningSteps};

use crate::operations::commands::{
    CancelTaskRun, CancelWorkflowRun, ChangeSchedule, CreateSchedule, FailWorkflowRun,
    FireSchedule, ListLimitRuns, ListScheduleFires, MoveWorkflowToVersion, PauseQueue,
    PauseSchedule, PauseWorkflowRun, ReadLimitState, ReadQueueState, ReadScheduleState,
    RemoveSchedule, RequestWorkflowEnd, ResumeQueue, ResumeSchedule, ResumeWorkflowRun, SetMaxOpen,
    UnblockWorkflowRun,
};

crate::wire_family!(
    CancelTaskRun,
    CancelWorkflowRun,
    PauseWorkflowRun,
    ResumeWorkflowRun,
    UnblockWorkflowRun,
    FailWorkflowRun,
    RequestWorkflowEnd,
    MoveWorkflowToVersion,
    CreateSchedule,
    ChangeSchedule,
    RemoveSchedule,
    PauseSchedule,
    ResumeSchedule,
    FireSchedule,
    ReadScheduleState,
    ListScheduleFires,
    ReadQueueState,
    PauseQueue,
    ResumeQueue,
    SetMaxOpen,
    ReadLimitState,
    ListLimitRuns,
);
