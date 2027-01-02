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
mod tasks;
mod values;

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
    ReadTaskPlacement, RemoveSchedule, RequestWorkflowEnd, ResumeQueue, ResumeSchedule,
    ResumeWorkflowRun, RunTaskAlone, SetMaxOpen, ShareTaskAgain, UnblockWorkflowRun,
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
    ReadTaskPlacement,
    RunTaskAlone,
    ShareTaskAgain,
    SetMaxOpen,
    ReadLimitState,
    ListLimitRuns,
);
