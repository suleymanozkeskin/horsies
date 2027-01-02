//! The commands: the operations that change a run, a schedule, a queue, a run
//! limit or a worker. Each names its target, so the same call again never does
//! the work twice.
//!
//! Each command is one typed operation of the call contract. A command that
//! committed answers `CommandApplied`; a command whose reply is lost answers
//! `OUTCOME_UNKNOWN_READS_THE_STATE`: the same call again repairs it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub mod limits;

// The members of the requests and answers of the schedule commands and the
// cancel of a task run.
pub use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
pub use perennial_core_store::broker::schedules::{
    FireCursorEntry, FireIssuer, FiredRun, FiredRunState, FiredRunTarget, ScheduleDeadline,
    ScheduleDeadlineRefused, ScheduleFireEntry, ScheduleFireEntryKind, ScheduleFireTime,
    ScheduleFireTimeRefused, ScheduleFiresCursor, ScheduleFiresPage, ScheduleFiresPageRequest,
    ScheduleFiringState, ScheduleOwner, ScheduleTarget,
};
pub use perennial_core_store::broker::task_run_cancel::CancelScope;
// The failure of the mint of a command id.
pub use perennial_core_store::history::identity::uuid7::Uuid7Error;
#[cfg(test)]
mod limits_tests;
#[cfg(test)]
mod lost_reply_tests;
#[cfg(test)]
mod nul_character_tests;
pub mod queues;
#[cfg(test)]
mod queues_tests;
pub mod refusal_sets;
pub mod run_commands;
pub mod schedules;
#[cfg(test)]
mod schedules_tests;
pub mod support;
pub mod tasks;
#[cfg(any(test, feature = "test-support"))]
pub mod test_kit;
pub mod types;

pub use limits::ListLimitMembers;
pub use limits::{ListLimitRuns, MaxOpenChanged, ReadLimitState, RunLimitState, SetMaxOpen};
pub use perennial_core_store::broker::wire_forms::commands_types::{
    VersionNumber, VersionNumberRefused,
};
pub use queues::{PauseQueue, QueueClaiming, QueueState, ReadQueueState, ResumeQueue};
pub use run_commands::{
    CancelTaskRun, CancelWorkflowRun, EndRequestRecorded, FailWorkflowRun, MoveWorkflowToVersion,
    NoWait, PauseWorkflowRun, RequestWorkflowEnd, ResumeWorkflowRun, RunCommand,
    UnblockWorkflowRun, VersionMoveRecorded, WorkflowCommandFacts,
};
pub use schedules::{
    ChangeSchedule, CreateSchedule, FireSchedule, ListScheduleFires, PauseSchedule,
    ReadScheduleState, RemoveSchedule, ResumeSchedule, ScheduleCreateAnswer, ScheduleCreated,
    ScheduleDefinition, ScheduleFired, ScheduleStateRead,
};
pub use tasks::{
    ReadTaskPlacement, RunTaskAlone, RunsAloneCause, ShareTaskAgain, TaskSharing, TaskState,
};
pub use types::{
    AppliedByRepeat, CommandApplied, CommandEffect, CommandId, CommandIdRefused, EndWindow,
    EndWindowRefused, MaxOpen, MaxOpenRefused, OperatorReason, OperatorReasonRefused,
};
