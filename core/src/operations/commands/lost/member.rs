//! The member names of the command records. The writers of the commands and
//! the reader of a lost command use these constants, so a record reads back
//! by the names it was written with.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

/// The name of the operation ([`super::LostCommandName`]).
pub(crate) const OP: &str = "op";
/// The id of the run of a run command.
pub(crate) const RUN: &str = "run";
/// The cancel scope of a task run cancel.
pub(crate) const SCOPE: &str = "scope";
/// The command id of the first call.
pub(crate) const COMMAND_ID: &str = "command_id";
/// The operator reason.
pub(crate) const REASON: &str = "reason";
/// The policy of the running steps of a workflow cancel or fail.
pub(crate) const RUNNING_STEPS: &str = "running_steps";
/// The quarantine id (its event seq) of an unblock.
pub(crate) const QUARANTINE: &str = "quarantine";
/// The target version of a version move.
pub(crate) const VERSION: &str = "version";
/// The end window, in microseconds, as decimal text.
pub(crate) const WINDOW_MICROSECONDS: &str = "window_microseconds";
/// The name of a schedule.
pub(crate) const NAME: &str = "name";
/// The pattern of a schedule, in its serde form.
pub(crate) const PATTERN: &str = "pattern";
/// The timezone of a schedule.
pub(crate) const TIMEZONE: &str = "timezone";
/// The object of the target of a schedule.
pub(crate) const TARGET: &str = "target";
/// The task name of a task target.
pub(crate) const TASK: &str = "task";
/// The priority of a task target, or null.
pub(crate) const PRIORITY: &str = "priority";
/// The deadline of a task target, in microseconds as decimal text, or null.
pub(crate) const DEADLINE_AFTER_MICROSECONDS: &str = "deadline_after_microseconds";
/// The workflow name of a workflow target.
pub(crate) const WORKFLOW: &str = "workflow";
/// The version of a workflow target.
pub(crate) const WORKFLOW_VERSION: &str = "version";
/// The plain input of a schedule, as lower-case hex.
pub(crate) const INPUT_HEX: &str = "input_hex";
/// The registry id of the retention class of a schedule.
pub(crate) const RETENTION_CLASS_ID: &str = "retention_class_id";
/// The catch-up count of a schedule.
pub(crate) const CATCH_UP: &str = "catch_up";
/// The fire time of a manual fire, in epoch microseconds as decimal text.
pub(crate) const FIRE_TIME_MICROSECONDS: &str = "fire_time_microseconds";
/// The name of a queue.
pub(crate) const QUEUE: &str = "queue";
/// The name of a run limit.
pub(crate) const LIMIT: &str = "limit";
/// The new bound of a run limit.
pub(crate) const MAX_OPEN: &str = "max_open";
/// The id of a worker.
pub(crate) const WORKER: &str = "worker";
