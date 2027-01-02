//! The closed lists of codes that a feed event stores: its kind, why a scheduled fire was refused, and why a hook
//! started no run. Each code has one number in the database, and most have one public text.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;

/// The kind of a packed event: the closed list of the feed (design 6.6). The
/// code 6 is retired: a consumed signal is a kind 8 event of the event kind 11.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FeedEventKind {
    TaskRunSent,
    TaskRunEnded,
    AttemptSuperseded,
    WorkflowRunStarted,
    SignalReceived,
    WakeUpEnded,
    WorkflowRunEvent,
    ChildProcessIncident,
    ScheduleFireRefused,
    HeldCallRefused,
    TaskPlacementChanged,
}

impl FeedEventKind {
    /// Every kind, in code order.
    pub const ALL: [Self; 11] = [
        Self::TaskRunSent,
        Self::TaskRunEnded,
        Self::AttemptSuperseded,
        Self::WorkflowRunStarted,
        Self::SignalReceived,
        Self::WakeUpEnded,
        Self::WorkflowRunEvent,
        Self::ChildProcessIncident,
        Self::ScheduleFireRefused,
        Self::HeldCallRefused,
        Self::TaskPlacementChanged,
    ];

    /// The stored code of the kind (the first two bytes of an event). Pure.
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::TaskRunSent => 1,
            Self::TaskRunEnded => 2,
            Self::AttemptSuperseded => 3,
            Self::WorkflowRunStarted => 4,
            Self::SignalReceived => 5,
            Self::WakeUpEnded => 7,
            Self::WorkflowRunEvent => 8,
            Self::ChildProcessIncident => 9,
            Self::ScheduleFireRefused => 10,
            Self::HeldCallRefused => 11,
            Self::TaskPlacementChanged => 12,
        }
    }

    /// The kind of a stored code. `None`: no such kind. Pure.
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::TaskRunSent),
            2 => Some(Self::TaskRunEnded),
            3 => Some(Self::AttemptSuperseded),
            4 => Some(Self::WorkflowRunStarted),
            5 => Some(Self::SignalReceived),
            7 => Some(Self::WakeUpEnded),
            8 => Some(Self::WorkflowRunEvent),
            9 => Some(Self::ChildProcessIncident),
            10 => Some(Self::ScheduleFireRefused),
            11 => Some(Self::HeldCallRefused),
            12 => Some(Self::TaskPlacementChanged),
            _ => None,
        }
    }
}

/// Closed list of all 8 causes of a refused scheduled fire
/// (`perennial_schedule_fire_refusals.refusal_cause` `1..=8`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ScheduleRefusalCause {
    /// `1`: The period of the fire time ended, and its id range takes no new run: it is closed, or it was never made.
    IdRangeClosed,
    /// `2`: The target task's `REFUSE` run limit is full.
    RunLimitFull,
    /// `3`: The target task's queue has no claim route serving its execution mode.
    QueueNotServedForTaskMode,
    /// `4`: The stored input exceeds the cluster's registered `stored_value_limit`.
    ValueOverRegisteredLimit,
    /// `5`: The fixed fire UUID is already held by a run with a different request digest.
    FireTimeTakenByAnotherRun,
    /// `6`: The stored schedule input lacks the target's `InputField` run limit key field or holds a non-canonical key text.
    LimitKeyInvalid,
    /// `7`: The stored schedule input cannot be read (codec decode refused, invalid UTF-8, invalid strict JSON, or not a JSON object).
    StoredInputUnreadable,
    /// `8`: The target task is a database step task now, and no fire can send it.
    TargetIsNotAQueuedTask,
}

impl ScheduleRefusalCause {
    /// All 8 refused-fire causes in schema-code order (`1..=8`).
    pub const ALL: [Self; 8] = [
        Self::IdRangeClosed,
        Self::RunLimitFull,
        Self::QueueNotServedForTaskMode,
        Self::ValueOverRegisteredLimit,
        Self::FireTimeTakenByAnotherRun,
        Self::LimitKeyInvalid,
        Self::StoredInputUnreadable,
        Self::TargetIsNotAQueuedTask,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::IdRangeClosed => "ID_RANGE_CLOSED",
            Self::RunLimitFull => "RUN_LIMIT_FULL",
            Self::QueueNotServedForTaskMode => "QUEUE_NOT_SERVED_FOR_TASK_MODE",
            Self::ValueOverRegisteredLimit => "VALUE_OVER_REGISTERED_LIMIT",
            Self::FireTimeTakenByAnotherRun => "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
            Self::LimitKeyInvalid => "LIMIT_KEY_INVALID",
            Self::StoredInputUnreadable => "STORED_INPUT_UNREADABLE",
            Self::TargetIsNotAQueuedTask => "TARGET_IS_NOT_A_QUEUED_TASK",
        }
    }

    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::IdRangeClosed => 1,
            Self::RunLimitFull => 2,
            Self::QueueNotServedForTaskMode => 3,
            Self::ValueOverRegisteredLimit => 4,
            Self::FireTimeTakenByAnotherRun => 5,
            Self::LimitKeyInvalid => 6,
            Self::StoredInputUnreadable => 7,
            Self::TargetIsNotAQueuedTask => 8,
        }
    }

    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::IdRangeClosed),
            2 => Some(Self::RunLimitFull),
            3 => Some(Self::QueueNotServedForTaskMode),
            4 => Some(Self::ValueOverRegisteredLimit),
            5 => Some(Self::FireTimeTakenByAnotherRun),
            6 => Some(Self::LimitKeyInvalid),
            7 => Some(Self::StoredInputUnreadable),
            8 => Some(Self::TargetIsNotAQueuedTask),
            _ => None,
        }
    }
}

impl fmt::Display for ScheduleRefusalCause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why one hook started no run. The end goes on, and the owner run gets the
/// event 'end hook not started' with this cause as its code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HookNotStartedCause {
    /// A workflow target whose run would be deeper than the tree depth bound.
    DepthLimitReached,
    /// A target whose `REFUSE` run limit had no free place for the key.
    RunLimitFull,
    /// A task target whose task a later deploy made a database step task,
    /// which runs only inside a wake-up.
    TargetIsNotAQueuedTask,
}

impl HookNotStartedCause {
    /// Every cause, in code order.
    pub const ALL: [Self; 3] = [
        Self::DepthLimitReached,
        Self::RunLimitFull,
        Self::TargetIsNotAQueuedTask,
    ];

    /// The stored event code.
    pub const fn to_db_code(self) -> i16 {
        match self {
            Self::DepthLimitReached => 1,
            Self::RunLimitFull => 2,
            Self::TargetIsNotAQueuedTask => 3,
        }
    }

    /// The cause of a stored event code.
    pub const fn from_db_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(Self::DepthLimitReached),
            2 => Some(Self::RunLimitFull),
            3 => Some(Self::TargetIsNotAQueuedTask),
            _ => None,
        }
    }

    /// The text of the cause in a metric label and in the web views.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DepthLimitReached => "DEPTH_LIMIT_REACHED",
            Self::RunLimitFull => "RUN_LIMIT_FULL",
            Self::TargetIsNotAQueuedTask => "TARGET_IS_NOT_A_QUEUED_TASK",
        }
    }
}
