//! The typed event family of the feed: what a packed event says, in the
//! closed types of the catalog.
//!
//! One packed event gives one event of this family. Every production writer
//! packs every fact of its event (a writer test decodes the events of each
//! writer and asserts that every field is known). A packed event that lacks a
//! fact answers a [`FeedField`] with its reason, never a guess: the packed
//! event does not carry it ([`FeedField::NotPacked`]) or the registry row that
//! names it is missing ([`FeedField::FactRowGone`]). The one field that
//! retention removes is the suspect list of an incident
//! ([`IncidentSuspects::DroppedByRetention`]).
//!
//! Nothing here holds a user input, a result or an error value: every
//! field is an id, a name, a code, a number or a time. A declared error is its
//! code text only ([`DeclaredErrorCode`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use crate::core::task::error::ErrorCodeText;

use crate::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, QuarantineReason, RunEndKind,
    SeatEndCode, WakeUpEndCode, WorkflowCommand, WorkflowFailureCause, WorkflowStateChangeCause,
};
use crate::refusal::RunId;
use crate::workflow_engine::hooks::model::HookNotStartedCause;

/// A field that the packed event may not hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FeedField<T> {
    Known(T),
    /// The packed event does not carry it, and no read of a fact row supplies
    /// it in this build.
    NotPacked,
    /// The fact row that holds it was read and no longer exists (swept with
    /// its retention range).
    FactRowGone,
}

/// An event of the feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FeedEvent {
    TaskRun(TaskRunEvent),
    WorkflowRun(WorkflowRunEvent),
    ChildProcessIncident(ChildProcessIncident),
    ScheduleFireRefused(ScheduleFireRefused),
}

/// What made a run. The run and step fields of an origin that the packed event
/// does not hold are [`FeedField`]s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RunOrigin {
    /// A caller outside every run sent or started it.
    SentByCaller,
    /// A schedule fired it.
    ScheduledFire {
        schedule: FeedField<String>,
        fire_time: FeedField<DateTime<Utc>>,
    },
    /// A run's code sent or started it (a graph step, a child start, a durable
    /// function's send or start, or a task attempt's send or start).
    SentByRun {
        run: FeedField<RunId>,
        step: FeedField<Option<u32>>,
    },
    /// A rerun of `source`.
    RerunOf { source: FeedField<RunId> },
    /// An end hook of `run`; `step`: the step whose end started it, `None`
    /// for the end of the run.
    EndHookOf {
        run: FeedField<Uuid>,
        step: FeedField<Option<u32>>,
    },
}

/// The code of a declared error, as an event carries it. An event never
/// carries the data of the error: the outcome of the run holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredErrorCode {
    pub code: ErrorCodeText,
}

#[cfg(test)]
impl DeclaredErrorCode {
    /// The declared error of `text`, which a test gives as an error code text.
    pub(crate) fn of(text: &str) -> Self {
        Self {
            code: ErrorCodeText::parse(text).expect("the test gives an error code text"),
        }
    }
}

/// Why a task run ended, by the end kind. The declared error is its code
/// only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRunEndCause {
    /// The run completed: no cause.
    NoCause,
    BuiltIn(BuiltInCode),
    Cancel(CancelCause),
    /// An attempt that a stop request reached ended at it: the engine wrote
    /// the code `TASK_CANCELLED`, which is no cancel cause of a run.
    StoppedAtStopRequest,
    Deadline(DeadlineCause),
    DeclaredError(DeclaredErrorCode),
}

/// Why a workflow run ended, as the stored end event holds it. The end event
/// holds the state that the run ended in, the cause of its ending as the
/// engine wrote it, and, for a run that failed with an error code of its
/// code, that code. It never holds the data or the message of the error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WorkflowRunEndCause {
    /// The run completed: no cause.
    NoCause,
    /// The run failed with a code that horsies wrote.
    BuiltIn(BuiltInCode),
    /// The run failed with a code that its code declared.
    DeclaredError(DeclaredErrorCode),
    /// The run failed with a cause that the engine gives a failed run in the
    /// error code of its end (an end join that was not met).
    WorkflowFailure(WorkflowFailureCause),
    /// The cause that the engine stored with the end: why the run ended, when
    /// no error code of its code is packed (an operator or a run that failed
    /// it, a cancel, a deadline). For a run that went through its ending it
    /// is the cause of the event that entered the ending, never 'ended'.
    Stored(WorkflowStateChangeCause),
}

/// The failure code of a superseded attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptFailureCode {
    BuiltIn(BuiltInCode),
    DeclaredError(DeclaredErrorCode),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TaskRunEvent {
    Sent {
        run: Uuid,
        task_name: String,
        origin: RunOrigin,
    },
    Ended {
        run: Uuid,
        end: RunEndKind,
        cause: TaskRunEndCause,
    },
    AttemptSuperseded {
        run: Uuid,
        attempt: u32,
        /// How the attempt ended on its seat.
        ended_how: SeatEndCode,
        code: FeedField<AttemptFailureCode>,
    },
}

/// How a signal was accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SignalDelivery {
    /// A waiting step of the run took the signal.
    Delivered,
    /// The run keeps the signal in its buffer.
    Buffered,
}

/// The kind of an inbox item that was dropped as a duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InboxItemKind {
    StepEnded,
    SignalArrived,
    ChildEnded,
    Command,
    OtherRunChanged,
    ReplyArrived,
}

/// The ids that a command event holds: the command id, the issuing run and,
/// for a durable function, its step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommandIssuerFacts {
    Operator,
    TaskRun { task_run: Uuid },
    DurableRun { workflow_run: Uuid, step: i32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CommandFacts {
    pub command_id: Uuid,
    pub issued_by: CommandIssuerFacts,
}

/// The facts of a wake-up end that the data of a kind 7 event holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WakeUpEndFacts {
    pub generation: i64,
    pub began_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    pub worker_id: i32,
    pub steps_recorded: i32,
    pub ended_how: WakeUpEndCode,
    pub exit_kind: Option<ChildProcessExitKind>,
    /// Present exactly when `exit_kind` is an OS signal, the core stopped, or
    /// another exit code.
    pub exit_value: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WorkflowRunEvent {
    Started {
        run: Uuid,
        workflow_name: String,
        workflow_version: u16,
        origin: RunOrigin,
    },
    SignalAccepted {
        run: Uuid,
        signal: FeedField<String>,
        delivery: SignalDelivery,
    },
    /// The end request of a durable function run: the signal of the reserved
    /// name, with its reason.
    EndRequested {
        run: Uuid,
        window_ends_at: FeedField<DateTime<Utc>>,
        reason: String,
    },
    SignalConsumed {
        run: Uuid,
        signal: FeedField<String>,
        signal_seq: FeedField<i64>,
        step: FeedField<u32>,
    },
    WakeUpEnded {
        run: Uuid,
        facts: WakeUpEndFacts,
    },
    /// The run ended. The packed end event holds the end state (a terminal
    /// state after a state change), the stored cause, and for a failure with
    /// an error code its code.
    Ended {
        run: Uuid,
        event_seq: i64,
        end: RunEndKind,
        cause: WorkflowRunEndCause,
        command: Option<CommandFacts>,
        reason: Option<String>,
    },
    /// A state change with its cause and the state after it. A state change
    /// into a terminal state is [`WorkflowRunEvent::Ended`].
    StateChanged {
        run: Uuid,
        event_seq: i64,
        cause: WorkflowStateChangeCause,
        state: FeedField<crate::catalog::WorkflowRunStateCode>,
        command: Option<CommandFacts>,
        reason: Option<String>,
    },
    Quarantined {
        run: Uuid,
        /// The quarantine id: the seq of the event.
        quarantine_seq: i64,
        reason: QuarantineReason,
        since: DateTime<Utc>,
    },
    CommandApplied {
        run: Uuid,
        event_seq: i64,
        /// The command of the workflow run that the event records.
        action: WorkflowCommand,
        command: Option<CommandFacts>,
        reason: Option<String>,
    },
    EndHookNotStarted {
        run: Uuid,
        step: FeedField<Option<u32>>,
        hook: FeedField<u16>,
        cause: HookNotStartedCause,
    },
    StepRecorded {
        run: Uuid,
        event_seq: i64,
        step: FeedField<u32>,
        kind: FeedField<WorkflowStepKind>,
        /// The state that the step has after the change.
        state: WorkflowStepState,
    },
    ChildStepReleased {
        run: Uuid,
        event_seq: i64,
        step: FeedField<u32>,
        child: FeedField<Uuid>,
    },
    SignalNotConsumedAtEnd {
        run: Uuid,
        event_seq: i64,
        signal: FeedField<String>,
    },
    DuplicateInboxItemDropped {
        run: Uuid,
        item_kind: InboxItemKind,
    },
    VersionMoved {
        run: Uuid,
        event_seq: i64,
        version: FeedField<u16>,
    },
    VersionMoveRefused {
        run: Uuid,
        event_seq: i64,
        version: FeedField<u16>,
        /// The difference that refused the move, in words made from its code
        /// and its ids (a step number, a signal name): no user text.
        detail: String,
    },
}

/// The mode of the shared child process that died.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IncidentExecutionMode {
    SharedAsync,
    SharedThread,
}

/// The suspects of one incident that share a definition: the task runs of a
/// task name, or the workflow runs of a workflow name with its version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SuspectGroup {
    TaskRuns {
        name: String,
        count: u32,
        already_suspects: u32,
        /// The runs that the incident row kept; fewer than `count` when the
        /// row kept a sample.
        runs: Vec<Uuid>,
    },
    WorkflowRuns {
        name: String,
        version: u16,
        count: u32,
        already_suspects: u32,
        /// The runs that the incident row kept; fewer than `count` when the
        /// row kept a sample.
        runs: Vec<Uuid>,
    },
}

impl SuspectGroup {
    /// The suspects of the group, those that the row kept and those that it
    /// did not.
    pub(crate) fn count(&self) -> u32 {
        match self {
            Self::TaskRuns { count, .. } | Self::WorkflowRuns { count, .. } => *count,
        }
    }
}

/// The suspects of an incident: the groups, or the named absence after the
/// incident row was swept (the only field of the feed that a retention sweep
/// removes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IncidentSuspects {
    Groups(Vec<SuspectGroup>),
    DroppedByRetention,
}

/// A shared child process died without a known culprit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChildProcessIncident {
    pub incident_id: i64,
    pub at: DateTime<Utc>,
    pub execution_mode: IncidentExecutionMode,
    pub exit_kind: ChildProcessExitKind,
    pub worker_id: i32,
    pub exit_value: Option<i32>,
    pub suspect_count: u16,
    pub suspects: IncidentSuspects,
}

/// Why a fire time made no run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FireRefusalCode {
    IdRangeClosed,
    RunLimitFull,
    QueueNotServedForTaskMode,
    ValueOverRegisteredLimit,
    FireTimeTakenByAnotherRun,
}

/// A schedule fire time that made no run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScheduleFireRefused {
    pub schedule: String,
    pub fire_time: DateTime<Utc>,
    pub code: FireRefusalCode,
    pub refused_at: DateTime<Utc>,
    pub skipped_before: u32,
}
