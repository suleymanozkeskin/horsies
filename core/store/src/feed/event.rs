//! The typed event family of the feed: what a packed event says, in the
//! closed types of the catalog.
//!
//! One packed event gives one event of this family. Every required field is
//! present on the typed event: a packed event that lacks a required fact fails
//! decoding instead of answering a placeholder variant. The one field that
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
use perennial_core_model::core::task::error::ErrorCodeText;

use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, QuarantineReason, RunEndKind,
    SeatEndCode, WakeUpEndCode, WorkflowCommand, WorkflowFailureCause, WorkflowStateChangeCause,
};
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_model::events::{HeldCallRefusalNotice, HeldCallRunNotice, HeldCallVerbNotice};
use perennial_core_model::refusal::RunId;

/// An event of the feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedEvent {
    TaskRun(TaskRunEvent),
    WorkflowRun(WorkflowRunEvent),
    ChildProcessIncident(ChildProcessIncident),
    ScheduleFireRefused(ScheduleFireRefused),
    HeldCallRefused(HeldCallRefused),
    TaskPlacementChanged(TaskPlacementChanged),
}

/// What made a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOrigin {
    /// A caller outside every run sent or started it.
    SentByCaller,
    /// A schedule fired it.
    ScheduledFire {
        schedule: String,
        fire_time: DateTime<Utc>,
    },
    /// A run's code sent or started it (a graph step, a child start, a durable
    /// function's send or start, or a task attempt's send or start).
    SentByRun { run: RunId, step: Option<u32> },
    /// A rerun of `source`.
    RerunOf { source: RunId },
    /// An end hook of `run`; `step`: the step whose end started it, `None`
    /// for the end of the run.
    EndHookOf { run: Uuid, step: Option<u32> },
}

/// The code of a declared error, as an event carries it. An event never
/// carries the data of the error: the outcome of the run holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredErrorCode {
    pub code: ErrorCodeText,
}

#[cfg(any(test, feature = "test-support"))]
impl DeclaredErrorCode {
    /// The declared error of `text`, which a test gives as an error code text.
    pub fn of(text: &str) -> Self {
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

/// Why a workflow run ended. It never holds the data or the message of an
/// error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowRunEndCause {
    /// The run completed: no cause.
    NoCause,
    /// The run failed with a code that Perennial wrote.
    BuiltIn(BuiltInCode),
    /// The run failed with a code that its code declared.
    DeclaredError(DeclaredErrorCode),
    /// The run failed with a workflow failure cause (`FAILED_BY_OPERATOR`,
    /// `FAILED_BY_RUN`, or `END_JOIN_NOT_MET`).
    WorkflowFailure(WorkflowFailureCause),
    /// The run ended cancelled.
    Cancel(CancelCause),
    /// The run's deadline passed before it ended.
    Deadline(DeadlineCause),
}

/// The failure code of a superseded attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptFailureCode {
    BuiltIn(BuiltInCode),
    DeclaredError(DeclaredErrorCode),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskRunEvent {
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
        code: AttemptFailureCode,
    },
}

/// How a signal was accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalDelivery {
    /// A waiting step of the run took the signal.
    Delivered,
    /// The run keeps the signal in its buffer.
    Buffered,
}

/// The kind of an inbox item that was dropped as a duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxItemKind {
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
pub enum CommandIssuerFacts {
    Operator,
    TaskRun { task_run: Uuid },
    DurableRun { workflow_run: Uuid, step: i32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandFacts {
    pub command_id: Uuid,
    pub issued_by: CommandIssuerFacts,
}

/// The facts of a wake-up end that the data of a kind 7 event holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpEndFacts {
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

/// The reason of an end request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndRequestReason {
    /// The reason that the request gave.
    Given(String),
    /// The value codec of the app erased the stored payload of the request.
    /// Only the history reads that payload: the feed holds the reason in the
    /// record of its event.
    Erased,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkflowRunEvent {
    Started {
        run: Uuid,
        workflow_name: String,
        workflow_version: u16,
        origin: RunOrigin,
    },
    SignalAccepted {
        run: Uuid,
        signal: String,
        delivery: SignalDelivery,
    },
    /// The end request of a durable function run: the signal of the reserved
    /// name, with its reason.
    EndRequested {
        run: Uuid,
        window_ends_at: DateTime<Utc>,
        reason: EndRequestReason,
    },
    SignalConsumed {
        run: Uuid,
        signal: String,
        signal_seq: i64,
        step: u32,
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
        state: perennial_core_model::catalog::WorkflowRunStateCode,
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
        step: Option<u32>,
        hook: u16,
        cause: HookNotStartedCause,
    },
    StepRecorded {
        run: Uuid,
        event_seq: i64,
        step: u32,
        kind: WorkflowStepKind,
        /// The state that the step has after the change.
        state: WorkflowStepState,
    },
    ChildStepKeptRunning {
        run: Uuid,
        event_seq: i64,
        step: u32,
        child: Uuid,
    },
    SignalNotConsumedAtEnd {
        run: Uuid,
        event_seq: i64,
        signal: String,
    },
    DuplicateInboxItemDropped {
        run: Uuid,
        item_kind: InboxItemKind,
    },
    VersionMoved {
        run: Uuid,
        event_seq: i64,
        version: u16,
    },
    VersionMoveRefused {
        run: Uuid,
        event_seq: i64,
        version: u16,
        /// The difference that refused the move, in words made from its code
        /// and its ids (a step number, a signal name): no user text.
        detail: String,
    },
}

/// The mode of the shared child process that died.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncidentExecutionMode {
    SharedAsync,
    SharedThread,
}

/// The suspects of one incident that share a definition: the task runs of a
/// task name, or the workflow runs of a workflow name with its version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SuspectGroup {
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
    pub fn count(&self) -> u32 {
        match self {
            Self::TaskRuns { count, .. } | Self::WorkflowRuns { count, .. } => *count,
        }
    }
}

/// The suspects of an incident: the groups, or the named absence after the
/// incident row was swept (the only field of the feed that a retention sweep
/// removes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IncidentSuspects {
    Groups(Vec<SuspectGroup>),
    DroppedByRetention,
}

/// A shared child process died without a known culprit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildProcessIncident {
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
pub enum FireRefusalCode {
    IdRangeClosed,
    RunLimitFull,
    QueueNotServedForTaskMode,
    ValueOverRegisteredLimit,
    FireTimeTakenByAnotherRun,
    LimitKeyInvalid,
    StoredInputUnreadable,
    TargetIsNotAQueuedTask,
}

/// A schedule fire time that made no run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFireRefused {
    pub schedule: String,
    pub fire_time: DateTime<Utc>,
    pub code: FireRefusalCode,
    pub refused_at: DateTime<Utc>,
    pub skipped_before: u32,
}

/// What changed where the attempts of a task run, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskPlacementChange {
    /// Each attempt runs alone now, because of this run.
    CrashedAlone {
        task_run_id: Uuid,
    },
    BlockedEventLoop {
        task_run_id: Uuid,
    },
    Stuck {
        task_run_id: Uuid,
    },
    /// Each attempt runs alone now: this run was alone in a fresh child
    /// process, and the process passed its memory limit.
    PassedMemoryLimitAlone {
        task_run_id: Uuid,
    },
    /// Each attempt runs alone now, by an operator.
    SetAloneByOperator {
        reason: String,
    },
    /// The attempts share a process again after runs alone without a crash.
    RanWithoutCrash,
    /// The attempts share a process again, by an operator.
    SharedAgainByOperator {
        reason: String,
    },
}

/// The attempts of a task began to run alone, or share a process again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskPlacementChanged {
    pub task: String,
    pub change: TaskPlacementChange,
    pub changed_at: DateTime<Utc>,
}

/// The definition that a held call names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeldCallDefinition {
    Task {
        name: String,
    },
    Workflow {
        name: String,
        version: u16,
    },
    /// A signal: its run ref names the workflow, without the version.
    WorkflowOfAnyVersion {
        name: String,
    },
    /// No registry row has the name (and the version) of the call.
    NotRegistered {
        name: String,
    },
    /// The call holds a run ref made from an id.
    NotNamed,
    /// The stored call does not read.
    NotReadable,
}

/// A held call that its apply refused. Its caller's transaction committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldCallRefused {
    /// The id of the call.
    pub call: Uuid,
    pub verb: HeldCallVerbNotice,
    pub run: HeldCallRunNotice,
    pub definition: HeldCallDefinition,
    /// The refused item of a batch, from 0. `None`: the whole call.
    pub item: Option<u32>,
    pub refusal: HeldCallRefusalNotice,
    pub refused_at: DateTime<Utc>,
}
