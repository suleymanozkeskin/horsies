//! The closed types of the feed event on the handler wire: the mirror of
//! the typed feed event family (`feed::event`) in the forms of the event
//! contract.
//!
//! A value of the family holds ids, names, codes, numbers and times. A
//! declared error is its code only. The one fact that retention sweeps is the
//! suspect list of an incident (`IncidentSuspectsNotice::DroppedByRetention`).
//! The wire form of each type is as [`super::schema`] gives: a choice is its
//! value's text; a variant type is `[tag, field, ...]`.
//!
//! Pure: no I/O.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::schema::{
    wire_text, wire_whole_number, BoundedList, CodeUnion, DecodeCause, DecodeRefusal,
    EncodeRefusal, EventValue, ValueForm, WireValue,
};
use crate::catalog::{
    BuiltInCode, CallForms, CancelCause, CatalogMember, ChildProcessExitKind, CodeCatalog,
    DeadlineCause, DeployCode, EnumValues, InvalidCallCode, QuarantineReason, RunEndKind,
    SeatEndCode, TerminalStates, WakeUpEndCode, WorkflowCommand, WorkflowFailureCause,
    WorkflowRunStateCode, WorkflowStateChangeCause,
};
use crate::core::bounded_values::BoundedText;
use crate::core::config::bounded::BoundedU32;
use crate::core::defaults::INCIDENT_SUSPECTS_MAXIMUM;
use crate::core::task::error::ERROR_CODE_TEXT_MAX_BYTES;
use crate::core::worker_bounds::{MAX_IDS_PER_INCIDENT_GROUP, MAX_INCIDENT_SUSPECTS};

/// The most characters of a task, workflow, schedule or signal name: the
/// bound of the registered name columns.
pub const MAX_EVENT_NAME_CHARS: usize = 255;

/// The most characters of the code of a declared error that an event
/// carries: the bound of an error code text ([`ERROR_CODE_TEXT_MAX_BYTES`]).
/// A code is ASCII, so a code has as many characters as bytes, and every
/// registered code fits.
pub const MAX_EVENT_DECLARED_CODE_CHARS: usize = ERROR_CODE_TEXT_MAX_BYTES;

/// The most run ids that one suspect group of an incident names: the bound
/// of the run ids of a group in the stored incident row.
pub const MAX_EVENT_SUSPECT_RUNS: usize = MAX_IDS_PER_INCIDENT_GROUP;

/// The bytes of the wire form of a run id: the hyphenated text and its two
/// quotes.
const RUN_ID_WIRE_BYTES: usize = 38;

/// The most bytes of the wire form of a list of [`MAX_EVENT_SUSPECT_RUNS`] run
/// ids: the brackets, the ids and the commas between them.
pub const MAX_EVENT_SUSPECT_RUNS_WIRE_BYTES: usize =
    2 + MAX_EVENT_SUSPECT_RUNS * RUN_ID_WIRE_BYTES + (MAX_EVENT_SUSPECT_RUNS - 1);

/// The most groups of the suspects of one incident: each group holds one
/// suspect or more, and an incident row has at most [`MAX_INCIDENT_SUSPECTS`]
/// suspects.
pub const MAX_EVENT_SUSPECT_GROUPS: usize = MAX_INCIDENT_SUSPECTS;

/// The most bytes of the wire form of the suspect groups of one incident:
/// the cap of the stored suspect payload ([`INCIDENT_SUSPECTS_MAXIMUM`]).
/// The wire form of a group holds the facts of the stored group and none of
/// its field names, so the wire form of the groups of a stored incident is
/// never larger than its stored payload.
pub const MAX_EVENT_SUSPECT_GROUPS_WIRE_BYTES: usize = INCIDENT_SUSPECTS_MAXIMUM;

/// The most characters of an operator reason: the bound of the feed reason
/// (1,024 bytes; a character has at least one byte).
pub const MAX_EVENT_REASON_CHARS: usize = 1_024;

/// The most characters of the detail of a refused version move: fixed words,
/// a step number or a signal name of at most [`MAX_EVENT_NAME_CHARS`]
/// characters.
pub const MAX_EVENT_MOVE_DETAIL_CHARS: usize = 512;

/// The largest step number: a Postgres `integer`.
pub const MAX_EVENT_STEP: u32 = i32::MAX as u32;

/// The largest hook number. The store keeps a hook as a `smallint` counted
/// from 0, and a hook number counts from 1.
pub const MAX_EVENT_HOOK: u32 = u16::MAX as u32 + 1;

/// The name of a task, workflow, schedule or signal.
pub type NoticeName = BoundedText<MAX_EVENT_NAME_CHARS>;

/// The run ids of one suspect group.
pub type SuspectRunIds =
    BoundedList<Uuid, MAX_EVENT_SUSPECT_RUNS, MAX_EVENT_SUSPECT_RUNS_WIRE_BYTES>;

/// The suspect groups of one incident.
pub type SuspectGroupList =
    BoundedList<SuspectGroupNotice, MAX_EVENT_SUSPECT_GROUPS, MAX_EVENT_SUSPECT_GROUPS_WIRE_BYTES>;

/// The code of a declared error. The data of the error is never in an event.
pub type DeclaredCodeText = BoundedText<MAX_EVENT_DECLARED_CODE_CHARS>;

/// The detail of a refused version move, in words made from closed ids.
pub type MoveDetailText = BoundedText<MAX_EVENT_MOVE_DETAIL_CHARS>;

/// The reason of an operator command or of an end request.
pub type ReasonText = BoundedText<MAX_EVENT_REASON_CHARS>;

/// The number of a step, from 1 (`step_seq`: both graph runs and durable
/// function runs count their steps from 1).
pub type StepNumber = BoundedU32<1, MAX_EVENT_STEP>;

/// The number of a hook, from 1. The store counts hooks from 0.
pub type HookNumber = BoundedU32<1, MAX_EVENT_HOOK>;

/// The number of a version, a hook or another count that the feed holds in
/// a `smallint`.
pub type SmallNumber = BoundedU32<0, { u16::MAX as u32 }>;

/// A count that the feed holds in an `integer` of 32 bits, from 0.
pub type CountNumber = BoundedU32<0, { u32::MAX }>;

macro_rules! whole_number_value {
    ($type:ty, $name:literal) => {
        impl EventValue for $type {
            const FORM: ValueForm = ValueForm::WholeNumber {
                min: <$type>::MIN as i64,
                max: <$type>::MAX as i64,
            };

            fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
                Ok(WireValue::from(*self))
            }

            fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
                let number = wire_whole_number(wire)?;
                <$type>::try_from(number).map_err(|_outside| {
                    DecodeRefusal::new(DecodeCause::OutOfRange {
                        min: i128::from(<$type>::MIN),
                        max: i128::from(<$type>::MAX),
                    })
                })
            }
        }
    };
}

whole_number_value!(i64, "i64");
whole_number_value!(i32, "i32");

/// A closed catalog enum whose wire value is its code text. The contract
/// lists its members ([`ValueForm::Codes`]), built at compile time from the
/// `ALL` and `as_str` of the enum; the decoder refuses a text that is no
/// member.
macro_rules! catalog_code_value {
    ($($type:ident),+ $(,)?) => {$(
        impl EventValue for $type {
            const FORM: ValueForm = {
                const COUNT: usize = <$type>::ALL.len();
                static MEMBERS: [CatalogMember; COUNT] = {
                    let mut members = [CatalogMember {
                        name: "",
                        value: "",
                        doc: "",
                        forms: CallForms::AnyForm,
                        remedy: "",
                    }; COUNT];
                    let mut index = 0;
                    while index < COUNT {
                        let code = <$type>::ALL[index].as_str();
                        members[index] = CatalogMember {
                            name: code,
                            value: code,
                            doc: "",
                            forms: CallForms::AnyForm,
                            remedy: "",
                        };
                        index += 1;
                    }
                    members
                };
                static CATALOG: CodeCatalog = CodeCatalog {
                    module: "catalog",
                    type_name: stringify!($type),
                    values: EnumValues::EqualText,
                    doc: concat!("The members of ", stringify!($type), "."),
                    members: &MEMBERS,
                    terminal_states: TerminalStates::NotALifecycle,
                };
                static UNION: CodeUnion = CodeUnion {
                    alias_name: stringify!($type),
                    doc: concat!("A member of ", stringify!($type), "."),
                    catalogs: std::slice::from_ref(&CATALOG),
                };
                ValueForm::Codes(&UNION)
            };

            fn to_wire(&self) -> Result<WireValue, EncodeRefusal> {
                Ok(WireValue::String(self.as_str().to_owned()))
            }

            fn from_wire(wire: &WireValue) -> Result<Self, DecodeRefusal> {
                let text = wire_text(wire)?;
                <$type>::from_str_code(text)
                    .ok_or_else(|| DecodeRefusal::unknown_name(stringify!($type), text))
            }
        }
    )+};
}

catalog_code_value!(
    BuiltInCode,
    CancelCause,
    ChildProcessExitKind,
    DeadlineCause,
    DeployCode,
    InvalidCallCode,
    QuarantineReason,
    RunEndKind,
    SeatEndCode,
    WakeUpEndCode,
    WorkflowCommand,
    WorkflowFailureCause,
    WorkflowRunStateCode,
    WorkflowStateChangeCause,
);

/// A value that may be absent: the absence is a named variant.
macro_rules! optional_value {
    ($name:ident, $inner:ty, $doc:literal, $absent_doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
        pub enum $name {
            #[doc = $absent_doc]
            Absent,
            /// The value.
            Present { value: $inner },
        }
    };
}

optional_value!(
    OptionalStep,
    StepNumber,
    "A step that may be none: the end of a run has no step.",
    "No step: the event is about the end of the run."
);
optional_value!(
    OptionalExitKind,
    ChildProcessExitKind,
    "The exit of a child process, when the wake-up ended with one.",
    "The wake-up ended with no exit of its child process."
);
optional_value!(
    OptionalCount,
    i32,
    "A whole number that may be absent.",
    "No number."
);
optional_value!(
    OptionalReason,
    ReasonText,
    "The reason of an operator command, when it has one.",
    "The command has no reason."
);

optional_value!(
    OptionalItem,
    CountNumber,
    "The item of a batch that a refusal names, from 0.",
    "The refusal is of the whole call."
);

/// The reason of an end request.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum EndRequestReasonNotice {
    /// The reason that the request gave.
    Given { value: ReasonText },
    /// The value codec of the app erased the reason with the key of the run.
    Erased,
}

/// A typed run id: a task run or a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum RunRefNotice {
    /// A task run id.
    Task { id: Uuid },
    /// A workflow run id.
    Workflow { id: Uuid },
}

/// What made a run.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum OriginNotice {
    /// A caller outside every run sent or started it.
    SentByCaller,
    /// A schedule fired it.
    ScheduledFire {
        schedule: NoticeName,
        fire_time: DateTime<Utc>,
    },
    /// The code of a run sent or started it.
    SentByRun {
        run: RunRefNotice,
        step: OptionalStep,
    },
    /// A rerun of `source`.
    RerunOf { source: RunRefNotice },
    /// An end hook of `run`; the step is none for the end of the run.
    EndHookOf { run: Uuid, step: OptionalStep },
}

/// The verb of a held call. A keyed call has the verb of its unkeyed form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum HeldCallVerbNotice {
    Send,
    SendBatch,
    Start,
    StartBatch,
    Signal,
    SignalOrStart,
    Rerun,
}

/// The run of a held call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum HeldCallRunNotice {
    /// The run that the call would have made, or the run that a signal was sent
    /// to.
    Run { run: RunRefNotice },
    /// The call is a batch: its runs are in the call.
    RunsOfBatch,
    /// The stored signal does not read, so its run is not known.
    NotReadable,
}

/// What changed where the attempts of a task run, and why.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum TaskPlacementChangeNotice {
    /// Each attempt runs alone now: this run was alone in a fresh child process,
    /// and the process died.
    CrashedAlone { run: Uuid },
    /// Each attempt runs alone now: this run held the event loop of its child
    /// process.
    BlockedEventLoop { run: Uuid },
    /// Each attempt runs alone now: the body of this run did not stop.
    Stuck { run: Uuid },
    /// Each attempt runs alone now: this run was alone in a fresh child
    /// process, and the process passed its memory limit.
    PassedMemoryLimitAlone { run: Uuid },
    /// Each attempt runs alone now, by an operator.
    SetAloneByOperator { reason: ReasonText },
    /// The attempts share a process again: 100 of them in sequence ran alone
    /// without a crash.
    RanWithoutCrash,
    /// The attempts share a process again, by an operator.
    SharedAgainByOperator { reason: ReasonText },
}

/// The definition that a held call names.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum HeldCallDefinitionNotice {
    /// A registered task.
    Task { name: NoticeName },
    /// A registered workflow version.
    Workflow {
        name: NoticeName,
        version: SmallNumber,
    },
    /// The workflow of a signal: its run ref does not name the version.
    WorkflowOfAnyVersion { name: NoticeName },
    /// No registered definition has this name (and version).
    NotRegistered { name: NoticeName },
    /// The call holds a run ref made from an id, which names no definition.
    NotNamed,
    /// The stored call does not read.
    NotReadable,
}

/// Why the apply refused a held call, for a refusal that is no deployment or
/// invalid-call code. A value has the text of the reason that `call_answer`
/// gives, except the last two: `call_answer` reports those as a defect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum HeldCallReasonNotice {
    KeyConflict,
    RunLimitFull,
    IdRangeClosed,
    ValueErased,
    RerunRefusedSourceCompleted,
    RerunRefusedSourceNotEnded,
    RerunSourceIsChild,
    RunNotFound,
    RunDroppedByRetention,
    RunDroppedOutsideRetention,
    RunNotFoundMayStillCommit,
    RunOfAnotherDefinition,
    RunAlreadyEnded,
    SignalRefusedWorkflowRunEnding,
    SignalBufferFull,
    SignalDedupKeyConflict,
    KeyRunEnding,
    KeyRunEndedInsideWindow,
    KeyRunEndedKeyKeptForever,
    /// Another run has the pre-assigned run id.
    RunIdTaken,
    /// The stored call does not read.
    CallNotReadable,
}

/// The refusal of a held call at its apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum HeldCallRefusalNotice {
    /// A refusal with a reason of its own.
    Reason { code: HeldCallReasonNotice },
    /// The deployment refuses the call (`ApplyRefused`).
    Deploy { code: DeployCode },
    /// The call is not valid (`ApplyRefused`).
    InvalidCall { code: InvalidCallCode },
}

/// The code of a declared error: the code only, never its data.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum FailureNotice {
    /// A code that Perennial wrote.
    BuiltIn { code: BuiltInCode },
    /// A code that the task declared.
    DeclaredError { code: DeclaredCodeText },
}

/// Why a task run ended, by its end kind.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum TaskEndCauseNotice {
    /// The run completed: no cause.
    NoCause,
    /// A code that Perennial wrote.
    BuiltIn { code: BuiltInCode },
    /// A cancel.
    Cancel { cause: CancelCause },
    /// An attempt that a stop request reached ended at it.
    StoppedAtStopRequest,
    /// The deadline passed.
    Deadline { cause: DeadlineCause },
    /// The task declared an error; the event holds its code only.
    DeclaredError { code: DeclaredCodeText },
}

/// Why a workflow run ended. A failure with an error code of the run's code
/// holds the code only, never its data or its message.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum WorkflowEndCauseNotice {
    /// The run completed: no cause.
    NoCause,
    /// The run failed with a code that Perennial wrote.
    BuiltIn { code: BuiltInCode },
    /// The run failed with a code that its code declared.
    DeclaredError { code: DeclaredCodeText },
    /// The run failed with a workflow failure cause.
    WorkflowFailure { cause: WorkflowFailureCause },
    /// The run ended cancelled.
    Cancel { cause: CancelCause },
    /// The run's deadline passed before it ended.
    Deadline { cause: DeadlineCause },
}

/// How a signal was accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum SignalDeliveryNotice {
    /// A waiting step of the run took the signal.
    Delivered,
    /// The run keeps the signal in its buffer.
    Buffered,
}

/// The kind of an inbox item that was dropped as a duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum InboxItemNotice {
    StepEnded,
    SignalArrived,
    ChildEnded,
    Command,
    OtherRunChanged,
    ReplyArrived,
}

/// The state of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum StepStateNotice {
    Pending,
    Ready,
    Started,
    Succeeded,
    Failed,
    Skipped,
    Cancelled,
    KeptRunning,
}

/// The kind of a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum StepKindNotice {
    QueuedTask,
    InlineTask,
    DatabaseTask,
    ChildWorkflow,
    Sleep,
    SignalWait,
    RecordedCommand,
    PublishedValue,
    RecordedValue,
    SignalReply,
    RecordedRead,
    SignalOrStart,
    WaitForFirst,
    WaitForAll,
    StopSteps,
    Signal,
    Join,
    Send,
    Start,
}

/// Why an end hook started no run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum HookNotStartedNotice {
    /// A workflow target whose run would be deeper than the tree depth bound.
    DepthLimitReached,
    /// A target whose `REFUSE` run limit had no free place for the key.
    RunLimitFull,
    /// A task target that only a wake-up runs.
    TargetIsNotAQueuedTask,
}

/// The mode of the shared child process that died.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum IncidentModeNotice {
    SharedAsync,
    SharedThread,
}

/// The suspects of one incident that share a definition.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum SuspectGroupNotice {
    /// The suspect task runs of one task name.
    TaskRuns {
        name: NoticeName,
        /// The suspects of the group, those that the incident row kept and
        /// those that it did not.
        count: CountNumber,
        /// The suspects of the group that were suspects of an earlier
        /// incident.
        already_suspects: CountNumber,
        /// The runs that the incident row kept: fewer than `count` when the
        /// row kept a sample.
        runs: SuspectRunIds,
    },
    /// The suspect workflow runs of one workflow version.
    WorkflowRuns {
        name: NoticeName,
        version: SmallNumber,
        /// The suspects of the group, those that the incident row kept and
        /// those that it did not.
        count: CountNumber,
        /// The suspects of the group that were suspects of an earlier
        /// incident.
        already_suspects: CountNumber,
        /// The runs that the incident row kept: fewer than `count` when the
        /// row kept a sample.
        runs: SuspectRunIds,
    },
}

/// The suspects of an incident: the groups, or the named absence after the
/// incident row was swept.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum IncidentSuspectsNotice {
    /// The groups of the suspects.
    Groups { groups: SuspectGroupList },
    /// The incident row was swept with its retention range.
    DroppedByRetention,
}

/// Why a fire time made no run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum FireRefusalNotice {
    IdRangeClosed,
    RunLimitFull,
    QueueNotServedForTaskMode,
    ValueOverRegisteredLimit,
    FireTimeTakenByAnotherRun,
    LimitKeyInvalid,
    StoredInputUnreadable,
    TargetIsNotAQueuedTask,
}

/// Who issued a command.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum CommandIssuerNotice {
    /// An operator.
    Operator,
    /// A task run.
    TaskRun { task_run: Uuid },
    /// A step of a durable function.
    DurableRun { workflow_run: Uuid, step: i32 },
}

/// The ids of a command event.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum CommandNotice {
    /// The event carries no command facts.
    NoCommand,
    /// The command and its issuer.
    Command {
        command_id: Uuid,
        issued_by: CommandIssuerNotice,
    },
}

/// An event of a task run.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum TaskRunNotice {
    /// The run was sent.
    Sent {
        run: Uuid,
        task_name: NoticeName,
        origin: OriginNotice,
    },
    /// The run ended.
    Ended {
        run: Uuid,
        end: RunEndKind,
        cause: TaskEndCauseNotice,
    },
    /// An attempt ended and a later attempt took its place.
    AttemptSuperseded {
        run: Uuid,
        attempt: SmallNumber,
        ended_how: SeatEndCode,
        code: FailureNotice,
    },
}

/// An event of a workflow run.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum WorkflowRunNotice {
    /// The run started.
    Started {
        run: Uuid,
        workflow_name: NoticeName,
        workflow_version: SmallNumber,
        origin: OriginNotice,
    },
    /// A signal was accepted.
    SignalAccepted {
        run: Uuid,
        signal: NoticeName,
        delivery: SignalDeliveryNotice,
    },
    /// The end request of a durable function run.
    EndRequested {
        run: Uuid,
        window_ends_at: DateTime<Utc>,
        reason: EndRequestReasonNotice,
    },
    /// A step took a signal.
    SignalConsumed {
        run: Uuid,
        signal: NoticeName,
        signal_seq: i64,
        step: StepNumber,
    },
    /// A wake-up ended.
    WakeUpEnded {
        run: Uuid,
        generation: i64,
        began_at: DateTime<Utc>,
        ended_at: DateTime<Utc>,
        worker_id: i32,
        steps_recorded: i32,
        ended_how: WakeUpEndCode,
        exit_kind: OptionalExitKind,
        exit_value: OptionalCount,
    },
    /// The run ended.
    Ended {
        run: Uuid,
        event_seq: i64,
        end: RunEndKind,
        cause: WorkflowEndCauseNotice,
        command: CommandNotice,
        reason: OptionalReason,
    },
    /// The run changed its state.
    StateChanged {
        run: Uuid,
        event_seq: i64,
        cause: WorkflowStateChangeCause,
        state: WorkflowRunStateCode,
        command: CommandNotice,
        reason: OptionalReason,
    },
    /// The engine quarantined the run. The event holds no exception text.
    Quarantined {
        run: Uuid,
        quarantine_seq: i64,
        reason: QuarantineReason,
        since: DateTime<Utc>,
    },
    /// A command was applied to the run.
    CommandApplied {
        run: Uuid,
        event_seq: i64,
        /// The command of the workflow run that the event records. The event
        /// records a command that changed no state.
        action: WorkflowCommand,
        command: CommandNotice,
        reason: OptionalReason,
    },
    /// An end hook started no run.
    EndHookNotStarted {
        run: Uuid,
        step: OptionalStep,
        hook: HookNumber,
        cause: HookNotStartedNotice,
    },
    /// A step recorded its outcome.
    StepRecorded {
        run: Uuid,
        event_seq: i64,
        step: StepNumber,
        kind: StepKindNotice,
        /// The state that the step has after the change.
        state: StepStateNotice,
    },
    /// The parent run ended and the child step kept running.
    ChildStepKeptRunning {
        run: Uuid,
        event_seq: i64,
        step: StepNumber,
        child: Uuid,
    },
    /// A signal was left in the buffer at the end of the run.
    SignalNotConsumedAtEnd {
        run: Uuid,
        event_seq: i64,
        signal: NoticeName,
    },
    /// An inbox item was dropped as a duplicate.
    DuplicateInboxItemDropped {
        run: Uuid,
        item_kind: InboxItemNotice,
    },
    /// The run moved to another version.
    VersionMoved {
        run: Uuid,
        event_seq: i64,
        version: SmallNumber,
    },
    /// The move of the run to another version was refused.
    VersionMoveRefused {
        run: Uuid,
        event_seq: i64,
        version: SmallNumber,
        detail: MoveDetailText,
    },
}

/// An event of the feed, in the forms of the event contract. A handler of
/// the worker gets the event that a transaction of this worker committed;
/// the feed read gives the same event.
#[derive(Debug, Clone, PartialEq, Eq, perennial_core_derive::EventSchema)]
pub enum FeedEventNotice {
    /// An event of a task run.
    TaskRun { event: TaskRunNotice },
    /// An event of a workflow run.
    WorkflowRun { event: WorkflowRunNotice },
    /// A shared child process died without a known culprit.
    ChildProcessIncident {
        incident_id: i64,
        at: DateTime<Utc>,
        execution_mode: IncidentModeNotice,
        exit_kind: ChildProcessExitKind,
        worker_id: i32,
        exit_value: OptionalCount,
        suspect_count: SmallNumber,
        suspects: IncidentSuspectsNotice,
    },
    /// A schedule fire time that made no run.
    ScheduleFireRefused {
        schedule: NoticeName,
        fire_time: DateTime<Utc>,
        code: FireRefusalNotice,
        refused_at: DateTime<Utc>,
        skipped_before: CountNumber,
    },
    /// The apply of a held call refused it. The transaction of the caller
    /// committed, and nothing of the call was written.
    HeldCallRefused {
        /// The id of the call: the run id that a send, a start or a rerun
        /// pre-assigned, or the id of the signal or of the batch.
        call: Uuid,
        verb: HeldCallVerbNotice,
        run: HeldCallRunNotice,
        definition: HeldCallDefinitionNotice,
        item: OptionalItem,
        refusal: HeldCallRefusalNotice,
        refused_at: DateTime<Utc>,
    },
    /// The attempts of a task began to run alone, or share a process again.
    TaskPlacementChanged {
        task: NoticeName,
        change: TaskPlacementChangeNotice,
        changed_at: DateTime<Utc>,
    },
}
