//! Run ids, run refs, run states, facts, answers of reads, and run events.
//!
//! A run is named by a ref. A ref holds no client and does no I/O. A task run, a durable-function run and a graph run
//! have three ref types, so a call that only one kind takes (`request_end`, `wait_output`) refuses the others at build
//! time. `of_id` makes a ref from the id alone: no definition check, values left encoded. A closed family of facts
//! with different data per member is one enum with a variant per member (an origin, an attempt end, a fire, a run
//! event).

use std::fmt;
use std::marker::PhantomData;
use std::str::FromStr;

use crate::definitions::{BuiltInCode, ExecutionKind, NoError, WhenFull};
use crate::outcomes::StepError;
use crate::reasons::{
    CancelCause, ChangeOfTaskEndReason, ChangeOfWorkflowEndReason, ChildStepEndReason, DeadlineCause,
    DurableStepEndHooksReadReason, DurableStepReadReason, EndReason, GraphChildStepEndReason, GraphEndReason,
    GraphNodeEndReason, GraphStepEndHooksReadReason, GraphStepReadReason, GraphStepsReadReason, InvalidCall,
    NoWaitTaskCancelReason, NoWaitWorkflowCommandReason, NodeEndReason, ReadReason, Reason, RecordedTaskCancelReason,
    RecordedWorkflowCommandReason, RepeatTaskRerunReason, RepeatWorkflowRerunReason, RunId, TaskCancelReason,
    TaskRerunReason, TransactionTaskRerunReason, TransactionWorkflowRerunReason, WorkflowCommandReason,
    WorkflowRerunReason,
};
use crate::sealed::Sealed;

/// An instant (UTC).
pub type Timestamp = chrono::DateTime<chrono::Utc>;

macro_rules! opaque_id {
    ($($(#[$doc:meta])* $name:ident;)*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub struct $name {
            text: String,
        }
        impl FromStr for $name {
            type Err = InvalidCall;
            /// Refuses `TextFormMalformed`, `TextOfAnotherKind` or `TextFromNewerFormat`.
            fn from_str(text: &str) -> Result<$name, InvalidCall> {
                unimplemented!("API v10 design crate")
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.text)
            }
        }
        impl serde::Serialize for $name {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
        impl<'de> serde::Deserialize<'de> for $name {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
    )*};
}

// v10 decision: an id has one text form: `Display` writes it, `FromStr` reads it (v9 `to_text` and `parse`).
opaque_id! {
    /// The id of a task run. Opaque.
    TaskRunId;
    /// The id of a workflow run (a graph run or a durable-function run). Opaque.
    WorkflowRunId;
    /// The id of one quarantine of a run. A quarantine id never becomes current again.
    QuarantineId;
    /// The id of a worker.
    WorkerId;
    /// A token of one seen change of a state or a published value; a later wait gives the next change after it.
    ChangeToken;
    /// The cursor of the next page of a list.
    PageCursor;
}

/// The position of one event in the event feed: the user never builds or reads it, only saves it and passes it back.
/// Positions order the events of the feed, one position per event.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FeedPosition {
    text: String,
}

impl FromStr for FeedPosition {
    type Err = InvalidCall;
    fn from_str(text: &str) -> Result<FeedPosition, InvalidCall> {
        unimplemented!("API v10 design crate")
    }
}

impl fmt::Display for FeedPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

/// A stored value left encoded (a read through a ref made by `of_id`, or a parsed stored call).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedValue {
    pub text: String,
    pub size_bytes: u64,
}

impl serde::Serialize for EncodedValue {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
impl<'de> serde::Deserialize<'de> for EncodedValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}

/// A declared error left encoded: its code and its data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedError {
    pub code: String,
    pub data: EncodedValue,
}

impl serde::Serialize for EncodedError {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
impl<'de> serde::Deserialize<'de> for EncodedError {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Run refs
// ---------------------------------------------------------------------------------------------------------------------

/// A run ref as the target of a call: what each call answers for its run kind. Implemented by [`TaskRunRef`],
/// [`DurableRunRef`] and [`GraphRunRef`] only.
pub trait RunRef: Sealed + Clone + fmt::Debug {
    type Id: fmt::Display + fmt::Debug + Clone;
    type Input;
    type Output;
    /// The declared errors of the run ([`NoError`] for a graph).
    type Error;
    /// The reasons of `NotCompleted` when the run is waited for, or is a child of a durable function.
    type EndReason;
    /// The reasons of `NotCompleted` when the run is a node of a graph.
    type NodeEndReason;
    type StateCode: Copy + fmt::Debug;
    type State;
    /// How a cancel treats running work: [`CancelScope`] for a task run, [`RunningSteps`] for a workflow run.
    type CancelHow;
    /// The reasons of a `cancel` of the client.
    type CancelReason: Reason;
    /// The reasons of a `cancel` of a task body's no-wait app.
    type NoWaitCancelReason: Reason;
    /// The reasons of a `cancel` of a durable body (recorded).
    type RecordedCancelReason: Reason;
    /// The reasons of `NotRerun`: `TaskRerunReason` or `WorkflowRerunReason`.
    type RerunReason: Reason;
    /// The reasons of `NotRerun` of a `repeat` of a lost rerun.
    type RepeatRerunReason: Reason;
    /// The reasons of an unkeyed rerun in a caller transaction (written in it).
    type TransactionRerunReason: Reason;
    /// The reasons of `ChangeOf::end` of this run (a task run can run inside a wake-up).
    type ChangeOfEndReason: Reason;
    /// The outcome of this run as a step of a workflow run, as `app.step` reads it.
    type StepOutcome;
    fn id(&self) -> &Self::Id;
}

/// A workflow run ref: a durable-function run or a graph run. Signals, `pause`, `resume`, `unblock`, `fail`, the
/// state waits and the step reads take both.
pub trait WorkflowRef: RunRef<Id = WorkflowRunId, StateCode = WorkflowRunStateCode, State = WorkflowRunState> {
    /// The reasons of `steps`: a graph run adds `GraphNotBuiltYet`.
    type StepsReadReason: Reason;
    /// The reasons of `step`: a step number of a durable function, a node of a graph.
    type StepReadReason: Reason;
    /// The reasons of `step_end_hooks`.
    type StepEndHooksReadReason: Reason;
    /// How a step read names a step: a 1-based step number (a durable function, at most 2,147,483,647) or a node id
    /// (a graph).
    // v10 decision (lead 2026-12-16 (10)): a step read takes the address of its form, so a node id on a
    // durable-function run (v9: `NodeIdOnDurableFunctionRun`) does not compile.
    type Step;
}

/// A task run of one task: its id and the types of its input, value and declared errors.
pub struct TaskRunRef<In, T, E> {
    id: TaskRunId,
    task_name: String,
    types: PhantomData<fn() -> (In, T, E)>,
}

/// A run of one durable function.
pub struct DurableRunRef<In, T, E> {
    id: WorkflowRunId,
    workflow_name: String,
    workflow_version: u16,
    types: PhantomData<fn() -> (In, T, E)>,
}

/// A run of one graph. A graph declares no error.
pub struct GraphRunRef<In, T> {
    id: WorkflowRunId,
    workflow_name: String,
    workflow_version: u16,
    types: PhantomData<fn() -> (In, T)>,
}

macro_rules! ref_common {
    ($name:ident < $($param:ident),* >, $id:ty) => {
        impl<$($param),*> $name<$($param),*> {
            pub fn id(&self) -> &$id {
                &self.id
            }
        }
        impl<$($param),*> Clone for $name<$($param),*> {
            fn clone(&self) -> Self {
                unimplemented!("API v10 design crate")
            }
        }
        impl<$($param),*> fmt::Debug for $name<$($param),*> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.id)
            }
        }
        impl<$($param),*> Sealed for $name<$($param),*> {}
        impl<$($param),*> serde::Serialize for $name<$($param),*> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
        impl<'de, $($param),*> serde::Deserialize<'de> for $name<$($param),*> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
    };
}

ref_common!(TaskRunRef<In, T, E>, TaskRunId);
ref_common!(DurableRunRef<In, T, E>, WorkflowRunId);
ref_common!(GraphRunRef<In, T>, WorkflowRunId);

impl<In, T, E> TaskRunRef<In, T, E> {
    pub fn task_name(&self) -> &str {
        &self.task_name
    }
}

impl TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
    /// A ref from the id alone: no definition check, values left encoded.
    pub fn of_id(id: TaskRunId) -> TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
        unimplemented!("API v10 design crate")
    }
}

impl<In, T, E> DurableRunRef<In, T, E> {
    pub fn workflow_name(&self) -> &str {
        &self.workflow_name
    }
    pub fn workflow_version(&self) -> u16 {
        self.workflow_version
    }
}

impl<In, T> GraphRunRef<In, T> {
    pub fn workflow_name(&self) -> &str {
        &self.workflow_name
    }
    pub fn workflow_version(&self) -> u16 {
        self.workflow_version
    }
}

// v10 decision: a ref by id names the form it expects; a call through a ref of the wrong form answers
// `RunOfAnotherDefinition` (its `found` names the workflow).
impl DurableRunRef<EncodedValue, EncodedValue, EncodedError> {
    /// A ref from the id alone, for a durable-function run: no definition check, values left encoded.
    pub fn of_id(id: WorkflowRunId) -> DurableRunRef<EncodedValue, EncodedValue, EncodedError> {
        unimplemented!("API v10 design crate")
    }
}

impl GraphRunRef<EncodedValue, EncodedValue> {
    /// A ref from the id alone, for a graph run: no definition check, values left encoded.
    pub fn of_id(id: WorkflowRunId) -> GraphRunRef<EncodedValue, EncodedValue> {
        unimplemented!("API v10 design crate")
    }
}

impl<In, T, E> RunRef for TaskRunRef<In, T, E> {
    type Id = TaskRunId;
    type Input = In;
    type Output = T;
    type Error = E;
    type EndReason = EndReason;
    type NodeEndReason = NodeEndReason;
    type StateCode = TaskRunStateCode;
    type State = TaskRunState;
    type CancelHow = CancelScope;
    type CancelReason = TaskCancelReason;
    type NoWaitCancelReason = NoWaitTaskCancelReason;
    type RecordedCancelReason = RecordedTaskCancelReason;
    type RerunReason = TaskRerunReason;
    type RepeatRerunReason = RepeatTaskRerunReason;
    type TransactionRerunReason = TransactionTaskRerunReason;
    type ChangeOfEndReason = ChangeOfTaskEndReason;
    type StepOutcome = Result<T, StepError<E, NodeEndReason>>;
    fn id(&self) -> &TaskRunId {
        &self.id
    }
}

impl<In, T, E> RunRef for DurableRunRef<In, T, E> {
    type Id = WorkflowRunId;
    type Input = In;
    type Output = T;
    type Error = E;
    type EndReason = EndReason;
    type NodeEndReason = NodeEndReason;
    type StateCode = WorkflowRunStateCode;
    type State = WorkflowRunState;
    type CancelHow = RunningSteps;
    type CancelReason = WorkflowCommandReason;
    type NoWaitCancelReason = NoWaitWorkflowCommandReason;
    type RecordedCancelReason = RecordedWorkflowCommandReason;
    type RerunReason = WorkflowRerunReason;
    type RepeatRerunReason = RepeatWorkflowRerunReason;
    type TransactionRerunReason = TransactionWorkflowRerunReason;
    type ChangeOfEndReason = ChangeOfWorkflowEndReason;
    type StepOutcome = Result<T, StepError<E, ChildStepEndReason>>;
    fn id(&self) -> &WorkflowRunId {
        &self.id
    }
}

impl<In, T> RunRef for GraphRunRef<In, T> {
    type Id = WorkflowRunId;
    type Input = In;
    type Output = T;
    type Error = NoError;
    type EndReason = GraphEndReason;
    type NodeEndReason = GraphNodeEndReason;
    type StateCode = WorkflowRunStateCode;
    type State = WorkflowRunState;
    type CancelHow = RunningSteps;
    type CancelReason = WorkflowCommandReason;
    type NoWaitCancelReason = NoWaitWorkflowCommandReason;
    type RecordedCancelReason = RecordedWorkflowCommandReason;
    type RerunReason = WorkflowRerunReason;
    type RepeatRerunReason = RepeatWorkflowRerunReason;
    type TransactionRerunReason = TransactionWorkflowRerunReason;
    type ChangeOfEndReason = ChangeOfWorkflowEndReason;
    type StepOutcome = Result<T, StepError<NoError, GraphChildStepEndReason>>;
    fn id(&self) -> &WorkflowRunId {
        &self.id
    }
}

impl<In, T, E> WorkflowRef for DurableRunRef<In, T, E> {
    type StepsReadReason = ReadReason;
    type StepReadReason = DurableStepReadReason;
    type StepEndHooksReadReason = DurableStepEndHooksReadReason;
    type Step = u32;
}
impl<In, T> WorkflowRef for GraphRunRef<In, T> {
    type StepsReadReason = GraphStepsReadReason;
    type StepReadReason = GraphStepReadReason;
    type StepEndHooksReadReason = GraphStepEndHooksReadReason;
    type Step = String;
}

/// How a run of `R` ends, as a wait, a child step or an end hook sees it: its value, or `StepError` (a declared error
/// or `NotCompleted` with the reasons of its kind).
pub type RunOutcome<R> =
    Result<<R as RunRef>::Output, StepError<<R as RunRef>::Error, <R as RunRef>::EndReason>>;

// ---------------------------------------------------------------------------------------------------------------------
// Run ends, states and facts
// ---------------------------------------------------------------------------------------------------------------------

/// How a run ended (a task run or a workflow run).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunEndKind {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
}

impl serde::Serialize for RunEndKind {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
impl<'de> serde::Deserialize<'de> for RunEndKind {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}

/// How a workflow step ended, as its step end hook sees it: the run end kinds, or `ChildReleased` (the parent run
/// ended and released the step's child run, which keeps running).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepEndKind {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
    ChildReleased,
}

/// Why a workflow run failed when its code returned no declared error, as a run end event names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowFailureCause {
    FailedByOperator,
    FailedByRun,
    /// A graph run ended because its end join was not met.
    EndJoinNotMet,
}

code_text!(WorkflowFailureCause);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskRunStateCode {
    Waiting,
    /// A step task run that waits for its workflow run to be active again.
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowRunStateCode {
    Active,
    Paused,
    Quarantined,
    QuarantinedWhilePaused,
    Ending,
    QuarantinedWhileEnding,
    Ended,
}

impl fmt::Display for TaskRunStateCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl fmt::Display for WorkflowRunStateCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// The state of a run of either kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunStateCode {
    Task(TaskRunStateCode),
    Workflow(WorkflowRunStateCode),
}

impl fmt::Display for RunStateCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task(state) => write!(f, "{state}"),
            Self::Workflow(state) => write!(f, "{state}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowCommand {
    Pause,
    Resume,
    Unblock,
    Fail,
    Cancel,
    RequestEnd,
    MoveToVersion,
}

/// Where a limited run stands with its run limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitPlace {
    NoRunLimit,
    HoldsPlace,
    WaitsForPlace,
    /// A delayed or caller-transaction run that asks for a place when it becomes due.
    ArrivesWhenDue,
    /// A limited run that ended and gave its place back.
    PlaceReleased,
}

/// The idempotency key of a run.
// v10 decision: "no key" is a named state (v9: `Option<RunKey>` with `None` for no key).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RunKey {
    /// The run was made with no idempotency key.
    NotKeyed,
    /// The key text.
    Value(String),
    /// The codec key of its run tree was destroyed, so the key text is gone.
    Erased,
}

/// The runs that `limits().list_runs` lists: runs that hold a place under the limit or runs that wait for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LimitRole {
    HoldsPlace,
    WaitsForPlace,
}

/// What made a run.
#[derive(Debug, Clone)]
pub enum Origin {
    /// A caller outside every run sent or started it.
    SentByCaller,
    /// A schedule fired it.
    ScheduledFire { schedule: String, fire_time: Timestamp },
    /// A run's code sent or started it: a workflow run (`step`: the step that made it, when it is a step), or a task
    /// run whose attempt sent or started it through `attempt.app()` (`step` is `None`).
    SentByRun { run: RunId, step: Option<u32> },
    /// A rerun of `source`.
    RerunOf { source: RunId },
    /// An end hook of `run` (`step`: the step whose end started it; `None`: the run's end).
    EndHookOf { run: WorkflowRunId, step: Option<u32> },
}

/// Where a task run is in its life, with its facts. `end`: its end kind (`None`: it has not ended).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TaskRunState {
    pub state: TaskRunStateCode,
    pub task_name: String,
    /// `None` for an inline or database step task run, which has no queue.
    pub queue: Option<String>,
    pub origin: Origin,
    pub sent_at: Timestamp,
    pub due_at: Timestamp,
    pub deadline: Option<Timestamp>,
    pub idempotency_key: RunKey,
    pub operation_key: String,
    pub priority: u8,
    pub limit_place: LimitPlace,
    pub trace_id: Option<String>,
    pub end: Option<RunEndKind>,
}

/// Why the engine quarantined a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QuarantineReason {
    WorkflowCodeRaised,
    /// A replay issued a different step sequence or kind than the journal holds.
    JournalMismatch,
    StepInputChanged,
    WakeUpCrashLimitReached,
    StepNotInDefinitions,
    SentRunNotInDefinitions,
    ObservedRunNotInDefinitions,
    SegmentFull,
    RecordUnreadable,
    GraphBuilderNotOnWorker,
    GraphBuildRefused,
    /// The worker process ended before it recorded the wake-up's end.
    WakeUpEndNotRecorded,
    EndHookTargetNotInDefinitions,
    NewSegmentVersionNotRegistered,
    /// Durable code caught or suppressed the engine's suspension point.
    DurableSuspendSwallowed,
    StepStartDeploymentProblem,
}

code_text!(QuarantineReason);

/// The current quarantine of a run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Quarantine {
    pub id: QuarantineId,
    pub reason: QuarantineReason,
    pub detail: String,
    pub since: Timestamp,
}

/// Who paused a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PauseReason {
    Operator,
    Run,
    Parent,
}

/// Whether a workflow run is a graph or a durable function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowForm {
    Graph,
    DurableFunction,
}

/// Where a workflow run is in its life, and the commands that its state allows now.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WorkflowRunState {
    pub state: WorkflowRunStateCode,
    pub workflow_name: String,
    pub form: WorkflowForm,
    pub allowed_commands: Vec<WorkflowCommand>,
    pub workflow_version: u16,
    pub origin: Origin,
    pub started_at: Timestamp,
    pub due_at: Timestamp,
    pub deadline: Option<Timestamp>,
    pub limit_place: LimitPlace,
    pub idempotency_key: RunKey,
    pub pause_reason: Option<PauseReason>,
    pub quarantine: Option<Quarantine>,
    pub end_requested_at: Option<Timestamp>,
    pub end_window_ends_at: Option<Timestamp>,
    pub pending_version_move: Option<u16>,
    pub trace_id: Option<String>,
    pub end: Option<RunEndKind>,
}

/// How a worker child process exited.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildProcessExitKind {
    OsSignal,
    CoreStopped,
    ExitCode,
    ProtocolViolation,
    NotSeen,
}

/// Who wrote an attempt's end: its worker, or recovery (the reaper, the next wake-up).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndedBy {
    Worker,
    Recovery,
}

/// How an attempt ended.
#[derive(Debug, Clone)]
pub enum AttemptEnd {
    Completed { ended_at: Timestamp },
    Failed { error: EncodedError, ended_at: Timestamp },
    EndedByHorsies { code: BuiltInCode, ended_by: EndedBy, ended_at: Timestamp },
    Cancelled {
        cause: CancelCause,
        ended_at: Timestamp,
        ended_how: Option<BuiltInCode>,
        exit_kind: Option<ChildProcessExitKind>,
        exit_value: Option<i32>,
    },
}

/// One attempt of a task run. `number` is 1-based. `end`: `None` while it runs.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AttemptFacts {
    pub number: u32,
    pub worker: WorkerId,
    pub claims: u32,
    pub claimed_at: Timestamp,
    pub began_at: Option<Timestamp>,
    pub ended_how: Option<BuiltInCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
    pub end: Option<AttemptEnd>,
}

/// Where a step of a workflow run is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepStateCode {
    Pending,
    Ready,
    Started,
    Succeeded,
    Failed,
    Skipped,
    Cancelled,
    Released,
}

/// What a step of a workflow run is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StepKind {
    Task,
    InlineTask,
    DatabaseStep,
    Child,
    Sleep,
    SignalWait,
    Join,
    PublishedValue,
    RecordedValue,
    WaitForFirst,
    WaitForAll,
    StopSteps,
    Send,
    Start,
    Signal,
    SignalOrStart,
    RecordedRead,
    Reply,
    RecordedCommand,
}

/// One step of a workflow run, with no decoded value. `number` is 1-based; `node`: its node id (graph); `run`: the
/// run that it made.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StepFacts {
    pub number: u32,
    pub state: StepStateCode,
    pub node: Option<String>,
    pub kind: StepKind,
    pub run: Option<RunId>,
    pub recorded_at: Timestamp,
    pub end: Option<RunEndKind>,
}

/// One step read with its definition: its facts and its typed outcome (`None`: not ended).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StepState<O> {
    pub facts: StepFacts,
    pub outcome: Option<O>,
}

/// The form of a run: a task run, a durable-function run or a graph run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunForm {
    Task,
    DurableFunction,
    Graph,
}

/// One run of a list.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunSummary {
    pub run: RunId,
    /// The form of the run, so a tool makes the ref of its form (`DurableRunRef::of_id`, `GraphRunRef::of_id`).
    pub form: RunForm,
    pub name: String,
    pub workflow_version: Option<u16>,
    pub state: RunStateCode,
    pub sent_at: Timestamp,
    pub end: Option<RunEndKind>,
    pub quarantine: Option<Quarantine>,
}

/// What a cancel of a task run does when its body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelScope {
    StopIfRunning,
    OnlyIfNotRunning,
}

/// What an end of a workflow run does to steps whose body runs. Waiting and claimed steps are always cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RunningSteps {
    StopRunningSteps,
    LetRunningStepsFinish,
}

/// A seen value, its token, and how many changes the reader skipped.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Seen<V> {
    pub value: V,
    pub token: ChangeToken,
    pub skipped: u32,
}

/// One page of a list (at most the page size asked; 1 to 1,000). `next_page`: `None` at the end.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_page: Option<PageCursor>,
}

/// One row of a run's history: the event and its commit time. A history row has no feed position; only the feed
/// gives positions.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct HistoryRow {
    pub at: Timestamp,
    pub event: WorkflowRunEvent,
}

/// A page of a run list. `position`: the feed position of the page's snapshot (one per page, not per row); read the
/// feed from it after the list and no event is missed. `scan_limit_reached`: true on `live_task_runs` when a page
/// reached the bounded scan limit (10,000 entries); `items` may be empty while `next_page` is `Some`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunPage {
    pub items: Vec<RunSummary>,
    pub next_page: Option<PageCursor>,
    pub position: FeedPosition,
    pub scan_limit_reached: bool,
}

/// One chunk of live output. `number` is 1-based within its attempt.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct OutputChunk {
    pub number: u32,
    pub data: Vec<u8>,
}

/// A read cursor in live output: chunk `number` (0: before the first chunk) of attempt `attempt` (1-based). Chunk
/// numbers start again at 1 in every attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputPosition {
    pub attempt: u32,
    pub number: u32,
}

/// Why a running body is asked to stop. `ClaimLost`: the attempt no longer holds its claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StopCause {
    TaskRunCancel,
    TaskRunCancelByRun,
    WorkflowRunEnding,
    StoppedByWorkflowCode,
    TimeoutPassed,
    WakeUpTimeLimit,
    WorkerDraining,
    ClaimLost,
}

/// A stop request that reached the attempt.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StopRequested {
    pub cause: StopCause,
    pub requested_at: Timestamp,
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules, queues, limits, the feed, workers and health
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScheduleStateCode {
    Firing,
    Paused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScheduleOwner {
    Code,
    Data,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ScheduleState {
    pub state: ScheduleStateCode,
    pub owner: ScheduleOwner,
    pub target: String,
    pub next_fire_at: Option<Timestamp>,
}

/// A schedule fire time that made no run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FireRefused {
    pub fire_time: Timestamp,
    pub code: FireRefusalCode,
    pub skipped_before: u32,
}

/// One entry of a schedule's fire history: the run that it made, or why it made none.
#[derive(Debug, Clone)]
pub enum Fire {
    Fired { fire_time: Timestamp, run: RunId, skipped_before: u32 },
    Refused(FireRefused),
}

/// Why a fire time made no run: one of five causes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FireRefusalCode {
    IdRangeClosed,
    RunLimitFull,
    QueueNotServedForTaskMode,
    ValueOverRegisteredLimit,
    FireTimeTakenByAnotherRun,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QueueStateCode {
    Claiming,
    Paused,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct QueueState {
    pub state: QueueStateCode,
    pub waiting: u64,
    pub claimed: u64,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunLimitState {
    pub max_open: u32,
    /// The value that the database stored when the limit was first registered.
    pub initial_max_open: u32,
    pub when_full: WhenFull,
}

/// Where a new feed reader starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedStart {
    Now,
    Oldest,
    /// After this position (exclusive, as `read(after)`).
    After(FeedPosition),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerStateCode {
    Live,
    DrainRequested,
    DeclaredDead,
}

/// The state of a worker's telemetry endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TelemetryState {
    Off,
    Binding,
    Serving,
    Down,
}

/// The state of a worker child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChildProcessState {
    Serving,
    Draining,
    KilledExitNotSeen,
}

/// One child process in a worker snapshot (at most 64 listed per worker).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ChildProcessFacts {
    pub pid: u32,
    pub mode: ExecutionKind,
    pub state: ChildProcessState,
    pub occupants: u32,
    /// The number of occupants that are stuck.
    pub stuck: u32,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WorkerFacts {
    pub id: WorkerId,
    pub profile: Option<String>,
    pub state: WorkerStateCode,
    pub hostname: String,
    pub pid: u32,
    pub started_at: Timestamp,
    pub snapshot_at: Timestamp,
    pub last_beat_at: Timestamp,
    pub memory_bytes: Option<u64>,
    pub children_memory_bytes: Option<u64>,
    pub cpu_millicores: Option<u32>,
    pub attempts_running: u32,
    pub attempts_claimed: u32,
    pub wake_ups_running: u32,
    /// Seats in use: `attempts_running` + `wake_ups_running`.
    pub seats_busy: u32,
    pub seats_total: u32,
    pub seats_isolated: u32,
    pub seats_shared_async: u32,
    pub seats_shared_thread: u32,
    pub seats_down: u32,
    pub telemetry_state: TelemetryState,
    pub queues: Vec<String>,
    pub tasks_without_body: Vec<String>,
    pub tasks_without_body_count: u32,
    pub child_processes: Vec<ChildProcessFacts>,
    pub child_process_count: u32,
}

/// One worker of a health report: one that wrote a snapshot, or one that registered and wrote none yet.
#[derive(Debug, Clone)]
pub enum WorkerEntry {
    Reported(WorkerFacts),
    WithoutSnapshot { id: WorkerId, state: WorkerStateCode, started_at: Timestamp, last_beat_at: Timestamp },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HealthCheckName {
    /// The database schema matches this client version.
    Schema,
    /// Future time-bounded id ranges are made before the writes that need them.
    FutureIdRanges,
    /// Registered feed readers keep up within their lag bounds.
    FeedReaderLag,
    /// Every registered task has at least one live worker that carries its body.
    TaskBodyMissing,
    /// Feed sequencer pending rows and the age of the oldest event with no position.
    FeedSequencerLag,
    /// The oldest open run that pins retention ranges.
    PinnedRanges,
    /// Ending workflow runs drain within their end windows.
    EndingRuns,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HealthCheckStatus {
    Passing,
    Failing,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct HealthCheck {
    pub name: HealthCheckName,
    pub status: HealthCheckStatus,
    pub detail: String,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct HealthReport {
    pub workers: Vec<WorkerEntry>,
    pub checks: Vec<HealthCheck>,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RegisteredVersion {
    pub version: u16,
    pub queue: String,
    pub execution: ExecutionKind,
    pub registered_at: Timestamp,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RegisteredWorkflow {
    pub name: String,
    pub versions: Vec<RegisteredVersion>,
}

/// Why a worker process exited (its process exit code is the variant's place, from 0).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerExitCode {
    Stopped,
    ConfigInvalid,
    WorkerConfigMissing,
    DeploymentProblem,
    DatabaseUnreachable,
    SelfStoppedByLiveness,
}

// ---------------------------------------------------------------------------------------------------------------------
// Run events: one family for the history of a workflow run and the event feed
// ---------------------------------------------------------------------------------------------------------------------

/// Why a workflow run's state changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StateChangeCause {
    PausedByOperator,
    PausedByRun,
    PausedByParent,
    ResumedByOperator,
    ResumedByRun,
    ResumedByParent,
    UnblockedByOperator,
    UnblockedByRun,
    EndingByReturn,
    EndingByCodeAfterEndRequest,
    EndingByOperatorFail,
    EndingByOperatorCancel,
    EndingByRunFail,
    EndingByRunCancel,
    EndingByParentCancel,
    EndingByEndWindow,
    EndingByEndWindowWaitingForLimitPlace,
    EndingByEndWindowWhileQueuePaused,
    EndingByDeadline,
    EndingByDeadlineWaitingForLimitPlace,
    EndingByDeadlineWhileQueuePaused,
    /// A run of a `Refuse` limit that arrived after a delay or a caller's commit found its key full.
    RefusedByRunLimit,
    Ended,
    /// An operator's cancel lifted the quarantine of a run quarantined while ending. The run keeps its intended end.
    QuarantineLiftedByOperatorCancel,
    /// A run's cancel lifted the quarantine of a run quarantined while ending. The run keeps its intended end.
    QuarantineLiftedByRunCancel,
}

/// The code of a declared error, as an event carries it. Feed and history events never carry the error's data;
/// read the run's outcome for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredErrorCode {
    pub code: String,
}

/// The cause on a task run end event.
#[derive(Debug, Clone)]
pub enum TaskRunEndCause {
    BuiltIn(BuiltInCode),
    Cancel(CancelCause),
    Deadline(DeadlineCause),
    DeclaredError(DeclaredErrorCode),
    /// An operator cancel stopped the task run while it ran (its attempt ended at the stop request).
    StoppedAtStopRequest,
}

/// The code of a failed attempt that a retry followed.
#[derive(Debug, Clone)]
pub enum AttemptFailureCode {
    BuiltIn(BuiltInCode),
    DeclaredError(DeclaredErrorCode),
}

/// The cause on a workflow run end event. `BuiltIn`: horsies failed the run with a built-in code (for example
/// `ResultTooLarge`, `UnhandledFailedOutcome`).
#[derive(Debug, Clone)]
pub enum WorkflowRunEndCause {
    BuiltIn(BuiltInCode),
    Failure(WorkflowFailureCause),
    Cancel(CancelCause),
    Deadline(DeadlineCause),
    DeclaredError(DeclaredErrorCode),
}

/// An event of a task run.
#[derive(Debug, Clone)]
pub enum TaskRunEvent {
    Sent { run: TaskRunId, task_name: String, origin: Origin },
    Ended { run: TaskRunId, end: RunEndKind, cause: Option<TaskRunEndCause> },
    AttemptSuperseded { run: TaskRunId, attempt: u32, code: AttemptFailureCode },
}

/// Why an end hook did not start a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EndHookNotStartedCause {
    DepthLimitReached,
    RunLimitFull,
    /// A later deploy made the target task a database step task, which runs only inside a wake-up.
    TargetIsNotAQueuedTask,
}

/// The kind of a duplicate workflow inbox item that was dropped when applied to a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InboxItemKind {
    StepEnded,
    SignalArrived,
    ChildEnded,
    Command,
    OtherRunChanged,
    ReplyArrived,
}

/// One group of suspect runs of a shared child process death.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SuspectGroup {
    pub name: String,
    pub workflow_version: Option<u16>,
    pub count: u32,
    pub already_suspects: u32,
    pub runs: Vec<RunId>,
}

/// How a workflow wake-up ended (21 codes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WakeUpEndCode {
    Suspended,
    ReArmed,
    Yielded,
    WorkflowRunEnded,
    QuarantinedWorkflowRun,
    NewSegment,
    WorkerShutdownDrainBound,
    CrashedAloneInFreshChildProcess,
    TimeLimitAloneInOwnCode,
    WorkerLost,
    LostWithSharedChildProcess,
    KilledAsNeighbourOfBlockedLoop,
    BlockedSharedEventLoop,
    StuckChildKilled,
    EndNotRecorded,
    LostInReusedChildProcess,
    TimeLimitOnSharedSeat,
    TimeLimitInDatabaseCall,
    KilledAsNeighbourOfStuckOccupant,
    SeatOccupantLeaseExpired,
    SeatDefect,
}

/// An event of a workflow run (its history; the feed holds the same events).
#[derive(Debug, Clone)]
pub enum WorkflowRunEvent {
    Started { run: WorkflowRunId, workflow_name: String, workflow_version: u16, origin: Origin },
    /// `cause` is `None` when `end` is `RunEndKind::Completed`.
    Ended { run: WorkflowRunId, end: RunEndKind, cause: Option<WorkflowRunEndCause> },
    SignalAccepted { run: WorkflowRunId, signal: String, delivery: crate::outcomes::SignalDelivery },
    SignalConsumed { run: WorkflowRunId, signal: String, step: u32 },
    SignalNotConsumedAtEnd { run: WorkflowRunId, signal: String },
    WakeUpEnded {
        run: WorkflowRunId,
        began_at: Timestamp,
        ended_at: Timestamp,
        steps_recorded: u32,
        ended_how: WakeUpEndCode,
        exit_kind: Option<ChildProcessExitKind>,
        exit_value: Option<i32>,
        generation: u64,
        worker: WorkerId,
    },
    StateChanged { run: WorkflowRunId, state: WorkflowRunStateCode, cause: StateChangeCause },
    /// No `detail` (it can hold user exception text); read the run's [`Quarantine`] for it.
    Quarantined { run: WorkflowRunId, quarantine_id: QuarantineId, reason: QuarantineReason, since: Timestamp },
    /// A command that changed no state was applied to workflow run `run`. `issued_by` is `None` for an operator.
    CommandApplied { run: WorkflowRunId, command: WorkflowCommand, reason: String, issued_by: Option<RunId> },
    EndRequested { run: WorkflowRunId, window_ends_at: Timestamp, reason: String },
    /// `step` is `Some` for a step end hook and `None` for a run end hook; `step` and `hook` are 1-based.
    EndHookNotStarted { run: WorkflowRunId, step: Option<u32>, hook: u32, code: EndHookNotStartedCause },
    /// A parent workflow ended and released a child started with `ChildAtParentEnd::KeepRunning`.
    ChildStepReleased { run: WorkflowRunId, step: u32, child: WorkflowRunId },
    StepRecorded { run: WorkflowRunId, step: u32, kind: StepKind, state: StepStateCode },
    /// A duplicate inbox item (equal to a delivery already recorded) was dropped.
    DuplicateInboxItemDropped { run: WorkflowRunId, item_kind: InboxItemKind },
    VersionMoved { run: WorkflowRunId, version: u16 },
    VersionMoveRefused { run: WorkflowRunId, version: u16, detail: String },
}

/// The suspects of a child process incident: the groups, or `DroppedByRetention` after the incident record window.
#[derive(Debug, Clone)]
pub enum IncidentSuspects {
    Groups(Vec<SuspectGroup>),
    DroppedByRetention,
}

/// An event of the feed: a run event, a child process incident, or a refused schedule fire.
#[derive(Debug, Clone)]
pub enum FeedEvent {
    TaskRun(TaskRunEvent),
    WorkflowRun(WorkflowRunEvent),
    /// A shared child process died unexpectedly; each suspect attempt runs alone in an isolated child process to find
    /// the cause.
    ChildProcessIncident {
        incident_id: i64,
        worker: WorkerId,
        execution_mode: ExecutionKind,
        exit_kind: ChildProcessExitKind,
        exit_value: Option<i32>,
        suspect_count: u16,
        suspects: IncidentSuspects,
    },
    ScheduleFireRefused { schedule: String, fire: FireRefused },
}

/// An event with its own feed position and commit time. Pass `position` as `after` to resume at the next event.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EventAtPosition<E> {
    pub event: E,
    pub position: FeedPosition,
    pub at: Timestamp,
}

/// The answer of `feed().read`: events after the reader's position, in feed order (at most 1,000), or no event
/// within `max_wait`. A reader that saves the position of an event and crashes passes it as `after` and goes on at
/// the next event.
#[derive(Debug, Clone)]
#[must_use = "a feed read answers FeedWindow or FeedEmpty"]
pub enum FeedReadAnswer {
    FeedWindow { events: Vec<EventAtPosition<FeedEvent>>, last_position: FeedPosition },
    FeedEmpty { position: FeedPosition },
}

