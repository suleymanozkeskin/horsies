//! Run ids, refs, run ends, states, facts, answers and run events.
//!
//! A run is named by a ref (`TaskRunRef`, `WorkflowRunRef`). A ref holds no client and does no I/O. One
//! `WorkflowRunRef` names a run of either workflow form. `of_id` makes a ref from the id alone: no definition check,
//! values left encoded. A closed family of facts with different data per member is one enum with a variant per member
//! (an origin, an attempt end, a fire, a run event).

use std::marker::PhantomData;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::definitions::{ExecutionKind, WhenFull};
use crate::results::InvalidCall;

macro_rules! impl_display_text {
    ($($t:ty),* $(,)?) => {$(
        impl std::fmt::Display for $t {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.to_text()) }
        }
        impl std::str::FromStr for $t {
            type Err = InvalidCall;
            fn from_str(s: &str) -> Result<Self, Self::Err> { Self::parse(s) }
        }
    )*};
}

macro_rules! impl_display_debug {
    ($($t:ty),* $(,)?) => {$(
        impl std::fmt::Display for $t {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{self:?}") }
        }
    )*};
}

/// How a ref reads the stored values of its run: the readers that were known where the ref was made (a typed
/// `send`, `start` or `ref_of`), so that a call on a ref needs no bound on `In`, `T` and `E`.
pub(crate) struct RefCodec<In, T, E> {
    pub(crate) input: fn(&[u8]) -> Result<In, String>,
    pub(crate) value: fn(&[u8]) -> Result<T, String>,
    pub(crate) error: fn(&str) -> Result<E, String>,
    pub(crate) change_task_end: crate::context::ChangeDecodeFn<
        Result<Result<T, crate::context::StepError<E>>, crate::context::ChangeOfEndError>,
    >,
    pub(crate) change_workflow_end: crate::context::ChangeDecodeFn<
        Result<crate::context::RunEnd<T, E>, crate::context::ChangeOfEndError>,
    >,
}

impl<In, T, E> Clone for RefCodec<In, T, E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<In, T, E> Copy for RefCodec<In, T, E> {}

impl<In, T, E> std::fmt::Debug for RefCodec<In, T, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RefCodec")
    }
}

fn read_json<V: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<V, String> {
    serde_json::from_slice(bytes).map_err(|cause| cause.to_string())
}

fn read_json_str<V: serde::de::DeserializeOwned>(text: &str) -> Result<V, String> {
    serde_json::from_str(text).map_err(|cause| cause.to_string())
}

impl<
        In: serde::de::DeserializeOwned,
        T: serde::de::DeserializeOwned,
        E: crate::definitions::HorsiesError,
    > RefCodec<In, T, E>
{
    /// The readers of the typed run.
    pub(crate) fn typed() -> RefCodec<In, T, E> {
        RefCodec {
            input: read_json::<In>,
            value: read_json::<T>,
            error: read_json_str::<E>,
            change_task_end: crate::calls_durable::decode_change_task_end_typed::<T, E>,
            change_workflow_end: crate::calls_durable::decode_change_workflow_end_typed::<T, E>,
        }
    }
}

impl<In: serde::de::DeserializeOwned, T: serde::de::DeserializeOwned, E: Send + Sync + 'static>
    RefCodec<In, T, E>
{
    /// Readers for a workflow run ref reconstructed from an end-hook input payload,
    /// where `E` is decoded via the registered error-codec table.
    pub(crate) fn for_hook() -> RefCodec<In, T, E> {
        RefCodec {
            input: read_json::<In>,
            value: read_json::<T>,
            error: crate::error_codec::decode_any_error_str::<E>,
            change_task_end: crate::calls_durable::decode_change_task_end_hook::<T, E>,
            change_workflow_end: crate::calls_durable::decode_change_workflow_end_hook::<T, E>,
        }
    }
}

fn keep_encoded_value(bytes: &[u8]) -> Result<EncodedValue, String> {
    Ok(EncodedValue {
        text: String::from_utf8_lossy(bytes).into_owned(),
        size_bytes: bytes.len() as u64,
    })
}

fn keep_encoded_error(text: &str) -> Result<EncodedError, String> {
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(_) => Ok(EncodedError {
            code: String::new(),
            data: EncodedValue {
                text: text.to_owned(),
                size_bytes: text.len() as u64,
            },
        }),
        Err(cause) => Err(cause.to_string()),
    }
}

impl RefCodec<EncodedValue, EncodedValue, EncodedError> {
    /// The readers of a ref that left its values encoded.
    pub(crate) fn encoded() -> RefCodec<EncodedValue, EncodedValue, EncodedError> {
        RefCodec {
            input: keep_encoded_value,
            value: keep_encoded_value,
            error: keep_encoded_error,
            change_task_end: crate::calls_durable::decode_change_task_end_encoded,
            change_workflow_end: crate::calls_durable::decode_change_workflow_end_encoded,
        }
    }
}

/// The id of a task run. Opaque.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TaskRunId {
    text: String,
}

impl TaskRunId {
    pub(crate) fn of_core(id: horsies_core::refusal::TaskRunId) -> TaskRunId {
        TaskRunId {
            text: crate::link::text_of(
                horsies_core::text_forms::TaskRunIdText(id.uuid()).to_text(),
            ),
        }
    }
    pub(crate) fn to_core(&self) -> horsies_core::refusal::TaskRunId {
        match horsies_core::text_forms::TaskRunIdText::parse(&self.text) {
            Ok(parsed) => horsies_core::refusal::TaskRunId::new(parsed.0),
            Err(error) => crate::link::defect(
                "TaskRunId".to_owned(),
                format!("valid TaskRunId did not parse back: {error}"),
            ),
        }
    }
    pub fn to_text(&self) -> String {
        self.text.clone()
    }
    /// Refuses `TextFormMalformed`, `TextOfAnotherKind` or `TextFromNewerFormat`.
    pub fn parse(text: &str) -> Result<TaskRunId, InvalidCall> {
        match horsies_core::text_forms::TaskRunIdText::parse(text) {
            Ok(parsed) => Ok(TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(
                parsed.0,
            ))),
            Err(error) => Err(crate::link::invalid_text(&error)),
        }
    }
}

/// The id of a workflow run (a graph run or a durable function run). Opaque.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkflowRunId {
    id: horsies_core::refusal::WorkflowRunId,
}

impl WorkflowRunId {
    pub(crate) fn of_core(id: horsies_core::refusal::WorkflowRunId) -> WorkflowRunId {
        WorkflowRunId { id }
    }
    pub(crate) fn to_core(&self) -> horsies_core::refusal::WorkflowRunId {
        self.id
    }
    pub fn to_text(&self) -> String {
        crate::link::text_of(horsies_core::text_forms::WorkflowRunIdText(self.id.uuid()).to_text())
    }
    pub fn parse(text: &str) -> Result<WorkflowRunId, InvalidCall> {
        match horsies_core::text_forms::WorkflowRunIdText::parse(text) {
            Ok(parsed) => Ok(WorkflowRunId {
                id: horsies_core::refusal::WorkflowRunId::new(parsed.0),
            }),
            Err(error) => Err(crate::link::invalid_text(&error)),
        }
    }
}

/// A task run of one task: its id and the types of its input (`In`), value (`T`) and declared errors (`E`). A call by a
/// typed ref checks the run's task and decodes its values.
#[derive(Debug)]
pub struct TaskRunRef<In, T, E> {
    id: TaskRunId,
    task_name: String,
    codec: RefCodec<In, T, E>,
    types: PhantomData<fn() -> (In, T, E)>,
}

impl<In, T, E> TaskRunRef<In, T, E> {
    /// A ref of the task `task_name` for the run `id`.
    pub(crate) fn of_parts(
        id: TaskRunId,
        task_name: String,
        codec: RefCodec<In, T, E>,
    ) -> TaskRunRef<In, T, E> {
        TaskRunRef {
            id,
            task_name,
            codec,
            types: PhantomData,
        }
    }

    /// How this ref reads the stored values of its run.
    pub(crate) fn codec(&self) -> RefCodec<In, T, E> {
        self.codec
    }

    pub fn id(&self) -> &TaskRunId {
        &self.id
    }
    pub fn task_name(&self) -> &str {
        &self.task_name
    }
}

impl TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
    /// A ref from the id alone: no definition check, values left encoded.
    pub fn of_id(id: TaskRunId) -> TaskRunRef<EncodedValue, EncodedValue, EncodedError> {
        TaskRunRef::of_parts(id, String::new(), RefCodec::encoded())
    }
}

impl<In, T, E> Clone for TaskRunRef<In, T, E> {
    fn clone(&self) -> Self {
        TaskRunRef {
            id: self.id.clone(),
            task_name: self.task_name.clone(),
            codec: self.codec,
            types: PhantomData,
        }
    }
}

/// A workflow run of one workflow name + version (a graph or a durable function). A graph declares no error (`E` is
/// `Infallible`).
#[derive(Debug)]
pub struct WorkflowRunRef<In, T, E> {
    id: WorkflowRunId,
    workflow_name: String,
    workflow_version: u16,
    codec: RefCodec<In, T, E>,
    types: PhantomData<fn() -> (In, T, E)>,
}

impl<In, T, E> WorkflowRunRef<In, T, E> {
    /// A ref of the workflow version `workflow_name` / `workflow_version` for the run `id`.
    pub(crate) fn of_parts(
        id: WorkflowRunId,
        workflow_name: String,
        workflow_version: u16,
        codec: RefCodec<In, T, E>,
    ) -> WorkflowRunRef<In, T, E> {
        WorkflowRunRef {
            id,
            workflow_name,
            workflow_version,
            codec,
            types: PhantomData,
        }
    }

    /// How this ref reads the stored values of its run.
    pub(crate) fn codec(&self) -> RefCodec<In, T, E> {
        self.codec
    }

    pub fn id(&self) -> &WorkflowRunId {
        &self.id
    }
    pub fn workflow_name(&self) -> &str {
        &self.workflow_name
    }
    pub fn workflow_version(&self) -> u16 {
        self.workflow_version
    }
}

impl WorkflowRunRef<EncodedValue, EncodedValue, EncodedError> {
    /// A ref from the id alone: no definition check, values left encoded.
    pub fn of_id(id: WorkflowRunId) -> WorkflowRunRef<EncodedValue, EncodedValue, EncodedError> {
        WorkflowRunRef::of_parts(id, String::new(), 0, RefCodec::encoded())
    }
}

impl<In, T, E> Clone for WorkflowRunRef<In, T, E> {
    fn clone(&self) -> Self {
        WorkflowRunRef {
            id: self.id.clone(),
            workflow_name: self.workflow_name.clone(),
            workflow_version: self.workflow_version,
            codec: self.codec,
            types: PhantomData,
        }
    }
}

/// A stored value left encoded (from a read by id via `of_id`, or from parsing a stored `OutcomeUnknown` or `DeferredCall`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedValue {
    pub text: String,
    pub size_bytes: u64,
}

/// A declared error left encoded: its code and its data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedError {
    pub code: String,
    pub data: EncodedValue,
}

// ---------------------------------------------------------------------------------------------------------------------
// Run ends
// ---------------------------------------------------------------------------------------------------------------------

/// How a run ended (a task run or a workflow run).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RunEndKind {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
}

/// How a workflow step ended, as its step end hook sees it: the run end kinds, or `ChildReleased` (the parent run ended
/// and released the step's child run, which keeps running).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StepEndKind {
    Completed,
    Failed,
    Cancelled,
    DeadlinePassed,
    ChildReleased,
}

/// Built-in failure codes written by horsies for task runs, attempts, and steps. Retry policies can name retryable
/// codes; `DeadlinePassed*` codes appear in attempt/failure history only and are not retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BuiltInCode {
    /// Uncaught error or panic inside a task body.
    UnhandledException,
    ReturnTypeMismatch,
    ReturnNotATaskResult,
    StoredInputUnreadable,
    ResultTooLarge,
    TaskTimeout,
    TaskStuck,
    InlineStepStoppedByWakeUpTimeLimit,
    AttemptCrashedItsChildProcess,
    AttemptLostWithSharedChildProcess,
    AttemptLostWhenReusedChildProcessDied,
    AttemptLostWithWorker,
    AttemptLostAtWorkerShutdown,
    AttemptLostSeatLeaseExpired,
    AttemptLostSeatDefect,
    NeighbourBlockedLoop,
    NeighbourStuck,
    TaskBlockedEventLoop,
    /// Deadline expired before any attempt began (history code; non-retryable).
    DeadlinePassedBeforeAttempt,
    /// Deadline expired while waiting for a run limit place (history code; non-retryable).
    DeadlinePassedWaitingForLimitPlace,
    /// Deadline expired while the queue was paused (history code; non-retryable).
    DeadlinePassedWhileQueuePaused,
    StepInputRefused,
    /// Step or child start met a full `WhenFull::Refuse` run limit.
    RunLimitFull,
    /// Child workflow nesting exceeded the maximum depth (32).
    ChildDepthLimitReached,
    /// Graph `SignalWaitNode` reached `until` before a matching signal arrived.
    SignalWaitTimedOut,
    /// The code never looked at a failed outcome.
    UnhandledFailedOutcome,
    /// The code returned a failed outcome of one of its calls.
    FailedOutcomeReturned,
    /// The code never looked at a Maybe outcome.
    UnhandledMaybeOutcome,
}

/// The codes of an attempt that a process loss ended and that the attempt did not cause.
pub const PROCESS_LOSS_CODES: &[BuiltInCode] = &[
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

/// Why a workflow run failed when its code returned no declared error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkflowFailureCause {
    FailedByOperator,
    FailedByRun,
    /// Graph run ended because its `completes_when` end join was not met.
    EndJoinNotMet,
}

/// The cause of a [`SystemFailure`]: a built-in code of a task run, or a workflow failure cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureCode {
    BuiltIn(BuiltInCode),
    Workflow(WorkflowFailureCause),
}

/// Why a run ended cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CancelCause {
    TaskRunCancelledByOperator,
    CancelledByWorkflowEnding,
    StoppedByWorkflowCode,
    CancelledByOperator,
    CancelledByRun,
    CancelledByParent,
    EndRequestAcceptedByCode,
    EndWindowPassed,
    EndWindowPassedWaitingForLimitPlace,
    EndWindowPassedWhileQueuePaused,
    /// A limited run of a `WhenFull::Refuse` limit, arriving after a delay or a caller's transaction commit, found its key full.
    RefusedByRunLimit,
}

/// Where a run waited when its deadline passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeadlineCause {
    DeadlinePassedBeforeAttempt,
    DeadlinePassedWaitingForLimitPlace,
    DeadlinePassedWhileQueuePaused,
    WorkflowRunDeadlinePassed,
    WorkflowRunDeadlinePassedWaitingForLimitPlace,
    WorkflowRunDeadlinePassedWhileQueuePaused,
}

/// The run failed with a cause that horsies wrote.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SystemFailure {
    pub code: FailureCode,
    pub detail: String,
    pub ended_at: DateTime<Utc>,
}

/// The run ended cancelled. Work done before the stop stays done; horsies undoes nothing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Cancelled {
    pub cause: CancelCause,
    pub ended_at: DateTime<Utc>,
}

/// The run's deadline passed before it ended.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct DeadlinePassed {
    pub cause: DeadlineCause,
    pub ended_at: DateTime<Utc>,
}

/// (graph run) Every node ended and the end join did not hold. `not_completed`: the node ids that it needed and that
/// did not complete, in end order (at most 100); `total` counts all of them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct EndJoinNotMet {
    pub not_completed: Vec<String>,
    pub total: u32,
    pub ended_at: DateTime<Utc>,
}

/// Internal placeholder carried inside `NodeOutcome::NodeSkipped` when
/// `WorkNode::outcome()` or `outcomes_of(&nodes)` is passed into a graph node's input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutcomePlaceholder {
    pub(crate) builder_id: u64,
    pub(crate) step_seq: i32,
}

/// (graph node) The node never ran: its `waits_for` join can no longer hold.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct NodeSkipped {
    pub node: String,
    #[serde(skip)]
    pub(crate) placeholder: Option<OutcomePlaceholder>,
}

impl NodeSkipped {
    pub(crate) fn of_node(node: String) -> NodeSkipped {
        NodeSkipped {
            node,
            placeholder: None,
        }
    }

    pub(crate) fn of_placeholder(placeholder: OutcomePlaceholder) -> NodeSkipped {
        NodeSkipped {
            node: String::new(),
            placeholder: Some(placeholder),
        }
    }
}

/// (`ChangeOf::end`) The run ended, and its value is over the recorded value maximum; read the outcome outside the run with `wait`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunEndedValueTooLarge {
    pub end: RunEndKind,
}

// ---------------------------------------------------------------------------------------------------------------------
// States and facts
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskRunStateCode {
    Waiting,
    /// Step task run waiting for its owning workflow run to become active or resume.
    WaitsForWorkflowRun,
    Claimed,
    Running,
    Cancelling,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkflowRunStateCode {
    Active,
    Paused,
    Quarantined,
    QuarantinedWhilePaused,
    Ending,
    QuarantinedWhileEnding,
    Ended,
}

impl_display_debug!(TaskRunStateCode, WorkflowRunStateCode);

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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitPlace {
    NoRunLimit,
    HoldsPlace,
    WaitsForPlace,
    /// Delayed or caller-transaction run that will request a limit place when it becomes due.
    ArrivesWhenDue,
    /// A limited run that ended and gave its place back. A run with no run limit stays `NoRunLimit`.
    PlaceReleased,
}

/// The idempotency key of a run: its text, or erased (its codec key was destroyed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunKey {
    Value(String),
    Erased,
}

/// The runs that `limits().list_runs` lists: runs that hold a place under the limit or runs that wait for one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    ScheduledFire {
        schedule: String,
        fire_time: DateTime<Utc>,
    },
    /// A run's code sent or started it (`step`: the step that made it, when it is a step).
    SentByRun {
        run: crate::results::RunId,
        step: Option<u32>,
    },
    /// A rerun of `source`.
    RerunOf { source: crate::results::RunId },
    /// An end hook of `run` (`step`: the step whose end started it; `None`: the run's end).
    EndHookOf {
        run: WorkflowRunId,
        step: Option<u32>,
    },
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
    pub sent_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub idempotency_key: Option<RunKey>,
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
    /// Replay issued a different step sequence or kind than recorded in the run journal.
    JournalMismatch,
    StepInputChanged,
    WakeUpCrashLimitReached,
    /// Step target task or workflow is missing from `Definitions`.
    StepNotInDefinitions,
    /// Sent task or workflow is missing from `Definitions`.
    SentRunNotInDefinitions,
    /// Observed target run's definition is missing from `Definitions`.
    ObservedRunNotInDefinitions,
    SegmentFull,
    RecordUnreadable,
    GraphBuilderNotOnWorker,
    GraphBuildRefused,
    /// Worker process ended before recording the wake-up's outcome.
    WakeUpEndNotRecorded,
    /// A step end hook named a task or workflow version that is not registered (not in `Definitions`).
    EndHookTargetNotInDefinitions,
    NewSegmentVersionNotRegistered,
    /// Durable code caught or suppressed the engine's suspension point.
    DurableSuspendSwallowed,
    StepStartDeploymentProblem,
}

/// The id of one quarantine of a run. A quarantine id never becomes current again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantineId {
    core: horsies_core::text_forms::QuarantineIdText,
}

impl QuarantineId {
    pub(crate) fn of_core(id: horsies_core::operations::reads::QuarantineId) -> QuarantineId {
        QuarantineId {
            core: horsies_core::text_forms::QuarantineIdText {
                event_seq: id.event_seq(),
                workflow_run_id: None,
            },
        }
    }
    /// The id of a quarantine of the workflow run `run`: its text form names the run.
    pub(crate) fn of_core_in(
        run: &WorkflowRunId,
        id: horsies_core::operations::reads::QuarantineId,
    ) -> QuarantineId {
        QuarantineId {
            core: horsies_core::text_forms::QuarantineIdText {
                event_seq: id.event_seq(),
                workflow_run_id: Some(run.to_core().uuid()),
            },
        }
    }
    pub(crate) fn to_core(&self) -> horsies_core::operations::reads::QuarantineId {
        horsies_core::operations::reads::QuarantineId::from_event_seq(self.core.event_seq)
    }
    pub fn to_text(&self) -> String {
        crate::link::text_of(self.core.to_text())
    }
    pub fn parse(text: &str) -> Result<QuarantineId, InvalidCall> {
        match horsies_core::text_forms::QuarantineIdText::parse(text) {
            Ok(core) => Ok(QuarantineId { core }),
            Err(error) => Err(crate::link::invalid_text(&error)),
        }
    }
}

/// The current quarantine of a run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Quarantine {
    pub id: QuarantineId,
    pub reason: QuarantineReason,
    pub detail: String,
    pub since: DateTime<Utc>,
}

/// Who paused a workflow run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PauseReason {
    Operator,
    Run,
    Parent,
}

/// Whether a workflow run is a graph or a durable function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    pub started_at: DateTime<Utc>,
    pub due_at: DateTime<Utc>,
    pub deadline: Option<DateTime<Utc>>,
    pub limit_place: LimitPlace,
    pub idempotency_key: Option<RunKey>,
    pub pause_reason: Option<PauseReason>,
    pub quarantine: Option<Quarantine>,
    pub end_requested_at: Option<DateTime<Utc>>,
    pub end_window_ends_at: Option<DateTime<Utc>>,
    pub pending_version_move: Option<u16>,
    pub trace_id: Option<String>,
    pub end: Option<RunEndKind>,
}

/// `max_wait` expired before the awaited event occurred (run end, state change, published value, signal reply, or
/// output chunk). `state` is the run's state when `max_wait` expired.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WaitTimedOut<S = crate::results::RunStateCode> {
    pub state: S,
}

/// The id of a worker.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WorkerId {
    core: horsies_core::text_forms::WorkerIdText,
}

impl WorkerId {
    pub(crate) fn of_core(core: horsies_core::text_forms::WorkerIdText) -> WorkerId {
        WorkerId { core }
    }
    pub(crate) fn to_core(&self) -> horsies_core::text_forms::WorkerIdText {
        self.core
    }
    pub fn to_text(&self) -> String {
        crate::link::text_of(self.core.to_text())
    }
    pub fn parse(text: &str) -> Result<WorkerId, InvalidCall> {
        match horsies_core::text_forms::WorkerIdText::parse(text) {
            Ok(core) => Ok(WorkerId { core }),
            Err(error) => Err(crate::link::invalid_text(&error)),
        }
    }
}

/// How a worker child process exited.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildProcessExitKind {
    OsSignal,
    CoreStopped,
    ExitCode,
    ProtocolViolation,
    NotSeen,
}

/// How an attempt ended.
#[derive(Debug, Clone)]
pub enum AttemptEnd {
    Completed {
        ended_at: DateTime<Utc>,
    },
    Failed {
        error: EncodedError,
        ended_at: DateTime<Utc>,
    },
    EndedByHorsies {
        code: BuiltInCode,
        ended_by: EndedBy,
        ended_at: DateTime<Utc>,
    },
    Cancelled {
        cause: CancelCause,
        ended_at: DateTime<Utc>,
        ended_how: Option<BuiltInCode>,
        exit_kind: Option<ChildProcessExitKind>,
        exit_value: Option<i32>,
    },
    /// The attempt began, and its worker released it at a drain. The attempt
    /// is not ended: the same `number` appears again when a worker claims it
    /// again. `released_at` is when the worker released it.
    ReleasedAtDrain {
        released_at: DateTime<Utc>,
    },
}

/// Who wrote an attempt's end: its worker, or recovery (the reaper, the next wake-up).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndedBy {
    Worker,
    Recovery,
}

/// One attempt of a task run. `number` is 1-based. `end`: `None` while it runs.
/// `ReleasedAtDrain` records a drain release. The attempt is not ended.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AttemptFacts {
    pub number: u32,
    pub worker: WorkerId,
    pub claims: u32,
    pub claimed_at: DateTime<Utc>,
    pub began_at: Option<DateTime<Utc>>,
    pub ended_how: Option<BuiltInCode>,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
    pub end: Option<AttemptEnd>,
}

/// Lifecycle state of a workflow step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

/// One step of a workflow run, with no decoded value. `number` is 1-based; `node`: its node id (graph); `run`: the run it made.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StepFacts {
    pub number: u32,
    pub state: StepStateCode,
    pub node: Option<String>,
    pub kind: StepKind,
    pub run: Option<crate::results::RunId>,
    pub recorded_at: DateTime<Utc>,
    pub end: Option<RunEndKind>,
}

/// Outcome of a child workflow step (`app.step`). Task steps use [`NodeOutcome`](crate::NodeOutcome) (no `EndJoinNotMet` or `ChildStepReleased`).
#[derive(Debug, Clone)]
pub enum StepOutcome<T, E> {
    Completed(T),
    Failed(E),
    SystemFailure(SystemFailure),
    Cancelled(Cancelled),
    DeadlinePassed(DeadlinePassed),
    EndJoinNotMet(EndJoinNotMet),
    NodeSkipped(NodeSkipped),
    ChildStepReleased {
        child: WorkflowRunId,
        released_at: DateTime<Utc>,
    },
}

/// One step read with its definition: its facts and its typed outcome (`None`: not ended).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StepState<O> {
    pub facts: StepFacts,
    pub outcome: Option<O>,
}

/// Which step a read names: a node id (graph) or a 1-based step number (durable function).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepAddress {
    Node(String),
    Number(u32),
}

impl From<&str> for StepAddress {
    fn from(node: &str) -> StepAddress {
        StepAddress::Node(node.to_owned())
    }
}

impl From<u32> for StepAddress {
    fn from(number: u32) -> StepAddress {
        StepAddress::Number(number)
    }
}

/// The runs that the end hooks of a run or a step started; or no hook started yet, because the subject has not ended.
#[derive(Debug, Clone)]
pub enum EndHooks {
    Started(Vec<crate::results::RunId>),
    SubjectNotEnded,
}

/// One run of a list.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunSummary {
    pub run: crate::results::RunId,
    pub name: String,
    pub workflow_version: Option<u16>,
    pub state: crate::results::RunStateCode,
    pub sent_at: DateTime<Utc>,
    pub end: Option<RunEndKind>,
    pub quarantine: Option<Quarantine>,
}

/// The run that an idempotency key names now, and its end so far (`None`: open).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct KeyedRun<R> {
    pub run: R,
    pub end: Option<RunEndKind>,
}

// ---------------------------------------------------------------------------------------------------------------------
// Call answers
// ---------------------------------------------------------------------------------------------------------------------

/// What a cancel of a task run does when its body runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelScope {
    StopIfRunning,
    OnlyIfNotRunning,
}

/// What an end of a workflow run does to steps whose body runs. Waiting and claimed steps are always cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunningSteps {
    StopRunningSteps,
    LetRunningStepsFinish,
}

/// A send committed. `replayed`: the idempotency key named an earlier run of the same request; the call wrote nothing.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Sent<R> {
    pub run: R,
    pub replayed: bool,
}

/// A start committed. `replayed`: as for [`Sent`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Started<R> {
    pub run: R,
    pub replayed: bool,
}

/// Every item of a batch committed in one transaction; one answer per item, in input order.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BatchSent<S> {
    pub answers: Vec<S>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignalDelivery {
    /// A waiting step of the run took the signal.
    Delivered,
    /// The run keeps the signal in its buffer until a wait takes it.
    Buffered,
    /// The run holds a signal with this dedup key and payload; this call wrote nothing.
    Duplicate,
}

/// A signal committed. `R` is the reply type (`Infallible`: no reply; `wait_reply` applies only when `R` is not
/// `Infallible`). `buffered`: count of buffered signals of this name when `delivery == SignalDelivery::Buffered`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SignalSent<R> {
    pub run: WorkflowRunId,
    pub delivery: SignalDelivery,
    pub buffered: Option<u32>,
    pub(crate) sent: horsies_core::operations::reads::SentSignalRef,
    pub(crate) receiver_retention:
        horsies_core::operations::wire::families::sends::values::RetentionWire,
    reply: PhantomData<fn() -> R>,
}

impl<R> SignalSent<R> {
    pub(crate) fn of_core(
        sent: horsies_core::operations::reads::SentSignalRef,
        delivery: SignalDelivery,
        buffered: Option<u32>,
    ) -> SignalSent<R> {
        Self::of_core_with_retention(
            sent,
            delivery,
            buffered,
            horsies_core::operations::wire::families::sends::values::RetentionWire::Forever,
        )
    }

    pub(crate) fn of_core_with_retention(
        sent: horsies_core::operations::reads::SentSignalRef,
        delivery: SignalDelivery,
        buffered: Option<u32>,
        receiver_retention: horsies_core::operations::wire::families::sends::values::RetentionWire,
    ) -> SignalSent<R> {
        SignalSent {
            run: WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(
                sent.receiver.workflow_run_id,
            )),
            delivery,
            buffered,
            sent,
            receiver_retention,
            reply: PhantomData,
        }
    }

    pub(crate) fn sent_ref(&self) -> horsies_core::operations::reads::SentSignalRef {
        self.sent
    }

    pub(crate) fn receiver_retention(
        &self,
    ) -> horsies_core::operations::wire::families::sends::values::RetentionWire {
        self.receiver_retention
    }
}

/// `repeat` repaired a lost reply. `first_call_committed`: the first call had committed; else the repeat applied it now.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Repaired<S> {
    pub answer: S,
    pub first_call_committed: bool,
}

/// A command was applied: it changed state and committed at `applied_at`, or the target was already in the state that
/// the command asks for (nothing was written, so there is no commit time).
#[derive(Debug, Clone)]
pub enum CommandApplied {
    Applied { applied_at: DateTime<Utc> },
    AlreadyInTargetState,
}

/// `request_end` delivered the end request (once per run). If the run has not ended at `window_ends_at`, it ends
/// cancelled. `earlier_request_kept`: an earlier request exists; its window stays.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EndRequestRecorded {
    pub window_ends_at: DateTime<Utc>,
    pub earlier_request_kept: bool,
}

/// `move_to_version` recorded the move; the run's next wake-up runs `version`, checked by replay.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct VersionMoveRecorded {
    pub version: u16,
}

/// The answer of `call_answer`: the deferred call's own answer, or where the call is. Answers, not refusals.
#[derive(Debug, Clone)]
pub enum CallAnswer<S> {
    Applied(S),
    /// No record of the call yet, and its id can still commit: the caller's transaction may still be open.
    NotCommittedYet,
    /// The caller's transaction committed, and horsies has not applied the call yet.
    NotYetApplied,
    /// The caller's transaction rolled back. The call never applies.
    NotCommitted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyNotComingCause {
    SignalNotConsumed,
    ConsumedWithNoReply,
}

/// (`wait_reply`) No reply can come. An answer, not a refusal.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplyNotComing {
    pub cause: ReplyNotComingCause,
    pub receiver_end: RunEndKind,
}

/// The position of one event in the event feed: a (group, index) pair that the user never builds or reads, only saves
/// and passes back. Positions order the events of the feed, one position per event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedPosition {
    core: horsies_core::text_forms::FeedPositionText,
}

impl FeedPosition {
    pub(crate) fn of_core(core: horsies_core::text_forms::FeedPositionText) -> FeedPosition {
        FeedPosition { core }
    }
    pub(crate) fn to_core(&self) -> horsies_core::text_forms::FeedPositionText {
        self.core
    }
    pub fn to_text(&self) -> String {
        crate::link::text_of(self.core.to_text())
    }
    pub fn parse(text: &str) -> Result<FeedPosition, InvalidCall> {
        match horsies_core::text_forms::FeedPositionText::parse(text) {
            Ok(core) => Ok(FeedPosition { core }),
            Err(error) => Err(crate::link::invalid_text(&error)),
        }
    }
}

impl PartialOrd for FeedPosition {
    fn partial_cmp(&self, other: &FeedPosition) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FeedPosition {
    fn cmp(&self, other: &FeedPosition) -> std::cmp::Ordering {
        (self.core.group, self.core.within).cmp(&(other.core.group, other.core.within))
    }
}

/// A token of one seen change of a state or a published value; a later wait gives the next change after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeToken {
    core: horsies_core::text_forms::ChangeTokenText,
}

impl ChangeToken {
    pub(crate) fn of_core(core: horsies_core::text_forms::ChangeTokenText) -> ChangeToken {
        ChangeToken { core }
    }
    pub(crate) fn to_core(&self) -> horsies_core::text_forms::ChangeTokenText {
        self.core.clone()
    }
    pub fn to_text(&self) -> String {
        crate::link::text_of(self.core.to_text())
    }
    pub fn parse(text: &str) -> Result<ChangeToken, InvalidCall> {
        match horsies_core::text_forms::ChangeTokenText::parse(text) {
            Ok(core) => Ok(ChangeToken { core }),
            Err(error) => Err(crate::link::invalid_text(&error)),
        }
    }
}

/// A seen value, its token, and how many changes the reader skipped.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Seen<V> {
    pub value: V,
    pub token: ChangeToken,
    pub skipped: u32,
}

/// The cursor of the next page of a list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageCursor {
    text: String,
}

impl PageCursor {
    /// The cursor of a core cursor text form.
    pub(crate) fn of_text(text: String) -> PageCursor {
        PageCursor { text }
    }
    pub(crate) fn of_core(core: &horsies_core::text_forms::PageCursorText) -> PageCursor {
        PageCursor {
            text: crate::link::text_of(core.to_text()),
        }
    }
    /// The text of the cursor, which each list of the core reads with its own cursor type.
    pub(crate) fn as_text(&self) -> &str {
        &self.text
    }
    pub fn to_text(&self) -> String {
        self.text.clone()
    }
    pub fn parse(text: &str) -> Result<PageCursor, InvalidCall> {
        match horsies_core::text_forms::PageCursorText::parse(text) {
            Ok(_) => Ok(PageCursor {
                text: text.to_owned(),
            }),
            Err(error) => Err(crate::link::invalid_text(&error)),
        }
    }
}

impl_display_text!(
    TaskRunId,
    WorkflowRunId,
    QuarantineId,
    WorkerId,
    FeedPosition,
    ChangeToken,
    PageCursor
);

/// One page of a list (at most the page size asked; 1 to 1,000). `next_page`: `None` at the end.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_page: Option<PageCursor>,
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
/// numbers restart at 1 in every attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputPosition {
    pub attempt: u32,
    pub number: u32,
}

/// `wait_output`: new chunks of attempt `attempt` after the position asked (at most 1,000 chunks / 4 MiB per read;
/// `end_marker`: the output reached its bound at this chunk), or no more output can come because the task run ended
/// and all chunks after the requested position were read.
#[derive(Debug, Clone)]
pub enum OutputRead {
    Chunks {
        attempt: u32,
        chunks: Vec<OutputChunk>,
        end_marker: Option<u32>,
    },
    Done {
        end: RunEndKind,
    },
}

/// Why a running body is asked to stop (8 causes). `ClaimLost`: the attempt no longer holds its claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    pub requested_at: DateTime<Utc>,
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules, queues, limits, the feed, workers and health
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleStateCode {
    Firing,
    Paused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    pub next_fire_at: Option<DateTime<Utc>>,
}

/// A schedule fire that created (or matched an existing) run. `already_fired`: true when a manual fire matched an already-fired slot.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FiredRun {
    pub fire_time: DateTime<Utc>,
    pub run: crate::results::RunId,
    pub skipped_before: u32,
    pub already_fired: bool,
}

/// A schedule fire time that made no run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FireRefused {
    pub fire_time: DateTime<Utc>,
    pub code: FireRefusalCode,
    pub skipped_before: u32,
}

/// One fire entry in a schedule's fire history: the run that it made, or why it made none.
#[derive(Debug, Clone)]
pub enum Fire {
    Fired(FiredRun),
    Refused(FireRefused),
}

/// Why a fire time made no run: one of five causes (a subset of [`RefusalCode`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FireRefusalCode {
    IdRangeClosed,
    RunLimitFull,
    QueueNotServedForTaskMode,
    ValueOverRegisteredLimit,
    FireTimeTakenByAnotherRun,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    /// The seed that the database stored when the limit was first registered; every reader sees the same value.
    pub initial_max_open: u32,
    pub when_full: WhenFull,
}

/// `set_max_open` committed. `holders_above`: holders over the new bound (they keep their places until they end).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MaxOpenChanged {
    pub max_open: u32,
    pub holders_above: u32,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FeedReaderRegistered {
    pub position: FeedPosition,
    pub already_registered: bool,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct FeedReaderRemoved {
    pub already_absent: bool,
}

/// Where a new feed reader starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedStart {
    Now,
    Oldest,
    /// After this position (exclusive, as `read(after)`).
    After(FeedPosition),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStateCode {
    Live,
    DrainRequested,
    DeclaredDead,
}

/// State of a worker's telemetry endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelemetryState {
    Off,
    Binding,
    Serving,
    Down,
}

/// State of a worker child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildProcessState {
    Serving,
    Draining,
    KilledExitNotSeen,
}

/// One child process tracked in a worker snapshot (at most 64 listed per worker).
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
    pub started_at: DateTime<Utc>,
    pub snapshot_at: DateTime<Utc>,
    pub last_beat_at: DateTime<Utc>,
    pub memory_bytes: Option<u64>,
    pub children_memory_bytes: Option<u64>,
    pub cpu_millicores: Option<u32>,
    pub attempts_running: u32,
    pub attempts_claimed: u32,
    pub wake_ups_running: u32,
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

/// One worker of a health report: one that wrote a snapshot, or one that has registered and wrote none yet.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant, reason = "frozen v9 public API enum")]
pub enum WorkerEntry {
    Reported(WorkerFacts),
    WithoutSnapshot {
        id: WorkerId,
        state: WorkerStateCode,
        started_at: DateTime<Utc>,
        last_beat_at: DateTime<Utc>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthCheckName {
    /// Database schema matches this client version.
    Schema,
    /// Future time-bounded id ranges are pre-created for upcoming writes.
    FutureIdRanges,
    /// Registered feed readers are keeping up within their configured lag bounds.
    FeedReaderLag,
    /// Every registered task has at least one live worker carrying its body.
    TaskBodyMissing,
    /// Feed sequencer pending rows and oldest unsequenced event age.
    FeedSequencerLag,
    /// Oldest open run pinning retention ranges.
    PinnedRanges,
    /// Ending workflow runs are draining within their end windows.
    EndingRuns,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    pub registered_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RegisteredWorkflow {
    pub name: String,
    pub versions: Vec<RegisteredVersion>,
}

/// Why a worker process exited (its process exit code is the variant's place, from 0).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    /// An operator's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end.
    QuarantineLiftedByOperatorCancel,
    /// A run's cancel lifted the quarantine of a run that was quarantined while ending. The run keeps its intended end.
    QuarantineLiftedByRunCancel,
}

/// The code of a declared error, as an event carries it. Feed and history events never carry the error's data; read
/// the run's outcome for the full [`EncodedError`].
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
    /// An operator cancel stopped the task run while it was running (its attempt ended at the stop request).
    StoppedAtStopRequest,
}

/// The code of a failed attempt that a retry followed.
#[derive(Debug, Clone)]
pub enum AttemptFailureCode {
    BuiltIn(BuiltInCode),
    DeclaredError(DeclaredErrorCode),
}

/// The cause on a workflow run end event. `BuiltIn` appears when horsies fails a workflow run with a built-in code,
/// for example `ResultTooLarge`; it is the code that `SystemFailure.code` reports for that run.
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
    Sent {
        run: TaskRunId,
        task_name: String,
        origin: Origin,
    },
    Ended {
        run: TaskRunId,
        end: RunEndKind,
        cause: Option<TaskRunEndCause>,
    },
    AttemptSuperseded {
        run: TaskRunId,
        attempt: u32,
        code: AttemptFailureCode,
    },
}

/// Why an end hook did not start a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndHookNotStartedCause {
    DepthLimitReached,
    RunLimitFull,
    /// A later deploy made the target task a database step task, which runs only inside a wake-up.
    TargetIsNotAQueuedTask,
}

/// Kind of duplicate workflow inbox item that was dropped when applied to a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InboxItemKind {
    StepEnded,
    SignalArrived,
    ChildEnded,
    Command,
    OtherRunChanged,
    ReplyArrived,
}

/// One group of suspect runs from a shared child process death incident.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SuspectGroup {
    pub name: String,
    pub workflow_version: Option<u16>,
    pub count: u32,
    pub already_suspects: u32,
    pub runs: Vec<crate::results::RunId>,
}

/// An event of a workflow run (its history; the feed holds the same events).
#[derive(Debug, Clone)]
pub enum WorkflowRunEvent {
    Started {
        run: WorkflowRunId,
        workflow_name: String,
        workflow_version: u16,
        origin: Origin,
    },
    /// `cause` is `None` when `end == RunEndKind::Completed`.
    Ended {
        run: WorkflowRunId,
        end: RunEndKind,
        cause: Option<WorkflowRunEndCause>,
    },
    SignalAccepted {
        run: WorkflowRunId,
        signal: String,
        delivery: SignalDelivery,
    },
    SignalConsumed {
        run: WorkflowRunId,
        signal: String,
        step: u32,
    },
    SignalNotConsumedAtEnd {
        run: WorkflowRunId,
        signal: String,
    },
    WakeUpEnded {
        run: WorkflowRunId,
        began_at: DateTime<Utc>,
        ended_at: DateTime<Utc>,
        steps_recorded: u32,
        ended_how: WakeUpEndCode,
        exit_kind: Option<ChildProcessExitKind>,
        exit_value: Option<i32>,
        generation: u64,
        worker: WorkerId,
    },
    StateChanged {
        run: WorkflowRunId,
        state: WorkflowRunStateCode,
        cause: StateChangeCause,
    },
    /// No `detail` (it can hold user exception text); read the run's [`Quarantine`] for it.
    Quarantined {
        run: WorkflowRunId,
        quarantine_id: QuarantineId,
        reason: QuarantineReason,
        since: DateTime<Utc>,
    },
    /// A command that changed no state was applied to workflow run `run` (a `cancel` that only widened the policy of an
    /// ending run, or a `move_to_version`). `issued_by` is `None` for an operator command.
    CommandApplied {
        run: WorkflowRunId,
        command: WorkflowCommand,
        reason: String,
        issued_by: Option<crate::results::RunId>,
    },
    EndRequested {
        run: WorkflowRunId,
        window_ends_at: DateTime<Utc>,
        reason: String,
    },
    /// `step` is `Some` for a step end hook and `None` for a run end hook; `step` and `hook` are 1-based.
    EndHookNotStarted {
        run: WorkflowRunId,
        step: Option<u32>,
        hook: u32,
        code: EndHookNotStartedCause,
    },
    /// A parent workflow ended and released a child started with `ChildAtParentEnd::KeepRunning`.
    ChildStepReleased {
        run: WorkflowRunId,
        step: u32,
        child: WorkflowRunId,
    },
    StepRecorded {
        run: WorkflowRunId,
        step: u32,
        kind: StepKind,
        state: StepStateCode,
    },
    /// A duplicate inbox item (matching an already-recorded delivery) was dropped.
    DuplicateInboxItemDropped {
        run: WorkflowRunId,
        item_kind: InboxItemKind,
    },
    VersionMoved {
        run: WorkflowRunId,
        version: u16,
    },
    VersionMoveRefused {
        run: WorkflowRunId,
        version: u16,
        detail: String,
    },
}

/// How a workflow wake-up ended (21 codes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpEndCode {
    /// The body waited; the run suspends until its next wake-up.
    Suspended,
    /// The wake-up ended and the run is due again at once.
    ReArmed,
    /// The wake-up reached its slice and gave its seat to other work.
    Yielded,
    /// The run ended in this wake-up.
    WorkflowRunEnded,
    /// The run was quarantined in this wake-up.
    QuarantinedWorkflowRun,
    /// The run rolled over into a new segment.
    NewSegment,
    /// The worker's drain time passed before the wake-up ended.
    WorkerShutdownDrainBound,
    /// The wake-up's child process crashed with this wake-up alone in it.
    CrashedAloneInFreshChildProcess,
    /// The wake-up passed the wake-up time limit, alone in its child process.
    TimeLimitAloneInOwnCode,
    /// The worker was declared dead.
    WorkerLost,
    /// The shared child process was lost with other occupants; the wake-up is not the culprit.
    LostWithSharedChildProcess,
    /// The child process was killed because another occupant blocked the shared event loop.
    KilledAsNeighbourOfBlockedLoop,
    /// This wake-up blocked the shared event loop.
    BlockedSharedEventLoop,
    /// The wake-up was stuck and its child process was killed.
    StuckChildKilled,
    /// The wake-up ended without a recorded end; the next claim closed it.
    EndNotRecorded,
    /// A reused child process died with this wake-up in it.
    LostInReusedChildProcess,
    /// The wake-up passed the wake-up time limit on a shared seat.
    TimeLimitOnSharedSeat,
    /// The wake-up passed the wake-up time limit inside a database call.
    TimeLimitInDatabaseCall,
    /// The child process was killed because another occupant was stuck.
    KilledAsNeighbourOfStuckOccupant,
    /// The seat lease of the wake-up expired.
    SeatOccupantLeaseExpired,
    /// The seat failed with a defect.
    SeatDefect,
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
    /// A shared child process died unexpectedly; each suspect attempt runs alone in an isolated child process to identify the culprit.
    ChildProcessIncident {
        incident_id: i64,
        worker: WorkerId,
        execution_mode: ExecutionKind,
        exit_kind: ChildProcessExitKind,
        exit_value: Option<i32>,
        suspect_count: u16,
        suspects: IncidentSuspects,
    },
    ScheduleFireRefused {
        schedule: String,
        fire: FireRefused,
    },
}

/// An event with its own feed position and commit time. Pass `position` as `after` to resume at the next event.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EventAtPosition<E> {
    pub event: E,
    pub position: FeedPosition,
    pub at: DateTime<Utc>,
}

/// A feed read: a window of at most 1,000 events in feed order, or no event after the position within the wait. A reader
/// that saves the position of an event and crashes passes it as `after` and resumes at the next event.
#[derive(Debug, Clone)]
pub enum FeedRead {
    Window {
        events: Vec<EventAtPosition<FeedEvent>>,
        last_position: FeedPosition,
    },
    Empty {
        position: FeedPosition,
    },
}
