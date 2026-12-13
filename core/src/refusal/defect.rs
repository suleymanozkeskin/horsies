//! The defects of the core: a programmer defect or a failure that no
//! catalog names.
//!
//! A defect is never returned. The core raises it as a panic payload
//! ([`HorsiesDefect::raise`]), and a binding converts the payload at its one
//! edge ([`defect_of_panic`]). Each cause is a variant of the closed
//! [`DefectCause`], so a host renders the generated text and holds no copy of it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::any::Any;
use std::fmt;

use crate::catalog::CodeEnum;
use crate::core::history::rerun::SqlStateCode;
use crate::operations::CallName;
use crate::refusal::code::RefusalCode;
use crate::refusal::subject::RegisteredName;
use crate::refusal::text::BoundedText;

/// The part of the core that detected a defect that no call names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CoreComponent {
    /// The shared steps of a call.
    Dispatch,
    /// The conversion of an error into a refusal.
    Conversion,
    /// The client handle: its connect, its guards and its close.
    ClientHandle,
    /// The runtime of the process.
    ProcessRuntime,
    /// The context of a durable wake-up.
    DurableContext,
    /// The child host.
    ChildHost,
    /// A callback into the host language.
    HostCallback,
    /// The test runtime.
    TestRuntime,
}

/// Where a defect was detected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefectSubject {
    /// A call of the public API.
    Call(CallName),
    /// A definition, by its registered name.
    Definition(RegisteredName),
    /// A part of the core.
    Component(CoreComponent),
}

impl DefectSubject {
    /// The text of the subject, as v9 `HorsiesDefect.subject`. Pure.
    pub fn text(&self) -> String {
        match self {
            Self::Call(call) => call.wire_value().to_owned(),
            Self::Definition(name) => name.as_str().to_owned(),
            Self::Component(component) => component_text(*component).to_owned(),
        }
    }
}

const fn component_text(component: CoreComponent) -> &'static str {
    match component {
        CoreComponent::Dispatch => "dispatch",
        CoreComponent::Conversion => "conversion",
        CoreComponent::ClientHandle => "client handle",
        CoreComponent::ProcessRuntime => "process runtime",
        CoreComponent::DurableContext => "durable context",
        CoreComponent::ChildHost => "child host",
        CoreComponent::HostCallback => "host callback",
        CoreComponent::TestRuntime => "test runtime",
    }
}

/// The path of the member of a call metadata that does not fit: at most
/// [`HOST_TEXT_MAXIMUM_BYTES`](crate::refusal::text::HOST_TEXT_MAXIMUM_BYTES) bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WirePath(BoundedText);

impl WirePath {
    /// The path `path`, cut to its bound. Pure.
    pub fn new(path: &str) -> Self {
        Self(BoundedText::new(path))
    }

    /// The path text.
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

/// The SQLSTATE that the database classification does not know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UnclassifiedSqlState {
    /// A well-formed code that no classification names.
    Code(SqlStateCode),
    /// A code that is not five digits or uppercase letters.
    CodeMalformed,
}

impl fmt::Display for UnclassifiedSqlState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(code) => write!(formatter, "{code}"),
            Self::CodeMalformed => formatter.write_str("a malformed code"),
        }
    }
}

/// What a stored value or a row broke: one variant per reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoredWhat {
    /// A row of a core statement does not have the shape of its reader.
    RowShape,
    /// A stored JSON text does not read back.
    SerializedJson,
    /// A task status text is outside the closed statuses.
    TaskStatusText,
    /// An execution class text is outside the closed classes.
    ExecutionClassText,
    /// A workflow node holds a status outside the closed statuses.
    WorkflowNodeStatus,
    /// The client family column does not decode.
    ClientFamilyColumn,
    /// The installation row does not decode.
    InstallationRow,
    /// A stored feed group or one of its events does not decode.
    FeedGroup,
}

/// The core invariants that a broken path can break: one variant per
/// invariant, never free text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ContractDefect {
    /// A terminalization statement broke its wire contract.
    TerminalizationContract,
    /// A request type of the wire refused a value and named no argument of the
    /// call.
    WireValueRefusedWithoutField,
    /// An answer of an operation does not write as the shape that it states.
    WireAnswerNotWritable,
    /// A staged history row broke its read contract.
    HistoryReadContract,
    /// A claim, release or settle row broke its row contract.
    ClaimContract,
    /// A claim argument is outside the range of the claim function.
    InvalidClaimArgument,
    /// An engine caller ended a workflow run as cancelled or expired with no
    /// ending cause; the end function refuses it before it writes.
    EndingCauseMissing,
    /// A 0.8 broker error reached a v9 call that never makes it.
    OldBrokerVariant,
    /// The database settings were refused at a connect, after the check of the
    /// client passed them.
    SettingsRefusedAfterCheck,
    /// The worker settings or the definitions were refused when the worker
    /// started, after the check of the client passed them.
    WorkerSettingsRefusedAfterCheck,
    /// A service loop of a serving worker ended or panicked while the worker
    /// served.
    WorkerServiceLoopDied,
    /// The URL of a pool does not keep a transaction (statement pooling).
    StatementPooledUrl,
    /// A statement ran on a transaction that an earlier statement aborted.
    StatementOnAbortedTransaction,
    /// A read call met the answer "outcome unknown", which only a write gives.
    ReadAnsweredOutcomeUnknown,
    /// The fault seam of a test runtime changed the type of the answer of an operation.
    FaultSeamChangedAnswer,
    /// An attempt call ran with the app as its origin: no attempt makes it.
    AttemptCallOutsideAttempt,
    /// An attempt call names a task run other than the run of its attempt.
    AttemptCallOfAnotherRun,
    /// An output chunk was numbered with a gap: the chunk before it is missing.
    OutputSequenceGap,
    /// An output append answered a row that its call did not ask for, or met
    /// an argument that its types make impossible.
    OutputAppendContract,
    /// A publish or a read of a task run value met an argument that its types
    /// make impossible, or a codec failure that its role cannot make.
    PublishedValueContract,
    /// The task run row of a live attempt is missing.
    AttemptRunRowMissing,
    /// The caller's driver failed a statement with an error that did not come
    /// from the server and did not lose the connection (encoding, decoding or
    /// another failure of the driver itself).
    CallerDriverFailedOutsideTheServer,
    /// The core built a caller statement that does not fit its own
    /// declaration.
    CallerStatementRefusedByTheCore,
    /// The driver's answer to a caller statement, or a row of it, does not fit
    /// the shape or the columns that the statement declares.
    CallerDriverAnswerRefused,
    /// A refusal that names a fact of the refused run (its key, its workflow
    /// name) reached the conversion before the call read that fact.
    RefusalFactsNotRead,
    /// A read ended with an error that only another read makes.
    ReadErrorOfAnotherRead,
    /// A stored apply refusal says that a run id exists already: the ids of
    /// runs are unique, so the stored answer is wrong.
    RunIdAlreadyExists,
    /// A held command of the caller's transaction has a payload that the core
    /// wrote and cannot read back.
    HeldCommandPayloadMalformed,
    /// A batch error named an item index that no batch has.
    BatchItemIndexOutOfRange,
    /// A lost call keeps no run id, and its answer must name one.
    RepeatRecordHasNoRun,
    /// A constant of the core is outside the bound of its own type.
    ConstantOutsideItsBound,
    /// The broker refused a value that its typed request admits: the type and
    /// the broker check disagree.
    TypedValueRefusedByBroker,
    /// The reserved end request signal was refused by the signal send path.
    EndRequestSignalRefused,
    /// A command answered with the answer of another command.
    CommandAnswerOfAnotherCommand,
    /// A command id that the database holds for another command was used
    /// again: ids are minted for one command each.
    CommandIdReused,
    /// A call needs a pool on a separate app database (the answer of a call
    /// deferred into its outbox), and the connected client holds none.
    AppDatabasePoolNotHeld,
}

/// A refusal that a call answered outside its v9 union.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutsideContract {
    /// A code of the flat catalog that the union of the call does not hold.
    Coded(RefusalCode),
    /// A refusal of `serve` that has no code in the catalog yet.
    Uncoded(UncodedServeRefusal),
}

impl OutsideContract {
    /// The refusal of a call whose refusal code is `code`. Pure.
    pub const fn of_code(code: RefusalCode) -> Self {
        Self::Coded(code)
    }
}

/// The refusals of `serve` that v9 has no code for. Each variant is one
/// cause; `proposed_code` is the sibling code that would name it. No two
/// causes share a variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UncodedServeRefusal {
    /// A custom queue of the manifest cannot be served (none, an empty or
    /// long or repeated name, or a cap of 0).
    ServedQueues,
    /// The scheduler settings are outside the bounds of the scheduler.
    SchedulerSettings,
    /// The beat writer or the watchdog thread did not start.
    BeatThreadsNotStarted,
    /// The spawner thread of the children did not start.
    SpawnerNotStarted,
    /// The CPUs that the profile asks for cannot be given.
    WorkerPlacement,
    /// The first generation of the children did not start.
    ChildrenNotStarted,
    /// The threads of the worker process could not be placed.
    WorkerThreadsNotPlaced,
    /// A child baseline is above its memory limit.
    ChildBaselineOverLimit,
    /// The session URL does not keep session state.
    SessionUrlKeepsNoSessionState,
    /// The listener refused the subscription of a channel.
    ListenerSubscriptionRefused,
    /// The LISTEN of an app database relay received no NOTIFY.
    AppRelayListenNotDelivered,
    /// A run limit is registered with another definition.
    RunLimitDefinitionConflict,
    /// A task name is registered with another run limit.
    TaskRunLimitConflict,
    /// A run limit binding and its limit disagree on the scope.
    RunLimitBindingScopeConflict,
    /// A workflow is registered in the other form.
    WorkflowFormConflict,
    /// A workflow version is registered with another definition.
    VersionDefinitionConflict,
    /// A graph version declares a segment step limit.
    SegmentLimitOnGraphVersion,
    /// A durable function version declares no segment step limit.
    SegmentLimitMissing,
    /// A code schedule has the name of a data-owned schedule.
    ScheduleNameOwnedByData,
    /// A registration declaration is invalid.
    InvalidRegistrationDeclaration,
    /// A takeover came from a worker that has no row.
    TakeoverWorkerNotRegistered,
    /// A takeover came from a worker that was declared dead.
    TakeoverWorkerNotLive,
    /// A statement of the registration failed, and the registry kept only its text.
    RegistrationStatementFailed,
}

impl UncodedServeRefusal {
    /// Every cause, in the order of the type.
    pub const ALL: [Self; 23] = [
        Self::ServedQueues,
        Self::SchedulerSettings,
        Self::BeatThreadsNotStarted,
        Self::SpawnerNotStarted,
        Self::WorkerPlacement,
        Self::ChildrenNotStarted,
        Self::WorkerThreadsNotPlaced,
        Self::ChildBaselineOverLimit,
        Self::SessionUrlKeepsNoSessionState,
        Self::ListenerSubscriptionRefused,
        Self::AppRelayListenNotDelivered,
        Self::RunLimitDefinitionConflict,
        Self::TaskRunLimitConflict,
        Self::RunLimitBindingScopeConflict,
        Self::WorkflowFormConflict,
        Self::VersionDefinitionConflict,
        Self::SegmentLimitOnGraphVersion,
        Self::SegmentLimitMissing,
        Self::ScheduleNameOwnedByData,
        Self::InvalidRegistrationDeclaration,
        Self::TakeoverWorkerNotRegistered,
        Self::TakeoverWorkerNotLive,
        Self::RegistrationStatementFailed,
    ];

    /// The code that would name this cause, in the style of the catalog. Pure.
    pub const fn proposed_code(self) -> &'static str {
        match self {
            Self::ServedQueues => "SERVED_QUEUES_REFUSED",
            Self::SchedulerSettings => "SCHEDULER_SETTINGS_REFUSED",
            Self::BeatThreadsNotStarted => "BEAT_THREADS_NOT_STARTED",
            Self::SpawnerNotStarted => "CHILD_SPAWNER_NOT_STARTED",
            Self::WorkerPlacement => "WORKER_PLACEMENT_REFUSED",
            Self::ChildrenNotStarted => "WORKER_CHILDREN_NOT_STARTED",
            Self::WorkerThreadsNotPlaced => "WORKER_THREADS_NOT_PLACED",
            Self::ChildBaselineOverLimit => "CHILD_BASELINE_OVER_LIMIT",
            Self::SessionUrlKeepsNoSessionState => "SESSION_URL_KEEPS_NO_SESSION_STATE",
            Self::ListenerSubscriptionRefused => "LISTENER_SUBSCRIPTION_REFUSED",
            Self::AppRelayListenNotDelivered => "APP_DATABASE_RELAY_LISTEN_NOT_DELIVERED",
            Self::RunLimitDefinitionConflict => "RUN_LIMIT_DEFINITION_CONFLICT",
            Self::TaskRunLimitConflict => "TASK_RUN_LIMIT_CONFLICT",
            Self::RunLimitBindingScopeConflict => "RUN_LIMIT_BINDING_SCOPE_CONFLICT",
            Self::WorkflowFormConflict => "WORKFLOW_FORM_CONFLICT",
            Self::VersionDefinitionConflict => "VERSION_DEFINITION_CONFLICT",
            Self::SegmentLimitOnGraphVersion => "SEGMENT_LIMIT_ON_GRAPH_VERSION",
            Self::SegmentLimitMissing => "SEGMENT_LIMIT_MISSING",
            Self::ScheduleNameOwnedByData => "SCHEDULE_NAME_OWNED_BY_DATA",
            Self::InvalidRegistrationDeclaration => "REGISTRATION_DECLARATION_INVALID",
            Self::TakeoverWorkerNotRegistered => "TAKEOVER_WORKER_NOT_REGISTERED",
            Self::TakeoverWorkerNotLive => "TAKEOVER_WORKER_NOT_LIVE",
            Self::RegistrationStatementFailed => "REGISTRATION_STATEMENT_FAILED",
        }
    }
}

/// A programmer defect or a failure that no catalog names. Never returned:
/// raised as a panic payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HorsiesDefect {
    pub subject: DefectSubject,
    pub cause: DefectCause,
}

/// The closed causes of a defect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefectCause {
    /// The app was called inside a worker child process; a body uses its attempt or its context.
    AppCallInsideWorkerChildProcess,
    /// A blocking client call was made on a thread that runs an event loop.
    BlockingClientOnEventLoop,
    /// A client call was made inside a host callback that the core waits for; the call could wait for itself.
    ClientCallInsideHostCallback,
    /// The client was used after it was closed.
    ClientUsedAfterClose,
    /// The client was closed while a call was in flight.
    ClientClosedDuringCall,
    /// The database answered with a SQLSTATE that horsies does not classify.
    UnrecognizedSqlState { sqlstate: UnclassifiedSqlState },
    /// A stored value or a row broke the contract that the core reads it with.
    StoredValueCorrupt { what: StoredWhat },
    /// A core invariant is broken.
    ContractBroken { what: ContractDefect },
    /// A call answered a refusal that its v9 union does not hold: a code of
    /// the catalog outside the union, or a refusal that has no code yet.
    RefusalOutsideCallContract { refusal: OutsideContract },
    /// The call metadata does not have the shape of its operation.
    CallShapeRefused { path: WirePath },
    /// The process forked after the core started its runtime.
    ProcessForkedAfterRuntimeStart,
    /// The operating system refused the threads of the core runtime.
    ProcessRuntimeStartRefused,
    /// The lost reply of this call cannot be armed in a test runtime.
    LostReplyNotArmable,
    /// A notice handler was registered on a client that has no worker.
    NoticeHandlerWithoutWorker,
    /// A notice handler was registered after serve started.
    NoticeHandlerAfterServeStarted,
    /// A durable context call was made while another context call runs.
    DurableContextCallWhileAnotherRuns,
    /// A body ended with the suspend token, and no suspend was armed.
    SuspendTokenWithoutSuspend,
    /// An inline step wrote output, and an inline step has no output stream.
    AttemptOutputInInlineStep,
    /// An inline step published a value, and an inline step has no queue entry to publish for.
    AttemptPublishInInlineStep,
    /// A graph node value was used outside the input of a node.
    NodeValueUsedOutsideInput,
    /// A body returned a declared error that its error union does not hold.
    DeclaredErrorNotInUnion,
    /// A host callback did not return within its bound.
    HostCallbackTimedOut,
    /// The test runtime could not recover after a crash.
    TestRuntimeRecoveryFailed,
    /// The core panicked with a payload that is not a horsies defect.
    CorePanicked { message: BoundedText },
}

/// The catalog of the defect causes, as the variant names of [`DefectCause`].
/// The code generators render it for the hosts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "refusal", values = "equal_text")]
pub enum DefectCauseCode {
    /// The app was called inside a worker child process; a body uses its attempt or its context.
    AppCallInsideWorkerChildProcess,
    /// A blocking client call was made on a thread that runs an event loop.
    BlockingClientOnEventLoop,
    /// A client call was made inside a host callback that the core waits for; the call could wait for itself.
    ClientCallInsideHostCallback,
    /// The client was used after it was closed.
    ClientUsedAfterClose,
    /// The client was closed while a call was in flight.
    ClientClosedDuringCall,
    /// The database answered with a SQLSTATE that horsies does not classify.
    UnrecognizedSqlState,
    /// A stored value or a row broke the contract that the core reads it with.
    StoredValueCorrupt,
    /// A core invariant is broken.
    ContractBroken,
    /// A call answered a refusal code that its v9 union does not hold.
    RefusalOutsideCallContract,
    /// The call metadata does not have the shape of its operation.
    CallShapeRefused,
    /// The process forked after the core started its runtime.
    ProcessForkedAfterRuntimeStart,
    /// The operating system refused the threads of the core runtime.
    ProcessRuntimeStartRefused,
    /// The lost reply of this call cannot be armed in a test runtime.
    LostReplyNotArmable,
    /// A notice handler was registered on a client that has no worker.
    NoticeHandlerWithoutWorker,
    /// A notice handler was registered after serve started.
    NoticeHandlerAfterServeStarted,
    /// A durable context call was made while another context call runs.
    DurableContextCallWhileAnotherRuns,
    /// A body ended with the suspend token, and no suspend was armed.
    SuspendTokenWithoutSuspend,
    /// An inline step wrote output, and an inline step has no output stream.
    AttemptOutputInInlineStep,
    /// An inline step published a value, and an inline step has no queue entry to publish for.
    AttemptPublishInInlineStep,
    /// A graph node value was used outside the input of a node.
    NodeValueUsedOutsideInput,
    /// A body returned a declared error that its error union does not hold.
    DeclaredErrorNotInUnion,
    /// A host callback did not return within its bound.
    HostCallbackTimedOut,
    /// The test runtime could not recover after a crash.
    TestRuntimeRecoveryFailed,
    /// The core panicked with a payload that is not a horsies defect.
    CorePanicked,
}

impl DefectCause {
    /// The catalog member of this cause. Pure.
    pub const fn code(&self) -> DefectCauseCode {
        match self {
            Self::AppCallInsideWorkerChildProcess => {
                DefectCauseCode::AppCallInsideWorkerChildProcess
            }
            Self::BlockingClientOnEventLoop => DefectCauseCode::BlockingClientOnEventLoop,
            Self::ClientCallInsideHostCallback => DefectCauseCode::ClientCallInsideHostCallback,
            Self::ClientUsedAfterClose => DefectCauseCode::ClientUsedAfterClose,
            Self::ClientClosedDuringCall => DefectCauseCode::ClientClosedDuringCall,
            Self::UnrecognizedSqlState { .. } => DefectCauseCode::UnrecognizedSqlState,
            Self::StoredValueCorrupt { .. } => DefectCauseCode::StoredValueCorrupt,
            Self::ContractBroken { .. } => DefectCauseCode::ContractBroken,
            Self::RefusalOutsideCallContract { .. } => DefectCauseCode::RefusalOutsideCallContract,
            Self::CallShapeRefused { .. } => DefectCauseCode::CallShapeRefused,
            Self::ProcessForkedAfterRuntimeStart => DefectCauseCode::ProcessForkedAfterRuntimeStart,
            Self::ProcessRuntimeStartRefused => DefectCauseCode::ProcessRuntimeStartRefused,
            Self::LostReplyNotArmable => DefectCauseCode::LostReplyNotArmable,
            Self::NoticeHandlerWithoutWorker => DefectCauseCode::NoticeHandlerWithoutWorker,
            Self::NoticeHandlerAfterServeStarted => DefectCauseCode::NoticeHandlerAfterServeStarted,
            Self::DurableContextCallWhileAnotherRuns => {
                DefectCauseCode::DurableContextCallWhileAnotherRuns
            }
            Self::SuspendTokenWithoutSuspend => DefectCauseCode::SuspendTokenWithoutSuspend,
            Self::AttemptOutputInInlineStep => DefectCauseCode::AttemptOutputInInlineStep,
            Self::AttemptPublishInInlineStep => DefectCauseCode::AttemptPublishInInlineStep,
            Self::NodeValueUsedOutsideInput => DefectCauseCode::NodeValueUsedOutsideInput,
            Self::DeclaredErrorNotInUnion => DefectCauseCode::DeclaredErrorNotInUnion,
            Self::HostCallbackTimedOut => DefectCauseCode::HostCallbackTimedOut,
            Self::TestRuntimeRecoveryFailed => DefectCauseCode::TestRuntimeRecoveryFailed,
            Self::CorePanicked { .. } => DefectCauseCode::CorePanicked,
        }
    }

    /// The text of the cause, as v9 `HorsiesDefect.cause`. Pure.
    pub fn text(&self) -> String {
        match self {
            Self::AppCallInsideWorkerChildProcess => "the app was called inside a worker child process; a body uses its attempt or its context".to_owned(),
            Self::BlockingClientOnEventLoop => "a blocking client call was made on a thread that runs an event loop".to_owned(),
            Self::ClientCallInsideHostCallback => "a client call was made inside a host callback that the core waits for; the call could wait for itself".to_owned(),
            Self::ClientUsedAfterClose => "the client was used after it was closed".to_owned(),
            Self::ClientClosedDuringCall => "the client was closed while a call was in flight".to_owned(),
            Self::UnrecognizedSqlState { sqlstate } => format!("the database answered with a SQLSTATE that horsies does not classify: {sqlstate}"),
            Self::StoredValueCorrupt { what } => format!("a stored value or a row broke the contract that the core reads it with: {what:?}"),
            Self::ContractBroken { what } => format!("a core invariant is broken: {what:?}"),
            Self::RefusalOutsideCallContract { refusal } => format!("a call answered a refusal that its v9 union does not hold: {refusal:?}"),
            Self::CallShapeRefused { path } => format!("the call metadata does not have the shape of its operation: {}", path.as_str()),
            Self::ProcessForkedAfterRuntimeStart => "the process forked after the core started its runtime".to_owned(),
            Self::ProcessRuntimeStartRefused => "the operating system refused the threads of the core runtime".to_owned(),
            Self::LostReplyNotArmable => "the lost reply of this call cannot be armed in a test runtime".to_owned(),
            Self::NoticeHandlerWithoutWorker => "a notice handler was registered on a client that has no worker".to_owned(),
            Self::NoticeHandlerAfterServeStarted => "a notice handler was registered after serve started".to_owned(),
            Self::DurableContextCallWhileAnotherRuns => "a durable context call was made while another context call runs".to_owned(),
            Self::SuspendTokenWithoutSuspend => "a body ended with the suspend token, and no suspend was armed".to_owned(),
            Self::AttemptOutputInInlineStep => "an inline step wrote output, and an inline step has no output stream".to_owned(),
            Self::AttemptPublishInInlineStep => "an inline step published a value, and an inline step has no queue entry to publish for".to_owned(),
            Self::NodeValueUsedOutsideInput => "a graph node value was used outside the input of a node".to_owned(),
            Self::DeclaredErrorNotInUnion => "a body returned a declared error that its error union does not hold".to_owned(),
            Self::HostCallbackTimedOut => "a host callback did not return within its bound".to_owned(),
            Self::TestRuntimeRecoveryFailed => "the test runtime could not recover after a crash".to_owned(),
            Self::CorePanicked { message } => format!("the core panicked with a payload that is not a horsies defect: {}", message.as_str()),
        }
    }
}

impl fmt::Display for HorsiesDefect {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "horsies defect at {}: {}",
            self.subject.text(),
            self.cause.text()
        )
    }
}

impl std::error::Error for HorsiesDefect {}

impl HorsiesDefect {
    /// Raises the defect as a panic payload. A binding converts the payload
    /// with [`defect_of_panic`]; the Rust client lets it unwind.
    pub fn raise(self) -> ! {
        std::panic::panic_any(self)
    }
}

/// The defect of a panic payload, at the edge of a binding. A
/// [`HorsiesDefect`] payload is returned as it is; a text payload becomes
/// [`DefectCause::CorePanicked`] with the text cut to its bound; any other
/// payload becomes one with a fixed text. `subject` is where the panic
/// crossed the edge. Pure.
pub fn defect_of_panic(payload: Box<dyn Any + Send>, subject: DefectSubject) -> HorsiesDefect {
    let payload = match payload.downcast::<HorsiesDefect>() {
        Ok(defect) => return *defect,
        Err(other) => other,
    };
    let message = match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(text), _) => BoundedText::new(text),
        (None, Some(text)) => BoundedText::new(text),
        (None, None) => BoundedText::new("the panic payload is not text"),
    };
    HorsiesDefect {
        subject,
        cause: DefectCause::CorePanicked { message },
    }
}
