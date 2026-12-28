//! The defects of the core: a programmer defect or a failure that no
//! catalog names.
//!
//! A defect is never returned. The core raises it as a panic payload
//! ([`PerennialDefect::raise`]), and a binding converts the payload at its one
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
    /// The text of the subject, as v9 `PerennialDefect.subject`. Pure.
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
    /// A code text that is not five digits or uppercase letters.
    CodeMalformed,
    /// The driver reported no SQLSTATE code at all.
    NoCode,
}

impl fmt::Display for UnclassifiedSqlState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(code) => write!(formatter, "{code}"),
            Self::CodeMalformed => formatter.write_str("a malformed code"),
            Self::NoCode => formatter.write_str("no SQLSTATE code"),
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
    /// A column of the registry holds a code outside its closed set.
    RegistryCode,
    /// The client family column does not decode.
    ClientFamilyColumn,
    /// The installation row does not decode.
    InstallationRow,
    /// A stored feed group or one of its events does not decode.
    FeedGroup,
    /// A stored record of a caller command does not read: it names an entry
    /// that no command of the outbox holds.
    CommandRecord,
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
    /// The state of a durable wait (its members, or the digest form of its
    /// call) does not write as JSON: the core builds it from numbers, texts
    /// and lists, so it always writes.
    DurableWaitStateNotWritable,
    /// A staged history row broke its read contract.
    HistoryReadContract,
    /// A claim, release or settle row broke its row contract.
    ClaimContract,
    /// An engine caller ended a workflow run as cancelled or expired with no
    /// ending cause; the end function refuses it before it writes.
    EndingCauseMissing,
    /// The database settings were refused at a connect, after the check of the
    /// client passed them.
    SettingsRefusedAfterCheck,
    /// The worker settings or the definitions were refused when the worker
    /// started, after the check of the client passed them.
    WorkerSettingsRefusedAfterCheck,
    /// A service loop of a serving worker ended or panicked while the worker
    /// served, or a task of the worker that settles an end or that serves a
    /// child slot panicked.
    WorkerServiceLoopDied,
    /// The operating system did not start the beat writer or the watchdog
    /// thread of a starting worker. The process supervisor restarts the
    /// worker.
    BeatThreadsNotStarted,
    /// The operating system did not start the spawner thread of the children
    /// of a starting worker. The process supervisor restarts the worker.
    ChildSpawnerNotStarted,
    /// The registration of a starting worker met a takeover refusal: only
    /// the takeover of the registry refresh makes one, and a worker that has
    /// just registered is registered and live.
    TakeoverRefusedAtRegistration,
    /// The registration code broke one of its own invariants.
    RegistryInvariantBroken,
    /// The URL of a pool does not keep a transaction (statement pooling).
    StatementPooledUrl,
    /// A statement ran on a transaction that an earlier statement aborted.
    StatementOnAbortedTransaction,
    /// A read call met the answer "outcome unknown", which only a write gives.
    ReadAnsweredOutcomeUnknown,
    /// The fault seam of a test runtime changed the type of the answer of an operation.
    FaultSeamChangedAnswer,
    /// An operation asked for a new build in a call that cannot build it again:
    /// the call ran a value made with remembered options of the registry, or the
    /// value of its second build asked again.
    NewBuildAskedWhereNoneFollows,
    /// A value that repeats a lost call from its text ran as a first copy: the
    /// call `repeat` runs only the repeat copy of it.
    RepeatByTextRanAsFirstCopy,
    /// A start with a remembered retention class names no workflow version: a
    /// pool remembers a class by its version, and the read of a lost call text
    /// refuses such a start.
    RememberedClassWithoutVersion,
    /// An attempt call ran with the app as its origin: no attempt makes it.
    AttemptCallOutsideAttempt,
    /// An attempt call names a task run other than the run of its attempt.
    AttemptCallOfAnotherRun,
    /// An output append answered a row that its call did not ask for, or met
    /// an argument that its types make impossible.
    OutputAppendContract,
    /// A publish or a read of a task run value met an argument that its types
    /// make impossible, or a codec failure that its role cannot make.
    PublishedValueContract,
    /// The task run row of a live attempt is missing.
    AttemptRunRowMissing,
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
    /// The detail of a command answer that the core wrote is above the most
    /// that a stored answer holds.
    AnswerDetailOverMaximum,
    /// A stored apply refusal is one that the verb of its held call never
    /// answers (a key conflict of a call with no key, a batch item refusal of
    /// a single call).
    HeldRefusalOutsideItsVerb,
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
    /// A call of `attempt.app` was made on an attempt that no client serves (a
    /// worker that tests start without a client).
    AttemptServesNoApp,
    /// The build of a call of an attempt read the checked inputs of a client:
    /// an attempt has the facts of its app only.
    ClientInputsReadInAttempt,
    /// A call that runs an operation value in this process was made on an
    /// attempt whose calls travel to the worker parent.
    RelayedAttemptRanHere,
    /// The reply of the worker parent to a typed call of a task child is not
    /// the reply of that call.
    RelayedReplyUnreadable,
    /// The link of the attempt relay ended while a call waited for its
    /// reply: the process is ending.
    RelayLinkEnded,
    /// The worker parent could not run a relayed call; it logged the defect
    /// with its subject and cause.
    RelayedCallFailedInParent,
}

/// Why the core cannot say that the transaction of the caller is aborted
/// after a failed call: what the abort statement gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AbortNotConfirmed {
    /// The abort statement could not be built.
    StatementNotBuilt,
    /// The abort statement ran to its end: the transaction is still open.
    StatementSucceeded,
    /// The driver failed the statement with no answer of the server (no
    /// SQLSTATE, a malformed one, or an error of the driver itself): the
    /// transaction may be open.
    NoServerAnswer,
}

impl AbortNotConfirmed {
    /// The words of the cause, for the text of the defect. Pure.
    pub const fn words(self) -> &'static str {
        match self {
            Self::StatementNotBuilt => "the abort statement could not be built",
            Self::StatementSucceeded => "the abort statement ran to its end",
            Self::NoServerAnswer => "the abort statement got no answer of the server",
        }
    }
}

/// A programmer defect or a failure that no catalog names. Never returned:
/// raised as a panic payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PerennialDefect {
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
    /// The database answered with a SQLSTATE that Perennial does not classify.
    UnrecognizedSqlState { sqlstate: UnclassifiedSqlState },
    /// A stored value or a row broke the contract that the core reads it with.
    StoredValueCorrupt { what: StoredWhat },
    /// A core invariant is broken.
    ContractBroken { what: ContractDefect },
    /// A call answered a refusal that its v9 union does not hold: a code of
    /// the catalog outside the union, or a refusal that has no code yet.
    RefusalOutsideCallContract { code: RefusalCode },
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
    /// A notice handler was registered past the most that an app takes.
    NoticeHandlerLimitReached,
    /// A durable context call was made while another context call runs.
    DurableContextCallWhileAnotherRuns,
    /// A body ended with the suspend token, and no suspend was armed.
    SuspendTokenWithoutSuspend,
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
    /// The core panicked with a payload that is not a Perennial defect.
    CorePanicked { message: BoundedText },
    /// A failed call in the caller's transaction could not be made to leave
    /// the transaction able only to roll back: the commit of the caller could
    /// store a half.
    CallerTransactionNotAborted { cause: AbortNotConfirmed },
    /// The worker did not start, for a setting that the check of the client
    /// passed or for a thread that the operating system did not start. The
    /// text is the refusal of the start: it names the setting or the cause.
    WorkerStartRefused { refusal: BoundedText },
    /// The caller's driver failed a statement with an error that did not come
    /// from the server and did not lose the connection (encoding, decoding or
    /// another failure of the driver itself). `message` has the text of the
    /// driver.
    CallerDriverFailed { message: BoundedText },
    /// A test runtime could not go on, for a cause that no database condition
    /// clears (a body that does not end, a definition with no body). `message`
    /// names the cause.
    TestRuntimeStepFailed { message: BoundedText },
}

/// The catalog of the defect causes, as the variant names of [`DefectCause`].
/// The code generators render it for the hosts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::CodeCatalog)]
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
    /// The database answered with a SQLSTATE that Perennial does not classify.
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
    /// A notice handler was registered past the most that an app takes.
    NoticeHandlerLimitReached,
    /// A durable context call was made while another context call runs.
    DurableContextCallWhileAnotherRuns,
    /// A body ended with the suspend token, and no suspend was armed.
    SuspendTokenWithoutSuspend,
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
    /// The core panicked with a payload that is not a Perennial defect.
    CorePanicked,
    /// A failed call in the caller's transaction could not be made to leave
    /// the transaction able only to roll back.
    CallerTransactionNotAborted,
    /// The worker did not start, and no code of serve names the cause.
    WorkerStartRefused,
    /// The driver of the caller's transaction failed a statement by itself:
    /// the error did not come from the server.
    CallerDriverFailed,
    /// A test runtime could not go on, for a cause that no database condition
    /// clears.
    TestRuntimeStepFailed,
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
            Self::NoticeHandlerLimitReached => DefectCauseCode::NoticeHandlerLimitReached,
            Self::DurableContextCallWhileAnotherRuns => {
                DefectCauseCode::DurableContextCallWhileAnotherRuns
            }
            Self::SuspendTokenWithoutSuspend => DefectCauseCode::SuspendTokenWithoutSuspend,
            Self::AttemptPublishInInlineStep => DefectCauseCode::AttemptPublishInInlineStep,
            Self::NodeValueUsedOutsideInput => DefectCauseCode::NodeValueUsedOutsideInput,
            Self::DeclaredErrorNotInUnion => DefectCauseCode::DeclaredErrorNotInUnion,
            Self::HostCallbackTimedOut => DefectCauseCode::HostCallbackTimedOut,
            Self::TestRuntimeRecoveryFailed => DefectCauseCode::TestRuntimeRecoveryFailed,
            Self::CorePanicked { .. } => DefectCauseCode::CorePanicked,
            Self::CallerTransactionNotAborted { .. } => {
                DefectCauseCode::CallerTransactionNotAborted
            }
            Self::WorkerStartRefused { .. } => DefectCauseCode::WorkerStartRefused,
            Self::CallerDriverFailed { .. } => DefectCauseCode::CallerDriverFailed,
            Self::TestRuntimeStepFailed { .. } => DefectCauseCode::TestRuntimeStepFailed,
        }
    }

    /// The text of the cause, as v9 `PerennialDefect.cause`. Pure.
    pub fn text(&self) -> String {
        match self {
            Self::AppCallInsideWorkerChildProcess => "the app was called inside a worker child process; a body uses its attempt or its context".to_owned(),
            Self::BlockingClientOnEventLoop => "a blocking client call was made on a thread that runs an event loop".to_owned(),
            Self::ClientCallInsideHostCallback => "a client call was made inside a host callback that the core waits for; the call could wait for itself".to_owned(),
            Self::ClientUsedAfterClose => "the client was used after it was closed".to_owned(),
            Self::ClientClosedDuringCall => "the client was closed while a call was in flight".to_owned(),
            Self::UnrecognizedSqlState { sqlstate } => format!("the database answered with a SQLSTATE that Perennial does not classify: {sqlstate}"),
            Self::StoredValueCorrupt { what } => format!("a stored value or a row broke the contract that the core reads it with: {what:?}"),
            Self::ContractBroken { what } => format!("a core invariant is broken: {what:?}"),
            Self::RefusalOutsideCallContract { code } => format!("a call answered a refusal that its v9 union does not hold: {code:?}"),
            Self::CallShapeRefused { path } => format!("the call metadata does not have the shape of its operation: {}", path.as_str()),
            Self::ProcessForkedAfterRuntimeStart => "the process forked after the core started its runtime".to_owned(),
            Self::ProcessRuntimeStartRefused => "the operating system refused the threads of the core runtime".to_owned(),
            Self::LostReplyNotArmable => "the lost reply of this call cannot be armed in a test runtime".to_owned(),
            Self::NoticeHandlerWithoutWorker => "a notice handler was registered on a client that has no worker".to_owned(),
            Self::NoticeHandlerAfterServeStarted => "a notice handler was registered after serve started".to_owned(),
            Self::NoticeHandlerLimitReached => "a notice handler was registered past the most that an app takes".to_owned(),
            Self::DurableContextCallWhileAnotherRuns => "a durable context call was made while another context call runs".to_owned(),
            Self::SuspendTokenWithoutSuspend => "a body ended with the suspend token, and no suspend was armed".to_owned(),
            Self::AttemptPublishInInlineStep => "an inline step published a value, and an inline step has no queue entry to publish for".to_owned(),
            Self::NodeValueUsedOutsideInput => "a graph node value was used outside the input of a node".to_owned(),
            Self::DeclaredErrorNotInUnion => "a body returned a declared error that its error union does not hold".to_owned(),
            Self::HostCallbackTimedOut => "a host callback did not return within its bound".to_owned(),
            Self::TestRuntimeRecoveryFailed => "the test runtime could not recover after a crash".to_owned(),
            Self::CorePanicked { message } => format!("the core panicked with a payload that is not a Perennial defect: {}", message.as_str()),
            Self::CallerTransactionNotAborted { cause } => format!("a failed call in the caller's transaction could not leave the transaction able only to roll back: {}", cause.words()),
            Self::WorkerStartRefused { refusal } => format!("the worker did not start: {}", refusal.as_str()),
            Self::CallerDriverFailed { message } => format!("the driver of the caller's transaction failed a statement by itself, not by an answer of the server: {}", message.as_str()),
            Self::TestRuntimeStepFailed { message } => format!("the test runtime cannot go on: {}", message.as_str()),
        }
    }
}

impl fmt::Display for PerennialDefect {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "perennial defect at {}: {}",
            self.subject.text(),
            self.cause.text()
        )
    }
}

impl std::error::Error for PerennialDefect {}

impl PerennialDefect {
    /// Raises the defect as a panic payload. A binding converts the payload
    /// with [`defect_of_panic`]; the Rust client lets it unwind. A process
    /// that has created a client or a worker prints the subject and cause of
    /// the defect from its panic hook.
    pub fn raise(self) -> ! {
        std::panic::panic_any(self)
    }
}

/// The defect of a panic payload, at the edge of a binding. A
/// [`PerennialDefect`] payload is returned as it is; a text payload becomes
/// [`DefectCause::CorePanicked`] with the text cut to its bound; any other
/// payload becomes one with a fixed text. `subject` is where the panic
/// crossed the edge. Pure.
pub fn defect_of_panic(payload: Box<dyn Any + Send>, subject: DefectSubject) -> PerennialDefect {
    let payload = match payload.downcast::<PerennialDefect>() {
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
    PerennialDefect {
        subject,
        cause: DefectCause::CorePanicked { message },
    }
}
