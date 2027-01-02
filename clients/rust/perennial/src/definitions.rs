//! Definitions: tasks, durable functions, graphs, their specs, their calls, and the values that they declare.
//!
//! A definition is a type that implements [`Task`] or [`BlockingTask`], [`DatabaseStepTask`] or
//! [`BlockingDatabaseStepTask`], [`DurableFunction`] or [`BlockingDurableFunction`], or [`Graph`]. Its name and types
//! are trait items; its spec holds the rest. A definition asks only for decisions: the spec's `new` takes the
//! execution word and the timeout (a workflow: the deadline; the version is a trait constant). The trait says async
//! or blocking. The queue, the retry (none: at most one attempt), the retention and the cancel grace are builder
//! calls with defaults, and `perennial::check` prints every default that a definition uses.

use std::future::Future;
use std::marker::PhantomData;
use std::time::Duration;

use chrono_tz::Tz;
use perennial_core::check::{DefinitionSite, SourceLocation};
use perennial_core::host::MatchKeyRule;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::blocking_forms;
use crate::client::{CallerTransaction, Cluster};
use crate::code_sets::*;
use crate::context::{
    Attempt, AttemptStop, DatabaseStepStop, EndRequested, GraphRunEndHookInput, RunEndHookInput,
    RunStop, SignalArrival, SignalReceived, WorkflowContext,
};
use crate::graph::{GraphBuilder, GraphEnd};
use crate::json_values::{EncodedInput, input_text_of};
use crate::outcomes::{MaybeKeyedSent, MaybeKeyedStarted, MaybeSent, MaybeStarted};
use crate::reasons::*;
use crate::registry::{
    CodeScheduleEntry, DatabaseStepEntry, DatabaseStepSpecData, DeclaredRetention,
    DurableFunctionSpecData, EndHookTargetData, ExecutionData, GraphSpecData, PatternData,
    Registry, RetryData, RetryPolicy, RunLimitData, ScheduleSetEntry, ScheduleTargetData,
    ScheduleTargetKind, ScopeData, SignalSpecData, StepCallOptions, TaskCallOptions, TaskEntry,
    TaskSpecData, WaitTargetData, WorkflowCallOptions, WorkflowEntry, WorkflowExecutionData,
    WorkflowKindEntry,
};
use crate::runs::{
    DurableRunRef, GraphRunRef, RunRef, TaskRunId, TaskRunRef, Timestamp, WorkflowRef,
    WorkflowRunId,
};
use crate::sealed::{MatchKeyRuleSource, Sealed};

/// A value that crosses the wire: an input, an output, a payload, a reply, a published value.
pub trait Value: Serialize + DeserializeOwned + Send + Sync + 'static {}

impl<V: Serialize + DeserializeOwned + Send + Sync + 'static> Value for V {}

pub(crate) fn site_of(file: &'static str, line: u32, column: u32) -> DefinitionSite {
    if file.is_empty() || line == 0 || column == 0 {
        return DefinitionSite::NotCaptured;
    }
    match SourceLocation::new(file, line, column) {
        Ok(source) => DefinitionSite::Captured(source),
        Err(_) => DefinitionSite::NotCaptured,
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Values that definitions use
// ---------------------------------------------------------------------------------------------------------------------

// A limit in a unit names its unit (`AtMostBytes`); a limit of a count does not (`Cap::AtMost`).

/// A cap on claimed or running work: unlimited, or at most `n` (`n >= 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cap {
    Unlimited,
    AtMost(u32),
}

/// The priority of [`Queue::DEFAULT`]: the value of the core.
const DEFAULT_QUEUE_PRIORITY: u8 = {
    let priority = perennial_core::client::CLIENT_DEFAULTS.queue.priority;
    assert!(priority >= 1 && priority <= 100);
    priority as u8
};

/// A queue: where runs wait to be claimed. `priority` 1 is the highest (1 to 100). `cap`: the most task attempts and
/// workflow wake-ups of this queue claimed or running at once (no call: `Cap::Unlimited`). A definition that names no
/// queue uses [`Queue::DEFAULT`]; `perennial::check` prints it.
#[derive(Debug, Clone, Copy)]
pub struct Queue {
    name: &'static str,
    priority: u8,
    cap: Cap,
}

impl Queue {
    /// The queue of a definition that names none: name `default`, priority 50, no cap.
    pub const DEFAULT: Queue = Queue {
        name: "default",
        priority: DEFAULT_QUEUE_PRIORITY,
        cap: Cap::Unlimited,
    };

    pub const fn new(name: &'static str, priority: u8) -> Queue {
        Queue {
            name,
            priority,
            cap: Cap::Unlimited,
        }
    }
    pub const fn cap(self, cap: Cap) -> Queue {
        Queue { cap, ..self }
    }
    pub fn name(&self) -> &'static str {
        self.name
    }
    /// The priority of the queue, 1 (highest) to 100.
    pub(crate) fn priority(&self) -> u8 {
        self.priority
    }
    /// The cap of the queue: `None` for no cap.
    pub(crate) fn cap_limit(&self) -> Option<u32> {
        match self.cap {
            Cap::Unlimited => None,
            Cap::AtMost(limit) => Some(limit),
        }
    }
}

/// How long the record of an ended run is kept: whole days (1 to 18,250), or forever. A call can name only a retention
/// that a registered definition uses (`RetentionClassNotRegistered`): Perennial keeps storage for those only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    kept: RetentionLength,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetentionLength {
    Days(u32),
    Forever,
}

impl Retention {
    pub const fn days(count: u32) -> Retention {
        Retention {
            kept: RetentionLength::Days(count),
        }
    }
    pub const fn forever() -> Retention {
        Retention {
            kept: RetentionLength::Forever,
        }
    }
    /// The whole days of the period; none for forever.
    pub(crate) fn period_days(&self) -> Option<u32> {
        match self.kept {
            RetentionLength::Days(days) => Some(days),
            RetentionLength::Forever => None,
        }
    }
}

/// Where the runs of a definition run: one required word, with no default. The trait (`Task` or `BlockingTask`,
/// `DurableFunction` or `BlockingDurableFunction`) says whether the body is async or blocking.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Execution {
    /// A seat of a shared child process: an async seat for an async body, a thread seat for a blocking body.
    Shared,
    /// A child process that runs one attempt or wake-up at a time. The process stays for the next one, and so does its
    /// global state.
    Isolated,
}

/// The execution mode of a seat, as the registry and the worker facts name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExecutionKind {
    Isolated,
    SharedAsync,
    SharedThread,
}

/// The execution modes that the Rust client runs.
pub const SUPPORTED_EXECUTION_KINDS: &[ExecutionKind] = &[
    ExecutionKind::Isolated,
    ExecutionKind::SharedAsync,
    ExecutionKind::SharedThread,
];

/// How much live output one attempt of a task stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputLimit {
    /// At most this many stored bytes, from 1: the bytes of each chunk and 112 bytes for its row and index entry.
    AtMostBytes(u64),
    /// No limit. The output of an attempt then ends only before chunk number 2,147,483,647.
    Unlimited,
}

/// The size limit of one stored value: an input, a result, a signal payload or a published value. A call above the limit
/// is refused with `VALUE_OVER_REGISTERED_LIMIT`, and a larger result ends the run with `RESULT_TOO_LARGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoredValueLimit {
    /// At most this many bytes, 1,024 to 267,386,880 (1 KiB to 255 MiB). The bytes are those of the encoded value.
    AtMostBytes(u64),
    /// The largest value that Perennial can store: 255 MiB in this release. The app sets no limit of its own, and the
    /// limit follows the release when a later one can store more. A large value costs memory: several copies of it exist
    /// at once in the worker, in the child process and in PostgreSQL.
    LargestStorable,
}

/// What an isolated task body does at a stop request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OnStopRequest {
    /// The child process is killed after the cancel grace.
    KillAfterGrace,
    /// The body reads `attempt.stop_request()` and stops itself. The child process is killed only when the body goes on
    /// for 5 s after the timeout of the task.
    LeaveToBody,
}

/// The latest end of the runs of a workflow version: a length from the due time of a run, or no deadline (named, so "none"
/// is a choice). A definition gives it; a start takes only a length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunDeadline {
    After(Duration),
    NoDeadline,
}

impl From<Duration> for RunDeadline {
    fn from(length: Duration) -> RunDeadline {
        RunDeadline::After(length)
    }
}

/// The closed error enum of a task or a durable function: `#[derive(PerennialError)]` with
/// `#[perennial(code = "CODE")]` on each variant (the enum also derives `Serialize` and `Deserialize`). No declared
/// error: [`NoError`].
///
/// The derive also lets `?` pass the declared error of a step or a child up to a run with the same error type. An `impl`
/// of this trait by hand gets no such `?`: the body maps the error itself.
pub trait PerennialError: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Every code of the enum, in variant order.
    const CODES: &'static [&'static str];
    fn code(&self) -> &'static str;
}

/// The error type of a definition that declares no error. An enum with no variants: `Result<T, NoError>` is always
/// `Ok`, and `StepError<NoError>` is always `NotCompleted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoError {}

impl PerennialError for NoError {
    const CODES: &'static [&'static str] = &[];
    fn code(&self) -> &'static str {
        match *self {}
    }
}

/// The declared error of a step or a child that `?` passes up as the error `E` of the run: each error type as itself
/// (written by `#[derive(PerennialError)]`), and [`NoError`], which has no value, as every error.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "the declared error `{Self}` of the step or child is not the error `{E}` of the run",
    label = "the run declares another error: match `StepError::Failed(error)` and map it to an error of the run"
)]
pub trait ErrorOfRun<E> {
    fn into_error_of_run(self) -> E;
}

impl<E> ErrorOfRun<E> for NoError {
    fn into_error_of_run(self) -> E {
        match self {}
    }
}

impl serde::Serialize for NoError {
    fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        match *self {}
    }
}
impl<'de> serde::Deserialize<'de> for NoError {
    fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "NoError has no value: a definition that declares no error stores none",
        ))
    }
}

/// A declared code of the error enum `E` (`ChargeError::GATEWAY_TIMEOUT`, written by the derive).
#[derive(Debug)]
pub struct ErrorCode<E> {
    text: &'static str,
    error: PhantomData<fn() -> E>,
}

impl<E> ErrorCode<E> {
    /// Used by `#[derive(PerennialError)]`.
    #[doc(hidden)]
    pub const fn declared(text: &'static str) -> ErrorCode<E> {
        ErrorCode {
            text,
            error: PhantomData,
        }
    }
    pub fn text(&self) -> &'static str {
        self.text
    }
}

impl<E> Clone for ErrorCode<E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E> Copy for ErrorCode<E> {}

impl<E> PartialEq for ErrorCode<E> {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl<E> Eq for ErrorCode<E> {}

/// The failure codes that Perennial writes for task runs, attempts and steps. A retry policy names the codes that
/// retry. A passed deadline is no failure: its codes are a `DeadlineCause`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BuiltInCode {
    /// A panic in a task body.
    UnhandledException,
    ReturnTypeMismatch,
    ReturnNotATaskResult,
    /// The stored form of the returned value reads back as another value. The Python client gives it; nothing is stored.
    ResultDoesNotReadBack,
    /// The body returned a value, or the data of a declared error, of the declared type that has no stored form: it breaks
    /// a rule of a stored value, such as a float that is not finite.
    ReturnValueNotStorable,
    /// The client's writer gave text for the returned value that is not valid JSON.
    ReturnTextNotJson,
    StoredInputUnreadable,
    /// The stored record of the task run (its row, its options, its input, or the row of an earlier attempt) could not be read or used.
    TaskRunRecordUnreadable,
    /// The database refused each begin of the task run for a value of its row, so no attempt began.
    TaskRunBeginRefused,
    ResultTooLarge,
    TaskTimeout,
    TaskStuck,
    /// The body returned, and the encode and the send of its result made no progress, so the worker ended the child
    /// process. A retry runs a body again that had returned: the retry policy must name this code.
    TaskStuckAfterReturn,
    InlineStepStoppedByWakeUpTimeLimit,
    /// The end of an inline step was not written, because a database call of its wake-up failed.
    InlineStepStoppedByDatabaseFailure,
    /// The body of a database step went on after a refused call or a failed statement of its transaction, so its writes
    /// could only roll back.
    StepTransactionAborted,
    /// The attempt was alone in a fresh child process, and the child died for no cause that the protocol names: a
    /// signal, or an exit code outside the protocol. The attempt is blamed.
    AttemptCrashedItsChildProcess,
    /// The attempt was alone in a fresh child process, and the child went above its memory limit and ended itself. The
    /// body ran. The attempt is blamed, so its next attempt runs alone.
    AttemptPassedChildMemoryLimit,
    AttemptLostWithSharedChildProcess,
    AttemptLostWhenReusedChildProcessDied,
    AttemptLostWithWorker,
    AttemptLostNotHeldByWorker,
    AttemptLostAtWorkerShutdown,
    AttemptLostSeatLeaseExpired,
    AttemptLostSeatDefect,
    AttemptLostSeatStartTimedOut,
    AttemptLostSeatStartFailed,
    /// The client process could not begin the body: its runtime was ending, or the run could not be handed to the body.
    /// No body ran. The attempt is not blamed.
    AttemptLostBeforeBodyStart,
    /// The body began, and the child process that ran it was ending: the body may have run in part, and no result is
    /// there. The attempt is not blamed.
    AttemptLostAsChildProcessEnded,
    /// The body returned, and the runtime of the client process stopped before its result went out. The attempt is not
    /// blamed. `PROCESS_LOSS_CODES` does not hold this code.
    AttemptLostAfterBodyReturned,
    /// A defect of the client library or its bridge ended the attempt. The body can have run. The attempt is not blamed.
    AttemptLostClientDefect,
    NeighbourBlockedLoop,
    NeighbourStuck,
    TaskBlockedEventLoop,
    StepInputRefused,
    /// A step or a child start met a full `WhenFull::Refuse` run limit.
    RunLimitFull,
    /// Child workflow nesting passed the maximum depth (32).
    ChildDepthLimitReached,
    /// A graph signal wait node reached `until` before a matching signal arrived.
    SignalWaitTimedOut,
    /// A body returned with a failed outcome that its code never looked at (Python and TypeScript bodies; the Rust
    /// compiler refuses such a body). Never retried unless `Retry::on_built_in` names it.
    UnhandledFailedOutcome,
    /// A body returned the failed outcome of one of its calls (in Rust: `?` on a `ctx` call, through [`RunStop`]).
    /// Never retried unless `Retry::on_built_in` names it.
    FailedOutcomeReturned,
    /// A body returned while a Maybe outcome of one of its calls was never looked at (Python and TypeScript bodies;
    /// the Rust compiler refuses such a body: every write that can end in a Maybe is a `#[must_use]` outcome enum).
    /// No retry takes it, and `create` refuses a `Retry::on_built_in` that names it (`RetryOnUnhandledMaybeOutcome`).
    UnhandledMaybeOutcome,
    WorkerResolutionError,
    /// The body ran, and the app's value codec refused, raised, or panicked on its result.
    ResultRefusedByValueCodec,
    /// The body ran, and PostgreSQL refused a field of the attempt end (SQLSTATE class 22 or 23).
    ResultRefusedByDatabase,
    /// The body returned, and the encode of its value raised.
    ResultEncodeRaised,
    TaskCancelled,
    ValueTooLargeToRecord,
    ValueTooLargeToPublish,
}

code_text!(BuiltInCode);

impl BuiltInCode {
    /// Every built-in code, in declaration order.
    pub(crate) const ALL: &'static [BuiltInCode] = &[
        BuiltInCode::UnhandledException,
        BuiltInCode::ReturnTypeMismatch,
        BuiltInCode::ReturnNotATaskResult,
        BuiltInCode::ResultDoesNotReadBack,
        BuiltInCode::ReturnValueNotStorable,
        BuiltInCode::ReturnTextNotJson,
        BuiltInCode::StoredInputUnreadable,
        BuiltInCode::TaskRunRecordUnreadable,
        BuiltInCode::TaskRunBeginRefused,
        BuiltInCode::ResultTooLarge,
        BuiltInCode::TaskTimeout,
        BuiltInCode::TaskStuck,
        BuiltInCode::TaskStuckAfterReturn,
        BuiltInCode::InlineStepStoppedByWakeUpTimeLimit,
        BuiltInCode::InlineStepStoppedByDatabaseFailure,
        BuiltInCode::StepTransactionAborted,
        BuiltInCode::AttemptCrashedItsChildProcess,
        BuiltInCode::AttemptPassedChildMemoryLimit,
        BuiltInCode::AttemptLostWithSharedChildProcess,
        BuiltInCode::AttemptLostWhenReusedChildProcessDied,
        BuiltInCode::AttemptLostWithWorker,
        BuiltInCode::AttemptLostNotHeldByWorker,
        BuiltInCode::AttemptLostAtWorkerShutdown,
        BuiltInCode::AttemptLostSeatLeaseExpired,
        BuiltInCode::AttemptLostSeatDefect,
        BuiltInCode::AttemptLostSeatStartTimedOut,
        BuiltInCode::AttemptLostSeatStartFailed,
        BuiltInCode::AttemptLostBeforeBodyStart,
        BuiltInCode::AttemptLostAsChildProcessEnded,
        BuiltInCode::AttemptLostAfterBodyReturned,
        BuiltInCode::AttemptLostClientDefect,
        BuiltInCode::NeighbourBlockedLoop,
        BuiltInCode::NeighbourStuck,
        BuiltInCode::TaskBlockedEventLoop,
        BuiltInCode::StepInputRefused,
        BuiltInCode::RunLimitFull,
        BuiltInCode::ChildDepthLimitReached,
        BuiltInCode::SignalWaitTimedOut,
        BuiltInCode::UnhandledFailedOutcome,
        BuiltInCode::FailedOutcomeReturned,
        BuiltInCode::UnhandledMaybeOutcome,
        BuiltInCode::WorkerResolutionError,
        BuiltInCode::ResultRefusedByValueCodec,
        BuiltInCode::ResultRefusedByDatabase,
        BuiltInCode::ResultEncodeRaised,
        BuiltInCode::TaskCancelled,
        BuiltInCode::ValueTooLargeToRecord,
        BuiltInCode::ValueTooLargeToPublish,
    ];

    /// The code with this text, or `None` when no built-in code has it.
    pub(crate) fn from_text(text: &str) -> Option<BuiltInCode> {
        BuiltInCode::ALL
            .iter()
            .copied()
            .find(|code| code.text() == text)
    }
}

/// The wire form of a built-in code is its stable code text.
impl serde::Serialize for BuiltInCode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.text())
    }
}
impl<'de> serde::Deserialize<'de> for BuiltInCode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <std::borrow::Cow<'de, str> as serde::Deserialize>::deserialize(deserializer)?;
        BuiltInCode::from_text(&text)
            .ok_or_else(|| serde::de::Error::custom(format!("`{text}` is not a built-in code")))
    }
}

pub use crate::mirror::{PROCESS_LOSS_CODES, TIMEOUT_CODES};

/// A retry policy of a task whose error enum is `E`. A spec with no `retry(..)` runs at most one attempt
/// (`Retry::none()`). An exponential or fixed policy names at least one code with `on` or `on_built_in`
/// (`perennial::check`: `RetryPolicyHasNoCodes`).
#[derive(Debug, Clone)]
pub struct Retry<E> {
    policy: RetryPolicy,
    on_errors: Vec<ErrorCode<E>>,
    on_built_in: Vec<BuiltInCode>,
}

impl<E> Retry<E> {
    /// The policy and the codes as plain data.
    pub(crate) fn data(&self) -> RetryData {
        RetryData {
            policy: self.policy.clone(),
            on_errors: self.on_errors.iter().map(|code| code.text()).collect(),
            on_built_in: self.on_built_in.clone(),
        }
    }
}

impl<E: PerennialError> Retry<E> {
    /// `max_attempts` 2 to 32,767 counts every attempt; the delay before attempt n is `base` x 2^(n-2), capped at
    /// `max_delay` (at least 1 s).
    pub fn exponential(max_attempts: u32, base: Duration, max_delay: Duration) -> Retry<E> {
        Retry {
            policy: RetryPolicy::Exponential {
                max_attempts,
                base,
                max_delay,
                jitter_pct: 0,
            },
            on_errors: Vec::new(),
            on_built_in: Vec::new(),
        }
    }
    /// `max_attempts` 2 to 32,767; the same `delay` (at least 1 s) before every retry.
    pub fn fixed(max_attempts: u32, delay: Duration) -> Retry<E> {
        Retry {
            policy: RetryPolicy::Fixed {
                max_attempts,
                delay,
                jitter_pct: 0,
            },
            on_errors: Vec::new(),
            on_built_in: Vec::new(),
        }
    }
    /// No retry: the first failed attempt ends the task run. The default of a spec with no `retry(..)`.
    pub fn none() -> Retry<E> {
        Retry {
            policy: RetryPolicy::NoRetry,
            on_errors: Vec::new(),
            on_built_in: Vec::new(),
        }
    }
    /// Symmetric jitter (`±pct%`, 0 to 100) on the delays. A delay of `exponential` is never above its `max_delay`,
    /// with its jitter too. No call: no jitter.
    pub fn jitter_pct(mut self, pct: u32) -> Retry<E> {
        match &mut self.policy {
            RetryPolicy::Fixed { jitter_pct, .. } | RetryPolicy::Exponential { jitter_pct, .. } => {
                *jitter_pct = pct;
            }
            RetryPolicy::NoRetry => {}
        }
        self
    }
    /// A declared code that retries. Each call adds one code to the list.
    pub fn on(mut self, code: ErrorCode<E>) -> Retry<E> {
        self.on_errors.push(code);
        self
    }
    /// Built-in codes that retry (`UnhandledFailedOutcome` and `FailedOutcomeReturned` only when listed here;
    /// `UnhandledMaybeOutcome` never: `create` refuses a policy that names it, `RetryOnUnhandledMaybeOutcome`). Each
    /// call adds its codes to the list (`.on_built_in(PROCESS_LOSS_CODES).on_built_in(&[BuiltInCode::FailedOutcomeReturned])`).
    pub fn on_built_in(mut self, codes: &[BuiltInCode]) -> Retry<E> {
        self.on_built_in.extend_from_slice(codes);
        self
    }
}

/// A duration or an instant. Each use states what a duration counts from.
pub trait TimeBound: Sealed + crate::sealed::BoundSource {}

impl Sealed for Duration {}
impl TimeBound for Duration {}
impl crate::sealed::BoundSource for Duration {
    fn to_bound(&self) -> crate::registry::Bound {
        crate::registry::Bound::After(*self)
    }
}
impl Sealed for Timestamp {}
impl TimeBound for Timestamp {}
impl crate::sealed::BoundSource for Timestamp {
    fn to_bound(&self) -> crate::registry::Bound {
        crate::registry::Bound::At(*self)
    }
}

/// The latest time at which an attempt of a task run may begin: a `Duration` from the due time of the run, or a
/// `Timestamp`. A workflow run has a `deadline`: its latest end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartBy<B> {
    /// Only the first attempt must begin by then.
    FirstAttempt(B),
    /// Every attempt, retries too, must begin by then.
    EveryAttempt(B),
}

impl<B: TimeBound> StartBy<B> {
    /// The same start bound with its time as plain data.
    pub(crate) fn to_bound(&self) -> StartBy<crate::registry::Bound> {
        match self {
            StartBy::FirstAttempt(time) => StartBy::FirstAttempt(time.to_bound()),
            StartBy::EveryAttempt(time) => StartBy::EveryAttempt(time.to_bound()),
        }
    }
}

/// An idempotency key. A key belongs to one definition name: the same text on two tasks or workflows is two keys.
/// While the key's run is open, and for `keep` after its end (or forever), the same request
/// gives that run (`AlreadySent`, `AlreadyStarted`) and another request gives `KeyConflict`.
#[derive(Debug, Clone)]
pub struct Once {
    key: String,
    keep: Option<Duration>,
}

impl Once {
    /// Keeps the key for `length` (0 or more) after its run ends, also when the run failed. Inside this time the same
    /// request starts no new run. `Duration::ZERO` frees the key at each end of the run.
    pub fn keep(key: impl Into<String>, length: Duration) -> Once {
        Once {
            key: key.into(),
            keep: Some(length),
        }
    }
    /// Keeps the key with no end after its run ends, also when the run failed: no later call with the key starts a run.
    pub fn forever(key: impl Into<String>) -> Once {
        Once {
            key: key.into(),
            keep: None,
        }
    }
    /// The key text.
    pub(crate) fn key(&self) -> &str {
        &self.key
    }
    /// How long the key lasts after its run ends (`None`: forever).
    pub(crate) fn keep_length(&self) -> Option<Duration> {
        self.keep
    }
}

/// A named value that a run publishes for readers outside the run; readers see the latest one.
#[derive(Debug)]
pub struct PublishedValue<V> {
    name: &'static str,
    value: PhantomData<fn(V) -> V>,
}

impl<V> PublishedValue<V> {
    pub const fn new(name: &'static str) -> PublishedValue<V> {
        PublishedValue {
            name,
            value: PhantomData,
        }
    }
    pub fn name(&self) -> &'static str {
        self.name
    }
}

impl<V> Clone for PublishedValue<V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V> Copy for PublishedValue<V> {}

/// What a new run does when its limit key has no free place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WhenFull {
    /// The run waits for a place, in arrival order, bounded by its deadline.
    Wait,
    /// The send or start gives `NotSent` / `NotStarted` with `RunLimitFull`; nothing is written.
    Refuse,
}

/// When a place of a run limit may be taken again, beyond the end of its holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaceReuseDelay {
    /// The least time from one take of the place to the next, a rate. A run longer than the delay is followed at once.
    FromTake(Duration),
    /// The least time from the end of a run to the next take, a gap, also after a crash or a timeout.
    FromEnd(Duration),
}

/// A bound on the open runs that name this limit. `initial_max_open` (1 to 10,000) is the first value only; the
/// live value is in the database. A place is free again at the run's end, and not before its
/// `place_reuse_delay` passed when set. A workflow with a `WhenFull::Wait` limit declares a finite deadline
/// (`LimitedWorkflowWithoutDeadline`).
#[derive(Debug, Clone, Copy)]
pub struct RunLimit {
    name: &'static str,
    initial_max_open: u32,
    when_full: WhenFull,
    place_reuse_delay: Option<PlaceReuseDelay>,
}

impl RunLimit {
    pub const fn new(name: &'static str, initial_max_open: u32, when_full: WhenFull) -> RunLimit {
        RunLimit {
            name,
            initial_max_open,
            when_full,
            place_reuse_delay: None,
        }
    }
    /// A place is free again no earlier than this delay (above 0, whole microseconds).
    pub const fn place_reuse_delay(self, delay: PlaceReuseDelay) -> RunLimit {
        RunLimit {
            place_reuse_delay: Some(delay),
            ..self
        }
    }
    pub fn name(&self) -> &'static str {
        self.name
    }
    /// The limit applies per key: the value of the top-level field `field` (1 to 255 bytes) of the run's input, as the
    /// JSON form of the input names it. The value is a text or an integer in the signed 64-bit range. `perennial check`
    /// refuses a field that the input does not have (`RUN_LIMIT_KEY_OF_ANOTHER_INPUT`), an optional field, and a field of another
    /// type (`RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER`).
    pub const fn per_key(self, field: &'static str) -> KeyedRunLimit {
        KeyedRunLimit {
            limit: self,
            key: KeyScope::InputField(field),
        }
    }
    /// The limit applies per creating run (top-level, scheduled and rerun runs share `LimitKey::CreatedByNoRun`).
    pub const fn per_creating_run(self) -> KeyedRunLimit {
        KeyedRunLimit {
            limit: self,
            key: KeyScope::CreatingRun,
        }
    }
}

/// A run limit applied per key.
#[derive(Debug, Clone, Copy)]
pub struct KeyedRunLimit {
    limit: RunLimit,
    key: KeyScope,
}

/// What the key of a keyed run limit is.
#[derive(Debug, Clone, Copy)]
enum KeyScope {
    /// The value of this top-level field of the run's input.
    InputField(&'static str),
    CreatingRun,
}

impl RunLimit {
    fn data(&self, scope: ScopeData) -> RunLimitData {
        RunLimitData {
            name: self.name,
            initial_max_open: self.initial_max_open,
            when_full: self.when_full,
            place_reuse_delay: self.place_reuse_delay,
            scope,
        }
    }
}

/// A run limit as a spec takes it: the whole limit, or one key per run.
pub trait RunLimitScope: Sealed + crate::sealed::LimitSource {}

impl Sealed for RunLimit {}
impl RunLimitScope for RunLimit {}
impl crate::sealed::LimitSource for RunLimit {
    fn to_data(&self) -> RunLimitData {
        self.data(ScopeData::WholeLimit)
    }
}
impl Sealed for KeyedRunLimit {}
impl RunLimitScope for KeyedRunLimit {}
impl crate::sealed::LimitSource for KeyedRunLimit {
    fn to_data(&self) -> RunLimitData {
        self.limit.data(match self.key {
            KeyScope::CreatingRun => ScopeData::CreatingRun,
            KeyScope::InputField(field) => ScopeData::InputField { field },
        })
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Signals, the end request, patches, definition values
// ---------------------------------------------------------------------------------------------------------------------

/// Whether the sends and the waits of a signal give a match key: [`MatchKeyNotTaken`] or [`MatchKeyRequired`]. A send
/// or a wait of the other form does not compile, so a forgotten key does not leave the signal in the buffer for a wait
/// that has another key. Sealed.
pub trait MatchKey: Sealed + MatchKeyRuleSource {}

/// No send and no wait of the signal gives a match key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchKeyNotTaken {}

/// Each send and each wait of the signal gives a match key; a wait takes only the signals of its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchKeyRequired {}

impl Sealed for MatchKeyNotTaken {}
impl MatchKeyRuleSource for MatchKeyNotTaken {
    const RULE: MatchKeyRule = MatchKeyRule::NotTaken;
}
impl MatchKey for MatchKeyNotTaken {}
impl Sealed for MatchKeyRequired {}
impl MatchKeyRuleSource for MatchKeyRequired {
    const RULE: MatchKeyRule = MatchKeyRule::Required;
}
impl MatchKey for MatchKeyRequired {}

/// A signal: its name, its payload type `P`, its reply type `R` (`Infallible`: no reply), how many signals of it
/// may wait in one run's buffer (1 to 10,000), and whether each send and each wait of it gives a match key (`M`, a
/// [`MatchKey`]). `reply` and `wait_reply` take only a reply type that crosses the wire, so neither compiles for a
/// signal with no reply.
#[derive(Debug)]
pub struct Signal<P, R, M = MatchKeyNotTaken> {
    name: &'static str,
    buffer_limit: u32,
    types: PhantomData<fn(P, R, M) -> (P, R)>,
}

impl<P, R> Signal<P, R> {
    pub const fn new(name: &'static str, buffer_limit: u32) -> Signal<P, R> {
        Signal {
            name,
            buffer_limit,
            types: PhantomData,
        }
    }
    /// The signal whose sends and waits each give a match key.
    pub const fn match_key_required(self) -> Signal<P, R, MatchKeyRequired> {
        Signal {
            name: self.name,
            buffer_limit: self.buffer_limit,
            types: PhantomData,
        }
    }
    /// A send of this signal with `payload`.
    pub fn with(&self, payload: P) -> SignalCall<P, R> {
        SignalCall {
            name: self.name,
            payload,
            match_key: None,
            dedup_key: None,
            types: PhantomData,
        }
    }
}

impl<P, R, M> Signal<P, R, M> {
    pub fn name(&self) -> &'static str {
        self.name
    }
}

impl<P, R> Signal<P, R, MatchKeyRequired> {
    /// A send of this signal with `payload` and its match key (1 to 255 bytes): only a wait with this key takes it.
    pub fn with_match_key(&self, payload: P, match_key: impl Into<String>) -> SignalCall<P, R> {
        SignalCall {
            name: self.name,
            payload,
            match_key: Some(match_key.into()),
            dedup_key: None,
            types: PhantomData,
        }
    }
}

impl<P: Value, R: 'static> Signal<P, R> {
    /// A wait member: the next signal of this name.
    pub fn arrival(&self) -> SignalArrival<SignalReceived<P, R>> {
        SignalArrival::of_signal(self.name, None)
    }
}

impl<P: Value, R: 'static> Signal<P, R, MatchKeyRequired> {
    /// A wait member: the next signal of this name with this match key.
    pub fn arrival_matching(&self, match_key: &str) -> SignalArrival<SignalReceived<P, R>> {
        SignalArrival::of_signal(self.name, Some(match_key.to_owned()))
    }
}

impl<P, R, M> Clone for Signal<P, R, M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P, R, M> Copy for Signal<P, R, M> {}

/// One signal to send ([`Signal::with`], or [`Signal::with_match_key`]). `dedup_key`: a second signal with this key
/// and payload is `SignalDelivery::Duplicate`, so the same call again is safe (no call: no dedup). `K` says how a
/// lost reply of the signal is repaired: [`RepairByRepeat`] with no dedup key (`app.repeat`), [`RepairBySameCall`]
/// after `dedup_key` (the same call again, or `app.repeat` for a `signal`; a `signal_or_start` takes only the same call
/// again).
// A signal with a dedup key is a keyed write, so its maybe is typed by the key.
#[derive(Debug)]
pub struct SignalCall<P, R, K = RepairByRepeat> {
    name: &'static str,
    payload: P,
    match_key: Option<String>,
    dedup_key: Option<String>,
    types: PhantomData<fn() -> (R, K)>,
}

/// A copy of the call, so a lost keyed write can be repaired by the same call again.
impl<P, R, K> Clone for SignalCall<P, R, K>
where
    P: Clone,
{
    fn clone(&self) -> SignalCall<P, R, K> {
        SignalCall {
            name: self.name,
            payload: self.payload.clone(),
            match_key: self.match_key.clone(),
            dedup_key: self.dedup_key.clone(),
            types: PhantomData,
        }
    }
}

impl<P, R> SignalCall<P, R, RepairByRepeat> {
    /// The same signal with a dedup key: a lost reply is repaired by the same call again.
    pub fn dedup_key(self, key: impl Into<String>) -> SignalCall<P, R, RepairBySameCall> {
        SignalCall {
            name: self.name,
            payload: self.payload,
            match_key: self.match_key,
            dedup_key: Some(key.into()),
            types: PhantomData,
        }
    }
}

/// The built-in end request of a durable-function run. It is not a [`Signal`], so a graph cannot declare or wait for
/// it.
#[derive(Debug, Clone, Copy)]
pub struct EndRequest;

impl EndRequest {
    pub fn arrival() -> SignalArrival<EndRequested> {
        SignalArrival::of_end_request()
    }
}

/// A named branch of a durable function's code: old runs take the old branch, new runs the new one.
#[derive(Debug, Clone, Copy)]
pub struct Patch {
    name: &'static str,
}

impl Patch {
    pub const fn new(name: &'static str) -> Patch {
        Patch { name }
    }
    pub fn name(&self) -> &'static str {
        self.name
    }
}

/// A definition as a value, typed by the ref of its runs (`R`): for a key read, a step read, an end hook, `.other_target`
/// and a run list filter. Made by `D::definition()`.
#[derive(Debug)]
pub struct DefinitionRef<R> {
    name: &'static str,
    version: Option<u16>,
    make_ref: fn(uuid::Uuid, &'static str, Option<u16>) -> R,
    runs: PhantomData<fn() -> R>,
}

impl<R> Clone for DefinitionRef<R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R> Copy for DefinitionRef<R> {}

impl<R> DefinitionRef<R> {
    /// This definition with the bare id as the ref of its runs, for a list of definitions of any kind.
    #[doc(hidden)]
    pub fn with_plain_ids(self) -> DefinitionRef<uuid::Uuid> {
        DefinitionRef {
            name: self.name,
            version: self.version,
            make_ref: |id, _name, _version| id,
            runs: PhantomData,
        }
    }
}

/// Whether a body can call definitions of a kind that its call sites do not name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnnamedTargets {
    None,
    Some,
}

impl UnnamedTargets {
    fn of(count: usize) -> UnnamedTargets {
        match count {
            0 => UnnamedTargets::None,
            _ => UnnamedTargets::Some,
        }
    }
}

/// How far the scan of `#[perennial::workflow]` read a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BodyRead {
    /// The scan read every token of the body.
    Finished,
    /// The scan met a group nested deeper than `depth_limit` and stopped. Its facts hold what it read before.
    CutShort { depth_limit: usize },
}

/// A place in the source file of an impl: the line and the column, both from 1. Only the attributes write it.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlaceInFile {
    pub(crate) line: u32,
    pub(crate) column: u32,
}

impl PlaceInFile {
    #[doc(hidden)]
    pub const fn new(line: u32, column: u32) -> PlaceInFile {
        PlaceInFile { line, column }
    }
}

/// The kind of the definition that a step, child or node call names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CalledKind {
    Task,
    Workflow,
}

/// A step, child or node call whose target the scan cannot name. Only `#[perennial::workflow]` writes it.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnnamedCall {
    pub(crate) called: CalledKind,
    /// The method of the context or of the builder: `run_step`, `task_after`.
    pub(crate) method: &'static str,
    pub(crate) place: PlaceInFile,
}

impl UnnamedCall {
    /// A call of a method that names a task.
    #[doc(hidden)]
    pub const fn task(method: &'static str, line: u32, column: u32) -> UnnamedCall {
        UnnamedCall {
            called: CalledKind::Task,
            method,
            place: PlaceInFile::new(line, column),
        }
    }

    /// A call of a method that names a child workflow.
    #[doc(hidden)]
    pub const fn workflow(method: &'static str, line: u32, column: u32) -> UnnamedCall {
        UnnamedCall {
            called: CalledKind::Workflow,
            method,
            place: PlaceInFile::new(line, column),
        }
    }
}

/// The step, child and node targets that the scan of a body or of a builder read, and what hides a target from it.
#[derive(Debug, Clone)]
pub(crate) struct ScannedTargets {
    /// The tasks and the child workflows that the call sites name.
    pub(crate) named: Vec<WaitTargetData>,
    /// The calls whose target the scan cannot name.
    pub(crate) unnamed_calls: &'static [UnnamedCall],
    /// The places where the body gives its context or its builder to other code.
    pub(crate) passed_on: &'static [PlaceInFile],
}

impl ScannedTargets {
    /// The targets of a definition whose body is not read yet.
    pub(crate) const NONE: ScannedTargets = ScannedTargets {
        named: Vec::new(),
        unnamed_calls: &[],
        passed_on: &[],
    };
}

/// What `#[perennial::workflow]` records about a durable body or a graph builder: the patches it reads and the step
/// targets it names. Only the attribute writes it.
#[derive(Debug, Clone, Copy)]
pub struct BodyFacts {
    read: BodyRead,
    patches: &'static [Patch],
    task_targets: &'static [&'static str],
    /// The names of `task_targets` that the body runs as inline steps.
    inline_targets: &'static [&'static str],
    child_targets: &'static [&'static str],
    /// The names of the tasks that the body sends.
    sent_tasks: &'static [&'static str],
    /// The names of the workflows that the body starts with no wait for them.
    started_workflows: &'static [&'static str],
    unnamed_calls: &'static [UnnamedCall],
    /// The places where the body gives its context or its builder to other code.
    passed_on: &'static [PlaceInFile],
    /// The definitions of the runs that the body reads or waits on, where the call writes them.
    observed_definitions: &'static [fn() -> DefinitionRef<uuid::Uuid>],
    /// The calls that read another run or wait for its change and do not write its definition.
    unnamed_observing_sites: usize,
}

impl BodyFacts {
    /// The facts of a body that names no patch and no step target.
    #[doc(hidden)]
    pub const fn written_by_workflow_attribute() -> BodyFacts {
        BodyFacts {
            read: BodyRead::Finished,
            patches: &[],
            task_targets: &[],
            inline_targets: &[],
            child_targets: &[],
            sent_tasks: &[],
            started_workflows: &[],
            unnamed_calls: &[],
            passed_on: &[],
            observed_definitions: &[],
            unnamed_observing_sites: 0,
        }
    }

    /// The facts that the attribute found: each patch that `patch_applies` names as a constant or `Patch::new("..")`,
    /// the `NAME` of each task or database step that a step method or a node method names as `X::call(..)`, the ones of
    /// these that the body runs as inline steps, the `NAME` of each child workflow that a child method or a node method
    /// names so, and the places that hide a target from the scan.
    #[doc(hidden)]
    pub const fn written_by_workflow_attribute_with(
        patches: &'static [Patch],
        task_targets: &'static [&'static str],
        inline_targets: &'static [&'static str],
        child_targets: &'static [&'static str],
        unnamed_calls: &'static [UnnamedCall],
        passed_on: &'static [PlaceInFile],
    ) -> BodyFacts {
        BodyFacts {
            read: BodyRead::Finished,
            patches,
            task_targets,
            inline_targets,
            child_targets,
            sent_tasks: &[],
            started_workflows: &[],
            unnamed_calls,
            passed_on,
            observed_definitions: &[],
            unnamed_observing_sites: 0,
        }
    }

    /// The facts of a body that the scan could not read to its end, because it nests groups deeper than
    /// `depth_limit`: the patches and step targets that the scan read before it stopped. The body may call any task
    /// and any child workflow, so its version declares the possible targets in `.other_target`.
    #[doc(hidden)]
    pub const fn written_by_workflow_attribute_cut_short(
        patches: &'static [Patch],
        task_targets: &'static [&'static str],
        inline_targets: &'static [&'static str],
        child_targets: &'static [&'static str],
        depth_limit: usize,
    ) -> BodyFacts {
        BodyFacts {
            read: BodyRead::CutShort { depth_limit },
            patches,
            task_targets,
            inline_targets,
            child_targets,
            sent_tasks: &[],
            started_workflows: &[],
            unnamed_calls: &[],
            passed_on: &[],
            observed_definitions: &[],
            unnamed_observing_sites: 0,
        }
    }

    /// These facts with the runs that the body starts outside itself: the `NAME` of each task that `send` or
    /// `send_keyed` of the context names as `X::call(..)`, and the `NAME` of each workflow that `start`, `start_keyed` or
    /// `signal_or_start` names so.
    #[doc(hidden)]
    pub const fn with_sent_targets(
        self,
        sent_tasks: &'static [&'static str],
        started_workflows: &'static [&'static str],
    ) -> BodyFacts {
        BodyFacts {
            sent_tasks,
            started_workflows,
            ..self
        }
    }

    /// These facts with the calls that observe another run: `state` and `published` of the context, and the members of
    /// `ChangeOf`. `observed_definitions`: the `X` of each call on `X::ref_of(..)`. `unnamed_observing_sites`: the count
    /// of the other ones.
    #[doc(hidden)]
    pub const fn with_observed_runs(
        self,
        observed_definitions: &'static [fn() -> DefinitionRef<uuid::Uuid>],
        unnamed_observing_sites: usize,
    ) -> BodyFacts {
        BodyFacts {
            observed_definitions,
            unnamed_observing_sites,
            ..self
        }
    }

    /// The definitions of the runs that the body observes, where the call writes them, in the order of the calls.
    pub(crate) fn observed_targets(&self) -> Vec<WaitTargetData> {
        self.observed_definitions
            .iter()
            .map(|definition| wait_target_of(&definition()))
            .collect()
    }

    /// Whether the body observes a run whose definition the call does not write.
    pub(crate) fn unnamed_observed_runs(&self) -> UnnamedTargets {
        UnnamedTargets::of(self.unnamed_observing_sites)
    }

    /// The tasks and workflows of the runs that the body starts outside itself, for the check
    /// `SENT_RUN_NOT_IN_DEFINITIONS`.
    pub(crate) fn sent_targets(&self) -> Vec<WaitTargetData> {
        let tasks = self.sent_tasks.iter().copied().map(WaitTargetData::Task);
        let workflows = self
            .started_workflows
            .iter()
            .copied()
            .map(WaitTargetData::Workflow);
        tasks.chain(workflows).collect()
    }

    /// How far the scan read the body.
    pub(crate) fn read(&self) -> BodyRead {
        self.read
    }

    /// Fails the build when two workflow names differ (`NEW_SEGMENT_OF_ANOTHER_WORKFLOW`): `new_segment::<D>` names a
    /// durable function of the workflow that holds the body.
    #[doc(hidden)]
    pub const fn assert_same_workflow(segment_workflow: &str, own_workflow: &str) {
        let (left, right) = (segment_workflow.as_bytes(), own_workflow.as_bytes());
        let mut at = 0;
        let same_length = left.len() == right.len();
        let mut same = same_length;
        while same && at < left.len() {
            same = left[at] == right[at];
            at += 1;
        }
        assert!(
            same,
            "NEW_SEGMENT_OF_ANOTHER_WORKFLOW: new_segment names a durable function of another workflow name"
        );
    }

    /// The patches that the body reads, for the check `PATCH_NOT_DECLARED`.
    pub(crate) fn patches(&self) -> &'static [Patch] {
        self.patches
    }

    /// The tasks that the body runs as inline steps, for the check rules of inline steps.
    pub(crate) fn inline_targets(&self) -> &'static [&'static str] {
        self.inline_targets
    }

    /// The step, child and node targets of the body, and what hides a target from the scan.
    pub(crate) fn scanned_targets(&self) -> ScannedTargets {
        ScannedTargets {
            named: self.step_targets(),
            unnamed_calls: self.unnamed_calls,
            passed_on: self.passed_on,
        }
    }

    /// The tasks and children that the body names at a call site, as wait targets of its version.
    fn step_targets(&self) -> Vec<WaitTargetData> {
        let tasks = self.task_targets.iter().copied().map(WaitTargetData::Task);
        let children = self
            .child_targets
            .iter()
            .copied()
            .map(WaitTargetData::Workflow);
        tasks.chain(children).collect()
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------------------------------------------------

/// What the scan of `#[perennial::task]` saw of the stop request in a task body.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopRequestUse {
    /// The body calls `stop_request` or `wait_stop_request`.
    Read,
    /// The body calls neither, and gives its attempt to code that the scan does not read.
    AttemptPassedOn,
    /// The body calls neither, and keeps its attempt.
    NotRead,
}

/// What `#[perennial::task]` records about the body of a task. Only the attribute writes it.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct TaskBodyFacts {
    pub(crate) stop_request: StopRequestUse,
}

impl TaskBodyFacts {
    #[doc(hidden)]
    pub const fn written_by_task_attribute(stop_request: StopRequestUse) -> TaskBodyFacts {
        TaskBodyFacts { stop_request }
    }
}

/// A task with an `async fn` body (a shared async seat or an isolated child process). The impl takes
/// `#[perennial::task]`, which writes `TASK_ATTRIBUTE` and denies `unused_must_use` on `run`. Its timeout is 1 s to
/// 49.7 days. A length in a definition is whole microseconds in a signed 64-bit number (at most
/// 9,223,372,036,854,775,807 microseconds, about 292,000 years); a deadline is at most 100,000 years, and a cancel
/// grace is at most the 64-bit maximum. `perennial::check` and `Client::create` refuse a length outside its bound with
/// `VALUE_OUT_OF_BOUND`.
pub trait Task: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    /// The closed error enum (`#[derive(PerennialError)]`), or [`NoError`].
    type Error: PerennialError;
    /// Written by `#[perennial::task]`.
    #[doc(hidden)]
    const TASK_ATTRIBUTE: TaskBodyFacts;
    #[doc(hidden)]
    const SITE_FILE: &'static str = "";
    #[doc(hidden)]
    const SITE_LINE: u32 = 0;
    #[doc(hidden)]
    const SITE_COLUMN: u32 = 0;
    fn spec() -> TaskSpec<Self>;
    fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, AttemptStop<Self::Error>>> + Send;
    /// A call of this task with `input`, for a send or a schedule.
    fn call(input: Self::Input) -> TaskCall<Self::Input, Self::Output, Self::Error> {
        TaskCall::of_definition(Self::NAME, input, || Self::spec().draft.send_facts())
    }
    /// A call of this task for a graph node (`g.task`). It has no `delay` and no `retention`.
    fn node_call(input: Self::Input) -> NodeCall<Self::Input, Self::Output, Self::Error> {
        NodeCall::new(Self::NAME, input)
    }
    /// A call of this task for `run_step` and `start_step`. It has no `delay`, no `queue` and no `retention`.
    fn step_call(input: Self::Input) -> StepCall<Self::Input, Self::Output, Self::Error> {
        StepCall::new(Self::NAME, input)
    }
    /// A call of this task for `run_inline_step`. It has no `deadline` and no `priority`.
    fn inline_call(input: Self::Input) -> InlineStepCall<Self::Input, Self::Output, Self::Error> {
        InlineStepCall::new(Self::NAME, input)
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        TaskRunRef::of_parts(id, Self::NAME.to_owned())
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
    /// Reads a stored `MaybeSent` of a send of this task with no key (`maybe.to_text()`), typed for `repeat`. Refuses the
    /// text of a keyed send with `TextOfAnotherKind`.
    fn parse_lost_send(
        text: &str,
    ) -> Result<
        MaybeSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_task_send(Self::NAME, text)
    }
    /// Reads a stored `MaybeKeyedSent` of a keyed send of this task (`maybe.to_text()`), typed for `repeat`.
    fn parse_lost_keyed_send(
        text: &str,
    ) -> Result<
        MaybeKeyedSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_keyed_task_send(Self::NAME, text)
    }
}

/// A task with a blocking `fn` body (a shared thread seat or an isolated child process). The impl takes
/// `#[perennial::task]`. The same items as [`Task`].
pub trait BlockingTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: PerennialError;
    /// Written by `#[perennial::task]`.
    #[doc(hidden)]
    const TASK_ATTRIBUTE: TaskBodyFacts;
    #[doc(hidden)]
    const SITE_FILE: &'static str = "";
    #[doc(hidden)]
    const SITE_LINE: u32 = 0;
    #[doc(hidden)]
    const SITE_COLUMN: u32 = 0;
    fn spec() -> BlockingTaskSpec<Self>;
    fn run(
        attempt: blocking_forms::Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>>;
    fn call(input: Self::Input) -> TaskCall<Self::Input, Self::Output, Self::Error> {
        TaskCall::of_definition(Self::NAME, input, || Self::spec().draft.send_facts())
    }
    fn node_call(input: Self::Input) -> NodeCall<Self::Input, Self::Output, Self::Error> {
        NodeCall::new(Self::NAME, input)
    }
    fn step_call(input: Self::Input) -> StepCall<Self::Input, Self::Output, Self::Error> {
        StepCall::new(Self::NAME, input)
    }
    fn inline_call(input: Self::Input) -> InlineStepCall<Self::Input, Self::Output, Self::Error> {
        InlineStepCall::new(Self::NAME, input)
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        TaskRunRef::of_parts(id, Self::NAME.to_owned())
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
    fn parse_lost_send(
        text: &str,
    ) -> Result<
        MaybeSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_task_send(Self::NAME, text)
    }
    fn parse_lost_keyed_send(
        text: &str,
    ) -> Result<
        MaybeKeyedSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_keyed_task_send(Self::NAME, text)
    }
}

/// The facts of a task definition that `ctx.send` gives to the core with the call; every other call leaves them to the
/// registered definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaskSendFacts {
    /// The priority of the queue of the task, 1 (highest) to 100: the priority of a send that names none.
    pub(crate) queue_priority: u8,
    /// The attempts of its retry policy, the first one included.
    pub(crate) max_attempts: u32,
}

/// A call of one task with its input and its run options. Only a task's `call` makes it.
#[derive(Debug)]
pub struct TaskCall<In, T, E> {
    task_name: &'static str,
    /// Reads the definition that made the call. So the facts are there also for a task that the `Definitions` of the
    /// program do not list: the core says what such a call becomes.
    send_facts: fn() -> TaskSendFacts,
    input: In,
    /// The input as the JSON the core stores, or the reason it does not encode.
    encoded_input: EncodedInput,
    options: TaskCallOptions,
    types: PhantomData<fn() -> (T, E)>,
}

/// A copy of the call, so a lost keyed write can be repaired by the same call again.
impl<In, T, E> Clone for TaskCall<In, T, E>
where
    In: Clone,
{
    fn clone(&self) -> TaskCall<In, T, E> {
        TaskCall {
            task_name: self.task_name,
            send_facts: self.send_facts,
            input: self.input.clone(),
            encoded_input: self.encoded_input.clone(),
            options: self.options.clone(),
            types: PhantomData,
        }
    }
}

impl<In, T, E> TaskCall<In, T, E> {
    /// The latest start of an attempt of the task run (no call: no bound). Refused on schedules (use
    /// `Schedule::start_within`).
    pub fn start_by<B: TimeBound>(mut self, start_by: StartBy<B>) -> TaskCall<In, T, E> {
        self.options.start_by = Some(start_by.to_bound());
        self
    }
    /// The run is due after this delay or at this time (no call: due now). Standalone sends only.
    pub fn delay(mut self, until: impl TimeBound) -> TaskCall<In, T, E> {
        self.options.delay = Some(until.to_bound());
        self
    }
    /// The priority of the run, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(mut self, priority: u8) -> TaskCall<In, T, E> {
        self.options.priority = Some(priority);
        self
    }
    /// The queue of this send (no call: the task's queue). Standalone sends only; a queue that no registered task
    /// declares gives `DeployError` `QueueNotRegistered`.
    pub fn queue(mut self, queue: Queue) -> TaskCall<In, T, E> {
        self.options.queue = Some(queue);
        self
    }
    /// The retention of the run (no call: the task's retention). Standalone sends only; a class that no registered
    /// task declares gives `DeployError` `RetentionClassNotRegistered`.
    pub fn retention(mut self, retention: Retention) -> TaskCall<In, T, E> {
        self.options.retention = Some(retention);
        self
    }
}

/// A call of one task as a queued step of a durable function: `ctx.run_step(Charge::step_call(input))`. It has no `delay`,
/// no `queue` and no `retention` method, so a call that sets one does not compile: a step runs in the queue of its task,
/// keeps the retention of its run, and waits with `ctx.sleep` before it starts. Only a task's `step_call` makes it.
#[derive(Debug)]
pub struct StepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    /// The input as the JSON the core stores, or the reason it does not encode.
    encoded_input: EncodedInput,
    options: StepCallOptions,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> StepCall<In, T, E> {
    /// The time that bounds the start of the step (no call: no bound).
    pub fn start_by<B: TimeBound>(mut self, start_by: StartBy<B>) -> StepCall<In, T, E> {
        self.options.start_by = Some(start_by.to_bound());
        self
    }
    /// The priority of the step, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(mut self, priority: u8) -> StepCall<In, T, E> {
        self.options.priority = Some(priority);
        self
    }
    /// The definitions that this step call can start, for a call whose definition the code picks at run time:
    /// `ctx.run_step(picked.among([ByRoad::definition(), BySea::definition()]))`. The check reads the list at the call and
    /// adds each definition to those that the version waits for. A pick outside the list quarantines the run with
    /// `STEP_NOT_IN_DEFINITIONS`.
    pub fn among(
        mut self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> StepCall<In, T, E> {
        self.options.candidates = Some(
            definitions
                .into_iter()
                .map(|definition| definition.name())
                .collect(),
        );
        self
    }
}

/// A call of one task as an inline step. It has no `deadline` and no `priority` method: an inline step runs in the
/// wake-up's seat, with no queue and no claim wait, so a call that sets either does not compile.
#[derive(Debug)]
pub struct InlineStepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    encoded_input: EncodedInput,
    /// The names that `among` gave.
    candidates: Option<Vec<&'static str>>,
    types: PhantomData<fn() -> (T, E)>,
}

/// The spec of a task with an `async fn` body. Required: the execution word and the timeout.
#[derive(Debug)]
pub struct TaskSpec<D> {
    draft: TaskDraft,
    definition: PhantomData<fn() -> D>,
}

impl<D: Task> TaskSpec<D> {
    /// `timeout`: 1 s to 49.7 days, the longest one attempt may run.
    pub fn new(execution: Execution, timeout: Duration) -> TaskSpec<D> {
        TaskSpec {
            draft: TaskDraft::new(execution, timeout),
            definition: PhantomData,
        }
    }
    /// No call: the default queue.
    pub fn queue(mut self, queue: Queue) -> TaskSpec<D> {
        self.draft.queue = queue;
        self.draft.queue_set = true;
        self
    }
    /// No call: no retry, at most one attempt.
    pub fn retry(mut self, retry: Retry<D::Error>) -> TaskSpec<D> {
        self.draft.retry = retry.data();
        self.draft.retry_set = true;
        self
    }
    /// No call: the default retention of the app (`Definitions::default_retention`).
    pub fn retention(mut self, retention: Retention) -> TaskSpec<D> {
        self.draft.retention = Some(retention);
        self
    }
    /// After a stop request, how long the body has to reach a cancel point before its child process drains (above
    /// 0, no maximum). No call: 5 seconds.
    pub fn cancel_grace(mut self, grace: Duration) -> TaskSpec<D> {
        self.draft.cancel_grace = Some(grace);
        self
    }
    /// How much live output one attempt stores. No call: 1 GiB. The chunk that would pass the limit is not stored, the
    /// output is cut there, and the body goes on.
    pub fn output_limit(mut self, limit: OutputLimit) -> TaskSpec<D> {
        self.draft.output_limit = Some(limit);
        self
    }
    /// What an isolated body does at a stop request. No call: `OnStopRequest::KillAfterGrace`. Isolated execution only:
    /// `check` refuses it on a shared task (`OnStopRequestOnSharedTask`).
    pub fn on_stop_request(mut self, on_stop_request: OnStopRequest) -> TaskSpec<D> {
        self.draft.on_stop_request = on_stop_request;
        self.draft.on_stop_request_set = true;
        self
    }
    pub fn publish<V: Value>(mut self, value: PublishedValue<V>) -> TaskSpec<D> {
        self.draft.published.push(value.name());
        self
    }
    pub fn run_limit(mut self, limit: impl RunLimitScope) -> TaskSpec<D> {
        self.draft.run_limit = Some(crate::sealed::LimitSource::to_data(&limit));
        self
    }
}

/// The spec of a task with a blocking `fn` body. The same parts as [`TaskSpec`]. A thread seat cannot be
/// cancelled: a cancel grace on a shared blocking task is a check problem (`CancelGraceOnBlockingSharedTask`).
// A blocking definition has its own spec type, so `new` is one name for both forms (v9:
// `TaskDefinitionSpec::new_blocking`).
#[derive(Debug)]
pub struct BlockingTaskSpec<D> {
    draft: TaskDraft,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingTask> BlockingTaskSpec<D> {
    pub fn new(execution: Execution, timeout: Duration) -> BlockingTaskSpec<D> {
        BlockingTaskSpec {
            draft: TaskDraft::new(execution, timeout),
            definition: PhantomData,
        }
    }
    pub fn queue(mut self, queue: Queue) -> BlockingTaskSpec<D> {
        self.draft.queue = queue;
        self.draft.queue_set = true;
        self
    }
    pub fn retry(mut self, retry: Retry<D::Error>) -> BlockingTaskSpec<D> {
        self.draft.retry = retry.data();
        self.draft.retry_set = true;
        self
    }
    pub fn retention(mut self, retention: Retention) -> BlockingTaskSpec<D> {
        self.draft.retention = Some(retention);
        self
    }
    /// Isolated execution only (a thread seat cannot be cancelled). No call: 5 seconds.
    pub fn cancel_grace(mut self, grace: Duration) -> BlockingTaskSpec<D> {
        self.draft.cancel_grace = Some(grace);
        self
    }
    /// How much live output one attempt stores. No call: 1 GiB. The chunk that would pass the limit is not stored, the
    /// output is cut there, and the body goes on.
    pub fn output_limit(mut self, limit: OutputLimit) -> BlockingTaskSpec<D> {
        self.draft.output_limit = Some(limit);
        self
    }
    /// Isolated execution only: `check` refuses it on a shared task (`OnStopRequestOnSharedTask`).
    pub fn on_stop_request(mut self, on_stop_request: OnStopRequest) -> BlockingTaskSpec<D> {
        self.draft.on_stop_request = on_stop_request;
        self.draft.on_stop_request_set = true;
        self
    }
    pub fn publish<V: Value>(mut self, value: PublishedValue<V>) -> BlockingTaskSpec<D> {
        self.draft.published.push(value.name());
        self
    }
    pub fn run_limit(mut self, limit: impl RunLimitScope) -> BlockingTaskSpec<D> {
        self.draft.run_limit = Some(crate::sealed::LimitSource::to_data(&limit));
        self
    }
}

/// A task whose body reads and writes application tables in the step transaction of the Perennial database, exactly
/// once (`run_database_step`). Its body gets the step's [`CallerTransaction`] on a [`StepConnection`](crate::StepConnection).
pub trait DatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: PerennialError;
    #[doc(hidden)]
    const SITE_FILE: &'static str = "";
    #[doc(hidden)]
    const SITE_LINE: u32 = 0;
    #[doc(hidden)]
    const SITE_COLUMN: u32 = 0;
    fn spec() -> DatabaseStepSpec<Self>;
    fn run(
        tx: &mut CallerTransaction<'_>,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, DatabaseStepStop<Self::Error>>> + Send;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> {
        DatabaseStepCall::new(Self::NAME, input)
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
}

/// A database step task with a blocking `fn` body.
pub trait BlockingDatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: PerennialError;
    #[doc(hidden)]
    const SITE_FILE: &'static str = "";
    #[doc(hidden)]
    const SITE_LINE: u32 = 0;
    #[doc(hidden)]
    const SITE_COLUMN: u32 = 0;
    fn spec() -> BlockingDatabaseStepSpec<Self>;
    fn run(
        tx: &mut blocking_forms::CallerTransaction<'_>,
        input: Self::Input,
    ) -> Result<Self::Output, DatabaseStepStop<Self::Error>>;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> {
        DatabaseStepCall::new(Self::NAME, input)
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
}

/// A call of a database step task. Only `DatabaseStepTask::call` and `BlockingDatabaseStepTask::call` make it.
#[derive(Debug)]
pub struct DatabaseStepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    encoded_input: EncodedInput,
    /// The names that `among` gave.
    candidates: Option<Vec<&'static str>>,
    types: PhantomData<fn() -> (T, E)>,
}

/// The spec of a database step task. Required: `timeout`, below the wake-up time limit. Its retention follows the
/// workflow run.
#[derive(Debug)]
pub struct DatabaseStepSpec<D> {
    data: DatabaseStepSpecData,
    definition: PhantomData<fn() -> D>,
}

impl<D: DatabaseStepTask> DatabaseStepSpec<D> {
    pub fn new(timeout: Duration) -> DatabaseStepSpec<D> {
        DatabaseStepSpec {
            data: DatabaseStepSpecData {
                timeout,
                retry: None,
            },
            definition: PhantomData,
        }
    }
    /// A retry rolls back to a savepoint on a declared error or a timeout. No call: no retry.
    pub fn retry(mut self, retry: Retry<D::Error>) -> DatabaseStepSpec<D> {
        self.data.retry = Some(retry.data());
        self
    }
}

/// The spec of a blocking database step task.
#[derive(Debug)]
pub struct BlockingDatabaseStepSpec<D> {
    data: DatabaseStepSpecData,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingDatabaseStepTask> BlockingDatabaseStepSpec<D> {
    pub fn new(timeout: Duration) -> BlockingDatabaseStepSpec<D> {
        BlockingDatabaseStepSpec {
            data: DatabaseStepSpecData {
                timeout,
                retry: None,
            },
            definition: PhantomData,
        }
    }
    pub fn retry(mut self, retry: Retry<D::Error>) -> BlockingDatabaseStepSpec<D> {
        self.data.retry = Some(retry.data());
        self
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Durable functions
// ---------------------------------------------------------------------------------------------------------------------

/// A durable function with an `async fn` body. Its body returns `Result<Output, RunStop<Error>>`, so `?` works.
/// `VERSION`: 1 to 32,767. The impl takes `#[perennial::workflow]`, which writes `BODY_FACTS` and scans the body.
pub trait DurableFunction: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u16;
    type Input: Value;
    type Output: Value;
    type Error: PerennialError;
    /// Written by `#[perennial::workflow]`.
    #[doc(hidden)]
    const BODY_FACTS: BodyFacts;
    #[doc(hidden)]
    const SITE_FILE: &'static str = "";
    #[doc(hidden)]
    const SITE_LINE: u32 = 0;
    #[doc(hidden)]
    const SITE_COLUMN: u32 = 0;
    fn spec() -> DurableFunctionSpec<Self>;
    fn run(
        ctx: WorkflowContext,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, RunStop<Self::Error>>> + Send;
    fn call(input: Self::Input) -> DurableFunctionCall<Self::Input, Self::Output, Self::Error> {
        DurableFunctionCall::new(Self::NAME, Self::VERSION, input)
    }
    /// A call of this workflow for a child (`run_child`, `start_child`, `g.child`). It has no `delay` and no `retention`.
    fn child_call(input: Self::Input) -> DurableChildCall<Self::Input, Self::Output, Self::Error> {
        DurableChildCall::new(Self::NAME, Self::VERSION, input)
    }
    fn ref_of(id: WorkflowRunId) -> DurableRunRef<Self::Input, Self::Output, Self::Error> {
        DurableRunRef::of_parts(id, Self::NAME.to_owned(), Self::VERSION)
    }
    fn definition() -> DefinitionRef<DurableRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_durable(Self::NAME, Self::VERSION)
    }
    /// Reads a stored `MaybeStarted` of a start of this function with no key, typed for `repeat`. Refuses the text of a
    /// keyed start with `TextOfAnotherKind`.
    fn parse_lost_start(
        text: &str,
    ) -> Result<
        MaybeStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_durable_start(Self::NAME, Self::VERSION, text)
    }
    /// Reads a stored `MaybeKeyedStarted` of a keyed start of this function, typed for `repeat`.
    fn parse_lost_keyed_start(
        text: &str,
    ) -> Result<
        MaybeKeyedStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_keyed_durable_start(Self::NAME, Self::VERSION, text)
    }
}

/// A durable function with a blocking `fn` body. The same items as [`DurableFunction`].
pub trait BlockingDurableFunction: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u16;
    type Input: Value;
    type Output: Value;
    type Error: PerennialError;
    /// Written by `#[perennial::workflow]`.
    #[doc(hidden)]
    const BODY_FACTS: BodyFacts;
    #[doc(hidden)]
    const SITE_FILE: &'static str = "";
    #[doc(hidden)]
    const SITE_LINE: u32 = 0;
    #[doc(hidden)]
    const SITE_COLUMN: u32 = 0;
    fn spec() -> BlockingDurableFunctionSpec<Self>;
    fn run(
        ctx: blocking_forms::WorkflowContext,
        input: Self::Input,
    ) -> Result<Self::Output, RunStop<Self::Error>>;
    fn call(input: Self::Input) -> DurableFunctionCall<Self::Input, Self::Output, Self::Error> {
        DurableFunctionCall::new(Self::NAME, Self::VERSION, input)
    }
    fn child_call(input: Self::Input) -> DurableChildCall<Self::Input, Self::Output, Self::Error> {
        DurableChildCall::new(Self::NAME, Self::VERSION, input)
    }
    fn ref_of(id: WorkflowRunId) -> DurableRunRef<Self::Input, Self::Output, Self::Error> {
        DurableRunRef::of_parts(id, Self::NAME.to_owned(), Self::VERSION)
    }
    fn definition() -> DefinitionRef<DurableRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_durable(Self::NAME, Self::VERSION)
    }
    fn parse_lost_start(
        text: &str,
    ) -> Result<
        MaybeStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_durable_start(Self::NAME, Self::VERSION, text)
    }
    fn parse_lost_keyed_start(
        text: &str,
    ) -> Result<
        MaybeKeyedStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_keyed_durable_start(Self::NAME, Self::VERSION, text)
    }
}

/// A call of one durable function with its input and its run options. Only `call` makes it.
#[derive(Debug)]
pub struct DurableFunctionCall<In, T, E> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    encoded_input: EncodedInput,
    options: WorkflowCallOptions,
    types: PhantomData<fn() -> (T, E)>,
}

/// A copy of the call, so a lost keyed write can be repaired by the same call again.
impl<In, T, E> Clone for DurableFunctionCall<In, T, E>
where
    In: Clone,
{
    fn clone(&self) -> DurableFunctionCall<In, T, E> {
        DurableFunctionCall {
            workflow_name: self.workflow_name,
            workflow_version: self.workflow_version,
            input: self.input.clone(),
            encoded_input: self.encoded_input.clone(),
            options: self.options.clone(),
            types: PhantomData,
        }
    }
}

/// A call of one graph with its input and its run options. Only `Graph::call` makes it.
#[derive(Debug)]
pub struct GraphCall<In, T> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    encoded_input: EncodedInput,
    options: WorkflowCallOptions,
    types: PhantomData<fn() -> T>,
}

/// A copy of the call, so a lost keyed write can be repaired by the same call again.
impl<In, T> Clone for GraphCall<In, T>
where
    In: Clone,
{
    fn clone(&self) -> GraphCall<In, T> {
        GraphCall {
            workflow_name: self.workflow_name,
            workflow_version: self.workflow_version,
            input: self.input.clone(),
            encoded_input: self.encoded_input.clone(),
            options: self.options.clone(),
            types: PhantomData,
        }
    }
}

macro_rules! workflow_call_options {
    ($name:ident < $($param:ident),* >) => {
        impl<$($param),*> $name<$($param),*> {
            /// This run ends `DeadlinePassed` at this length after its due time (no call: the version's deadline). It takes
            /// no `RunDeadline::NoDeadline`: only a definition can say that its runs have no deadline. Refused on
            /// schedules.
            pub fn deadline(mut self, deadline: Duration) -> $name<$($param),*> {
                self.options.deadline = Some(deadline);
                self
            }
            /// The run begins after this delay or at this time (no call: now). Standalone starts only.
            pub fn delay(mut self, until: impl TimeBound) -> $name<$($param),*> {
                self.options.delay = Some(until.to_bound());
                self
            }
            /// The priority of the run's wake-ups (no call: the queue's priority). Refused on schedules.
            pub fn priority(mut self, priority: u8) -> $name<$($param),*> {
                self.options.priority = Some(priority);
                self
            }
            /// The retention of the run (no call: the version's retention). Standalone starts only; a class that no
            /// registered definition declares gives `DeployError` `RetentionClassNotRegistered`.
            pub fn retention(mut self, retention: Retention) -> $name<$($param),*> {
                self.options.retention = Some(retention);
                self
            }
        }
    };
}

workflow_call_options!(DurableFunctionCall<In, T, E>);
workflow_call_options!(GraphCall<In, T>);

/// A call that starts a workflow run: a durable-function call or a graph call. `Run` is the ref type of its run.
pub trait StartCall:
    Sealed + crate::sealed::StartCallData<RunOf = <Self as StartCall>::Run>
{
    type Run: RunRef;
}

impl<In, T, E> Sealed for DurableFunctionCall<In, T, E> {}
impl<In: Value, T: Value, E: PerennialError> StartCall for DurableFunctionCall<In, T, E> {
    type Run = DurableRunRef<In, T, E>;
}
impl<In, T> Sealed for GraphCall<In, T> {}
impl<In: Value, T: Value> StartCall for GraphCall<In, T> {
    type Run = GraphRunRef<In, T>;
}

impl<In: Value, T: Value, E: PerennialError> crate::sealed::StartCallData
    for DurableFunctionCall<In, T, E>
{
    type RunOf = DurableRunRef<In, T, E>;
    fn start_parts(&self) -> crate::sealed::StartParts<'_> {
        crate::sealed::StartParts {
            name: self.workflow_name,
            version: self.workflow_version,
            form: perennial_core::definitions::WorkflowForm::DurableFunction,
            encoded_input: &self.encoded_input,
            options: &self.options,
        }
    }
    fn run_of(&self, id: WorkflowRunId) -> DurableRunRef<In, T, E> {
        DurableRunRef::of_parts(id, self.workflow_name.to_owned(), self.workflow_version)
    }
}

impl<In: Value, T: Value> crate::sealed::StartCallData for GraphCall<In, T> {
    type RunOf = GraphRunRef<In, T>;
    fn start_parts(&self) -> crate::sealed::StartParts<'_> {
        crate::sealed::StartParts {
            name: self.workflow_name,
            version: self.workflow_version,
            form: perennial_core::definitions::WorkflowForm::Graph,
            encoded_input: &self.encoded_input,
            options: &self.options,
        }
    }
    fn run_of(&self, id: WorkflowRunId) -> GraphRunRef<In, T> {
        GraphRunRef::of_parts(id, self.workflow_name.to_owned(), self.workflow_version)
    }
}

/// A call of one task as a node of a graph: `g.task("charge", Charge::node_call(input))`. It has no `delay`
/// and no `retention` method, so a call that sets one does not compile: a node waits with `g.sleep`, and it keeps the
/// retention of its run. Only a task's `node_call` makes it.
#[derive(Debug)]
pub struct NodeCall<In, T, E> {
    task_name: &'static str,
    input: In,
    encoded_input: EncodedInput,
    start_by: Option<StartBy<crate::registry::Bound>>,
    priority: Option<u8>,
    queue: Option<Queue>,
    /// The names that `among` gave.
    candidates: Option<Vec<&'static str>>,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> NodeCall<In, T, E> {
    /// The time that bounds the start of the node (no call: no bound).
    pub fn start_by<B: TimeBound>(mut self, start_by: StartBy<B>) -> NodeCall<In, T, E> {
        self.start_by = Some(start_by.to_bound());
        self
    }
    /// The priority of the node, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(mut self, priority: u8) -> NodeCall<In, T, E> {
        self.priority = Some(priority);
        self
    }
    /// The queue of the node (no call: the task's queue).
    pub fn queue(mut self, queue: Queue) -> NodeCall<In, T, E> {
        self.queue = Some(queue);
        self
    }
    /// The definitions that this node call can start, for a graph node whose definition the builder picks at run time:
    /// `g.task("ship", picked.among([ByRoad::definition(), BySea::definition()]))`. The check reads the list at the call and
    /// adds each definition to those that the version waits for. A pick outside the list refuses the build of the graph
    /// with `NODE_DEFINITION_NOT_IN_CANDIDATES`.
    pub fn among(
        mut self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> NodeCall<In, T, E> {
        self.candidates = Some(
            definitions
                .into_iter()
                .map(|definition| definition.name())
                .collect(),
        );
        self
    }
}

/// A call of one durable function as a child: of a durable function (`run_child`, `start_child`) or of a graph
/// (`g.child`). It has no `delay` and no `retention` method, so a call that sets one does not compile. Only
/// `DurableFunction::child_call` and `BlockingDurableFunction::child_call` make it.
#[derive(Debug)]
pub struct DurableChildCall<In, T, E> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    encoded_input: EncodedInput,
    deadline: Option<Duration>,
    priority: Option<u8>,
    /// The names that `among` gave.
    candidates: Option<Vec<&'static str>>,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> DurableChildCall<In, T, E> {
    /// The child ends `DeadlinePassed` at this length after its due time (no call: the version's deadline). Only a
    /// definition can say that its runs have no deadline.
    pub fn deadline(mut self, deadline: Duration) -> DurableChildCall<In, T, E> {
        self.deadline = Some(deadline);
        self
    }
    /// The priority of the child's wake-ups, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(mut self, priority: u8) -> DurableChildCall<In, T, E> {
        self.priority = Some(priority);
        self
    }
    /// The definitions that this child call can start, for a call whose definition the code picks at run time. The check
    /// reads the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run of a durable function with `STEP_NOT_IN_DEFINITIONS`, and refuses the build of a graph with
    /// `NODE_DEFINITION_NOT_IN_CANDIDATES`.
    pub fn among(
        mut self,
        definitions: impl IntoIterator<Item = DefinitionRef<DurableRunRef<In, T, E>>>,
    ) -> DurableChildCall<In, T, E> {
        self.candidates = Some(
            definitions
                .into_iter()
                .map(|definition| definition.name())
                .collect(),
        );
        self
    }
}

/// A call of one graph as a child: of a durable function (`run_child`, `start_child`) or of a graph (`g.child`). It has
/// no `delay` and no `retention` method, so a call that sets one does not compile. Only `Graph::child_call` makes
/// it.
#[derive(Debug)]
pub struct GraphChildCall<In, T> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    encoded_input: EncodedInput,
    deadline: Option<Duration>,
    priority: Option<u8>,
    /// The names that `among` gave.
    candidates: Option<Vec<&'static str>>,
    types: PhantomData<fn() -> T>,
}

impl<In, T> GraphChildCall<In, T> {
    /// The child ends `DeadlinePassed` at this length after its due time (no call: the version's deadline). Only a
    /// definition can say that its runs have no deadline.
    pub fn deadline(mut self, deadline: Duration) -> GraphChildCall<In, T> {
        self.deadline = Some(deadline);
        self
    }
    /// The priority of the child's wake-ups, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(mut self, priority: u8) -> GraphChildCall<In, T> {
        self.priority = Some(priority);
        self
    }
    /// The definitions that this child call can start, for a call whose definition the code picks at run time. The check
    /// reads the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run of a durable function with `STEP_NOT_IN_DEFINITIONS`, and refuses the build of a graph with
    /// `NODE_DEFINITION_NOT_IN_CANDIDATES`.
    pub fn among(
        mut self,
        definitions: impl IntoIterator<Item = DefinitionRef<GraphRunRef<In, T>>>,
    ) -> GraphChildCall<In, T> {
        self.candidates = Some(
            definitions
                .into_iter()
                .map(|definition| definition.name())
                .collect(),
        );
        self
    }
}

/// A call that makes a child run: a durable-function child call or a graph child call. `Run` is the ref type of its run.
pub trait ChildCall:
    Sealed + crate::sealed::ChildCallData<RunOf = <Self as ChildCall>::Run>
{
    type Run: RunRef;
}

impl<In, T, E> Sealed for DurableChildCall<In, T, E> {}
impl<In: Value, T: Value, E: PerennialError> ChildCall for DurableChildCall<In, T, E> {
    type Run = DurableRunRef<In, T, E>;
}
impl<In, T> Sealed for GraphChildCall<In, T> {}
impl<In: Value, T: Value> ChildCall for GraphChildCall<In, T> {
    type Run = GraphRunRef<In, T>;
}

impl<In: Serialize, T, E> NodeCall<In, T, E> {
    pub(crate) fn new(task_name: &'static str, input: In) -> NodeCall<In, T, E> {
        let encoded_input = encode_input(&input);
        NodeCall {
            task_name,
            input,
            encoded_input,
            start_by: None,
            priority: None,
            queue: None,
            candidates: None,
            types: PhantomData,
        }
    }
}

impl<In, T, E> NodeCall<In, T, E> {
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn input(&self) -> &In {
        &self.input
    }
    pub(crate) fn encoded_input(&self) -> &EncodedInput {
        &self.encoded_input
    }
    pub(crate) fn node_priority(&self) -> Option<u8> {
        self.priority
    }
    pub(crate) fn node_queue(&self) -> Option<Queue> {
        self.queue
    }
    pub(crate) fn node_start_by(&self) -> Option<&StartBy<crate::registry::Bound>> {
        self.start_by.as_ref()
    }
    pub(crate) fn candidates(&self) -> Option<&[&'static str]> {
        self.candidates.as_deref()
    }
}

impl<In: Serialize, T, E> DurableChildCall<In, T, E> {
    pub(crate) fn new(
        workflow_name: &'static str,
        workflow_version: u16,
        input: In,
    ) -> DurableChildCall<In, T, E> {
        let encoded_input = encode_input(&input);
        DurableChildCall {
            workflow_name,
            workflow_version,
            input,
            encoded_input,
            deadline: None,
            priority: None,
            candidates: None,
            types: PhantomData,
        }
    }
}

impl<In: Value, T: Value, E: PerennialError> crate::sealed::ChildCallData
    for DurableChildCall<In, T, E>
{
    type RunOf = DurableRunRef<In, T, E>;
    fn child_parts(&self) -> crate::sealed::ChildParts<'_> {
        crate::sealed::ChildParts {
            name: self.workflow_name,
            version: self.workflow_version,
            encoded_input: &self.encoded_input,
            deadline: self.deadline,
            priority: self.priority,
            candidates: self.candidates.as_deref(),
            input: &self.input,
        }
    }
    fn run_of(&self, id: WorkflowRunId) -> DurableRunRef<In, T, E> {
        DurableRunRef::of_parts(id, self.workflow_name.to_owned(), self.workflow_version)
    }
}

impl<In: Serialize, T> GraphChildCall<In, T> {
    pub(crate) fn new(
        workflow_name: &'static str,
        workflow_version: u16,
        input: In,
    ) -> GraphChildCall<In, T> {
        let encoded_input = encode_input(&input);
        GraphChildCall {
            workflow_name,
            workflow_version,
            input,
            encoded_input,
            deadline: None,
            priority: None,
            candidates: None,
            types: PhantomData,
        }
    }
}

impl<In: Value, T: Value> crate::sealed::ChildCallData for GraphChildCall<In, T> {
    type RunOf = GraphRunRef<In, T>;
    fn child_parts(&self) -> crate::sealed::ChildParts<'_> {
        crate::sealed::ChildParts {
            name: self.workflow_name,
            version: self.workflow_version,
            encoded_input: &self.encoded_input,
            deadline: self.deadline,
            priority: self.priority,
            candidates: self.candidates.as_deref(),
            input: &self.input,
        }
    }
    fn run_of(&self, id: WorkflowRunId) -> GraphRunRef<In, T> {
        GraphRunRef::of_parts(id, self.workflow_name.to_owned(), self.workflow_version)
    }
}

/// A task or a workflow that starts when a workflow run or a step ends, with the end as its input (checked by the
/// compiler). It runs for every end. A hook that cannot start records `WorkflowRunEvent::EndHookNotStarted`; the end
/// of the subject goes on.
#[derive(Debug)]
pub struct EndHook<I> {
    data: EndHookTargetData,
    input: PhantomData<fn(I)>,
}

impl<I> EndHook<I> {
    /// A task end hook. `start_within`: `Some(d)`, a length above 0 (no maximum) from the end of the run or the
    /// step in which every attempt, retries too, must begin, or `None` (no bound).
    pub fn task<T, E>(
        target: DefinitionRef<TaskRunRef<I, T, E>>,
        start_within: Option<Duration>,
    ) -> EndHook<I> {
        EndHook {
            data: EndHookTargetData::Task {
                name: target.name(),
                deadline: start_within,
            },
            input: PhantomData,
        }
    }
    /// A workflow end hook: a durable function or a graph (bounded by its own run deadline; no hook deadline).
    pub fn workflow<R: WorkflowRef<Input = I>>(target: DefinitionRef<R>) -> EndHook<I> {
        EndHook {
            data: EndHookTargetData::Workflow {
                name: target.name(),
                version: target.version().unwrap_or(1),
            },
            input: PhantomData,
        }
    }
}

/// The spec of a durable function. Required: the execution word and the deadline. Default:
/// `max_steps_per_segment` 1,000.
#[derive(Debug)]
pub struct DurableFunctionSpec<D> {
    draft: DurableDraft,
    definition: PhantomData<fn() -> D>,
}

/// The spec of a blocking durable function. The same parts as [`DurableFunctionSpec`].
#[derive(Debug)]
pub struct BlockingDurableFunctionSpec<D> {
    draft: DurableDraft,
    definition: PhantomData<fn() -> D>,
}

macro_rules! durable_function_spec {
    ($spec:ident, $definition:ident) => {
        impl<D: $definition> $spec<D> {
            /// `deadline`: the run ends `DeadlinePassed` after it, or `RunDeadline::NoDeadline`.
            pub fn new(execution: Execution, deadline: impl Into<RunDeadline>) -> $spec<D> {
                $spec {
                    draft: DurableDraft::new(execution, deadline.into()),
                    definition: PhantomData,
                }
            }
            /// No call: the default queue.
            pub fn queue(mut self, queue: Queue) -> $spec<D> {
                self.draft.shared.queue = queue;
                self.draft.shared.queue_set = true;
                self
            }
            /// No call: the default retention of the app.
            pub fn retention(mut self, retention: Retention) -> $spec<D> {
                self.draft.shared.retention = Some(retention);
                self
            }
            pub fn signal<P: Value, R: Send + 'static, M: MatchKey>(
                mut self,
                signal: Signal<P, R, M>,
            ) -> $spec<D> {
                self.draft.shared.add_signal(signal.spec_data());
                self
            }
            pub fn publish<V: Value>(mut self, value: PublishedValue<V>) -> $spec<D> {
                self.draft.shared.published.push(value.name());
                self
            }
            pub fn end_hook(
                mut self,
                hook: EndHook<RunEndHookInput<D::Input, D::Output, D::Error>>,
            ) -> $spec<D> {
                self.draft.shared.end_hooks.push(hook.into_data());
                self
            }
            pub fn run_limit(mut self, limit: impl RunLimitScope) -> $spec<D> {
                self.draft.shared.run_limit = Some(crate::sealed::LimitSource::to_data(&limit));
                self
            }
            pub fn patch(mut self, patch: Patch) -> $spec<D> {
                self.draft.patches.push(patch.name());
                self
            }
            /// Steps per segment before the run rolls over with `new_segment` (1 to 10,000). No call: 1,000.
            pub fn max_steps_per_segment(mut self, steps: u32) -> $spec<D> {
                self.draft.max_steps_per_segment = steps;
                self
            }
            /// Declares a definition that the check cannot see at a call:
            /// - the definition of each run that the body reads (`ctx.state`, `ctx.published`) or waits on (`ChangeOf`).
            ///   Without it the run is quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`;
            /// - each task or workflow that the body calls through a helper, or after the bound of the body scan.
            ///
            /// A call that picks its target at run time does not belong here: it names its candidates in `among`.
            pub fn other_target<R>(mut self, definition: DefinitionRef<R>) -> $spec<D> {
                self.draft
                    .shared
                    .other_targets
                    .push(wait_target_of(&definition));
                self
            }
        }
        impl<D> $spec<D> {
            /// The spec as plain data, with the app's default retention where the spec chose none.
            pub(crate) fn into_resolved(
                self,
                form: BodyForm,
                default_retention: Retention,
            ) -> ResolvedSpec<DurableFunctionSpecData> {
                self.draft.resolve(form, default_retention)
            }
        }
    };
}

durable_function_spec!(DurableFunctionSpec, DurableFunction);
durable_function_spec!(BlockingDurableFunctionSpec, BlockingDurableFunction);

// ---------------------------------------------------------------------------------------------------------------------
// Graphs
// ---------------------------------------------------------------------------------------------------------------------

/// A graph: nodes built from the run's input at its first wake-up. It declares no error and takes no end request (a
/// graceful stop is a cancel with `RunningSteps::LetRunningStepsFinish`). `VERSION`: 1 to 32,767. The impl takes
/// `#[perennial::workflow]`.
pub trait Graph: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u16;
    type Input: Value;
    type Output: Value;
    /// Written by `#[perennial::workflow]`.
    #[doc(hidden)]
    const BODY_FACTS: BodyFacts;
    #[doc(hidden)]
    const SITE_FILE: &'static str = "";
    #[doc(hidden)]
    const SITE_LINE: u32 = 0;
    #[doc(hidden)]
    const SITE_COLUMN: u32 = 0;
    fn spec() -> GraphSpec<Self>;
    fn build(g: &mut GraphBuilder, input: Self::Input) -> GraphEnd<Self::Output>;
    fn call(input: Self::Input) -> GraphCall<Self::Input, Self::Output> {
        GraphCall::new(Self::NAME, Self::VERSION, input)
    }
    /// A call of this workflow for a child (`run_child`, `start_child`, `g.child`). It has no `delay` and no `retention`.
    fn child_call(input: Self::Input) -> GraphChildCall<Self::Input, Self::Output> {
        GraphChildCall::new(Self::NAME, Self::VERSION, input)
    }
    fn ref_of(id: WorkflowRunId) -> GraphRunRef<Self::Input, Self::Output> {
        GraphRunRef::of_parts(id, Self::NAME.to_owned(), Self::VERSION)
    }
    fn definition() -> DefinitionRef<GraphRunRef<Self::Input, Self::Output>> {
        DefinitionRef::of_graph(Self::NAME, Self::VERSION)
    }
    /// Reads a stored `MaybeStarted` of a start of this graph with no key, typed for `repeat`. Refuses the text of a keyed
    /// start with `TextOfAnotherKind`.
    fn parse_lost_start(
        text: &str,
    ) -> Result<MaybeStarted<GraphRunRef<Self::Input, Self::Output>>, InvalidCall<ParseLostInvalid>>
    {
        crate::lost_parse::parse_lost_graph_start(Self::NAME, Self::VERSION, text)
    }
    /// Reads a stored `MaybeKeyedStarted` of a keyed start of this graph, typed for `repeat`.
    fn parse_lost_keyed_start(
        text: &str,
    ) -> Result<
        MaybeKeyedStarted<GraphRunRef<Self::Input, Self::Output>>,
        InvalidCall<ParseLostInvalid>,
    > {
        crate::lost_parse::parse_lost_keyed_graph_start(Self::NAME, Self::VERSION, text)
    }
}

/// The spec of a graph. Required: the execution word, the deadline and a first check input (1 to 100 in all):
/// `perennial::check` builds the graph from each check input to check its nodes, joins and end.
#[derive(Debug)]
pub struct GraphSpec<D> {
    draft: GraphDraft,
    definition: PhantomData<fn() -> D>,
}

impl<D> GraphSpec<D> {
    /// The spec as plain data, with the app's default retention where the spec chose none.
    pub(crate) fn into_resolved(self, default_retention: Retention) -> ResolvedSpec<GraphSpecData> {
        self.draft.resolve(default_retention)
    }
}

impl<D: Graph> GraphSpec<D> {
    pub fn new(
        execution: Execution,
        deadline: impl Into<RunDeadline>,
        check_input: D::Input,
    ) -> GraphSpec<D> {
        GraphSpec {
            draft: GraphDraft::new(execution, deadline.into(), check_input),
            definition: PhantomData,
        }
    }
    pub fn queue(mut self, queue: Queue) -> GraphSpec<D> {
        self.draft.shared.queue = queue;
        self.draft.shared.queue_set = true;
        self
    }
    pub fn retention(mut self, retention: Retention) -> GraphSpec<D> {
        self.draft.shared.retention = Some(retention);
        self
    }
    /// One more input that `perennial::check` builds the graph from: 1 to 100 in all.
    pub fn check_input(mut self, input: D::Input) -> GraphSpec<D> {
        self.draft.check_inputs.push(encode_input(&input));
        self
    }
    /// A graph signal takes no reply (`Infallible`).
    pub fn signal<P: Value, M: MatchKey>(
        mut self,
        signal: Signal<P, std::convert::Infallible, M>,
    ) -> GraphSpec<D> {
        self.draft.shared.add_signal(signal.spec_data());
        self
    }
    pub fn publish<V: Value>(mut self, value: PublishedValue<V>) -> GraphSpec<D> {
        self.draft.shared.published.push(value.name());
        self
    }
    pub fn end_hook(
        mut self,
        hook: EndHook<GraphRunEndHookInput<D::Input, D::Output>>,
    ) -> GraphSpec<D> {
        self.draft.shared.end_hooks.push(hook.into_data());
        self
    }
    pub fn run_limit(mut self, limit: impl RunLimitScope) -> GraphSpec<D> {
        self.draft.shared.run_limit = Some(crate::sealed::LimitSource::to_data(&limit));
        self
    }
    /// Declares a task or a workflow of a node that the check cannot see: the builder adds the node through a helper, or
    /// after the bound of the scan. A node that picks its target at run time does not belong here: it names its
    /// candidates in `among`.
    pub fn other_target<R>(mut self, definition: DefinitionRef<R>) -> GraphSpec<D> {
        self.draft
            .shared
            .other_targets
            .push(wait_target_of(&definition));
        self
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Schedules and the registry
// ---------------------------------------------------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Weekday {
    Monday,
    Tuesday,
    Wednesday,
    Thursday,
    Friday,
    Saturday,
    Sunday,
}

/// When a schedule fires, in its time zone.
#[derive(Debug, Clone)]
pub struct SchedulePattern {
    pattern: PatternData,
}

impl SchedulePattern {
    /// Every day at `hour` (0..=23) and `minute` (0..=59).
    pub fn daily(hour: u8, minute: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: PatternData::daily(hour, minute),
        }
    }
    /// Every `every` (1 second or more), counted from the schedule's first registration or from the last change of
    /// its pattern or time zone.
    pub fn interval(every: Duration) -> SchedulePattern {
        SchedulePattern {
            pattern: PatternData::interval(every),
        }
    }
    /// Every hour at `minute` (0..=59) and `second` (0..=59).
    pub fn hourly(minute: u8, second: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: PatternData::hourly(minute, second),
        }
    }
    /// On each weekday in `days` (not empty) at `hour` and `minute`.
    pub fn weekly(days: &[Weekday], hour: u8, minute: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: PatternData::weekly(days, hour, minute),
        }
    }
    /// Monthly on `day` (1..=31; a shorter month skips the days it does not have) at `hour` and `minute`.
    pub fn monthly(day: u8, hour: u8, minute: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: PatternData::monthly(day, hour, minute),
        }
    }
    /// A cron expression, at most 255 bytes; `perennial::check` and the call refuse a malformed or longer one.
    pub fn cron(expression: &str) -> SchedulePattern {
        SchedulePattern {
            pattern: PatternData::Document(expression.to_owned()),
        }
    }
    /// The fire times in `[start, end)` in `timezone`, at most `limit` (1 to 10,000).
    pub fn fire_times(
        &self,
        timezone: Tz,
        start: Timestamp,
        end: Timestamp,
        limit: u32,
    ) -> Result<Vec<Timestamp>, InvalidCall<FireTimesInvalid>> {
        let pattern = self
            .pattern
            .parse_core(CallName::Parse)
            .map_err(crate::link::refused_text::<FireTimesInvalid>)?;
        perennial_core::definitions::fire_times_between(
            &pattern,
            timezone.name(),
            start,
            end,
            limit as usize,
        )
        .map_err(fire_times_refusal)
    }
}

/// What a schedule fires: a task call, a durable-function call or a graph call, with its stored input. A `delay` on
/// the call is refused (`perennial::check`, or `InvalidCall`). A database step call is not a target.
pub trait ScheduleTarget: Sealed + crate::sealed::ScheduleTargetSource {}

impl<In, T, E> Sealed for TaskCall<In, T, E> {}
impl<In, T, E> ScheduleTarget for TaskCall<In, T, E> {}
impl<In, T, E> ScheduleTarget for DurableFunctionCall<In, T, E> {}
impl<In, T> ScheduleTarget for GraphCall<In, T> {}

/// A schedule: the same value for a code schedule (in a [`ScheduleSet`]) and a data schedule
/// (`app.schedules().create`). `catch_up`: after downtime, how many of the newest missed fire times fire (1 to
/// 2,147,483,647).
#[derive(Debug)]
pub struct Schedule {
    entry: CodeScheduleEntry,
}

impl Schedule {
    #[track_caller]
    pub fn new(
        name: impl Into<String>,
        target: impl ScheduleTarget,
        pattern: SchedulePattern,
        timezone: Tz,
        catch_up: u32,
    ) -> Schedule {
        let target = crate::sealed::ScheduleTargetSource::schedule_target(&target);
        let location = std::panic::Location::caller();
        Schedule {
            entry: CodeScheduleEntry {
                name: name.into(),
                target,
                pattern: pattern.pattern,
                timezone,
                catch_up,
                retention: None,
                start_within: None,
                priority: None,
                site: site_of(location.file(), location.line(), location.column()),
            },
        }
    }
    pub fn name(&self) -> &str {
        &self.entry.name
    }
    /// The retention of the fired runs (no call: the target's retention).
    pub fn retention(mut self, retention: Retention) -> Schedule {
        self.entry.retention = Some(retention);
        self
    }
    /// Task targets only: the length after each fire in which every attempt, retries too, must begin (above 0, no
    /// maximum).
    pub fn start_within(mut self, start_within: Duration) -> Schedule {
        self.entry.start_within = Some(start_within);
        self
    }
    /// Task targets only: priority 1 (highest) to 100.
    pub fn priority(mut self, priority: u8) -> Schedule {
        self.entry.priority = Some(priority);
        self
    }
}

/// The code schedules that one service owns, under a name of its own (`name`: 1 to 255 bytes; at most 10,000
/// schedules). A worker that starts writes the schedules of its set, and deletes the schedules of the same set that the
/// set lists no more. It never touches a schedule of another set. A set with no schedule removes every schedule of the
/// set. A schedule name belongs to one set: a worker whose set lists a name of another set does not start
/// (`ScheduleNameOwnedByOtherSet`).
#[derive(Debug)]
pub struct ScheduleSet {
    name: String,
    schedules: Vec<CodeScheduleEntry>,
    site: DefinitionSite,
}

impl ScheduleSet {
    /// The set `name` with no schedule.
    #[track_caller]
    pub fn new(name: impl Into<String>) -> ScheduleSet {
        let location = std::panic::Location::caller();
        ScheduleSet {
            name: name.into(),
            schedules: Vec::new(),
            site: site_of(location.file(), location.line(), location.column()),
        }
    }
    /// Adds a schedule to the set.
    pub fn schedule(mut self, schedule: Schedule) -> ScheduleSet {
        self.schedules.push(schedule.into_entry());
        self
    }
}

/// The registry of an app: every task, workflow and code schedule, the retention default of the app, and the settings
/// of the whole database (bounded list sizes: `DefinitionListAboveMaximum`).
///
/// The workers of one database share one registry in the database. Each worker writes its definitions there at its
/// start, and the newest registration wins: the queue, the options and the retention of a task, and the cluster
/// settings, are those of the newest worker.
pub struct Definitions {
    names: Vec<String>,
    registry: Registry,
    /// The entries that follow the default retention of the registry, so a later `default_retention` call reaches them.
    defaulted: Vec<DefaultedRetention>,
}

impl Definitions {
    pub fn new() -> Definitions {
        Definitions {
            names: Vec::new(),
            registry: Registry::new(),
            defaulted: Vec::new(),
        }
    }
    pub fn task<D: Task>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        let resolved =
            D::spec().into_resolved(BodyForm::Async, self.registry.default_retention.resolved());
        self.add_task_entry(
            TaskEntry {
                name: D::NAME,
                blocking: false,
                spec: resolved.data,
                error_codes: <D::Error as PerennialError>::CODES,
                site: site_of(D::SITE_FILE, D::SITE_LINE, D::SITE_COLUMN),
                body: std::sync::Arc::new(crate::bodies::async_task_body::<D>),
                stop_request: D::TASK_ATTRIBUTE.stop_request,
                input_shape: crate::input_shape::InputShape::of::<D::Input>(),
                input_member_kind: crate::input_shape::MemberKind::of::<D::Input>,
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
            },
            resolved.retention_is_default,
        );
        self
    }
    pub fn blocking_task<D: BlockingTask>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        let resolved = D::spec().into_resolved(
            BodyForm::Blocking,
            self.registry.default_retention.resolved(),
        );
        self.add_task_entry(
            TaskEntry {
                name: D::NAME,
                blocking: true,
                spec: resolved.data,
                error_codes: <D::Error as PerennialError>::CODES,
                site: site_of(D::SITE_FILE, D::SITE_LINE, D::SITE_COLUMN),
                body: std::sync::Arc::new(crate::bodies::blocking_task_body::<D>),
                stop_request: D::TASK_ATTRIBUTE.stop_request,
                input_shape: crate::input_shape::InputShape::of::<D::Input>(),
                input_member_kind: crate::input_shape::MemberKind::of::<D::Input>,
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
            },
            resolved.retention_is_default,
        );
        self
    }
    pub fn database_step_task<D: DatabaseStepTask>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME.to_owned());
        self.registry.database_steps.push(DatabaseStepEntry {
            name: D::NAME,
            blocking: false,
            spec: D::spec().into_data(),
            error_codes: <D::Error as PerennialError>::CODES,
            site: site_of(D::SITE_FILE, D::SITE_LINE, D::SITE_COLUMN),
            body: std::sync::Arc::new(crate::bodies::database_step_body::<D>),
            input_type_check: crate::bodies::json_type_check::<D::Input>(),
            outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
        });
        self
    }
    pub fn blocking_database_step_task<D: BlockingDatabaseStepTask>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME.to_owned());
        self.registry.database_steps.push(DatabaseStepEntry {
            name: D::NAME,
            blocking: true,
            spec: D::spec().into_data(),
            error_codes: <D::Error as PerennialError>::CODES,
            site: site_of(D::SITE_FILE, D::SITE_LINE, D::SITE_COLUMN),
            body: std::sync::Arc::new(crate::bodies::blocking_database_step_body::<D>),
            input_type_check: crate::bodies::json_type_check::<D::Input>(),
            outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
        });
        self
    }
    pub fn durable_function<D: DurableFunction>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        let mut resolved =
            D::spec().into_resolved(BodyForm::Async, self.registry.default_retention.resolved());
        resolved.data.take_body_facts(&D::BODY_FACTS);
        self.add_workflow_entry(
            WorkflowEntry {
                name: D::NAME,
                version: D::VERSION,
                kind: WorkflowKindEntry::Durable {
                    blocking: false,
                    spec: resolved.data,
                    error_codes: <D::Error as PerennialError>::CODES,
                    body: std::sync::Arc::new(crate::bodies::async_durable_body::<D>),
                },
                input_shape: crate::input_shape::InputShape::of::<D::Input>(),
                input_member_kind: crate::input_shape::MemberKind::of::<D::Input>,
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
                site: site_of(D::SITE_FILE, D::SITE_LINE, D::SITE_COLUMN),
            },
            resolved.retention_is_default,
        );
        self
    }
    pub fn blocking_durable_function<D: BlockingDurableFunction>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        let mut resolved = D::spec().into_resolved(
            BodyForm::Blocking,
            self.registry.default_retention.resolved(),
        );
        resolved.data.take_body_facts(&D::BODY_FACTS);
        self.add_workflow_entry(
            WorkflowEntry {
                name: D::NAME,
                version: D::VERSION,
                kind: WorkflowKindEntry::Durable {
                    blocking: true,
                    spec: resolved.data,
                    error_codes: <D::Error as PerennialError>::CODES,
                    body: std::sync::Arc::new(crate::bodies::blocking_durable_body::<D>),
                },
                input_shape: crate::input_shape::InputShape::of::<D::Input>(),
                input_member_kind: crate::input_shape::MemberKind::of::<D::Input>,
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
                site: site_of(D::SITE_FILE, D::SITE_LINE, D::SITE_COLUMN),
            },
            resolved.retention_is_default,
        );
        self
    }
    pub fn graph<D: Graph>(mut self) -> Definitions {
        crate::error_codec::register_error::<NoError>();
        let mut resolved = D::spec().into_resolved(self.registry.default_retention.resolved());
        resolved.data.body_read = D::BODY_FACTS.read();
        resolved.data.scanned_targets = D::BODY_FACTS.scanned_targets();
        self.add_workflow_entry(
            WorkflowEntry {
                name: D::NAME,
                version: D::VERSION,
                kind: WorkflowKindEntry::Graph {
                    spec: resolved.data,
                    builder: std::sync::Arc::new(crate::bodies::graph_builder::<D>),
                    build_check: std::sync::Arc::new(crate::graph_build::run_graph_build::<D>),
                },
                input_shape: crate::input_shape::InputShape::of::<D::Input>(),
                input_member_kind: crate::input_shape::MemberKind::of::<D::Input>,
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
                site: site_of(D::SITE_FILE, D::SITE_LINE, D::SITE_COLUMN),
            },
            resolved.retention_is_default,
        );
        self
    }
    /// The code schedules of this app. No call: it owns none, and a worker deletes none. A second call replaces the set.
    pub fn schedules(mut self, set: ScheduleSet) -> Definitions {
        self.registry.schedules = ScheduleSetEntry::Set {
            name: set.name,
            schedules: set.schedules,
            site: set.site,
        };
        self
    }
    /// The settings of the whole database. No call: `Cluster::new()`.
    pub fn cluster(mut self, cluster: Cluster) -> Definitions {
        self.registry.cluster = cluster;
        self
    }
    /// The retention of a definition that names none. No call: `Retention::days(7)`. `perennial::check` prints it.
    pub fn default_retention(mut self, retention: Retention) -> Definitions {
        self.registry.default_retention = DeclaredRetention::Set(retention);
        for defaulted in &self.defaulted {
            match *defaulted {
                DefaultedRetention::Task(index) => {
                    self.registry.tasks[index].spec.retention =
                        DeclaredRetention::Default(retention);
                }
                DefaultedRetention::Workflow(index) => {
                    self.registry.workflows[index]
                        .set_retention(DeclaredRetention::Default(retention));
                }
            }
        }
        self
    }
}

impl Definitions {
    /// The registry that these definitions hold.
    pub(crate) fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The registry, taken from these definitions.
    pub(crate) fn into_registry(self) -> Registry {
        self.registry
    }

    /// The names of every task and workflow, in the order they were listed.
    pub(crate) fn names(&self) -> &[String] {
        &self.names
    }

    fn add_task_entry(&mut self, entry: TaskEntry, retention_is_default: bool) {
        self.names.push(entry.name.to_owned());
        if retention_is_default {
            self.defaulted
                .push(DefaultedRetention::Task(self.registry.tasks.len()));
        }
        self.registry.tasks.push(entry);
    }

    fn add_workflow_entry(&mut self, entry: WorkflowEntry, retention_is_default: bool) {
        self.names.push(entry.name.to_owned());
        if retention_is_default {
            self.defaulted
                .push(DefaultedRetention::Workflow(self.registry.workflows.len()));
        }
        self.registry.workflows.push(entry);
    }
}

impl std::fmt::Debug for Definitions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Definitions")
            .field("names", &self.names)
            .field("schedules", &self.registry.schedules)
            .finish()
    }
}

/// An entry of the registry whose retention is the default of the app.
#[derive(Debug, Clone, Copy)]
enum DefaultedRetention {
    Task(usize),
    Workflow(usize),
}

// ---------------------------------------------------------------------------------------------------------------------
// The data that the specs, calls and refs hold, and how the registry reads it
// ---------------------------------------------------------------------------------------------------------------------

/// The cancel grace of a body that has a seat to cancel and chose none.
const DEFAULT_CANCEL_GRACE: Duration = Duration::from_secs(5);

/// Steps per segment of a durable function that chose none.
const DEFAULT_MAX_STEPS_PER_SEGMENT: u32 = 1_000;

/// Whether the body of a definition is an `async fn` or a blocking `fn`, as its trait says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BodyForm {
    Async,
    Blocking,
}

fn execution_kind_of(execution: Execution, form: BodyForm) -> ExecutionKind {
    match (execution, form) {
        (Execution::Shared, BodyForm::Async) => ExecutionKind::SharedAsync,
        (Execution::Shared, BodyForm::Blocking) => ExecutionKind::SharedThread,
        (Execution::Isolated, BodyForm::Async | BodyForm::Blocking) => ExecutionKind::Isolated,
    }
}

/// A spec as plain data, and whether its retention is the default of the app (so a later default reaches it).
#[derive(Debug)]
pub(crate) struct ResolvedSpec<S> {
    pub(crate) data: S,
    pub(crate) retention_is_default: bool,
}

/// What a task spec holds before the app's default retention is known.
#[derive(Debug, Clone)]
pub(crate) struct TaskDraft {
    execution: Execution,
    timeout: Duration,
    queue: Queue,
    queue_set: bool,
    retry: RetryData,
    retry_set: bool,
    retention: Option<Retention>,
    cancel_grace: Option<Duration>,
    on_stop_request: OnStopRequest,
    on_stop_request_set: bool,
    output_limit: Option<OutputLimit>,
    published: Vec<&'static str>,
    run_limit: Option<RunLimitData>,
}

impl TaskDraft {
    fn new(execution: Execution, timeout: Duration) -> TaskDraft {
        TaskDraft {
            execution,
            timeout,
            queue: Queue::DEFAULT,
            queue_set: false,
            retry: RetryData {
                policy: RetryPolicy::NoRetry,
                on_errors: Vec::new(),
                on_built_in: Vec::new(),
            },
            retry_set: false,
            retention: None,
            cancel_grace: None,
            on_stop_request: OnStopRequest::KillAfterGrace,
            on_stop_request_set: false,
            output_limit: None,
            published: Vec::new(),
            run_limit: None,
        }
    }

    fn send_facts(&self) -> TaskSendFacts {
        TaskSendFacts {
            queue_priority: self.queue.priority(),
            max_attempts: self.retry.max_attempts(),
        }
    }

    fn resolve(self, form: BodyForm, default_retention: Retention) -> ResolvedSpec<TaskSpecData> {
        let kind = execution_kind_of(self.execution, form);
        let cancel_grace_set = self.cancel_grace.is_some();
        let cancel_grace = match (self.cancel_grace, kind) {
            (Some(grace), _) => Some(grace),
            (None, ExecutionKind::SharedThread) => None,
            (None, ExecutionKind::SharedAsync | ExecutionKind::Isolated) => {
                Some(DEFAULT_CANCEL_GRACE)
            }
        };
        let retention = match self.retention {
            Some(retention) => DeclaredRetention::Set(retention),
            None => DeclaredRetention::Default(default_retention),
        };
        ResolvedSpec {
            retention_is_default: matches!(retention, DeclaredRetention::Default(_)),
            data: TaskSpecData {
                execution: ExecutionData {
                    queue: self.queue,
                    queue_set: self.queue_set,
                    kind,
                    cancel_grace,
                    cancel_grace_set,
                    on_stop_request: self.on_stop_request,
                    on_stop_request_set: self.on_stop_request_set,
                },
                timeout: self.timeout,
                retry: self.retry,
                retry_set: self.retry_set,
                retention,
                output_limit: self.output_limit,
                published: self.published,
                run_limit: self.run_limit,
            },
        }
    }
}

impl<D> TaskSpec<D> {
    /// The spec as plain data, with the app's default retention where the spec chose none.
    pub(crate) fn into_resolved(
        self,
        form: BodyForm,
        default_retention: Retention,
    ) -> ResolvedSpec<TaskSpecData> {
        self.draft.resolve(form, default_retention)
    }
}

impl<D> BlockingTaskSpec<D> {
    /// The spec as plain data, with the app's default retention where the spec chose none.
    pub(crate) fn into_resolved(
        self,
        form: BodyForm,
        default_retention: Retention,
    ) -> ResolvedSpec<TaskSpecData> {
        self.draft.resolve(form, default_retention)
    }
}

impl<D> DatabaseStepSpec<D> {
    pub(crate) fn into_data(self) -> DatabaseStepSpecData {
        self.data
    }
}

impl<D> BlockingDatabaseStepSpec<D> {
    pub(crate) fn into_data(self) -> DatabaseStepSpecData {
        self.data
    }
}

/// The parts that a durable function spec and a graph spec share.
#[derive(Debug, Clone)]
struct WorkflowShared {
    execution: Execution,
    deadline: RunDeadline,
    queue: Queue,
    queue_set: bool,
    retention: Option<Retention>,
    signals: Vec<SignalSpecData>,
    published: Vec<&'static str>,
    end_hooks: Vec<EndHookTargetData>,
    run_limit: Option<RunLimitData>,
    other_targets: Vec<WaitTargetData>,
}

impl WorkflowShared {
    fn new(execution: Execution, deadline: RunDeadline) -> WorkflowShared {
        WorkflowShared {
            execution,
            deadline,
            queue: Queue::DEFAULT,
            queue_set: false,
            retention: None,
            signals: Vec::new(),
            published: Vec::new(),
            end_hooks: Vec::new(),
            run_limit: None,
            other_targets: Vec::new(),
        }
    }

    fn add_signal(&mut self, signal: SignalSpecData) {
        self.signals.push(signal);
    }

    fn deadline_length(&self) -> Option<Duration> {
        match self.deadline {
            RunDeadline::After(length) => Some(length),
            RunDeadline::NoDeadline => None,
        }
    }
}

/// What a durable function spec holds before the app's default retention is known.
#[derive(Debug, Clone)]
pub(crate) struct DurableDraft {
    shared: WorkflowShared,
    patches: Vec<&'static str>,
    max_steps_per_segment: u32,
}

impl DurableDraft {
    fn new(execution: Execution, deadline: RunDeadline) -> DurableDraft {
        DurableDraft {
            shared: WorkflowShared::new(execution, deadline),
            patches: Vec::new(),
            max_steps_per_segment: DEFAULT_MAX_STEPS_PER_SEGMENT,
        }
    }

    fn resolve(
        self,
        form: BodyForm,
        default_retention: Retention,
    ) -> ResolvedSpec<DurableFunctionSpecData> {
        let shared = self.shared;
        let retention = match shared.retention {
            Some(retention) => DeclaredRetention::Set(retention),
            None => DeclaredRetention::Default(default_retention),
        };
        ResolvedSpec {
            retention_is_default: matches!(retention, DeclaredRetention::Default(_)),
            data: DurableFunctionSpecData {
                execution: WorkflowExecutionData {
                    queue: shared.queue,
                    queue_set: shared.queue_set,
                    kind: execution_kind_of(shared.execution, form),
                },
                deadline: shared.deadline_length(),
                retention,
                signals: shared.signals,
                published: shared.published,
                end_hooks: shared.end_hooks,
                run_limit: shared.run_limit,
                patches: self.patches,
                max_steps_per_segment: self.max_steps_per_segment,
                other_targets: shared.other_targets,
                body_patches: Vec::new(),
                scanned_targets: ScannedTargets::NONE,
                body_inline_tasks: Vec::new(),
                body_sent_targets: Vec::new(),
                body_observed_targets: Vec::new(),
                body_unnamed_observed: UnnamedTargets::None,
                body_read: BodyRead::Finished,
            },
        }
    }
}

/// What a graph spec holds before the app's default retention is known.
#[derive(Debug, Clone)]
pub(crate) struct GraphDraft {
    shared: WorkflowShared,
    check_inputs: Vec<EncodedInput>,
}

impl GraphDraft {
    fn new<In: Serialize>(
        execution: Execution,
        deadline: RunDeadline,
        check_input: In,
    ) -> GraphDraft {
        GraphDraft {
            shared: WorkflowShared::new(execution, deadline),
            check_inputs: vec![encode_input(&check_input)],
        }
    }

    /// A graph has no body form: its builder runs in the wake-up, so `Execution::Shared` is an async seat.
    fn resolve(self, default_retention: Retention) -> ResolvedSpec<GraphSpecData> {
        let shared = self.shared;
        let retention = match shared.retention {
            Some(retention) => DeclaredRetention::Set(retention),
            None => DeclaredRetention::Default(default_retention),
        };
        ResolvedSpec {
            retention_is_default: matches!(retention, DeclaredRetention::Default(_)),
            data: GraphSpecData {
                execution: WorkflowExecutionData {
                    queue: shared.queue,
                    queue_set: shared.queue_set,
                    kind: execution_kind_of(shared.execution, BodyForm::Async),
                },
                deadline: shared.deadline_length(),
                retention,
                signals: shared.signals,
                published: shared.published,
                end_hooks: shared.end_hooks,
                run_limit: shared.run_limit,
                other_targets: shared.other_targets,
                scanned_targets: ScannedTargets::NONE,
                body_read: BodyRead::Finished,
                check_inputs: self.check_inputs,
            },
        }
    }
}

/// The input as the JSON the core stores, or the reason it does not encode.
fn encode_input<In: Serialize>(input: &In) -> EncodedInput {
    input_text_of(input)
}

fn wait_target_of<R>(definition: &DefinitionRef<R>) -> WaitTargetData {
    match definition.version() {
        Some(_) => WaitTargetData::Workflow(definition.name()),
        None => WaitTargetData::Task(definition.name()),
    }
}

impl<In: Serialize, T, E> TaskCall<In, T, E> {
    /// The call of the task `task_name`, whose definition `send_facts` reads.
    fn of_definition(
        task_name: &'static str,
        input: In,
        send_facts: fn() -> TaskSendFacts,
    ) -> TaskCall<In, T, E> {
        let encoded_input = encode_input(&input);
        TaskCall {
            task_name,
            send_facts,
            input,
            encoded_input,
            options: TaskCallOptions::default(),
            types: PhantomData,
        }
    }

    /// A call by its name alone, for a test of a request that takes no fact of the definition.
    #[cfg(test)]
    pub(crate) fn new(task_name: &'static str, input: In) -> TaskCall<In, T, E> {
        TaskCall::of_definition(task_name, input, || {
            panic!("this call of a test has no definition")
        })
    }
}

impl<In, T, E> TaskCall<In, T, E> {
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn send_facts(&self) -> TaskSendFacts {
        (self.send_facts)()
    }
    pub(crate) fn encoded_input(&self) -> &EncodedInput {
        &self.encoded_input
    }
    pub(crate) fn options(&self) -> &TaskCallOptions {
        &self.options
    }
}

impl<In: Serialize, T, E> StepCall<In, T, E> {
    pub(crate) fn new(task_name: &'static str, input: In) -> StepCall<In, T, E> {
        let encoded_input = encode_input(&input);
        StepCall {
            task_name,
            input,
            encoded_input,
            options: StepCallOptions::default(),
            types: PhantomData,
        }
    }
}

impl<In, T, E> StepCall<In, T, E> {
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn input(&self) -> &In {
        &self.input
    }
    pub(crate) fn encoded_input(&self) -> &EncodedInput {
        &self.encoded_input
    }
    pub(crate) fn options(&self) -> &StepCallOptions {
        &self.options
    }
    pub(crate) fn into_parts(self) -> (&'static str, EncodedInput, StepCallOptions) {
        (self.task_name, self.encoded_input, self.options)
    }
}

impl<In: Serialize, T, E> InlineStepCall<In, T, E> {
    pub(crate) fn new(task_name: &'static str, input: In) -> InlineStepCall<In, T, E> {
        let encoded_input = encode_input(&input);
        InlineStepCall {
            task_name,
            input,
            encoded_input,
            candidates: None,
            types: PhantomData,
        }
    }
}

impl<In, T, E> InlineStepCall<In, T, E> {
    /// The definitions that this step call can run, for a call whose definition the code picks at run time. The check reads
    /// the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run with `STEP_NOT_IN_DEFINITIONS`.
    pub fn among(
        mut self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> InlineStepCall<In, T, E> {
        self.candidates = Some(
            definitions
                .into_iter()
                .map(|definition| definition.name())
                .collect(),
        );
        self
    }
    pub(crate) fn candidates(&self) -> Option<&[&'static str]> {
        self.candidates.as_deref()
    }
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn encoded_input(&self) -> &EncodedInput {
        &self.encoded_input
    }
    pub(crate) fn into_parts(self) -> (&'static str, EncodedInput, Option<Vec<&'static str>>) {
        (self.task_name, self.encoded_input, self.candidates)
    }
}

impl<In: Serialize, T, E> DatabaseStepCall<In, T, E> {
    pub(crate) fn new(task_name: &'static str, input: In) -> DatabaseStepCall<In, T, E> {
        let encoded_input = encode_input(&input);
        DatabaseStepCall {
            task_name,
            input,
            encoded_input,
            candidates: None,
            types: PhantomData,
        }
    }
}

impl<In, T, E> DatabaseStepCall<In, T, E> {
    /// The definitions that this step call can run, for a call whose definition the code picks at run time. The check reads
    /// the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run with `STEP_NOT_IN_DEFINITIONS`.
    pub fn among(
        mut self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> DatabaseStepCall<In, T, E> {
        self.candidates = Some(
            definitions
                .into_iter()
                .map(|definition| definition.name())
                .collect(),
        );
        self
    }
    pub(crate) fn candidates(&self) -> Option<&[&'static str]> {
        self.candidates.as_deref()
    }
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn encoded_input(&self) -> &EncodedInput {
        &self.encoded_input
    }
    pub(crate) fn into_parts(self) -> (&'static str, EncodedInput, Option<Vec<&'static str>>) {
        (self.task_name, self.encoded_input, self.candidates)
    }
}

impl<In: Serialize, T, E> DurableFunctionCall<In, T, E> {
    pub(crate) fn new(
        workflow_name: &'static str,
        workflow_version: u16,
        input: In,
    ) -> DurableFunctionCall<In, T, E> {
        let encoded_input = encode_input(&input);
        DurableFunctionCall {
            workflow_name,
            workflow_version,
            input,
            encoded_input,
            options: WorkflowCallOptions::default(),
            types: PhantomData,
        }
    }
}

impl<In: Serialize, T> GraphCall<In, T> {
    pub(crate) fn new(
        workflow_name: &'static str,
        workflow_version: u16,
        input: In,
    ) -> GraphCall<In, T> {
        let encoded_input = encode_input(&input);
        GraphCall {
            workflow_name,
            workflow_version,
            input,
            encoded_input,
            options: WorkflowCallOptions::default(),
            types: PhantomData,
        }
    }
}

macro_rules! workflow_call_data {
    ($name:ident < $($param:ident),* >) => {
        impl<$($param),*> $name<$($param),*> {
            pub(crate) fn workflow_name(&self) -> &'static str {
                self.workflow_name
            }
            pub(crate) fn workflow_version(&self) -> u16 {
                self.workflow_version
            }
            pub(crate) fn encoded_input(&self) -> &EncodedInput {
                &self.encoded_input
            }
            pub(crate) fn options(&self) -> &WorkflowCallOptions {
                &self.options
            }
        }
        impl<$($param),*> crate::sealed::ScheduleTargetSource for $name<$($param),*> {
            fn schedule_target(&self) -> ScheduleTargetData {
                workflow_schedule_target(self.workflow_name, self.workflow_version, &self.encoded_input, &self.options)
            }
        }
    };
}

workflow_call_data!(DurableFunctionCall<In, T, E>);
workflow_call_data!(GraphCall<In, T>);

fn workflow_schedule_target(
    name: &'static str,
    version: u16,
    encoded_input: &EncodedInput,
    options: &WorkflowCallOptions,
) -> ScheduleTargetData {
    let mut forbidden_options = Vec::new();
    if options.delay.is_some() {
        forbidden_options.push("delay");
    }
    if options.deadline.is_some() {
        forbidden_options.push("deadline");
    }
    if options.priority.is_some() {
        forbidden_options.push("priority");
    }
    if options.retention.is_some() {
        forbidden_options.push("retention");
    }
    ScheduleTargetData {
        kind: ScheduleTargetKind::Workflow,
        name,
        workflow_version: Some(version),
        input: encoded_input.clone(),
        forbidden_options,
    }
}

impl<In, T, E> crate::sealed::ScheduleTargetSource for TaskCall<In, T, E> {
    fn schedule_target(&self) -> ScheduleTargetData {
        let options = &self.options;
        let mut forbidden_options = Vec::new();
        if options.delay.is_some() {
            forbidden_options.push("delay");
        }
        if options.start_by.is_some() {
            forbidden_options.push("start_by");
        }
        if options.priority.is_some() {
            forbidden_options.push("priority");
        }
        if options.queue.is_some() {
            forbidden_options.push("queue");
        }
        if options.retention.is_some() {
            forbidden_options.push("retention");
        }
        ScheduleTargetData {
            kind: ScheduleTargetKind::Task,
            name: self.task_name,
            workflow_version: None,
            input: self.encoded_input.clone(),
            forbidden_options,
        }
    }
}

impl SchedulePattern {
    /// The pattern as the core reads it.
    pub(crate) fn data(&self) -> &PatternData {
        &self.pattern
    }
}

impl Schedule {
    /// The schedule as plain data, for the registry and for `schedules().create`.
    pub(crate) fn into_entry(self) -> CodeScheduleEntry {
        self.entry
    }
}

impl<I> EndHook<I> {
    pub(crate) fn into_data(self) -> EndHookTargetData {
        self.data
    }
}

impl<P, R, M> Signal<P, R, M> {
    /// How many signals of this name may wait in one run's buffer.
    pub(crate) fn buffer_limit(&self) -> u32 {
        self.buffer_limit
    }
}

impl<P, R, M: MatchKey> Signal<P, R, M> {
    /// The declaration of this signal in a workflow, as plain data.
    pub(crate) fn spec_data(&self) -> SignalSpecData {
        SignalSpecData {
            name: self.name,
            buffer_limit: self.buffer_limit,
            match_key_rule: M::RULE,
        }
    }
}

impl<P, R, K> SignalCall<P, R, K> {
    /// The signal's name, payload, match key and dedup key.
    pub(crate) fn parts(self) -> (&'static str, P, Option<String>, Option<String>) {
        (self.name, self.payload, self.match_key, self.dedup_key)
    }
}

impl<In: Value, T: Value, E: PerennialError> DefinitionRef<TaskRunRef<In, T, E>> {
    pub(crate) fn of_task(name: &'static str) -> DefinitionRef<TaskRunRef<In, T, E>> {
        fn make<In: Value, T: Value, E: PerennialError>(
            id: uuid::Uuid,
            name: &'static str,
            _version: Option<u16>,
        ) -> TaskRunRef<In, T, E> {
            TaskRunRef::of_parts(
                TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(id)),
                name.to_owned(),
            )
        }
        DefinitionRef {
            name,
            version: None,
            make_ref: make::<In, T, E>,
            runs: PhantomData,
        }
    }
}

impl<In: Value, T: Value, E: PerennialError> DefinitionRef<DurableRunRef<In, T, E>> {
    pub(crate) fn of_durable(
        name: &'static str,
        version: u16,
    ) -> DefinitionRef<DurableRunRef<In, T, E>> {
        fn make<In: Value, T: Value, E: PerennialError>(
            id: uuid::Uuid,
            name: &'static str,
            version: Option<u16>,
        ) -> DurableRunRef<In, T, E> {
            DurableRunRef::of_name(
                WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(id)),
                name.to_owned(),
                version,
            )
        }
        DefinitionRef {
            name,
            version: Some(version),
            make_ref: make::<In, T, E>,
            runs: PhantomData,
        }
    }
}

impl<In: Value, T: Value> DefinitionRef<GraphRunRef<In, T>> {
    pub(crate) fn of_graph(name: &'static str, version: u16) -> DefinitionRef<GraphRunRef<In, T>> {
        fn make<In: Value, T: Value>(
            id: uuid::Uuid,
            name: &'static str,
            version: Option<u16>,
        ) -> GraphRunRef<In, T> {
            GraphRunRef::of_name(
                WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(id)),
                name.to_owned(),
                version,
            )
        }
        DefinitionRef {
            name,
            version: Some(version),
            make_ref: make::<In, T>,
            runs: PhantomData,
        }
    }
}

impl<R> DefinitionRef<R> {
    /// The name of the definition.
    pub(crate) fn name(&self) -> &'static str {
        self.name
    }
    /// The version of a workflow definition; `None` for a task.
    pub(crate) fn version(&self) -> Option<u16> {
        self.version
    }
    /// A ref of this definition for the run `id`.
    pub(crate) fn make_ref(&self, id: uuid::Uuid) -> R {
        (self.make_ref)(id, self.name, self.version)
    }
    /// A ref of this workflow for the run `id`, which is on `version`; `None`: the version of the run is not known.
    pub(crate) fn make_ref_of_version(&self, id: uuid::Uuid, version: Option<u16>) -> R {
        (self.make_ref)(id, self.name, version)
    }
}

/// The `InvalidCall` of a schedule pattern call, in the exact set of `fire_times`. A code outside the set is a defect.
fn narrow_fire_times(refused: InvalidCall) -> InvalidCall<FireTimesInvalid> {
    match refused.narrow::<FireTimesInvalid>() {
        Ok(narrow) => narrow,
        Err(other) => crate::link::defect(
            "SchedulePattern::fire_times".to_owned(),
            format!("the code {} is not in the codes of fire_times", other.code),
        ),
    }
}

fn fire_times_refusal(
    error: perennial_core::definitions::FireTimesError,
) -> InvalidCall<FireTimesInvalid> {
    use perennial_core::definitions::FireTimesError;
    let field = match &error {
        FireTimesError::InvalidPattern { .. } => "pattern",
        FireTimesError::InvalidTimezone(_) => "timezone",
        FireTimesError::EndBeforeStart { .. } | FireTimesError::AnchorOutOfRange { .. } => "end",
        FireTimesError::LimitOutOfRange { .. } => "limit",
    };
    narrow_fire_times(crate::wire::invalid_call(
        CallName::Parse,
        crate::link::invalid_call_code_of_core(error.invalid_call_code()),
        field,
        error.to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::TimeZone;

    use super::*;
    use crate::registry::{Bound, ScopeData, WorkflowEntry};

    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Order {
        tenant: String,
        id: i64,
    }

    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    enum Declined {
        CardDeclined,
    }

    impl PerennialError for Declined {
        const CODES: &'static [&'static str] = &["CARD_DECLINED"];
        fn code(&self) -> &'static str {
            match self {
                Declined::CardDeclined => "CARD_DECLINED",
            }
        }
    }

    const CARD_DECLINED: ErrorCode<Declined> = ErrorCode::declared("CARD_DECLINED");

    fn order() -> Order {
        Order {
            tenant: "acme".to_owned(),
            id: 7,
        }
    }

    // ---- Retry

    #[test]
    fn retry_exponential_keeps_its_policy_jitter_and_codes() {
        let retry =
            Retry::<Declined>::exponential(4, Duration::from_secs(1), Duration::from_secs(30))
                .jitter_pct(20)
                .on(CARD_DECLINED)
                .on_built_in(&[BuiltInCode::TaskTimeout]);
        let data = retry.data();
        match data.policy {
            RetryPolicy::Exponential {
                max_attempts,
                base,
                max_delay,
                jitter_pct,
            } => {
                assert_eq!(
                    (max_attempts, base, max_delay, jitter_pct),
                    (4, Duration::from_secs(1), Duration::from_secs(30), 20)
                );
            }
            other => panic!("expected an exponential policy, got {other:?}"),
        }
        assert_eq!(data.on_errors, vec!["CARD_DECLINED"]);
        assert_eq!(data.on_built_in, vec![BuiltInCode::TaskTimeout]);
        assert_eq!(data.max_attempts(), 4);
    }

    #[test]
    fn retry_fixed_has_no_jitter_until_asked() {
        let data = Retry::<Declined>::fixed(3, Duration::from_secs(5)).data();
        match data.policy {
            RetryPolicy::Fixed {
                max_attempts,
                delay,
                jitter_pct,
            } => {
                assert_eq!(
                    (max_attempts, delay, jitter_pct),
                    (3, Duration::from_secs(5), 0)
                );
            }
            other => panic!("expected a fixed policy, got {other:?}"),
        }
    }

    #[test]
    fn retry_none_makes_one_attempt_and_ignores_jitter() {
        let data = Retry::<Declined>::none().jitter_pct(50).data();
        assert!(matches!(data.policy, RetryPolicy::NoRetry));
        assert_eq!(data.max_attempts(), 1);
        assert!(data.on_errors.is_empty() && data.on_built_in.is_empty());
    }

    #[test]
    fn retry_on_built_in_adds_to_the_list_each_call() {
        let data = Retry::<Declined>::fixed(2, Duration::from_secs(1))
            .on_built_in(PROCESS_LOSS_CODES)
            .on_built_in(&[BuiltInCode::FailedOutcomeReturned])
            .data();
        assert_eq!(data.on_built_in.len(), PROCESS_LOSS_CODES.len() + 1);
        assert_eq!(
            data.on_built_in.last(),
            Some(&BuiltInCode::FailedOutcomeReturned)
        );
    }

    // ---- Queue, retention, built-in codes

    #[test]
    fn queue_holds_its_priority_and_cap() {
        let queue = Queue::new("fast", 7).cap(Cap::AtMost(4));
        assert_eq!(
            (queue.name(), queue.priority(), queue.cap_limit()),
            ("fast", 7, Some(4))
        );
        let default = Queue::DEFAULT;
        assert_eq!(
            (default.name(), default.priority(), default.cap_limit()),
            ("default", 50, None)
        );
    }

    #[test]
    fn retention_gives_its_days_or_none_for_forever() {
        assert_eq!(Retention::days(30).period_days(), Some(30));
        assert_eq!(Retention::forever().period_days(), None);
    }

    /// Fails to compile when a member is added to `BuiltInCode` and not to the match: `ALL` must list every member.
    fn position_in_all(code: BuiltInCode) -> usize {
        match code {
            BuiltInCode::UnhandledException => 0,
            BuiltInCode::ReturnTypeMismatch => 1,
            BuiltInCode::ReturnNotATaskResult => 2,
            BuiltInCode::ResultDoesNotReadBack => 3,
            BuiltInCode::ReturnValueNotStorable => 4,
            BuiltInCode::ReturnTextNotJson => 5,
            BuiltInCode::StoredInputUnreadable => 6,
            BuiltInCode::TaskRunRecordUnreadable => 7,
            BuiltInCode::TaskRunBeginRefused => 8,
            BuiltInCode::ResultTooLarge => 9,
            BuiltInCode::TaskTimeout => 10,
            BuiltInCode::TaskStuck => 11,
            BuiltInCode::TaskStuckAfterReturn => 12,
            BuiltInCode::InlineStepStoppedByWakeUpTimeLimit => 13,
            BuiltInCode::InlineStepStoppedByDatabaseFailure => 14,
            BuiltInCode::StepTransactionAborted => 15,
            BuiltInCode::AttemptCrashedItsChildProcess => 16,
            BuiltInCode::AttemptPassedChildMemoryLimit => 17,
            BuiltInCode::AttemptLostWithSharedChildProcess => 18,
            BuiltInCode::AttemptLostWhenReusedChildProcessDied => 19,
            BuiltInCode::AttemptLostWithWorker => 20,
            BuiltInCode::AttemptLostNotHeldByWorker => 21,
            BuiltInCode::AttemptLostAtWorkerShutdown => 22,
            BuiltInCode::AttemptLostSeatLeaseExpired => 23,
            BuiltInCode::AttemptLostSeatDefect => 24,
            BuiltInCode::AttemptLostSeatStartTimedOut => 25,
            BuiltInCode::AttemptLostSeatStartFailed => 26,
            BuiltInCode::AttemptLostBeforeBodyStart => 27,
            BuiltInCode::AttemptLostAsChildProcessEnded => 28,
            BuiltInCode::AttemptLostAfterBodyReturned => 29,
            BuiltInCode::AttemptLostClientDefect => 30,
            BuiltInCode::NeighbourBlockedLoop => 31,
            BuiltInCode::NeighbourStuck => 32,
            BuiltInCode::TaskBlockedEventLoop => 33,
            BuiltInCode::StepInputRefused => 34,
            BuiltInCode::RunLimitFull => 35,
            BuiltInCode::ChildDepthLimitReached => 36,
            BuiltInCode::SignalWaitTimedOut => 37,
            BuiltInCode::UnhandledFailedOutcome => 38,
            BuiltInCode::FailedOutcomeReturned => 39,
            BuiltInCode::UnhandledMaybeOutcome => 40,
            BuiltInCode::WorkerResolutionError => 41,
            BuiltInCode::ResultRefusedByValueCodec => 42,
            BuiltInCode::ResultRefusedByDatabase => 43,
            BuiltInCode::ResultEncodeRaised => 44,
            BuiltInCode::TaskCancelled => 45,
            BuiltInCode::ValueTooLargeToRecord => 46,
            BuiltInCode::ValueTooLargeToPublish => 47,
        }
    }

    #[test]
    fn the_code_sets_match_the_core_lists() {
        let texts = |set: &[BuiltInCode]| -> Vec<&'static str> {
            set.iter().map(|code| code.text()).collect()
        };
        let core = perennial_core::catalog::PROCESS_LOSS_CODES.map(|code| code.as_str());
        assert_eq!(texts(PROCESS_LOSS_CODES), core);
        assert_eq!(texts(TIMEOUT_CODES), ["TASK_TIMEOUT", "TASK_STUCK"]);
    }

    #[test]
    fn built_in_code_all_lists_every_member_once_in_order() {
        for (index, code) in BuiltInCode::ALL.iter().enumerate() {
            assert_eq!(position_in_all(*code), index);
        }
        assert_eq!(
            BuiltInCode::ALL.len(),
            perennial_core::catalog::BuiltInCode::ALL.len()
        );
    }

    #[test]
    fn built_in_code_is_its_text_on_the_wire() {
        for code in BuiltInCode::ALL {
            let written = serde_json::to_string(code).expect("a code writes");
            assert_eq!(written, format!("\"{}\"", code.text()));
            let read: BuiltInCode = serde_json::from_str(&written).expect("a code reads");
            assert_eq!(read, *code);
        }
    }

    #[test]
    fn built_in_code_refuses_a_text_that_is_no_code() {
        let refused = serde_json::from_str::<BuiltInCode>("\"NOT_A_CODE\"");
        assert!(
            refused
                .expect_err("refused")
                .to_string()
                .contains("NOT_A_CODE")
        );
    }

    // ---- Run limits

    #[test]
    fn a_whole_run_limit_holds_its_settings() {
        let limit = RunLimit::new("gateway", 3, WhenFull::Refuse)
            .place_reuse_delay(PlaceReuseDelay::FromTake(Duration::from_secs(2)));
        let data = crate::sealed::LimitSource::to_data(&limit);
        assert_eq!(data.name, "gateway");
        assert_eq!(data.initial_max_open, 3);
        assert_eq!(data.when_full, WhenFull::Refuse);
        assert_eq!(
            data.place_reuse_delay,
            Some(PlaceReuseDelay::FromTake(Duration::from_secs(2)))
        );
        assert!(matches!(data.scope, ScopeData::WholeLimit));
    }

    #[test]
    fn a_limit_per_key_names_the_input_field() {
        let limit = RunLimit::new("per_tenant", 2, WhenFull::Wait).per_key("tenant");
        let data = crate::sealed::LimitSource::to_data(&limit);
        assert_eq!(data.name, "per_tenant");
        assert!(matches!(
            data.scope,
            ScopeData::InputField { field: "tenant" }
        ));
    }

    #[test]
    fn a_limit_per_creating_run_has_that_scope() {
        let limit = RunLimit::new("per_parent", 2, WhenFull::Wait).per_creating_run();
        let data = crate::sealed::LimitSource::to_data(&limit);
        assert!(matches!(data.scope, ScopeData::CreatingRun));
    }

    // ---- Specs

    #[test]
    fn a_shared_async_task_has_the_default_cancel_grace_and_the_app_retention() {
        let resolved = TaskDraft::new(Execution::Shared, Duration::from_secs(30))
            .resolve(BodyForm::Async, Retention::days(7));
        assert!(resolved.retention_is_default);
        let data = resolved.data;
        assert_eq!(data.execution.kind, ExecutionKind::SharedAsync);
        assert_eq!(data.execution.cancel_grace, Some(Duration::from_secs(5)));
        assert_eq!(data.execution.queue.name(), "default");
        assert_eq!(data.retention.resolved().period_days(), Some(7));
        assert_eq!(data.timeout, Duration::from_secs(30));
        assert!(matches!(data.retry.policy, RetryPolicy::NoRetry));
    }

    #[test]
    fn a_shared_blocking_task_runs_in_a_thread_seat_with_no_cancel_grace() {
        let data = TaskDraft::new(Execution::Shared, Duration::from_secs(30))
            .resolve(BodyForm::Blocking, Retention::days(7))
            .data;
        assert_eq!(data.execution.kind, ExecutionKind::SharedThread);
        assert_eq!(data.execution.cancel_grace, None);
    }

    #[test]
    fn a_cancel_grace_that_a_spec_chose_is_kept_for_the_check_to_read() {
        let mut draft = TaskDraft::new(Execution::Shared, Duration::from_secs(30));
        draft.cancel_grace = Some(Duration::from_secs(9));
        let data = draft.resolve(BodyForm::Blocking, Retention::days(7)).data;
        assert_eq!(data.execution.cancel_grace, Some(Duration::from_secs(9)));
    }

    #[test]
    fn an_isolated_task_keeps_its_stop_rule_and_a_chosen_retention_is_not_the_default() {
        let mut draft = TaskDraft::new(Execution::Isolated, Duration::from_secs(30));
        draft.on_stop_request = OnStopRequest::LeaveToBody;
        draft.retention = Some(Retention::forever());
        let resolved = draft.resolve(BodyForm::Async, Retention::days(7));
        assert!(!resolved.retention_is_default);
        assert_eq!(resolved.data.execution.kind, ExecutionKind::Isolated);
        assert_eq!(
            resolved.data.execution.on_stop_request,
            OnStopRequest::LeaveToBody
        );
        assert_eq!(resolved.data.retention.resolved().period_days(), None);
    }

    #[test]
    fn a_durable_function_deadline_is_its_length_or_none() {
        let with_length = DurableDraft::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(60)),
        )
        .resolve(BodyForm::Async, Retention::days(7))
        .data;
        assert_eq!(with_length.deadline, Some(Duration::from_secs(60)));
        assert_eq!(with_length.max_steps_per_segment, 1_000);
        assert_eq!(with_length.execution.kind, ExecutionKind::SharedAsync);
        let without = DurableDraft::new(Execution::Isolated, RunDeadline::NoDeadline)
            .resolve(BodyForm::Blocking, Retention::days(7))
            .data;
        assert_eq!(without.deadline, None);
        assert_eq!(without.execution.kind, ExecutionKind::Isolated);
    }

    #[test]
    fn a_graph_spec_holds_each_check_input_as_json() {
        let mut draft = GraphDraft::new(Execution::Shared, Duration::from_secs(60).into(), order());
        draft.check_inputs.push(encode_input(&Order {
            tenant: "b".to_owned(),
            id: 2,
        }));
        let data = draft.resolve(Retention::days(7)).data;
        assert_eq!(data.check_inputs.len(), 2);
        assert_eq!(data.execution.kind, ExecutionKind::SharedAsync);
        let first = data.check_inputs[0]
            .as_ref()
            .expect("the first input encodes");
        assert_eq!(
            serde_json::from_str::<Order>(first.get()).expect("reads"),
            order()
        );
    }

    #[test]
    fn an_input_that_does_not_encode_is_kept_as_its_reason() {
        let mut map = std::collections::BTreeMap::new();
        map.insert(vec![1_u8], 1_u8);
        assert!(
            encode_input(&map)
                .expect_err("a map with a non-text key does not encode")
                .contains("key")
        );
    }

    // ---- Definitions

    fn workflow_entry(retention_is_default: bool) -> (WorkflowEntry, bool) {
        let mut draft = DurableDraft::new(Execution::Shared, RunDeadline::NoDeadline);
        if !retention_is_default {
            draft.shared.retention = Some(Retention::days(90));
        }
        let resolved = draft.resolve(BodyForm::Async, Retention::days(7));
        let entry = WorkflowEntry {
            name: "order",
            version: 1,
            kind: WorkflowKindEntry::Durable {
                blocking: false,
                spec: resolved.data,
                error_codes: &[],
                body: std::sync::Arc::new(|_specs, _codec| {
                    unimplemented!("a body is not run in this test")
                }),
            },
            input_shape: crate::input_shape::InputShape::of::<Order>(),
            input_member_kind: crate::input_shape::MemberKind::of::<Order>,
            input_type_check: crate::bodies::json_type_check::<Order>(),
            outcome_type_check: crate::bodies::json_type_check::<Order>(),
            site: DefinitionSite::NotCaptured,
        };
        (entry, resolved.retention_is_default)
    }

    #[test]
    fn a_later_default_retention_reaches_the_entries_that_chose_none_and_no_other() {
        let mut definitions = Definitions::new();
        let (defaulted, is_default) = workflow_entry(true);
        definitions.add_workflow_entry(defaulted, is_default);
        let (chosen, is_default) = workflow_entry(false);
        definitions.add_workflow_entry(chosen, is_default);
        let definitions = definitions.default_retention(Retention::days(30));
        let registry = definitions.registry();
        assert_eq!(registry.workflows[0].retention().period_days(), Some(30));
        assert_eq!(registry.workflows[1].retention().period_days(), Some(90));
        assert_eq!(definitions.names(), ["order", "order"]);
    }

    // ---- Calls

    #[test]
    fn a_task_call_holds_its_input_and_options_and_a_clone_keeps_both() {
        let call = TaskCall::<Order, (), Declined>::new("charge", order())
            .priority(3)
            .queue(Queue::new("fast", 1))
            .retention(Retention::days(2))
            .delay(Duration::from_secs(10))
            .start_by(StartBy::FirstAttempt(Duration::from_secs(60)));
        let copy = call.clone();
        for call in [&call, &copy] {
            assert_eq!(call.task_name(), "charge");
            let options = call.options();
            assert_eq!(options.priority, Some(3));
            assert_eq!(options.queue.map(|queue| queue.name()), Some("fast"));
            assert_eq!(options.retention.and_then(|r| r.period_days()), Some(2));
            assert!(
                matches!(options.delay, Some(Bound::After(length)) if length == Duration::from_secs(10))
            );
            assert!(options.start_by.is_some());
            let text = call.encoded_input().as_ref().expect("encodes");
            assert_eq!(
                serde_json::from_str::<Order>(text.get()).expect("reads"),
                order()
            );
        }
    }

    #[test]
    fn a_delay_by_an_instant_is_kept_as_that_instant() {
        let at = chrono::Utc
            .timestamp_opt(1_900_000_000, 0)
            .single()
            .expect("an instant");
        let call = TaskCall::<Order, (), Declined>::new("charge", order()).delay(at);
        assert!(matches!(call.options().delay, Some(Bound::At(instant)) if instant == at));
    }

    #[test]
    fn a_workflow_call_holds_its_options() {
        let call = DurableFunctionCall::<Order, (), Declined>::new("order", 2, order())
            .deadline(Duration::from_secs(30))
            .priority(9)
            .retention(Retention::forever());
        assert_eq!(
            (call.workflow_name(), call.workflow_version()),
            ("order", 2)
        );
        assert!(
            matches!(call.options().deadline, Some(length) if length == Duration::from_secs(30))
        );
        assert_eq!(call.options().priority, Some(9));
        let parts = crate::sealed::StartCallData::start_parts(&call);
        assert_eq!((parts.name, parts.version), ("order", 2));
        assert_eq!(parts.options.priority, Some(9));
    }

    #[test]
    fn a_schedule_target_names_each_option_that_a_schedule_refuses() {
        let task = TaskCall::<Order, (), Declined>::new("charge", order())
            .priority(1)
            .delay(Duration::from_secs(1));
        let target = crate::sealed::ScheduleTargetSource::schedule_target(&task);
        assert_eq!(target.kind, ScheduleTargetKind::Task);
        assert_eq!(target.forbidden_options, vec!["delay", "priority"]);
        let workflow =
            GraphCall::<Order, ()>::new("nightly", 3, order()).deadline(Duration::from_secs(60));
        let target = crate::sealed::ScheduleTargetSource::schedule_target(&workflow);
        assert_eq!(
            (target.kind, target.workflow_version),
            (ScheduleTargetKind::Workflow, Some(3))
        );
        assert_eq!(target.forbidden_options, vec!["deadline"]);
        let plain =
            crate::sealed::ScheduleTargetSource::schedule_target(
                &TaskCall::<Order, (), Declined>::new("charge", order()),
            );
        assert!(plain.forbidden_options.is_empty());
    }

    #[test]
    fn a_signal_call_keeps_its_keys_and_a_dedup_key_changes_its_repair() {
        const PAID: Signal<Order, std::convert::Infallible, MatchKeyRequired> =
            Signal::new("paid", 8).match_key_required();
        let call = PAID.with_match_key(order(), "order-7").dedup_key("pay-1");
        let copy = call.clone();
        let (name, payload, match_key, dedup_key) = copy.parts();
        assert_eq!((name, payload), ("paid", order()));
        assert_eq!(
            (match_key.as_deref(), dedup_key.as_deref()),
            (Some("order-7"), Some("pay-1"))
        );
        assert_eq!(PAID.buffer_limit(), 8);
    }

    #[test]
    fn a_signal_arrival_waits_for_its_name_and_match_key() {
        const PAID: Signal<Order, std::convert::Infallible> = Signal::new("paid", 8);
        const PAID_OF_ORDER: Signal<Order, std::convert::Infallible, MatchKeyRequired> =
            Signal::new("paid", 8).match_key_required();
        let any = PAID.arrival();
        assert!(matches!(
            any.kind,
            crate::context::SignalKind::Signal {
                name: "paid",
                match_key: None
            }
        ));
        let keyed = PAID_OF_ORDER.arrival_matching("order-7");
        assert!(
            matches!(keyed.kind, crate::context::SignalKind::Signal { name: "paid", match_key: Some(ref key) } if key == "order-7")
        );
        assert!(matches!(
            EndRequest::arrival().kind,
            crate::context::SignalKind::EndRequest
        ));
    }

    // ---- Schedules and patterns

    #[test]
    fn a_schedule_holds_its_target_pattern_and_options() {
        let call = TaskCall::<Order, (), Declined>::new("charge", order());
        let schedule = Schedule::new(
            "nightly",
            call,
            SchedulePattern::daily(2, 30),
            chrono_tz::UTC,
            3,
        )
        .retention(Retention::days(3))
        .start_within(Duration::from_secs(600))
        .priority(5);
        assert_eq!(schedule.name(), "nightly");
        let entry = &schedule.entry;
        assert_eq!((entry.catch_up, entry.priority), (3, Some(5)));
        assert_eq!(entry.start_within, Some(Duration::from_secs(600)));
        assert_eq!(entry.retention.and_then(|r| r.period_days()), Some(3));
        assert_eq!(entry.target.name, "charge");
        assert!(matches!(entry.pattern, PatternData::Document(_)));
    }

    #[test]
    fn a_daily_pattern_fires_once_a_day_in_its_time_zone() {
        let start = chrono::Utc
            .with_ymd_and_hms(2030, 1, 1, 0, 0, 0)
            .single()
            .expect("start");
        let end = chrono::Utc
            .with_ymd_and_hms(2030, 1, 4, 0, 0, 0)
            .single()
            .expect("end");
        let fires = SchedulePattern::daily(9, 30)
            .fire_times(chrono_tz::UTC, start, end, 10)
            .expect("fire times");
        assert_eq!(fires.len(), 3);
        assert_eq!(
            fires[0],
            chrono::Utc
                .with_ymd_and_hms(2030, 1, 1, 9, 30, 0)
                .single()
                .expect("first")
        );
    }

    #[test]
    fn a_pattern_with_values_outside_its_range_is_refused_with_its_code() {
        let start = chrono::Utc
            .with_ymd_and_hms(2030, 1, 1, 0, 0, 0)
            .single()
            .expect("start");
        let end = chrono::Utc
            .with_ymd_and_hms(2030, 1, 4, 0, 0, 0)
            .single()
            .expect("end");
        let refused = SchedulePattern::daily(24, 0)
            .fire_times(chrono_tz::UTC, start, end, 10)
            .expect_err("hour 24");
        assert_eq!(refused.code, FireTimesInvalid::TextFormMalformed);
        assert_eq!(refused.field, "pattern");
        let refused = SchedulePattern::weekly(&[], 9, 0)
            .fire_times(chrono_tz::UTC, start, end, 10)
            .expect_err("no days");
        assert_eq!(refused.code, FireTimesInvalid::TextFormMalformed);
    }

    /// `fire_times` lists no code for the size of a text.
    #[test]
    fn a_cron_text_outside_its_bound_is_refused_as_malformed_with_its_size() {
        let on = |day| {
            chrono::Utc
                .with_ymd_and_hms(2030, 1, day, 0, 0, 0)
                .single()
                .expect("a time")
        };
        let fire_times_of =
            |text: &str| SchedulePattern::cron(text).fire_times(chrono_tz::UTC, on(1), on(4), 10);
        let of_the_bound = format!("{:<255}", "30 9 * * *");
        let fires = fire_times_of(&of_the_bound).expect("a text of 255 bytes");
        assert_eq!(fires.len(), 3);
        for size in [0, 256, 5_000] {
            let refused = fire_times_of(&"*".repeat(size)).expect_err("no pattern");
            assert_eq!(refused.code, FireTimesInvalid::TextFormMalformed, "{size}");
            assert_eq!(refused.field, "pattern");
            let detail = refused.detail;
            assert!(
                detail.contains("255") && detail.contains(&size.to_string()),
                "{detail}"
            );
        }
    }

    #[test]
    fn a_limit_outside_its_range_is_refused_as_a_count() {
        let start = chrono::Utc
            .with_ymd_and_hms(2030, 1, 1, 0, 0, 0)
            .single()
            .expect("start");
        let end = chrono::Utc
            .with_ymd_and_hms(2030, 1, 4, 0, 0, 0)
            .single()
            .expect("end");
        let refused = SchedulePattern::daily(9, 0)
            .fire_times(chrono_tz::UTC, start, end, 0)
            .expect_err("limit 0");
        assert_eq!(
            (refused.code, refused.field.as_str()),
            (FireTimesInvalid::CountOutOfRange, "limit")
        );
    }

    #[test]
    fn a_window_that_ends_before_it_starts_is_refused_with_its_own_code() {
        let start = chrono::Utc
            .with_ymd_and_hms(2030, 1, 4, 0, 0, 0)
            .single()
            .expect("start");
        let end = chrono::Utc
            .with_ymd_and_hms(2030, 1, 1, 0, 0, 0)
            .single()
            .expect("end");
        let refused = SchedulePattern::daily(9, 0)
            .fire_times(chrono_tz::UTC, start, end, 5)
            .expect_err("end before start");
        assert_eq!(
            (refused.code, refused.field.as_str()),
            (FireTimesInvalid::WindowEndsBeforeStart, "end")
        );
    }

    // ---- Definition refs

    #[test]
    fn a_definition_ref_makes_a_ref_of_its_kind_for_an_id() {
        let id = uuid::Uuid::from_u128(7);
        let task = DefinitionRef::<TaskRunRef<Order, (), Declined>>::of_task("charge");
        assert_eq!((task.name(), task.version()), ("charge", None));
        assert_eq!(
            task.make_ref(id).task_name(),
            crate::RefFact::Known("charge")
        );
        let durable = DefinitionRef::<DurableRunRef<Order, (), Declined>>::of_durable("order", 4);
        assert_eq!(durable.version(), Some(4));
        let run = durable.make_ref(id);
        assert_eq!(
            (run.workflow_name(), run.workflow_version()),
            (crate::RefFact::Known("order"), crate::RefFact::Known(4))
        );
        let graph = DefinitionRef::<GraphRunRef<Order, ()>>::of_graph("nightly", 2);
        assert_eq!(
            graph.make_ref(id).workflow_version(),
            crate::RefFact::Known(2)
        );
    }

    #[test]
    fn a_wait_target_is_a_task_or_a_workflow_by_its_version() {
        let task = DefinitionRef::<TaskRunRef<Order, (), Declined>>::of_task("charge");
        let graph = DefinitionRef::<GraphRunRef<Order, ()>>::of_graph("nightly", 2);
        assert!(matches!(
            wait_target_of(&task),
            WaitTargetData::Task("charge")
        ));
        assert!(matches!(
            wait_target_of(&graph),
            WaitTargetData::Workflow("nightly")
        ));
    }
}
