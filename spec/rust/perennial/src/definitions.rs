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
use crate::outcomes::{MaybeKeyedSent, MaybeKeyedStarted, MaybeSent, MaybeStarted};
use crate::reasons::*;
use crate::runs::{
    DurableRunRef, GraphRunRef, RunRef, TaskRunId, TaskRunRef, Timestamp, WorkflowRef,
    WorkflowRunId,
};
use crate::sealed::Sealed;

/// A value that crosses the wire: an input, an output, a payload, a reply, a published value.
pub trait Value: Serialize + DeserializeOwned + Send + Sync + 'static {}

impl<V: Serialize + DeserializeOwned + Send + Sync + 'static> Value for V {}

// ---------------------------------------------------------------------------------------------------------------------
// Values that definitions use
// ---------------------------------------------------------------------------------------------------------------------

/// A cap on claimed or running work: unlimited, or at most `n` (`n >= 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cap {
    Unlimited,
    AtMost(u32),
}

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
        priority: 50,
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

impl serde::Serialize for NoError {}
impl<'de> serde::Deserialize<'de> for NoError {}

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

impl serde::Serialize for BuiltInCode {}
impl<'de> serde::Deserialize<'de> for BuiltInCode {}

/// The codes of an attempt that a process loss ended and that the attempt did not cause.
pub const PROCESS_LOSS_CODES: &[BuiltInCode] = &[
    BuiltInCode::AttemptLostWithSharedChildProcess,
    BuiltInCode::AttemptLostWhenReusedChildProcessDied,
    BuiltInCode::AttemptLostWithWorker,
    BuiltInCode::AttemptLostAtWorkerShutdown,
    BuiltInCode::AttemptLostSeatLeaseExpired,
    BuiltInCode::AttemptLostSeatDefect,
    BuiltInCode::AttemptLostSeatStartTimedOut,
    BuiltInCode::AttemptLostSeatStartFailed,
    BuiltInCode::AttemptLostBeforeBodyStart,
    BuiltInCode::AttemptLostAsChildProcessEnded,
    BuiltInCode::NeighbourBlockedLoop,
    BuiltInCode::NeighbourStuck,
];

/// The codes of an attempt that ran longer than its timeout: `TASK_TIMEOUT`, or `TASK_STUCK` when its body did not stop.
/// A retry policy that names only `TASK_TIMEOUT` does not retry a stuck attempt.
pub const TIMEOUT_CODES: &[BuiltInCode] = &[BuiltInCode::TaskTimeout, BuiltInCode::TaskStuck];

/// A retry policy of a task whose error enum is `E`. A spec with no `retry(..)` runs at most one attempt
/// (`Retry::none()`). An exponential or fixed policy names at least one code with `on` or `on_built_in`
/// (`perennial::check`: `RetryPolicyHasNoCodes`).
#[derive(Debug, Clone)]
pub struct Retry<E> {
    on_errors: Vec<ErrorCode<E>>,
    on_built_in: Vec<BuiltInCode>,
}

impl<E: PerennialError> Retry<E> {
    /// `max_attempts` 2 to 32,767 counts every attempt; the delay before attempt n is `base` x 2^(n-2), capped at
    /// `max_delay` (at least 1 s).
    pub fn exponential(max_attempts: u32, base: Duration, max_delay: Duration) -> Retry<E> {
        unimplemented!("API design crate")
    }
    /// `max_attempts` 2 to 32,767; the same `delay` (at least 1 s) before every retry.
    pub fn fixed(max_attempts: u32, delay: Duration) -> Retry<E> {
        unimplemented!("API design crate")
    }
    /// No retry: the first failed attempt ends the task run. The default of a spec with no `retry(..)`.
    pub fn none() -> Retry<E> {
        unimplemented!("API design crate")
    }
    /// Symmetric jitter (`±pct%`, 0 to 100) on the delays. A delay of `exponential` is never above its `max_delay`,
    /// with its jitter too. No call: no jitter.
    pub fn jitter_pct(self, pct: u32) -> Retry<E> {
        unimplemented!("API design crate")
    }
    /// A declared code that retries. Each call adds one code to the list.
    pub fn on(self, code: ErrorCode<E>) -> Retry<E> {
        unimplemented!("API design crate")
    }
    /// Built-in codes that retry (`UnhandledFailedOutcome` and `FailedOutcomeReturned` only when listed here;
    /// `UnhandledMaybeOutcome` never: `create` refuses a policy that names it, `RetryOnUnhandledMaybeOutcome`). Each
    /// call adds its codes to the list (`.on_built_in(PROCESS_LOSS_CODES).on_built_in(&[BuiltInCode::FailedOutcomeReturned])`).
    pub fn on_built_in(self, codes: &[BuiltInCode]) -> Retry<E> {
        unimplemented!("API design crate")
    }
}

/// A duration or an instant. Each use states what a duration counts from.
pub trait TimeBound: Sealed {}

impl Sealed for Duration {}
impl TimeBound for Duration {}
impl Sealed for Timestamp {}
impl TimeBound for Timestamp {}

/// The latest time at which an attempt of a task run may begin: a `Duration` from the due time of the run, or a
/// `Timestamp`. A workflow run has a `deadline`: its latest end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartBy<B> {
    /// Only the first attempt must begin by then.
    FirstAttempt(B),
    /// Every attempt, retries too, must begin by then.
    EveryAttempt(B),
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
        unimplemented!("API design crate")
    }
    /// Keeps the key with no end after its run ends, also when the run failed: no later call with the key starts a run.
    pub fn forever(key: impl Into<String>) -> Once {
        unimplemented!("API design crate")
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
        panic!("API design crate")
    }
    /// The limit applies per creating run (top-level, scheduled and rerun runs share `LimitKey::CreatedByNoRun`).
    pub const fn per_creating_run(self) -> KeyedRunLimit {
        panic!("API design crate")
    }
}

/// A run limit applied per key.
#[derive(Debug, Clone, Copy)]
pub struct KeyedRunLimit {
    limit: RunLimit,
}

/// A run limit as a spec takes it: the whole limit, or one key per run.
pub trait RunLimitScope: Sealed {}

impl Sealed for RunLimit {}
impl RunLimitScope for RunLimit {}
impl Sealed for KeyedRunLimit {}
impl RunLimitScope for KeyedRunLimit {}

// ---------------------------------------------------------------------------------------------------------------------
// Signals, the end request, patches, definition values
// ---------------------------------------------------------------------------------------------------------------------

/// Whether the sends and the waits of a signal give a match key: [`MatchKeyNotTaken`] or [`MatchKeyRequired`]. A send
/// or a wait of the other form does not compile, so a forgotten key does not leave the signal in the buffer for a wait
/// that has another key. Sealed.
pub trait MatchKey: Sealed {}

/// No send and no wait of the signal gives a match key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchKeyNotTaken {}

/// Each send and each wait of the signal gives a match key; a wait takes only the signals of its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchKeyRequired {}

impl Sealed for MatchKeyNotTaken {}
impl MatchKey for MatchKeyNotTaken {}
impl Sealed for MatchKeyRequired {}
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
        unimplemented!("API design crate")
    }
    /// A wait member: the next signal of this name.
    pub fn arrival(&self) -> SignalArrival<SignalReceived<P, R>> {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
    /// A wait member: the next signal of this name with this match key.
    pub fn arrival_matching(&self, match_key: &str) -> SignalArrival<SignalReceived<P, R>> {
        unimplemented!("API design crate")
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
        unimplemented!("API design crate")
    }
}

impl<P, R> SignalCall<P, R, RepairByRepeat> {
    /// The same signal with a dedup key: a lost reply is repaired by the same call again.
    pub fn dedup_key(self, key: impl Into<String>) -> SignalCall<P, R, RepairBySameCall> {
        unimplemented!("API design crate")
    }
}

/// The built-in end request of a durable-function run. It is not a [`Signal`], so a graph cannot declare or wait for
/// it.
#[derive(Debug, Clone, Copy)]
pub struct EndRequest;

impl EndRequest {
    pub fn arrival() -> SignalArrival<EndRequested> {
        unimplemented!("API design crate")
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
    runs: PhantomData<fn() -> R>,
}

impl<R> Clone for DefinitionRef<R> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R> Copy for DefinitionRef<R> {}

/// What `#[perennial::workflow]` records about a durable body or a graph builder: the patches it reads and the step
/// targets it names. Only the attribute writes it.
#[derive(Debug, Clone, Copy)]
pub struct BodyFacts {
    _written_by_the_attribute: (),
}

impl BodyFacts {
    /// The facts of a body that names no patch and no step target.
    #[doc(hidden)]
    pub const fn written_by_workflow_attribute() -> BodyFacts {
        BodyFacts {
            _written_by_the_attribute: (),
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------------------------------------------------

/// A task with an `async fn` body (a shared async seat or an isolated child process). The impl takes
/// `#[perennial::task]`, which writes `TASK_ATTRIBUTE` and denies `unused_must_use` on `run`. Its timeout is 1 s to 49.7
/// days. A length in a definition is whole microseconds in a signed 64-bit number (at most 9,223,372,036,854,775,807
/// microseconds, about 292,000 years); a deadline is at most 100,000 years, and a cancel grace is at most the 64-bit
/// maximum. `perennial::check` and `Client::create` refuse a length outside its bound with `VALUE_OUT_OF_BOUND`.
pub trait Task: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    /// The closed error enum (`#[derive(PerennialError)]`), or [`NoError`].
    type Error: PerennialError;
    /// Written by `#[perennial::task]`.
    #[doc(hidden)]
    const TASK_ATTRIBUTE: ();
    fn spec() -> TaskSpec<Self>;
    fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, AttemptStop<Self::Error>>> + Send;
    /// A call of this task with `input`, for a send or a schedule.
    fn call(input: Self::Input) -> TaskCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    /// A call of this task for a graph node (`g.task`). It has no `delay` and no `retention`.
    fn node_call(input: Self::Input) -> NodeCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    /// A call of this task for `run_step` and `start_step`. It has no `delay`, no `queue` and no `retention`.
    fn step_call(input: Self::Input) -> StepCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    /// A call of this task for `run_inline_step`. It has no `deadline` and no `priority`.
    fn inline_call(input: Self::Input) -> InlineStepCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        unimplemented!("API design crate")
    }
    /// Reads a stored `MaybeSent` of a send of this task with no key (`maybe.to_text()`), typed for `repeat`. Refuses the
    /// text of a keyed send with `TextOfAnotherKind`.
    fn parse_lost_send(
        text: &str,
    ) -> Result<
        MaybeSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
    }
    /// Reads a stored `MaybeKeyedSent` of a keyed send of this task (`maybe.to_text()`), typed for `repeat`.
    fn parse_lost_keyed_send(
        text: &str,
    ) -> Result<
        MaybeKeyedSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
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
    const TASK_ATTRIBUTE: ();
    fn spec() -> BlockingTaskSpec<Self>;
    fn run(
        attempt: blocking_forms::Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>>;
    fn call(input: Self::Input) -> TaskCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn node_call(input: Self::Input) -> NodeCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn step_call(input: Self::Input) -> StepCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn inline_call(input: Self::Input) -> InlineStepCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        unimplemented!("API design crate")
    }
    fn parse_lost_send(
        text: &str,
    ) -> Result<
        MaybeSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
    }
    fn parse_lost_keyed_send(
        text: &str,
    ) -> Result<
        MaybeKeyedSent<TaskRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
    }
}

/// A call of one task with its input and its run options. Only a task's `call` makes it.
#[derive(Debug)]
pub struct TaskCall<In, T, E> {
    task_name: &'static str,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

/// A copy of the call, so a lost keyed write can be repaired by the same call again.
impl<In, T, E> Clone for TaskCall<In, T, E>
where
    In: Clone,
{
    fn clone(&self) -> TaskCall<In, T, E> {
        unimplemented!("API design crate")
    }
}

impl<In, T, E> TaskCall<In, T, E> {
    /// The latest start of an attempt of the task run (no call: no bound). Refused on schedules (use
    /// `Schedule::start_within`).
    pub fn start_by<B: TimeBound>(self, start_by: StartBy<B>) -> TaskCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The run is due after this delay or at this time (no call: due now). Standalone sends only.
    pub fn delay(self, until: impl TimeBound) -> TaskCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The priority of the run, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(self, priority: u8) -> TaskCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The queue of this send (no call: the task's queue). Standalone sends only; a queue that no registered task
    /// declares gives `DeployError` `QueueNotRegistered`.
    pub fn queue(self, queue: Queue) -> TaskCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The retention of the run (no call: the task's retention). Standalone sends only; a class that no registered
    /// task declares gives `DeployError` `RetentionClassNotRegistered`.
    pub fn retention(self, retention: Retention) -> TaskCall<In, T, E> {
        unimplemented!("API design crate")
    }
}

/// A call of one task as a queued step of a durable function: `ctx.run_step(Charge::step_call(input))`. It has no `delay`,
/// no `queue` and no `retention` method, so a call that sets one does not compile: a step runs in the queue of its task,
/// keeps the retention of its run, and waits with `ctx.sleep` before it starts. Only a task's `step_call` makes it.
#[derive(Debug)]
pub struct StepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> StepCall<In, T, E> {
    /// The time that bounds the start of the step (no call: no bound).
    pub fn start_by<B: TimeBound>(self, start_by: StartBy<B>) -> StepCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The priority of the step, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(self, priority: u8) -> StepCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The definitions that this step call can start, for a call whose definition the code picks at run time:
    /// `ctx.run_step(picked.among([ByRoad::definition(), BySea::definition()]))`. The check reads the list at the call and
    /// adds each definition to those that the version waits for. A pick outside the list quarantines the run with
    /// `STEP_NOT_IN_DEFINITIONS`.
    pub fn among(
        self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> StepCall<In, T, E> {
        unimplemented!("API design crate")
    }
}

/// A call of one task as an inline step. It has no `deadline` and no `priority` method: an inline step runs in the
/// wake-up's seat, with no queue and no claim wait, so a call that sets either does not compile.
#[derive(Debug)]
pub struct InlineStepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> InlineStepCall<In, T, E> {
    /// The definitions that this step call can run, for a call whose definition the code picks at run time. The check reads
    /// the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run with `STEP_NOT_IN_DEFINITIONS`.
    pub fn among(
        self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> InlineStepCall<In, T, E> {
        unimplemented!("API design crate")
    }
}

/// The spec of a task with an `async fn` body. Required: the execution word and the timeout.
#[derive(Debug)]
pub struct TaskSpec<D> {
    definition: PhantomData<fn() -> D>,
}

impl<D: Task> TaskSpec<D> {
    /// `timeout`: 1 s to 49.7 days, the longest one attempt may run.
    pub fn new(execution: Execution, timeout: Duration) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// No call: the default queue.
    pub fn queue(self, queue: Queue) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// No call: no retry, at most one attempt.
    pub fn retry(self, retry: Retry<D::Error>) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// No call: the default retention of the app (`Definitions::default_retention`).
    pub fn retention(self, retention: Retention) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// After a stop request, how long the body has to reach a cancel point before its child process drains (above
    /// 0, no maximum). No call: 5 seconds.
    pub fn cancel_grace(self, grace: Duration) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// How much live output one attempt stores. No call: 1 GiB. The chunk that would pass the limit is not stored, the
    /// output is cut there, and the body goes on.
    pub fn output_limit(self, limit: OutputLimit) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// What an isolated body does at a stop request. No call: `OnStopRequest::KillAfterGrace`. Isolated execution only:
    /// `check` refuses it on a shared task (`OnStopRequestOnSharedTask`).
    pub fn on_stop_request(self, on_stop_request: OnStopRequest) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn run_limit(self, limit: impl RunLimitScope) -> TaskSpec<D> {
        unimplemented!("API design crate")
    }
}

/// The spec of a task with a blocking `fn` body. The same parts as [`TaskSpec`]. A thread seat cannot be
/// cancelled: a cancel grace on a shared blocking task is a check problem (`CancelGraceOnBlockingSharedTask`).
// A blocking definition has its own spec type, so `new` is one name for both forms (not
// `TaskDefinitionSpec::new_blocking`).
#[derive(Debug)]
pub struct BlockingTaskSpec<D> {
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingTask> BlockingTaskSpec<D> {
    pub fn new(execution: Execution, timeout: Duration) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn queue(self, queue: Queue) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn retry(self, retry: Retry<D::Error>) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn retention(self, retention: Retention) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// Isolated execution only (a thread seat cannot be cancelled). No call: 5 seconds.
    pub fn cancel_grace(self, grace: Duration) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// How much live output one attempt stores. No call: 1 GiB. The chunk that would pass the limit is not stored, the
    /// output is cut there, and the body goes on.
    pub fn output_limit(self, limit: OutputLimit) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    /// Isolated execution only: `check` refuses it on a shared task (`OnStopRequestOnSharedTask`).
    pub fn on_stop_request(self, on_stop_request: OnStopRequest) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn run_limit(self, limit: impl RunLimitScope) -> BlockingTaskSpec<D> {
        unimplemented!("API design crate")
    }
}

/// A task whose body reads and writes application tables in the step transaction of the Perennial database, exactly
/// once (`run_database_step`). Its body gets the step's [`CallerTransaction`] on a [`StepConnection`](crate::StepConnection).
pub trait DatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: PerennialError;
    fn spec() -> DatabaseStepSpec<Self>;
    fn run(
        tx: &mut CallerTransaction<'_>,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, DatabaseStepStop<Self::Error>>> + Send;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        unimplemented!("API design crate")
    }
}

/// A database step task with a blocking `fn` body.
pub trait BlockingDatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: PerennialError;
    fn spec() -> BlockingDatabaseStepSpec<Self>;
    fn run(
        tx: &mut blocking_forms::CallerTransaction<'_>,
        input: Self::Input,
    ) -> Result<Self::Output, DatabaseStepStop<Self::Error>>;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        unimplemented!("API design crate")
    }
}

/// A call of a database step task. Only `DatabaseStepTask::call` and `BlockingDatabaseStepTask::call` make it.
#[derive(Debug)]
pub struct DatabaseStepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> DatabaseStepCall<In, T, E> {
    /// The definitions that this step call can run, for a call whose definition the code picks at run time. The check reads
    /// the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run with `STEP_NOT_IN_DEFINITIONS`.
    pub fn among(
        self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> DatabaseStepCall<In, T, E> {
        unimplemented!("API design crate")
    }
}

/// The spec of a database step task. Required: `timeout`, below the wake-up time limit. Its retention follows the
/// workflow run.
#[derive(Debug)]
pub struct DatabaseStepSpec<D> {
    definition: PhantomData<fn() -> D>,
}

impl<D: DatabaseStepTask> DatabaseStepSpec<D> {
    pub fn new(timeout: Duration) -> DatabaseStepSpec<D> {
        unimplemented!("API design crate")
    }
    /// A retry rolls back to a savepoint on a declared error or a timeout. No call: no retry.
    pub fn retry(self, retry: Retry<D::Error>) -> DatabaseStepSpec<D> {
        unimplemented!("API design crate")
    }
}

/// The spec of a blocking database step task.
#[derive(Debug)]
pub struct BlockingDatabaseStepSpec<D> {
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingDatabaseStepTask> BlockingDatabaseStepSpec<D> {
    pub fn new(timeout: Duration) -> BlockingDatabaseStepSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn retry(self, retry: Retry<D::Error>) -> BlockingDatabaseStepSpec<D> {
        unimplemented!("API design crate")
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
    fn spec() -> DurableFunctionSpec<Self>;
    fn run(
        ctx: WorkflowContext,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, RunStop<Self::Error>>> + Send;
    fn call(input: Self::Input) -> DurableFunctionCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    /// A call of this workflow for a child (`run_child`, `start_child`, `g.child`). It has no `delay` and no `retention`.
    fn child_call(input: Self::Input) -> DurableChildCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn ref_of(id: WorkflowRunId) -> DurableRunRef<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn definition() -> DefinitionRef<DurableRunRef<Self::Input, Self::Output, Self::Error>> {
        unimplemented!("API design crate")
    }
    /// Reads a stored `MaybeStarted` of a start of this function with no key, typed for `repeat`. Refuses the text of a
    /// keyed start with `TextOfAnotherKind`.
    fn parse_lost_start(
        text: &str,
    ) -> Result<
        MaybeStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
    }
    /// Reads a stored `MaybeKeyedStarted` of a keyed start of this function, typed for `repeat`.
    fn parse_lost_keyed_start(
        text: &str,
    ) -> Result<
        MaybeKeyedStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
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
    fn spec() -> BlockingDurableFunctionSpec<Self>;
    fn run(
        ctx: blocking_forms::WorkflowContext,
        input: Self::Input,
    ) -> Result<Self::Output, RunStop<Self::Error>>;
    fn call(input: Self::Input) -> DurableFunctionCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn child_call(input: Self::Input) -> DurableChildCall<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn ref_of(id: WorkflowRunId) -> DurableRunRef<Self::Input, Self::Output, Self::Error> {
        unimplemented!("API design crate")
    }
    fn definition() -> DefinitionRef<DurableRunRef<Self::Input, Self::Output, Self::Error>> {
        unimplemented!("API design crate")
    }
    fn parse_lost_start(
        text: &str,
    ) -> Result<
        MaybeStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
    }
    fn parse_lost_keyed_start(
        text: &str,
    ) -> Result<
        MaybeKeyedStarted<DurableRunRef<Self::Input, Self::Output, Self::Error>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
    }
}

/// A call of one durable function with its input and its run options. Only `call` makes it.
#[derive(Debug)]
pub struct DurableFunctionCall<In, T, E> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

/// A copy of the call, so a lost keyed write can be repaired by the same call again.
impl<In, T, E> Clone for DurableFunctionCall<In, T, E>
where
    In: Clone,
{
    fn clone(&self) -> DurableFunctionCall<In, T, E> {
        unimplemented!("API design crate")
    }
}

/// A call of one graph with its input and its run options. Only `Graph::call` makes it.
#[derive(Debug)]
pub struct GraphCall<In, T> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    types: PhantomData<fn() -> T>,
}

/// A copy of the call, so a lost keyed write can be repaired by the same call again.
impl<In, T> Clone for GraphCall<In, T>
where
    In: Clone,
{
    fn clone(&self) -> GraphCall<In, T> {
        unimplemented!("API design crate")
    }
}

macro_rules! workflow_call_options {
    ($name:ident < $($param:ident),* >) => {
        impl<$($param),*> $name<$($param),*> {
            /// This run ends `DeadlinePassed` at this length after its due time (no call: the version's deadline). It takes
            /// no `RunDeadline::NoDeadline`: only a definition can say that its runs have no deadline. Refused on
            /// schedules.
            pub fn deadline(self, deadline: Duration) -> $name<$($param),*> {
                unimplemented!("API design crate")
            }
            /// The run begins after this delay or at this time (no call: now). Standalone starts only.
            pub fn delay(self, until: impl TimeBound) -> $name<$($param),*> {
                unimplemented!("API design crate")
            }
            /// The priority of the run's wake-ups (no call: the queue's priority). Refused on schedules.
            pub fn priority(self, priority: u8) -> $name<$($param),*> {
                unimplemented!("API design crate")
            }
            /// The retention of the run (no call: the version's retention). Standalone starts only; a class that no
            /// registered definition declares gives `DeployError` `RetentionClassNotRegistered`.
            pub fn retention(self, retention: Retention) -> $name<$($param),*> {
                unimplemented!("API design crate")
            }
        }
    };
}

workflow_call_options!(DurableFunctionCall<In, T, E>);
workflow_call_options!(GraphCall<In, T>);

/// A call that starts a workflow run: a durable-function call or a graph call. `Run` is the ref type of its run.
pub trait StartCall: Sealed {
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

/// A call of one task as a node of a graph: `g.task("charge", Charge::node_call(input))`. It has no `delay`
/// and no `retention` method, so a call that sets one does not compile: a node waits with `g.sleep`, and it keeps the
/// retention of its run. Only a task's `node_call` makes it.
#[derive(Debug)]
pub struct NodeCall<In, T, E> {
    task_name: &'static str,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> NodeCall<In, T, E> {
    /// The time that bounds the start of the node (no call: no bound).
    pub fn start_by<B: TimeBound>(self, start_by: StartBy<B>) -> NodeCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The priority of the node, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(self, priority: u8) -> NodeCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The queue of the node (no call: the task's queue).
    pub fn queue(self, queue: Queue) -> NodeCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The definitions that this node call can start, for a graph node whose definition the builder picks at run time:
    /// `g.task("ship", picked.among([ByRoad::definition(), BySea::definition()]))`. The check reads the list at the call and
    /// adds each definition to those that the version waits for. A pick outside the list refuses the build of the graph
    /// with `NODE_DEFINITION_NOT_IN_CANDIDATES`.
    pub fn among(
        self,
        definitions: impl IntoIterator<Item = DefinitionRef<TaskRunRef<In, T, E>>>,
    ) -> NodeCall<In, T, E> {
        unimplemented!("API design crate")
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
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> DurableChildCall<In, T, E> {
    /// The child ends `DeadlinePassed` at this length after its due time (no call: the version's deadline). Only a
    /// definition can say that its runs have no deadline.
    pub fn deadline(self, deadline: Duration) -> DurableChildCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The priority of the child's wake-ups, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(self, priority: u8) -> DurableChildCall<In, T, E> {
        unimplemented!("API design crate")
    }
    /// The definitions that this child call can start, for a call whose definition the code picks at run time. The check
    /// reads the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run of a durable function with `STEP_NOT_IN_DEFINITIONS`, and refuses the build of a graph with
    /// `NODE_DEFINITION_NOT_IN_CANDIDATES`.
    pub fn among(
        self,
        definitions: impl IntoIterator<Item = DefinitionRef<DurableRunRef<In, T, E>>>,
    ) -> DurableChildCall<In, T, E> {
        unimplemented!("API design crate")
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
    types: PhantomData<fn() -> T>,
}

impl<In, T> GraphChildCall<In, T> {
    /// The child ends `DeadlinePassed` at this length after its due time (no call: the version's deadline). Only a
    /// definition can say that its runs have no deadline.
    pub fn deadline(self, deadline: Duration) -> GraphChildCall<In, T> {
        unimplemented!("API design crate")
    }
    /// The priority of the child's wake-ups, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(self, priority: u8) -> GraphChildCall<In, T> {
        unimplemented!("API design crate")
    }
    /// The definitions that this child call can start, for a call whose definition the code picks at run time. The check
    /// reads the list at the call and adds each definition to those that the version waits for. A pick outside the list
    /// quarantines the run of a durable function with `STEP_NOT_IN_DEFINITIONS`, and refuses the build of a graph with
    /// `NODE_DEFINITION_NOT_IN_CANDIDATES`.
    pub fn among(
        self,
        definitions: impl IntoIterator<Item = DefinitionRef<GraphRunRef<In, T>>>,
    ) -> GraphChildCall<In, T> {
        unimplemented!("API design crate")
    }
}

/// A call that makes a child run: a durable-function child call or a graph child call. `Run` is the ref type of its run.
pub trait ChildCall: Sealed {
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

/// A task or a workflow that starts when a workflow run or a step ends, with the end as its input (checked by the
/// compiler). It runs for every end. A hook that cannot start records `WorkflowRunEvent::EndHookNotStarted`; the end
/// of the subject goes on.
#[derive(Debug)]
pub struct EndHook<I> {
    target: &'static str,
    input: PhantomData<fn(I)>,
}

impl<I> EndHook<I> {
    /// A task end hook. `start_within`: `Some(d)`, a length above 0 (no maximum) from the end of the run or the
    /// step in which every attempt, retries too, must begin, or `None` (no bound).
    pub fn task<T, E>(
        target: DefinitionRef<TaskRunRef<I, T, E>>,
        start_within: Option<Duration>,
    ) -> EndHook<I> {
        unimplemented!("API design crate")
    }
    /// A workflow end hook: a durable function or a graph (bounded by its own run deadline; no hook deadline).
    pub fn workflow<R: WorkflowRef<Input = I>>(target: DefinitionRef<R>) -> EndHook<I> {
        unimplemented!("API design crate")
    }
}

/// The spec of a durable function. Required: the execution word and the deadline. Default:
/// `max_steps_per_segment` 1,000.
#[derive(Debug)]
pub struct DurableFunctionSpec<D> {
    definition: PhantomData<fn() -> D>,
}

/// The spec of a blocking durable function. The same parts as [`DurableFunctionSpec`].
#[derive(Debug)]
pub struct BlockingDurableFunctionSpec<D> {
    definition: PhantomData<fn() -> D>,
}

macro_rules! durable_function_spec {
    ($spec:ident, $definition:ident) => {
        impl<D: $definition> $spec<D> {
            /// `deadline`: the run ends `DeadlinePassed` after it, or `RunDeadline::NoDeadline`.
            pub fn new(execution: Execution, deadline: impl Into<RunDeadline>) -> $spec<D> {
                unimplemented!("API design crate")
            }
            /// No call: the default queue.
            pub fn queue(self, queue: Queue) -> $spec<D> {
                unimplemented!("API design crate")
            }
            /// No call: the default retention of the app.
            pub fn retention(self, retention: Retention) -> $spec<D> {
                unimplemented!("API design crate")
            }
            pub fn signal<P: Value, R: Send + 'static, M: MatchKey>(
                self,
                signal: Signal<P, R, M>,
            ) -> $spec<D> {
                unimplemented!("API design crate")
            }
            pub fn publish<V: Value>(self, value: PublishedValue<V>) -> $spec<D> {
                unimplemented!("API design crate")
            }
            pub fn end_hook(
                self,
                hook: EndHook<RunEndHookInput<D::Input, D::Output, D::Error>>,
            ) -> $spec<D> {
                unimplemented!("API design crate")
            }
            pub fn run_limit(self, limit: impl RunLimitScope) -> $spec<D> {
                unimplemented!("API design crate")
            }
            pub fn patch(self, patch: Patch) -> $spec<D> {
                unimplemented!("API design crate")
            }
            /// Steps per segment before the run rolls over with `new_segment` (1 to 10,000). No call: 1,000.
            pub fn max_steps_per_segment(self, steps: u32) -> $spec<D> {
                unimplemented!("API design crate")
            }
            /// Declares a definition that the check cannot see at a call:
            /// - the definition of each run that the body reads (`ctx.state`, `ctx.published`) or waits on (`ChangeOf`).
            ///   Without it the run is quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`;
            /// - each task or workflow that the body calls through a helper, or after the bound of the body scan.
            ///
            /// A call that picks its target at run time does not belong here: it names its candidates in `among`.
            pub fn other_target<R>(self, definition: DefinitionRef<R>) -> $spec<D> {
                unimplemented!("API design crate")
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
    fn spec() -> GraphSpec<Self>;
    fn build(g: &mut GraphBuilder, input: Self::Input) -> GraphEnd<Self::Output>;
    fn call(input: Self::Input) -> GraphCall<Self::Input, Self::Output> {
        unimplemented!("API design crate")
    }
    /// A call of this workflow for a child (`run_child`, `start_child`, `g.child`). It has no `delay` and no `retention`.
    fn child_call(input: Self::Input) -> GraphChildCall<Self::Input, Self::Output> {
        unimplemented!("API design crate")
    }
    fn ref_of(id: WorkflowRunId) -> GraphRunRef<Self::Input, Self::Output> {
        unimplemented!("API design crate")
    }
    fn definition() -> DefinitionRef<GraphRunRef<Self::Input, Self::Output>> {
        unimplemented!("API design crate")
    }
    /// Reads a stored `MaybeStarted` of a start of this graph with no key, typed for `repeat`. Refuses the text of a keyed
    /// start with `TextOfAnotherKind`.
    fn parse_lost_start(
        text: &str,
    ) -> Result<MaybeStarted<GraphRunRef<Self::Input, Self::Output>>, InvalidCall<ParseLostInvalid>>
    {
        unimplemented!("API design crate")
    }
    /// Reads a stored `MaybeKeyedStarted` of a keyed start of this graph, typed for `repeat`.
    fn parse_lost_keyed_start(
        text: &str,
    ) -> Result<
        MaybeKeyedStarted<GraphRunRef<Self::Input, Self::Output>>,
        InvalidCall<ParseLostInvalid>,
    > {
        unimplemented!("API design crate")
    }
}

/// The spec of a graph. Required: the execution word, the deadline and a first check input (1 to 100 in all):
/// `perennial::check` builds the graph from each check input to check its nodes, joins and end.
#[derive(Debug)]
pub struct GraphSpec<D> {
    definition: PhantomData<fn() -> D>,
}

impl<D: Graph> GraphSpec<D> {
    pub fn new(
        execution: Execution,
        deadline: impl Into<RunDeadline>,
        check_input: D::Input,
    ) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn queue(self, queue: Queue) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn retention(self, retention: Retention) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    /// One more input that `perennial::check` builds the graph from: 1 to 100 in all.
    pub fn check_input(self, input: D::Input) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    /// A graph signal takes no reply (`Infallible`).
    pub fn signal<P: Value, M: MatchKey>(
        self,
        signal: Signal<P, std::convert::Infallible, M>,
    ) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn end_hook(
        self,
        hook: EndHook<GraphRunEndHookInput<D::Input, D::Output>>,
    ) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    pub fn run_limit(self, limit: impl RunLimitScope) -> GraphSpec<D> {
        unimplemented!("API design crate")
    }
    /// Declares a task or a workflow of a node that the check cannot see: the builder adds the node through a helper, or
    /// after the bound of the scan. A node that picks its target at run time does not belong here: it names its
    /// candidates in `among`.
    pub fn other_target<R>(self, definition: DefinitionRef<R>) -> GraphSpec<D> {
        unimplemented!("API design crate")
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
    text: String,
}

impl SchedulePattern {
    /// Every day at `hour` (0..=23) and `minute` (0..=59).
    pub fn daily(hour: u8, minute: u8) -> SchedulePattern {
        unimplemented!("API design crate")
    }
    /// Every `every` (1 second or more), counted from the schedule's first registration or from the last change of
    /// its pattern or time zone.
    pub fn interval(every: Duration) -> SchedulePattern {
        unimplemented!("API design crate")
    }
    /// Every hour at `minute` (0..=59) and `second` (0..=59).
    pub fn hourly(minute: u8, second: u8) -> SchedulePattern {
        unimplemented!("API design crate")
    }
    /// On each weekday in `days` (not empty) at `hour` and `minute`.
    pub fn weekly(days: &[Weekday], hour: u8, minute: u8) -> SchedulePattern {
        unimplemented!("API design crate")
    }
    /// Monthly on `day` (1..=31; a shorter month skips the days it does not have) at `hour` and `minute`.
    pub fn monthly(day: u8, hour: u8, minute: u8) -> SchedulePattern {
        unimplemented!("API design crate")
    }
    /// A cron expression, at most 255 bytes; `perennial::check` and the call refuse a malformed or longer one.
    pub fn cron(expression: &str) -> SchedulePattern {
        unimplemented!("API design crate")
    }
    /// The fire times in `[start, end)` in `timezone`, at most `limit` (1 to 10,000).
    pub fn fire_times(
        &self,
        timezone: Tz,
        start: Timestamp,
        end: Timestamp,
        limit: u32,
    ) -> Result<Vec<Timestamp>, InvalidCall<FireTimesInvalid>> {
        unimplemented!("API design crate")
    }
}

/// What a schedule fires: a task call, a durable-function call or a graph call, with its stored input. A `delay` on
/// the call is refused (`perennial::check`, or `InvalidCall`). A database step call is not a target.
pub trait ScheduleTarget: Sealed {}

impl<In, T, E> Sealed for TaskCall<In, T, E> {}
impl<In, T, E> ScheduleTarget for TaskCall<In, T, E> {}
impl<In, T, E> ScheduleTarget for DurableFunctionCall<In, T, E> {}
impl<In, T> ScheduleTarget for GraphCall<In, T> {}

/// A schedule: the same value for a code schedule (in a [`ScheduleSet`]) and a data schedule
/// (`app.schedules().create`). `catch_up`: after downtime, how many of the newest missed fire times fire (1 to
/// 2,147,483,647).
#[derive(Debug)]
pub struct Schedule {
    name: String,
}

impl Schedule {
    pub fn new(
        name: impl Into<String>,
        target: impl ScheduleTarget,
        pattern: SchedulePattern,
        timezone: Tz,
        catch_up: u32,
    ) -> Schedule {
        unimplemented!("API design crate")
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    /// The retention of the fired runs (no call: the target's retention).
    pub fn retention(self, retention: Retention) -> Schedule {
        unimplemented!("API design crate")
    }
    /// Task targets only: the length after each fire in which every attempt, retries too, must begin (above 0, no
    /// maximum).
    pub fn start_within(self, start_within: Duration) -> Schedule {
        unimplemented!("API design crate")
    }
    /// Task targets only: priority 1 (highest) to 100.
    pub fn priority(self, priority: u8) -> Schedule {
        unimplemented!("API design crate")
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
}

impl ScheduleSet {
    /// The set `name` with no schedule.
    pub fn new(name: impl Into<String>) -> ScheduleSet {
        unimplemented!("API design crate")
    }
    /// Adds a schedule to the set.
    pub fn schedule(self, schedule: Schedule) -> ScheduleSet {
        unimplemented!("API design crate")
    }
}

/// The registry of an app: every task, workflow and code schedule, the retention default of the app, and the settings
/// of the whole database (bounded list sizes: `DefinitionListAboveMaximum`).
///
/// The workers of one database share one registry in the database. Each worker writes its definitions there at its
/// start, and the newest registration wins: the queue, the options and the retention of a task, and the cluster
/// settings, are those of the newest worker.
#[derive(Debug)]
pub struct Definitions {
    names: Vec<&'static str>,
}

impl Definitions {
    pub fn new() -> Definitions {
        unimplemented!("API design crate")
    }
    pub fn task<D: Task>(self) -> Definitions {
        unimplemented!("API design crate")
    }
    pub fn blocking_task<D: BlockingTask>(self) -> Definitions {
        unimplemented!("API design crate")
    }
    pub fn database_step_task<D: DatabaseStepTask>(self) -> Definitions {
        unimplemented!("API design crate")
    }
    pub fn blocking_database_step_task<D: BlockingDatabaseStepTask>(self) -> Definitions {
        unimplemented!("API design crate")
    }
    pub fn durable_function<D: DurableFunction>(self) -> Definitions {
        unimplemented!("API design crate")
    }
    pub fn blocking_durable_function<D: BlockingDurableFunction>(self) -> Definitions {
        unimplemented!("API design crate")
    }
    pub fn graph<D: Graph>(self) -> Definitions {
        unimplemented!("API design crate")
    }
    /// The code schedules of this app. No call: it owns none, and a worker deletes none. A second call replaces the set.
    pub fn schedules(self, set: ScheduleSet) -> Definitions {
        unimplemented!("API design crate")
    }
    /// The settings of the whole database. No call: `Cluster::new()`.
    pub fn cluster(self, cluster: Cluster) -> Definitions {
        unimplemented!("API design crate")
    }
    /// The retention of a definition that names none. No call: `Retention::days(7)`. `perennial::check` prints it.
    pub fn default_retention(self, retention: Retention) -> Definitions {
        unimplemented!("API design crate")
    }
}
