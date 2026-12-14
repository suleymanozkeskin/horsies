//! Definitions.
//!
//! A definition is a type that implements [`Task`] or [`BlockingTask`], [`DatabaseStepTask`] or
//! [`BlockingDatabaseStepTask`], [`DurableFunction`] or [`BlockingDurableFunction`], or [`Graph`]. Its identity and
//! types are associated items; its spec holds the rest. Specs take plain values, and `horsies check` refuses any
//! invalid static value. Required parts of a spec are the parameters of `new`; optional parts are builder methods. A
//! definition value for calls that name a definition (a key read, a step read, an end hook, `waits_on`) is
//! `D::definition()`.

use std::convert::Infallible;
use std::future::Future;
use std::marker::PhantomData;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::app::{CallerConnection, CallerTransaction};
use crate::blocking;
use crate::context::{
    Attempt, EndRequested, GraphBuilder, GraphEnd, RunEndHookInput, SignalReceived, WaitMember, WorkflowContext,
    WorkflowResult,
};
use crate::results::{InvalidCall, OutcomeUnknown};
use crate::runs::{BuiltInCode, Sent, Started, TaskRunId, TaskRunRef, WorkflowRunId, WorkflowRunRef};

pub(crate) mod sealed {
    pub trait Sealed {}
}

/// A value that crosses the wire: an input, an output, a payload, a reply, a published value.
pub trait Value: Serialize + DeserializeOwned + Send + Sync + 'static {}

impl<V: Serialize + DeserializeOwned + Send + Sync + 'static> Value for V {}

// ---------------------------------------------------------------------------------------------------------------------
// Values that definitions use
// ---------------------------------------------------------------------------------------------------------------------

/// Concurrency cap on concurrently claimed or running work: unlimited, or at most `n` (`n >= 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cap {
    /// No concurrency cap.
    Unlimited,
    /// At most `n` (`>= 1`) attempts claimed or running at once.
    AtMost(u32),
}

impl Cap {
    /// At most `limit` (`>= 1`) attempts claimed or running at once.
    pub const fn at_most(limit: u32) -> Cap { Cap::AtMost(limit) }
}

/// A queue: where runs wait to be claimed. `priority` 1 is the highest (1 to 100). `cap`: the most task attempts and
/// workflow wake-ups on this queue claimed or running at once (`Cap::Unlimited` by default).
#[derive(Debug, Clone, Copy)]
pub struct Queue {
    name: &'static str,
    priority: u8,
    cap: Cap,
}

impl Queue {
    pub const fn new(name: &'static str, priority: u8) -> Queue { Queue { name, priority, cap: Cap::Unlimited } }
    pub const fn cap(self, cap: Cap) -> Queue { Queue { cap, ..self } }
    pub fn name(&self) -> &'static str { self.name }
}

/// How long the record of an ended run is kept: whole days (1 to 18,250), or forever.
#[derive(Debug, Clone, Copy)]
pub struct Retention {
    days: Option<u32>,
}

impl Retention {
    pub fn days(count: u32) -> Retention { todo!() }
    pub fn forever() -> Retention { todo!() }
}

/// The body form `async fn` ([`Task`], [`DurableFunction`]).
#[derive(Debug, Clone, Copy)]
pub struct AsyncBody;

/// The body form `fn` ([`BlockingTask`], [`BlockingDurableFunction`]).
#[derive(Debug, Clone, Copy)]
pub struct BlockingBody;

/// Both body forms: an isolated execution runs either. It converts into `Execution<AsyncBody>` and
/// `Execution<BlockingBody>`.
#[derive(Debug, Clone, Copy)]
pub struct AnyBody;

/// What an isolated body does at a stop request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnStopRequest {
    /// The child process is killed after the cancel grace.
    KillAfterGrace,
    /// The body reads `stop_request()` and stops itself; no kill.
    LeaveToBody,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionKind {
    Isolated,
    SharedAsync,
    SharedThread,
}

/// Execution modes supported by the Rust client.
pub const SUPPORTED_EXECUTION_KINDS: &[ExecutionKind] = &[
    ExecutionKind::Isolated,
    ExecutionKind::SharedAsync,
    ExecutionKind::SharedThread,
];

/// Where and how the runs of a definition run: the queue they wait on, and the execution mode of the seat (one
/// concurrent execution slot in a worker child process: an async task slot or a thread). Every task and workflow
/// declares it; there is no default. `B` is the body form that the mode accepts.
#[derive(Debug, Clone, Copy)]
pub struct Execution<B> {
    queue: Queue,
    kind: ExecutionKind,
    body: PhantomData<fn(B)>,
}

impl Execution<AsyncBody> {
    /// An async seat of a shared child process. `cancel_grace`: after a stop request, how long the body has to reach a
    /// cancel point before its child process drains.
    pub fn shared_async(queue: Queue, cancel_grace: Duration) -> Execution<AsyncBody> { todo!() }
}

impl Execution<BlockingBody> {
    /// A thread seat of a shared child process. `cancel_grace`: after a stop request, how long the body has to stop
    /// before its child process drains.
    pub fn shared_thread(queue: Queue, cancel_grace: Duration) -> Execution<BlockingBody> { todo!() }
}

impl Execution<AnyBody> {
    /// A child process of its own for each attempt or wake-up. `cancel_grace`: grace before kill when
    /// `OnStopRequest::KillAfterGrace` applies (ignored under `LeaveToBody`; workflow wake-ups ignore `on_stop_request`).
    pub fn isolated(queue: Queue, cancel_grace: Duration, on_stop_request: OnStopRequest) -> Execution<AnyBody> { todo!() }
}

impl<B> Execution<B> {
    pub fn queue(&self) -> Queue { self.queue }
    pub fn kind(&self) -> ExecutionKind { self.kind }
}

impl From<Execution<AnyBody>> for Execution<AsyncBody> {
    fn from(execution: Execution<AnyBody>) -> Execution<AsyncBody> { todo!() }
}

impl From<Execution<AnyBody>> for Execution<BlockingBody> {
    fn from(execution: Execution<AnyBody>) -> Execution<BlockingBody> { todo!() }
}

/// The closed error enum of a task or a durable function: `#[derive(HorsiesError)]` with `#[horsies(code = "CODE")]`
/// on each variant (the enum also derives `Serialize` and `Deserialize`). No declared error: `Infallible`.
pub trait HorsiesError: Send + Sync + 'static {
    /// Every code of the enum, in variant order.
    const CODES: &'static [&'static str];
    fn code(&self) -> &'static str;
}

impl HorsiesError for Infallible {
    const CODES: &'static [&'static str] = &[];
    fn code(&self) -> &'static str {
        match *self {}
    }
}

/// A declared code of the error enum `E` (`MailError::PROVIDER_TIMEOUT`, written by the derive).
#[derive(Debug)]
pub struct ErrorCode<E> {
    text: &'static str,
    error: PhantomData<fn() -> E>,
}

impl<E> ErrorCode<E> {
    /// Used by `#[derive(HorsiesError)]`.
    pub const fn declared(text: &'static str) -> ErrorCode<E> { ErrorCode { text, error: PhantomData } }
    pub fn text(&self) -> &'static str { self.text }
}

impl<E> Clone for ErrorCode<E> {
    fn clone(&self) -> Self { *self }
}

impl<E> Copy for ErrorCode<E> {}

/// A retry policy of a task whose error enum is `E`. Chain `.on_error(..)` and/or `.on_built_in(..)` to choose which
/// failures retry.
#[derive(Debug, Clone)]
pub struct Retry<E> {
    on_errors: Vec<ErrorCode<E>>,
    on_built_in: Vec<BuiltInCode>,
}

impl<E: HorsiesError> Retry<E> {
    /// `max_attempts` 2 to 32,767 (`smallint` storage ceiling) counts every attempt; delay before attempt n is `base` x 2^(n-2), capped at `max_delay`,
    /// varied symmetrically by `±jitter_pct%` (>= 1 s floor).
    pub fn exponential(max_attempts: u32, base: Duration, max_delay: Duration, jitter_pct: u32) -> Retry<E> { todo!() }
    /// `max_attempts` 2 to 32,767 (`smallint` storage ceiling); the same `delay` (>= 1 s floor) before every retry (no jitter unless `.jitter_pct(..)` is called).
    pub fn fixed(max_attempts: u32, delay: Duration) -> Retry<E> { todo!() }
    /// No retry: the first failed attempt ends the task run.
    pub fn none() -> Retry<E> { todo!() }
    /// Symmetric jitter (`±pct%`) applied to retry delays.
    pub fn jitter_pct(self, pct: u32) -> Retry<E> { todo!() }
    pub fn on_error(self, code: ErrorCode<E>) -> Retry<E> { todo!() }
    pub fn on_built_in(self, codes: &[BuiltInCode]) -> Retry<E> { todo!() }
}

/// A duration or a timestamp: a `Duration` or a `DateTime<Utc>`. Each use states what a duration counts from.
pub trait TimeBound: sealed::Sealed {}

impl sealed::Sealed for Duration {}
impl TimeBound for Duration {}
impl sealed::Sealed for DateTime<Utc> {}
impl TimeBound for DateTime<Utc> {}

/// The latest time at which an attempt may begin. A `Duration` counts from the run's due time.
#[derive(Debug, Clone)]
pub struct Deadline {
    every_attempt: bool,
}

impl Deadline {
    /// Only the first attempt must begin by then.
    pub fn first_attempt(start_by: impl TimeBound) -> Deadline { todo!() }
    /// Every attempt, retries too, must begin by then.
    pub fn every_attempt(start_by: impl TimeBound) -> Deadline { todo!() }
}

/// An idempotency key: while the key's run is open, and for `keep` (`>= 0`) after its end — or forever with
/// [`Once::forever`] — the same request gives that run (`replayed`) and another request is refused (`KeyConflict`).
#[derive(Debug, Clone)]
pub struct Once {
    key: String,
    keep: Option<Duration>,
}

impl Once {
    pub fn new(key: impl Into<String>, keep: Duration) -> Once { todo!() }
    /// Keeps the idempotency key indefinitely after the run ends (no expiration).
    pub fn forever(key: impl Into<String>) -> Once { todo!() }
}

/// A named value that a run publishes for readers outside the run; readers see the latest one.
#[derive(Debug)]
pub struct PublishedValue<V> {
    name: &'static str,
    value: PhantomData<fn(V) -> V>,
}

impl<V> PublishedValue<V> {
    pub const fn new(name: &'static str) -> PublishedValue<V> { PublishedValue { name, value: PhantomData } }
    pub fn name(&self) -> &'static str { self.name }
}

impl<V> Clone for PublishedValue<V> {
    fn clone(&self) -> Self { *self }
}

impl<V> Copy for PublishedValue<V> {}

/// What a new run does when its limit key has no free place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenFull {
    /// The run waits for a place, in arrival order, bounded by its deadline.
    Wait,
    /// The send or start is refused (`RunLimitFull`); nothing is written.
    Refuse,
}

/// A bound on the open runs that name this limit. `initial_max_open` is the first value only; the live value is in the
/// database. A place taken at time t is free again at the run's end, and not before t + `place_reuse_delay` when set. A
/// place is free only when it has no holder and its reuse time has passed: `Refuse` refuses before that time; `Wait`
/// waits. A `Refuse` run that arrives later (a delay, a caller's commit) decides at its arrival: a place, or its end,
/// `Cancelled` with `CancelCause::RefusedByRunLimit`. Any workflow with a `WhenFull::Wait` limit must declare a finite
/// `deadline` (`LimitedWorkflowWithoutDeadline`).
#[derive(Debug, Clone, Copy)]
pub struct RunLimit {
    name: &'static str,
    initial_max_open: u32,
    when_full: WhenFull,
    place_reuse_delay: Option<Duration>,
}

impl RunLimit {
    pub const fn new(name: &'static str, initial_max_open: u32, when_full: WhenFull) -> RunLimit {
        RunLimit { name, initial_max_open, when_full, place_reuse_delay: None }
    }
    pub const fn place_reuse_delay(self, delay: Duration) -> RunLimit { RunLimit { place_reuse_delay: Some(delay), ..self } }
    pub fn name(&self) -> &'static str { self.name }
    /// The limit applies per text key computed from the run's input in the client when the run is made. `field` names
    /// the top-level input field that `key` reads (1 to 255 bytes); it is part of the limit definition, so the database
    /// stores it and makes the key digest.
    pub fn per_key<In>(self, field: &'static str, key: impl Fn(&In) -> String + Send + Sync + 'static) -> KeyedRunLimit<In> { todo!() }
    /// The limit applies per integer key computed from the run's input in the client when the run is made. `field` is
    /// the same as for `per_key`.
    pub fn per_key_int<In>(self, field: &'static str, key: impl Fn(&In) -> i64 + Send + Sync + 'static) -> KeyedRunLimit<In> { todo!() }
    /// The limit applies per creating run (top-level, scheduled, and rerun runs with no creating run share `LimitKey::CreatedByNoRun`).
    pub fn per_creating_run<In>(self) -> KeyedRunLimit<In> { todo!() }
}

/// A run limit applied per key (computed from the run's input via `per_key`/`per_key_int`, or keyed by the creating run via `per_creating_run`).
#[derive(Debug, Clone, Copy)]
pub struct KeyedRunLimit<In> {
    limit: RunLimit,
    input: PhantomData<fn(&In)>,
}

/// A run limit as a spec takes it: the whole limit or one key per run.
pub trait RunLimitScope<In>: sealed::Sealed {}

impl sealed::Sealed for RunLimit {}
impl<In> RunLimitScope<In> for RunLimit {}
impl<In> sealed::Sealed for KeyedRunLimit<In> {}
impl<In> RunLimitScope<In> for KeyedRunLimit<In> {}

// ---------------------------------------------------------------------------------------------------------------------
// Signals, the end request, patches, definition values
// ---------------------------------------------------------------------------------------------------------------------

/// A signal: its name, its payload type `P`, its reply type `R` (`Infallible`: no reply) and how many signals of it may
/// wait in one run's buffer (1 to 10,000). `reply` and `wait_reply` take only a reply type that crosses the wire, so
/// neither compiles for a signal with no reply.
#[derive(Debug)]
pub struct Signal<P, R> {
    name: &'static str,
    buffer_limit: u32,
    types: PhantomData<fn(P, R) -> (P, R)>,
}

impl<P, R> Signal<P, R> {
    pub const fn new(name: &'static str, buffer_limit: u32) -> Signal<P, R> { Signal { name, buffer_limit, types: PhantomData } }
    pub fn name(&self) -> &'static str { self.name }
    /// A send of this signal with `payload`.
    pub fn with(&self, payload: P) -> SignalCall<P, R> { todo!() }
    /// A wait member: the next signal of this name sent without a `match_key`.
    pub fn arrival(&self) -> WaitMember<SignalReceived<P, R>> { todo!() }
    /// A wait member: the next signal of this name with this match key.
    pub fn arrival_matching(&self, match_key: &str) -> WaitMember<SignalReceived<P, R>> { todo!() }
}

impl<P, R> Clone for Signal<P, R> {
    fn clone(&self) -> Self { *self }
}

impl<P, R> Copy for Signal<P, R> {}

/// One signal to send. `match_key`: only a wait with this key takes it. `dedup_key`: a second signal with this key and
/// payload is `SignalDelivery::Duplicate` (no call: no dedup).
#[derive(Debug)]
pub struct SignalCall<P, R> {
    name: &'static str,
    payload: P,
    match_key: Option<String>,
    dedup_key: Option<String>,
    reply: PhantomData<fn() -> R>,
}

impl<P, R> SignalCall<P, R> {
    pub fn match_key(self, key: impl Into<String>) -> SignalCall<P, R> { todo!() }
    pub fn dedup_key(self, key: impl Into<String>) -> SignalCall<P, R> { todo!() }
}

/// The built-in end request of a durable function run. It is not a [`Signal`], so a graph cannot declare or wait for it.
#[derive(Debug, Clone, Copy)]
pub struct EndRequest;

impl EndRequest {
    pub fn arrival() -> WaitMember<EndRequested> { todo!() }
}

/// A named branch of a durable function's code: old runs take the old branch, new runs the new one.
#[derive(Debug, Clone, Copy)]
pub struct Patch {
    name: &'static str,
}

impl Patch {
    pub const fn new(name: &'static str) -> Patch { Patch { name } }
    pub fn name(&self) -> &'static str { self.name }
}

/// A definition as a value, typed by the ref of its runs (`R`): for a key read, a step read, an end hook, `waits_on`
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

// ---------------------------------------------------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------------------------------------------------

/// A task with an `async fn` body (shared async or isolated execution).
pub trait Task: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    /// The closed error enum (`#[derive(HorsiesError)]`), or `Infallible`.
    type Error: HorsiesError;
    fn spec() -> TaskDefinitionSpec<Self>;
    fn run(attempt: Attempt, input: Self::Input) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send;
    /// A call of this task with `input`, for a send, a step or a graph node.
    fn call(input: Self::Input) -> TaskCall<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        todo!()
    }
    /// Reads a stored lost reply of a send of this task, typed for `repeat`.
    fn parse_lost_send(text: &str) -> Result<OutcomeUnknown<Sent<TaskRunRef<Self::Input, Self::Output, Self::Error>>>, InvalidCall> {
        todo!()
    }
}

/// A task with a blocking `fn` body (shared thread or isolated execution). The same items as [`Task`].
pub trait BlockingTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    fn spec() -> TaskDefinitionSpec<Self, BlockingBody>;
    fn run(attempt: blocking::Attempt, input: Self::Input) -> Result<Self::Output, Self::Error>;
    fn call(input: Self::Input) -> TaskCall<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        todo!()
    }
    fn parse_lost_send(text: &str) -> Result<OutcomeUnknown<Sent<TaskRunRef<Self::Input, Self::Output, Self::Error>>>, InvalidCall> {
        todo!()
    }
}

/// A call of one task with its input and its run options. Only a task's `call` makes it.
#[derive(Debug)]
pub struct TaskCall<In, T, E> {
    task_name: &'static str,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> TaskCall<In, T, E> {
    /// The deadline of the task run (no call: no deadline). Refused on schedules (use `Schedule::deadline_after`).
    pub fn deadline(self, deadline: Deadline) -> TaskCall<In, T, E> { todo!() }
    /// The run is due after this delay or at this time (no call: due now). Standalone sends only; refused on steps, graph nodes, and schedules.
    pub fn delay(self, until: impl TimeBound) -> TaskCall<In, T, E> { todo!() }
    /// The priority of the run, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(self, priority: u8) -> TaskCall<In, T, E> { todo!() }
    /// The queue of this send (no call: the task's queue). Standalone sends only; refused on steps, graph nodes, and schedules.
    pub fn queue(self, queue: Queue) -> TaskCall<In, T, E> { todo!() }
    /// The retention of the run (no call: the task's retention). Standalone sends only; refused on steps, graph nodes, and schedules.
    pub fn retention(self, retention: Retention) -> TaskCall<In, T, E> { todo!() }
}

/// The spec of a task. 4 required parameters (the name is the trait constant). `B`: the body form.
#[derive(Debug)]
pub struct TaskDefinitionSpec<D, B = AsyncBody> {
    definition: PhantomData<fn() -> (D, B)>,
}

impl<D: Task> TaskDefinitionSpec<D, AsyncBody> {
    pub fn new(execution: impl Into<Execution<AsyncBody>>, timeout: Duration, retry: Retry<D::Error>, retention: Retention) -> Self { todo!() }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self { todo!() }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self { todo!() }
}

impl<D: BlockingTask> TaskDefinitionSpec<D, BlockingBody> {
    /// The constructor of a blocking task's spec (`new` is the async one).
    pub fn new_blocking(execution: impl Into<Execution<BlockingBody>>, timeout: Duration, retry: Retry<D::Error>, retention: Retention) -> Self { todo!() }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self { todo!() }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self { todo!() }
}

/// A task whose body reads and writes application tables in the horsies database's step transaction, exactly once
/// (`run_database_step`), when app tables share the horsies database (not a separate `AppDatabase`). Use `tx.connection()`
/// to access the driver connection inside the step transaction.
pub trait DatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    type Connection: CallerConnection;
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self>;
    fn run(
        tx: &mut CallerTransaction<'_, Self::Connection>,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> { todo!() }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> { todo!() }
}

/// A database step task with a blocking `fn` body on the blocking caller transaction (thread or isolated wake-ups).
pub trait BlockingDatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    type Connection: crate::blocking::CallerConnection;
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self, BlockingBody>;
    fn run(
        tx: &mut crate::blocking::CallerTransaction<'_, Self::Connection>,
        input: Self::Input,
    ) -> Result<Self::Output, Self::Error>;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> { todo!() }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> { todo!() }
}

/// A call of a database step task. Only `DatabaseStepTask::call` and `BlockingDatabaseStepTask::call` make it.
#[derive(Debug)]
pub struct DatabaseStepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

/// The spec of a database step task. 1 required parameter (`timeout`, bounded below `wake_up_time_limit` and within the
/// wake-up's remaining time). Retention follows the owning workflow run. `B`: the body form.
#[derive(Debug)]
pub struct DatabaseStepTaskDefinitionSpec<D, B = AsyncBody> {
    definition: PhantomData<fn() -> (D, B)>,
}

impl<D: DatabaseStepTask> DatabaseStepTaskDefinitionSpec<D, AsyncBody> {
    pub fn new(timeout: Duration) -> Self { todo!() }
    /// Automatic retry policy (rolls back to a savepoint on declared error or timeout). Default: no retry.
    pub fn retry(self, retry: Retry<D::Error>) -> Self { todo!() }
}

impl<D: BlockingDatabaseStepTask> DatabaseStepTaskDefinitionSpec<D, BlockingBody> {
    /// The constructor of a blocking database step task's spec (`new` is the async one).
    pub fn new_blocking(timeout: Duration) -> Self { todo!() }
    /// Automatic retry policy (rolls back to a savepoint on declared error or timeout). Default: no retry.
    pub fn retry(self, retry: Retry<D::Error>) -> Self { todo!() }
}

// ---------------------------------------------------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------------------------------------------------

/// A call of one workflow with its input and its run options. Only a workflow's `call` makes it.
#[derive(Debug)]
pub struct WorkflowCall<In, T, E> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In, T, E> WorkflowCall<In, T, E> {
    /// The run deadline of this run (no call: the version's deadline). Refused on schedules.
    pub fn deadline(self, deadline: Duration) -> WorkflowCall<In, T, E> { todo!() }
    /// The run begins after this delay or at this time (no call: now). Standalone starts only; refused on children, graph nodes, and schedules.
    pub fn delay(self, until: impl TimeBound) -> WorkflowCall<In, T, E> { todo!() }
    /// The priority of the run's wake-ups (no call: the queue's priority). Refused on schedules.
    pub fn priority(self, priority: u8) -> WorkflowCall<In, T, E> { todo!() }
}

/// A task or a workflow that starts when a workflow run or step ends, with `RunEndHookInput` or `StepEndHookInput` as
/// its input (checked by the compiler). It runs for every end. A hook that cannot start (depth limit or full `Refuse`
/// run limit) records `WorkflowRunEvent::EndHookNotStarted`; the end of the subject proceeds.
#[derive(Debug)]
pub struct EndHook<I> {
    target: &'static str,
    deadline: Option<Duration>,
    input: PhantomData<fn(I)>,
}

impl<I> EndHook<I> {
    /// A task end hook. `deadline`: `Some(d)` (`> 0`, no maximum) or `None` (no deadline).
    pub fn task<T, E>(target: DefinitionRef<TaskRunRef<I, T, E>>, deadline: Option<Duration>) -> EndHook<I> { todo!() }
    /// A workflow end hook (bounded by its own workflow deadline; takes no hook deadline).
    pub fn workflow<T, E>(target: DefinitionRef<WorkflowRunRef<I, T, E>>) -> EndHook<I> { todo!() }
}

/// A durable function with an `async fn` body (shared async or isolated wake-ups).
pub trait DurableFunction: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u16;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    fn spec() -> DurableFunctionDefinitionSpec<Self>;
    fn run(ctx: WorkflowContext, input: Self::Input) -> impl Future<Output = WorkflowResult<Self::Output, Self::Error>> + Send;
    fn call(input: Self::Input) -> WorkflowCall<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn ref_of(id: WorkflowRunId) -> WorkflowRunRef<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn definition() -> DefinitionRef<WorkflowRunRef<Self::Input, Self::Output, Self::Error>> {
        todo!()
    }
    fn parse_lost_start(text: &str) -> Result<OutcomeUnknown<Started<WorkflowRunRef<Self::Input, Self::Output, Self::Error>>>, InvalidCall> {
        todo!()
    }
}

/// A durable function with a blocking `fn` body (shared thread or isolated wake-ups). The same items as
/// [`DurableFunction`].
pub trait BlockingDurableFunction: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u16;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    fn spec() -> DurableFunctionDefinitionSpec<Self, BlockingBody>;
    fn run(ctx: blocking::WorkflowContext, input: Self::Input) -> WorkflowResult<Self::Output, Self::Error>;
    fn call(input: Self::Input) -> WorkflowCall<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn ref_of(id: WorkflowRunId) -> WorkflowRunRef<Self::Input, Self::Output, Self::Error> {
        todo!()
    }
    fn definition() -> DefinitionRef<WorkflowRunRef<Self::Input, Self::Output, Self::Error>> {
        todo!()
    }
    fn parse_lost_start(text: &str) -> Result<OutcomeUnknown<Started<WorkflowRunRef<Self::Input, Self::Output, Self::Error>>>, InvalidCall> {
        todo!()
    }
}

/// The spec of a durable function. 3 required parameters (the name and version are trait constants). `deadline`: the
/// run ends `DeadlinePassed` after it (`None`: no deadline). Defaults: `max_steps_per_segment` 1,000.
#[derive(Debug)]
pub struct DurableFunctionDefinitionSpec<D, B = AsyncBody> {
    definition: PhantomData<fn() -> (D, B)>,
}

impl<D: DurableFunction> DurableFunctionDefinitionSpec<D, AsyncBody> {
    pub fn new(execution: impl Into<Execution<AsyncBody>>, deadline: Option<Duration>, retention: Retention) -> Self { todo!() }
    pub fn signal<P: Value, R: Send + 'static>(self, signal: Signal<P, R>) -> Self { todo!() }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self { todo!() }
    pub fn end_hook(self, hook: EndHook<RunEndHookInput<D::Input, D::Output, D::Error>>) -> Self { todo!() }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self { todo!() }
    pub fn patch(self, patch: Patch) -> Self { todo!() }
    /// Steps per segment before the run must roll over with `new_segment` (default 1,000).
    pub fn max_steps_per_segment(self, steps: u32) -> Self { todo!() }
    /// Declares a definition waited on via dynamic dispatch so the run-limit cycle check can verify it.
    pub fn waits_on<R>(self, definition: DefinitionRef<R>) -> Self { todo!() }
}

impl<D: BlockingDurableFunction> DurableFunctionDefinitionSpec<D, BlockingBody> {
    /// The constructor of a blocking durable function's spec (`new` is the async one).
    pub fn new_blocking(execution: impl Into<Execution<BlockingBody>>, deadline: Option<Duration>, retention: Retention) -> Self { todo!() }
    pub fn signal<P: Value, R: Send + 'static>(self, signal: Signal<P, R>) -> Self { todo!() }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self { todo!() }
    pub fn end_hook(self, hook: EndHook<RunEndHookInput<D::Input, D::Output, D::Error>>) -> Self { todo!() }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self { todo!() }
    pub fn patch(self, patch: Patch) -> Self { todo!() }
    /// Steps per segment before the run must roll over with `new_segment` (default 1,000).
    pub fn max_steps_per_segment(self, steps: u32) -> Self { todo!() }
    /// Declares a definition waited on via dynamic dispatch so the run-limit cycle check can verify it.
    pub fn waits_on<R>(self, definition: DefinitionRef<R>) -> Self { todo!() }
}


/// A graph: nodes built from the run's input at its first wake-up. It declares no error and takes no end request (a
/// graceful stop is `cancel(.., RunningSteps::LetRunningStepsFinish, ..)` with an end hook).
pub trait Graph: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u16;
    type Input: Value;
    type Output: Value;
    fn spec() -> GraphDefinitionSpec<Self>;
    fn build(g: &mut GraphBuilder, input: Self::Input) -> GraphEnd<Self::Output>;
    fn call(input: Self::Input) -> WorkflowCall<Self::Input, Self::Output, Infallible> {
        todo!()
    }
    fn ref_of(id: WorkflowRunId) -> WorkflowRunRef<Self::Input, Self::Output, Infallible> {
        todo!()
    }
    fn definition() -> DefinitionRef<WorkflowRunRef<Self::Input, Self::Output, Infallible>> {
        todo!()
    }
    fn parse_lost_start(text: &str) -> Result<OutcomeUnknown<Started<WorkflowRunRef<Self::Input, Self::Output, Infallible>>>, InvalidCall> {
        todo!()
    }
}

/// The spec of a graph. 4 required parameters. `check_inputs` (`(first, rest)` — statically non-empty): `horsies check`
/// runs `build` across every input to validate nodes, dependencies, branches, and end joins.
#[derive(Debug)]
pub struct GraphDefinitionSpec<D> {
    definition: PhantomData<fn() -> D>,
}

impl<D: Graph> GraphDefinitionSpec<D> {
    pub fn new<B>(execution: Execution<B>, deadline: Option<Duration>, retention: Retention, check_inputs: (D::Input, Vec<D::Input>)) -> Self { todo!() }
    /// A graph signal takes no reply (`Infallible`).
    pub fn signal<P: Value>(self, signal: Signal<P, Infallible>) -> Self { todo!() }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self { todo!() }
    pub fn end_hook(self, hook: EndHook<RunEndHookInput<D::Input, D::Output, Infallible>>) -> Self { todo!() }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self { todo!() }
    /// Declares a definition waited on by nodes that `horsies check` cannot see statically (run-limit cycle check).
    pub fn waits_on<R>(self, definition: DefinitionRef<R>) -> Self { todo!() }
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
    /// Fires every day at `hour` (0..=23) and `minute` (0..=59).
    pub fn daily(hour: u8, minute: u8) -> SchedulePattern { todo!() }
    /// Every `every` (>= 1 second, no maximum), counted from the schedule's first registration.
    pub fn interval(every: Duration) -> SchedulePattern { todo!() }
    /// Fires every hour at `minute` (0..=59) and `second` (0..=59).
    pub fn hourly(minute: u8, second: u8) -> SchedulePattern { todo!() }
    /// Fires on each weekday in `days` (non-empty) at `hour` (0..=23) and `minute` (0..=59).
    pub fn weekly(days: &[Weekday], hour: u8, minute: u8) -> SchedulePattern { todo!() }
    /// Fires monthly on `day` (1..=31; shorter months skip nonexistent days) at `hour` (0..=23) and `minute` (0..=59).
    pub fn monthly(day: u8, hour: u8, minute: u8) -> SchedulePattern { todo!() }
    /// A cron expression; `horsies check` and the call refuse a malformed one.
    pub fn cron(expression: &str) -> SchedulePattern { todo!() }
    /// The fire times in `[start, end)` in `timezone`, at most `limit` (1 to 10,000). Refuses `InvalidCall` on out-of-range
    /// `limit`, `end < start`, or malformed cron pattern.
    pub fn fire_times(&self, timezone: Tz, start: DateTime<Utc>, end: DateTime<Utc>, limit: u32) -> Result<Vec<DateTime<Utc>>, InvalidCall> { todo!() }
}

/// What a schedule fires: a task call or a workflow call with its stored input. `.delay()` on the target call is
/// refused by `horsies check` / `InvalidCall`.
pub trait ScheduleTarget: sealed::Sealed {}

impl<In, T, E> sealed::Sealed for TaskCall<In, T, E> {}
impl<In, T, E> ScheduleTarget for TaskCall<In, T, E> {}
impl<In, T, E> sealed::Sealed for WorkflowCall<In, T, E> {}
impl<In, T, E> ScheduleTarget for WorkflowCall<In, T, E> {}

/// A schedule owned by code. `catch_up`: after downtime, how many of the newest missed fire times fire (>= 1, no upper cap).
/// `retention`: required retention class for fired runs.
#[derive(Debug)]
pub struct Schedule {
    name: &'static str,
}

impl Schedule {
    pub fn new(name: &'static str, target: impl ScheduleTarget, pattern: SchedulePattern, timezone: Tz, catch_up: u32, retention: Retention) -> Schedule { todo!() }
    pub fn name(&self) -> &'static str { self.name }
    /// Task targets only: relative attempt deadline (> 0, no maximum). Refused on workflow targets by `horsies check`.
    pub fn deadline_after(self, deadline_after: Duration) -> Schedule { todo!() }
    /// Task targets only: priority 1 (highest) to 100. Refused on workflow targets by `horsies check`.
    pub fn priority(self, priority: u8) -> Schedule { todo!() }
}

/// The registry of an app: every task, workflow and code schedule (bounded list sizes; exceeding fails `DefinitionListAboveMaximum`).
#[derive(Debug)]
pub struct Definitions {
    names: Vec<&'static str>,
}

impl Definitions {
    pub fn new() -> Definitions { todo!() }
    pub fn task<D: Task>(self) -> Definitions { todo!() }
    pub fn blocking_task<D: BlockingTask>(self) -> Definitions { todo!() }
    pub fn database_step_task<D: DatabaseStepTask>(self) -> Definitions { todo!() }
    pub fn blocking_database_step_task<D: BlockingDatabaseStepTask>(self) -> Definitions { todo!() }
    pub fn durable_function<D: DurableFunction>(self) -> Definitions { todo!() }
    pub fn blocking_durable_function<D: BlockingDurableFunction>(self) -> Definitions { todo!() }
    pub fn graph<D: Graph>(self) -> Definitions { todo!() }
    pub fn schedule(self, schedule: Schedule) -> Definitions { todo!() }
}
