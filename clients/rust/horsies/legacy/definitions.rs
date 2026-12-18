//! Definitions.
//!
//! A definition is a type that implements [`Task`] or [`BlockingTask`], [`DatabaseStepTask`] or
//! [`BlockingDatabaseStepTask`], [`DurableFunction`] or [`BlockingDurableFunction`], or [`Graph`]. Its identity and
//! types are associated items; its spec holds the rest. Specs take plain values, and `horsies check` refuses any
//! invalid static value. Required parts of a spec are the parameters of `new`; optional parts are builder methods. A
//! definition value for calls that name a definition (a key read, a step read, an end hook, `waits_on`) is
//! `D::definition()`.

#![allow(
    clippy::needless_pass_by_value,
    clippy::new_without_default,
    reason = "frozen v9 public API signatures take value tokens by value and omit Default on Definitions"
)]

use std::convert::Infallible;
use std::future::Future;
use std::marker::PhantomData;
use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::app::CallerTransaction;
use crate::blocking;
use crate::context::{
    Attempt, EndRequested, GraphBuilder, GraphEnd, RunEndHookInput, SignalReceived, WaitMember,
    WorkflowContext, WorkflowResult,
};
use crate::results::{InvalidCall, OutcomeUnknown};
use crate::runs::{
    BuiltInCode, Sent, Started, TaskRunId, TaskRunRef, WorkflowRunId, WorkflowRunRef,
};

pub(crate) mod sealed {
    pub trait Sealed {
        /// The time bound of a [`crate::definitions::TimeBound`].
        fn bound(&self) -> Option<crate::registry::Bound> {
            None
        }
        /// The run limit of a [`crate::definitions::RunLimitScope`], for an input of any type.
        fn run_limit_data(&self) -> Option<crate::registry::RunLimitData> {
            None
        }
        /// What a [`crate::definitions::ScheduleTarget`] fires.
        fn schedule_target(&self) -> Option<crate::registry::ScheduleTargetData> {
            None
        }
    }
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
    pub const fn at_most(limit: u32) -> Cap {
        Cap::AtMost(limit)
    }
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
    pub(crate) fn priority(&self) -> u8 {
        self.priority
    }
    pub(crate) fn cap_limit(&self) -> Option<u32> {
        match self.cap {
            Cap::Unlimited => None,
            Cap::AtMost(limit) => Some(limit),
        }
    }
}

/// How long the record of an ended run is kept: whole days (1 to 18,250), or forever.
#[derive(Debug, Clone, Copy)]
pub struct Retention {
    days: Option<u32>,
}

impl Retention {
    pub fn days(count: u32) -> Retention {
        Retention { days: Some(count) }
    }
    pub fn forever() -> Retention {
        Retention { days: None }
    }
    /// The whole days of the period; none for forever.
    pub(crate) fn period_days(&self) -> Option<u32> {
        self.days
    }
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
    cancel_grace: Option<Duration>,
    on_stop_request: OnStopRequest,
    body: PhantomData<fn(B)>,
}

impl Execution<AsyncBody> {
    /// An async seat of a shared child process. `cancel_grace` (> 0, no maximum): after a stop request, how long the body has to reach a
    /// cancel point before its child process drains.
    pub fn shared_async(queue: Queue, cancel_grace: Duration) -> Execution<AsyncBody> {
        Execution {
            queue,
            kind: ExecutionKind::SharedAsync,
            cancel_grace: Some(cancel_grace),
            on_stop_request: OnStopRequest::KillAfterGrace,
            body: PhantomData,
        }
    }
}

impl Execution<BlockingBody> {
    /// A thread seat of a shared child process. A thread cannot be cancelled: it takes no `cancel_grace`;
    /// `SharedThreadProcesses::max_drain_time` bounds the drain.
    pub fn shared_thread(queue: Queue) -> Execution<BlockingBody> {
        Execution {
            queue,
            kind: ExecutionKind::SharedThread,
            cancel_grace: None,
            on_stop_request: OnStopRequest::KillAfterGrace,
            body: PhantomData,
        }
    }
}

impl Execution<AnyBody> {
    /// A child process of its own for each attempt. `cancel_grace` (> 0, no maximum): grace before kill when
    /// `OnStopRequest::KillAfterGrace` applies (ignored under `LeaveToBody`).
    pub fn isolated(
        queue: Queue,
        cancel_grace: Duration,
        on_stop_request: OnStopRequest,
    ) -> Execution<AnyBody> {
        Execution {
            queue,
            kind: ExecutionKind::Isolated,
            cancel_grace: Some(cancel_grace),
            on_stop_request,
            body: PhantomData,
        }
    }
}

impl<B> Execution<B> {
    pub(crate) fn data(&self) -> crate::registry::ExecutionData {
        crate::registry::ExecutionData {
            queue: self.queue,
            kind: self.kind,
            cancel_grace: self.cancel_grace,
            on_stop_request: self.on_stop_request,
        }
    }

    pub fn queue(&self) -> Queue {
        self.queue
    }
    pub fn kind(&self) -> ExecutionKind {
        self.kind
    }
}

/// Where the wake-ups of a workflow (durable function or graph) run: their queue and the mode of the seat. It has no
/// `cancel_grace` and no `OnStopRequest`: the cleanup time of a body belongs on the tasks that do the work. A wake-up in
/// progress is cut after the fixed wake-up stop wait, or at the worker's drain time. Every workflow declares it.
#[derive(Debug, Clone, Copy)]
pub struct WorkflowExecution<B> {
    queue: Queue,
    kind: ExecutionKind,
    body: PhantomData<fn(B)>,
}

impl WorkflowExecution<AsyncBody> {
    pub fn shared_async(queue: Queue) -> WorkflowExecution<AsyncBody> {
        WorkflowExecution {
            queue,
            kind: ExecutionKind::SharedAsync,
            body: PhantomData,
        }
    }
}

impl WorkflowExecution<BlockingBody> {
    pub fn shared_thread(queue: Queue) -> WorkflowExecution<BlockingBody> {
        WorkflowExecution {
            queue,
            kind: ExecutionKind::SharedThread,
            body: PhantomData,
        }
    }
}

impl WorkflowExecution<AnyBody> {
    pub fn isolated(queue: Queue) -> WorkflowExecution<AnyBody> {
        WorkflowExecution {
            queue,
            kind: ExecutionKind::Isolated,
            body: PhantomData,
        }
    }
}

impl<B> WorkflowExecution<B> {
    pub(crate) fn data(&self) -> crate::registry::WorkflowExecutionData {
        crate::registry::WorkflowExecutionData {
            queue: self.queue,
            kind: self.kind,
        }
    }
    pub fn queue(&self) -> Queue {
        self.queue
    }
    pub fn kind(&self) -> ExecutionKind {
        self.kind
    }
}

impl From<WorkflowExecution<AnyBody>> for WorkflowExecution<AsyncBody> {
    fn from(execution: WorkflowExecution<AnyBody>) -> WorkflowExecution<AsyncBody> {
        WorkflowExecution {
            queue: execution.queue,
            kind: execution.kind,
            body: PhantomData,
        }
    }
}

impl From<WorkflowExecution<AnyBody>> for WorkflowExecution<BlockingBody> {
    fn from(execution: WorkflowExecution<AnyBody>) -> WorkflowExecution<BlockingBody> {
        WorkflowExecution {
            queue: execution.queue,
            kind: execution.kind,
            body: PhantomData,
        }
    }
}

impl From<Execution<AnyBody>> for Execution<AsyncBody> {
    fn from(execution: Execution<AnyBody>) -> Execution<AsyncBody> {
        Execution {
            queue: execution.queue,
            kind: execution.kind,
            cancel_grace: execution.cancel_grace,
            on_stop_request: execution.on_stop_request,
            body: PhantomData,
        }
    }
}

impl From<Execution<AnyBody>> for Execution<BlockingBody> {
    fn from(execution: Execution<AnyBody>) -> Execution<BlockingBody> {
        Execution {
            queue: execution.queue,
            kind: execution.kind,
            cancel_grace: execution.cancel_grace,
            on_stop_request: execution.on_stop_request,
            body: PhantomData,
        }
    }
}

/// The closed error enum of a task or a durable function: `#[derive(HorsiesError)]` with `#[horsies(code = "CODE")]`
/// on each variant (the enum also derives `Serialize` and `Deserialize`; the trait requires both). No declared error:
/// [`NoError`].
pub trait HorsiesError: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Every code of the enum, in variant order.
    const CODES: &'static [&'static str];
    fn code(&self) -> &'static str;
}

/// The error type of a definition that declares no error. An enum with no variants: no value of it exists, so a
/// `Result<T, NoError>` is always `Ok`. It has no codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NoError {}

impl HorsiesError for NoError {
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

/// A retry policy of a task whose error enum is `E`. Chain `.on_error(..)` and/or `.on_built_in(..)` to choose which
/// failures retry.
#[derive(Debug, Clone)]
pub struct Retry<E> {
    policy: crate::registry::RetryPolicy,
    on_errors: Vec<ErrorCode<E>>,
    on_built_in: Vec<BuiltInCode>,
}

impl<E> Retry<E> {
    pub(crate) fn data(&self) -> crate::registry::RetryData {
        crate::registry::RetryData {
            policy: self.policy.clone(),
            on_errors: self.on_errors.iter().map(|code| code.text).collect(),
            on_built_in: self.on_built_in.clone(),
        }
    }
}

impl<E: HorsiesError> Retry<E> {
    /// `max_attempts` 2 to 32,767 (`smallint` storage ceiling) counts every attempt; delay before attempt n is `base` x 2^(n-2), capped at `max_delay`,
    /// varied symmetrically by `±jitter_pct%` (>= 1 s floor).
    pub fn exponential(
        max_attempts: u32,
        base: Duration,
        max_delay: Duration,
        jitter_pct: u32,
    ) -> Retry<E> {
        Retry {
            policy: crate::registry::RetryPolicy::Exponential {
                max_attempts,
                base,
                max_delay,
                jitter_pct,
            },
            on_errors: Vec::new(),
            on_built_in: Vec::new(),
        }
    }
    /// `max_attempts` 2 to 32,767 (`smallint` storage ceiling); the same `delay` (>= 1 s floor) before every retry (no jitter unless `.jitter_pct(..)` is called).
    pub fn fixed(max_attempts: u32, delay: Duration) -> Retry<E> {
        Retry {
            policy: crate::registry::RetryPolicy::Fixed {
                max_attempts,
                delay,
                jitter_pct: 0,
            },
            on_errors: Vec::new(),
            on_built_in: Vec::new(),
        }
    }
    /// No retry: the first failed attempt ends the task run.
    pub fn none() -> Retry<E> {
        Retry {
            policy: crate::registry::RetryPolicy::NoRetry,
            on_errors: Vec::new(),
            on_built_in: Vec::new(),
        }
    }
    /// Symmetric jitter (`±pct%`) applied to retry delays.
    pub fn jitter_pct(mut self, pct: u32) -> Retry<E> {
        match &mut self.policy {
            crate::registry::RetryPolicy::Fixed { jitter_pct, .. }
            | crate::registry::RetryPolicy::Exponential { jitter_pct, .. } => {
                *jitter_pct = pct;
            }
            crate::registry::RetryPolicy::NoRetry => {}
        }
        self
    }
    pub fn on_error(mut self, code: ErrorCode<E>) -> Retry<E> {
        self.on_errors.push(code);
        self
    }
    pub fn on_built_in(mut self, codes: &[BuiltInCode]) -> Retry<E> {
        self.on_built_in.extend_from_slice(codes);
        self
    }
}

/// A duration or a timestamp: a `Duration` or a `DateTime<Utc>`. Each use states what a duration counts from.
pub trait TimeBound: sealed::Sealed {}

impl sealed::Sealed for Duration {
    fn bound(&self) -> Option<crate::registry::Bound> {
        Some(crate::registry::Bound::After(*self))
    }
}
impl TimeBound for Duration {}
impl sealed::Sealed for DateTime<Utc> {
    fn bound(&self) -> Option<crate::registry::Bound> {
        Some(crate::registry::Bound::At(*self))
    }
}
impl TimeBound for DateTime<Utc> {}

/// The latest time at which an attempt may begin. A `Duration` counts from the run's due time.
#[derive(Debug, Clone)]
pub struct Deadline {
    every_attempt: bool,
    start_by: crate::registry::Bound,
}

impl Deadline {
    pub(crate) fn covers_every_attempt(&self) -> bool {
        self.every_attempt
    }
    pub(crate) fn start_by(&self) -> crate::registry::Bound {
        self.start_by
    }
}

/// The bound of a sealed time bound: only `Duration` and `DateTime<Utc>` implement it.
pub(crate) fn bound_of(value: &impl TimeBound) -> crate::registry::Bound {
    match sealed::Sealed::bound(value) {
        Some(bound) => bound,
        None => crate::link::defect(
            "time bound".to_owned(),
            "a time bound that is neither a length nor an instant".to_owned(),
        ),
    }
}

impl Deadline {
    /// Only the first attempt must begin by then.
    pub fn first_attempt(start_by: impl TimeBound) -> Deadline {
        Deadline {
            every_attempt: false,
            start_by: bound_of(&start_by),
        }
    }
    /// Every attempt, retries too, must begin by then.
    pub fn every_attempt(start_by: impl TimeBound) -> Deadline {
        Deadline {
            every_attempt: true,
            start_by: bound_of(&start_by),
        }
    }
}

/// An idempotency key: while the key's run is open, and for `keep` (`>= 0`) after its end — or forever with
/// [`Once::forever`] — the same request gives that run (`replayed`) and another request is refused (`KeyConflict`).
#[derive(Debug, Clone)]
pub struct Once {
    key: String,
    keep: Option<Duration>,
}

impl Once {
    pub(crate) fn key(&self) -> &str {
        &self.key
    }
    pub(crate) fn keep(&self) -> Option<Duration> {
        self.keep
    }
    pub fn new(key: impl Into<String>, keep: Duration) -> Once {
        Once {
            key: key.into(),
            keep: Some(keep),
        }
    }
    /// Keeps the idempotency key indefinitely after the run ends (no expiration).
    pub fn forever(key: impl Into<String>) -> Once {
        Once {
            key: key.into(),
            keep: None,
        }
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
        RunLimit {
            name,
            initial_max_open,
            when_full,
            place_reuse_delay: None,
        }
    }
    pub const fn place_reuse_delay(self, delay: Duration) -> RunLimit {
        RunLimit {
            place_reuse_delay: Some(delay),
            ..self
        }
    }
    pub fn name(&self) -> &'static str {
        self.name
    }
    pub(crate) fn data(&self, scope: crate::registry::ScopeData) -> crate::registry::RunLimitData {
        crate::registry::RunLimitData {
            name: self.name,
            initial_max_open: self.initial_max_open,
            when_full: self.when_full,
            place_reuse_delay: self.place_reuse_delay,
            scope,
        }
    }
    /// The limit applies per text key computed from the run's input in the client when the run is made. `field` names
    /// the top-level input field that `key` reads (1 to 255 bytes); it is part of the limit definition, so the database
    /// stores it and makes the key digest.
    pub fn per_key<In: 'static>(
        self,
        field: &'static str,
        key: impl Fn(&In) -> String + Send + Sync + 'static,
    ) -> KeyedRunLimit<In> {
        let erased: std::sync::Arc<dyn Fn(&dyn std::any::Any) -> Option<String> + Send + Sync> =
            std::sync::Arc::new(move |input: &dyn std::any::Any| {
                input.downcast_ref::<In>().map(&key)
            });
        KeyedRunLimit {
            limit: self,
            scope: crate::registry::ScopeData::InputField {
                field,
                key: crate::registry::KeyFn::Text(erased),
            },
            input: PhantomData,
        }
    }
    /// The limit applies per integer key computed from the run's input in the client when the run is made. `field` is
    /// the same as for `per_key`.
    pub fn per_key_int<In: 'static>(
        self,
        field: &'static str,
        key: impl Fn(&In) -> i64 + Send + Sync + 'static,
    ) -> KeyedRunLimit<In> {
        let erased: std::sync::Arc<dyn Fn(&dyn std::any::Any) -> Option<i64> + Send + Sync> =
            std::sync::Arc::new(move |input: &dyn std::any::Any| {
                input.downcast_ref::<In>().map(&key)
            });
        KeyedRunLimit {
            limit: self,
            scope: crate::registry::ScopeData::InputField {
                field,
                key: crate::registry::KeyFn::Int(erased),
            },
            input: PhantomData,
        }
    }
    /// The limit applies per creating run (top-level, scheduled, and rerun runs with no creating run share `LimitKey::CreatedByNoRun`).
    pub fn per_creating_run<In>(self) -> KeyedRunLimit<In> {
        KeyedRunLimit {
            limit: self,
            scope: crate::registry::ScopeData::CreatingRun,
            input: PhantomData,
        }
    }
}

/// A run limit applied per key (computed from the run's input via `per_key`/`per_key_int`, or keyed by the creating run via `per_creating_run`).
#[derive(Clone)]
pub struct KeyedRunLimit<In> {
    limit: RunLimit,
    scope: crate::registry::ScopeData,
    input: PhantomData<fn(&In)>,
}

impl<In> std::fmt::Debug for KeyedRunLimit<In> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyedRunLimit")
            .field("limit", &self.limit)
            .finish()
    }
}

/// A run limit as a spec takes it: the whole limit or one key per run.
pub trait RunLimitScope<In>: sealed::Sealed {}

impl sealed::Sealed for RunLimit {
    fn run_limit_data(&self) -> Option<crate::registry::RunLimitData> {
        Some(self.data(crate::registry::ScopeData::WholeLimit))
    }
}
impl<In> RunLimitScope<In> for RunLimit {}
impl<In> sealed::Sealed for KeyedRunLimit<In> {
    fn run_limit_data(&self) -> Option<crate::registry::RunLimitData> {
        Some(self.limit.data(self.scope.clone()))
    }
}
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
    pub const fn new(name: &'static str, buffer_limit: u32) -> Signal<P, R> {
        Signal {
            name,
            buffer_limit,
            types: PhantomData,
        }
    }
    pub fn name(&self) -> &'static str {
        self.name
    }
    pub(crate) fn buffer_limit(&self) -> u32 {
        self.buffer_limit
    }
    /// A send of this signal with `payload`.
    pub fn with(&self, payload: P) -> SignalCall<P, R> {
        SignalCall {
            name: self.name,
            payload,
            match_key: None,
            dedup_key: None,
            reply: PhantomData,
        }
    }
    /// A wait member: the next signal of this name sent without a `match_key`.
    pub fn arrival(&self) -> WaitMember<SignalReceived<P, R>>
    where
        P: Value,
    {
        WaitMember::of_signal(self.name, None)
    }
    /// A wait member: the next signal of this name with this match key.
    pub fn arrival_matching(&self, match_key: &str) -> WaitMember<SignalReceived<P, R>>
    where
        P: Value,
    {
        WaitMember::of_signal(self.name, Some(match_key.to_owned()))
    }
}

impl<P, R> Clone for Signal<P, R> {
    fn clone(&self) -> Self {
        *self
    }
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
    pub(crate) fn parts(self) -> (&'static str, P, Option<String>, Option<String>) {
        (self.name, self.payload, self.match_key, self.dedup_key)
    }
    pub fn match_key(mut self, key: impl Into<String>) -> SignalCall<P, R> {
        self.match_key = Some(key.into());
        self
    }
    pub fn dedup_key(mut self, key: impl Into<String>) -> SignalCall<P, R> {
        self.dedup_key = Some(key.into());
        self
    }
}

/// The built-in end request of a durable function run. It is not a [`Signal`], so a graph cannot declare or wait for it.
#[derive(Debug, Clone, Copy)]
pub struct EndRequest;

impl EndRequest {
    pub fn arrival() -> WaitMember<EndRequested> {
        WaitMember::of_end_request()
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

/// A definition as a value, typed by the ref of its runs (`R`): for a key read, a step read, an end hook, `waits_on`
/// and a run list filter. Made by `D::definition()`.
pub struct DefinitionRef<R> {
    name: &'static str,
    version: Option<u16>,
    make_ref: fn(uuid::Uuid, &'static str, u16) -> R,
    runs: PhantomData<fn() -> R>,
}

impl<R> std::fmt::Debug for DefinitionRef<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DefinitionRef")
            .field("name", &self.name)
            .field("version", &self.version)
            .finish()
    }
}

impl<In: Value, T: Value, E: HorsiesError> DefinitionRef<TaskRunRef<In, T, E>> {
    pub(crate) fn of_task(name: &'static str) -> DefinitionRef<TaskRunRef<In, T, E>> {
        fn make<In: Value, T: Value, E: HorsiesError>(
            id: uuid::Uuid,
            name: &'static str,
            _version: u16,
        ) -> TaskRunRef<In, T, E> {
            TaskRunRef::of_parts(
                TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(id)),
                name.to_owned(),
                crate::runs::RefCodec::typed(),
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

impl<In: Value, T: Value, E: HorsiesError> DefinitionRef<WorkflowRunRef<In, T, E>> {
    pub(crate) fn of_workflow(
        name: &'static str,
        version: u16,
    ) -> DefinitionRef<WorkflowRunRef<In, T, E>> {
        fn make<In: Value, T: Value, E: HorsiesError>(
            id: uuid::Uuid,
            name: &'static str,
            version: u16,
        ) -> WorkflowRunRef<In, T, E> {
            WorkflowRunRef::of_parts(
                WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(id)),
                name.to_owned(),
                version,
                crate::runs::RefCodec::typed(),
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

impl<R> DefinitionRef<R> {
    pub(crate) fn name(&self) -> &'static str {
        self.name
    }
    pub(crate) fn version(&self) -> Option<u16> {
        self.version
    }
    pub(crate) fn is_workflow(&self) -> bool {
        self.version.is_some()
    }
    pub(crate) fn make_ref(&self, id: uuid::Uuid) -> R {
        (self.make_ref)(id, self.name, self.version.unwrap_or(0))
    }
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
    fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send;
    /// A call of this task with `input`, for a send, a step or a graph node.
    fn call(input: Self::Input) -> TaskCall<Self::Input, Self::Output, Self::Error> {
        TaskCall::new(Self::NAME, input)
    }
    /// A call of this task with `input` for `run_inline_step`. It has no `deadline` and no `priority`.
    fn inline_call(input: Self::Input) -> InlineStepCall<Self::Input, Self::Output, Self::Error> {
        InlineStepCall::new(Self::NAME, input)
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        TaskRunRef::of_parts(id, Self::NAME.to_owned(), crate::runs::RefCodec::typed())
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
    /// Reads a stored lost reply of a send of this task, typed for `repeat`.
    fn parse_lost_send(
        text: &str,
    ) -> Result<OutcomeUnknown<Sent<TaskRunRef<Self::Input, Self::Output, Self::Error>>>, InvalidCall>
    {
        crate::repair::parse_lost_task_send::<Self::Input, Self::Output, Self::Error>(
            Self::NAME,
            text,
        )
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
        TaskCall::new(Self::NAME, input)
    }
    fn inline_call(input: Self::Input) -> InlineStepCall<Self::Input, Self::Output, Self::Error> {
        InlineStepCall::new(Self::NAME, input)
    }
    fn ref_of(id: TaskRunId) -> TaskRunRef<Self::Input, Self::Output, Self::Error> {
        TaskRunRef::of_parts(id, Self::NAME.to_owned(), crate::runs::RefCodec::typed())
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
    fn parse_lost_send(
        text: &str,
    ) -> Result<OutcomeUnknown<Sent<TaskRunRef<Self::Input, Self::Output, Self::Error>>>, InvalidCall>
    {
        crate::repair::parse_lost_task_send::<Self::Input, Self::Output, Self::Error>(
            Self::NAME,
            text,
        )
    }
}

/// A call of one task with its input and its run options. Only a task's `call` makes it.
#[must_use]
#[derive(Debug)]
pub struct TaskCall<In, T, E> {
    task_name: &'static str,
    input: In,
    /// The input as the JSON the core stores, or the reason it does not encode.
    encoded_input: Result<Vec<u8>, String>,
    options: crate::registry::TaskCallOptions,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In: Serialize, T, E> TaskCall<In, T, E> {
    pub(crate) fn new(task_name: &'static str, input: In) -> TaskCall<In, T, E> {
        let encoded_input = serde_json::to_vec(&input).map_err(|error| error.to_string());
        TaskCall {
            task_name,
            input,
            encoded_input,
            options: crate::registry::TaskCallOptions::default(),
            types: PhantomData,
        }
    }
}

impl<In, T, E> TaskCall<In, T, E> {
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn input(&self) -> &In {
        &self.input
    }
    pub(crate) fn encoded_input(&self) -> &Result<Vec<u8>, String> {
        &self.encoded_input
    }
    pub(crate) fn options(&self) -> &crate::registry::TaskCallOptions {
        &self.options
    }
}

impl<In, T, E> TaskCall<In, T, E> {
    /// The deadline of the task run (no call: no deadline). Refused on schedules (use `Schedule::deadline_after`).
    pub fn deadline(mut self, deadline: Deadline) -> TaskCall<In, T, E> {
        self.options.deadline = Some(deadline);
        self
    }
    /// The run is due after this delay or at this time (no call: due now). Standalone sends only; refused on steps, graph nodes, and schedules.
    pub fn delay(mut self, until: impl TimeBound) -> TaskCall<In, T, E> {
        self.options.delay = Some(bound_of(&until));
        self
    }
    /// The priority of the run, 1 (highest) to 100 (no call: the queue's priority).
    pub fn priority(mut self, priority: u8) -> TaskCall<In, T, E> {
        self.options.priority = Some(priority);
        self
    }
    /// The queue of this send (no call: the task's queue). Standalone sends only; refused on steps, graph nodes, and schedules.
    pub fn queue(mut self, queue: Queue) -> TaskCall<In, T, E> {
        self.options.queue = Some(queue);
        self
    }
    /// The retention of the run (no call: the task's retention). The class must be declared by a registered task definition
    /// (else `DeployError` `RetentionClassNotRegistered`). Standalone sends only; refused on steps, graph nodes, and schedules.
    pub fn retention(mut self, retention: Retention) -> TaskCall<In, T, E> {
        self.options.retention = Some(retention);
        self
    }
}

/// A call of one task as an inline step, with its input. Only `Task::inline_call` and `BlockingTask::inline_call` make
/// it. It has no `deadline` and no `priority` method: an inline step runs in the wake-up's seat, with no queue and no
/// claim wait, so a call that sets either does not compile.
#[must_use]
#[derive(Debug)]
pub struct InlineStepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    encoded_input: Result<Vec<u8>, String>,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In: Serialize, T, E> InlineStepCall<In, T, E> {
    pub(crate) fn new(task_name: &'static str, input: In) -> InlineStepCall<In, T, E> {
        let encoded_input = serde_json::to_vec(&input).map_err(|error| error.to_string());
        InlineStepCall {
            task_name,
            input,
            encoded_input,
            types: PhantomData,
        }
    }
}

impl<In, T, E> InlineStepCall<In, T, E> {
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn encoded_input(&self) -> &Result<Vec<u8>, String> {
        &self.encoded_input
    }
}

/// The spec of a task. 4 required parameters (the name is the trait constant). `B`: the body form.
#[must_use]
#[derive(Debug)]
pub struct TaskDefinitionSpec<D, B = AsyncBody> {
    data: crate::registry::TaskSpecData,
    definition: PhantomData<fn() -> (D, B)>,
}

impl<D, B> TaskDefinitionSpec<D, B> {
    pub(crate) fn into_data(self) -> crate::registry::TaskSpecData {
        self.data
    }

    fn with_data(
        execution: crate::registry::ExecutionData,
        timeout: Duration,
        retry: crate::registry::RetryData,
        retention: Retention,
    ) -> TaskDefinitionSpec<D, B> {
        TaskDefinitionSpec {
            data: crate::registry::TaskSpecData {
                execution,
                timeout,
                retry,
                retention,
                published: Vec::new(),
                run_limit: None,
            },
            definition: PhantomData,
        }
    }

    fn published_name(mut self, name: &'static str) -> TaskDefinitionSpec<D, B> {
        self.data.published.push(name);
        self
    }

    fn limited_by(mut self, limit: &impl sealed::Sealed) -> TaskDefinitionSpec<D, B> {
        self.data.run_limit = limit.run_limit_data();
        self
    }
}

impl<D: Task> TaskDefinitionSpec<D, AsyncBody> {
    pub fn new(
        execution: impl Into<Execution<AsyncBody>>,
        timeout: Duration,
        retry: Retry<D::Error>,
        retention: Retention,
    ) -> Self {
        let execution: Execution<AsyncBody> = execution.into();
        TaskDefinitionSpec::with_data(execution.data(), timeout, retry.data(), retention)
    }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self {
        self.published_name(value.name())
    }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self {
        self.limited_by(&limit)
    }
}

impl<D: BlockingTask> TaskDefinitionSpec<D, BlockingBody> {
    /// The constructor of a blocking task's spec (`new` is the async one).
    pub fn new_blocking(
        execution: impl Into<Execution<BlockingBody>>,
        timeout: Duration,
        retry: Retry<D::Error>,
        retention: Retention,
    ) -> Self {
        let execution: Execution<BlockingBody> = execution.into();
        TaskDefinitionSpec::with_data(execution.data(), timeout, retry.data(), retention)
    }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self {
        self.published_name(value.name())
    }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self {
        self.limited_by(&limit)
    }
}

/// A task whose body reads and writes application tables in the horsies database's step transaction, exactly once
/// (`run_database_step`), when app tables share the horsies database (not a separate `AppDatabase`). Use `tx.connection()`
/// to access the driver connection inside the step transaction.
pub trait DatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self>;
    fn run(
        tx: &mut CallerTransaction<'_>,
        input: Self::Input,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> {
        DatabaseStepCall::new(Self::NAME, input)
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
}

/// A database step task with a blocking `fn` body on the blocking caller transaction (thread or isolated wake-ups).
pub trait BlockingDatabaseStepTask: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    fn spec() -> DatabaseStepTaskDefinitionSpec<Self, BlockingBody>;
    fn run(
        tx: &mut crate::blocking::CallerTransaction<'_>,
        input: Self::Input,
    ) -> Result<Self::Output, Self::Error>;
    fn call(input: Self::Input) -> DatabaseStepCall<Self::Input, Self::Output, Self::Error> {
        DatabaseStepCall::new(Self::NAME, input)
    }
    fn definition() -> DefinitionRef<TaskRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_task(Self::NAME)
    }
}

/// A call of a database step task. Only `DatabaseStepTask::call` and `BlockingDatabaseStepTask::call` make it.
#[must_use]
#[derive(Debug)]
pub struct DatabaseStepCall<In, T, E> {
    task_name: &'static str,
    input: In,
    encoded_input: Result<Vec<u8>, String>,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In: Serialize, T, E> DatabaseStepCall<In, T, E> {
    pub(crate) fn new(task_name: &'static str, input: In) -> DatabaseStepCall<In, T, E> {
        let encoded_input = serde_json::to_vec(&input).map_err(|error| error.to_string());
        DatabaseStepCall {
            task_name,
            input,
            encoded_input,
            types: PhantomData,
        }
    }
}

impl<In, T, E> DatabaseStepCall<In, T, E> {
    pub(crate) fn task_name(&self) -> &'static str {
        self.task_name
    }
    pub(crate) fn encoded_input(&self) -> &Result<Vec<u8>, String> {
        &self.encoded_input
    }
}

/// The spec of a database step task. 1 required parameter (`timeout`, bounded below `wake_up_time_limit` and within the
/// wake-up's remaining time). Retention follows the owning workflow run. `B`: the body form.
#[derive(Debug)]
pub struct DatabaseStepTaskDefinitionSpec<D, B = AsyncBody> {
    data: crate::registry::DatabaseStepSpecData,
    definition: PhantomData<fn() -> (D, B)>,
}

impl<D, B> DatabaseStepTaskDefinitionSpec<D, B> {
    pub(crate) fn into_data(self) -> crate::registry::DatabaseStepSpecData {
        self.data
    }
}

impl<D: DatabaseStepTask> DatabaseStepTaskDefinitionSpec<D, AsyncBody> {
    pub fn new(timeout: Duration) -> Self {
        Self {
            data: crate::registry::DatabaseStepSpecData {
                timeout,
                retry: None,
            },
            definition: PhantomData,
        }
    }
    /// Automatic retry policy (rolls back to a savepoint on declared error or timeout). Default: no retry.
    pub fn retry(mut self, retry: Retry<D::Error>) -> Self {
        self.data.retry = Some(retry.data());
        self
    }
}

impl<D: BlockingDatabaseStepTask> DatabaseStepTaskDefinitionSpec<D, BlockingBody> {
    /// The constructor of a blocking database step task's spec (`new` is the async one).
    pub fn new_blocking(timeout: Duration) -> Self {
        Self {
            data: crate::registry::DatabaseStepSpecData {
                timeout,
                retry: None,
            },
            definition: PhantomData,
        }
    }
    /// Automatic retry policy (rolls back to a savepoint on declared error or timeout). Default: no retry.
    pub fn retry(mut self, retry: Retry<D::Error>) -> Self {
        self.data.retry = Some(retry.data());
        self
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------------------------------------------------

/// A call of one workflow with its input and its run options. Only a workflow's `call` makes it.
#[must_use]
#[derive(Debug)]
pub struct WorkflowCall<In, T, E> {
    workflow_name: &'static str,
    workflow_version: u16,
    input: In,
    /// The input as the JSON the core stores, or the reason it does not encode.
    encoded_input: Result<Vec<u8>, String>,
    options: crate::registry::WorkflowCallOptions,
    types: PhantomData<fn() -> (T, E)>,
}

impl<In: Serialize, T, E> WorkflowCall<In, T, E> {
    pub(crate) fn new(
        workflow_name: &'static str,
        workflow_version: u16,
        input: In,
    ) -> WorkflowCall<In, T, E> {
        let encoded_input = serde_json::to_vec(&input).map_err(|error| error.to_string());
        WorkflowCall {
            workflow_name,
            workflow_version,
            input,
            encoded_input,
            options: crate::registry::WorkflowCallOptions::default(),
            types: PhantomData,
        }
    }
}

impl<In, T, E> WorkflowCall<In, T, E> {
    pub(crate) fn workflow_name(&self) -> &'static str {
        self.workflow_name
    }
    pub(crate) fn workflow_version(&self) -> u16 {
        self.workflow_version
    }
    pub(crate) fn input(&self) -> &In {
        &self.input
    }
    pub(crate) fn encoded_input(&self) -> &Result<Vec<u8>, String> {
        &self.encoded_input
    }
    pub(crate) fn options(&self) -> &crate::registry::WorkflowCallOptions {
        &self.options
    }
}

impl<In, T, E> WorkflowCall<In, T, E> {
    /// The run deadline of this run (no call: the version's deadline). Refused on schedules.
    pub fn deadline(mut self, deadline: Duration) -> WorkflowCall<In, T, E> {
        self.options.deadline = Some(deadline);
        self
    }
    /// The run begins after this delay or at this time (no call: now). Standalone starts only; refused on children, graph nodes, and schedules.
    pub fn delay(mut self, until: impl TimeBound) -> WorkflowCall<In, T, E> {
        self.options.delay = Some(bound_of(&until));
        self
    }
    /// The priority of the run's wake-ups (no call: the queue's priority). Refused on schedules.
    pub fn priority(mut self, priority: u8) -> WorkflowCall<In, T, E> {
        self.options.priority = Some(priority);
        self
    }
    /// The retention of the run (no call: the version's retention). The class must be declared by a registered workflow
    /// definition (else `DeployError` `RetentionClassNotRegistered`). Standalone starts only; refused on children, graph nodes, and schedules.
    pub fn retention(mut self, retention: Retention) -> WorkflowCall<In, T, E> {
        self.options.retention = Some(retention);
        self
    }
}

/// A task or a workflow that starts when a workflow run or step ends, with `RunEndHookInput` or `StepEndHookInput` as
/// its input (checked by the compiler). It runs for every end. A hook that cannot start (depth limit or full `Refuse`
/// run limit) records `WorkflowRunEvent::EndHookNotStarted`; the end of the subject proceeds.
#[derive(Debug)]
pub struct EndHook<I> {
    data: crate::registry::EndHookTargetData,
    input: PhantomData<fn(I)>,
}

impl<I> EndHook<I> {
    pub(crate) fn into_data(self) -> crate::registry::EndHookTargetData {
        self.data
    }

    /// A task end hook. `deadline`: `Some(d)` (`> 0`, no maximum) or `None` (no deadline).
    pub fn task<T, E>(
        target: DefinitionRef<TaskRunRef<I, T, E>>,
        deadline: Option<Duration>,
    ) -> EndHook<I> {
        EndHook {
            data: crate::registry::EndHookTargetData::Task {
                name: target.name(),
                deadline,
            },
            input: PhantomData,
        }
    }
    /// A workflow end hook (bounded by its own workflow deadline; takes no hook deadline).
    pub fn workflow<T, E>(target: DefinitionRef<WorkflowRunRef<I, T, E>>) -> EndHook<I> {
        EndHook {
            data: crate::registry::EndHookTargetData::Workflow {
                name: target.name(),
                version: target.version().unwrap_or(1),
            },
            input: PhantomData,
        }
    }
}

/// A durable function with an `async fn` body (shared async or isolated wake-ups).
pub trait DurableFunction: Sized + Send + Sync + 'static {
    const NAME: &'static str;
    const VERSION: u16;
    type Input: Value;
    type Output: Value;
    type Error: HorsiesError;
    fn spec() -> DurableFunctionDefinitionSpec<Self>;
    fn run(
        ctx: WorkflowContext,
        input: Self::Input,
    ) -> impl Future<Output = WorkflowResult<Self::Output, Self::Error>> + Send;
    fn call(input: Self::Input) -> WorkflowCall<Self::Input, Self::Output, Self::Error> {
        WorkflowCall::new(Self::NAME, Self::VERSION, input)
    }
    fn ref_of(id: WorkflowRunId) -> WorkflowRunRef<Self::Input, Self::Output, Self::Error> {
        WorkflowRunRef::of_parts(
            id,
            Self::NAME.to_owned(),
            Self::VERSION,
            crate::runs::RefCodec::typed(),
        )
    }
    fn definition() -> DefinitionRef<WorkflowRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_workflow(Self::NAME, Self::VERSION)
    }
    fn parse_lost_start(
        text: &str,
    ) -> Result<
        OutcomeUnknown<Started<WorkflowRunRef<Self::Input, Self::Output, Self::Error>>>,
        InvalidCall,
    > {
        crate::repair::parse_lost_workflow_start::<Self::Input, Self::Output, Self::Error>(
            Self::NAME,
            Self::VERSION,
            text,
        )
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
    fn run(
        ctx: blocking::WorkflowContext,
        input: Self::Input,
    ) -> WorkflowResult<Self::Output, Self::Error>;
    fn call(input: Self::Input) -> WorkflowCall<Self::Input, Self::Output, Self::Error> {
        WorkflowCall::new(Self::NAME, Self::VERSION, input)
    }
    fn ref_of(id: WorkflowRunId) -> WorkflowRunRef<Self::Input, Self::Output, Self::Error> {
        WorkflowRunRef::of_parts(
            id,
            Self::NAME.to_owned(),
            Self::VERSION,
            crate::runs::RefCodec::typed(),
        )
    }
    fn definition() -> DefinitionRef<WorkflowRunRef<Self::Input, Self::Output, Self::Error>> {
        DefinitionRef::of_workflow(Self::NAME, Self::VERSION)
    }
    fn parse_lost_start(
        text: &str,
    ) -> Result<
        OutcomeUnknown<Started<WorkflowRunRef<Self::Input, Self::Output, Self::Error>>>,
        InvalidCall,
    > {
        crate::repair::parse_lost_workflow_start::<Self::Input, Self::Output, Self::Error>(
            Self::NAME,
            Self::VERSION,
            text,
        )
    }
}

/// The default maximum number of steps per segment for a durable function.
const DEFAULT_MAX_STEPS_PER_SEGMENT: u32 = 1_000;

/// The spec of a durable function. 3 required parameters (the name and version are trait constants). `deadline`: the
/// run ends `DeadlinePassed` after it (`None`: no deadline). Defaults: `max_steps_per_segment` 1,000.
#[must_use]
#[derive(Debug)]
pub struct DurableFunctionDefinitionSpec<D, B = AsyncBody> {
    data: crate::registry::DurableFunctionSpecData,
    definition: PhantomData<fn() -> (D, B)>,
}

impl<D, B> DurableFunctionDefinitionSpec<D, B> {
    pub(crate) fn into_data(self) -> crate::registry::DurableFunctionSpecData {
        self.data
    }

    fn with_data(
        execution: crate::registry::WorkflowExecutionData,
        deadline: Option<Duration>,
        retention: Retention,
    ) -> Self {
        Self {
            data: crate::registry::DurableFunctionSpecData {
                execution,
                deadline,
                retention,
                signals: Vec::new(),
                published: Vec::new(),
                end_hooks: Vec::new(),
                run_limit: None,
                patches: Vec::new(),
                max_steps_per_segment: DEFAULT_MAX_STEPS_PER_SEGMENT,
                waits_on: Vec::new(),
            },
            definition: PhantomData,
        }
    }

    fn add_signal(mut self, name: &'static str, buffer_limit: u32) -> Self {
        self.data
            .signals
            .push(crate::registry::SignalSpecData { name, buffer_limit });
        self
    }

    fn add_published(mut self, name: &'static str) -> Self {
        self.data.published.push(name);
        self
    }

    fn add_end_hook(mut self, hook: crate::registry::EndHookTargetData) -> Self {
        self.data.end_hooks.push(hook);
        self
    }

    fn set_run_limit(mut self, limit: &impl sealed::Sealed) -> Self {
        self.data.run_limit = limit.run_limit_data();
        self
    }

    fn add_patch(mut self, patch: Patch) -> Self {
        self.data.patches.push(patch.name());
        self
    }

    fn set_max_steps_per_segment(mut self, steps: u32) -> Self {
        self.data.max_steps_per_segment = steps;
        self
    }

    fn add_waits_on<R>(mut self, definition: DefinitionRef<R>) -> Self {
        let target = match definition.version() {
            Some(_) => crate::registry::WaitTargetData::Workflow(definition.name()),
            None => crate::registry::WaitTargetData::Task(definition.name()),
        };
        self.data.waits_on.push(target);
        self
    }
}

impl<D: DurableFunction> DurableFunctionDefinitionSpec<D, AsyncBody> {
    pub fn new(
        execution: impl Into<WorkflowExecution<AsyncBody>>,
        deadline: Option<Duration>,
        retention: Retention,
    ) -> Self {
        let execution: WorkflowExecution<AsyncBody> = execution.into();
        Self::with_data(execution.data(), deadline, retention)
    }
    pub fn signal<P: Value, R: Send + 'static>(self, signal: Signal<P, R>) -> Self {
        self.add_signal(signal.name(), signal.buffer_limit())
    }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self {
        self.add_published(value.name())
    }
    pub fn end_hook(self, hook: EndHook<RunEndHookInput<D::Input, D::Output, D::Error>>) -> Self {
        self.add_end_hook(hook.into_data())
    }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self {
        self.set_run_limit(&limit)
    }
    pub fn patch(self, patch: Patch) -> Self {
        self.add_patch(patch)
    }
    /// Steps per segment before the run must roll over with `new_segment` (default 1,000).
    pub fn max_steps_per_segment(self, steps: u32) -> Self {
        self.set_max_steps_per_segment(steps)
    }
    /// Declares a definition waited on via dynamic dispatch so the run-limit cycle check can verify it.
    pub fn waits_on<R>(self, definition: DefinitionRef<R>) -> Self {
        self.add_waits_on(definition)
    }
}

impl<D: BlockingDurableFunction> DurableFunctionDefinitionSpec<D, BlockingBody> {
    /// The constructor of a blocking durable function's spec (`new` is the async one).
    pub fn new_blocking(
        execution: impl Into<WorkflowExecution<BlockingBody>>,
        deadline: Option<Duration>,
        retention: Retention,
    ) -> Self {
        let execution: WorkflowExecution<BlockingBody> = execution.into();
        Self::with_data(execution.data(), deadline, retention)
    }
    pub fn signal<P: Value, R: Send + 'static>(self, signal: Signal<P, R>) -> Self {
        self.add_signal(signal.name(), signal.buffer_limit())
    }
    pub fn publish<V: Value>(self, value: PublishedValue<V>) -> Self {
        self.add_published(value.name())
    }
    pub fn end_hook(self, hook: EndHook<RunEndHookInput<D::Input, D::Output, D::Error>>) -> Self {
        self.add_end_hook(hook.into_data())
    }
    pub fn run_limit(self, limit: impl RunLimitScope<D::Input>) -> Self {
        self.set_run_limit(&limit)
    }
    pub fn patch(self, patch: Patch) -> Self {
        self.add_patch(patch)
    }
    /// Steps per segment before the run must roll over with `new_segment` (default 1,000).
    pub fn max_steps_per_segment(self, steps: u32) -> Self {
        self.set_max_steps_per_segment(steps)
    }
    /// Declares a definition waited on via dynamic dispatch so the run-limit cycle check can verify it.
    pub fn waits_on<R>(self, definition: DefinitionRef<R>) -> Self {
        self.add_waits_on(definition)
    }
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
    fn call(input: Self::Input) -> WorkflowCall<Self::Input, Self::Output, NoError> {
        WorkflowCall::new(Self::NAME, Self::VERSION, input)
    }
    fn ref_of(id: WorkflowRunId) -> WorkflowRunRef<Self::Input, Self::Output, NoError> {
        WorkflowRunRef::of_parts(
            id,
            Self::NAME.to_owned(),
            Self::VERSION,
            crate::runs::RefCodec::typed(),
        )
    }
    fn definition() -> DefinitionRef<WorkflowRunRef<Self::Input, Self::Output, NoError>> {
        DefinitionRef::of_workflow(Self::NAME, Self::VERSION)
    }
    fn parse_lost_start(
        text: &str,
    ) -> Result<
        OutcomeUnknown<Started<WorkflowRunRef<Self::Input, Self::Output, NoError>>>,
        InvalidCall,
    > {
        crate::repair::parse_lost_workflow_start::<Self::Input, Self::Output, NoError>(
            Self::NAME,
            Self::VERSION,
            text,
        )
    }
}

/// The spec of a graph. 4 required parameters. `check_inputs` (`(first, rest)`, 1 to 100 inputs in all): `horsies check`
/// runs `build` across every input to validate nodes, dependencies, branches, and end joins.
#[must_use]
#[derive(Debug)]
pub struct GraphDefinitionSpec<D> {
    data: crate::registry::GraphSpecData,
    definition: PhantomData<fn() -> D>,
}

impl<D> GraphDefinitionSpec<D> {
    pub(crate) fn into_data(self) -> crate::registry::GraphSpecData {
        self.data
    }
}

impl<D: Graph> GraphDefinitionSpec<D> {
    pub fn new<B>(
        execution: WorkflowExecution<B>,
        deadline: Option<Duration>,
        retention: Retention,
        check_inputs: (D::Input, Vec<D::Input>),
    ) -> Self {
        let mut encoded_inputs = Vec::with_capacity(1 + check_inputs.1.len());
        encoded_inputs.push(serde_json::to_vec(&check_inputs.0).map_err(|e| e.to_string()));
        for item in &check_inputs.1 {
            encoded_inputs.push(serde_json::to_vec(item).map_err(|e| e.to_string()));
        }
        Self {
            data: crate::registry::GraphSpecData {
                execution: execution.data(),
                deadline,
                retention,
                signals: Vec::new(),
                published: Vec::new(),
                end_hooks: Vec::new(),
                run_limit: None,
                waits_on: Vec::new(),
                check_inputs: encoded_inputs,
            },
            definition: PhantomData,
        }
    }
    /// A graph signal takes no reply (`Infallible`).
    pub fn signal<P: Value>(mut self, signal: Signal<P, Infallible>) -> Self {
        self.data.signals.push(crate::registry::SignalSpecData {
            name: signal.name(),
            buffer_limit: signal.buffer_limit(),
        });
        self
    }
    pub fn publish<V: Value>(mut self, value: PublishedValue<V>) -> Self {
        self.data.published.push(value.name());
        self
    }
    pub fn end_hook(
        mut self,
        hook: EndHook<RunEndHookInput<D::Input, D::Output, NoError>>,
    ) -> Self {
        self.data.end_hooks.push(hook.into_data());
        self
    }
    pub fn run_limit(mut self, limit: impl RunLimitScope<D::Input>) -> Self {
        self.data.run_limit = limit.run_limit_data();
        self
    }
    /// Declares a definition waited on by nodes that `horsies check` cannot see statically (run-limit cycle check).
    pub fn waits_on<R>(mut self, definition: DefinitionRef<R>) -> Self {
        let target = match definition.version() {
            Some(_) => crate::registry::WaitTargetData::Workflow(definition.name()),
            None => crate::registry::WaitTargetData::Task(definition.name()),
        };
        self.data.waits_on.push(target);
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
    pattern: crate::registry::PatternData,
}

impl SchedulePattern {
    pub(crate) fn data(&self) -> &crate::registry::PatternData {
        &self.pattern
    }
    /// Fires every day at `hour` (0..=23) and `minute` (0..=59).
    pub fn daily(hour: u8, minute: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: crate::registry::PatternData::daily(hour, minute),
        }
    }
    /// Every `every` (>= 1 second, no maximum), counted from the schedule's first registration.
    pub fn interval(every: Duration) -> SchedulePattern {
        SchedulePattern {
            pattern: crate::registry::PatternData::interval(every),
        }
    }
    /// Fires every hour at `minute` (0..=59) and `second` (0..=59).
    pub fn hourly(minute: u8, second: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: crate::registry::PatternData::hourly(minute, second),
        }
    }
    /// Fires on each weekday in `days` (non-empty) at `hour` (0..=23) and `minute` (0..=59).
    pub fn weekly(days: &[Weekday], hour: u8, minute: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: crate::registry::PatternData::weekly(days, hour, minute),
        }
    }
    /// Fires monthly on `day` (1..=31; shorter months skip nonexistent days) at `hour` (0..=23) and `minute` (0..=59).
    pub fn monthly(day: u8, hour: u8, minute: u8) -> SchedulePattern {
        SchedulePattern {
            pattern: crate::registry::PatternData::monthly(day, hour, minute),
        }
    }
    /// A cron expression; `horsies check` and the call refuse a malformed one.
    pub fn cron(expression: &str) -> SchedulePattern {
        SchedulePattern {
            pattern: crate::registry::PatternData::Document(expression.to_owned()),
        }
    }
    /// The fire times in `[start, end)` in `timezone`, at most `limit` (1 to 10,000). Refuses `InvalidCall` on out-of-range
    /// `limit`, `end < start`, or malformed cron pattern.
    pub fn fire_times(
        &self,
        timezone: Tz,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<DateTime<Utc>>, InvalidCall> {
        let pattern = self.pattern.parse_core(crate::results::CallName::Parse)?;
        horsies_core::definitions::fire_times_between(
            &pattern,
            timezone.name(),
            start,
            end,
            limit as usize,
        )
        .map_err(|error| {
            let field = match &error {
                horsies_core::definitions::FireTimesError::InvalidPattern { .. } => "pattern",
                horsies_core::definitions::FireTimesError::InvalidTimezone(_) => "timezone",
                horsies_core::definitions::FireTimesError::EndBeforeStart { .. }
                | horsies_core::definitions::FireTimesError::AnchorOutOfRange { .. } => "end",
                horsies_core::definitions::FireTimesError::LimitOutOfRange { .. } => "limit",
            };
            crate::wire::invalid_call(
                crate::results::CallName::Parse,
                crate::mirror::invalid_call_code_of_core(error.invalid_call_code()),
                field,
                error.to_string(),
            )
        })
    }
}

/// What a schedule fires: a task call or a workflow call with its stored input. `.delay()` on the target call is
/// refused by `horsies check` / `InvalidCall`.
pub trait ScheduleTarget: sealed::Sealed {}

impl<In, T, E> sealed::Sealed for TaskCall<In, T, E> {
    fn schedule_target(&self) -> Option<crate::registry::ScheduleTargetData> {
        let mut forbidden_options = Vec::new();
        if self.options.delay.is_some() {
            forbidden_options.push("delay");
        }
        if self.options.deadline.is_some() {
            forbidden_options.push("deadline");
        }
        if self.options.priority.is_some() {
            forbidden_options.push("priority");
        }
        if self.options.queue.is_some() {
            forbidden_options.push("queue");
        }
        if self.options.retention.is_some() {
            forbidden_options.push("retention");
        }
        Some(crate::registry::ScheduleTargetData {
            kind: crate::registry::ScheduleTargetKind::Task,
            name: self.task_name,
            workflow_version: None,
            input: self.encoded_input.clone(),
            forbidden_options,
        })
    }
}
impl<In, T, E> ScheduleTarget for TaskCall<In, T, E> {}
impl<In, T, E> sealed::Sealed for WorkflowCall<In, T, E> {
    fn schedule_target(&self) -> Option<crate::registry::ScheduleTargetData> {
        let mut forbidden_options = Vec::new();
        if self.options.delay.is_some() {
            forbidden_options.push("delay");
        }
        if self.options.deadline.is_some() {
            forbidden_options.push("deadline");
        }
        if self.options.priority.is_some() {
            forbidden_options.push("priority");
        }
        if self.options.retention.is_some() {
            forbidden_options.push("retention");
        }
        Some(crate::registry::ScheduleTargetData {
            kind: crate::registry::ScheduleTargetKind::Workflow,
            name: self.workflow_name,
            workflow_version: Some(self.workflow_version),
            input: self.encoded_input.clone(),
            forbidden_options,
        })
    }
}
impl<In, T, E> ScheduleTarget for WorkflowCall<In, T, E> {}

/// A schedule owned by code. `catch_up`: after downtime, how many of the newest missed fire times fire (1 to 2,147,483,647).
/// Retention of the fired runs: the target's retention, or the class that `.retention(..)` names.
#[must_use]
#[derive(Debug)]
pub struct Schedule {
    entry: crate::registry::CodeScheduleEntry,
}

impl Schedule {
    pub fn new(
        name: &'static str,
        target: impl ScheduleTarget,
        pattern: SchedulePattern,
        timezone: Tz,
        catch_up: u32,
    ) -> Schedule {
        let Some(target) = sealed::Sealed::schedule_target(&target) else {
            crate::link::defect(
                "schedule".to_owned(),
                "a schedule target that is neither a task call nor a workflow call".to_owned(),
            )
        };
        Schedule {
            entry: crate::registry::CodeScheduleEntry {
                name,
                target,
                pattern: pattern.data().clone(),
                timezone,
                catch_up,
                retention: None,
                deadline_after: None,
                priority: None,
            },
        }
    }
    pub fn name(&self) -> &'static str {
        self.entry.name
    }
    /// The retention of the fired runs (no call: the target's retention).
    pub fn retention(mut self, retention: Retention) -> Schedule {
        self.entry.retention = Some(retention);
        self
    }
    /// Task targets only: relative attempt deadline (> 0, no maximum). Refused on workflow targets by `horsies check`.
    pub fn deadline_after(mut self, deadline_after: Duration) -> Schedule {
        self.entry.deadline_after = Some(deadline_after);
        self
    }
    /// Task targets only: priority 1 (highest) to 100. Refused on workflow targets by `horsies check`.
    pub fn priority(mut self, priority: u8) -> Schedule {
        self.entry.priority = Some(priority);
        self
    }
    pub(crate) fn into_entry(self) -> crate::registry::CodeScheduleEntry {
        self.entry
    }
}

/// The registry of an app: every task, workflow and code schedule (bounded list sizes; exceeding fails `DefinitionListAboveMaximum`).
pub struct Definitions {
    names: Vec<&'static str>,
    registry: crate::registry::Registry,
}

impl Definitions {
    pub(crate) fn registry(&self) -> &crate::registry::Registry {
        &self.registry
    }
    pub(crate) fn into_registry(self) -> crate::registry::Registry {
        self.registry
    }
    pub fn new() -> Definitions {
        Definitions {
            names: Vec::new(),
            registry: crate::registry::Registry::new(),
        }
    }
    pub fn task<D: Task>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME);
        self.registry.tasks.push(crate::registry::TaskEntry {
            name: D::NAME,
            blocking: false,
            spec: D::spec().into_data(),
            error_codes: <D::Error as HorsiesError>::CODES,
            body: std::sync::Arc::new(crate::bodies::async_task_body::<D>),
            input_type_check: crate::bodies::json_type_check::<D::Input>(),
            outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
        });
        self
    }
    pub fn blocking_task<D: BlockingTask>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME);
        self.registry.tasks.push(crate::registry::TaskEntry {
            name: D::NAME,
            blocking: true,
            spec: D::spec().into_data(),
            error_codes: <D::Error as HorsiesError>::CODES,
            body: std::sync::Arc::new(crate::bodies::blocking_task_body::<D>),
            input_type_check: crate::bodies::json_type_check::<D::Input>(),
            outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
        });
        self
    }
    pub fn database_step_task<D: DatabaseStepTask>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME);
        self.registry
            .database_steps
            .push(crate::registry::DatabaseStepEntry {
                name: D::NAME,
                blocking: false,
                spec: D::spec().into_data(),
                error_codes: <D::Error as HorsiesError>::CODES,
                body: std::sync::Arc::new(crate::bodies::database_step_body::<D>),
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
            });
        self
    }
    pub fn blocking_database_step_task<D: BlockingDatabaseStepTask>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME);
        self.registry
            .database_steps
            .push(crate::registry::DatabaseStepEntry {
                name: D::NAME,
                blocking: true,
                spec: D::spec().into_data(),
                error_codes: <D::Error as HorsiesError>::CODES,
                body: std::sync::Arc::new(crate::bodies::blocking_database_step_body::<D>),
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
            });
        self
    }
    pub fn durable_function<D: DurableFunction>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME);
        self.registry
            .workflows
            .push(crate::registry::WorkflowEntry {
                name: D::NAME,
                version: D::VERSION,
                kind: crate::registry::WorkflowKindEntry::Durable {
                    blocking: false,
                    spec: D::spec().into_data(),
                    error_codes: <D::Error as HorsiesError>::CODES,
                    body: std::sync::Arc::new(crate::bodies::async_durable_body::<D>),
                },
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
            });
        self
    }
    pub fn blocking_durable_function<D: BlockingDurableFunction>(mut self) -> Definitions {
        crate::error_codec::register_error::<D::Error>();
        self.names.push(D::NAME);
        self.registry
            .workflows
            .push(crate::registry::WorkflowEntry {
                name: D::NAME,
                version: D::VERSION,
                kind: crate::registry::WorkflowKindEntry::Durable {
                    blocking: true,
                    spec: D::spec().into_data(),
                    error_codes: <D::Error as HorsiesError>::CODES,
                    body: std::sync::Arc::new(crate::bodies::blocking_durable_body::<D>),
                },
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
            });
        self
    }
    pub fn graph<D: Graph>(mut self) -> Definitions {
        crate::error_codec::register_error::<NoError>();
        self.names.push(D::NAME);
        self.registry
            .workflows
            .push(crate::registry::WorkflowEntry {
                name: D::NAME,
                version: D::VERSION,
                kind: crate::registry::WorkflowKindEntry::Graph {
                    spec: D::spec().into_data(),
                    builder: std::sync::Arc::new(crate::bodies::graph_builder::<D>),
                    build_check: std::sync::Arc::new(crate::graph_build::run_graph_build::<D>),
                },
                input_type_check: crate::bodies::json_type_check::<D::Input>(),
                outcome_type_check: crate::bodies::json_type_check::<D::Output>(),
            });
        self
    }
    pub fn schedule(mut self, schedule: Schedule) -> Definitions {
        self.names.push(schedule.name());
        self.registry.schedules.push(schedule.into_entry());
        self
    }
}

impl std::fmt::Debug for Definitions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Definitions")
            .field("names", &self.names)
            .finish()
    }
}
