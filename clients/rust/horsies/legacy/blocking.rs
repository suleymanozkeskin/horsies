//! The blocking forms: the blocking client and its sub-surfaces, the blocking caller transactions, and the contexts of
//! blocking bodies ([`BlockingTask`](crate::BlockingTask), [`BlockingDurableFunction`](crate::BlockingDurableFunction)).
//!
//! Each blocking type has the same calls, names and results as its async form; a call blocks until its answer. The
//! blocking client runs its own runtime and delegates to the async client.

use std::time::Duration;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::app::{
    BatchError, BatchItem, CallAnswerError, CallerStatementError, ChangeWaitError, CommandError,
    Config, DeferredCall, DrainError, FeedError, FeedReadError, InfrastructureRefusal,
    InvalidConfig, KeyedSendError, LimitKey, LiveCheck, NoWaitCommandError, OperatorCommandError,
    OutputWaitError, PageRequest, ReadRefusal, RecordedCommandError, RepeatError, ReplayReport,
    ReplyWaitError, RequestEndRefusal, RunFilter, RunRef, ScheduleChangeError, ScheduleCreateError,
    ScheduleCreated, ScheduleFireError, SchedulePauseError, ScheduleReadError, SendError,
    ServiceRefusal, SignalError, SignalOrStartError, StateWaitError, StepReadError, StepsReadError,
    TransactionBatchError, TransactionCallError, UnblockRefusal, ValueReadError,
    VersionMoveRefusal, WebUi, WorkerStopped,
};
use crate::context::{
    AttemptPublishError, ChildAtParentEnd, ChildError, FirstOf1, FirstOf2, KeyedRecordedCallError,
    NewSegment, OutputWriteError, Pending, RecordedCallError, RecordedReadRefusal,
    RecordedSignalError, RecordedSignalOrStartError, RunEnd, SignalReceived, SignaledOrStarted,
    StepEndHookInput, StepError, WaitAllMembers, WaitFirstMembers, WaitMember,
};
use crate::definitions::*;
use crate::results::*;
use crate::runs::*;

/// The caller's own blocking driver connection, in an open transaction. Parameters use PostgreSQL `$1, $2, ...` syntax.
pub trait CallerConnection: Send {
    /// Executes a statement and returns the number of rows affected.
    fn execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError>;
    /// Runs a query and returns rows of column text values (`None` for SQL NULL).
    fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError>;
}

struct BlockingConn<'c, C>(&'c mut C);

impl<C: CallerConnection> crate::app::CallerConnection for BlockingConn<'_, C> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        self.0.execute(statement, params)
    }

    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        self.0.query(statement, params)
    }
}

/// What a blocking caller transaction belongs to: a blocking client, or the database step whose transaction it is.
enum TransactionOrigin {
    Client(std::sync::Arc<Shared>),
    Step {
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        requests: crate::step_connection::StepRequests,
        connection: crate::step_connection::StepConnection,
    },
}

impl std::fmt::Debug for TransactionOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransactionOrigin::Client(_) => f.write_str("TransactionOrigin::Client"),
            TransactionOrigin::Step { .. } => f.write_str("TransactionOrigin::Step"),
        }
    }
}

/// Runs the expression `$call` on the async transaction behind `$self`, blocking until it answers. The async
/// transaction wraps the caller's blocking connection (a client transaction), or serves the step's transaction.
macro_rules! with_async_transaction {
    ($self:ident, |$tx:ident| $call:expr) => {
        match &mut $self.origin {
            TransactionOrigin::Client(shared) => {
                let mut conn = BlockingConn($self.connection);
                let mut $tx = shared.client.transaction(&mut conn);
                shared.block($call)
            }
            TransactionOrigin::Step {
                specs,
                requests,
                connection,
            } => {
                let mut $tx = crate::app::CallerTransaction::of_step(
                    std::sync::Arc::clone(specs),
                    requests.clone(),
                    connection,
                );
                block_in_body($call)
            }
        }
    };
}

/// The connection of a blocking database step body: its statements and its caller-transaction calls run on the
/// transaction of the step, which commits or rolls back with the step. Statements take text parameters as in
/// [`crate::StepConnection`].
pub struct StepConnection {
    inner: crate::step_connection::StepConnection,
}

impl std::fmt::Debug for StepConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("blocking::StepConnection")
    }
}

impl StepConnection {
    pub(crate) fn of_requests(requests: crate::step_connection::StepRequests) -> StepConnection {
        StepConnection {
            inner: crate::step_connection::StepConnection::of_requests(requests),
        }
    }
}

impl CallerConnection for StepConnection {
    fn execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError> {
        block_in_body(crate::app::CallerConnection::execute(
            &mut self.inner,
            statement,
            params,
        ))
    }

    fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        block_in_body(crate::app::CallerConnection::query(
            &mut self.inner,
            statement,
            params,
        ))
    }
}

impl<'c> CallerTransaction<'c, StepConnection> {
    /// The transaction of the body of a blocking database step: its calls run on the step's transaction.
    pub(crate) fn of_step(
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        requests: crate::step_connection::StepRequests,
        connection: &'c mut StepConnection,
    ) -> Self {
        CallerTransaction {
            origin: TransactionOrigin::Step {
                specs,
                connection: crate::step_connection::StepConnection::of_requests(requests.clone()),
                requests,
            },
            connection,
        }
    }
}

/// The caller's own transaction on the horsies database (blocking). The same inline/deferred rules as the async form.
#[derive(Debug)]
pub struct CallerTransaction<'c, C: CallerConnection = StepConnection> {
    origin: TransactionOrigin,
    connection: &'c mut C,
}

impl<'c, C: CallerConnection> CallerTransaction<'c, C> {
    /// Mutable access to the underlying driver connection inside this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    pub fn send<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, TransactionCallError> {
        with_async_transaction!(self, |tx| tx.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
        with_async_transaction!(self, |tx| tx.send_keyed(call, key))
    }
    pub fn start<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        with_async_transaction!(self, |tx| tx.start(call))
    }
    pub fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        with_async_transaction!(self, |tx| tx.start_keyed(call, key))
    }
    pub fn signal<In, T, E, P: Value, R: Send + 'static>(
        &mut self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<DeferredCall<SignalSent<R>>, TransactionCallError> {
        with_async_transaction!(self, |tx| tx.signal(run, signal))
    }
    pub fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        DeferredCall<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
        TransactionCallError,
    > {
        with_async_transaction!(self, |tx| tx.signal_or_start(call, key, signal))
    }
    /// Unkeyed rerun of a task or workflow run (written inline on the horsies database).
    pub fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<R::TransactionRerun, R::TransactionRerunError> {
        with_async_transaction!(self, |tx| tx.rerun(source, reason))
    }
    /// Keyed rerun of a task or workflow run (deferred; check outcome with `call_answer`).
    pub fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<DeferredCall<R::Rerun>, TransactionCallError> {
        with_async_transaction!(self, |tx| tx.rerun_keyed(source, key, reason))
    }
    /// Batch of 1 to 1,000 task sends, written inline on the horsies database. A keyed item goes to `send_batch_keyed`.
    pub fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<TaskCall<In, T, E>>,
    ) -> Result<BatchSent<Sent<TaskRunRef<In, T, E>>>, TransactionBatchError> {
        with_async_transaction!(self, |tx| tx.send_batch(items))
    }
    /// Batch of 1 to 1,000 task sends, each with its key (deferred; applied after commit; check with `call_answer`).
    pub fn send_batch_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<DeferredCall<BatchSent<Sent<TaskRunRef<In, T, E>>>>, TransactionBatchError> {
        with_async_transaction!(self, |tx| tx.send_batch_keyed(items))
    }
    pub fn start_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
    ) -> Result<DeferredCall<BatchSent<Started<WorkflowRunRef<In, T, E>>>>, TransactionBatchError>
    {
        with_async_transaction!(self, |tx| tx.start_batch(items))
    }
}

/// The caller's own transaction on a separate `AppDatabase` (`transaction_in`, blocking). Every call returns a [`DeferredCall`].
#[derive(Debug)]
pub struct OutboxTransaction<'c, C: CallerConnection> {
    shared: std::sync::Arc<Shared>,
    app_database: String,
    connection: &'c mut C,
}

impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {
    /// Mutable access to the underlying driver connection inside this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    pub fn send<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Sent<TaskRunRef<In, T, E>>>, TransactionCallError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.send_keyed(call, key))
    }
    pub fn start<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.start(call))
    }
    pub fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<DeferredCall<Started<WorkflowRunRef<In, T, E>>>, TransactionCallError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.start_keyed(call, key))
    }
    pub fn signal<In, T, E, P: Value, R: Send + 'static>(
        &mut self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<DeferredCall<SignalSent<R>>, TransactionCallError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.signal(run, signal))
    }
    pub fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(
        &mut self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        DeferredCall<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
        TransactionCallError,
    > {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.signal_or_start(call, key, signal))
    }
    pub fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<DeferredCall<R::Rerun>, TransactionCallError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.rerun(source, reason))
    }
    pub fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<DeferredCall<R::Rerun>, TransactionCallError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.rerun_keyed(source, key, reason))
    }
    pub fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<BatchItem<TaskCall<In, T, E>>>,
    ) -> Result<DeferredCall<BatchSent<Sent<TaskRunRef<In, T, E>>>>, TransactionBatchError> {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.send_batch(items))
    }
    pub fn start_batch<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
    ) -> Result<DeferredCall<BatchSent<Started<WorkflowRunRef<In, T, E>>>>, TransactionBatchError>
    {
        let mut conn = BlockingConn(self.connection);
        let mut tx = self
            .shared
            .client
            .transaction_in(&mut conn, &self.app_database);
        self.shared.block(tx.start_batch(items))
    }
}

/// Schedules at run time (blocking).
#[derive(Debug)]
pub struct Schedules {
    shared: std::sync::Arc<Shared>,
}

impl Schedules {
    pub fn create(
        &self,
        name: &str,
        target: impl ScheduleTarget,
        pattern: SchedulePattern,
        timezone: Tz,
        catch_up: u32,
        retention: Option<Retention>,
        deadline_after: Option<Duration>,
        priority: Option<u8>,
        reason: &str,
    ) -> Result<ScheduleCreated, ScheduleCreateError> {
        self.shared.block(self.shared.client.schedules().create(
            name,
            target,
            pattern,
            timezone,
            catch_up,
            retention,
            deadline_after,
            priority,
            reason,
        ))
    }
    pub fn change(
        &self,
        name: &str,
        target: impl ScheduleTarget,
        pattern: SchedulePattern,
        timezone: Tz,
        catch_up: u32,
        retention: Option<Retention>,
        deadline_after: Option<Duration>,
        priority: Option<u8>,
        reason: &str,
    ) -> Result<CommandApplied, ScheduleChangeError> {
        self.shared.block(self.shared.client.schedules().change(
            name,
            target,
            pattern,
            timezone,
            catch_up,
            retention,
            deadline_after,
            priority,
            reason,
        ))
    }
    pub fn remove(&self, name: &str, reason: &str) -> Result<CommandApplied, ScheduleChangeError> {
        self.shared
            .block(self.shared.client.schedules().remove(name, reason))
    }
    pub fn pause(&self, name: &str, reason: &str) -> Result<CommandApplied, SchedulePauseError> {
        self.shared
            .block(self.shared.client.schedules().pause(name, reason))
    }
    pub fn resume(&self, name: &str, reason: &str) -> Result<CommandApplied, SchedulePauseError> {
        self.shared
            .block(self.shared.client.schedules().resume(name, reason))
    }
    /// Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run.
    pub fn fire(
        &self,
        name: &str,
        fire_time: DateTime<Utc>,
        reason: &str,
    ) -> Result<FiredRun, ScheduleFireError> {
        self.shared
            .block(self.shared.client.schedules().fire(name, fire_time, reason))
    }
    pub fn state(&self, name: &str) -> Result<ScheduleState, ScheduleReadError> {
        self.shared
            .block(self.shared.client.schedules().state(name))
    }
    pub fn fires(
        &self,
        name: &str,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        page: PageRequest,
    ) -> Result<Page<Fire>, ScheduleReadError> {
        self.shared
            .block(self.shared.client.schedules().fires(name, from, to, page))
    }
}

/// Queues at run time (blocking).
#[derive(Debug)]
pub struct Queues {
    shared: std::sync::Arc<Shared>,
}

impl Queues {
    pub fn state(&self, name: &str) -> Result<QueueState, InfrastructureRefusal> {
        self.shared.block(self.shared.client.queues().state(name))
    }
    pub fn pause(
        &self,
        name: &str,
        reason: &str,
    ) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> {
        self.shared
            .block(self.shared.client.queues().pause(name, reason))
    }
    pub fn resume(
        &self,
        name: &str,
        reason: &str,
    ) -> Result<CommandApplied, OperatorCommandError<CommandApplied>> {
        self.shared
            .block(self.shared.client.queues().resume(name, reason))
    }
}

/// Run limits at run time (blocking).
#[derive(Debug)]
pub struct Limits {
    shared: std::sync::Arc<Shared>,
}

impl Limits {
    pub fn set_max_open(
        &self,
        name: &str,
        max_open: u32,
        reason: &str,
    ) -> Result<MaxOpenChanged, OperatorCommandError<MaxOpenChanged>> {
        self.shared.block(
            self.shared
                .client
                .limits()
                .set_max_open(name, max_open, reason),
        )
    }
    pub fn state(&self, name: &str) -> Result<RunLimitState, InfrastructureRefusal> {
        self.shared.block(self.shared.client.limits().state(name))
    }
    /// Runs holding or waiting for places of `name`, filtered by `key` and optional `role`.
    pub fn list_runs(
        &self,
        name: &str,
        key: LimitKey<'_>,
        role: Option<LimitRole>,
        page: PageRequest,
    ) -> Result<RunPage, InfrastructureRefusal> {
        self.shared
            .block(self.shared.client.limits().list_runs(name, key, role, page))
    }
}

/// The event feed (blocking).
#[derive(Debug)]
pub struct Feed {
    shared: std::sync::Arc<Shared>,
}

impl Feed {
    /// Registers a feed reader (retention keeps unread events up to `max_lag`: >= 1 minute, no maximum).
    pub fn register(
        &self,
        name: &str,
        start: FeedStart,
        max_lag: Duration,
    ) -> Result<FeedReaderRegistered, FeedError> {
        self.shared
            .block(self.shared.client.feed().register(name, start, max_lag))
    }
    pub fn unregister(&self, name: &str) -> Result<FeedReaderRemoved, FeedError> {
        self.shared
            .block(self.shared.client.feed().unregister(name))
    }
    pub fn read(
        &self,
        name: &str,
        after: &FeedPosition,
        max_wait: Duration,
    ) -> Result<FeedRead, FeedReadError> {
        self.shared
            .block(self.shared.client.feed().read(name, after, max_wait))
    }
    pub fn current_position(&self) -> Result<FeedPosition, ServiceRefusal> {
        self.shared
            .block(self.shared.client.feed().current_position())
    }
}

/// Operator, monitoring and deploy calls (blocking).
#[derive(Debug)]
pub struct Ops {
    shared: std::sync::Arc<Shared>,
}

impl Ops {
    pub fn list_runs(
        &self,
        filter: RunFilter,
        page: PageRequest,
    ) -> Result<RunPage, InfrastructureRefusal> {
        self.shared
            .block(self.shared.client.ops().list_runs(filter, page))
    }
    pub fn health(&self) -> Result<HealthReport, ServiceRefusal> {
        self.shared.block(self.shared.client.ops().health())
    }
    /// Asks a worker on any host to drain: it takes no new work and lets running work finish.
    pub fn drain_worker(
        &self,
        worker: &WorkerId,
        reason: &str,
    ) -> Result<CommandApplied, DrainError> {
        self.shared
            .block(self.shared.client.ops().drain_worker(worker, reason))
    }
    pub fn registered_workflow(
        &self,
        name: &str,
        version: Option<u16>,
    ) -> Result<RegisteredWorkflow, InfrastructureRefusal> {
        self.shared
            .block(self.shared.client.ops().registered_workflow(name, version))
    }
    pub fn database_time(&self) -> Result<DateTime<Utc>, ServiceRefusal> {
        self.shared.block(self.shared.client.ops().database_time())
    }
    /// The checks of `horsies check --live`: this build against the live database.
    pub fn check_live(&self) -> Result<LiveCheck, ServiceRefusal> {
        self.shared.block(self.shared.client.ops().check_live())
    }
    /// Runs this build's durable function code against the records of its live runs, with no side effect. `max_runs`: 1 to 1,000,000.
    pub fn replay_test(&self, max_runs: u32) -> Result<ReplayReport, InfrastructureRefusal> {
        self.shared
            .block(self.shared.client.ops().replay_test(max_runs))
    }
    /// Calls `handler` in this worker process for each event that this worker writes (best-effort local telemetry; requires a configured `Worker`).
    pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static) {
        self.shared.client.ops().on_notice(handler);
    }
    pub fn web_ui(&self, allow_commands: bool) -> WebUi {
        self.shared.client.ops().web_ui(allow_commands)
    }
}

/// What the blocking client and its sub-surfaces share: the async client that does the work, and the runtime that a
/// call blocks on.
pub(crate) struct Shared {
    client: crate::app::Client,
    runtime: tokio::runtime::Runtime,
}

impl std::fmt::Debug for Shared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Shared")
    }
}

impl Shared {
    /// Blocks the calling thread until `call` answers. A call from a thread that runs an event loop, from a task child
    /// process or from a host callback is a defect: the guards of the core are read on the calling thread, before the
    /// runtime of the client takes the call.
    fn block<F: std::future::Future>(&self, call: F) -> F::Output {
        use horsies_core::client::{check_call_guards, CallForm, GuardFacts, HostLoopOnThread};
        if let Err(cause) = check_call_guards(
            GuardFacts::of_calling_thread(),
            CallForm::Blocking(HostLoopOnThread::NoLoop),
        ) {
            crate::link::defect("blocking client".to_owned(), cause.text());
        }
        self.runtime.block_on(call)
    }
}

/// The blocking client: the same calls as the async [`crate::Client`], each blocking until its answer.
#[derive(Debug)]
pub struct Client {
    shared: std::sync::Arc<Shared>,
    schedules: Schedules,
    queues: Queues,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

impl Clone for Client {
    fn clone(&self) -> Self {
        let shared = std::sync::Arc::clone(&self.shared);
        Client {
            schedules: Schedules {
                shared: std::sync::Arc::clone(&shared),
            },
            queues: Queues {
                shared: std::sync::Arc::clone(&shared),
            },
            limits: Limits {
                shared: std::sync::Arc::clone(&shared),
            },
            feed: Feed {
                shared: std::sync::Arc::clone(&shared),
            },
            ops: Ops {
                shared: std::sync::Arc::clone(&shared),
            },
            shared,
        }
    }
}

impl Client {
    /// Checks the configuration and the definitions, with no I/O.
    pub fn create(definitions: Definitions, config: Config) -> Result<Client, InvalidConfig> {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(cause) => crate::link::defect(
                "blocking client".to_owned(),
                format!("the runtime of the blocking client does not start: {cause}"),
            ),
        };
        let client = crate::app::Client::create_in_form(
            definitions,
            &config,
            horsies_core::client::CallForm::Async,
        )?;
        let shared = std::sync::Arc::new(Shared { client, runtime });
        Ok(Client {
            schedules: Schedules {
                shared: std::sync::Arc::clone(&shared),
            },
            queues: Queues {
                shared: std::sync::Arc::clone(&shared),
            },
            limits: Limits {
                shared: std::sync::Arc::clone(&shared),
            },
            feed: Feed {
                shared: std::sync::Arc::clone(&shared),
            },
            ops: Ops {
                shared: std::sync::Arc::clone(&shared),
            },
            shared,
        })
    }
    /// Closes the connections of the client.
    pub fn close(self) {
        self.shared
            .runtime
            .block_on(self.shared.client.clone().close());
    }
    pub fn schedules(&self) -> &Schedules {
        &self.schedules
    }
    pub fn queues(&self) -> &Queues {
        &self.queues
    }
    pub fn limits(&self) -> &Limits {
        &self.limits
    }
    pub fn feed(&self) -> &Feed {
        &self.feed
    }
    pub fn ops(&self) -> &Ops {
        &self.ops
    }
    pub fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<Sent<TaskRunRef<In, T, E>>>> {
        self.shared.block(self.shared.client.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedSendError<Sent<TaskRunRef<In, T, E>>>> {
        self.shared.block(self.shared.client.send_keyed(call, key))
    }
    pub fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, SendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        self.shared.block(self.shared.client.start(call))
    }
    pub fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedSendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        self.shared.block(self.shared.client.start_keyed(call, key))
    }
    pub fn send_batch<In: Value, T: Value, E: HorsiesError>(
        &self,
        items: Vec<BatchItem<TaskCall<In, T, E>>>,
    ) -> Result<
        BatchSent<Sent<TaskRunRef<In, T, E>>>,
        BatchError<BatchSent<Sent<TaskRunRef<In, T, E>>>>,
    > {
        self.shared.block(self.shared.client.send_batch(items))
    }
    pub fn start_batch<In: Value, T: Value, E: HorsiesError>(
        &self,
        items: Vec<BatchItem<WorkflowCall<In, T, E>>>,
    ) -> Result<
        BatchSent<Started<WorkflowRunRef<In, T, E>>>,
        BatchError<BatchSent<Started<WorkflowRunRef<In, T, E>>>>,
    > {
        self.shared.block(self.shared.client.start_batch(items))
    }
    pub fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> {
        self.shared.block(self.shared.client.signal(run, signal))
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction.
    pub fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
        SignalOrStartError<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
    > {
        self.shared
            .block(self.shared.client.signal_or_start(call, key, signal))
    }
    pub fn rerun<R: RunRef>(&self, source: &R, reason: &str) -> Result<R::Rerun, R::RerunError> {
        self.shared.block(self.shared.client.rerun(source, reason))
    }
    pub fn rerun_keyed<R: RunRef>(
        &self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<R::Rerun, R::KeyedRerunError> {
        self.shared
            .block(self.shared.client.rerun_keyed(source, key, reason))
    }
    pub fn repeat<S>(&self, lost: OutcomeUnknown<S>) -> Result<Repaired<S>, RepeatError<S>> {
        self.shared.block(self.shared.client.repeat(lost))
    }
    pub fn run_for_key<R>(
        &self,
        definition: DefinitionRef<R>,
        key: &str,
    ) -> Result<Option<KeyedRun<R>>, InfrastructureRefusal> {
        self.shared
            .block(self.shared.client.run_for_key(definition, key))
    }
    /// Wraps the caller's blocking connection to the horsies database, in an open transaction. No I/O.
    pub fn transaction<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
    ) -> CallerTransaction<'c, C> {
        CallerTransaction {
            origin: TransactionOrigin::Client(std::sync::Arc::clone(&self.shared)),
            connection,
        }
    }
    /// Wraps the caller's blocking connection to the separate app database `app_database` (every call is deferred in its outbox). No I/O.
    pub fn transaction_in<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
        app_database: &str,
    ) -> OutboxTransaction<'c, C> {
        OutboxTransaction {
            shared: std::sync::Arc::clone(&self.shared),
            app_database: app_database.to_owned(),
            connection,
        }
    }
    pub fn call_answer<S>(&self, call: &DeferredCall<S>) -> Result<CallAnswer<S>, CallAnswerError> {
        self.shared.block(self.shared.client.call_answer(call))
    }
    pub fn wait<R: RunRef>(&self, run: &R, max_wait: Duration) -> Result<R::Value, R::WaitError> {
        self.shared.block(self.shared.client.wait(run, max_wait))
    }
    pub fn wait_change<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        max_wait: Duration,
    ) -> Result<Seen<WorkflowRunState>, StateWaitError<WorkflowRunStateCode>> {
        self.shared
            .block(self.shared.client.wait_change(run, max_wait))
    }
    pub fn wait_change_after<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<Seen<WorkflowRunState>, ChangeWaitError<WorkflowRunStateCode>> {
        self.shared
            .block(self.shared.client.wait_change_after(run, after, max_wait))
    }
    pub fn wait_published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> Result<Seen<V>, OutputWaitError<R::StateCode>> {
        self.shared
            .block(self.shared.client.wait_published(run, value, max_wait))
    }
    pub fn wait_published_after<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<Seen<V>, ChangeWaitError<R::StateCode, ValueReadError>> {
        self.shared.block(
            self.shared
                .client
                .wait_published_after(run, value, after, max_wait),
        )
    }
    pub fn wait_reply<R: Value>(
        &self,
        sent: &SignalSent<R>,
        max_wait: Duration,
    ) -> Result<R, ReplyWaitError> {
        self.shared
            .block(self.shared.client.wait_reply(sent, max_wait))
    }
    pub fn wait_output<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
        after: Option<OutputPosition>,
        max_wait: Duration,
    ) -> Result<OutputRead, OutputWaitError> {
        self.shared
            .block(self.shared.client.wait_output(run, after, max_wait))
    }
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::State, ReadRefusal> {
        self.shared.block(self.shared.client.state(run))
    }
    pub fn input<R: RunRef>(&self, run: &R) -> Result<R::Input, ValueReadError> {
        self.shared.block(self.shared.client.input(run))
    }
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError> {
        self.shared.block(self.shared.client.published(run, value))
    }
    pub fn attempts<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
    ) -> Result<Vec<AttemptFacts>, ReadRefusal> {
        self.shared.block(self.shared.client.attempts(run))
    }
    pub fn steps<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        page: PageRequest,
    ) -> Result<Page<StepFacts>, StepsReadError> {
        self.shared.block(self.shared.client.steps(run, page))
    }
    pub fn step<In, T, E, R: RunRef>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        step: impl Into<StepAddress>,
        definition: DefinitionRef<R>,
    ) -> Result<StepState<R::StepOutcome>, StepReadError> {
        self.shared
            .block(self.shared.client.step(run, step, definition))
    }
    pub fn end_hooks<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
    ) -> Result<EndHooks, ReadRefusal> {
        self.shared.block(self.shared.client.end_hooks(run))
    }
    pub fn step_end_hooks<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        step: impl Into<StepAddress>,
    ) -> Result<EndHooks, StepReadError<ReadRefusal>> {
        self.shared
            .block(self.shared.client.step_end_hooks(run, step))
    }
    pub fn history<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        page: PageRequest,
    ) -> Result<Page<(DateTime<Utc>, WorkflowRunEvent)>, ReadRefusal> {
        self.shared.block(self.shared.client.history(run, page))
    }
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, R::CancelRefusal>> {
        self.shared
            .block(self.shared.client.cancel(run, how, reason))
    }
    pub fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
        self.shared.block(self.shared.client.pause(run, reason))
    }
    pub fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
        self.shared.block(self.shared.client.resume(run, reason))
    }
    pub fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, UnblockRefusal>> {
        self.shared
            .block(self.shared.client.unblock(run, quarantine, reason))
    }
    /// Ends the workflow run as `Failed` (`FailedByOperator`) and cancels open steps; `running_steps` controls running steps.
    pub fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, CommandError<CommandApplied, CommandNotAllowedInState>> {
        self.shared
            .block(self.shared.client.fail(run, running_steps, reason))
    }
    pub fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, CommandError<EndRequestRecorded, RequestEndRefusal>> {
        self.shared
            .block(self.shared.client.request_end(run, window, reason))
    }
    pub fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, CommandError<VersionMoveRecorded, VersionMoveRefusal>> {
        self.shared
            .block(self.shared.client.move_to_version(run, version, reason))
    }
    /// Registers definitions and runs the worker (and scheduler, when configured) until stop or drain. Refuses `WorkerConfigMissing` if no worker is configured. A start that the deployment cannot give is a `DeployError` whose code names the cause.
    pub fn serve(&self) -> Result<WorkerStopped, InfrastructureRefusal> {
        self.shared.block(self.shared.client.serve())
    }
}

fn block_in_body<F: std::future::Future>(future: F) -> F::Output {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.block_on(future)
    } else {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap_or_else(|err| {
                crate::link::defect(
                    "blocking context".to_owned(),
                    format!("failed to create runtime for blocking context call: {err}"),
                )
            });
        runtime.block_on(future)
    }
}

/// The live output of one attempt of a blocking body.
#[derive(Debug)]
pub struct OutputWriter {
    inner: crate::context::OutputWriter,
}

impl OutputWriter {
    pub fn write(&self, chunk: &[u8]) -> Result<(), OutputWriteError> {
        block_in_body(self.inner.write(chunk))
    }
}

/// The no-wait app of a blocking body.
#[derive(Debug)]
pub struct NoWaitApp {
    inner: crate::context::NoWaitApp,
}

impl NoWaitApp {
    pub fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, SendError<Sent<TaskRunRef<In, T, E>>>> {
        block_in_body(self.inner.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedSendError<Sent<TaskRunRef<In, T, E>>>> {
        block_in_body(self.inner.send_keyed(call, key))
    }
    pub fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, SendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        block_in_body(self.inner.start(call))
    }
    pub fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedSendError<Started<WorkflowRunRef<In, T, E>>>>
    {
        block_in_body(self.inner.start_keyed(call, key))
    }
    pub fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, SignalError<SignalSent<R>>> {
        block_in_body(self.inner.signal(run, signal))
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction.
    pub fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
        SignalOrStartError<SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>>,
    > {
        block_in_body(self.inner.signal_or_start(call, key, signal))
    }
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::State, ReadRefusal> {
        block_in_body(self.inner.state(run))
    }
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError> {
        block_in_body(self.inner.published(run, value))
    }
    pub fn repeat<S>(&self, lost: OutcomeUnknown<S>) -> Result<Repaired<S>, RepeatError<S>> {
        block_in_body(self.inner.repeat(lost))
    }
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, R::CancelRefusal>> {
        block_in_body(self.inner.cancel(run, how, reason))
    }
    pub fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        block_in_body(self.inner.pause(run, reason))
    }
    pub fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        block_in_body(self.inner.resume(run, reason))
    }
    pub fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, UnblockRefusal>> {
        block_in_body(self.inner.unblock(run, quarantine, reason))
    }
    pub fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, NoWaitCommandError<CommandApplied, CommandNotAllowedInState>> {
        block_in_body(self.inner.fail(run, running_steps, reason))
    }
    pub fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, NoWaitCommandError<EndRequestRecorded, RequestEndRefusal>> {
        block_in_body(self.inner.request_end(run, window, reason))
    }
    pub fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, NoWaitCommandError<VersionMoveRecorded, VersionMoveRefusal>>
    {
        block_in_body(self.inner.move_to_version(run, version, reason))
    }
}

/// One attempt of a task run, as its blocking body sees it.
#[derive(Debug)]
pub struct Attempt {
    inner: crate::context::Attempt,
    output: OutputWriter,
    app: NoWaitApp,
}

impl Attempt {
    fn from_async(inner: crate::context::Attempt) -> Attempt {
        let (output, app) = inner.split_blocking_helpers();
        Attempt {
            inner,
            output: OutputWriter { inner: output },
            app: NoWaitApp { inner: app },
        }
    }

    /// The attempt of the body that runs on this task or thread.
    pub(crate) fn of_current_scope(specs: std::sync::Arc<crate::registry::CallSpecs>) -> Attempt {
        Self::from_async(crate::context::Attempt::of_current_scope(specs))
    }

    pub(crate) fn of_stand_in(
        handle: horsies_core::client::AttemptHandle,
        view: &horsies_core::testing::AttemptView,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
    ) -> Attempt {
        Self::from_async(crate::context::Attempt::of_stand_in(handle, view, specs))
    }
}

impl Attempt {
    pub fn output(&self) -> &OutputWriter {
        &self.output
    }
    pub fn operation_key(&self) -> &str {
        self.inner.operation_key()
    }
    pub fn fencing_token(&self) -> u64 {
        self.inner.fencing_token()
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run(&self) -> &TaskRunId {
        self.inner.run()
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        self.inner.number()
    }
    pub fn worker(&self) -> &WorkerId {
        self.inner.worker()
    }
    pub fn origin(&self) -> &Origin {
        self.inner.origin()
    }
    pub fn root_origin(&self) -> &Origin {
        self.inner.root_origin()
    }
    pub fn stop_request(&self) -> Option<StopRequested> {
        self.inner.stop_request()
    }
    pub fn publish<V: Value>(
        &self,
        value: PublishedValue<V>,
        current: V,
    ) -> Result<(), AttemptPublishError> {
        block_in_body(self.inner.publish(value, current))
    }
    /// The latest value published under this name by this task run (from an earlier attempt or earlier in this attempt).
    pub fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError<InfrastructureRefusal>> {
        block_in_body(self.inner.read_published(value))
    }
}

/// The context of a blocking durable function body: the same recorded calls as the async form.
#[derive(Debug)]
pub struct WorkflowContext {
    inner: crate::context::WorkflowContext,
}

impl WorkflowContext {
    pub(crate) fn new(
        handle: horsies_core::host::DurableContextHandle,
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        codec: std::sync::Arc<dyn horsies_core::values::ValueCodec>,
        workflow_name: &'static str,
    ) -> WorkflowContext {
        WorkflowContext {
            inner: crate::context::WorkflowContext::new(
                handle,
                specs,
                codec,
                workflow_name,
                crate::calls_durable::SuspendMode::BlockingUnwind,
            ),
        }
    }

    pub(crate) fn end_run_cancelled_slot(
        &self,
    ) -> std::sync::Arc<std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>>> {
        self.inner.end_run_cancelled_slot()
    }

    pub fn run_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        block_in_body(self.inner.run_step(call))
    }
    pub fn run_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        block_in_body(self.inner.run_step_with_end_hooks(call, hooks))
    }
    pub fn start_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Pending<Result<T, StepError<E>>> {
        block_in_body(self.inner.start_step(call))
    }
    pub fn start_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<Result<T, StepError<E>>> {
        block_in_body(self.inner.start_step_with_end_hooks(call, hooks))
    }
    pub fn run_inline_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        block_in_body(self.inner.run_inline_step(call))
    }
    pub fn run_inline_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        block_in_body(self.inner.run_inline_step_with_end_hooks(call, hooks))
    }
    pub fn run_database_step<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> Result<T, StepError<E>> {
        block_in_body(self.inner.run_database_step(call))
    }
    pub fn run_database_step_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Result<T, StepError<E>> {
        block_in_body(self.inner.run_database_step_with_end_hooks(call, hooks))
    }
    pub fn run_child<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> RunEnd<T, E> {
        block_in_body(self.inner.run_child(call))
    }
    pub fn run_child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> RunEnd<T, E> {
        block_in_body(self.inner.run_child_with_end_hooks(call, hooks))
    }
    pub fn start_child<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        when_parent_ends: ChildAtParentEnd,
    ) -> Pending<RunEnd<T, E>> {
        block_in_body(self.inner.start_child(call, when_parent_ends))
    }
    pub fn start_child_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> Pending<RunEnd<T, E>> {
        block_in_body(
            self.inner
                .start_child_with_end_hooks(call, when_parent_ends, hooks),
        )
    }
    pub fn send<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedCallError> {
        block_in_body(self.inner.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, KeyedRecordedCallError> {
        block_in_body(self.inner.send_keyed(call, key))
    }
    pub fn start<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, RecordedCallError> {
        block_in_body(self.inner.start(call))
    }
    pub fn start_keyed<In: Value, T: Value, E: HorsiesError>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
    ) -> Result<Started<WorkflowRunRef<In, T, E>>, KeyedRecordedCallError> {
        block_in_body(self.inner.start_keyed(call, key))
    }
    pub fn signal<In, T, E, P: Value, R: Send + 'static>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        signal: SignalCall<P, R>,
    ) -> Result<SignalSent<R>, RecordedSignalError> {
        block_in_body(self.inner.signal(run, signal))
    }
    /// Signals the key's open run, or starts a run with the key and the signal, in one transaction. Recorded.
    pub fn signal_or_start<In: Value, T: Value, E: HorsiesError, P: Value, R: Send + 'static>(
        &self,
        call: WorkflowCall<In, T, E>,
        key: Once,
        signal: SignalCall<P, R>,
    ) -> Result<
        SignaledOrStarted<WorkflowRunRef<In, T, E>, SignalSent<R>>,
        RecordedSignalOrStartError,
    > {
        block_in_body(self.inner.signal_or_start(call, key, signal))
    }
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::State, RecordedReadRefusal> {
        block_in_body(self.inner.state(run))
    }
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<Option<V>, ValueReadError<RecordedReadRefusal>> {
        block_in_body(self.inner.published(run, value))
    }
    pub fn publish<V: Value>(
        &self,
        value: PublishedValue<V>,
        current: V,
    ) -> Result<(), InvalidCall> {
        block_in_body(self.inner.publish(value, current))
    }
    pub fn reply<P, R: Value>(
        &self,
        received: &SignalReceived<P, R>,
        value: R,
    ) -> Result<(), SignalAlreadyReplied> {
        block_in_body(self.inner.reply(received, value))
    }
    pub fn wait_first<M: WaitFirstMembers>(&self, members: M, until: impl TimeBound) -> M::Answer {
        block_in_body(self.inner.wait_first(members, until))
    }
    pub fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        block_in_body(self.inner.wait_all(pending))
    }
    pub fn wait_all_until<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> FirstOf1<M::AllAnswers> {
        block_in_body(self.inner.wait_all_until(members, until))
    }
    pub fn wait_all_or_signal<M: WaitFirstMembers, S>(
        &self,
        members: M,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<M::AllAnswers, S> {
        block_in_body(self.inner.wait_all_or_signal(members, early, until))
    }
    pub fn wait_all_list<A>(&self, pending: Vec<Pending<A>>) -> Vec<A> {
        block_in_body(self.inner.wait_all_list(pending))
    }
    pub fn wait_all_list_until<A>(
        &self,
        pending: Vec<Pending<A>>,
        until: impl TimeBound,
    ) -> FirstOf1<Vec<A>> {
        block_in_body(self.inner.wait_all_list_until(pending, until))
    }
    pub fn wait_all_list_or_signal<A, S>(
        &self,
        pending: Vec<Pending<A>>,
        early: WaitMember<S>,
        until: impl TimeBound,
    ) -> FirstOf2<Vec<A>, S> {
        block_in_body(self.inner.wait_all_list_or_signal(pending, early, until))
    }
    pub fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        block_in_body(self.inner.stop_steps(pending));
    }
    pub fn stop_steps_list<A>(&self, items: Vec<Pending<A>>) {
        block_in_body(self.inner.stop_steps_list(items));
    }
    pub fn sleep(&self, until: impl TimeBound) {
        block_in_body(self.inner.sleep(until));
    }
    /// Runs `compute` once and records its value; a replay returns the recorded value. Must not do I/O or call horsies.
    pub fn record<V: Value>(&self, compute: impl FnOnce() -> V + Send) -> Result<V, InvalidCall> {
        block_in_body(self.inner.record(compute))
    }
    pub fn now(&self) -> DateTime<Utc> {
        block_in_body(self.inner.now())
    }
    pub fn new_id(&self) -> uuid::Uuid {
        block_in_body(self.inner.new_id())
    }
    pub fn patch_applies(&self, patch: Patch) -> bool {
        block_in_body(self.inner.patch_applies(patch))
    }
    pub fn segment_steps_left(&self) -> u32 {
        self.inner.segment_steps_left()
    }
    /// Rolls this run over into a fresh segment of blocking durable function `D` with `input`.
    pub fn new_segment<D: BlockingDurableFunction>(
        &self,
        input: D::Input,
    ) -> Result<NewSegment, NewSegmentWithOpenSteps> {
        crate::calls_durable::new_segment(&self.inner.inner, D::NAME, D::VERSION, &input)
    }
    pub fn origin(&self) -> &Origin {
        self.inner.origin()
    }
    pub fn root_origin(&self) -> &Origin {
        self.inner.root_origin()
    }
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<R::CancelRefusal>> {
        block_in_body(self.inner.cancel(run, how, reason))
    }
    pub fn pause<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        block_in_body(self.inner.pause(run, reason))
    }
    pub fn resume<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        block_in_body(self.inner.resume(run, reason))
    }
    pub fn unblock<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<UnblockRefusal>> {
        block_in_body(self.inner.unblock(run, quarantine, reason))
    }
    pub fn fail<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedCommandError<CommandNotAllowedInState>> {
        block_in_body(self.inner.fail(run, running_steps, reason))
    }
    pub fn request_end<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestRecorded, RecordedCommandError<RequestEndRefusal>> {
        block_in_body(self.inner.request_end(run, window, reason))
    }
    pub fn move_to_version<In, T, E>(
        &self,
        run: &WorkflowRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedCommandError<VersionMoveRefusal>> {
        block_in_body(self.inner.move_to_version(run, version, reason))
    }
}
