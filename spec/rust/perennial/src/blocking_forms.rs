//! The blocking forms: the blocking client and its sub-surfaces, the blocking caller transactions, and the contexts
//! of blocking bodies ([`BlockingTask`](crate::BlockingTask), [`BlockingDurableFunction`](crate::BlockingDurableFunction),
//! [`BlockingDatabaseStepTask`](crate::BlockingDatabaseStepTask)).
//!
//! Each blocking type has the same calls, names and outcomes as its async form; a call blocks until its answer. The
//! blocking client runs its own runtime and delegates to the async client. Written by `tools/gen_blocking.py` from the
//! async surfaces.

use std::time::Duration;

use crate::sets::*;
use crate::*;

/// The caller's own blocking driver connection, in an open transaction. Parameters use PostgreSQL `$1, $2, ...`.
///
/// The server reads each parameter text by the type that the statement gives it. It refuses a text that does not fit the
/// type with its SQLSTATE (`22P02` for a text that is no number), and the transaction is then aborted: it can only roll back. The
/// adapter for `sqlx` reads the text before it sends the statement: its failure is [`crate::DriverFailureCause::DriverFailed`],
/// and the transaction goes on. A call of Perennial on the connection that meets such a failure answers
/// `CALLER_DRIVER_FAILED`, and the transaction can only roll back.
pub trait CallerConnection: Send {
    /// Executes a statement and answers the number of rows affected.
    fn execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError>;
    /// Runs a query and answers rows of column text values (`None` for SQL NULL).
    fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError>;
}

/// The connection of a blocking [`CallerTransaction`]: the connection of a driver ([`CallerConnection`]), or the
/// [`StepConnection`] of a database step. Sealed: an application implements `CallerConnection` for its driver.
pub trait TransactionConnection: transaction_connection::Sealed + Send {}

impl<C: CallerConnection> TransactionConnection for C {}
impl TransactionConnection for StepConnection {}

mod transaction_connection {
    pub trait Sealed {}
    impl<C: super::CallerConnection> Sealed for C {}
    impl Sealed for super::StepConnection {}
}

/// The connection of a blocking database step body: its statements and its caller-transaction calls run in the
/// transaction of the step, as [`crate::StepConnection`].
#[derive(Debug)]
pub struct StepConnection {
    _private: (),
}

impl StepConnection {
    /// Runs one statement and answers its rows and the row count of its command.
    pub fn execute(
        &mut self,
        statement: &str,
        params: &[SqlValue],
    ) -> Result<StatementAnswer, DatabaseStatementFailed> {
        unimplemented!("API design crate")
    }
}

/// The caller's own transaction on the Perennial database (blocking), as [`crate::CallerTransaction`]: `now()` writes a call
/// in the transaction, `after_commit()` holds it. No `Drop`.
pub struct CallerTransaction<'c, C: TransactionConnection = StepConnection> {
    connection: &'c mut C,
}

/// The caller's own transaction on a separate app database (blocking), as [`crate::OutboxTransaction`]: it has only
/// `after_commit()`.
pub struct OutboxTransaction<'c, C: CallerConnection> {
    connection: &'c mut C,
}

/// `tx.now()` (blocking): the calls that are written in the transaction, as [`crate::CallsNow`].
pub struct CallsNow<'t, C: TransactionConnection = StepConnection> {
    connection: &'t mut C,
}

/// `tx.after_commit()` (blocking): the held calls, as [`crate::CallsAfterCommit`].
pub struct CallsAfterCommit<'t, C: TransactionConnection = StepConnection> {
    connection: &'t mut C,
}

/// `tx.after_commit()` of a transaction on an app database (blocking), as [`crate::OutboxCallsAfterCommit`].
pub struct OutboxCallsAfterCommit<'t, C: CallerConnection> {
    connection: &'t mut C,
}

/// Schedules at run time (blocking).
#[derive(Debug)]
pub struct Schedules {
    client: (),
}

/// Queues at run time (blocking).
#[derive(Debug)]
pub struct Queues {
    client: (),
}

/// Where the attempts of a task run (blocking).
#[derive(Debug)]
pub struct Tasks {
    client: (),
}

/// Run limits at run time (blocking).
#[derive(Debug)]
pub struct Limits {
    client: (),
}

/// The event feed (blocking).
#[derive(Debug)]
pub struct Feed {
    client: (),
}

/// Operator, monitoring and deploy calls (blocking).
#[derive(Debug)]
pub struct Ops {
    client: (),
}

/// The blocking client: the same calls as the async [`crate::Client`], each blocking until its answer.
#[derive(Debug)]
pub struct Client {
    schedules: Schedules,
    queues: Queues,
    tasks: Tasks,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

/// The live output of one attempt of a blocking body.
#[derive(Debug)]
pub struct OutputWriter {
    attempt: u32,
}

/// The no-wait app of a blocking task body.
#[derive(Debug)]
pub struct NoWaitApp {
    attempt: u32,
}

/// One attempt of a task run, as its blocking body sees it.
#[derive(Debug)]
pub struct Attempt {
    output: OutputWriter,
    app: NoWaitApp,
}

/// The context of a blocking durable body: the same recorded calls as the async form.
#[derive(Debug)]
pub struct WorkflowContext {
    run: u32,
}

/// The wait of a blocking durable body with the option [`Unfinished`](crate::Unfinished):
/// `ctx.unfinished(Unfinished::Stop).wait(member, until)`.
#[derive(Debug)]
#[must_use = "the option belongs to the wait that comes after it"]
pub struct UnfinishedWait<'c> {
    _context: std::marker::PhantomData<&'c WorkflowContext>,
}

impl<'c, C: TransactionConnection> CallerTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    /// The calls that are written in this transaction: `send`, `start`, `send_batch`, `start_batch` and `rerun`.
    pub fn now(&mut self) -> CallsNow<'_, C> {
        unimplemented!("API design crate")
    }
    /// The calls that Perennial applies after this transaction commits: every keyed call and every signal.
    pub fn after_commit(&mut self) -> CallsAfterCommit<'_, C> {
        unimplemented!("API design crate")
    }
}

impl<'t, C: TransactionConnection> CallsNow<'t, C> {
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SentOnCommit<TaskRunRef<In, T, E>>, TxSendReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed sends.
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<BatchSentOnCommit<TaskRunRef<In, T, E>>, TxBatchSendReason> {
        unimplemented!("API design crate")
    }
    pub fn start<S: StartCall>(
        &mut self,
        call: S,
    ) -> Result<StartedOnCommit<S::Run>, TxStartReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed starts.
    pub fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<BatchStartedOnCommit<S::Run>, TxBatchStartReason> {
        unimplemented!("API design crate")
    }
    pub fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunOnCommit<R>, R::TransactionRerunReason> {
        unimplemented!("API design crate")
    }
}

impl<'t, C: TransactionConnection> CallsAfterCommit<'t, C> {
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<
        SendHeld<TaskRunRef<In, T, E>, HeldKeyedSend<TaskRunRef<In, T, E>>>,
        TxKeyedSendReason,
    > {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 keyed sends.
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        TxKeyedBatchSendReason,
    > {
        unimplemented!("API design crate")
    }
    pub fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, TxKeyedStartReason> {
        unimplemented!("API design crate")
    }
    pub fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, TxBatchStartReason> {
        unimplemented!("API design crate")
    }
    /// The signal finds its run at the apply, so a signal to a run that this transaction starts arrives after
    /// the commit.
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, TxSignalReason> {
        unimplemented!("API design crate")
    }
    /// Held: signals the key's open run, or starts a run with the key and the signal when the key names no run, after
    /// the commit. The dedup key is optional here: the commit decides whether the call exists, and `app.held_answer`
    /// reads it.
    pub fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalOrStartHeld<S::Run, R>, TxSignalOrStartReason> {
        unimplemented!("API design crate")
    }
    pub fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, TxKeyedRerunReason> {
        unimplemented!("API design crate")
    }
}

impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection
    }
    /// The calls that Perennial applies after this transaction commits.
    pub fn after_commit(&mut self) -> OutboxCallsAfterCommit<'_, C> {
        unimplemented!("API design crate")
    }
}

impl<'t, C: CallerConnection> OutboxCallsAfterCommit<'t, C> {
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>, HeldKeyedSend<TaskRunRef<In, T, E>>>, OutboxCallReason>
    {
        unimplemented!("API design crate")
    }
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<SendBatchHeld<TaskRunRef<In, T, E>>, OutboxBatchReason> {
        unimplemented!("API design crate")
    }
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        OutboxBatchReason,
    > {
        unimplemented!("API design crate")
    }
    pub fn start<S: StartCall>(&mut self, call: S) -> Result<StartHeld<S::Run>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<StartBatchHeld<S::Run>, OutboxBatchReason> {
        unimplemented!("API design crate")
    }
    pub fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, OutboxBatchReason> {
        unimplemented!("API design crate")
    }
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    /// Held: signals the key's open run, or starts a run with the key and the signal when the key names no run, after
    /// the commit. The dedup key is optional here: the commit decides whether the call exists, and `app.held_answer`
    /// reads it.
    pub fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalOrStartHeld<S::Run, R>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunHeld<R>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
    pub fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, OutboxCallReason> {
        unimplemented!("API design crate")
    }
}

impl Schedules {
    /// Creates a schedule that data owns. The schedule value is the same as a code schedule.
    pub fn create(&self, schedule: Schedule, reason: &str) -> ScheduleCreateOutcome {
        unimplemented!("API design crate")
    }
    /// Changes a schedule that data owns to `schedule` (found by its name).
    // `change` takes the same `Schedule` value as `create` (not one argument per field).
    pub fn change(
        &self,
        schedule: Schedule,
        reason: &str,
    ) -> ScheduleChangeOutcome<ScheduleChangeReason> {
        unimplemented!("API design crate")
    }
    pub fn remove(&self, name: &str, reason: &str) -> ScheduleChangeOutcome<ScheduleRemoveReason> {
        unimplemented!("API design crate")
    }
    /// Pauses the schedule: it fires no run until `resume`.
    pub fn pause(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        unimplemented!("API design crate")
    }
    /// Resumes a paused schedule. The fire times that passed during the pause follow the schedule's `catch_up`: the
    /// newest `catch_up` of them fire once each, oldest first; the older ones are skipped and counted
    /// (`skipped_before` of the next fire).
    pub fn resume(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        unimplemented!("API design crate")
    }
    /// Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run.
    pub fn fire(&self, name: &str, fire_time: Timestamp, reason: &str) -> ScheduleFireOutcome {
        unimplemented!("API design crate")
    }
    pub fn state(&self, name: &str) -> Result<ScheduleState, ScheduleReadReason> {
        unimplemented!("API design crate")
    }
    /// The fire history of a schedule, bounded to `[from, to]` when given.
    pub fn fires(
        &self,
        name: &str,
        from: Option<Timestamp>,
        to: Option<Timestamp>,
        page: PageRequest,
    ) -> Result<Page<Fire>, ScheduleFiresReadReason> {
        unimplemented!("API design crate")
    }
}

impl Queues {
    pub fn state(&self, name: &str) -> Result<QueueState, QueueReadReason> {
        unimplemented!("API design crate")
    }
    pub fn pause(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        unimplemented!("API design crate")
    }
    pub fn resume(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        unimplemented!("API design crate")
    }
}

impl Tasks {
    /// Where the attempts of the task run.
    pub fn state(&self, name: &str) -> Result<TaskState, TaskStateReadReason> {
        unimplemented!("API design crate")
    }
    /// Every new attempt of the task runs alone in an isolated child process, until `share_again`. Attempts that run now
    /// go on where they are.
    pub fn run_alone(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        unimplemented!("API design crate")
    }
    /// The attempts of the task share a process again, and nothing is known against it. For use after a repair.
    pub fn share_again(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        unimplemented!("API design crate")
    }
}

impl Limits {
    pub fn set_max_open(&self, name: &str, max_open: u32, reason: &str) -> LimitSetMaxOpenOutcome {
        unimplemented!("API design crate")
    }
    pub fn state(&self, name: &str) -> Result<RunLimitState, LimitReadReason> {
        unimplemented!("API design crate")
    }
    /// The runs that hold or wait for places of `name`, by `key`, and by `role` (`None`: both roles). A key of the
    /// wrong kind for the limit gives `InvalidCall` (`RunLimitHasNoKeyField`, `RunLimitNotKeyedByCreatingRun`).
    pub fn list_runs(
        &self,
        name: &str,
        key: LimitKey<'_>,
        role: Option<LimitRole>,
        page: PageRequest,
    ) -> Result<RunPage, LimitRunsReadReason> {
        unimplemented!("API design crate")
    }
}

impl Feed {
    /// Registers a feed reader. A `FeedStart::After` position is exclusive. Retention keeps unread events up to
    /// `max_lag` (1 minute or more, no maximum); after that `acknowledge_and_read` can answer `FeedGap`.
    pub fn register(&self, name: &str, start: FeedStart, max_lag: Duration) -> FeedRegisterOutcome {
        unimplemented!("API design crate")
    }
    pub fn unregister(&self, name: &str) -> FeedUnregisterOutcome {
        unimplemented!("API design crate")
    }
    /// Acknowledges the events up to `acknowledge_to`, then reads at most 1,000 events after it, in feed order.
    /// Retention may drop every event up to `acknowledge_to`: pass only the position of the last event that you
    /// processed. Every event has its own position: a reader that saves the position of an event and crashes passes it as `acknowledge_to` and goes
    /// on at the next event, with no event lost or repeated.
    /// `max_wait`: 0 or above, no maximum. Zero gives what is there now.
    pub fn acknowledge_and_read(
        &self,
        name: &str,
        acknowledge_to: &FeedPosition,
        max_wait: Duration,
    ) -> FeedReadOutcome {
        unimplemented!("API design crate")
    }
    pub fn current_position(&self) -> Result<FeedPosition, OpsReadReason> {
        unimplemented!("API design crate")
    }
}

impl Ops {
    pub fn list_runs(
        &self,
        filter: impl Into<RunFilter>,
        page: PageRequest,
    ) -> Result<RunPage, ListRunsReason> {
        unimplemented!("API design crate")
    }
    /// The health checks of the cluster and the live worker snapshots.
    pub fn health(&self) -> Result<HealthReport, OpsReadReason> {
        unimplemented!("API design crate")
    }
    /// Asks a worker on any host to drain: it takes no new work and lets running work finish.
    pub fn drain_worker(
        &self,
        worker: &WorkerId,
        reason: &str,
    ) -> CommandOutcome<WorkerDrainReason> {
        unimplemented!("API design crate")
    }
    /// The registered versions of workflow `name` (every version when `version` is `None`).
    pub fn registered_workflow(
        &self,
        name: &str,
        version: Option<u16>,
    ) -> Result<RegisteredWorkflow, RegisteredWorkflowReason> {
        unimplemented!("API design crate")
    }
    pub fn database_time(&self) -> Result<Timestamp, OpsReadReason> {
        unimplemented!("API design crate")
    }
    /// The checks of `perennial check --live`: this build against the live database.
    pub fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
        unimplemented!("API design crate")
    }
    /// Installs the outbox table and its queue index in the separate app database `database` (idempotent; one
    /// transaction). The schema must exist. The answer is `OutboxInstalled`, `OutboxAlreadyCurrent` or
    /// `OutboxNotInstalled(reason)`.
    pub fn install_outbox(&self, database: &str) -> OutboxInstallOutcome {
        unimplemented!("API design crate")
    }
    /// Runs this build's durable-function code against the records of its open runs, with no side effect.
    /// `max_runs`: 1 to 1,000,000.
    pub fn replay_test(&self, max_runs: u32) -> Result<ReplayAnswer, ReplayTestReason> {
        unimplemented!("API design crate")
    }
    /// Calls `handler` in the handler child process of this worker (a child that the worker starts from this same
    /// binary) for each event that this worker writes (local telemetry; use `feed` for durable reads). At most 32
    /// handlers; a call with no `Worker`, after `serve()` started, or past the 32nd handler is a defect (a panic with
    /// `PerennialDefect`).
    pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static) {
        unimplemented!("API design crate")
    }
    /// The monitoring web UI. `access` says who reaches it. `allow_commands` false: read only, whatever `access` grants. Its
    /// other options are builders of [`WebUi`].
    pub fn web_ui(&self, access: WebAccess, allow_commands: bool) -> WebUi {
        unimplemented!("API design crate")
    }
}

impl Client {
    /// Checks the configuration and the definitions, with no I/O. It reads no file (`DatabaseConnectionSettingsUnreadable`
    /// shows at the first connect).
    ///
    /// A worker starts this program again for each child process, so `create` runs there too. In a child it registers an
    /// exit handler: a child that ends after its first `create` and before it serves tells its worker the problems of the
    /// refused `create`, the last panic, or that the program ended. An end by a signal, by `abort` or by `_exit`, or
    /// before the first `create`, gives the worker the exit status only.
    pub fn create(definitions: Definitions, config: Config) -> Result<Client, InvalidConfig> {
        unimplemented!("API design crate")
    }
    /// Closes the connections of the client. Takes `&self`, so a client held by reference (a `static` or an `Arc`) can
    /// close. It waits up to 5 seconds for the calls in flight that write. A call after it is a defect, and a call that
    /// is still in flight then can be one. There is no close on drop (a drop cannot wait for I/O).
    /// When the only caller drops the future, the close rests: the next close of a client that shares the connections
    /// goes on with it, and the drop of the last such client closes the connections with no wait for the writes.
    /// A worker of the client that still drains has connections of its own: the calls of its running attempts go on.
    pub fn close(&self) -> CloseOutcome {
        unimplemented!("API design crate")
    }
    /// The same client with another `give_up_after`: how long its calls repeat a lost or failed database call (zero is
    /// one try). It shares the connections.
    ///
    /// It does not limit the whole call. A try that has started is not cut, and each of its steps can take 30 seconds,
    /// or `acquire_timeout` when that is longer, for its wait for a connection and its statements together, and then 10
    /// seconds for the cancel of a statement.
    // The Rust form of the per-call `give_up_after` of the model (Rust has no keyword arguments).
    /// Refused as `Config::give_up_after` is by `create`: a bound with a part below a microsecond
    /// (`DURATION_NOT_WHOLE_MICROSECONDS`), and a bound above `u64::MAX` microseconds (`VALUE_OUT_OF_BOUND`).
    pub fn with_give_up_after(&self, bound: Duration) -> Result<Client, InvalidConfig> {
        unimplemented!("API design crate")
    }
    pub fn schedules(&self) -> &Schedules {
        &self.schedules
    }
    pub fn queues(&self) -> &Queues {
        &self.queues
    }
    pub fn tasks(&self) -> &Tasks {
        &self.tasks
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
    /// Sends one task run.
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> SendOutcome<TaskRunRef<In, T, E>> {
        unimplemented!("API design crate")
    }
    /// Sends one task run guarded by an idempotency key.
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>> {
        unimplemented!("API design crate")
    }
    /// Sends 1 to 1,000 unkeyed task runs of one task in one transaction. A keyed item goes to `send_batch_keyed`.
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>> {
        unimplemented!("API design crate")
    }
    /// Sends 1 to 1,000 keyed task runs of one task in one transaction.
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>> {
        unimplemented!("API design crate")
    }
    /// Starts one workflow run (a durable function or a graph).
    pub fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts one workflow run guarded by an idempotency key.
    pub fn start_keyed<S: StartCall>(&self, call: S, key: Once) -> KeyedStartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts 1 to 1,000 unkeyed runs of one workflow in one transaction.
    pub fn start_batch<S: StartCall>(&self, calls: Vec<S>) -> BatchStartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts 1 to 1,000 keyed runs of one workflow in one transaction.
    pub fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> KeyedBatchStartOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> K::Outcome<R, SignalReason> {
        unimplemented!("API design crate")
    }
    /// Signals the key's open run, or starts a run with the key and the signal when the key names no run, in one
    /// transaction. After a lost reply, `repeat` repairs a call whose signal has no dedup key; with one, the same call
    /// again does.
    pub fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> SignalOrStartOutcome<S::Run, R, SignalOrStartReason, LostReply<K>> {
        unimplemented!("API design crate")
    }
    /// Starts a new run from the input of a failed, cancelled or deadline-passed run (`Origin::RerunOf`).
    pub fn rerun<R: RunRef>(&self, source: &R, reason: &str) -> RerunOutcome<R, R::RerunReason> {
        unimplemented!("API design crate")
    }
    pub fn rerun_keyed<R: RunRef>(
        &self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> KeyedRerunOutcome<R, R::KeyedRerunReason> {
        unimplemented!("API design crate")
    }
    /// Repairs a lost write, with the same run id: it answers the first call if it committed, else it makes the same
    /// request now. The same call again repairs a lost write with a key too, and its repeat can name the run of another
    /// call.
    pub fn repeat<M: Repeatable>(&self, maybe: M) -> M::Outcome {
        unimplemented!("API design crate")
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<EncodedWorkflowRunRef, WorkflowRunReadReason> {
        unimplemented!("API design crate")
    }
    /// The run that an idempotency key of `definition` names now.
    pub fn run_for_key<R>(
        &self,
        definition: DefinitionRef<R>,
        key: &str,
    ) -> Result<RunForKeyAnswer<R>, RunForKeyReason> {
        unimplemented!("API design crate")
    }
    /// Wraps the caller's connection to the Perennial database, in an open transaction. No I/O.
    pub fn transaction<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
    ) -> CallerTransaction<'c, C> {
        unimplemented!("API design crate")
    }
    /// Wraps the caller's connection to the separate app database `app_database` (every call is held in its outbox).
    /// No I/O.
    pub fn transaction_in<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
        app_database: &str,
    ) -> OutboxTransaction<'c, C> {
        unimplemented!("API design crate")
    }
    /// Reads the answer of the apply of a held call (`held.call`).
    pub fn held_answer<D: HeldCall>(
        &self,
        call: &D,
    ) -> Result<HeldAnswer<D::ApplyOutcome>, HeldAnswerReadReason> {
        unimplemented!("API design crate")
    }
    /// Waits until the run ends, up to `max_wait`. A pause is not an end.
    pub fn wait<R: RunRef>(
        &self,
        run: &R,
        max_wait: Duration,
    ) -> Result<WaitAnswer<R::Output, R::StateCode>, WaitError<R::Error, R::EndReason>> {
        unimplemented!("API design crate")
    }
    /// Answers a workflow run's state at once, with its change token (for a later `wait_change_after`). A task run
    /// has no state wait: wait for its end, a published value or its output.
    pub fn wait_change<W: WorkflowRef>(
        &self,
        run: &W,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, ChangeWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits up to `max_wait` for the next state change of a workflow run after `after`.
    pub fn wait_change_after<W: WorkflowRef>(
        &self,
        run: &W,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, TokenChangeWaitReason> {
        unimplemented!("API design crate")
    }
    /// Answers the latest published value at once if one exists, else waits up to `max_wait` for the first one.
    pub fn wait_published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, PublishedWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits up to `max_wait` for the next published value after `after`.
    pub fn wait_published_after<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, TokenPublishedWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits up to `max_wait` for the reply to a signal whose reply type crosses the wire.
    pub fn wait_reply<R: Value>(
        &self,
        signaled: &Signaled<R>,
        max_wait: Duration,
    ) -> Result<ReplyWaitAnswer<R>, ReplyWaitReason> {
        unimplemented!("API design crate")
    }
    /// Waits for live output chunks after `after` (`None`: chunk 1 of the newest attempt). Chunk numbers start again
    /// at 1 in every attempt; a position of an earlier attempt starts the newest attempt at chunk 1.
    pub fn wait_output<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
        after: Option<OutputPosition>,
        max_wait: Duration,
    ) -> Result<OutputWaitAnswer, OutputWaitReason> {
        unimplemented!("API design crate")
    }
    /// Reads the state of a run. One failed fact: `Err(reason)`.
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        unimplemented!("API design crate")
    }
    pub fn input<R: RunRef>(&self, run: &R) -> Result<R::Input, InputReadReason> {
        unimplemented!("API design crate")
    }
    /// Reads the latest value that the run published under this name.
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        unimplemented!("API design crate")
    }
    /// The attempts of a task run, in attempt order.
    pub fn attempts<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
    ) -> Result<Vec<AttemptFacts>, ReadReason> {
        unimplemented!("API design crate")
    }
    pub fn steps<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<StepFacts>, W::StepsReadReason> {
        unimplemented!("API design crate")
    }
    /// One step read with the definition that it runs, or one signal wait node of a graph read with the signal that it
    /// waits for. A step of another definition: `InvalidCall` (`StepOfAnotherDefinition`).
    pub fn step<W: WorkflowRef, D: StepReadDefinition<W>>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
        definition: D,
    ) -> Result<StepState<D::Outcome>, W::StepReadReason> {
        unimplemented!("API design crate")
    }
    /// The runs that the run end hooks started.
    pub fn end_hooks<W: WorkflowRef>(&self, run: &W) -> Result<EndHooksReadAnswer, ReadReason> {
        unimplemented!("API design crate")
    }
    /// The runs that the end hooks of one step started (`step`: a 1-based step number or a node id).
    pub fn step_end_hooks<W: WorkflowRef>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
    ) -> Result<EndHooksReadAnswer, W::StepEndHooksReadReason> {
        unimplemented!("API design crate")
    }
    /// The run's events with their times, in order (the feed gives positions; a history row has none).
    pub fn history<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<HistoryRow>, PageReadReason> {
        unimplemented!("API design crate")
    }
    /// Cancels a run. A workflow run cancels its open steps and child runs. A cancel of a run quarantined while
    /// ending lifts the quarantine and keeps the run's intended end.
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::CancelReason> {
        unimplemented!("API design crate")
    }
    pub fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Lets a quarantined run go on after its cause is fixed; `quarantine` names the quarantine that the fix answers.
    pub fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<UnblockReason> {
        unimplemented!("API design crate")
    }
    /// Ends the workflow run as failed (`FailedByOperator`) and cancels its open steps.
    pub fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Asks a durable-function run to end (`window` above 0): its code decides; after `window` it ends cancelled. It
    /// takes only a `DurableRunRef`, so a graph run here fails the build.
    pub fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<RequestEndReason> {
        unimplemented!("API design crate")
    }
    /// Moves an open durable-function run to `version` (checked by replay); a refused move leaves the run unchanged.
    pub fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<VersionMoveReason> {
        unimplemented!("API design crate")
    }
    /// Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or a
    /// drain request. No worker configured: `InvalidCall` (`WorkerConfigMissing`). A worker that runs when a
    /// migration commits whose oldest served schema version is above this build stops at once and gives `DeployError`
    /// `DatabaseSchemaNewerThanClient` with `ReasonTarget::SchemaVersions`.
    pub fn serve(&self) -> Result<WorkerStopped, ServeReason> {
        unimplemented!("API design crate")
    }
}

impl OutputWriter {
    /// Writes one chunk (1 to 65,536 bytes; a chunk of another size is a defect of the body). A write that fails for
    /// another cause gives no outcome and the attempt goes on: Perennial records the failure and answers success.
    pub fn write(&self, chunk: &[u8]) {
        unimplemented!("API design crate")
    }
}

impl NoWaitApp {
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> SendOutcome<TaskRunRef<In, T, E>, NoWaitSendReason> {
        unimplemented!("API design crate")
    }
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>, NoWaitKeyedSendReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed sends in one transaction.
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>, NoWaitBatchSendReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 keyed sends in one transaction.
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>, NoWaitKeyedBatchSendReason> {
        unimplemented!("API design crate")
    }
    pub fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run, NoWaitStartReason> {
        unimplemented!("API design crate")
    }
    pub fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> KeyedStartOutcome<S::Run, NoWaitKeyedStartReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 unkeyed starts of one workflow in one transaction.
    pub fn start_batch<S: StartCall>(
        &self,
        calls: Vec<S>,
    ) -> BatchStartOutcome<S::Run, NoWaitBatchStartReason> {
        unimplemented!("API design crate")
    }
    /// 1 to 1,000 keyed starts of one workflow in one transaction.
    pub fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> KeyedBatchStartOutcome<S::Run, NoWaitKeyedBatchStartReason> {
        unimplemented!("API design crate")
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> K::Outcome<R, NoWaitSignalReason> {
        unimplemented!("API design crate")
    }
    /// Signals the key's open run, or starts a run with the key and the signal when the key names no run, in one
    /// transaction. After a lost reply, `repeat` repairs a call whose signal has no dedup key; with one, the same call
    /// again does.
    pub fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> SignalOrStartOutcome<S::Run, R, NoWaitSignalOrStartReason, LostReply<K>> {
        unimplemented!("API design crate")
    }
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        unimplemented!("API design crate")
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<crate::outcomes::EncodedWorkflowRunRef, WorkflowRunReadReason> {
        unimplemented!("API design crate")
    }
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        unimplemented!("API design crate")
    }
    /// Repairs a lost reply: finds the first call, or makes the same request now with the same run id.
    pub fn repeat<M: NoWaitRepeatable>(&self, maybe: M) -> M::NoWaitOutcome {
        unimplemented!("API design crate")
    }
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::NoWaitCancelReason> {
        unimplemented!("API design crate")
    }
    pub fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<NoWaitUnblockReason> {
        unimplemented!("API design crate")
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<NoWaitRequestEndReason> {
        unimplemented!("API design crate")
    }
    pub fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<NoWaitVersionMoveReason> {
        unimplemented!("API design crate")
    }
}

impl Attempt {
    pub fn output(&self) -> &OutputWriter {
        &self.output
    }
    /// The same text in every attempt of this task run and in every rerun of it: the idempotency key of an outside
    /// system that compares keys for equality.
    pub fn operation_key(&self) -> &str {
        unimplemented!("API design crate")
    }
    /// A number that grows with every attempt. Give it only to a store that compares tokens and refuses an older one.
    pub fn fencing_token(&self) -> u64 {
        unimplemented!("API design crate")
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run_id(&self) -> &TaskRunId {
        unimplemented!("API design crate")
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        unimplemented!("API design crate")
    }
    /// The worker that claimed this attempt, or `AttemptWorker::RanOnTestRuntime` when the test runtime ran it.
    pub fn worker(&self) -> &AttemptWorker {
        unimplemented!("API design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    /// The stop request that reached the attempt, or none. The work that the body starts (a spawned task, a thread)
    /// reads the same answer as the body.
    pub fn stop_request(&self) -> StopRequestAnswer {
        unimplemented!("API design crate")
    }
    /// Publishes the latest value of a declared name. No outcome: Perennial records a failed publish, and the attempt
    /// goes on. A value that does not encode, a value over the stored value limit, or a name that Perennial refuses is a
    /// defect of the body.
    pub fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        unimplemented!("API design crate")
    }
    /// The latest value that this task run published under this name (an earlier attempt, or this one).
    pub fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, AttemptReadReason> {
        unimplemented!("API design crate")
    }
}

impl WorkflowContext {
    /// Runs a task as a queued step (its call carries the start bound and the priority) and waits for its end.
    pub fn run_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// As `run_step`, with 1 to 8 end hooks that start when the step ends.
    pub fn run_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// Starts a queued step and does not wait; wait on the [`Pending`].
    pub fn start_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> Pending<StepOutcome<T, E>> {
        unimplemented!("API design crate")
    }
    /// As `start_step`, with 1 to 8 end hooks.
    pub fn start_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<StepOutcome<T, E>> {
        unimplemented!("API design crate")
    }
    /// Starts one queued step for each of `calls` (1 to 10,000 calls of one task) and does not wait. Gives their
    /// [`Pending`] in the order of the calls, for `wait_all_list`. A call that a full run limit or a passed start bound refuses
    /// is a step that failed; the other calls start.
    pub fn start_steps<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<StepCall<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        unimplemented!("API design crate")
    }
    /// As `start_steps`, with 0 to 8 end hooks for each call.
    pub fn start_steps_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<CallWithEndHooks<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        unimplemented!("API design crate")
    }
    /// Runs a short task in the wake-up's own seat, with no queue round trip (an isolated or limited task is a check
    /// problem). Its call (`Task::inline_call`) has no deadline and no priority.
    pub fn run_inline_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// As `run_inline_step`, with 1 to 8 end hooks.
    pub fn run_inline_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// Reads and writes tables of the Perennial database in the step's transaction: once, with the record of the step.
    pub fn run_database_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// As `run_database_step`, with 1 to 8 end hooks.
    pub fn run_database_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        unimplemented!("API design crate")
    }
    /// Runs a child workflow (cancelled if this run ends) and waits for its end. A graph child can end
    /// `EndJoinNotMet`.
    pub fn run_child<S: ChildCall>(&self, call: S) -> ChildOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// As `run_child`, with 1 to 8 end hooks.
    pub fn run_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildOutcome<S::Run> {
        unimplemented!("API design crate")
    }
    /// Starts a child workflow and does not wait; `when_parent_ends` says whether it is cancelled or keeps running
    /// when this run ends.
    pub fn start_child<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run> {
        unimplemented!("API design crate")
    }
    /// As `start_child`, with 1 to 8 end hooks.
    pub fn start_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run> {
        unimplemented!("API design crate")
    }
    /// Sends a task run that lives outside this run; the run does not wait for it. Recorded, so no lost reply: one
    /// failed fact, `Err(reason)`.
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<KeyedSent<TaskRunRef<In, T, E>>, RecordedKeyedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub fn start<S: StartCall>(&self, call: S) -> Result<Started<S::Run>, RecordedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> Result<KeyedStarted<S::Run>, RecordedKeyedNewRunReason> {
        unimplemented!("API design crate")
    }
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<Signaled<R>, RecordedSignalReason> {
        unimplemented!("API design crate")
    }
    /// Signals the key's open run, or starts a run with the key and the signal when the key names no run, in one
    /// transaction. Recorded. The dedup key is optional here: the record of this run holds the call, so a replay sends
    /// no second signal.
    pub fn signal_or_start<S: StartCall, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        call: S,
        key: Once,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignaledOrStarted<S::Run, R>, RecordedSignalOrStartReason> {
        unimplemented!("API design crate")
    }
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, RecordedReadReason> {
        unimplemented!("API design crate")
    }
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, RecordedPublishedReadReason> {
        unimplemented!("API design crate")
    }
    /// Publishes the latest value of a declared name. No outcome. A value over the registered limit
    /// (`Cluster::stored_value_limit`) quarantines the run.
    pub fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        unimplemented!("API design crate")
    }
    /// Sends the reply to a received signal. A second reply to one signal is a defect (a panic with
    /// `PerennialDefect`).
    pub fn reply<P, R: Value>(&self, received: &SignalReceived<P, R>, value: R) {
        unimplemented!("API design crate")
    }
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant). A member that has not finished goes on:
    /// `ctx.unfinished(Unfinished::Stop).wait(member, until)` stops it.
    pub fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        unimplemented!("API design crate")
    }
    /// The wait for one member with a choice of what happens to a member that has not finished.
    pub fn unfinished(&self, unfinished: Unfinished) -> UnfinishedWait<'_> {
        unimplemented!("API design crate")
    }
    /// The wait that `wait_first!` writes: `Answer` is `FirstOf2` to `FirstOf8`, by the position of the member.
    #[doc(hidden)]
    pub fn first_of_named_members<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
        unfinished: Unfinished,
    ) -> M::Answer {
        unimplemented!("API design crate")
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant). The other members go on: `ctx.unfinished(Unfinished::Stop).wait_first_list(members, until)` stops them.
    pub fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        unimplemented!("API design crate")
    }
    /// Waits for every pending member (1 to 8); answers their ends in order.
    pub fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        unimplemented!("API design crate")
    }
    /// Waits for every member (1 to 8), or stops at `until`. Never stops the other work.
    pub fn wait_all_until<M: BoundedWaitMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answers> {
        unimplemented!("API design crate")
    }
    /// Waits for every member (1 to 8), or stops early when a signal of `early` (such as `EndRequest::arrival()`) comes
    /// or `until` passes. `early` is one arrival, or a tuple of 2 to 7.
    pub fn wait_all_or_signal<M: BoundedWaitMembers, E: EarlySignals>(
        &self,
        members: M,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<M::Answers> {
        unimplemented!("API design crate")
    }
    /// Waits for every pending step or child member of one type (1 to 10,000).
    #[must_use = "each member of the list ended with its own outcome"]
    pub fn wait_all_list<P: WaitAllMember>(&self, pending: Vec<P>) -> Vec<P::Answer> {
        unimplemented!("API design crate")
    }
    /// Waits for every member of a list of one type (1 to 10,000), or stops at `until`.
    pub fn wait_all_list_until<M: BoundedWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<Vec<M::Answer>> {
        unimplemented!("API design crate")
    }
    /// As `wait_all_list_until`, stopping early when a signal of `early` comes: one arrival, or a tuple of 2 to 7.
    pub fn wait_all_list_or_signal<M: BoundedWaitMember, E: EarlySignals>(
        &self,
        members: Vec<M>,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<Vec<M::Answer>> {
        unimplemented!("API design crate")
    }
    /// Asks the open steps (`StoppedByWorkflowCode`) and child runs (`CancelledByParent`) to stop. An item that ended
    /// keeps its outcome. 1 to 8 members.
    pub fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        unimplemented!("API design crate")
    }
    /// As `stop_steps`, for a list (1 to 1,000).
    pub fn stop_steps_list<P: WaitAllMember>(&self, items: Vec<P>) {
        unimplemented!("API design crate")
    }
    /// Durable sleep until `until` (a `Duration` from now, or an instant).
    pub fn sleep(&self, until: impl TimeBound) {
        unimplemented!("API design crate")
    }
    /// Runs `compute` once and records its value; a replay gives the recorded value. For a local computation that
    /// differs between runs (a random value). `compute` does no I/O and calls no Perennial (a step does I/O). Over the
    /// recorded value maximum: `InvalidCall` (`ValueTooLarge`).
    pub fn record<V: Value>(
        &self,
        compute: impl FnOnce() -> V + Send,
    ) -> Result<V, InvalidCall<RecordedValueInvalid>> {
        unimplemented!("API design crate")
    }
    /// The recorded current UTC time (the same in every replay).
    pub fn now(&self) -> Timestamp {
        unimplemented!("API design crate")
    }
    /// A recorded random UUID (the same in every replay).
    pub fn new_id(&self) -> uuid::Uuid {
        unimplemented!("API design crate")
    }
    /// Records and answers whether `patch` applies to this run: true in a run that first asks for it after the deploy
    /// that adds the patch, false in a run that passed that first call before the deploy. The first call decides: each
    /// later call gives the same answer, until a new segment.
    pub fn patch_applies(&self, patch: Patch) -> bool {
        unimplemented!("API design crate")
    }
    /// The steps left in the current segment before the run must roll over with `new_segment`.
    pub fn segment_steps_left(&self) -> u32 {
        unimplemented!("API design crate")
    }
    /// Rolls this run over into a fresh segment of durable function `D` (the same workflow name; this or another
    /// registered version) with `input`. Wait for or stop every open step first, or this gives
    /// `NewSegmentWithOpenSteps`. Return the [`NewSegment`] as the stop of the body (`Err(segment.into())`), right
    /// after this call: an input over the stored value limit gives `InvalidCall` (`ValueTooLarge`), but with another
    /// `ctx` call between the two it holds the run (`WorkflowCodeRaised`).
    pub fn new_segment<D: BlockingDurableFunction>(
        &self,
        input: D::Input,
    ) -> Result<NewSegment, NewSegmentReason> {
        unimplemented!("API design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, R::RecordedCancelReason> {
        unimplemented!("API design crate")
    }
    pub fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    pub fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedUnblockReason> {
        unimplemented!("API design crate")
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        unimplemented!("API design crate")
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestAnswer, RecordedRequestEndReason> {
        unimplemented!("API design crate")
    }
    /// Moves an open durable-function run to `version` (checked by replay).
    pub fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedVersionMoveReason> {
        unimplemented!("API design crate")
    }
}

impl UnfinishedWait<'_> {
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant).
    pub fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        unimplemented!("API design crate")
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant).
    pub fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        unimplemented!("API design crate")
    }
}
