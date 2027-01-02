//! The blocking forms: the blocking client and its sub-surfaces, the blocking caller transactions, and the contexts
//! of blocking bodies ([`BlockingTask`](crate::BlockingTask), [`BlockingDurableFunction`](crate::BlockingDurableFunction),
//! [`BlockingDatabaseStepTask`](crate::BlockingDatabaseStepTask)).
//!
//! Each blocking type has the same calls, names and outcomes as its async form; a call blocks until its answer. A
//! blocking type holds its async twin (`inner`) and runs each async call on its [`BlockingRuntime`]; a blocking
//! transaction makes its async twin for each call. Written by `scripts/gen_blocking.py` from the async surfaces; do
//! not edit.

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::durable_calls::StartCallRunTypes;
use crate::sets::*;
use crate::*;

/// The runtime that runs the async call of each blocking call: for the context of a durable body and for an attempt, the
/// runtime that runs the body ([`BlockingRuntime::of_body`]), and one shared runtime for every other blocking type of the
/// process ([`BlockingRuntime::shared`]).
#[derive(Debug, Clone)]
pub(crate) struct BlockingRuntime {
    runtime: tokio::runtime::Handle,
}

impl BlockingRuntime {
    /// The shared runtime. A runtime that cannot start is a defect of the process (no thread, no memory).
    pub(crate) fn shared() -> BlockingRuntime {
        static SHARED: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
        let built = SHARED.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("perennial-blocking")
                .build()
                .map_err(|cause| cause.to_string())
        });
        match built {
            Ok(runtime) => BlockingRuntime {
                runtime: runtime.handle().clone(),
            },
            Err(cause) => std::panic::panic_any(PerennialDefect {
                subject: "blocking runtime".to_owned(),
                cause: cause.clone(),
            }),
        }
    }

    /// The runtime `of_process`, which runs the calling body and drives the database connections and the link of its
    /// process. A context call spawns its work on the runtime that it is made on, and each statement of that work goes to
    /// the task that drives its connection. On one runtime both are tasks of the same threads; on the shared runtime each
    /// statement and its answer would pass from the threads of one runtime to the threads of the other.
    pub(crate) fn of_body(of_process: tokio::runtime::Handle) -> BlockingRuntime {
        BlockingRuntime {
            runtime: of_process,
        }
    }

    /// Runs `future` to its end on the calling thread. `call` names the blocking call (`Ops::database_time`).
    ///
    /// Defect: a call from a thread that a runtime drives (an async task, or the thread that blocks on a runtime's own
    /// future) is a defect of the caller. It panics with a [`PerennialDefect`] whose subject is `blocking <call>` and
    /// whose cause says to call the async form. A blocking body runs on a thread of the blocking pool, which no
    /// runtime drives as a task thread, so it is allowed.
    pub(crate) fn run<F: Future>(&self, call: &'static str, future: F) -> F::Output {
        fn defect_inside_runtime(call: &str) -> ! {
            std::panic::panic_any(PerennialDefect {
                subject: format!("blocking {call}"),
                cause: "a blocking call ran on a thread that an async runtime drives; call the async form of the call, \
                        or call it from a thread that no async runtime drives"
                    .to_owned(),
            })
        }
        // The runtime refuses `block_on` on a thread that another runtime drives, by a panic before it polls the
        // future. A panic of the future itself is not that refusal: the flag tells the two apart.
        let started = std::sync::atomic::AtomicBool::new(false);
        let guarded = async {
            started.store(true, std::sync::atomic::Ordering::Release);
            future.await
        };
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.runtime.block_on(guarded)
        })) {
            Ok(output) => output,
            Err(payload) => match started.load(std::sync::atomic::Ordering::Acquire) {
                true => std::panic::resume_unwind(payload),
                false => defect_inside_runtime(call),
            },
        }
    }
}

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
    use super::{CallerConnection, StepConnection};

    pub trait Sealed {
        /// The driver connection. `None`: the calls run on the transaction of a database step.
        fn driver(&mut self) -> Option<&mut dyn CallerConnection>;
    }

    impl<C: CallerConnection> Sealed for C {
        fn driver(&mut self) -> Option<&mut dyn CallerConnection> {
            Some(self)
        }
    }

    impl Sealed for StepConnection {
        fn driver(&mut self) -> Option<&mut dyn CallerConnection> {
            None
        }
    }
}

/// The async connection that a blocking connection becomes inside a blocking caller transaction: each statement runs
/// on the calling thread, outside the runtime that drives the call, so that a driver may block on a runtime of its own.
#[derive(Debug)]
pub(crate) struct ConnectionAdapter<'c, C: TransactionConnection> {
    connection: &'c mut C,
}

impl<C: TransactionConnection> ConnectionAdapter<'_, C> {
    fn driver(&mut self) -> &mut dyn CallerConnection {
        match self.connection.driver() {
            Some(driver) => driver,
            None => crate::link::defect(
                "caller transaction".to_owned(),
                "a call of a database step ran on a driver connection".to_owned(),
            ),
        }
    }
}

impl<C: TransactionConnection> crate::CallerConnection for ConnectionAdapter<'_, C> {
    async fn execute(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<u64, CallerStatementError> {
        tokio::task::block_in_place(|| self.driver().execute(statement, params))
    }
    async fn query(
        &mut self,
        statement: &str,
        params: &[&str],
    ) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        tokio::task::block_in_place(|| self.driver().query(statement, params))
    }
}

/// The connection of a blocking database step body: its statements and its caller-transaction calls run in the
/// transaction of the step, as [`crate::StepConnection`].
#[derive(Debug)]
pub struct StepConnection {
    inner: crate::StepConnection,
    runtime: BlockingRuntime,
}

impl StepConnection {
    /// Runs one statement and answers its rows and the row count of its command.
    pub fn execute(
        &mut self,
        statement: &str,
        params: &[SqlValue],
    ) -> Result<StatementAnswer, DatabaseStatementFailed> {
        self.runtime.run(
            "StepConnection::execute",
            self.inner.execute(statement, params),
        )
    }
}

/// The caller's own transaction on the Perennial database (blocking), as [`crate::CallerTransaction`]: `now()` writes a call
/// in the transaction, `after_commit()` holds it. No `Drop`.
pub struct CallerTransaction<'c, C: TransactionConnection = StepConnection> {
    connection: ConnectionAdapter<'c, C>,
    route: crate::client::TransactionRoute,
    runtime: BlockingRuntime,
}

/// `tx.now()` (blocking): the calls that are written in the transaction, as [`crate::CallsNow`].
pub struct CallsNow<'t, C: TransactionConnection = StepConnection> {
    connection: ConnectionAdapter<'t, C>,
    route: crate::client::TransactionRoute,
    runtime: BlockingRuntime,
}

impl<'t, C: TransactionConnection> CallsNow<'t, C> {
    /// The runtime and the async transaction of the next call.
    fn next_call(
        &mut self,
    ) -> (
        &BlockingRuntime,
        crate::CallerTransaction<'_, ConnectionAdapter<'t, C>>,
    ) {
        let inner = crate::CallerTransaction::over(&mut self.connection, self.route.clone());
        (&self.runtime, inner)
    }
}

/// `tx.after_commit()` (blocking): the held calls, as [`crate::CallsAfterCommit`].
pub struct CallsAfterCommit<'t, C: TransactionConnection = StepConnection> {
    connection: ConnectionAdapter<'t, C>,
    route: crate::client::TransactionRoute,
    runtime: BlockingRuntime,
}

impl<'t, C: TransactionConnection> CallsAfterCommit<'t, C> {
    /// The runtime and the async transaction of the next call.
    fn next_call(
        &mut self,
    ) -> (
        &BlockingRuntime,
        crate::CallerTransaction<'_, ConnectionAdapter<'t, C>>,
    ) {
        let inner = crate::CallerTransaction::over(&mut self.connection, self.route.clone());
        (&self.runtime, inner)
    }
}

impl StepConnection {
    /// The connection that serves its statements and caller calls through `requests`.
    pub(crate) fn of_requests(requests: crate::step_connection::StepRequests) -> StepConnection {
        StepConnection {
            inner: crate::StepConnection::of_requests(requests),
            runtime: BlockingRuntime::shared(),
        }
    }
}

impl<'c> CallerTransaction<'c, StepConnection> {
    /// The transaction of a blocking database step body: its calls run on the transaction of the step, which commits
    /// or rolls back with the step. `connection` is the connection of the step.
    pub(crate) fn of_step(
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        connection: &'c mut StepConnection,
    ) -> CallerTransaction<'c, StepConnection> {
        let requests = connection.inner.requests().clone();
        CallerTransaction {
            connection: ConnectionAdapter { connection },
            route: crate::client::TransactionRoute::Step { specs, requests },
            runtime: BlockingRuntime::shared(),
        }
    }
}

/// The caller's own transaction on a separate app database (blocking), as [`crate::OutboxTransaction`]: it has only
/// `after_commit()`.
pub struct OutboxTransaction<'c, C: CallerConnection> {
    connection: ConnectionAdapter<'c, C>,
    shared: Arc<crate::client_shared::ClientShared>,
    app_database: String,
    runtime: BlockingRuntime,
}

/// `tx.after_commit()` of a transaction on an app database (blocking), as [`crate::OutboxCallsAfterCommit`].
pub struct OutboxCallsAfterCommit<'t, C: CallerConnection> {
    connection: ConnectionAdapter<'t, C>,
    shared: Arc<crate::client_shared::ClientShared>,
    app_database: String,
    runtime: BlockingRuntime,
}

impl<'t, C: CallerConnection> OutboxCallsAfterCommit<'t, C> {
    /// The runtime and the async transaction of the next call.
    fn next_call(
        &mut self,
    ) -> (
        &BlockingRuntime,
        crate::OutboxTransaction<'_, ConnectionAdapter<'t, C>>,
    ) {
        let inner = crate::OutboxTransaction::over(
            &mut self.connection,
            Arc::clone(&self.shared),
            self.app_database.clone(),
        );
        (&self.runtime, inner)
    }
}

/// Schedules at run time (blocking).
#[derive(Debug)]
pub struct Schedules {
    inner: crate::Schedules,
    runtime: BlockingRuntime,
}

/// Queues at run time (blocking).
#[derive(Debug)]
pub struct Queues {
    inner: crate::Queues,
    runtime: BlockingRuntime,
}

/// Where the attempts of a task run (blocking).
#[derive(Debug)]
pub struct Tasks {
    inner: crate::Tasks,
    runtime: BlockingRuntime,
}

/// Run limits at run time (blocking).
#[derive(Debug)]
pub struct Limits {
    inner: crate::Limits,
    runtime: BlockingRuntime,
}

/// The event feed (blocking).
#[derive(Debug)]
pub struct Feed {
    inner: crate::Feed,
    runtime: BlockingRuntime,
}

/// Operator, monitoring and deploy calls (blocking).
#[derive(Debug)]
pub struct Ops {
    inner: crate::Ops,
    runtime: BlockingRuntime,
}

/// The blocking client: the same calls as the async [`crate::Client`], each blocking until its answer.
#[derive(Debug)]
pub struct Client {
    /// The async client, for the command line (`crate::cli`), which reads its definitions.
    pub(crate) inner: crate::Client,
    runtime: BlockingRuntime,
    schedules: Schedules,
    queues: Queues,
    tasks: Tasks,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

impl Client {
    /// The blocking client of an async client.
    pub(crate) fn of(inner: crate::Client) -> Client {
        let runtime = BlockingRuntime::shared();
        Client {
            schedules: Schedules {
                inner: inner.schedules().clone(),
                runtime: runtime.clone(),
            },
            queues: Queues {
                inner: inner.queues().clone(),
                runtime: runtime.clone(),
            },
            tasks: Tasks {
                inner: inner.tasks().clone(),
                runtime: runtime.clone(),
            },
            limits: Limits {
                inner: inner.limits().clone(),
                runtime: runtime.clone(),
            },
            feed: Feed {
                inner: inner.feed().clone(),
                runtime: runtime.clone(),
            },
            ops: Ops {
                inner: inner.ops().clone(),
                runtime: runtime.clone(),
            },
            inner,
            runtime,
        }
    }
}

/// The live output of one attempt of a blocking body.
#[derive(Debug)]
pub struct OutputWriter {
    inner: crate::OutputWriter,
    runtime: BlockingRuntime,
}

/// The no-wait app of a blocking task body.
#[derive(Debug)]
pub struct NoWaitApp {
    inner: crate::NoWaitApp,
    runtime: BlockingRuntime,
}

/// One attempt of a task run, as its blocking body sees it.
#[derive(Debug)]
pub struct Attempt {
    inner: crate::Attempt,
    runtime: BlockingRuntime,
    output: OutputWriter,
    app: NoWaitApp,
}

impl Attempt {
    /// The blocking attempt of an async attempt, inside the scope of its blocking body: its calls, its output writer and
    /// its no-wait app run on the runtime of that scope.
    ///
    /// Defect: a call outside the scope of a blocking body.
    pub(crate) fn of_current_scope(inner: crate::Attempt) -> Attempt {
        let runtime = match perennial_core::host::attempt_scope::runtime_of_blocking_attempt() {
            Ok(runtime) => BlockingRuntime::of_body(runtime),
            Err(missing) => crate::link::defect("Attempt".to_owned(), missing.to_string()),
        };
        Attempt {
            output: OutputWriter {
                inner: inner.output().clone(),
                runtime: runtime.clone(),
            },
            app: NoWaitApp {
                inner: inner.app().clone(),
                runtime: runtime.clone(),
            },
            inner,
            runtime,
        }
    }
}

/// The context of a blocking durable body: the same recorded calls as the async form.
#[derive(Debug)]
pub struct WorkflowContext {
    inner: crate::WorkflowContext,
    runtime: BlockingRuntime,
}

impl WorkflowContext {
    /// The blocking context of an async context. Its calls run on `wake_up`, the runtime that runs the wake-up.
    pub(crate) fn of(
        inner: crate::WorkflowContext,
        wake_up: tokio::runtime::Handle,
    ) -> WorkflowContext {
        WorkflowContext {
            inner,
            runtime: BlockingRuntime::of_body(wake_up),
        }
    }

    /// The slot that holds the end request that the body accepted.
    pub(crate) fn end_run_cancelled_slot(
        &self,
    ) -> std::sync::Arc<std::sync::Mutex<Option<perennial_core::host::EndRunCancelled>>> {
        self.inner.end_run_cancelled_slot()
    }
}

/// The wait of a blocking durable body with the option [`Unfinished`](crate::Unfinished):
/// `ctx.unfinished(Unfinished::Stop).wait(member, until)`.
#[derive(Debug)]
#[must_use = "the option belongs to the wait that comes after it"]
pub struct UnfinishedWait<'c> {
    inner: crate::UnfinishedWait<'c>,
    runtime: BlockingRuntime,
}

impl<'c, C: TransactionConnection> CallerTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection.connection
    }
    /// The calls that are written in this transaction: `send`, `start`, `send_batch`, `start_batch` and `rerun`.
    pub fn now(&mut self) -> CallsNow<'_, C> {
        CallsNow {
            connection: ConnectionAdapter {
                connection: &mut *self.connection.connection,
            },
            route: self.route.clone(),
            runtime: self.runtime.clone(),
        }
    }
    /// The calls that Perennial applies after this transaction commits: every keyed call and every signal.
    pub fn after_commit(&mut self) -> CallsAfterCommit<'_, C> {
        CallsAfterCommit {
            connection: ConnectionAdapter {
                connection: &mut *self.connection.connection,
            },
            route: self.route.clone(),
            runtime: self.runtime.clone(),
        }
    }
}

impl<'t, C: TransactionConnection> CallsNow<'t, C> {
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SentOnCommit<TaskRunRef<In, T, E>>, TxSendReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.now();
        runtime.run("CallsNow::send", twin.send(call))
    }
    /// 1 to 1,000 unkeyed sends.
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<BatchSentOnCommit<TaskRunRef<In, T, E>>, TxBatchSendReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.now();
        runtime.run("CallsNow::send_batch", twin.send_batch(calls))
    }
    pub fn start<S: StartCall>(
        &mut self,
        call: S,
    ) -> Result<StartedOnCommit<S::Run>, TxStartReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.now();
        runtime.run("CallsNow::start", twin.start(call))
    }
    /// 1 to 1,000 unkeyed starts.
    pub fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<BatchStartedOnCommit<S::Run>, TxBatchStartReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.now();
        runtime.run("CallsNow::start_batch", twin.start_batch(calls))
    }
    pub fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunOnCommit<R>, R::TransactionRerunReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.now();
        runtime.run("CallsNow::rerun", twin.rerun(source, reason))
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
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("CallsAfterCommit::send_keyed", twin.send_keyed(call, key))
    }
    /// 1 to 1,000 keyed sends.
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        TxKeyedBatchSendReason,
    > {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "CallsAfterCommit::send_batch_keyed",
            twin.send_batch_keyed(items),
        )
    }
    pub fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, TxKeyedStartReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("CallsAfterCommit::start_keyed", twin.start_keyed(call, key))
    }
    pub fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, TxBatchStartReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "CallsAfterCommit::start_batch_keyed",
            twin.start_batch_keyed(items),
        )
    }
    /// The signal finds its run at the apply, so a signal to a run that this transaction starts arrives after
    /// the commit.
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, TxSignalReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("CallsAfterCommit::signal", twin.signal(run, signal))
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
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "CallsAfterCommit::signal_or_start",
            twin.signal_or_start(call, key, signal),
        )
    }
    pub fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, TxKeyedRerunReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "CallsAfterCommit::rerun_keyed",
            twin.rerun_keyed(source, key, reason),
        )
    }
}

impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {
    /// The driver connection of this open transaction.
    pub fn connection(&mut self) -> &mut C {
        self.connection.connection
    }
    /// The calls that Perennial applies after this transaction commits.
    pub fn after_commit(&mut self) -> OutboxCallsAfterCommit<'_, C> {
        OutboxCallsAfterCommit {
            connection: ConnectionAdapter {
                connection: &mut *self.connection.connection,
            },
            shared: Arc::clone(&self.shared),
            app_database: self.app_database.clone(),
            runtime: self.runtime.clone(),
        }
    }
}

impl<'t, C: CallerConnection> OutboxCallsAfterCommit<'t, C> {
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>>, OutboxCallReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("OutboxCallsAfterCommit::send", twin.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<SendHeld<TaskRunRef<In, T, E>, HeldKeyedSend<TaskRunRef<In, T, E>>>, OutboxCallReason>
    {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "OutboxCallsAfterCommit::send_keyed",
            twin.send_keyed(call, key),
        )
    }
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &mut self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> Result<SendBatchHeld<TaskRunRef<In, T, E>>, OutboxBatchReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("OutboxCallsAfterCommit::send_batch", twin.send_batch(calls))
    }
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &mut self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> Result<
        SendBatchHeld<TaskRunRef<In, T, E>, HeldKeyedBatchSend<TaskRunRef<In, T, E>>>,
        OutboxBatchReason,
    > {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "OutboxCallsAfterCommit::send_batch_keyed",
            twin.send_batch_keyed(items),
        )
    }
    pub fn start<S: StartCall>(&mut self, call: S) -> Result<StartHeld<S::Run>, OutboxCallReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("OutboxCallsAfterCommit::start", twin.start(call))
    }
    pub fn start_keyed<S: StartCall>(
        &mut self,
        call: S,
        key: Once,
    ) -> Result<StartHeld<S::Run, HeldKeyedStart<S::Run>>, OutboxCallReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "OutboxCallsAfterCommit::start_keyed",
            twin.start_keyed(call, key),
        )
    }
    pub fn start_batch<S: StartCall>(
        &mut self,
        calls: Vec<S>,
    ) -> Result<StartBatchHeld<S::Run>, OutboxBatchReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "OutboxCallsAfterCommit::start_batch",
            twin.start_batch(calls),
        )
    }
    pub fn start_batch_keyed<S: StartCall>(
        &mut self,
        items: Vec<(S, Once)>,
    ) -> Result<StartBatchHeld<S::Run, HeldKeyedBatchStart<S::Run>>, OutboxBatchReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "OutboxCallsAfterCommit::start_batch_keyed",
            twin.start_batch_keyed(items),
        )
    }
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &mut self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<SignalHeld<R>, OutboxCallReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("OutboxCallsAfterCommit::signal", twin.signal(run, signal))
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
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "OutboxCallsAfterCommit::signal_or_start",
            twin.signal_or_start(call, key, signal),
        )
    }
    pub fn rerun<R: RunRef>(
        &mut self,
        source: &R,
        reason: &str,
    ) -> Result<RerunHeld<R>, OutboxCallReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run("OutboxCallsAfterCommit::rerun", twin.rerun(source, reason))
    }
    pub fn rerun_keyed<R: RunRef>(
        &mut self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> Result<RerunHeld<R, HeldKeyedRerun<R>>, OutboxCallReason> {
        let (runtime, mut transaction) = self.next_call();
        let mut twin = transaction.after_commit();
        runtime.run(
            "OutboxCallsAfterCommit::rerun_keyed",
            twin.rerun_keyed(source, key, reason),
        )
    }
}

impl Schedules {
    /// Creates a schedule that data owns. The schedule value is the same as a code schedule.
    pub fn create(&self, schedule: Schedule, reason: &str) -> ScheduleCreateOutcome {
        self.runtime
            .run("Schedules::create", self.inner.create(schedule, reason))
    }
    /// Changes a schedule that data owns to `schedule` (found by its name).
    // `change` takes the same `Schedule` value as `create` (v9: every field as an argument).
    pub fn change(
        &self,
        schedule: Schedule,
        reason: &str,
    ) -> ScheduleChangeOutcome<ScheduleChangeReason> {
        self.runtime
            .run("Schedules::change", self.inner.change(schedule, reason))
    }
    pub fn remove(&self, name: &str, reason: &str) -> ScheduleChangeOutcome<ScheduleRemoveReason> {
        self.runtime
            .run("Schedules::remove", self.inner.remove(name, reason))
    }
    /// Pauses the schedule: it fires no run until `resume`.
    pub fn pause(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        self.runtime
            .run("Schedules::pause", self.inner.pause(name, reason))
    }
    /// Resumes a paused schedule. The fire times that passed during the pause follow the schedule's `catch_up`: the
    /// newest `catch_up` of them fire once each, oldest first; the older ones are skipped and counted
    /// (`skipped_before` of the next fire).
    pub fn resume(&self, name: &str, reason: &str) -> CommandOutcome<SchedulePauseReason> {
        self.runtime
            .run("Schedules::resume", self.inner.resume(name, reason))
    }
    /// Fires one fire time by hand; the manual fire and the scheduled fire of that time are one run.
    pub fn fire(&self, name: &str, fire_time: Timestamp, reason: &str) -> ScheduleFireOutcome {
        self.runtime
            .run("Schedules::fire", self.inner.fire(name, fire_time, reason))
    }
    pub fn state(&self, name: &str) -> Result<ScheduleState, ScheduleReadReason> {
        self.runtime.run("Schedules::state", self.inner.state(name))
    }
    /// The fire history of a schedule, bounded to `[from, to]` when given.
    pub fn fires(
        &self,
        name: &str,
        from: Option<Timestamp>,
        to: Option<Timestamp>,
        page: PageRequest,
    ) -> Result<Page<Fire>, ScheduleFiresReadReason> {
        self.runtime
            .run("Schedules::fires", self.inner.fires(name, from, to, page))
    }
}

impl Queues {
    pub fn state(&self, name: &str) -> Result<QueueState, QueueReadReason> {
        self.runtime.run("Queues::state", self.inner.state(name))
    }
    pub fn pause(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        self.runtime
            .run("Queues::pause", self.inner.pause(name, reason))
    }
    pub fn resume(&self, name: &str, reason: &str) -> CommandOutcome<QueueCommandReason> {
        self.runtime
            .run("Queues::resume", self.inner.resume(name, reason))
    }
}

impl Tasks {
    /// Where the attempts of the task run.
    pub fn state(&self, name: &str) -> Result<TaskState, TaskStateReadReason> {
        self.runtime.run("Tasks::state", self.inner.state(name))
    }
    /// Every new attempt of the task runs alone in an isolated child process, until `share_again`. Attempts that run now
    /// go on where they are.
    pub fn run_alone(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        self.runtime
            .run("Tasks::run_alone", self.inner.run_alone(name, reason))
    }
    /// The attempts of the task share a process again, and nothing is known against it. For use after a repair.
    pub fn share_again(&self, name: &str, reason: &str) -> CommandOutcome<TaskCommandReason> {
        self.runtime
            .run("Tasks::share_again", self.inner.share_again(name, reason))
    }
}

impl Limits {
    pub fn set_max_open(&self, name: &str, max_open: u32, reason: &str) -> LimitSetMaxOpenOutcome {
        self.runtime.run(
            "Limits::set_max_open",
            self.inner.set_max_open(name, max_open, reason),
        )
    }
    pub fn state(&self, name: &str) -> Result<RunLimitState, LimitReadReason> {
        self.runtime.run("Limits::state", self.inner.state(name))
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
        self.runtime.run(
            "Limits::list_runs",
            self.inner.list_runs(name, key, role, page),
        )
    }
}

impl Feed {
    /// Registers a feed reader. A `FeedStart::After` position is exclusive. Retention keeps unread events up to
    /// `max_lag` (1 minute or more, no maximum); after that `acknowledge_and_read` can answer `FeedGap`.
    pub fn register(&self, name: &str, start: FeedStart, max_lag: Duration) -> FeedRegisterOutcome {
        self.runtime
            .run("Feed::register", self.inner.register(name, start, max_lag))
    }
    pub fn unregister(&self, name: &str) -> FeedUnregisterOutcome {
        self.runtime
            .run("Feed::unregister", self.inner.unregister(name))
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
        self.runtime.run(
            "Feed::acknowledge_and_read",
            self.inner
                .acknowledge_and_read(name, acknowledge_to, max_wait),
        )
    }
    pub fn current_position(&self) -> Result<FeedPosition, OpsReadReason> {
        self.runtime
            .run("Feed::current_position", self.inner.current_position())
    }
}

impl Ops {
    pub fn list_runs(
        &self,
        filter: impl Into<RunFilter>,
        page: PageRequest,
    ) -> Result<RunPage, ListRunsReason> {
        self.runtime
            .run("Ops::list_runs", self.inner.list_runs(filter, page))
    }
    /// The health checks of the cluster and the live worker snapshots.
    pub fn health(&self) -> Result<HealthReport, OpsReadReason> {
        self.runtime.run("Ops::health", self.inner.health())
    }
    /// Asks a worker on any host to drain: it takes no new work and lets running work finish.
    pub fn drain_worker(
        &self,
        worker: &WorkerId,
        reason: &str,
    ) -> CommandOutcome<WorkerDrainReason> {
        self.runtime
            .run("Ops::drain_worker", self.inner.drain_worker(worker, reason))
    }
    /// The registered versions of workflow `name` (every version when `version` is `None`).
    pub fn registered_workflow(
        &self,
        name: &str,
        version: Option<u16>,
    ) -> Result<RegisteredWorkflow, RegisteredWorkflowReason> {
        self.runtime.run(
            "Ops::registered_workflow",
            self.inner.registered_workflow(name, version),
        )
    }
    pub fn database_time(&self) -> Result<Timestamp, OpsReadReason> {
        self.runtime
            .run("Ops::database_time", self.inner.database_time())
    }
    /// The checks of `perennial check --live`: this build against the live database.
    pub fn check_live(&self) -> Result<LiveCheckAnswer, OpsReadReason> {
        self.runtime.run("Ops::check_live", self.inner.check_live())
    }
    /// Installs the outbox table and its queue index in the separate app database `database` (idempotent; one
    /// transaction). The schema must exist. The answer is `OutboxInstalled`, `OutboxAlreadyCurrent` or
    /// `OutboxNotInstalled(reason)`.
    pub fn install_outbox(&self, database: &str) -> OutboxInstallOutcome {
        self.runtime
            .run("Ops::install_outbox", self.inner.install_outbox(database))
    }
    /// Runs this build's durable-function code against the records of its open runs, with no side effect.
    /// `max_runs`: 1 to 1,000,000.
    pub fn replay_test(&self, max_runs: u32) -> Result<ReplayAnswer, ReplayTestReason> {
        self.runtime
            .run("Ops::replay_test", self.inner.replay_test(max_runs))
    }
    /// Calls `handler` in the handler child process of this worker (a child that the worker starts from this same
    /// binary) for each event that this worker writes (local telemetry; use `feed` for durable reads). At most 32
    /// handlers; a call with no `Worker`, after `serve()` started, or past the 32nd handler is a defect (a panic with
    /// `PerennialDefect`).
    pub fn on_notice(&self, handler: impl Fn(&FeedEvent) + Send + Sync + 'static) {
        self.inner.on_notice(handler);
    }
    /// The monitoring web UI. `access` says who reaches it. `allow_commands` false: read only, whatever `access` grants. Its
    /// other options are builders of [`WebUi`].
    pub fn web_ui(&self, access: WebAccess, allow_commands: bool) -> WebUi {
        self.inner.web_ui(access, allow_commands)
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
        crate::Client::create(definitions, config).map(Client::of)
    }
    /// Closes the connections of the client. Takes `&self`, so a client held by reference (a `static` or an `Arc`) can
    /// close. It waits up to 5 seconds for the calls in flight that write. A call after it is a defect, and a call that
    /// is still in flight then can be one. There is no close on drop (a drop cannot wait for I/O).
    /// When the only caller drops the future, the close rests: the next close of a client that shares the connections
    /// goes on with it, and the drop of the last such client closes the connections with no wait for the writes.
    /// A worker of the client that still drains has connections of its own: the calls of its running attempts go on.
    pub fn close(&self) -> CloseOutcome {
        self.runtime.run("Client::close", self.inner.close())
    }
    /// The same client with another `give_up_after`: how long its calls repeat a lost or failed database call (zero is
    /// one try). It shares the connections.
    ///
    /// It does not limit the whole call. A try that has started is not cut, and each of its steps can take 30 seconds,
    /// or `acquire_timeout` when that is longer, for its wait for a connection and its statements together, and then 10
    /// seconds for the cancel of a statement.
    // The Rust form of the per-call `give_up_after` of the model (Rust has no keyword arguments).
    ///
    /// Refused as `Config::give_up_after` is by `create`: a bound with a part below a microsecond
    /// (`DURATION_NOT_WHOLE_MICROSECONDS`), and a bound above `u64::MAX` microseconds (`VALUE_OUT_OF_BOUND`).
    pub fn with_give_up_after(&self, bound: Duration) -> Result<Client, InvalidConfig> {
        self.inner.with_give_up_after(bound).map(Client::of)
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
        self.runtime.run("Client::send", self.inner.send(call))
    }
    /// Sends one task run guarded by an idempotency key.
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>> {
        self.runtime
            .run("Client::send_keyed", self.inner.send_keyed(call, key))
    }
    /// Sends 1 to 1,000 unkeyed task runs of one task in one transaction. A keyed item goes to `send_batch_keyed`.
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>> {
        self.runtime
            .run("Client::send_batch", self.inner.send_batch(calls))
    }
    /// Sends 1 to 1,000 keyed task runs of one task in one transaction.
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>> {
        self.runtime.run(
            "Client::send_batch_keyed",
            self.inner.send_batch_keyed(items),
        )
    }
    /// Starts one workflow run (a durable function or a graph).
    pub fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run> {
        self.runtime.run("Client::start", self.inner.start(call))
    }
    /// Starts one workflow run guarded by an idempotency key.
    pub fn start_keyed<S: StartCall>(&self, call: S, key: Once) -> KeyedStartOutcome<S::Run> {
        self.runtime
            .run("Client::start_keyed", self.inner.start_keyed(call, key))
    }
    /// Starts 1 to 1,000 unkeyed runs of one workflow in one transaction.
    pub fn start_batch<S: StartCall>(&self, calls: Vec<S>) -> BatchStartOutcome<S::Run> {
        self.runtime
            .run("Client::start_batch", self.inner.start_batch(calls))
    }
    /// Starts 1 to 1,000 keyed runs of one workflow in one transaction.
    pub fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> KeyedBatchStartOutcome<S::Run> {
        self.runtime.run(
            "Client::start_batch_keyed",
            self.inner.start_batch_keyed(items),
        )
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> K::Outcome<R, SignalReason> {
        self.runtime
            .run("Client::signal", self.inner.signal(run, signal))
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
        self.runtime.run(
            "Client::signal_or_start",
            self.inner.signal_or_start(call, key, signal),
        )
    }
    /// Starts a new run from the input of a failed, cancelled or deadline-passed run (`Origin::RerunOf`).
    pub fn rerun<R: RunRef>(&self, source: &R, reason: &str) -> RerunOutcome<R, R::RerunReason> {
        self.runtime
            .run("Client::rerun", self.inner.rerun(source, reason))
    }
    pub fn rerun_keyed<R: RunRef>(
        &self,
        source: &R,
        key: Once,
        reason: &str,
    ) -> KeyedRerunOutcome<R, R::KeyedRerunReason> {
        self.runtime.run(
            "Client::rerun_keyed",
            self.inner.rerun_keyed(source, key, reason),
        )
    }
    /// Repairs a lost write, with the same run id: it answers the first call if it committed, else it makes the same
    /// request now. The same call again repairs a lost write with a key too, and its repeat can name the run of another
    /// call.
    pub fn repeat<M: Repeatable>(&self, maybe: M) -> M::Outcome {
        self.runtime.run("Client::repeat", self.inner.repeat(maybe))
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<EncodedWorkflowRunRef, WorkflowRunReadReason> {
        self.runtime
            .run("Client::workflow_run", self.inner.workflow_run(id))
    }
    /// The run that an idempotency key of `definition` names now.
    pub fn run_for_key<R>(
        &self,
        definition: DefinitionRef<R>,
        key: &str,
    ) -> Result<RunForKeyAnswer<R>, RunForKeyReason> {
        self.runtime.run(
            "Client::run_for_key",
            self.inner.run_for_key(definition, key),
        )
    }
    /// Wraps the caller's connection to the Perennial database, in an open transaction. No I/O.
    pub fn transaction<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
    ) -> CallerTransaction<'c, C> {
        CallerTransaction {
            connection: ConnectionAdapter { connection },
            route: crate::client::TransactionRoute::Client(Arc::clone(&self.inner.shared)),
            runtime: self.runtime.clone(),
        }
    }
    /// Wraps the caller's connection to the separate app database `app_database` (every call is held in its outbox).
    /// No I/O.
    pub fn transaction_in<'c, C: CallerConnection>(
        &self,
        connection: &'c mut C,
        app_database: &str,
    ) -> OutboxTransaction<'c, C> {
        OutboxTransaction {
            connection: ConnectionAdapter { connection },
            shared: Arc::clone(&self.inner.shared),
            app_database: app_database.to_owned(),
            runtime: self.runtime.clone(),
        }
    }
    /// Reads the answer of the apply of a held call (`held.call`).
    pub fn held_answer<D: HeldCall>(
        &self,
        call: &D,
    ) -> Result<HeldAnswer<D::ApplyOutcome>, HeldAnswerReadReason> {
        self.runtime
            .run("Client::held_answer", self.inner.held_answer(call))
    }
    /// Waits until the run ends, up to `max_wait`. A pause is not an end.
    pub fn wait<R: RunRef>(
        &self,
        run: &R,
        max_wait: Duration,
    ) -> Result<WaitAnswer<R::Output, R::StateCode>, WaitError<R::Error, R::EndReason>> {
        self.runtime
            .run("Client::wait", self.inner.wait(run, max_wait))
    }
    /// Answers a workflow run's state at once, with its change token (for a later `wait_change_after`). A task run
    /// has no state wait: wait for its end, a published value or its output.
    pub fn wait_change<W: WorkflowRef>(
        &self,
        run: &W,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, ChangeWaitReason> {
        self.runtime
            .run("Client::wait_change", self.inner.wait_change(run, max_wait))
    }
    /// Waits up to `max_wait` for the next state change of a workflow run after `after`.
    pub fn wait_change_after<W: WorkflowRef>(
        &self,
        run: &W,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<ChangeWaitAnswer<WorkflowRunFacts>, TokenChangeWaitReason> {
        self.runtime.run(
            "Client::wait_change_after",
            self.inner.wait_change_after(run, after, max_wait),
        )
    }
    /// Answers the latest published value at once if one exists, else waits up to `max_wait` for the first one.
    pub fn wait_published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, PublishedWaitReason> {
        self.runtime.run(
            "Client::wait_published",
            self.inner.wait_published(run, value, max_wait),
        )
    }
    /// Waits up to `max_wait` for the next published value after `after`.
    pub fn wait_published_after<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
        after: &ChangeToken,
        max_wait: Duration,
    ) -> Result<PublishedWaitAnswer<V, R::StateCode>, TokenPublishedWaitReason> {
        self.runtime.run(
            "Client::wait_published_after",
            self.inner.wait_published_after(run, value, after, max_wait),
        )
    }
    /// Waits up to `max_wait` for the reply to a signal whose reply type crosses the wire.
    pub fn wait_reply<R: Value>(
        &self,
        signaled: &Signaled<R>,
        max_wait: Duration,
    ) -> Result<ReplyWaitAnswer<R>, ReplyWaitReason> {
        self.runtime.run(
            "Client::wait_reply",
            self.inner.wait_reply(signaled, max_wait),
        )
    }
    /// Waits for live output chunks after `after` (`None`: chunk 1 of the newest attempt). Chunk numbers start again
    /// at 1 in every attempt; a position of an earlier attempt starts the newest attempt at chunk 1.
    pub fn wait_output<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
        after: Option<OutputPosition>,
        max_wait: Duration,
    ) -> Result<OutputWaitAnswer, OutputWaitReason> {
        self.runtime.run(
            "Client::wait_output",
            self.inner.wait_output(run, after, max_wait),
        )
    }
    /// Reads the state of a run. One failed fact: `Err(reason)`.
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        self.runtime.run("Client::state", self.inner.state(run))
    }
    pub fn input<R: RunRef>(&self, run: &R) -> Result<R::Input, InputReadReason> {
        self.runtime.run("Client::input", self.inner.input(run))
    }
    /// Reads the latest value that the run published under this name.
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        self.runtime
            .run("Client::published", self.inner.published(run, value))
    }
    /// The attempts of a task run, in attempt order.
    pub fn attempts<In, T, E>(
        &self,
        run: &TaskRunRef<In, T, E>,
    ) -> Result<Vec<AttemptFacts>, ReadReason> {
        self.runtime
            .run("Client::attempts", self.inner.attempts(run))
    }
    pub fn steps<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<StepFacts>, W::StepsReadReason> {
        self.runtime
            .run("Client::steps", self.inner.steps(run, page))
    }
    /// One step read with the definition that it runs, or one signal wait node of a graph read with the signal that it
    /// waits for. A step of another definition: `InvalidCall` (`StepOfAnotherDefinition`).
    pub fn step<W: WorkflowRef, D: StepReadDefinition<W>>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
        definition: D,
    ) -> Result<StepState<D::Outcome>, W::StepReadReason> {
        self.runtime
            .run("Client::step", self.inner.step(run, step, definition))
    }
    /// The runs that the run end hooks started.
    pub fn end_hooks<W: WorkflowRef>(&self, run: &W) -> Result<EndHooksReadAnswer, ReadReason> {
        self.runtime
            .run("Client::end_hooks", self.inner.end_hooks(run))
    }
    /// The runs that the end hooks of one step started (`step`: a 1-based step number or a node id).
    pub fn step_end_hooks<W: WorkflowRef>(
        &self,
        run: &W,
        step: impl Into<W::Step>,
    ) -> Result<EndHooksReadAnswer, W::StepEndHooksReadReason> {
        self.runtime.run(
            "Client::step_end_hooks",
            self.inner.step_end_hooks(run, step),
        )
    }
    /// The run's events with their times, in order (the feed gives positions; a history row has none).
    pub fn history<W: WorkflowRef>(
        &self,
        run: &W,
        page: PageRequest,
    ) -> Result<Page<HistoryRow>, PageReadReason> {
        self.runtime
            .run("Client::history", self.inner.history(run, page))
    }
    /// Cancels a run. A workflow run cancels its open steps and child runs. A cancel of a run quarantined while
    /// ending lifts the quarantine and keeps the run's intended end.
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::CancelReason> {
        self.runtime
            .run("Client::cancel", self.inner.cancel(run, how, reason))
    }
    pub fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        self.runtime
            .run("Client::pause", self.inner.pause(run, reason))
    }
    pub fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        self.runtime
            .run("Client::resume", self.inner.resume(run, reason))
    }
    /// Lets a quarantined run go on after its cause is fixed; `quarantine` names the quarantine that the fix answers.
    pub fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<UnblockReason> {
        self.runtime.run(
            "Client::unblock",
            self.inner.unblock(run, quarantine, reason),
        )
    }
    /// Ends the workflow run as failed (`FailedByOperator`) and cancels its open steps.
    pub fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<WorkflowCommandReason> {
        self.runtime
            .run("Client::fail", self.inner.fail(run, running_steps, reason))
    }
    /// Asks a durable-function run to end (`window` above 0): its code decides; after `window` it ends cancelled. It
    /// takes only a `DurableRunRef`, so a graph run here fails the build.
    pub fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<RequestEndReason> {
        self.runtime.run(
            "Client::request_end",
            self.inner.request_end(run, window, reason),
        )
    }
    /// Moves an open durable-function run to `version` (checked by replay); a refused move leaves the run unchanged.
    pub fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<VersionMoveReason> {
        self.runtime.run(
            "Client::move_to_version",
            self.inner.move_to_version(run, version, reason),
        )
    }
    /// Registers the definitions and runs the worker (and the scheduler, when configured) until a stop signal or a
    /// drain request. No worker configured: `InvalidCall` (`WorkerConfigMissing`). A worker that runs when a
    /// migration commits whose oldest served schema version is above this build stops at once and gives `DeployError`
    /// `DatabaseSchemaNewerThanClient` with `ReasonTarget::SchemaVersions`.
    pub fn serve(&self) -> Result<WorkerStopped, ServeReason> {
        self.runtime.run("Client::serve", self.inner.serve())
    }
}

impl OutputWriter {
    /// Writes one chunk (1 to 65,536 bytes; a chunk of another size is a defect of the body). A write that fails for
    /// another cause gives no outcome and the attempt goes on: Perennial records the failure and answers success.
    pub fn write(&self, chunk: &[u8]) {
        self.runtime
            .run("OutputWriter::write", self.inner.write(chunk));
    }
}

impl NoWaitApp {
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> SendOutcome<TaskRunRef<In, T, E>, NoWaitSendReason> {
        self.runtime.run("NoWaitApp::send", self.inner.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> KeyedSendOutcome<TaskRunRef<In, T, E>, NoWaitKeyedSendReason> {
        self.runtime
            .run("NoWaitApp::send_keyed", self.inner.send_keyed(call, key))
    }
    /// 1 to 1,000 unkeyed sends in one transaction.
    pub fn send_batch<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<TaskCall<In, T, E>>,
    ) -> BatchSendOutcome<TaskRunRef<In, T, E>, NoWaitBatchSendReason> {
        self.runtime
            .run("NoWaitApp::send_batch", self.inner.send_batch(calls))
    }
    /// 1 to 1,000 keyed sends in one transaction.
    pub fn send_batch_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        items: Vec<(TaskCall<In, T, E>, Once)>,
    ) -> KeyedBatchSendOutcome<TaskRunRef<In, T, E>, NoWaitKeyedBatchSendReason> {
        self.runtime.run(
            "NoWaitApp::send_batch_keyed",
            self.inner.send_batch_keyed(items),
        )
    }
    pub fn start<S: StartCall>(&self, call: S) -> StartOutcome<S::Run, NoWaitStartReason> {
        self.runtime.run("NoWaitApp::start", self.inner.start(call))
    }
    pub fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> KeyedStartOutcome<S::Run, NoWaitKeyedStartReason> {
        self.runtime
            .run("NoWaitApp::start_keyed", self.inner.start_keyed(call, key))
    }
    /// 1 to 1,000 unkeyed starts of one workflow in one transaction.
    pub fn start_batch<S: StartCall>(
        &self,
        calls: Vec<S>,
    ) -> BatchStartOutcome<S::Run, NoWaitBatchStartReason> {
        self.runtime
            .run("NoWaitApp::start_batch", self.inner.start_batch(calls))
    }
    /// 1 to 1,000 keyed starts of one workflow in one transaction.
    pub fn start_batch_keyed<S: StartCall>(
        &self,
        items: Vec<(S, Once)>,
    ) -> KeyedBatchStartOutcome<S::Run, NoWaitKeyedBatchStartReason> {
        self.runtime.run(
            "NoWaitApp::start_batch_keyed",
            self.inner.start_batch_keyed(items),
        )
    }
    /// Sends a signal to an open workflow run. A signal with a reply type goes to a durable-function run only.
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> K::Outcome<R, NoWaitSignalReason> {
        self.runtime
            .run("NoWaitApp::signal", self.inner.signal(run, signal))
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
        self.runtime.run(
            "NoWaitApp::signal_or_start",
            self.inner.signal_or_start(call, key, signal),
        )
    }
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, ReadReason> {
        self.runtime.run("NoWaitApp::state", self.inner.state(run))
    }
    /// The ref of the form that a workflow run has, from its id alone (values left encoded).
    pub fn workflow_run(
        &self,
        id: &WorkflowRunId,
    ) -> Result<crate::outcomes::EncodedWorkflowRunRef, WorkflowRunReadReason> {
        self.runtime
            .run("NoWaitApp::workflow_run", self.inner.workflow_run(id))
    }
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, PublishedReadReason> {
        self.runtime
            .run("NoWaitApp::published", self.inner.published(run, value))
    }
    /// Repairs a lost reply: finds the first call, or makes the same request now with the same run id.
    pub fn repeat<M: NoWaitRepeatable>(&self, maybe: M) -> M::NoWaitOutcome {
        self.runtime
            .run("NoWaitApp::repeat", self.inner.repeat(maybe))
    }
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> CommandOutcome<R::NoWaitCancelReason> {
        self.runtime
            .run("NoWaitApp::cancel", self.inner.cancel(run, how, reason))
    }
    pub fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        self.runtime
            .run("NoWaitApp::pause", self.inner.pause(run, reason))
    }
    pub fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        self.runtime
            .run("NoWaitApp::resume", self.inner.resume(run, reason))
    }
    pub fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> CommandOutcome<NoWaitUnblockReason> {
        self.runtime.run(
            "NoWaitApp::unblock",
            self.inner.unblock(run, quarantine, reason),
        )
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> CommandOutcome<NoWaitWorkflowCommandReason> {
        self.runtime.run(
            "NoWaitApp::fail",
            self.inner.fail(run, running_steps, reason),
        )
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> RequestEndOutcome<NoWaitRequestEndReason> {
        self.runtime.run(
            "NoWaitApp::request_end",
            self.inner.request_end(run, window, reason),
        )
    }
    pub fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> VersionMoveOutcome<NoWaitVersionMoveReason> {
        self.runtime.run(
            "NoWaitApp::move_to_version",
            self.inner.move_to_version(run, version, reason),
        )
    }
}

impl Attempt {
    pub fn output(&self) -> &OutputWriter {
        &self.output
    }
    /// The same text in every attempt of this task run and in every rerun of it: the idempotency key of an outside
    /// system that compares keys for equality.
    pub fn operation_key(&self) -> &str {
        self.inner.operation_key()
    }
    /// A number that grows with every attempt. Give it only to a store that compares tokens and refuses an older one.
    pub fn fencing_token(&self) -> u64 {
        self.inner.fencing_token()
    }
    pub fn app(&self) -> &NoWaitApp {
        &self.app
    }
    pub fn run_id(&self) -> &TaskRunId {
        self.inner.run_id()
    }
    /// 1-based attempt number.
    pub fn number(&self) -> u32 {
        self.inner.number()
    }
    /// The worker that claimed this attempt, or `AttemptWorker::RanOnTestRuntime` when the test runtime ran it.
    pub fn worker(&self) -> &AttemptWorker {
        self.inner.worker()
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        self.inner.origin()
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        self.inner.root_origin()
    }
    /// The stop request that reached the attempt, or none. The work that the body starts (a spawned task, a thread)
    /// reads the same answer as the body.
    pub fn stop_request(&self) -> StopRequestAnswer {
        self.inner.stop_request()
    }
    /// Publishes the latest value of a declared name. No outcome: Perennial records a failed publish, and the attempt
    /// goes on. A value that does not encode, a value over the stored value limit, or a name that Perennial refuses is a
    /// defect of the body.
    pub fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        self.runtime
            .run("Attempt::publish", self.inner.publish(value, current));
    }
    /// The latest value that this task run published under this name (an earlier attempt, or this one).
    pub fn read_published<V: Value>(
        &self,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, AttemptReadReason> {
        self.runtime
            .run("Attempt::read_published", self.inner.read_published(value))
    }
}

impl WorkflowContext {
    /// Runs a task as a queued step (its call carries the start bound and the priority) and waits for its end.
    pub fn run_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        self.runtime
            .run("WorkflowContext::run_step", self.inner.run_step(call))
    }
    /// As `run_step`, with 1 to 8 end hooks that start when the step ends.
    pub fn run_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        self.runtime.run(
            "WorkflowContext::run_step_with_end_hooks",
            self.inner.run_step_with_end_hooks(call, hooks),
        )
    }
    /// Starts a queued step and does not wait; wait on the [`Pending`].
    pub fn start_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
    ) -> Pending<StepOutcome<T, E>> {
        self.runtime
            .run("WorkflowContext::start_step", self.inner.start_step(call))
    }
    /// As `start_step`, with 1 to 8 end hooks.
    pub fn start_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: StepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> Pending<StepOutcome<T, E>> {
        self.runtime.run(
            "WorkflowContext::start_step_with_end_hooks",
            self.inner.start_step_with_end_hooks(call, hooks),
        )
    }
    /// Starts one queued step for each of `calls` (1 to 10,000 calls of one task) and does not wait. Gives their
    /// [`Pending`] in the order of the calls, for `wait_all_list`. A call that a full run limit or a passed start bound refuses
    /// is a step that failed; the other calls start.
    pub fn start_steps<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<StepCall<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        self.runtime.run(
            "WorkflowContext::start_steps",
            self.inner.start_steps(calls),
        )
    }
    /// As `start_steps`, with 0 to 8 end hooks for each call.
    pub fn start_steps_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        calls: Vec<CallWithEndHooks<In, T, E>>,
    ) -> Vec<Pending<StepOutcome<T, E>>> {
        self.runtime.run(
            "WorkflowContext::start_steps_with_end_hooks",
            self.inner.start_steps_with_end_hooks(calls),
        )
    }
    /// Runs a short task in the wake-up's own seat, with no queue round trip (an isolated or limited task is a check
    /// problem). Its call (`Task::inline_call`) has no deadline and no priority.
    pub fn run_inline_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: InlineStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        self.runtime.run(
            "WorkflowContext::run_inline_step",
            self.inner.run_inline_step(call),
        )
    }
    /// As `run_inline_step`, with 1 to 8 end hooks.
    pub fn run_inline_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: InlineStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        self.runtime.run(
            "WorkflowContext::run_inline_step_with_end_hooks",
            self.inner.run_inline_step_with_end_hooks(call, hooks),
        )
    }
    /// Reads and writes tables of the Perennial database in the step's transaction: once, with the record of the step.
    pub fn run_database_step<In: Value, T: Value, E: PerennialError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
    ) -> StepOutcome<T, E> {
        self.runtime.run(
            "WorkflowContext::run_database_step",
            self.inner.run_database_step(call),
        )
    }
    /// As `run_database_step`, with 1 to 8 end hooks.
    pub fn run_database_step_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &self,
        call: DatabaseStepCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> StepOutcome<T, E> {
        self.runtime.run(
            "WorkflowContext::run_database_step_with_end_hooks",
            self.inner.run_database_step_with_end_hooks(call, hooks),
        )
    }
    /// Runs a child workflow (cancelled if this run ends) and waits for its end. A graph child can end
    /// `EndJoinNotMet`.
    pub fn run_child<S: ChildCall>(&self, call: S) -> ChildOutcome<S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        self.runtime
            .run("WorkflowContext::run_child", self.inner.run_child(call))
    }
    /// As `run_child`, with 1 to 8 end hooks.
    pub fn run_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildOutcome<S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        self.runtime.run(
            "WorkflowContext::run_child_with_end_hooks",
            self.inner.run_child_with_end_hooks(call, hooks),
        )
    }
    /// Starts a child workflow and does not wait; `when_parent_ends` says whether it is cancelled or keeps running
    /// when this run ends.
    pub fn start_child<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        self.runtime.run(
            "WorkflowContext::start_child",
            self.inner.start_child(call, when_parent_ends),
        )
    }
    /// As `start_child`, with 1 to 8 end hooks.
    pub fn start_child_with_end_hooks<S: ChildCall>(
        &self,
        call: S,
        when_parent_ends: ChildAtParentEnd,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildPending<ChildOutcome<S::Run>, S::Run>
    where
        S::Run: StartCallRunTypes,
    {
        self.runtime.run(
            "WorkflowContext::start_child_with_end_hooks",
            self.inner
                .start_child_with_end_hooks(call, when_parent_ends, hooks),
        )
    }
    /// Sends a task run that lives outside this run; the run does not wait for it. Recorded, so no lost reply: one
    /// failed fact, `Err(reason)`.
    pub fn send<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
    ) -> Result<Sent<TaskRunRef<In, T, E>>, RecordedNewRunReason> {
        self.runtime
            .run("WorkflowContext::send", self.inner.send(call))
    }
    pub fn send_keyed<In: Value, T: Value, E: PerennialError>(
        &self,
        call: TaskCall<In, T, E>,
        key: Once,
    ) -> Result<KeyedSent<TaskRunRef<In, T, E>>, RecordedKeyedNewRunReason> {
        self.runtime.run(
            "WorkflowContext::send_keyed",
            self.inner.send_keyed(call, key),
        )
    }
    pub fn start<S: StartCall>(&self, call: S) -> Result<Started<S::Run>, RecordedNewRunReason> {
        self.runtime
            .run("WorkflowContext::start", self.inner.start(call))
    }
    pub fn start_keyed<S: StartCall>(
        &self,
        call: S,
        key: Once,
    ) -> Result<KeyedStarted<S::Run>, RecordedKeyedNewRunReason> {
        self.runtime.run(
            "WorkflowContext::start_keyed",
            self.inner.start_keyed(call, key),
        )
    }
    pub fn signal<W: WorkflowRef, P: Value, R: Send + 'static, K: SignalRepair>(
        &self,
        run: &W,
        signal: SignalCall<P, R, K>,
    ) -> Result<Signaled<R>, RecordedSignalReason> {
        self.runtime
            .run("WorkflowContext::signal", self.inner.signal(run, signal))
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
        self.runtime.run(
            "WorkflowContext::signal_or_start",
            self.inner.signal_or_start(call, key, signal),
        )
    }
    pub fn state<R: RunRef>(&self, run: &R) -> Result<R::Facts, RecordedReadReason> {
        self.runtime
            .run("WorkflowContext::state", self.inner.state(run))
    }
    pub fn published<R: RunRef, V: Value>(
        &self,
        run: &R,
        value: PublishedValue<V>,
    ) -> Result<PublishedReadAnswer<V>, RecordedPublishedReadReason> {
        self.runtime.run(
            "WorkflowContext::published",
            self.inner.published(run, value),
        )
    }
    /// Publishes the latest value of a declared name. No outcome. A value over the registered limit
    /// (`Cluster::stored_value_limit`) quarantines the run.
    pub fn publish<V: Value>(&self, value: PublishedValue<V>, current: V) {
        self.runtime.run(
            "WorkflowContext::publish",
            self.inner.publish(value, current),
        );
    }
    /// Sends the reply to a received signal. A second reply to one signal is a defect (a panic with
    /// `PerennialDefect`).
    pub fn reply<P, R: Value>(&self, received: &SignalReceived<P, R>, value: R) {
        self.runtime
            .run("WorkflowContext::reply", self.inner.reply(received, value));
    }
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant). A member that has not finished goes on:
    /// `ctx.unfinished(Unfinished::Stop).wait(member, until)` stops it.
    pub fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        self.runtime
            .run("WorkflowContext::wait", self.inner.wait(member, until))
    }
    /// The wait for one member with a choice of what happens to a member that has not finished.
    pub fn unfinished(&self, unfinished: Unfinished) -> UnfinishedWait<'_> {
        UnfinishedWait {
            inner: self.inner.unfinished(unfinished),
            runtime: self.runtime.clone(),
        }
    }
    /// The wait that `wait_first!` writes: `Answer` is `FirstOf2` to `FirstOf8`, by the position of the member.
    #[doc(hidden)]
    pub fn first_of_named_members<M: WaitFirstMembers>(
        &self,
        members: M,
        until: impl TimeBound,
        unfinished: Unfinished,
    ) -> M::Answer {
        self.runtime.run(
            "WorkflowContext::first_of_named_members",
            self.inner
                .first_of_named_members(members, until, unfinished),
        )
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant). The other members go on: `ctx.unfinished(Unfinished::Stop).wait_first_list(members, until)` stops them.
    pub fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        self.runtime.run(
            "WorkflowContext::wait_first_list",
            self.inner.wait_first_list(members, until),
        )
    }
    /// Waits for every pending member (1 to 8); answers their ends in order.
    pub fn wait_all<M: WaitAllMembers>(&self, pending: M) -> M::Answers {
        self.runtime
            .run("WorkflowContext::wait_all", self.inner.wait_all(pending))
    }
    /// Waits for every member (1 to 8), or stops at `until`. Never stops the other work.
    pub fn wait_all_until<M: BoundedWaitMembers>(
        &self,
        members: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answers> {
        self.runtime.run(
            "WorkflowContext::wait_all_until",
            self.inner.wait_all_until(members, until),
        )
    }
    /// Waits for every member (1 to 8), or stops early when a signal of `early` (such as `EndRequest::arrival()`) comes
    /// or `until` passes. `early` is one arrival, or a tuple of 2 to 7.
    pub fn wait_all_or_signal<M: BoundedWaitMembers, E: EarlySignals>(
        &self,
        members: M,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<M::Answers> {
        self.runtime.run(
            "WorkflowContext::wait_all_or_signal",
            self.inner.wait_all_or_signal(members, early, until),
        )
    }
    /// Waits for every pending step or child member of one type (1 to 10,000).
    #[must_use = "each member of the list ended with its own outcome"]
    pub fn wait_all_list<P: WaitAllMember>(&self, pending: Vec<P>) -> Vec<P::Answer> {
        self.runtime.run(
            "WorkflowContext::wait_all_list",
            self.inner.wait_all_list(pending),
        )
    }
    /// Waits for every member of a list of one type (1 to 10,000), or stops at `until`.
    pub fn wait_all_list_until<M: BoundedWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<Vec<M::Answer>> {
        self.runtime.run(
            "WorkflowContext::wait_all_list_until",
            self.inner.wait_all_list_until(members, until),
        )
    }
    /// As `wait_all_list_until`, stopping early when a signal of `early` comes: one arrival, or a tuple of 2 to 7.
    pub fn wait_all_list_or_signal<M: BoundedWaitMember, E: EarlySignals>(
        &self,
        members: Vec<M>,
        early: E,
        until: impl TimeBound,
    ) -> E::Answer<Vec<M::Answer>> {
        self.runtime.run(
            "WorkflowContext::wait_all_list_or_signal",
            self.inner.wait_all_list_or_signal(members, early, until),
        )
    }
    /// Asks the open steps (`StoppedByWorkflowCode`) and child runs (`CancelledByParent`) to stop. An item that ended
    /// keeps its outcome. 1 to 8 members.
    pub fn stop_steps<M: WaitAllMembers>(&self, pending: M) {
        self.runtime.run(
            "WorkflowContext::stop_steps",
            self.inner.stop_steps(pending),
        );
    }
    /// As `stop_steps`, for a list (1 to 1,000).
    pub fn stop_steps_list<P: WaitAllMember>(&self, items: Vec<P>) {
        self.runtime.run(
            "WorkflowContext::stop_steps_list",
            self.inner.stop_steps_list(items),
        );
    }
    /// Durable sleep until `until` (a `Duration` from now, or an instant).
    pub fn sleep(&self, until: impl TimeBound) {
        self.runtime
            .run("WorkflowContext::sleep", self.inner.sleep(until));
    }
    /// Runs `compute` once and records its value; a replay gives the recorded value. For a local computation that
    /// differs between runs (a random value). `compute` does no I/O and calls no Perennial (a step does I/O). Over the
    /// recorded value maximum: `InvalidCall` (`ValueTooLarge`).
    pub fn record<V: Value>(
        &self,
        compute: impl FnOnce() -> V + Send,
    ) -> Result<V, InvalidCall<RecordedValueInvalid>> {
        self.runtime
            .run("WorkflowContext::record", self.inner.record(compute))
    }
    /// The recorded current UTC time (the same in every replay).
    pub fn now(&self) -> Timestamp {
        self.runtime.run("WorkflowContext::now", self.inner.now())
    }
    /// A recorded random UUID (the same in every replay).
    pub fn new_id(&self) -> uuid::Uuid {
        self.runtime
            .run("WorkflowContext::new_id", self.inner.new_id())
    }
    /// Records and answers whether `patch` applies to this run: true in a run that first asks for it after the deploy
    /// that adds the patch, false in a run that passed that first call before the deploy. The first call decides: each
    /// later call gives the same answer, until a new segment.
    pub fn patch_applies(&self, patch: Patch) -> bool {
        self.runtime.run(
            "WorkflowContext::patch_applies",
            self.inner.patch_applies(patch),
        )
    }
    /// The steps left in the current segment before the run must roll over with `new_segment`.
    pub fn segment_steps_left(&self) -> u32 {
        self.inner.segment_steps_left()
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
        crate::durable_calls::new_segment(&self.inner.inner, D::NAME, D::VERSION, &input)
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        self.inner.origin()
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        self.inner.root_origin()
    }
    pub fn cancel<R: RunRef>(
        &self,
        run: &R,
        how: R::CancelHow,
        reason: &str,
    ) -> Result<CommandApplied, R::RecordedCancelReason> {
        self.runtime.run(
            "WorkflowContext::cancel",
            self.inner.cancel(run, how, reason),
        )
    }
    pub fn pause<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        self.runtime
            .run("WorkflowContext::pause", self.inner.pause(run, reason))
    }
    pub fn resume<W: WorkflowRef>(
        &self,
        run: &W,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        self.runtime
            .run("WorkflowContext::resume", self.inner.resume(run, reason))
    }
    pub fn unblock<W: WorkflowRef>(
        &self,
        run: &W,
        quarantine: &QuarantineId,
        reason: &str,
    ) -> Result<CommandApplied, RecordedUnblockReason> {
        self.runtime.run(
            "WorkflowContext::unblock",
            self.inner.unblock(run, quarantine, reason),
        )
    }
    /// Ends the workflow run as failed (`FailedByRun`) and cancels its open steps.
    pub fn fail<W: WorkflowRef>(
        &self,
        run: &W,
        running_steps: RunningSteps,
        reason: &str,
    ) -> Result<CommandApplied, RecordedWorkflowCommandReason> {
        self.runtime.run(
            "WorkflowContext::fail",
            self.inner.fail(run, running_steps, reason),
        )
    }
    /// Asks a durable-function run to end (`window` above 0).
    pub fn request_end<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        window: Duration,
        reason: &str,
    ) -> Result<EndRequestAnswer, RecordedRequestEndReason> {
        self.runtime.run(
            "WorkflowContext::request_end",
            self.inner.request_end(run, window, reason),
        )
    }
    /// Moves an open durable-function run to `version` (checked by replay).
    pub fn move_to_version<In, T, E>(
        &self,
        run: &DurableRunRef<In, T, E>,
        version: u16,
        reason: &str,
    ) -> Result<VersionMoveRecorded, RecordedVersionMoveReason> {
        self.runtime.run(
            "WorkflowContext::move_to_version",
            self.inner.move_to_version(run, version, reason),
        )
    }
}

impl UnfinishedWait<'_> {
    /// Waits for one member, or for `until` (a `Duration` from now, or an instant).
    pub fn wait<M: AnyWaitMember>(
        &self,
        member: M,
        until: impl TimeBound,
    ) -> BoundedWaitAnswer<M::Answer> {
        self.runtime
            .run("UnfinishedWait::wait", self.inner.wait(member, until))
    }
    /// Waits for the first member of a runtime-length list that comes, or for `until` (a `Duration` from now, or an
    /// instant).
    pub fn wait_first_list<M: AnyWaitMember>(
        &self,
        members: Vec<M>,
        until: impl TimeBound,
    ) -> FirstOfList<M::Answer> {
        self.runtime.run(
            "UnfinishedWait::wait_first_list",
            self.inner.wait_first_list(members, until),
        )
    }
}
