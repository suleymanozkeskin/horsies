//! The stand-in bodies of a test runtime.
//!
//! A task of the app runs its own body (from the [`AppCode`] of the app)
//! unless a test replaced it with [`StandIns`]. A stand-in is a fake of an
//! outside call, never of perennial: the runtime claims, begins and ends every
//! attempt through the production engine, and only the body between the begin
//! and the end is the test's own.
//!
//! The runtime wraps each registered body of the app, and the wrapper asks the
//! table of stand-ins first: [`overridable_task`] for a task,
//! [`OverridableDatabaseStep`] for a database step. So a stand-in of a task
//! runs where its registered body runs, on the seat of an attempt or as an
//! inline step of a workflow. It has the timeout, the stop request and the
//! grace of that body, and it gets the [`AttemptHandle`] of its attempt, so it
//! can write output and publish values.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::runtime::Handle;
use uuid::Uuid;

use crate::client::AttemptHandle;
use perennial_core_durable::durable::database_step::{DatabaseStepBodyError, DatabaseStepTx};
use perennial_core_durable::host::running_body::run_work::{
    run_cancel_signal, run_task_attempt, with_blocking_inline_step_scope,
};
use perennial_core_durable::host::{
    current_attempt, with_blocking_attempt, DatabaseStepBody, DatabaseStepFuture,
};
use perennial_core_model::catalog::BuiltInCode;
use perennial_core_model::core::codec::JsonText;
use perennial_core_model::core::task::lineage::{AttemptOrigin, RerunEpoch};
use perennial_core_model::core::task::{
    AsyncTaskFn, AttemptPlace, BlockingTaskFn, BuiltInTaskCode, ClientEnd, FencingToken,
    RawTaskResult, RegisteredTask, ResultBlocks, TaskAttempt, TaskError, TestRunPlace,
};
use perennial_core_model::events::AttemptNumber;
use perennial_core_model::refusal::RunId;

/// What a stand-in body sees of its attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptView {
    pub task_run_id: Uuid,
    pub task_name: String,
    /// The number of this attempt, from 1.
    pub attempt: i16,
    pub max_attempts: i16,
    /// The workflow run that the task is a step of, if any.
    pub workflow_run_id: Option<Uuid>,
    /// The retention class of the claimed run. An attempt call names it: a
    /// call that names another class finds no run, and a progress write that
    /// finds none is recorded, not refused.
    pub retention_class_id: i16,
    /// The plain input bytes of the run.
    pub input: Vec<u8>,
    /// The rerun epoch of the run: none for a run that is not a rerun.
    pub rerun_epoch: RerunEpoch,
    /// What made the run: for a rerun, the run it reruns.
    pub origin: AttemptOrigin,
    /// What made the first run of the chain of the run.
    pub root_origin: AttemptOrigin,
    /// The id of the first task run of the chain of the run: its own id for
    /// a run that is not a rerun.
    pub operation_key: Uuid,
}

impl AttemptView {
    /// The number of the attempt.
    ///
    /// # Panics
    ///
    /// On a number outside its bound: a defect of the claim that built the
    /// view, which checked the number when it read the row.
    pub(crate) fn attempt_number(&self) -> AttemptNumber {
        u32::try_from(self.attempt)
            .ok()
            .and_then(|number| AttemptNumber::try_from(number).ok())
            .expect("the claimed attempt number is inside its bound")
    }

    /// The fencing token of the attempt: the token that the registered body
    /// of the same attempt reads. It grows across the retries and the reruns
    /// of one chain.
    pub fn fencing_token(&self) -> FencingToken {
        FencingToken::new(self.operation_key, self.rerun_epoch, self.attempt_number())
    }

    /// The attempt of a run whose body starts now with `input`: the facts of
    /// `attempt`, the attempt in the scope of the body. Pure.
    ///
    /// # Panics
    ///
    /// On an attempt with no database: the test runtime runs none.
    fn of_scope(task_name: &str, attempt: &TaskAttempt, input: Vec<u8>) -> Self {
        let retention_class_id = match attempt.place() {
            AttemptPlace::Claimed(claimed) => claimed.retention_class_id,
            AttemptPlace::TestRun(TestRunPlace::OfRuntimeRun { retention_class_id }) => {
                retention_class_id
            }
            AttemptPlace::TestRun(TestRunPlace::NoDatabase) => {
                unreachable!("a test runtime runs every body for a stored run")
            }
        };
        let workflow_run_id = match attempt.origin() {
            AttemptOrigin::SentByRun {
                run: RunId::Workflow(run),
                step: _,
            } => Some(run.uuid()),
            AttemptOrigin::SentByRun {
                run: RunId::Task(_),
                step: _,
            }
            | AttemptOrigin::SentByCaller
            | AttemptOrigin::ScheduledFire { .. }
            | AttemptOrigin::RerunOf { .. }
            | AttemptOrigin::EndHookOf { .. } => None,
        };
        Self {
            task_run_id: attempt.task_id(),
            task_name: task_name.to_owned(),
            attempt: i16::try_from(attempt.attempt().get())
                .expect("the attempt number of a run is inside its bound"),
            max_attempts: i16::try_from(attempt.max_retries().get().saturating_add(1))
                .expect("the attempt budget of a run is inside its bound"),
            workflow_run_id,
            retention_class_id,
            input,
            rerun_epoch: attempt.rerun_epoch(),
            origin: attempt.origin().clone(),
            root_origin: attempt.root_origin().clone(),
            operation_key: attempt.fencing_token().operation_chain_root(),
        }
    }
}

/// The declared failure of a stand-in body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandInFailure {
    pub error_code: String,
    pub error_message: Option<String>,
    pub error_data: Option<Vec<u8>>,
}

/// What a stand-in body answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StandInResult {
    /// The plain output bytes of the run.
    Completed(Vec<u8>),
    Failed(StandInFailure),
    /// The body returned a stop request. It ends as the registered body of the
    /// task with the same return.
    StopRequested,
}

/// The future of an async stand-in body.
pub type StandInFuture = Pin<Box<dyn Future<Output = StandInResult> + Send>>;

/// An async stand-in body.
pub type AsyncStandIn = Arc<dyn Fn(AttemptHandle, AttemptView) -> StandInFuture + Send + Sync>;

/// A blocking stand-in body: it runs on a thread that it may block.
pub type BlockingStandIn = Arc<dyn Fn(AttemptHandle, AttemptView) -> StandInResult + Send + Sync>;

/// A stand-in body of a database step: the host trait of the registered body.
pub type DatabaseStepStandIn = Arc<dyn DatabaseStepBody>;

/// A stand-in body of a task, by the way it runs.
#[derive(Clone)]
pub(crate) enum TaskStandIn {
    Async(AsyncStandIn),
    Blocking(BlockingStandIn),
}

/// The body of the task `task_name` in a test runtime: the stand-in of the
/// test when it set one, else `registered`. It has the form of `registered`,
/// so it runs on the same seat.
///
/// A test may put a stand-in of one form in the place of a body of the other
/// form. An async body waits for a blocking stand-in on another thread, and a
/// blocking body runs an async stand-in on its own thread, with the tokio
/// runtime of the caller of this function.
///
/// # Panics
///
/// Outside a tokio runtime.
pub(crate) fn overridable_task(
    task_name: &str,
    registered: &RegisteredTask,
    stand_ins: &StandIns,
) -> RegisteredTask {
    match registered.clone() {
        RegisteredTask::Async { task, metadata } => RegisteredTask::Async {
            task: Arc::new(OverridableAsyncTask {
                task_name: task_name.to_owned(),
                registered: task,
                stand_ins: stand_ins.clone(),
            }),
            metadata,
        },
        RegisteredTask::Blocking { task, metadata } => RegisteredTask::Blocking {
            task: Arc::new(OverridableBlockingTask {
                task_name: task_name.to_owned(),
                registered: task,
                stand_ins: stand_ins.clone(),
                runtime: Handle::current(),
            }),
            metadata,
        },
    }
}

/// The attempt that runs in the scope of the calling body, as a stand-in of
/// the task `task_name` with the plain input `input` sees it.
///
/// # Panics
///
/// Outside the scope of a body: the engine opens it before it calls a body.
fn attempt_in_scope(task_name: &str, input: Vec<u8>) -> (AttemptHandle, AttemptView) {
    let handle = current_attempt().expect("a body runs in the scope of its attempt");
    let attempt = run_task_attempt().expect("a body runs in the scope of its run");
    let view = AttemptView::of_scope(task_name, &attempt, input);
    (handle, view)
}

/// An async task body behind the stand-ins of a test.
struct OverridableAsyncTask {
    task_name: String,
    registered: Arc<dyn AsyncTaskFn>,
    stand_ins: StandIns,
}

impl AsyncTaskFn for OverridableAsyncTask {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let Some(stand_in) = self.stand_ins.task(&self.task_name) else {
            return self.registered.execute(args);
        };
        let input = args.to_vec();
        Box::pin(async move {
            let (handle, view) = attempt_in_scope(&self.task_name, input);
            match stand_in {
                TaskStandIn::Async(body) => raw_result_of(body(handle, view).await),
                TaskStandIn::Blocking(body) => on_another_thread(body, handle, view).await,
            }
        })
    }
}

/// A blocking task body behind the stand-ins of a test.
struct OverridableBlockingTask {
    task_name: String,
    registered: Arc<dyn BlockingTaskFn>,
    stand_ins: StandIns,
    /// The runtime of the test: the thread of a seat belongs to none.
    runtime: Handle,
}

impl BlockingTaskFn for OverridableBlockingTask {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        let Some(stand_in) = self.stand_ins.task(&self.task_name) else {
            return self.registered.execute(args);
        };
        let (handle, view) = attempt_in_scope(&self.task_name, args.to_vec());
        raw_result_of(match stand_in {
            TaskStandIn::Blocking(body) => body(handle, view),
            TaskStandIn::Async(body) => self.runtime.block_on(body(handle, view)),
        })
    }
}

/// Runs the blocking stand-in `body` of an async body: on a thread of the
/// blocking pool, in the scope of the calling body, which waits for it.
///
/// # Panics
///
/// With the panic of `body`.
async fn on_another_thread(
    body: BlockingStandIn,
    handle: AttemptHandle,
    view: AttemptView,
) -> RawTaskResult {
    let attempt = run_task_attempt().expect("a body runs in the scope of its run");
    let signal = run_cancel_signal().expect("a body runs in the scope of its run");
    let runtime = Handle::current();
    let thread = tokio::task::spawn_blocking(move || {
        with_blocking_inline_step_scope(attempt, signal, || {
            with_blocking_attempt(handle.clone(), runtime, || body(handle, view))
        })
    });
    match thread.await.map_err(tokio::task::JoinError::try_into_panic) {
        Ok(result) => raw_result_of(result),
        Err(Ok(panic)) => std::panic::resume_unwind(panic),
        // A blocking thread is never cancelled once it runs: the runtime ended before it began.
        Err(Err(not_run)) => RawTaskResult::Err(TaskError::of_client_end(
            ClientEnd::BeforeBodyStart,
            format!("the thread of a blocking stand-in ended with no result: {not_run}"),
        )),
    }
}

/// The result of a stand-in as the result of a task body. Pure.
fn raw_result_of(result: StandInResult) -> RawTaskResult {
    match result {
        StandInResult::Completed(output) => {
            let mut blocks = ResultBlocks::new();
            match blocks.append(&output) {
                Ok(()) => RawTaskResult::Ok(blocks),
                Err(over_bound) => RawTaskResult::OverBound(over_bound),
            }
        }
        StandInResult::Failed(failure) => RawTaskResult::Err(task_error_of(failure)),
        StandInResult::StopRequested => RawTaskResult::StopRequested,
    }
}

/// The failure of a stand-in as the error of a task body. A code or error
/// data that a task error cannot hold gives `RETURN_TYPE_MISMATCH`, as for a
/// registered body. Pure.
fn task_error_of(failure: StandInFailure) -> TaskError {
    let mismatch =
        |what: String| TaskError::from_built_in_code(BuiltInCode::ReturnTypeMismatch, what);
    let StandInFailure {
        error_code,
        error_message,
        error_data,
    } = failure;
    let message = error_message.unwrap_or_default();
    let error = match BuiltInTaskCode::parse(&error_code) {
        Some(code) => TaskError::built_in(code, message),
        None => match TaskError::custom(error_code.as_str(), message) {
            Ok(error) => error,
            Err(refused) => {
                return mismatch(format!("the error code {error_code} is refused: {refused}"))
            }
        },
    };
    let Some(bytes) = error_data else {
        return error;
    };
    match std::str::from_utf8(&bytes).map(JsonText::parse) {
        Ok(Ok(data)) => TaskError {
            data: Some(data),
            ..error
        },
        Ok(Err(refused)) => mismatch(format!("the error data is not strict JSON: {refused}")),
        Err(refused) => mismatch(format!("the error data is not UTF-8: {refused}")),
    }
}

/// The stand-in bodies of a runtime, by task name. A later registration
/// of a name replaces the earlier one.
#[derive(Clone, Default)]
pub struct StandIns {
    tasks: Arc<Mutex<HashMap<String, TaskStandIn>>>,
    database_steps: Arc<Mutex<HashMap<String, DatabaseStepStandIn>>>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock means a panic while it was held; the map is still a
    // valid value.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl StandIns {
    /// No stand-in.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs `body` in place of the body of the async task `task_name`.
    pub fn set_async(&self, task_name: &str, body: AsyncStandIn) {
        let _replaced = locked(&self.tasks).insert(task_name.to_owned(), TaskStandIn::Async(body));
    }

    /// Runs `body` in place of the body of the blocking task `task_name`.
    pub fn set_blocking(&self, task_name: &str, body: BlockingStandIn) {
        let _replaced =
            locked(&self.tasks).insert(task_name.to_owned(), TaskStandIn::Blocking(body));
    }

    /// Runs `body` in place of the body of the database step `task_name`.
    pub fn set_database_step(&self, task_name: &str, body: DatabaseStepStandIn) {
        let _replaced = locked(&self.database_steps).insert(task_name.to_owned(), body);
    }

    /// The stand-in of the queued task `task_name`, when a test set one.
    pub(crate) fn task(&self, task_name: &str) -> Option<TaskStandIn> {
        locked(&self.tasks).get(task_name).cloned()
    }

    fn database_step(&self, task_name: &str) -> Option<DatabaseStepStandIn> {
        locked(&self.database_steps).get(task_name).cloned()
    }
}

/// The body of a database step in a test runtime: the stand-in of the test
/// when it set one, else the registered body of the app.
pub(crate) struct OverridableDatabaseStep {
    task_name: String,
    registered: Option<Arc<dyn DatabaseStepBody>>,
    stand_ins: StandIns,
}

impl OverridableDatabaseStep {
    /// The body of `task_name` over its registered body (when the app
    /// registers one).
    pub(crate) fn new(
        task_name: &str,
        registered: Option<Arc<dyn DatabaseStepBody>>,
        stand_ins: StandIns,
    ) -> Self {
        Self {
            task_name: task_name.to_owned(),
            registered,
            stand_ins,
        }
    }
}

impl DatabaseStepBody for OverridableDatabaseStep {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        if let Some(stand_in) = self.stand_ins.database_step(&self.task_name) {
            return stand_in.run(tx, plain_input);
        }
        match &self.registered {
            Some(registered) => registered.run(tx, plain_input),
            None => {
                let message = format!(
                    "the app registers no body for the database step `{}`",
                    self.task_name
                );
                // The worker serves only a step that the app registered: no body ran.
                Box::pin(async move {
                    Err(DatabaseStepBodyError::ClientEnd {
                        end: ClientEnd::ClientDefect,
                        message,
                    })
                })
            }
        }
    }
}
