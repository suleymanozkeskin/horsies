//! The steps that run registered host code: the inline step of a task body, the
//! database step of a database step body, and the statements of a database
//! step body that runs in a host program.
//!
//! The core finds the body in the [`AppCode`] of the wake-up. An inline step
//! body runs with the attempt of its step in scope
//! ([`current_attempt`](crate::host::current_attempt)): the calls of its
//! `attempt.app` are fenced by the workflow run fence of the wake-up.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{mpsc, oneshot};

use crate::broker::client_family::ClientFamily;
use crate::broker::registries::HookTargetSpec;
use crate::client::connected::ConnectedScope;
use crate::client::{AttemptHandle, Connected, FaultSeam, IdClock};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::task::{RawTaskResult, RegisteredTask, TaskErrorCode};
use crate::host::attempt_scope::{with_async_attempt, with_blocking_attempt};
use crate::host::code::AppCode;
use crate::host::step_statements::{
    run_step_statement, StepStatement, StepStatementOutcome, StepStatementRefusal,
};
use crate::operations::wire::{WireCall, WireReply};
use crate::operations::CallOrigin;
use crate::operations::InlineStepFence;
use crate::refusal::ids::{TaskRunId, WorkflowRunId};
use crate::refusal::RegisteredName;
use crate::worker::executor::child_host::{current_run, HostWork, RunHandleRefused};
use crate::workflow_engine::durable::database_step::{
    DatabaseStepConfig, DatabaseStepTarget, DatabaseStepTx,
};
use crate::workflow_engine::durable::{
    DurableBodyError, DurableContext, DurableStepOutcome, InlineAttemptFacts, InlineStepBodyError,
    InlineStepConfig,
};
use crate::workflow_engine::quarantine::{CodePlace, QuarantineDetail, WakeUpFence};

/// The code that the wire calls of a wake-up run, and the app database entry
/// that its database steps send on.
pub struct HostedCode {
    pub code: Arc<AppCode>,
    pub database_app: AppDatabaseName,
    /// Where the run ids of the calls that its database steps make come from.
    pub ids: IdClock,
}

/// Whether a wake-up has registered code to run steps with.
#[derive(Clone)]
pub(crate) enum CodeAccess {
    /// The wake-up runs a borrowed body (an engine test): no step body is
    /// registered.
    NoCode,
    /// The wake-up runs the code of an app.
    Hosted(Arc<HostedCode>),
}

/// What the context calls of a wake-up use besides the engine context.
#[derive(Clone)]
pub(crate) struct HostServices {
    pub(crate) code: CodeAccess,
    pub(crate) open_step: Arc<OpenStepSlot>,
}

impl HostServices {
    /// The services of a wake-up with the given code access.
    pub(crate) fn new(code: CodeAccess) -> HostServices {
        HostServices {
            code,
            open_step: Arc::new(OpenStepSlot::default()),
        }
    }

    /// The hosted code of a step call of the task `task_name`.
    ///
    /// Errors: a quarantine `WORKFLOW_CODE_RAISED` when the wake-up has no
    /// registered code.
    fn hosted(&self, task_name: &str) -> Result<&Arc<HostedCode>, DurableBodyError> {
        match &self.code {
            CodeAccess::Hosted(hosted) => Ok(hosted),
            CodeAccess::NoCode => Err(missing_body(
                task_name,
                "this wake-up has no registered code",
            )),
        }
    }
}

/// The quarantine of a step whose body the app does not register.
fn missing_body(task_name: &str, why: &str) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::code_raised(
        CodePlace::DurableFunctionBody,
        &format!("no registered body for the step task {task_name}: {why}"),
    ))
}

/// Runs the inline step `task_name` with the registered task body.
///
/// Errors: as the engine's inline step, and a quarantine
/// `WORKFLOW_CODE_RAISED` when the app registers no body for the task.
pub(crate) async fn run_hosted_inline_step(
    context: &mut DurableContext,
    services: &HostServices,
    step: InlineStepCall,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let hosted = services.hosted(&step.task_name)?;
    let task = match hosted.code.tasks().get(&step.task_name) {
        Some(task) => task.clone(),
        None => {
            return Err(missing_body(
                &step.task_name,
                "no body is registered under the task name",
            ))
        }
    };
    let connected = Arc::new(Connected::new(
        ConnectedScope::WakeUpChild {
            pools: context.open_pools(),
            log: context.statement_log(),
        },
        context.value_codec(),
        0,
    ));
    let body = move |facts: InlineAttemptFacts, input: Vec<u8>| {
        let attempt = AttemptHandle::direct(
            CallOrigin::InlineStep(InlineStepFence {
                wake_up: WakeUpFence {
                    worker_id: facts.worker_id,
                    claim_generation: facts.claim_generation,
                },
                workflow_run: WorkflowRunId::new(facts.workflow_run_id),
                step_task_run: TaskRunId::new(facts.step_task_run_id),
            }),
            Arc::clone(&connected),
            FaultSeam::Production,
        );
        run_task_body(task.clone(), attempt, input)
    };
    context
        .inline_step_attempt(
            &step.task_name,
            step.plain_input,
            step.config,
            &step.end_hooks,
            body,
        )
        .await
}

/// The facts of one inline step call.
#[derive(Debug, Clone, PartialEq)]
pub struct InlineStepCall {
    pub task_name: String,
    pub plain_input: Vec<u8>,
    pub config: InlineStepConfig,
    pub end_hooks: Vec<HookTargetSpec>,
}

/// The facts of one database step call.
#[derive(Debug, Clone, PartialEq)]
pub struct DatabaseStepCall {
    pub task_name: String,
    pub plain_input: Vec<u8>,
    pub config: DatabaseStepConfig,
    pub end_hooks: Vec<HookTargetSpec>,
}

/// Runs `task` with `attempt` in scope and gives the end that the inline step
/// records. A panic of the body is an unhandled failure of the attempt.
async fn run_task_body(
    task: RegisteredTask,
    attempt: AttemptHandle,
    input: Vec<u8>,
) -> Result<Vec<u8>, InlineStepBodyError> {
    let raw = match task {
        RegisteredTask::Async { task, .. } => {
            let run = with_async_attempt(attempt, async move { task.execute(&input).await });
            match crate::caught_future::caught(run).await {
                Ok(raw) => raw,
                Err(panicked) => return Err(unhandled(panicked.0)),
            }
        }
        RegisteredTask::Blocking { task, .. } => {
            let scope_attempt = crate::worker::executor::child_host::run_task_attempt().ok();
            let scope_cancel = crate::worker::executor::child_host::run_cancel_signal().ok();
            let held = hold_blocking_body()?;
            let joined = tokio::task::spawn_blocking(move || {
                // Ends with the body, also when the body panics.
                let _held = held;
                let run = move || with_blocking_attempt(attempt, || task.execute(&input));
                match (scope_attempt, scope_cancel) {
                    (Some(run_attempt), Some(cancel)) => {
                        crate::worker::executor::child_host::with_blocking_inline_step_scope(
                            run_attempt,
                            cancel,
                            run,
                        )
                    }
                    _ => run(),
                }
            })
            .await;
            match joined {
                Ok(raw) => raw,
                Err(failed) => return Err(unhandled(failed.to_string())),
            }
        }
    };
    inline_end_of(raw)
}

/// The name of a blocking step body in the reports of the work of an attempt.
const BLOCKING_STEP_BODY: &str = "blocking step body";

/// Makes the blocking body that starts now work of its attempt. A stop drops
/// the future of the body and not its thread: the attempt is alive until the
/// body returned and the value was dropped. `None` when the caller runs in no
/// attempt.
///
/// Errors: the attempt takes no work, and the body must not start.
fn hold_blocking_body() -> Result<Option<HostWork>, InlineStepBodyError> {
    match current_run() {
        Ok(attempt) => attempt
            .register_host_work(BLOCKING_STEP_BODY)
            .map(Some)
            .map_err(|refused| unhandled(format!("the blocking body did not start: {refused}"))),
        Err(RunHandleRefused::NotInAnAsyncRun) => Ok(None),
    }
}

fn unhandled(message: String) -> InlineStepBodyError {
    InlineStepBodyError::Unhandled {
        message,
        retryable: true,
    }
}

/// The end of an inline step from the result of its task body. Pure.
///
/// A custom code is a declared failure; the retry policy of the step decides
/// from the code. A built-in code is an unhandled failure.
fn inline_end_of(raw: RawTaskResult) -> Result<Vec<u8>, InlineStepBodyError> {
    match raw {
        RawTaskResult::Ok(blocks) => Ok(blocks.into_vec()),
        RawTaskResult::OverBound(_) => Err(InlineStepBodyError::Unhandled {
            message: crate::core::task::result_blocks::result_over_bound_message(),
            retryable: false,
        }),
        RawTaskResult::StopRequested => Err(InlineStepBodyError::Unhandled {
            message: "an inline step body returned StopRequested: only the body of a task \
                      attempt can stop at a stop request"
                .to_owned(),
            retryable: false,
        }),
        RawTaskResult::Err(error) => match &error.error_code {
            TaskErrorCode::Custom(code) => Err(InlineStepBodyError::Declared {
                error_code: code.as_str().to_owned(),
                error_message: error.message.clone(),
                error_data: error
                    .data
                    .as_ref()
                    .map(|data| data.get().as_bytes().to_vec()),
                retryable: true,
            }),
            TaskErrorCode::BuiltIn(_) => Err(InlineStepBodyError::Unhandled {
                message: format!(
                    "{}: {}",
                    error.error_code,
                    error.message.clone().unwrap_or_default()
                ),
                retryable: true,
            }),
        },
    }
}

/// Runs the database step `task_name` with the registered database step body.
///
/// Errors: as the engine's database step, and a quarantine
/// `WORKFLOW_CODE_RAISED` when the app registers no body for the task.
pub(crate) async fn run_hosted_database_step(
    context: &mut DurableContext,
    services: &HostServices,
    step: DatabaseStepCall,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let hosted = services.hosted(&step.task_name)?;
    let name = RegisteredName::new(step.task_name.clone())
        .map_err(|refused| missing_body(&step.task_name, &refused.to_string()))?;
    let Some(body) = hosted.code.database_step(&name) else {
        return Err(missing_body(
            &step.task_name,
            "the app registers no database step body",
        ));
    };
    let target = DatabaseStepTarget {
        pool: context.step_pool(),
        app_database: hosted.database_app.clone(),
        ids: hosted.ids,
    };
    let slot = Arc::clone(&services.open_step);
    let input = step.plain_input.clone();
    context
        .database_step(
            &target,
            &step.task_name,
            step.plain_input,
            step.config,
            &step.end_hooks,
            move |tx| {
                let run = body.run(tx, input.clone());
                let slot = Arc::clone(&slot);
                Box::pin(with_step_session(slot, run))
            },
        )
        .await
}

/// The token that names the transaction of the open database step in a
/// `StepStatement` call. A step that ends or is retried makes its token stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepTxToken(u64);

impl StepTxToken {
    /// The number of the token, for a host that keeps it as a number.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The token of the number `number`. Whether it names an open step is a
    /// fact of the wake-up.
    pub const fn new(number: u64) -> StepTxToken {
        StepTxToken(number)
    }
}

/// What a caller-transaction wire call on the open database step answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepCallerOutcome {
    /// The call ran on the database step's open transaction.
    Reply(WireReply),
    /// No database step is open, or the token names an earlier one.
    NoOpenStep,
}

/// One request on its way to the transaction of the open database step.
enum StepRequest {
    Statement {
        statement: StepStatement,
        reply: oneshot::Sender<StepStatementOutcome>,
    },
    CallerWire {
        call: WireCall,
        family: ClientFamily,
        reply: oneshot::Sender<StepCallerOutcome>,
    },
}

/// The database step that is open in a wake-up: at most one, because one
/// context call runs at a time.
#[derive(Default)]
pub(crate) struct OpenStepSlot {
    next_token: AtomicU64,
    open: Mutex<Option<(StepTxToken, mpsc::Sender<StepRequest>)>>,
}

impl OpenStepSlot {
    fn open(&self, requests: mpsc::Sender<StepRequest>) -> StepTxToken {
        let token = StepTxToken(self.next_token.fetch_add(1, Ordering::AcqRel) + 1);
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = Some((token, requests));
        token
    }

    fn close(&self, token: StepTxToken) {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(&*open, Some((current, _)) if *current == token) {
            *open = None;
        }
    }

    fn requests_of(&self, token: StepTxToken) -> Option<mpsc::Sender<StepRequest>> {
        let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        match &*open {
            Some((current, requests)) if *current == token => Some(requests.clone()),
            Some(_) | None => None,
        }
    }

    /// Sends `statement` to the open step `token` and waits for its answer.
    pub(crate) async fn run_statement(
        &self,
        token: StepTxToken,
        statement: StepStatement,
    ) -> StepStatementOutcome {
        let refused = || StepStatementOutcome::Refused(StepStatementRefusal::NoOpenStep);
        let Some(requests) = self.requests_of(token) else {
            return refused();
        };
        let (reply, answer) = oneshot::channel();
        if requests
            .send(StepRequest::Statement { statement, reply })
            .await
            .is_err()
        {
            return refused();
        }
        answer.await.unwrap_or_else(|_| refused())
    }

    /// Sends a caller-transaction wire call to the open step `token` and waits
    /// for its reply.
    pub(crate) async fn run_caller_wire(
        &self,
        token: StepTxToken,
        call: WireCall,
        family: ClientFamily,
    ) -> StepCallerOutcome {
        let Some(requests) = self.requests_of(token) else {
            return StepCallerOutcome::NoOpenStep;
        };
        let (reply, answer) = oneshot::channel();
        if requests
            .send(StepRequest::CallerWire {
                call,
                family,
                reply,
            })
            .await
            .is_err()
        {
            return StepCallerOutcome::NoOpenStep;
        }
        answer.await.unwrap_or(StepCallerOutcome::NoOpenStep)
    }
}

/// Closes the open step of a token when its attempt ends.
struct OpenStepGuard {
    slot: Arc<OpenStepSlot>,
    token: StepTxToken,
}

impl Drop for OpenStepGuard {
    fn drop(&mut self) {
        self.slot.close(self.token);
    }
}

/// The statements and caller-wire calls that the body of one attempt of a
/// database step receives.
struct StepSession {
    slot: Arc<OpenStepSlot>,
    token: StepTxToken,
    requests: Mutex<Option<mpsc::Receiver<StepRequest>>>,
}

tokio::task_local! {
    static STEP_SESSION: StepSession;
}

/// Runs `attempt` of a database step with its statement session in scope.
async fn with_step_session<F: Future>(slot: Arc<OpenStepSlot>, attempt: F) -> F::Output {
    let (sender, receiver) = mpsc::channel(1);
    let token = slot.open(sender);
    let _guard = OpenStepGuard {
        slot: Arc::clone(&slot),
        token,
    };
    let session = StepSession {
        slot,
        token,
        requests: Mutex::new(Some(receiver)),
    };
    STEP_SESSION.scope(session, attempt).await
}

/// A clonable handle to the open database step's transaction for host bridges:
/// runs SQL statements and caller-wire calls on the transaction while
/// [`StepConnection::serve_while`] drives it.
#[derive(Clone)]
pub struct StepTxHandle {
    slot: Arc<OpenStepSlot>,
    token: StepTxToken,
}

impl StepTxHandle {
    /// The token that names this transaction.
    pub const fn token(&self) -> StepTxToken {
        self.token
    }

    /// Runs one SQL statement on the open database step's transaction.
    pub async fn run_statement(&self, statement: StepStatement) -> StepStatementOutcome {
        self.slot.run_statement(self.token, statement).await
    }

    /// Runs one caller-transaction wire call on the open database step's
    /// transaction.
    pub async fn run_caller_wire(&self, call: WireCall, family: ClientFamily) -> StepCallerOutcome {
        self.slot.run_caller_wire(self.token, call, family).await
    }
}

/// The transaction of the open step, joined to the statements and caller-wire
/// calls that the host sends for it.
pub struct StepConnection<'a, 'tx> {
    tx: DatabaseStepTx<'a, 'tx>,
    slot: Arc<OpenStepSlot>,
    token: StepTxToken,
    requests: mpsc::Receiver<StepRequest>,
}

/// What [`StepConnection::open`] found.
pub enum StepConnectionOpened<'a, 'tx> {
    /// The body runs as the body of a hosted database step.
    Connected(StepConnection<'a, 'tx>),
    /// The body does not run as the body of a hosted database step, or its
    /// statements are taken already. The transaction comes back.
    NoSession(DatabaseStepTx<'a, 'tx>),
}

impl<'a, 'tx> StepConnection<'a, 'tx> {
    /// Joins `tx` to the statement session of the running attempt, once per
    /// attempt.
    pub fn open(tx: DatabaseStepTx<'a, 'tx>) -> StepConnectionOpened<'a, 'tx> {
        let taken = STEP_SESSION
            .try_with(|session| {
                session
                    .requests
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    .map(|requests| (Arc::clone(&session.slot), session.token, requests))
            })
            .ok()
            .flatten();
        match taken {
            Some((slot, token, requests)) => StepConnectionOpened::Connected(StepConnection {
                tx,
                slot,
                token,
                requests,
            }),
            None => StepConnectionOpened::NoSession(tx),
        }
    }

    /// The token that names this transaction in `StepStatement` and caller-wire
    /// calls.
    pub fn token(&self) -> StepTxToken {
        self.token
    }

    /// A clonable handle that sends SQL statements and caller-wire calls to
    /// this transaction while [`Self::serve_while`] runs.
    pub fn handle(&self) -> StepTxHandle {
        StepTxHandle {
            slot: Arc::clone(&self.slot),
            token: self.token,
        }
    }

    /// Runs the statements and caller-wire calls that arrive for the token
    /// while `host_body` runs, each on the transaction, one at a time. Gives
    /// the output of `host_body` when it ends.
    pub async fn serve_while<F: Future>(mut self, host_body: F) -> F::Output {
        let mut host_body = std::pin::pin!(host_body);
        loop {
            tokio::select! {
                biased;
                output = &mut host_body => return output,
                request = self.requests.recv() => match request {
                    Some(StepRequest::Statement { statement, reply }) => {
                        let outcome = run_step_statement(&mut self.tx, &statement).await;
                        drop(reply.send(outcome));
                    }
                    Some(StepRequest::CallerWire { call, family, reply }) => {
                        let wire_reply = self.tx.run_caller_wire(call, family).await;
                        drop(reply.send(StepCallerOutcome::Reply(wire_reply)));
                    }
                    None => return host_body.await,
                },
            }
        }
    }
}
