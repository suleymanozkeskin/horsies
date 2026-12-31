//! The steps that run registered host code: the inline step of a task body, the
//! database step of a database step body, and the statements of a database
//! step body that runs in a host program.
//!
//! The core finds the body in the [`AppCode`] of the wake-up. An inline step
//! body runs with the attempt of its step in scope
//! ([`current_attempt`](crate::host::current_attempt)). The calls of its
//! `attempt.app` run in this process, on the pool of the wake-up, which holds
//! no connection while the body runs. They build from the facts of the client
//! that serves the worker ([`HostedCode::app_facts`]), and the origin of each
//! is the step, with the fence of the wake-up.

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

use crate::durable::database_step::{DatabaseStepConfig, DatabaseStepTarget, DatabaseStepTx};
use crate::durable::frontier::refused_input::StepAboveStoredMaximum;
use crate::durable::step_without_body::{BodyNotRun, InProcessStep, StepWithoutBody};
use crate::durable::{
    CallInput, DurableBodyError, DurableContext, DurableStepOutcome, InlineAttemptFacts,
    InlineStepBodyError, InlineStepConfig,
};
use crate::host::attempt_scope::{with_async_attempt, with_blocking_attempt};
use crate::host::code::{AppCode, DatabaseStepBody};
use crate::host::returned_output::{code_of_fault, output_refused_message};
use crate::host::running_body::host_seat::run_on_host_seat;
use crate::host::running_body::run_work::{
    current_run, run_cancel_signal, run_task_attempt, with_blocking_inline_step_scope, HostWork,
    RunCancelSignal, RunHandleRefused,
};
use crate::host::step_statements::{
    outcome_of_step_statement, StepStatement, StepStatementOutcome, StepStatementRefusal,
};
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::declarations::HookTargetSpec;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::task::result_blocks::result_over_bound_error;
use perennial_core_model::core::task::{
    BuiltInTaskCode, ClientEnd, RawTaskResult, RefusedOutcome, RegisteredTask, TaskError,
    TaskErrorCode,
};
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_model::refusal::ids::{TaskRunId, WorkflowRunId};
use perennial_core_model::refusal::RegisteredName;
use perennial_core_operations::client_calls::attempt::{
    AttemptApp, AttemptAppFacts, AttemptHandle,
};
use perennial_core_operations::operations::wire::{WireCall, WireReply};
use perennial_core_operations::operations::CallOrigin;
use perennial_core_operations::operations::InlineStepFence;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::workflow_engine::quarantine::{CodePlace, QuarantineDetail};

/// The code that the wire calls of a wake-up run, the app database entry that
/// its database steps send on, and what the calls of its inline steps run with.
pub struct HostedCode {
    pub code: Arc<AppCode>,
    pub database_app: AppDatabaseName,
    /// The facts of the client that serves the worker: the `attempt.app` calls
    /// of its inline steps build from them. The run ids of the calls that its
    /// database steps make come from the same clock.
    pub app_facts: AttemptAppFacts,
    /// The fault seam of the calls of its inline steps.
    pub faults: FaultSeam,
}

#[cfg(any(test, feature = "test-support"))]
impl HostedCode {
    /// The code `code` of a wake-up in a child of a test worker.
    pub fn of_test(code: Arc<AppCode>) -> HostedCode {
        use crate::durable::database_step_app_database;
        use perennial_core_operations::operations::wire::operation::BuildFacts;

        HostedCode {
            code,
            database_app: database_step_app_database(),
            app_facts: AttemptAppFacts::of_worker(BuildFacts::of_test()),
            faults: FaultSeam::Production,
        }
    }
}

/// The registered code that the step calls of a body find their step bodies
/// in.
#[derive(Clone)]
pub enum CodeAccess {
    /// A borrowed body (an engine test): no step body is registered.
    NoCode,
    /// The replay test of a run on the code of a build. A step call finds
    /// whether the build has its body, and no step body runs.
    ReplayTest(Arc<AppCode>),
    /// The wake-up runs the code of an app.
    Hosted(Arc<HostedCode>),
}

/// What the context calls of a wake-up use besides the engine context.
#[derive(Clone)]
pub struct HostServices {
    pub code: CodeAccess,
    pub(crate) open_step: Arc<OpenStepSlot>,
}

impl HostServices {
    /// The services of a wake-up with the given code access.
    pub fn new(code: CodeAccess) -> HostServices {
        HostServices {
            code,
            open_step: Arc::new(OpenStepSlot::default()),
        }
    }

    /// Whether the calls run in a replay test, which runs no step body. Pure.
    pub fn is_replay_test(&self) -> bool {
        match &self.code {
            CodeAccess::ReplayTest(_) => true,
            CodeAccess::Hosted(_) | CodeAccess::NoCode => false,
        }
    }

    /// The hosted code, and the step body that `find` finds in it, for a call
    /// of the step task `task_name`.
    ///
    /// Errors: why no body runs.
    fn body_to_run<B>(
        &self,
        task_name: &str,
        find: impl FnOnce(&AppCode) -> Result<B, QuarantineDetail>,
    ) -> Result<(&Arc<HostedCode>, B), BodyNotRun> {
        match &self.code {
            CodeAccess::Hosted(hosted) => match find(&hosted.code) {
                Ok(body) => Ok((hosted, body)),
                Err(missing) => Err(BodyNotRun::Missing(missing)),
            },
            CodeAccess::ReplayTest(code) => match find(code) {
                Ok(_not_run) => Err(BodyNotRun::InReplayTest),
                Err(missing) => Err(BodyNotRun::Missing(missing)),
            },
            CodeAccess::NoCode => Err(BodyNotRun::Missing(missing_body(
                task_name,
                "this wake-up has no registered code",
            ))),
        }
    }

    /// The hosted code and the registered task of an inline step.
    ///
    /// Errors: why no body runs.
    fn inline_step_task(
        &self,
        task_name: &str,
    ) -> Result<(&Arc<HostedCode>, RegisteredTask), BodyNotRun> {
        self.body_to_run(task_name, |code| match code.tasks().get(task_name) {
            Some(task) => Ok(task.clone()),
            None => Err(missing_body(
                task_name,
                "no body is registered under the task name",
            )),
        })
    }

    /// The hosted code and the registered body of a database step.
    ///
    /// Errors: why no body runs.
    fn database_step_body(
        &self,
        task_name: &str,
    ) -> Result<(&Arc<HostedCode>, Arc<dyn DatabaseStepBody>), BodyNotRun> {
        self.body_to_run(task_name, |code| {
            RegisteredName::check(task_name)
                .map_err(|refused| missing_body(task_name, &refused.to_string()))?;
            match code.database_step_by_str(task_name) {
                Some(body) => Ok(body),
                None => Err(missing_body(
                    task_name,
                    "the app registers no database step body",
                )),
            }
        })
    }
}

/// The quarantine detail of a listed step whose body this process does not
/// register.
fn missing_body(task_name: &str, why: &str) -> QuarantineDetail {
    QuarantineDetail::code_raised(
        CodePlace::DurableFunctionBody,
        &format!("no registered body for the step task {task_name}: {why}"),
    )
}

/// Runs the inline step `task_name` with the registered task body. The attempt
/// of the body serves `attempt.app` from the facts of the hosted code. A step
/// with a recorded outcome gives it again and needs no body.
///
/// Errors: as the engine's inline step. A task with no body in this process
/// quarantines the run: with `STEP_NOT_IN_DEFINITIONS` when the definitions do
/// not list it, and with `WORKFLOW_CODE_RAISED` when they do.
pub(crate) async fn run_hosted_inline_step(
    context: &mut DurableContext,
    services: &HostServices,
    step: InlineStepCall,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let (hosted, task) = match services.inline_step_task(&step.task_name) {
        Ok(registered) => registered,
        Err(not_run) => {
            let call = StepWithoutBody {
                form: InProcessStep::Inline,
                task_name: &step.task_name,
                plain_input: step.plain_input.replay_bytes(),
                not_run,
            };
            return context.step_without_body(call).await;
        }
    };
    let input = match step.plain_input {
        CallInput::Json(text) => text,
        CallInput::AboveStoredMaximum => {
            let refused = StepAboveStoredMaximum {
                task_name: &step.task_name,
                candidates: &step.config.candidates,
                end_hooks: &step.end_hooks,
            };
            return context
                .step_above_stored_maximum(InProcessStep::Inline, refused)
                .await;
        }
    };
    let pools = context.open_pools();
    let log = context.statement_log();
    let codec = context.value_codec();
    let mut connected: Option<Arc<Connected>> = None;
    let task_name = step.task_name.as_str();
    let body = move |facts: InlineAttemptFacts, input: Vec<u8>| {
        let connected = connected.get_or_insert_with(|| {
            Arc::new(Connected::new(
                ConnectedScope::WakeUpChild {
                    pools: Arc::clone(&pools),
                    log,
                },
                Arc::clone(&codec),
            ))
        });
        let attempt = AttemptHandle::direct(
            CallOrigin::InlineStep(InlineStepFence {
                wake_up: WakeUpFence {
                    worker_id: facts.worker_id,
                    claim_generation: facts.claim_generation,
                },
                workflow_run: WorkflowRunId::new(facts.workflow_run_id),
                step_task_run: TaskRunId::new(facts.step_task_run_id),
            }),
            Arc::clone(connected),
            hosted.faults.clone(),
        )
        .serving_app(AttemptApp::OfClient(hosted.app_facts.clone()));
        run_task_body(task_name, task.clone(), attempt, input)
    };
    context
        .inline_step_attempt(&step.task_name, input, step.config, &step.end_hooks, body)
        .await
}

/// The facts of one inline step call.
#[derive(Debug, Clone, PartialEq)]
pub struct InlineStepCall {
    pub task_name: String,
    pub plain_input: CallInput,
    pub config: InlineStepConfig,
    pub end_hooks: Vec<HookTargetSpec>,
}

/// The facts of one database step call.
#[derive(Debug, Clone, PartialEq)]
pub struct DatabaseStepCall {
    pub task_name: String,
    pub plain_input: CallInput,
    pub config: DatabaseStepConfig,
    pub end_hooks: Vec<HookTargetSpec>,
}

/// Runs `task`, the body of the task `task_name`, with `attempt` in scope and
/// gives the end that the inline step records. A panic of the body is an
/// unhandled failure of the attempt.
async fn run_task_body(
    task_name: &str,
    task: RegisteredTask,
    attempt: AttemptHandle,
    input: Vec<u8>,
) -> Result<Vec<u8>, InlineStepBodyError> {
    let raw = match task {
        RegisteredTask::Async { task, .. } => {
            let run = with_async_attempt(attempt, async move {
                let fut = task.execute(&input);
                drop(input);
                fut.await
            });
            match perennial_core_model::caught_future::caught(run).await {
                Ok(raw) => raw,
                Err(panicked) => return Err(unhandled(panicked.0)),
            }
        }
        RegisteredTask::Blocking { task, .. } => {
            let scope_attempt = run_task_attempt().ok();
            let scope_cancel = run_cancel_signal().ok();
            let held = hold_blocking_body()?;
            let runtime = tokio::runtime::Handle::current();
            let joined = tokio::task::spawn_blocking(move || {
                // Ends with the body, also when the body panics.
                let _held = held;
                let signal = scope_cancel.clone().unwrap_or_default();
                let on = runtime.clone();
                let tell = |report| signal.note_host_seat(report);
                let run = || with_blocking_attempt(attempt, runtime, || task.execute(&input));
                run_on_host_seat(&on, task.as_ref(), &signal, tell, || {
                    match (scope_attempt, scope_cancel) {
                        (Some(run_attempt), Some(cancel)) => {
                            with_blocking_inline_step_scope(run_attempt, cancel, run)
                        }
                        _ => run(),
                    }
                })
            })
            .await;
            // A blocking thread is never cancelled once it runs: a cancel is a runtime that
            // ended before the body began, and a panic is of the body.
            match joined {
                Ok(raw) => raw,
                Err(failed) if failed.is_panic() => return Err(unhandled(failed.to_string())),
                Err(failed) => {
                    return Err(client_end(
                        ClientEnd::BeforeBodyStart,
                        format!("the blocking body did not begin: {failed}"),
                    ))
                }
            }
        }
    };
    inline_end_of(task_name, raw)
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
            .map_err(|refused| {
                client_end(
                    ClientEnd::BeforeBodyStart,
                    format!("the blocking body did not start: {refused}"),
                )
            }),
        Err(RunHandleRefused::NotInAnAsyncRun) => Ok(None),
    }
}

fn unhandled(message: String) -> InlineStepBodyError {
    InlineStepBodyError::Unhandled {
        message,
        retryable: true,
    }
}

/// The failure of an inline step that the host ended as `end`, with `message`,
/// because the body did not end it itself.
fn client_end(end: ClientEnd, message: String) -> InlineStepBodyError {
    InlineStepBodyError::BuiltIn {
        error_code: BuiltInTaskCode::of_catalog_code(end.code()),
        error_message: Some(message),
        error_data: None,
        retryable: true,
    }
}

/// The end of an inline step on the task `task_name`, from the result of its
/// task body. Pure.
///
/// A result above the bound of a result value fails the step with the error
/// that it gives a queued attempt. The body gives it in one of two forms: an
/// output that its blocks refused, or a value whose length is above the bound.
fn inline_end_of(task_name: &str, raw: RawTaskResult) -> Result<Vec<u8>, InlineStepBodyError> {
    let above_the_bound =
        || failed_end_of(result_over_bound_error(task_name, &RefusedOutcome::Value));
    match raw {
        RawTaskResult::Ok(blocks) if blocks.is_above_the_result_bound() => Err(above_the_bound()),
        RawTaskResult::Ok(blocks) => match blocks.check_output() {
            Ok(()) => Ok(blocks.into_vec()),
            Err(refused) => Err(failed_end_of(TaskError::from_built_in_code(
                code_of_fault(refused.fault()),
                output_refused_message(refused.fault(), &refused),
            ))),
        },
        RawTaskResult::OverBound(_) => Err(above_the_bound()),
        RawTaskResult::StopRequested => Err(InlineStepBodyError::StopRequested),
        RawTaskResult::Err(error) => Err(failed_end_of(error)),
    }
}

/// The end of an inline step whose task body failed with `error`. Pure.
///
/// A custom code is a declared failure. A built-in code (a returned failed
/// outcome, an output that does not encode) stays the code of the step. The
/// retry policy of the step decides from the code.
fn failed_end_of(error: TaskError) -> InlineStepBodyError {
    let error_data = error
        .data
        .map(perennial_core_model::core::codec::JsonText::into_bytes);
    match error.error_code {
        TaskErrorCode::Custom(code) => InlineStepBodyError::Declared {
            error_code: code.as_str().to_owned(),
            error_message: error.message,
            error_data,
            retryable: true,
        },
        TaskErrorCode::BuiltIn(error_code) => InlineStepBodyError::BuiltIn {
            error_code,
            error_message: error.message,
            error_data,
            retryable: true,
        },
    }
}

#[cfg(test)]
mod end_of_a_task_body_tests {
    use super::*;
    use perennial_core_model::core::task::{ResultBlocks, MAX_RESULT_VALUE_BYTES};

    /// Both forms of a result above the bound fail the step with the code, the
    /// message and the data of a queued attempt. The retry policy of the step
    /// decides from the code.
    #[test]
    fn a_result_above_the_bound_fails_the_step_as_it_fails_a_queued_attempt() {
        let refused = ResultBlocks::with_bound(4)
            .append(b"12345")
            .expect_err("the output is above the bound of its blocks");
        let above =
            usize::try_from(MAX_RESULT_VALUE_BYTES).expect("the bound fits the address space") + 1;
        for raw in [
            RawTaskResult::OverBound(refused),
            // Zeros that no code reads: the length decides.
            RawTaskResult::Ok(ResultBlocks::from_vec(vec![0_u8; above])),
        ] {
            let failed = match inline_end_of("work.inline", raw) {
                Err(failed) => failed,
                // The value is above 1 GiB: the message gives its length.
                Ok(value) => panic!("a value of {} bytes ended the step", value.len()),
            };
            let InlineStepBodyError::BuiltIn {
                error_code,
                error_message,
                error_data,
                retryable,
            } = failed
            else {
                panic!("the step ends with a built-in code: {failed:?}")
            };
            assert_eq!(error_code.as_str(), "RESULT_TOO_LARGE");
            assert_eq!(
                error_message,
                Some(format!(
                    "the result is above the {MAX_RESULT_VALUE_BYTES} byte bound"
                ))
            );
            let data: serde_json::Value =
                serde_json::from_slice(&error_data.expect("the error names the bound"))
                    .expect("the data is JSON");
            assert_eq!(
                data,
                serde_json::json!({
                    "task_name": "work.inline",
                    "result_bytes_above": MAX_RESULT_VALUE_BYTES,
                    "refused_outcome": "value",
                })
            );
            assert!(retryable);
        }
    }

    #[test]
    fn failed_end_of_moves_error_data_without_copy() {
        let payload = format!("\"{}\"", "a".repeat(65_536));
        let json =
            perennial_core_model::core::codec::JsonText::parse(&payload).expect("valid json");
        let original_ptr = json.get().as_ptr();
        let mut error = TaskError::from_built_in_code(
            perennial_core_model::catalog::BuiltInCode::UnhandledException,
            "boom",
        );
        error.data = Some(json);

        let InlineStepBodyError::BuiltIn {
            error_data: Some(bytes),
            ..
        } = failed_end_of(error)
        else {
            panic!("expected built-in error with data");
        };
        assert_eq!(
            bytes.as_ptr(),
            original_ptr,
            "failed_end_of must move JsonText bytes without copying"
        );
    }

    #[test]
    fn registered_name_check_and_borrow_lookup_make_zero_allocs() {
        use std::collections::BTreeMap;

        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let mut map = BTreeMap::new();
        map.insert(
            RegisteredName::new("db.step.one".to_owned()).expect("valid name"),
            1_u8,
        );
        let before = alloc_count_of_this_thread();
        for _ in 0..100 {
            RegisteredName::check("db.step.one").expect("valid");
            assert_eq!(map.get("db.step.one"), Some(&1_u8));
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "RegisteredName::check + Borrow<str> lookup must make 0 heap allocs, got {allocs}"
        );
    }
}

/// Runs the database step `task_name` with the registered database step body. A
/// step with a recorded outcome gives it again and needs no body.
///
/// Errors: as the engine's database step. A task with no body in this process
/// quarantines the run: with `STEP_NOT_IN_DEFINITIONS` when the definitions do
/// not list it, and with `WORKFLOW_CODE_RAISED` when they do.
pub(crate) async fn run_hosted_database_step(
    context: &mut DurableContext,
    services: &HostServices,
    step: DatabaseStepCall,
) -> Result<DurableStepOutcome, DurableBodyError> {
    let (hosted, body) = match services.database_step_body(&step.task_name) {
        Ok(registered) => registered,
        Err(not_run) => {
            let call = StepWithoutBody {
                form: InProcessStep::Database,
                task_name: &step.task_name,
                plain_input: step.plain_input.replay_bytes(),
                not_run,
            };
            return context.step_without_body(call).await;
        }
    };
    let input = match step.plain_input {
        CallInput::Json(text) => text,
        CallInput::AboveStoredMaximum => {
            let refused = StepAboveStoredMaximum {
                task_name: &step.task_name,
                candidates: &step.config.candidates,
                end_hooks: &step.end_hooks,
            };
            return context
                .step_above_stored_maximum(InProcessStep::Database, refused)
                .await;
        }
    };
    let target = DatabaseStepTarget {
        pool: context.step_pool(),
        app_database: hosted.database_app.clone(),
        ids: hosted.app_facts.build_facts().ids,
    };
    let slot = Arc::clone(&services.open_step);
    let body_input = input.clone();
    context
        .database_step(
            &target,
            &step.task_name,
            input,
            step.config,
            &step.end_hooks,
            move |tx| {
                let run = body.run(tx, body_input.clone());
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
    pub async fn run_caller_wire(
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
                        let outcome = outcome_of_step_statement(&mut self.tx, &statement).await;
                        drop(reply.send(outcome));
                    }
                    Some(StepRequest::CallerWire { call, family, reply }) => {
                        let wire_reply = self.tx.reply_of_caller_call(call, family).await;
                        drop(reply.send(StepCallerOutcome::Reply(wire_reply)));
                    }
                    None => return host_body.await,
                },
            }
        }
    }
}
