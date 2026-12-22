//! The adapters from the typed definitions to the core host traits: the stored value type checks, the graph builder,
//! the value codec and the child start hook.
//!
//! The registered bodies of tasks, database steps and durable functions (`async_task_body`, `blocking_task_body`,
//! `database_step_body`, `blocking_database_step_body`, `async_durable_body`, `blocking_durable_body`) read the
//! attempt and the workflow context, so they are written with `context.rs`; their signatures are the ones that
//! `Definitions` registers.

use std::any::Any;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use horsies_core::catalog::BuiltInCode as CoreBuiltInCode;
use horsies_core::check::CheckText;
use horsies_core::host::{
    AppCodec, AsyncTaskFn, BlockingTaskFn, ChildHookFailure, ChildStartHook, CodePlace,
    DatabaseStepBody, DatabaseStepBodyError, DatabaseStepFuture, DatabaseStepTx, DurableBody,
    DurableBodyError, DurableBodyFuture, DurableBodyResult, DurableContextHandle,
    GraphBuildContext, GraphBuildFuture, GraphBuilder, HostBodyEnd, NamedChildStartHook,
    QuarantineDetail, RawTaskResult, RegisteredTask, ResultBlocks, ReturnedFailedOutcome,
    StoredValueTypeCheck, TaskError, TaskMetadata, TypeMismatch, UnreadableRecord,
};
use horsies_core::refusal::BoundedText;
use horsies_core::values::{
    CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
    ValueCodec as CoreValueCodec,
};
use serde::de::DeserializeOwned;

use crate::blocking_forms;
use crate::client::{ChildProcessStart, CodecContext, CodecRole, CodecRoot, Decoded, ValueCodec};
use crate::context::{
    Attempt, AttemptCallFailure, AttemptStop, CallFailure, RunStop, StepNotCompleted,
    WorkflowContext,
};
use crate::definitions::{
    BlockingDatabaseStepTask, BlockingDurableFunction, BlockingTask, DatabaseStepTask,
    DurableFunction, Graph, HorsiesError, Task,
};
use crate::durable_calls::SuspendMode;
use crate::panics::{self, DefectPayload, UnreadableRecordDefect};
use crate::reasons::{
    FailedOutcome, Reason, ReasonSubject, ReturnedDeclaredError, ReturnedOutcome,
};
use crate::registry::CallSpecs;
use crate::runs::{TaskRunId, WorkflowRunId};

/// The error value of a task as the task error that the core stores: its code, and its value as the error data.
pub(crate) fn task_error_of<E: HorsiesError>(error: &E) -> TaskError {
    let code = error.code();
    let message = format!("the task failed with the declared error {code}");
    let stored = match TaskError::custom(code, message) {
        Ok(stored) => stored,
        Err(refused) => {
            return TaskError::from_built_in_code(
                CoreBuiltInCode::ReturnTypeMismatch,
                format!("the declared error code {code} is refused: {refused}"),
            );
        }
    };
    match serde_json::to_string(error).map(|text| horsies_core::values::JsonText::parse(&text)) {
        Ok(Ok(data)) => TaskError {
            data: Some(data),
            ..stored
        },
        Ok(Err(refused)) => TaskError::from_built_in_code(
            CoreBuiltInCode::ReturnTypeMismatch,
            format!("the data of the declared error {code} is not strict JSON: {refused}"),
        ),
        Err(cause) => TaskError::from_built_in_code(
            CoreBuiltInCode::ReturnTypeMismatch,
            format!("the declared error {code} does not encode: {cause}"),
        ),
    }
}

/// The core's record of a failed outcome that a body returned: its call, its kind and its reason code. The core
/// makes the message, so the three clients give one message form. A call, kind or code that the core refuses (empty,
/// or longer than a definition name) is a defect.
fn returned_failed_outcome(
    call: &ReasonSubject,
    kind: &str,
    reason_code: &str,
    cause: &ReturnedOutcome,
) -> ReturnedFailedOutcome {
    let error_data = crate::error_codec::returned_outcome_envelope_bytes(cause);
    let returned = match ReturnedFailedOutcome::new(&format!("{:?}", call.call), kind, reason_code)
    {
        Ok(returned) => returned,
        Err(refused) => crate::link::defect(
            "returned failed outcome".to_owned(),
            format!(
                "the core refuses the call, kind or reason code of the failed outcome: {refused:?}"
            ),
        ),
    };
    match returned.with_error_data(error_data) {
        Ok(returned) => returned,
        Err(refused) => crate::link::defect(
            "returned failed outcome".to_owned(),
            format!("the core refuses the encoded error data of the failed outcome: {refused}"),
        ),
    }
}

/// The task error of a body that returned the failed outcome of one of its calls (`?` on the call): the built-in code
/// `FailedOutcomeReturned`, with the message that the core makes.
fn failed_outcome_returned_error(failure: &AttemptCallFailure) -> TaskError {
    let (outcome, reason) = match failure {
        AttemptCallFailure::Not { outcome, reason }
        | AttemptCallFailure::Maybe {
            outcome, reason, ..
        } => (outcome, reason),
    };
    let cause = ReturnedOutcome::FailedOutcome(FailedOutcome {
        code: reason.code,
        detail: reason.detail.clone(),
    });
    returned_failed_outcome(
        &reason.subject,
        &format!("{outcome:?}"),
        reason.code.text(),
        &cause,
    )
    .into_task_error()
}

/// The result of a body that stopped with `stop`. `AttemptStop::Stopped` is the clean end after a stop request: the
/// core ends the attempt as `StoppedAtStopRequest` when a stop was signalled at the return.
fn result_of_stop<E: HorsiesError>(stop: &AttemptStop<E>) -> RawTaskResult {
    match stop {
        AttemptStop::Failed(error) => RawTaskResult::Err(task_error_of(error)),
        AttemptStop::CallFailed(failure) => {
            RawTaskResult::Err(failed_outcome_returned_error(failure))
        }
        AttemptStop::Stopped(_requested) => RawTaskResult::StopRequested,
    }
}

/// The result of a body that returned `output`.
fn result_of_output<T: serde::Serialize>(output: &T) -> RawTaskResult {
    let bytes = match serde_json::to_vec(output) {
        Ok(bytes) => bytes,
        Err(cause) => {
            return RawTaskResult::Err(TaskError::from_built_in_code(
                CoreBuiltInCode::ReturnTypeMismatch,
                format!("the output does not encode as JSON: {cause}"),
            ));
        }
    };
    let mut blocks = ResultBlocks::new();
    match blocks.append(&bytes) {
        Ok(()) => RawTaskResult::Ok(blocks),
        Err(over_bound) => RawTaskResult::OverBound(over_bound),
    }
}

fn unreadable_input(cause: &serde_json::Error) -> RawTaskResult {
    RawTaskResult::Err(TaskError::from_built_in_code(
        CoreBuiltInCode::StoredInputUnreadable,
        format!("the stored input does not read as the input type: {cause}"),
    ))
}

struct AsyncBodyOf<D> {
    specs: Arc<CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

impl<D: Task> AsyncTaskFn for AsyncBodyOf<D> {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = serde_json::from_slice::<D::Input>(args);
        let specs = Arc::clone(&self.specs);
        Box::pin(async move {
            let input = match input {
                Ok(input) => input,
                Err(cause) => return unreadable_input(&cause),
            };
            let attempt = Attempt::of_current_scope(specs);
            match panics::caught_defect(D::run(attempt, input)).await {
                Ok(Ok(output)) => result_of_output(&output),
                Ok(Err(stop)) => result_of_stop(&stop),
                // The child host reads the text from its panic hook record, so raise a text panic.
                Err(defect) => std::panic::panic_any(defect.into_raised().text()),
            }
        })
    }
}

struct BlockingBodyOf<D> {
    specs: Arc<CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingTask> BlockingTaskFn for BlockingBodyOf<D> {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        let input = match serde_json::from_slice::<D::Input>(args) {
            Ok(input) => input,
            Err(cause) => return unreadable_input(&cause),
        };
        let attempt =
            blocking_forms::Attempt::of(Attempt::of_current_scope(Arc::clone(&self.specs)));
        match panics::catch_defect(|| D::run(attempt, input)) {
            Ok(Ok(output)) => result_of_output(&output),
            Ok(Err(stop)) => result_of_stop(&stop),
            Err(defect) => std::panic::panic_any(defect.into_raised().text()),
        }
    }
}

/// The registered body of the async task `D`.
pub(crate) fn async_task_body<D: Task>(specs: Arc<CallSpecs>) -> RegisteredTask {
    RegisteredTask::Async {
        task: Arc::new(AsyncBodyOf::<D> {
            specs,
            definition: PhantomData,
        }),
        metadata: TaskMetadata::in_module(module_path!()),
    }
}

/// The registered body of the blocking task `D`.
pub(crate) fn blocking_task_body<D: BlockingTask>(specs: Arc<CallSpecs>) -> RegisteredTask {
    RegisteredTask::Blocking {
        task: Arc::new(BlockingBodyOf::<D> {
            specs,
            definition: PhantomData,
        }),
        metadata: TaskMetadata::in_module(module_path!()),
    }
}

/// The declared failure of a step body that ended with the error `error`.
fn step_declared_error<E: HorsiesError>(error: &E) -> DatabaseStepBodyError {
    let code = error.code();
    match serde_json::to_vec(error) {
        Ok(data) => DatabaseStepBodyError::Declared {
            error_code: code.to_owned(),
            error_message: Some(format!("the task failed with the declared error {code}")),
            error_data: Some(data),
        },
        Err(cause) => DatabaseStepBodyError::Declared {
            error_code: CoreBuiltInCode::ReturnTypeMismatch.as_str().to_owned(),
            error_message: Some(format!(
                "the declared error {code} does not encode: {cause}"
            )),
            error_data: None,
        },
    }
}

/// The failure of a step body whose stored input does not read as the input type.
fn step_unreadable_input(cause: &serde_json::Error) -> DatabaseStepBodyError {
    DatabaseStepBodyError::Declared {
        error_code: CoreBuiltInCode::StoredInputUnreadable.as_str().to_owned(),
        error_message: Some(format!(
            "the stored input does not read as the input type: {cause}"
        )),
        error_data: None,
    }
}

/// The plain output bytes of a step body that returned `output`.
fn step_output_bytes<T: serde::Serialize>(output: &T) -> Result<Vec<u8>, DatabaseStepBodyError> {
    serde_json::to_vec(output).map_err(|cause| DatabaseStepBodyError::Declared {
        error_code: CoreBuiltInCode::ReturnTypeMismatch.as_str().to_owned(),
        error_message: Some(format!("the output does not encode as JSON: {cause}")),
        error_data: None,
    })
}

/// The end of a step body: its output or declared error, unless a statement of the body failed in a way that decides
/// how the core ends the attempt (a lost connection, a statement that was not sent, a time bound).
fn step_end<T: serde::Serialize, E: HorsiesError>(
    result: Result<T, E>,
    deciding_failure: Option<horsies_core::db::StatementFailure>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    if let Some(failure) = deciding_failure {
        return Err(DatabaseStepBodyError::Sql(failure));
    }
    match result {
        Ok(output) => step_output_bytes(&output),
        Err(error) => Err(step_declared_error(&error)),
    }
}

/// The body of an async database step: `body` runs on a caller transaction over the step's transaction.
pub(crate) fn run_async_step<'a, 'tx, In, Out, Err, F>(
    specs: Arc<CallSpecs>,
    tx: DatabaseStepTx<'a, 'tx>,
    plain_input: Vec<u8>,
    body: F,
) -> DatabaseStepFuture<'a>
where
    In: DeserializeOwned + Send + 'static,
    Out: serde::Serialize + Send + 'static,
    Err: HorsiesError,
    F: for<'c> FnOnce(
            &'c mut crate::CallerTransaction<'c>,
            In,
        ) -> Pin<Box<dyn Future<Output = Result<Out, Err>> + Send + 'c>>
        + Send
        + 'a,
{
    Box::pin(async move {
        let mut tx = tx;
        let input = serde_json::from_slice::<In>(&plain_input)
            .map_err(|cause| step_unreadable_input(&cause))?;
        let (requests, jobs) = crate::step_connection::step_channel();
        let connection = crate::StepConnection::of_requests(requests);
        let mut transaction = crate::CallerTransaction::of_step(specs, connection);
        let user = body(&mut transaction, input);
        let (result, deciding_failure) =
            crate::step_connection::serve_step(&mut tx, jobs, panics::caught_panic(user)).await;
        match result {
            Ok(result) => step_end(result, deciding_failure),
            Err(payload) => Err(step_unhandled(payload.as_ref())),
        }
    })
}

/// The database step error of a body that panicked: the step ends as an unhandled exception of the body.
fn step_unhandled(payload: &(dyn Any + Send)) -> DatabaseStepBodyError {
    DatabaseStepBodyError::Unhandled(panics::payload_text(payload))
}

/// The body of a blocking database step: `body` runs on a blocking thread, on a blocking caller transaction over the
/// step's transaction.
pub(crate) fn run_blocking_step<'a, 'tx, In, Out, Err, F>(
    specs: Arc<CallSpecs>,
    tx: DatabaseStepTx<'a, 'tx>,
    plain_input: Vec<u8>,
    body: F,
) -> DatabaseStepFuture<'a>
where
    In: DeserializeOwned + Send + 'static,
    Out: serde::Serialize + Send + 'static,
    Err: HorsiesError,
    F: FnOnce(&mut blocking_forms::CallerTransaction<'_>, In) -> Result<Out, Err> + Send + 'static,
{
    Box::pin(async move {
        let mut tx = tx;
        let input = serde_json::from_slice::<In>(&plain_input)
            .map_err(|cause| step_unreadable_input(&cause))?;
        let (requests, jobs) = crate::step_connection::step_channel();
        let user = tokio::task::spawn_blocking(move || {
            let mut connection = blocking_forms::StepConnection::of_requests(requests);
            let mut transaction =
                blocking_forms::CallerTransaction::of_step(specs, &mut connection);
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                body(&mut transaction, input)
            })) {
                Ok(result) => Ok(result),
                Err(payload) => Err(payload),
            }
        });
        let (joined, deciding_failure) =
            crate::step_connection::serve_step(&mut tx, jobs, user).await;
        match joined {
            Ok(Ok(result)) => step_end(result, deciding_failure),
            Ok(Err(payload)) => Err(step_unhandled(payload.as_ref())),
            Err(join_error) => match join_error.try_into_panic() {
                Ok(payload) => Err(step_unhandled(payload.as_ref())),
                Err(cancelled) => Err(DatabaseStepBodyError::Unhandled(format!(
                    "the blocking database step body did not finish: {cancelled}"
                ))),
            },
        }
    })
}

struct DatabaseStepBodyOf<D> {
    specs: Arc<CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

fn run_of_async_step<'c, D: DatabaseStepTask>(
    tx: &'c mut crate::CallerTransaction<'c>,
    input: D::Input,
) -> Pin<Box<dyn Future<Output = Result<D::Output, D::Error>> + Send + 'c>> {
    Box::pin(D::run(tx, input))
}

impl<D: DatabaseStepTask> DatabaseStepBody for DatabaseStepBodyOf<D> {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        run_async_step::<D::Input, D::Output, D::Error, _>(
            Arc::clone(&self.specs),
            tx,
            plain_input,
            run_of_async_step::<D>,
        )
    }
}

struct BlockingDatabaseStepBodyOf<D> {
    specs: Arc<CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingDatabaseStepTask> DatabaseStepBody for BlockingDatabaseStepBodyOf<D> {
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        run_blocking_step::<D::Input, D::Output, D::Error, _>(
            Arc::clone(&self.specs),
            tx,
            plain_input,
            D::run,
        )
    }
}

/// The registered body of the database step task `D`.
pub(crate) fn database_step_body<D: DatabaseStepTask>(
    specs: Arc<CallSpecs>,
) -> Arc<dyn DatabaseStepBody> {
    Arc::new(DatabaseStepBodyOf::<D> {
        specs,
        definition: PhantomData,
    })
}

/// The registered body of the blocking database step task `D`.
pub(crate) fn blocking_database_step_body<D: BlockingDatabaseStepTask>(
    specs: Arc<CallSpecs>,
) -> Arc<dyn DatabaseStepBody> {
    Arc::new(BlockingDatabaseStepBodyOf::<D> {
        specs,
        definition: PhantomData,
    })
}

/// A test stand-in for the body of the database step task `D`.
pub(crate) struct DatabaseStepStandInOf<D, F> {
    specs: Arc<CallSpecs>,
    stand_in: Arc<F>,
    definition: PhantomData<fn() -> D>,
}

impl<D, F> DatabaseStepStandInOf<D, F> {
    pub(crate) fn new(specs: Arc<CallSpecs>, stand_in: F) -> Self {
        DatabaseStepStandInOf {
            specs,
            stand_in: Arc::new(stand_in),
            definition: PhantomData,
        }
    }
}

impl<D: DatabaseStepTask, F> DatabaseStepBody for DatabaseStepStandInOf<D, F>
where
    F: for<'c> Fn(
            &'c mut crate::CallerTransaction<'c>,
            D::Input,
        )
            -> Pin<Box<dyn Future<Output = Result<D::Output, D::Error>> + Send + 'c>>
        + Send
        + Sync
        + 'static,
{
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let stand_in = Arc::clone(&self.stand_in);
        run_async_step::<D::Input, D::Output, D::Error, _>(
            Arc::clone(&self.specs),
            tx,
            plain_input,
            move |tx, input| stand_in(tx, input),
        )
    }
}

/// A test stand-in for the body of the blocking database step task `D`.
pub(crate) struct BlockingDatabaseStepStandInOf<D, F> {
    specs: Arc<CallSpecs>,
    stand_in: Arc<F>,
    definition: PhantomData<fn() -> D>,
}

impl<D, F> BlockingDatabaseStepStandInOf<D, F> {
    pub(crate) fn new(specs: Arc<CallSpecs>, stand_in: F) -> Self {
        BlockingDatabaseStepStandInOf {
            specs,
            stand_in: Arc::new(stand_in),
            definition: PhantomData,
        }
    }
}

impl<D: BlockingDatabaseStepTask, F> DatabaseStepBody for BlockingDatabaseStepStandInOf<D, F>
where
    F: Fn(&mut blocking_forms::CallerTransaction<'_>, D::Input) -> Result<D::Output, D::Error>
        + Send
        + Sync
        + 'static,
{
    fn run<'a, 'tx>(
        &self,
        tx: DatabaseStepTx<'a, 'tx>,
        plain_input: Vec<u8>,
    ) -> DatabaseStepFuture<'a> {
        let stand_in = Arc::clone(&self.stand_in);
        run_blocking_step::<D::Input, D::Output, D::Error, _>(
            Arc::clone(&self.specs),
            tx,
            plain_input,
            move |tx, input| stand_in(tx, input),
        )
    }
}

/// The end of a durable run whose body returned the failed outcome of one of its calls: the built-in code
/// `FailedOutcomeReturned`, with the message that the core makes.
fn call_failure_result(failure: &CallFailure) -> DurableBodyResult {
    let cause = crate::error_codec::returned_outcome_of_reason(failure);
    returned_failed_outcome(
        failure.subject(),
        failure.kind_name(),
        failure.code().text(),
        &cause,
    )
    .into_body_result()
}

/// The end of a durable run whose body returned a step or child that did not complete: the built-in code
/// `FailedOutcomeReturned`, with the message that the core makes. The kind names the three places of the step.
fn step_not_completed_result(not_completed: &StepNotCompleted) -> DurableBodyResult {
    let (kind, subject, code, cause) = match not_completed {
        StepNotCompleted::Step(step) => (
            "StepNotCompleted",
            step.reason.subject(),
            step.reason.code(),
            crate::error_codec::returned_outcome_of_reason(&step.reason),
        ),
        StepNotCompleted::DurableChild(child) => (
            "DurableChildNotCompleted",
            child.reason.subject(),
            child.reason.code(),
            crate::error_codec::returned_outcome_of_reason(&child.reason),
        ),
        StepNotCompleted::GraphChild(child) => (
            "GraphChildNotCompleted",
            child.reason.subject(),
            child.reason.code(),
            crate::error_codec::returned_outcome_of_reason(&child.reason),
        ),
    };
    returned_failed_outcome(subject, kind, code.text(), &cause).into_body_result()
}

/// The end of a durable body that returned the declared-error outcome of a step or child: `FAILED_OUTCOME_RETURNED`
/// whose cause is a `ReturnedDeclaredError` with the code of the error and its JSON data, as Python ends it. The
/// outcome names the call `Step` and the kind `DeclaredError`.
///
/// Errors: the text of why the run quarantines: the error does not encode as JSON, or the core refuses the code or
/// the encoded cause (over the stored value maximum, or not strict JSON). The error data is user data, so a refusal
/// is not a defect.
fn returned_declared_error_result<E: HorsiesError>(error: &E) -> Result<DurableBodyResult, String> {
    let code = error.code();
    let text = serde_json::to_string(error).map_err(|cause| {
        format!("the returned declared error `{code}` did not encode as JSON: {cause}")
    })?;
    let size_bytes = text.len() as u64;
    let cause = ReturnedOutcome::ReturnedDeclaredError(ReturnedDeclaredError {
        code: code.to_owned(),
        data: crate::runs::EncodedValue { text, size_bytes },
    });
    let error_data = crate::error_codec::returned_outcome_envelope_bytes(&cause);
    let call = format!("{:?}", crate::reasons::CallName::Step);
    ReturnedFailedOutcome::new(&call, "DeclaredError", code)
        .and_then(|returned| returned.with_error_data(error_data))
        .map(ReturnedFailedOutcome::into_body_result)
        .map_err(|refused| {
            format!("the core refuses the returned declared error `{code}`: {refused}")
        })
}

/// The end of a durable run, from the stop or the output of its body.
fn durable_result_of<T: serde::Serialize, E: HorsiesError>(
    result: Result<T, RunStop<E>>,
    end_run_cancelled_slot: &std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let quarantine = |what: String| {
        DurableBodyError::Quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            &what,
        ))
    };
    match result {
        Ok(output) => match serde_json::to_vec(&output) {
            Ok(bytes) => Ok(DurableBodyResult::Completed(bytes)),
            Err(cause) => Err(quarantine(format!(
                "the workflow output did not encode as JSON: {cause}"
            ))),
        },
        Err(RunStop::Failed(error)) => {
            let error_code = error.code().to_owned();
            match serde_json::to_vec(&error) {
                Ok(bytes) => Ok(DurableBodyResult::Failed {
                    error_message: Some(format!(
                        "the workflow failed with the declared error {error_code}"
                    )),
                    error_code,
                    error_data: Some(bytes),
                }),
                Err(cause) => Err(quarantine(format!(
                    "the workflow error `{error_code}` did not encode as JSON: {cause}"
                ))),
            }
        }
        Err(RunStop::ReturnedDeclaredError(error)) => {
            returned_declared_error_result(&error).map_err(quarantine)
        }
        Err(RunStop::StepNotCompleted(not_completed)) => {
            Ok(step_not_completed_result(&not_completed))
        }
        Err(RunStop::CallFailed(failure)) => Ok(call_failure_result(&failure)),
        Err(RunStop::CancelledByEndRequest(_)) => {
            let accepted = end_run_cancelled_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            match accepted {
                Some(token) => Ok(DurableBodyResult::CancelledByEndRequest(token)),
                None => Err(quarantine(
                    "the body ended the run cancelled by an end request that no wait took on this run".to_owned(),
                )),
            }
        }
        Err(RunStop::NewSegment(segment)) => Ok(DurableBodyResult::NewSegment {
            carry_bytes: segment.carry_bytes,
            target_version: segment.target_version,
        }),
    }
}

/// The stored input of a durable run, read as the input type. An input that does not read is an unreadable record of
/// the run: the body does not run.
fn durable_input<In: DeserializeOwned>(
    context: &DurableContextHandle,
) -> Result<In, DefectPayload> {
    serde_json::from_slice::<In>(&context.facts().input).map_err(|cause| {
        DefectPayload::RecordUnreadable(UnreadableRecordDefect {
            record: UnreadableRecord::RunInput,
            declared_type: std::any::type_name::<In>().to_owned(),
            cause: cause.to_string(),
        })
    })
}

struct AsyncDurableBodyOf<D> {
    specs: Arc<CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
    definition: PhantomData<fn() -> D>,
}

/// The end of a durable body that ended by a defect: a raised error, or an unreadable recorded value. The core
/// settles the end.
async fn settle_body_defect(
    handle: &DurableContextHandle,
    defect: DefectPayload,
) -> Result<DurableBodyResult, DurableBodyError> {
    match defect {
        DefectPayload::Raised(defect) => {
            handle
                .settle_body_end(HostBodyEnd::Raised {
                    error_type: BoundedText::new(&defect.error_type),
                    message: BoundedText::new(&defect.message),
                })
                .await
        }
        DefectPayload::RecordUnreadable(unreadable) => {
            handle
                .settle_body_end(HostBodyEnd::RecordUnreadable {
                    record: unreadable.record,
                    declared_type: BoundedText::new(&unreadable.declared_type),
                    cause: BoundedText::new(&unreadable.cause),
                })
                .await
        }
    }
}

impl<D: DurableFunction> DurableBody for AsyncDurableBodyOf<D> {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let specs = Arc::clone(&self.specs);
        let codec = Arc::clone(&self.codec);
        Box::pin(async move {
            let handle = context.clone();
            let input = match durable_input::<D::Input>(&context) {
                Ok(input) => input,
                Err(unreadable) => return settle_body_defect(&handle, unreadable).await,
            };
            let ctx =
                WorkflowContext::new(context, specs, codec, D::NAME, SuspendMode::AsyncPending);
            let end_run_slot = ctx.end_run_cancelled_slot();
            match panics::caught_defect(D::run(ctx, input)).await {
                Ok(result) => durable_result_of(result, &end_run_slot),
                Err(defect) => settle_body_defect(&handle, defect).await,
            }
        })
    }
}

struct BlockingDurableBodyOf<D> {
    specs: Arc<CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingDurableFunction> DurableBody for BlockingDurableBodyOf<D> {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let specs = Arc::clone(&self.specs);
        let codec = Arc::clone(&self.codec);
        Box::pin(async move {
            let handle = context.clone();
            let input = match durable_input::<D::Input>(&context) {
                Ok(input) => input,
                Err(unreadable) => return settle_body_defect(&handle, unreadable).await,
            };
            let ctx = blocking_forms::WorkflowContext::of(WorkflowContext::new(
                context,
                specs,
                codec,
                D::NAME,
                SuspendMode::BlockingUnwind,
            ));
            let end_run_slot = ctx.end_run_cancelled_slot();
            let joined =
                tokio::task::spawn_blocking(move || panics::catch_defect(|| D::run(ctx, input)))
                    .await;
            match joined {
                Ok(Ok(result)) => durable_result_of(result, &end_run_slot),
                Ok(Err(defect)) => settle_body_defect(&handle, defect).await,
                Err(failed) => match failed.try_into_panic() {
                    Ok(payload) => match panics::failure_of_payload(payload.as_ref()) {
                        Some(defect) => settle_body_defect(&handle, defect).await,
                        None => std::panic::resume_unwind(payload),
                    },
                    Err(cancelled) => {
                        Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                            CodePlace::DurableFunctionBody,
                            &format!("the blocking durable body did not finish: {cancelled}"),
                        )))
                    }
                },
            }
        })
    }
}

/// The registered body of the async durable function `D`.
pub(crate) fn async_durable_body<D: DurableFunction>(
    specs: Arc<CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
) -> Arc<dyn DurableBody> {
    Arc::new(AsyncDurableBodyOf::<D> {
        specs,
        codec,
        definition: PhantomData,
    })
}

/// The registered body of the blocking durable function `D`.
pub(crate) fn blocking_durable_body<D: BlockingDurableFunction>(
    specs: Arc<CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
) -> Arc<dyn DurableBody> {
    Arc::new(BlockingDurableBodyOf::<D> {
        specs,
        codec,
        definition: PhantomData,
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// The graph builder
// ---------------------------------------------------------------------------------------------------------------------

struct GraphBuilderOf<D> {
    specs: Arc<CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

impl<D: Graph> GraphBuilder for GraphBuilderOf<D> {
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        let result = crate::graph_build::run_graph_build::<D>(&self.specs, ctx);
        Box::pin(std::future::ready(result))
    }
}

/// The graph builder that the worker runs for the graph `D`.
pub(crate) fn graph_builder<D: Graph>(specs: Arc<CallSpecs>) -> Arc<dyn GraphBuilder> {
    Arc::new(GraphBuilderOf::<D> {
        specs,
        definition: PhantomData,
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// Stored value type checks (for the live check)
// ---------------------------------------------------------------------------------------------------------------------

struct JsonTypeCheck<V>(PhantomData<fn() -> V>);

impl<V: DeserializeOwned + Send + Sync + 'static> StoredValueTypeCheck for JsonTypeCheck<V> {
    fn check(&self, stored: &[u8]) -> Result<(), TypeMismatch> {
        serde_json::from_slice::<V>(stored)
            .map(|_| ())
            .map_err(|cause| TypeMismatch {
                detail: CheckText::new(&cause.to_string()),
            })
    }
}

/// The check that a stored value reads as the type `V`.
pub(crate) fn json_type_check<V: DeserializeOwned + Send + Sync + 'static>()
-> Arc<dyn StoredValueTypeCheck> {
    Arc::new(JsonTypeCheck::<V>(PhantomData))
}

// ---------------------------------------------------------------------------------------------------------------------
// The value codec and the child start hook
// ---------------------------------------------------------------------------------------------------------------------

struct ValueCodecBridge(Arc<dyn ValueCodec>);

fn codec_role_of_core(role: CoreCodecRole) -> CodecRole {
    match role {
        CoreCodecRole::Input => CodecRole::Input,
        CoreCodecRole::Output => CodecRole::Output,
        CoreCodecRole::ErrorData => CodecRole::ErrorData,
        CoreCodecRole::SignalPayload => CodecRole::SignalPayload,
        CoreCodecRole::Reply => CodecRole::Reply,
        CoreCodecRole::PublishedValue => CodecRole::PublishedValue,
        CoreCodecRole::RecordedValue => CodecRole::RecordedValue,
        CoreCodecRole::OutputChunk => CodecRole::OutputChunk,
        CoreCodecRole::StoredScheduleInput => CodecRole::StoredScheduleInput,
        CoreCodecRole::KeyText => CodecRole::KeyText,
        CoreCodecRole::MatchKeyText => CodecRole::MatchKeyText,
    }
}

fn codec_root_of_core(root: CoreCodecRoot) -> CodecRoot {
    match root {
        CoreCodecRoot::TaskRun(id) => CodecRoot::TaskRun(TaskRunId::of_core(id)),
        CoreCodecRoot::WorkflowRun(id) => CodecRoot::WorkflowRun(WorkflowRunId::of_core(id)),
        CoreCodecRoot::Schedule(id) => CodecRoot::Schedule(id),
        CoreCodecRoot::HeldCall(id) => CodecRoot::HeldCall(id),
    }
}

fn codec_context_of_core(ctx: &CoreCodecContext) -> CodecContext {
    CodecContext {
        role: codec_role_of_core(ctx.role),
        root: codec_root_of_core(ctx.root),
    }
}

impl CoreValueCodec for ValueCodecBridge {
    fn encode(&self, plain: &[u8], context: &CoreCodecContext) -> Vec<u8> {
        self.0.encode(plain, &codec_context_of_core(context))
    }

    fn decode(&self, encoded: &[u8], context: &CoreCodecContext) -> Option<Vec<u8>> {
        match self.0.decode(encoded, &codec_context_of_core(context)) {
            Decoded::Bytes(bytes) => Some(bytes),
            Decoded::KeyDestroyed => None,
        }
    }
}

/// The codec of the app as the core's config takes it.
pub(crate) fn app_codec_of(codec: Option<&Arc<dyn ValueCodec>>) -> AppCodec {
    match codec {
        None => AppCodec::PlainValues,
        Some(codec) => AppCodec::Codec(Arc::new(ValueCodecBridge(Arc::clone(codec)))),
    }
}

/// The codec of the app as the core's value layer takes it.
pub(crate) fn core_codec_of(codec: Option<&Arc<dyn ValueCodec>>) -> Arc<dyn CoreValueCodec> {
    match codec {
        None => Arc::new(horsies_core::values::NoValueCodec),
        Some(codec) => Arc::new(ValueCodecBridge(Arc::clone(codec))),
    }
}

/// The child start hook of the worker's `child_process_start`.
pub(crate) fn child_start_hook_of(start: Option<&ChildProcessStart>) -> ChildStartHook {
    match start {
        None => ChildStartHook::NoHook,
        Some(start) => {
            let function = Arc::clone(&start.function);
            ChildStartHook::Run(vec![NamedChildStartHook {
                name: "child_process_start".to_owned(),
                start: Box::new(move |_facts| {
                    let function = Arc::clone(&function);
                    Box::pin(async move {
                        match tokio::task::spawn_blocking(move || function()).await {
                            Ok(()) => Ok(()),
                            Err(refused) => Err(ChildHookFailure {
                                cause: refused.to_string(),
                            }),
                        }
                    })
                }),
            }])
        }
    }
}

#[cfg(test)]
mod task_body_tests {
    use super::*;
    use crate::code_sets::*;
    use crate::outcomes::OutcomeKind;
    use crate::reasons::*;

    fn error_of(result: RawTaskResult) -> TaskError {
        match result {
            RawTaskResult::Err(error) => error,
            other => panic!("not an error: {other:?}"),
        }
    }

    fn facts() -> crate::context::ReasonFacts {
        crate::context::ReasonFacts {
            code: ReasonCode::from(TransientCode::DatabaseUnreachable),
            retry: RetryCondition::AfterCallerTransactionRestart,
            subject: ReasonSubject {
                call: CallName::Send,
                target: None,
            },
            detail: Some("no route".to_owned()),
        }
    }

    #[test]
    fn a_returned_failed_outcome_ends_the_task_with_the_code_failed_outcome_returned() {
        let failure = AttemptCallFailure::Not {
            outcome: OutcomeKind::NotSent,
            reason: facts(),
        };
        let result = result_of_stop(&AttemptStop::<crate::definitions::NoError>::CallFailed(
            failure,
        ));
        let error = error_of(result);
        assert_eq!(
            error.built_in_code(),
            Some(CoreBuiltInCode::FailedOutcomeReturned),
            "{:?}",
            error.error_code
        );
        let message = error.message.expect("a message");
        assert!(message.contains("NotSent"), "{message}");
        assert!(message.contains(facts().code.text()), "{message}");
    }

    #[test]
    fn a_maybe_outcome_that_is_returned_names_the_runs_that_may_exist() {
        let failure = AttemptCallFailure::Maybe {
            outcome: OutcomeKind::MaybeSent,
            runs: Vec::new(),
            reason: facts(),
        };
        let error = error_of(result_of_stop(
            &AttemptStop::<crate::definitions::NoError>::CallFailed(failure),
        ));
        assert!(error.message.expect("a message").contains("MaybeSent"));
    }

    #[test]
    fn a_body_that_ends_cleanly_after_a_stop_request_gives_the_stop_requested_result() {
        let stop =
            AttemptStop::<crate::definitions::NoError>::Stopped(crate::runs::StopRequested {
                cause: crate::runs::StopCause::WorkerDraining,
                requested_at: "2026-12-17T10:00:00Z".parse().expect("an instant"),
            });
        assert!(matches!(
            result_of_stop(&stop),
            RawTaskResult::StopRequested
        ));
    }
}

#[cfg(test)]
mod durable_body_tests {
    use super::*;
    use crate::code_sets::{StepEndCancel, StepEndReason};
    use crate::definitions::NoError;
    use crate::error_codec::EndReasonWire as _;
    use crate::outcomes::NotCompleted;

    fn slot() -> std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>> {
        std::sync::Mutex::new(None)
    }

    #[test]
    fn a_run_whose_body_returns_a_step_that_did_not_complete_ends_failed_outcome_returned() {
        let reason = StepEndReason::from_wire(crate::error_codec::EndWire::Cancelled {
            cause: crate::code_sets::StepEndCancel::ALL[0].into(),
            ended_at: "2026-12-17T10:00:00Z".parse().expect("an instant"),
        })
        .expect("listed");
        let stop =
            RunStop::<NoError>::StepNotCompleted(StepNotCompleted::Step(NotCompleted { reason }));
        match durable_result_of::<u32, NoError>(Err(stop), &slot()).expect("a result") {
            DurableBodyResult::Failed {
                error_code,
                error_data,
                ..
            } => {
                assert_eq!(error_code, "FAILED_OUTCOME_RETURNED");
                let bytes = error_data.expect("the returned outcome cause is stored");
                let envelope: serde_json::Value =
                    serde_json::from_slice(&bytes).expect("a JSON envelope");
                assert_eq!(envelope["v"], 1);
                assert_eq!(envelope["kind"], "FAILED_OUTCOME");
                assert_eq!(envelope["code"], reason_code_cancelled());
            }
            other => panic!("another result: {other:?}"),
        }
    }

    fn reason_code_cancelled() -> &'static str {
        StepEndCancel::ALL[0].text()
    }

    #[derive(
        Debug, Clone, PartialEq, Eq, crate::HorsiesError, serde::Serialize, serde::Deserialize,
    )]
    enum Declined {
        #[horsies(code = "CARD_DECLINED")]
        CardDeclined,
    }

    #[test]
    fn a_run_whose_body_returns_a_declared_error_outcome_ends_failed_outcome_returned() {
        let stop = RunStop::ReturnedDeclaredError(Declined::CardDeclined);
        match durable_result_of::<u32, Declined>(Err(stop), &slot()).expect("a result") {
            DurableBodyResult::Failed {
                error_code,
                error_message,
                error_data,
            } => {
                assert_eq!(error_code, "FAILED_OUTCOME_RETURNED");
                let message = error_message.expect("a message");
                assert!(message.contains("DeclaredError"), "{message}");
                assert!(message.contains("CARD_DECLINED"), "{message}");
                let bytes = error_data.expect("the returned outcome cause is stored");
                let envelope: serde_json::Value =
                    serde_json::from_slice(&bytes).expect("a JSON envelope");
                assert_eq!(envelope["v"], 1);
                assert_eq!(envelope["kind"], "DECLARED_ERROR");
                assert_eq!(envelope["code"], "CARD_DECLINED");
                // The serde form of a unit variant is its name as a JSON string.
                assert_eq!(envelope["data_text"], r#""CardDeclined""#);
                match crate::error_codec::returned_outcome_from_bytes(&bytes) {
                    Ok(ReturnedOutcome::ReturnedDeclaredError(declared)) => {
                        assert_eq!(declared.code, "CARD_DECLINED");
                        assert_eq!(declared.data.text, r#""CardDeclined""#);
                    }
                    other => panic!("another returned outcome: {other:?}"),
                }
            }
            other => panic!("another result: {other:?}"),
        }
    }

    /// A code of 256 bytes: one byte over the core's `DEFINITION_NAME_MAX_BYTES` (255), the bound of the reason code
    /// of a returned failed outcome. The derive refuses such a code (1 to 64 bytes), so the error implements
    /// `HorsiesError` by hand, as the trait allows.
    const LONG_CODE: &str = "CODE_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";

    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct LongCode;

    impl HorsiesError for LongCode {
        const CODES: &'static [&'static str] = &[LONG_CODE];
        fn code(&self) -> &'static str {
            LONG_CODE
        }
    }

    #[test]
    fn a_returned_declared_error_that_the_core_refuses_quarantines_the_run() {
        assert!(
            ReturnedFailedOutcome::new("Step", "DeclaredError", LongCode.code()).is_err(),
            "the core refuses the code"
        );
        let stop = RunStop::ReturnedDeclaredError(LongCode);
        match durable_result_of::<u32, LongCode>(Err(stop), &slot()) {
            Err(DurableBodyError::Quarantine(_)) => {}
            other => panic!("not a quarantine: {other:?}"),
        }
    }

    #[test]
    fn a_completed_body_writes_its_output_and_a_segment_roll_over_keeps_its_carry() {
        match durable_result_of::<u32, NoError>(Ok(5), &slot()).expect("a result") {
            DurableBodyResult::Completed(bytes) => assert_eq!(bytes, b"5"),
            other => panic!("another result: {other:?}"),
        }
        let segment = crate::context::NewSegment::of_parts(b"{}".to_vec(), Some(2));
        match durable_result_of::<u32, NoError>(Err(RunStop::NewSegment(segment)), &slot())
            .expect("a result")
        {
            DurableBodyResult::NewSegment {
                carry_bytes,
                target_version,
            } => {
                assert_eq!((carry_bytes, target_version), (b"{}".to_vec(), Some(2)));
            }
            other => panic!("another result: {other:?}"),
        }
    }

    #[test]
    fn a_body_that_ends_cancelled_by_an_end_request_nobody_took_is_quarantined() {
        let stop =
            RunStop::<NoError>::CancelledByEndRequest(crate::context::EndRunCancelled::for_test());
        assert!(durable_result_of::<u32, NoError>(Err(stop), &slot()).is_err());
    }
}
