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
use std::sync::atomic::{AtomicUsize, Ordering};

use perennial_core::catalog::BuiltInCode as CoreBuiltInCode;
use perennial_core::check::CheckText;
use perennial_core::host::{
    AppCodec, AsyncTaskFn, BlockingTaskFn, ChildHookFailure, ChildStartHook, ClientEnd, CodePlace,
    DatabaseStepBody, DatabaseStepBodyError, DatabaseStepFuture, DatabaseStepTx, DurableBody,
    DurableBodyError, DurableBodyFuture, DurableBodyResult, DurableContextHandle, EndPathEntry,
    EndPathRefused, EndPathWork, GraphBuildContext, GraphBuildFuture, GraphBuilder, HostBodyEnd,
    HostWork, HostWorkRefused, NamedChildStartHook, QuarantineDetail, RawTaskResult,
    RegisteredTask, ResultBlocks, ReturnFault, ReturnedFailedOutcome, RunHandleRefused,
    StoredValueTypeCheck, TaskError, TaskMetadata, TypeMismatch, UnreadableRecord, current_run,
    enter_end_path, in_end_path,
};
use perennial_core::refusal::BoundedText;
use perennial_core::values::{
    CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
    STORED_VALUE_MAXIMUM, ValueCodec as CoreValueCodec,
};
use serde::de::DeserializeOwned;

use crate::blocking_forms;
use crate::client::{
    ChildProcessStart, CodecContext, CodecFailure, CodecRole, CodecRoot, Decoded, ValueCodec,
};
use crate::context::{
    Attempt, AttemptCallFailure, AttemptStop, CallFailure, DatabaseStepStop, RunStop,
    StepNotCompleted, WorkflowContext,
};
use crate::definitions::{
    BlockingDatabaseStepTask, BlockingDurableFunction, BlockingTask, DatabaseStepTask,
    DurableFunction, Graph, PerennialError, Task,
};
use crate::durable_calls::SuspendMode;
use crate::json_values::{
    OutputRefused, json_bytes_of, json_text_of, output_text_up_to, value_of_json,
};
use crate::panics::{self, DefectPayload, UnreadableRecordDefect};
use crate::reasons::{
    FailedOutcome, Reason, ReasonSubject, ReturnedDeclaredError, ReturnedOutcome,
};
use crate::registry::CallSpecs;
use crate::runs::{TaskRunId, WorkflowRunId};

/// The error value of a task as the task error that the core stores: its code, and its value as the error data.
pub(crate) fn task_error_of<E: PerennialError>(error: &E) -> TaskError {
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
    match json_text_of(error) {
        Ok(data) => TaskError {
            data: Some(data),
            ..stored
        },
        Err(cause) => TaskError::from_built_in_code(
            CoreBuiltInCode::ReturnValueNotStorable,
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
    returned_call_failure(failure).into_task_error()
}

/// The returned failed outcome of the call failure `failure`.
fn returned_call_failure(
    failure: &AttemptCallFailure,
) -> perennial_core::host::ReturnedFailedOutcome {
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
}

/// The result of a body that stopped with `stop`. `AttemptStop::Stopped` is the clean end after a stop request: the
/// core ends the attempt as `StoppedAtStopRequest` when a stop was signalled at the return.
fn result_of_stop<E: PerennialError>(stop: &AttemptStop<E>) -> RawTaskResult {
    match stop {
        AttemptStop::Failed(error) => RawTaskResult::Err(task_error_of(error)),
        AttemptStop::CallFailed(failure) => {
            RawTaskResult::Err(failed_outcome_returned_error(failure))
        }
        AttemptStop::Stopped(_requested) => RawTaskResult::StopRequested,
    }
}

/// The result of a body that returned `output`. The write stops at `STORED_VALUE_MAXIMUM` bytes. The limit that the cluster
/// registered can be lower, and only the core knows it: the core judges the size of what this function gives.
pub(crate) fn result_of_output<T: serde::Serialize>(output: &T) -> RawTaskResult {
    match output_text_up_to(output, STORED_VALUE_MAXIMUM) {
        Ok(text) => RawTaskResult::Ok(ResultBlocks::of_text(text)),
        Err(OutputRefused::AboveLimit { limit }) => {
            RawTaskResult::Err(TaskError::from_built_in_code(
                CoreBuiltInCode::ResultTooLarge,
                format!("the JSON text of the value is above the limit of {limit} bytes"),
            ))
        }
        Err(OutputRefused::NotJson(cause)) => RawTaskResult::Err(TaskError::from_built_in_code(
            CoreBuiltInCode::ReturnValueNotStorable,
            format!("the output does not encode as JSON: {cause}"),
        )),
    }
}

/// Which came first for a run whose body returned.
enum FirstEvent {
    /// The return: the timeout of the run no longer applies.
    Return,
    /// The timeout or a stop: the run ends by it, and what the body returned is dropped.
    Stop,
}

/// Fixes, in one step against the timeout and the stops of the run, which came first. A body that a test calls outside
/// a run has no timeout and no stop.
fn first_event_of_run() -> FirstEvent {
    match enter_end_path() {
        Ok(EndPathEntry::Latched) | Err(EndPathRefused::NotInARun) => FirstEvent::Return,
        Ok(EndPathEntry::AlreadyStopped { cause: _ }) => FirstEvent::Stop,
    }
}

/// The longest text that the bodies of one registered task wrote in this process.
///
/// It is a hint for the thread of the next encode, and for nothing else. Nobody knows the length of a text before its
/// encode, but the outputs of one task have one type. A wrong hint changes no result: a long encode then holds one thread
/// of the runtime for its time, as the body did that made the value, or a short one leaves the runtime for nothing.
#[derive(Debug, Default)]
struct LongestEncodeSeen {
    /// 0: no text yet. Each text has a byte or more.
    bytes: AtomicUsize,
}

impl LongestEncodeSeen {
    /// Before the first text nobody knows anything. So when many bodies of a task end at once, each with its first large
    /// output, their encodes do not hold all threads of the runtime.
    fn next_work(&self) -> EndPathWork {
        match self.bytes.load(Ordering::Relaxed) {
            0 => EndPathWork::MayBeLong,
            longest => EndPathWork::on_bytes(longest),
        }
    }

    /// Takes in the encode of `returned`, which gave `result`.
    fn wrote<T, E>(&self, returned: &Result<T, AttemptStop<E>>, result: &RawTaskResult) {
        let bytes = match (returned, result) {
            (_, RawTaskResult::Ok(text)) => text.len(),
            // The encode of an output stopped at its fault or at the limit. Nobody knows how much it wrote before.
            (Ok(_), RawTaskResult::Err(_) | RawTaskResult::OverBound(_)) => usize::MAX,
            (Err(_), RawTaskResult::Err(error)) => error.text_len(),
            (Err(_), RawTaskResult::OverBound(_)) | (_, RawTaskResult::StopRequested) => 0,
        };
        let _longest_before = self.bytes.fetch_max(bytes, Ordering::Relaxed);
    }
}

/// The result of a task body that returned `returned`. `longest`: the texts of the task so far.
///
/// The encode is the work of Perennial, not of the body: the timeout of the run or of the inline step does not count it.
/// An encode that can be long holds back no other run of the process. After a timeout or a stop nothing is encoded:
/// `StopRequested` leaves the end of the run to that stop. A body that answered a stop request itself keeps its answer,
/// and the core reads it against the stop.
fn result_of_return<T: serde::Serialize, E: PerennialError>(
    returned: Result<T, AttemptStop<E>>,
    longest: &LongestEncodeSeen,
) -> RawTaskResult {
    if let Err(AttemptStop::Stopped(_requested)) = &returned {
        return RawTaskResult::StopRequested;
    }
    match first_event_of_run() {
        FirstEvent::Return => {
            let result = in_end_path(longest.next_work(), || encoded_return(&returned));
            longest.wrote(&returned, &result);
            result
        }
        FirstEvent::Stop => RawTaskResult::StopRequested,
    }
}

/// The encode of what a task body returned: its output, or its declared error. A panic of the encode, which runs the
/// `Serialize` of the types of the app, ends the attempt `RESULT_ENCODE_RAISED`, as in the Python and TypeScript
/// clients; a panic of the body stays `UNHANDLED_EXCEPTION`.
fn encoded_return<T: serde::Serialize, E: PerennialError>(
    returned: &Result<T, AttemptStop<E>>,
) -> RawTaskResult {
    let encoded = panics::caught_encode(|| match returned {
        Ok(output) => result_of_output(output),
        Err(stop) => result_of_stop(stop),
    });
    match encoded {
        Ok(result) => result,
        Err(text) => RawTaskResult::Err(TaskError::of_client_end(
            ClientEnd::ResultEncodeRaised,
            text,
        )),
    }
}

fn unreadable_input(cause: &str) -> RawTaskResult {
    RawTaskResult::Err(TaskError::from_built_in_code(
        CoreBuiltInCode::StoredInputUnreadable,
        format!("the stored input does not read as the input type: {cause}"),
    ))
}

struct AsyncBodyOf<D> {
    specs: Arc<CallSpecs>,
    longest: LongestEncodeSeen,
    definition: PhantomData<fn() -> D>,
}

impl<D: Task> AsyncTaskFn for AsyncBodyOf<D> {
    fn execute(&self, args: Vec<u8>) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = value_of_json::<D::Input>(&args);
        let specs = Arc::clone(&self.specs);
        Box::pin(async move {
            let input = match input {
                Ok(input) => input,
                Err(cause) => return unreadable_input(&cause),
            };
            // The call of `run` is in the caught future too: a body that is a plain function can raise a defect before
            // its future exists. So is the encode of what it returned.
            let body = async move {
                let returned = D::run(Attempt::of_current_scope(specs), input).await;
                result_of_return(returned, &self.longest)
            };
            match panics::caught_defect(body).await {
                Ok(result) => result,
                // The child host reads the text from its panic hook record, so raise a text panic.
                Err(defect) => std::panic::panic_any(defect.into_raised().text()),
            }
        })
    }
}

struct BlockingBodyOf<D> {
    specs: Arc<CallSpecs>,
    longest: LongestEncodeSeen,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingTask> BlockingTaskFn for BlockingBodyOf<D> {
    fn execute(&self, args: Vec<u8>) -> RawTaskResult {
        let input = match value_of_json::<D::Input>(&args) {
            Ok(input) => input,
            Err(cause) => return unreadable_input(&cause),
        };
        let specs = Arc::clone(&self.specs);
        let body = || {
            let attempt =
                blocking_forms::Attempt::of_current_scope(Attempt::of_current_scope(specs));
            result_of_return(D::run(attempt, input), &self.longest)
        };
        match panics::catch_defect(body) {
            Ok(result) => result,
            Err(defect) => std::panic::panic_any(defect.into_raised().text()),
        }
    }
}

/// The registered body of the async task `D`.
pub(crate) fn async_task_body<D: Task>(specs: Arc<CallSpecs>) -> RegisteredTask {
    RegisteredTask::Async {
        task: Arc::new(AsyncBodyOf::<D> {
            specs,
            longest: LongestEncodeSeen::default(),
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
            longest: LongestEncodeSeen::default(),
            definition: PhantomData,
        }),
        metadata: TaskMetadata::in_module(module_path!()),
    }
}

/// The declared failure of a step body that ended with the error `error`.
fn step_declared_error<E: PerennialError>(error: &E) -> DatabaseStepBodyError {
    let code = error.code();
    match json_bytes_of(error) {
        Ok(data) => DatabaseStepBodyError::Declared {
            error_code: code.to_owned(),
            error_message: Some(format!("the task failed with the declared error {code}")),
            error_data: Some(data),
        },
        Err(cause) => DatabaseStepBodyError::Declared {
            error_code: CoreBuiltInCode::ReturnValueNotStorable.as_str().to_owned(),
            error_message: Some(format!(
                "the declared error {code} does not encode: {cause}"
            )),
            error_data: None,
        },
    }
}

/// The failure of a step body whose stored input does not read as the input type.
fn step_unreadable_input(cause: &str) -> DatabaseStepBodyError {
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
    json_bytes_of(output).map_err(|cause| DatabaseStepBodyError::Declared {
        error_code: CoreBuiltInCode::ReturnValueNotStorable.as_str().to_owned(),
        error_message: Some(format!("the output does not encode as JSON: {cause}")),
        error_data: None,
    })
}

/// The failure of a step body that returned the refusal of a call of its transaction: the built-in code
/// `FailedOutcomeReturned`, with the message and the data that a task body gives for it.
fn step_call_failure(failure: &AttemptCallFailure) -> DatabaseStepBodyError {
    let returned = returned_call_failure(failure);
    DatabaseStepBodyError::Declared {
        error_code: returned.code().as_str().to_owned(),
        error_message: Some(returned.message()),
        error_data: returned.error_data().map(<[u8]>::to_vec),
    }
}

/// What a step body that returned `returned` gives the core: the bytes of its output, or its failure.
fn step_result_of<T: serde::Serialize, E: PerennialError>(
    returned: Result<T, DatabaseStepStop<E>>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match returned {
        Ok(output) => step_encode(|| step_output_bytes(&output)),
        Err(DatabaseStepStop::Failed(error)) => step_encode(|| Err(step_declared_error(&error))),
        Err(DatabaseStepStop::CallFailed(failure)) => Err(step_call_failure(&failure)),
    }
}

/// `encode`, the encode of what a step body returned. A panic of it, which runs the `Serialize` of the types of the
/// app, ends the step `RESULT_ENCODE_RAISED`; a panic of the body stays `UNHANDLED_EXCEPTION`.
fn step_encode(
    encode: impl FnOnce() -> Result<Vec<u8>, DatabaseStepBodyError>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match panics::caught_encode(encode) {
        Ok(given) => given,
        Err(message) => Err(DatabaseStepBodyError::ClientEnd {
            end: ClientEnd::ResultEncodeRaised,
            message,
        }),
    }
}

/// The end of a step body: what it gave, or the unhandled exception of its panic. A body that returned after one of its
/// statements failed in a way that decides how the core ends the attempt (a lost connection, a statement that was not
/// sent, a time bound) ends by that failure.
fn step_end(
    ended: Result<Result<Vec<u8>, DatabaseStepBodyError>, Box<dyn Any + Send>>,
    deciding_failure: Option<perennial_core::db::StatementFailure>,
) -> Result<Vec<u8>, DatabaseStepBodyError> {
    match (ended, deciding_failure) {
        (Err(payload), _) => Err(step_unhandled(payload.as_ref())),
        (Ok(_given), Some(failure)) => Err(DatabaseStepBodyError::Sql(failure)),
        (Ok(given), None) => given,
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
    Err: PerennialError,
    F: for<'c> FnOnce(
            &'c mut crate::CallerTransaction<'c>,
            In,
        ) -> Pin<
            Box<dyn Future<Output = Result<Out, DatabaseStepStop<Err>>> + Send + 'c>,
        > + Send
        + 'a,
{
    Box::pin(async move {
        let mut tx = tx;
        let (requests, jobs) = crate::step_connection::step_channel();
        // The caught future holds more than the future of the body: the read of the input and the encode of the output
        // run code of the user types, and a body that is a plain function runs before its future exists. A panic of
        // each of them ends the step, not the run.
        let user = async move {
            let input =
                value_of_json::<In>(&plain_input).map_err(|cause| step_unreadable_input(&cause))?;
            let mut connection = crate::StepConnection::of_requests(requests);
            let mut transaction = crate::CallerTransaction::of_step(specs, &mut connection);
            let returned = body(&mut transaction, input).await;
            step_result_of(returned)
        };
        let (ended, deciding_failure) =
            crate::step_connection::serve_step(&mut tx, jobs, panics::caught_panic(user)).await;
        step_end(ended, deciding_failure)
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
    Err: PerennialError,
    F: FnOnce(&mut blocking_forms::CallerTransaction<'_>, In) -> Result<Out, DatabaseStepStop<Err>>
        + Send
        + 'static,
{
    Box::pin(async move {
        let mut tx = tx;
        let (requests, jobs) = crate::step_connection::step_channel();
        // As in the async form, the caught part holds the read of the input and the encode of the output too.
        let user = tokio::task::spawn_blocking(move || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                let input = value_of_json::<In>(&plain_input)
                    .map_err(|cause| step_unreadable_input(&cause))?;
                let mut connection = blocking_forms::StepConnection::of_requests(requests);
                let mut transaction =
                    blocking_forms::CallerTransaction::of_step(specs, &mut connection);
                let returned = body(&mut transaction, input);
                step_result_of(returned)
            }))
        });
        let (joined, deciding_failure) =
            crate::step_connection::serve_step(&mut tx, jobs, user).await;
        match joined {
            Ok(ended) => step_end(ended, deciding_failure),
            Err(join_error) => match join_error.try_into_panic() {
                Ok(payload) => Err(step_unhandled(payload.as_ref())),
                // A blocking thread is never cancelled once it runs: the runtime ended before the body began.
                Err(cancelled) => Err(DatabaseStepBodyError::ClientEnd {
                    end: ClientEnd::BeforeBodyStart,
                    message: format!("the blocking database step body did not begin: {cancelled}"),
                }),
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
) -> Pin<Box<dyn Future<Output = Result<D::Output, DatabaseStepStop<D::Error>>> + Send + 'c>> {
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
        ) -> Pin<
            Box<dyn Future<Output = Result<D::Output, DatabaseStepStop<D::Error>>> + Send + 'c>,
        > + Send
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
    F: Fn(
            &mut blocking_forms::CallerTransaction<'_>,
            D::Input,
        ) -> Result<D::Output, DatabaseStepStop<D::Error>>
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
fn returned_declared_error_result<E: PerennialError>(
    error: &E,
) -> Result<DurableBodyResult, String> {
    let code = error.code();
    let text = json_text_of(error)
        .map_err(|cause| {
            format!("the returned declared error `{code}` did not encode as JSON: {cause}")
        })?
        .get()
        .to_owned();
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
fn durable_result_of<T: serde::Serialize, E: PerennialError>(
    result: Result<T, RunStop<E>>,
    end_run_cancelled_slot: &std::sync::Mutex<Option<perennial_core::host::EndRunCancelled>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let quarantine = |what: String| {
        DurableBodyError::Quarantine(QuarantineDetail::code_raised(
            CodePlace::DurableFunctionBody,
            &what,
        ))
    };
    let not_storable = |what: String| {
        DurableBodyError::Quarantine(QuarantineDetail::return_refused(
            ReturnFault::ValueNotStorable,
            &what,
        ))
    };
    match result {
        Ok(output) => match json_bytes_of(&output) {
            Ok(bytes) => Ok(DurableBodyResult::Completed(bytes)),
            Err(cause) => Err(not_storable(format!(
                "the workflow output did not encode as JSON: {cause}"
            ))),
        },
        Err(RunStop::Failed(error)) => {
            let error_code = error.code().to_owned();
            match json_bytes_of(&error) {
                Ok(bytes) => Ok(DurableBodyResult::Failed {
                    error_message: Some(format!(
                        "the workflow failed with the declared error {error_code}"
                    )),
                    error_code,
                    error_data: Some(bytes),
                }),
                Err(cause) => Err(not_storable(format!(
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
    value_of_json::<In>(&context.facts().input).map_err(|cause| {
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

/// Runs `body` and polls it after each context call of `handle`, whoever awaits the call.
///
/// The engine ends a suspended body after a poll of its task. A body can await a call in another task, or drop the
/// future of a call (a timeout, a `select!`). The end of such a call wakes no task that polls the body, so without this
/// the wake-up stays open until its time limit, and the engine kills the process.
async fn polled_after_each_call<F: Future>(handle: &DurableContextHandle, body: F) -> F::Output {
    tokio::pin!(body);
    loop {
        // Made before the poll of the body: a call that ends during that poll, in another task, is seen.
        let call_ended = handle.call_ended();
        tokio::select! {
            biased;
            ended = &mut body => return ended,
            () = call_ended => {}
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
            let (_alive_beside_the_body, alive) = tokio::sync::watch::channel(());
            let mode = SuspendMode::AsyncPending(alive);
            let ctx = WorkflowContext::new(context, specs, codec, D::NAME, mode);
            let end_run_slot = ctx.end_run_cancelled_slot();
            // The body can be large: it is boxed before the futures around it take it, so they copy a pointer only.
            let body =
                Box::pin(async { durable_result_of(D::run(ctx, input).await, &end_run_slot) });
            match panics::caught_defect(polled_after_each_call(&handle, body)).await {
                Ok(end) => end,
                Err(defect) => settle_body_defect(&handle, defect).await,
            }
        })
    }
}

/// The name of a blocking durable body in the reports of the work of its wake-up.
const BLOCKING_DURABLE_BODY: &str = "blocking durable body";

/// Makes the blocking durable body that starts now work of its wake-up. The engine can drop the future of the body and
/// not its thread, so the wake-up holds its seat until the body returned. `None` outside a wake-up (a dry replay).
///
/// Errors: the wake-up takes no work, and the body must not start.
fn hold_blocking_durable_body() -> Result<Option<HostWork>, HostWorkRefused> {
    match current_run() {
        Ok(wake_up) => wake_up.register_host_work(BLOCKING_DURABLE_BODY).map(Some),
        Err(RunHandleRefused::NotInAnAsyncRun) => Ok(None),
    }
}

/// The end of a blocking durable body whose thread gave none, for the cause `cause`: the run quarantines with it. Pure.
fn blocking_body_without_end(cause: &str) -> DurableBodyError {
    DurableBodyError::Quarantine(QuarantineDetail::code_raised(
        CodePlace::DurableFunctionBody,
        &format!("the blocking durable body {cause}"),
    ))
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
            let ctx = blocking_forms::WorkflowContext::of(
                WorkflowContext::new(context, specs, codec, D::NAME, SuspendMode::BlockingUnwind),
                tokio::runtime::Handle::current(),
            );
            let end_run_slot = ctx.end_run_cancelled_slot();
            let held = match hold_blocking_durable_body() {
                Ok(held) => held,
                Err(refused) => {
                    return Err(blocking_body_without_end(&format!(
                        "did not start: {refused}"
                    )));
                }
            };
            let joined = tokio::task::spawn_blocking(move || {
                // Ends with the body, also when the body suspends or panics.
                let _held = held;
                panics::catch_defect(|| durable_result_of(D::run(ctx, input), &end_run_slot))
            })
            .await;
            match joined {
                Ok(Ok(end)) => end,
                Ok(Err(defect)) => settle_body_defect(&handle, defect).await,
                Err(failed) => match failed.try_into_panic() {
                    Ok(payload) => match panics::failure_of_payload(payload.as_ref()) {
                        Some(defect) => settle_body_defect(&handle, defect).await,
                        None => std::panic::resume_unwind(payload),
                    },
                    Err(cancelled) => Err(blocking_body_without_end(&format!(
                        "did not finish: {cancelled}"
                    ))),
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
        let result = crate::graph_build::run_graph_build::<D>(&self.specs, ctx)
            .map(|built| built.blueprint)
            .map_err(|stopped| stopped.failure);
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
        value_of_json::<V>(stored)
            .map(|_| ())
            .map_err(|cause| TypeMismatch {
                detail: CheckText::new(&cause),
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

/// Gives a failure of the codec to the core: the codec trait of the core has no failure answer, and its boundary reads
/// this payload. No panic hook runs.
fn give_codec_failure_to_core(failure: CodecFailure) -> ! {
    std::panic::resume_unwind(Box::new(perennial_core::values::CodecReturnedFailure {
        message: failure.message,
    }))
}

impl CoreValueCodec for ValueCodecBridge {
    fn encode(&self, plain: &[u8], context: &CoreCodecContext) -> Vec<u8> {
        match self.0.encode(plain, &codec_context_of_core(context)) {
            Ok(encoded) => encoded,
            Err(failure) => give_codec_failure_to_core(failure),
        }
    }

    fn decode(&self, encoded: &[u8], context: &CoreCodecContext) -> Option<Vec<u8>> {
        match self.0.decode(encoded, &codec_context_of_core(context)) {
            Ok(Decoded::Bytes(bytes)) => Some(bytes),
            Ok(Decoded::KeyDestroyed) => None,
            Err(failure) => give_codec_failure_to_core(failure),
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
        None => Arc::new(perennial_core::values::NoValueCodec),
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
                            Ok(Ok(())) => Ok(()),
                            Ok(Err(failure)) => Err(ChildHookFailure {
                                cause: failure.message,
                            }),
                            Err(ended) => Err(ChildHookFailure {
                                cause: match ended.try_into_panic() {
                                    Ok(payload) => panics::payload_text(payload.as_ref()),
                                    Err(cancelled) => cancelled.to_string(),
                                },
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

    /// An output whose `Serialize` panics: code of the app that the encode runs.
    struct PanicsAtItsEncode;

    impl serde::Serialize for PanicsAtItsEncode {
        fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            panic!("the serialize of the app broke")
        }
    }

    /// A panic of the encode of a returned value ends the attempt `RESULT_ENCODE_RAISED` with the text of the Python
    /// and TypeScript clients, not as a panic of the body (`UNHANDLED_EXCEPTION`). Before, the panic went through to
    /// the body's catch.
    #[test]
    fn a_panic_of_the_encode_of_a_returned_value_ends_the_attempt_as_a_raised_encode() {
        let returned: Result<PanicsAtItsEncode, AttemptStop<crate::definitions::NoError>> =
            Ok(PanicsAtItsEncode);
        let error = error_of(encoded_return(&returned));
        assert_eq!(
            error.built_in_code(),
            Some(CoreBuiltInCode::ResultEncodeRaised),
            "{:?}",
            error.error_code
        );
        assert_eq!(
            error.message.as_deref(),
            Some("the encode of the returned value raised the serialize of the app broke")
        );
        let step = step_result_of::<_, crate::definitions::NoError>(Ok(PanicsAtItsEncode));
        let Err(DatabaseStepBodyError::ClientEnd { end, message }) = step else {
            panic!("a raised encode of a step: {step:?}");
        };
        assert_eq!(end, ClientEnd::ResultEncodeRaised);
        assert_eq!(
            message,
            "the encode of the returned value raised the serialize of the app broke"
        );
    }

    /// An output that encodes gives its text, as before: the catch of the encode changes only the end of a panic.
    #[test]
    fn a_returned_value_that_encodes_gives_its_text() {
        let returned: Result<i64, AttemptStop<crate::definitions::NoError>> = Ok(7);
        assert!(matches!(encoded_return(&returned), RawTaskResult::Ok(_)));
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

    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct Declined {
        detail: String,
    }

    impl PerennialError for Declined {
        const CODES: &'static [&'static str] = &["DECLINED"];
        fn code(&self) -> &'static str {
            "DECLINED"
        }
    }

    /// How long the next encode of a task can be, after its bodies returned `returns`, one after the other.
    fn next_work_after<T: serde::Serialize>(
        returns: impl IntoIterator<Item = Result<T, AttemptStop<Declined>>>,
    ) -> EndPathWork {
        let longest = LongestEncodeSeen::default();
        for returned in returns {
            let _result = result_of_return(returned, &longest);
        }
        longest.next_work()
    }

    /// The first encode of a task leaves the threads of the runtime. Each one after short texts runs in place. After one
    /// long text each later encode leaves them again.
    #[test]
    fn an_encode_counts_on_the_longest_text_of_its_task_so_far() {
        let text = |bytes| Ok("a".repeat(bytes));

        assert_eq!(next_work_after::<String>([]), EndPathWork::MayBeLong);
        assert_eq!(next_work_after([text(10), text(1_000)]), EndPathWork::Short);
        assert_eq!(
            next_work_after([text(1 << 20), text(10)]),
            EndPathWork::MayBeLong
        );
    }

    /// A wrong hint changes no answer: a long output after short ones, and a short one after a long one, have the text
    /// that the encode alone gives. The bodies run on a worker of a runtime, so an encode can leave it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wrong_hint_changes_no_answer() {
        let longest = Arc::new(LongestEncodeSeen::default());
        for (bytes, hint) in [
            (10, EndPathWork::MayBeLong),
            (1 << 20, EndPathWork::Short),
            (10, EndPathWork::MayBeLong),
        ] {
            assert_eq!(longest.next_work(), hint);
            let output = "a".repeat(bytes);
            let expected = format!("\"{output}\"");
            let seen = Arc::clone(&longest);
            let returned = Ok::<_, AttemptStop<Declined>>(output);
            let result = tokio::spawn(async move { result_of_return(returned, &seen) }).await;

            match result.expect("the encode ends") {
                RawTaskResult::Ok(text) => assert_eq!(text.into_vec(), expected.into_bytes()),
                other => panic!("no output: {other:?}"),
            }
        }
    }

    /// The data of a declared error is a text of the task too. An output that is refused wrote a part of unknown length.
    #[test]
    fn a_long_error_and_a_refused_output_make_the_next_encode_a_long_one() {
        let error = |bytes| {
            Err::<u32, _>(AttemptStop::Failed(Declined {
                detail: "a".repeat(bytes),
            }))
        };

        assert_eq!(next_work_after([error(10)]), EndPathWork::Short);
        assert_eq!(next_work_after([error(1 << 20)]), EndPathWork::MayBeLong);
        assert_eq!(next_work_after([Ok(f64::NAN)]), EndPathWork::MayBeLong);
    }

    /// How the hook of the worker ends when its start function is `start`.
    async fn end_of_hook(start: &ChildProcessStart) -> Result<(), ChildHookFailure> {
        let ChildStartHook::Run(hooks) = child_start_hook_of(Some(start)) else {
            panic!("a start function gives a hook");
        };
        let hook = hooks.into_iter().next().expect("one hook");
        (hook.start)(perennial_core::host::ChildStartFacts::Isolated).await
    }

    #[tokio::test]
    async fn a_start_hook_that_returns_a_failure_fails_with_its_message() {
        let start = ChildProcessStart::new(
            || {
                Err(crate::ChildStartFailure {
                    message: "the pool has no address".to_owned(),
                })
            },
            std::time::Duration::from_secs(1),
        );
        assert_eq!(
            end_of_hook(&start).await,
            Err(ChildHookFailure {
                cause: "the pool has no address".to_owned(),
            })
        );
    }

    #[tokio::test]
    async fn a_start_hook_that_returns_ok_makes_the_child_ready() {
        let start = ChildProcessStart::new(|| Ok(()), std::time::Duration::from_secs(1));
        assert_eq!(end_of_hook(&start).await, Ok(()));
    }

    #[tokio::test]
    async fn a_start_hook_that_raises_a_defect_fails_with_its_subject_and_cause() {
        let start = ChildProcessStart::new(
            || {
                std::panic::panic_any(crate::PerennialDefect {
                    subject: "warm up".to_owned(),
                    cause: "the pool has no address".to_owned(),
                })
            },
            std::time::Duration::from_secs(1),
        );
        assert_eq!(
            end_of_hook(&start).await,
            Err(ChildHookFailure {
                cause: "PerennialDefect: warm up: the pool has no address".to_owned(),
            })
        );
    }
}

#[cfg(test)]
mod value_codec_tests {
    use perennial_core::values::{
        CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
        decode_stored_bytes, encode_stored_bytes,
    };

    use super::core_codec_of;
    use crate::client::{CodecContext, CodecFailure, Decoded, ValueCodec};

    /// A codec whose key service is away.
    struct KeyServiceAway;

    fn away() -> CodecFailure {
        CodecFailure {
            message: "the key service is away".to_owned(),
        }
    }

    impl ValueCodec for KeyServiceAway {
        fn encode(&self, _data: &[u8], _context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
            Err(away())
        }
        fn decode(&self, _data: &[u8], _context: &CodecContext) -> Result<Decoded, CodecFailure> {
            Err(away())
        }
    }

    #[test]
    fn a_failure_of_the_codec_is_a_refusal_with_its_message() {
        let codec: std::sync::Arc<dyn ValueCodec> = std::sync::Arc::new(KeyServiceAway);
        let core = core_codec_of(Some(&codec));
        let context = CoreCodecContext::new(
            CoreCodecRole::Input,
            CoreCodecRoot::Schedule(uuid::Uuid::from_u128(1)),
        );
        // The first byte of a stored value names a custom codec.
        let stored = [1_u8, b'x'];
        for refused in [
            encode_stored_bytes(Some(core.as_ref()), b"value", &context, None),
            decode_stored_bytes(Some(core.as_ref()), &stored, &context),
        ] {
            let text = refused.expect_err("the codec fails").to_string();
            assert!(text.contains("the key service is away"), "{text}");
        }
    }
}

#[cfg(test)]
mod durable_body_tests {
    use super::*;
    use crate::code_sets::{StepEndCancel, StepEndReason};
    use crate::definitions::NoError;
    use crate::error_codec::EndReasonWire as _;
    use crate::outcomes::NotCompleted;

    fn slot() -> std::sync::Mutex<Option<perennial_core::host::EndRunCancelled>> {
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
        Debug, Clone, PartialEq, Eq, crate::PerennialError, serde::Serialize, serde::Deserialize,
    )]
    enum Declined {
        #[perennial(code = "CARD_DECLINED")]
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
    /// `PerennialError` by hand, as the trait allows.
    const LONG_CODE: &str = "CODE_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";

    #[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
    struct LongCode;

    impl PerennialError for LongCode {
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
