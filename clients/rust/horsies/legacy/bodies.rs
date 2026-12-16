//! The adapters from typed v9 bodies (`Task`, `BlockingTask`, `DatabaseStepTask`, `DurableFunction`,
//! `BlockingDurableFunction`, `Graph`), value codecs, child start hooks, and type checks to the core host traits.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use horsies_core::catalog::BuiltInCode as CoreBuiltInCode;
use horsies_core::check::CheckText;
use horsies_core::host::{
    AppCodec, AsyncTaskFn, BlockingTaskFn, ChildHookFailure, ChildStartHook, DatabaseStepBody,
    DatabaseStepBodyError, DatabaseStepFuture, DatabaseStepTx, DurableBody, DurableBodyError,
    DurableBodyFuture, DurableContextHandle, GraphBuildContext, GraphBuildFuture, GraphBuilder,
    NamedChildStartHook, RawTaskResult, RegisteredTask, ResultBlocks, StoredValueTypeCheck,
    TaskError, TaskMetadata, TypeMismatch,
};
use horsies_core::values::{
    CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
    ValueCodec as CoreValueCodec,
};
use serde::de::DeserializeOwned;

use crate::app::{ChildProcessStart, CodecContext, CodecRole, CodecRoot, ValueCodec};
use crate::context::Attempt;
use crate::definitions::{
    BlockingDatabaseStepTask, BlockingDurableFunction, BlockingTask, DatabaseStepTask,
    DurableFunction, Graph, HorsiesError, Task,
};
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
            )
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

/// The result of a body that returned `output`.
fn result_of_output<T: serde::Serialize>(output: &T) -> RawTaskResult {
    let bytes = match serde_json::to_vec(output) {
        Ok(bytes) => bytes,
        Err(cause) => {
            return RawTaskResult::Err(TaskError::from_built_in_code(
                CoreBuiltInCode::ReturnTypeMismatch,
                format!("the output does not encode as JSON: {cause}"),
            ))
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
    specs: Arc<crate::registry::CallSpecs>,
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
            match D::run(attempt, input).await {
                Ok(output) => result_of_output(&output),
                Err(error) => RawTaskResult::Err(task_error_of(&error)),
            }
        })
    }
}

struct BlockingBodyOf<D> {
    specs: Arc<crate::registry::CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingTask> BlockingTaskFn for BlockingBodyOf<D> {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        let input = match serde_json::from_slice::<D::Input>(args) {
            Ok(input) => input,
            Err(cause) => return unreadable_input(&cause),
        };
        let attempt = crate::blocking::Attempt::of_current_scope(Arc::clone(&self.specs));
        match D::run(attempt, input) {
            Ok(output) => result_of_output(&output),
            Err(error) => RawTaskResult::Err(task_error_of(&error)),
        }
    }
}

/// The registered body of the async task `D`.
pub(crate) fn async_task_body<D: Task>(specs: Arc<crate::registry::CallSpecs>) -> RegisteredTask {
    RegisteredTask::Async {
        task: Arc::new(AsyncBodyOf::<D> {
            specs,
            definition: PhantomData,
        }),
        metadata: TaskMetadata::in_module(module_path!()),
    }
}

/// The registered body of the blocking task `D`.
pub(crate) fn blocking_task_body<D: BlockingTask>(
    specs: Arc<crate::registry::CallSpecs>,
) -> RegisteredTask {
    RegisteredTask::Blocking {
        task: Arc::new(BlockingBodyOf::<D> {
            specs,
            definition: PhantomData,
        }),
        metadata: TaskMetadata::in_module(module_path!()),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// Database step tasks
// ---------------------------------------------------------------------------------------------------------------------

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

/// The result of a step body: its output or declared error, unless a statement of the body failed in a way that
/// decides how the core ends the attempt (a lost connection, a statement that was not sent, a time bound).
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
    specs: Arc<crate::registry::CallSpecs>,
    tx: DatabaseStepTx<'a, 'tx>,
    plain_input: Vec<u8>,
    body: F,
) -> DatabaseStepFuture<'a>
where
    In: DeserializeOwned + Send + 'static,
    Out: serde::Serialize + Send + 'static,
    Err: HorsiesError,
    F: for<'c> FnOnce(
            &'c mut crate::app::CallerTransaction<'c>,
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
        let mut connection = crate::step_connection::StepConnection::of_requests(requests.clone());
        let mut transaction =
            crate::app::CallerTransaction::of_step(specs, requests, &mut connection);
        let user = body(&mut transaction, input);
        let (result, deciding_failure) =
            crate::step_connection::serve_step(&mut tx, jobs, user).await;
        step_end(result, deciding_failure)
    })
}

/// The body of a blocking database step: `body` runs on a blocking thread, on a blocking caller transaction over the
/// step's transaction.
pub(crate) fn run_blocking_step<'a, 'tx, In, Out, Err, F>(
    specs: Arc<crate::registry::CallSpecs>,
    tx: DatabaseStepTx<'a, 'tx>,
    plain_input: Vec<u8>,
    body: F,
) -> DatabaseStepFuture<'a>
where
    In: DeserializeOwned + Send + 'static,
    Out: serde::Serialize + Send + 'static,
    Err: HorsiesError,
    F: FnOnce(&mut crate::blocking::CallerTransaction<'_>, In) -> Result<Out, Err> + Send + 'static,
{
    Box::pin(async move {
        let mut tx = tx;
        let input = serde_json::from_slice::<In>(&plain_input)
            .map_err(|cause| step_unreadable_input(&cause))?;
        let (requests, jobs) = crate::step_connection::step_channel();
        let user = tokio::task::spawn_blocking(move || {
            let mut connection = crate::blocking::StepConnection::of_requests(requests.clone());
            let mut transaction =
                crate::blocking::CallerTransaction::of_step(specs, requests, &mut connection);
            body(&mut transaction, input)
        });
        let (joined, deciding_failure) =
            crate::step_connection::serve_step(&mut tx, jobs, user).await;
        match joined {
            Ok(result) => step_end(result, deciding_failure),
            Err(join_error) => match join_error.try_into_panic() {
                Ok(payload) => std::panic::resume_unwind(payload),
                Err(cancelled) => Err(DatabaseStepBodyError::Unhandled(format!(
                    "the blocking database step body did not finish: {cancelled}"
                ))),
            },
        }
    })
}

struct DatabaseStepBodyOf<D> {
    specs: Arc<crate::registry::CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

fn run_of_async_step<'c, D: DatabaseStepTask>(
    tx: &'c mut crate::app::CallerTransaction<'c>,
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
    specs: Arc<crate::registry::CallSpecs>,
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

pub(crate) fn database_step_body<D: DatabaseStepTask>(
    specs: Arc<crate::registry::CallSpecs>,
) -> Arc<dyn DatabaseStepBody> {
    Arc::new(DatabaseStepBodyOf::<D> {
        specs,
        definition: PhantomData,
    })
}

pub(crate) fn blocking_database_step_body<D: BlockingDatabaseStepTask>(
    specs: Arc<crate::registry::CallSpecs>,
) -> Arc<dyn DatabaseStepBody> {
    Arc::new(BlockingDatabaseStepBodyOf::<D> {
        specs,
        definition: PhantomData,
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// Durable functions and graphs
// ---------------------------------------------------------------------------------------------------------------------

fn workflow_result_to_body_result<T: serde::Serialize, E: HorsiesError>(
    result: crate::context::WorkflowResult<T, E>,
    end_run_cancelled_slot: &std::sync::Mutex<Option<horsies_core::host::EndRunCancelled>>,
) -> Result<horsies_core::host::DurableBodyResult, DurableBodyError> {
    use crate::context::WorkflowResult;
    use horsies_core::host::{CodePlace, DurableBodyResult, QuarantineDetail};

    match result {
        WorkflowResult::Completed(output) => match serde_json::to_vec(&output) {
            Ok(bytes) => Ok(DurableBodyResult::Completed(bytes)),
            Err(cause) => Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                CodePlace::DurableFunctionBody,
                &format!("workflow output did not encode as JSON: {cause}"),
            ))),
        },
        WorkflowResult::Failed(error) => {
            let error_code = error.code().to_owned();
            let error_data = match serde_json::to_vec(&error) {
                Ok(bytes) => Some(bytes),
                Err(cause) => {
                    return Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                        CodePlace::DurableFunctionBody,
                        &format!("workflow error `{error_code}` did not encode as JSON: {cause}"),
                    )))
                }
            };
            Ok(DurableBodyResult::Failed {
                error_message: Some(format!("workflow failed with declared error {error_code}")),
                error_code,
                error_data,
            })
        }
        WorkflowResult::CancelledByEndRequest(_) => {
            let core_cancelled = end_run_cancelled_slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            match core_cancelled {
                Some(token) => Ok(DurableBodyResult::CancelledByEndRequest(token)),
                None => Err(DurableBodyError::Quarantine(QuarantineDetail::code_raised(
                    CodePlace::DurableFunctionBody,
                    "returned CancelledByEndRequest without a received EndRequested on this run",
                ))),
            }
        }
        WorkflowResult::NewSegment(segment) => Ok(DurableBodyResult::NewSegment {
            carry_bytes: segment.carry_bytes,
            target_version: segment.target_version,
        }),
    }
}

struct AsyncDurableBodyOf<D> {
    specs: Arc<crate::registry::CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
    definition: PhantomData<fn() -> D>,
}

impl<D: DurableFunction> DurableBody for AsyncDurableBodyOf<D> {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let specs = Arc::clone(&self.specs);
        let codec = Arc::clone(&self.codec);
        Box::pin(async move {
            let input = match serde_json::from_slice::<D::Input>(&context.facts().input) {
                Ok(input) => input,
                Err(cause) => {
                    return Err(DurableBodyError::Quarantine(
                        horsies_core::host::QuarantineDetail::code_raised(
                            horsies_core::host::CodePlace::DurableFunctionBody,
                            &format!("stored workflow input did not decode: {cause}"),
                        ),
                    ))
                }
            };
            let ctx = crate::context::WorkflowContext::new(
                context,
                specs,
                codec,
                D::NAME,
                crate::calls_durable::SuspendMode::AsyncPending,
            );
            let end_run_slot = ctx.end_run_cancelled_slot();
            let result = D::run(ctx, input).await;
            workflow_result_to_body_result(result, &end_run_slot)
        })
    }
}

struct BlockingDurableBodyOf<D> {
    specs: Arc<crate::registry::CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
    definition: PhantomData<fn() -> D>,
}

impl<D: BlockingDurableFunction> DurableBody for BlockingDurableBodyOf<D> {
    fn run(&self, context: DurableContextHandle) -> DurableBodyFuture {
        let specs = Arc::clone(&self.specs);
        let codec = Arc::clone(&self.codec);
        Box::pin(async move {
            let input = match serde_json::from_slice::<D::Input>(&context.facts().input) {
                Ok(input) => input,
                Err(cause) => {
                    return Err(DurableBodyError::Quarantine(
                        horsies_core::host::QuarantineDetail::code_raised(
                            horsies_core::host::CodePlace::DurableFunctionBody,
                            &format!("stored workflow input did not decode: {cause}"),
                        ),
                    ))
                }
            };
            let ctx = crate::blocking::WorkflowContext::new(context, specs, codec, D::NAME);
            let end_run_slot = ctx.end_run_cancelled_slot();
            let joined = tokio::task::spawn_blocking(move || D::run(ctx, input)).await;
            match joined {
                Ok(result) => workflow_result_to_body_result(result, &end_run_slot),
                Err(failed) => match failed.try_into_panic() {
                    Ok(payload) => std::panic::resume_unwind(payload),
                    Err(cancelled) => Err(DurableBodyError::Quarantine(
                        horsies_core::host::QuarantineDetail::code_raised(
                            horsies_core::host::CodePlace::DurableFunctionBody,
                            &format!("blocking durable body task cancelled: {cancelled}"),
                        ),
                    )),
                },
            }
        })
    }
}

struct GraphBuilderOf<D> {
    specs: Arc<crate::registry::CallSpecs>,
    definition: PhantomData<fn() -> D>,
}

impl<D: Graph> GraphBuilder for GraphBuilderOf<D> {
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        let result = crate::graph_build::run_graph_build::<D>(&self.specs, ctx);
        Box::pin(std::future::ready(result))
    }
}

pub(crate) fn async_durable_body<D: DurableFunction>(
    specs: Arc<crate::registry::CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
) -> Arc<dyn DurableBody> {
    Arc::new(AsyncDurableBodyOf::<D> {
        specs,
        codec,
        definition: PhantomData,
    })
}

pub(crate) fn blocking_durable_body<D: BlockingDurableFunction>(
    specs: Arc<crate::registry::CallSpecs>,
    codec: Arc<dyn CoreValueCodec>,
) -> Arc<dyn DurableBody> {
    Arc::new(BlockingDurableBodyOf::<D> {
        specs,
        codec,
        definition: PhantomData,
    })
}

pub(crate) fn graph_builder<D: Graph>(
    specs: Arc<crate::registry::CallSpecs>,
) -> Arc<dyn GraphBuilder> {
    Arc::new(GraphBuilderOf::<D> {
        specs,
        definition: PhantomData,
    })
}

// ---------------------------------------------------------------------------------------------------------------------
// Stored value type checks (for check_live)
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

pub(crate) fn json_type_check<V: DeserializeOwned + Send + Sync + 'static>(
) -> Arc<dyn StoredValueTypeCheck> {
    Arc::new(JsonTypeCheck::<V>(PhantomData))
}

// ---------------------------------------------------------------------------------------------------------------------
// ValueCodec and ChildProcessStart bridges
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
        let v9_ctx = codec_context_of_core(context);
        self.0.encode(plain, &v9_ctx)
    }

    fn decode(&self, encoded: &[u8], context: &CoreCodecContext) -> Option<Vec<u8>> {
        let v9_ctx = codec_context_of_core(context);
        self.0.decode(encoded, &v9_ctx)
    }
}

pub(crate) fn app_codec_of(codec: Option<&Arc<dyn ValueCodec>>) -> AppCodec {
    match codec {
        None => AppCodec::PlainValues,
        Some(codec) => AppCodec::Codec(Arc::new(ValueCodecBridge(Arc::clone(codec)))),
    }
}

pub(crate) fn core_codec_of(codec: Option<&Arc<dyn ValueCodec>>) -> Arc<dyn CoreValueCodec> {
    match codec {
        None => Arc::new(horsies_core::values::NoValueCodec),
        Some(codec) => Arc::new(ValueCodecBridge(Arc::clone(codec))),
    }
}

pub(crate) fn child_start_hook_of(start: Option<&ChildProcessStart>) -> ChildStartHook {
    match start {
        None => ChildStartHook::NoHook,
        Some(start) => {
            let func = Arc::clone(&start.function);
            ChildStartHook::Run(vec![NamedChildStartHook {
                name: "child_process_start".to_owned(),
                start: Box::new(move |_facts| {
                    Box::pin(async move {
                        let result = tokio::task::spawn_blocking(move || func()).await;
                        match result {
                            Ok(()) => Ok(()),
                            Err(err) => Err(ChildHookFailure {
                                cause: err.to_string(),
                            }),
                        }
                    })
                }),
            }])
        }
    }
}
