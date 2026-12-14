//! The adapters from a typed body (`Task::run`, `BlockingTask::run`) to the byte-level body that the core calls.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use horsies_core::catalog::BuiltInCode as CoreBuiltInCode;
use horsies_core::host::{
    AsyncTaskFn, BlockingTaskFn, RawTaskResult, RegisteredTask, ResultBlocks, TaskError,
    TaskMetadata,
};

use crate::context::Attempt;
use crate::definitions::{BlockingTask, HorsiesError, Task};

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
    match error
        .encode_error()
        .map(|text| horsies_core::values::JsonText::parse(&text))
    {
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

struct AsyncBodyOf<D>(PhantomData<fn() -> D>);

impl<D: Task> AsyncTaskFn for AsyncBodyOf<D> {
    fn execute(&self, args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        let input = serde_json::from_slice::<D::Input>(args);
        Box::pin(async move {
            let input = match input {
                Ok(input) => input,
                Err(cause) => return unreadable_input(&cause),
            };
            let attempt = Attempt::of_current_scope();
            match D::run(attempt, input).await {
                Ok(output) => result_of_output(&output),
                Err(error) => RawTaskResult::Err(task_error_of(&error)),
            }
        })
    }
}

struct BlockingBodyOf<D>(PhantomData<fn() -> D>);

impl<D: BlockingTask> BlockingTaskFn for BlockingBodyOf<D> {
    fn execute(&self, args: &[u8]) -> RawTaskResult {
        let input = match serde_json::from_slice::<D::Input>(args) {
            Ok(input) => input,
            Err(cause) => return unreadable_input(&cause),
        };
        let attempt = crate::blocking::Attempt::of_current_scope();
        match D::run(attempt, input) {
            Ok(output) => result_of_output(&output),
            Err(error) => RawTaskResult::Err(task_error_of(&error)),
        }
    }
}

/// The registered body of the async task `D`.
pub(crate) fn async_task_body<D: Task>() -> RegisteredTask {
    RegisteredTask::Async {
        task: Arc::new(AsyncBodyOf::<D>(PhantomData)),
        metadata: TaskMetadata::in_module(module_path!()),
    }
}

/// The registered body of the blocking task `D`.
pub(crate) fn blocking_task_body<D: BlockingTask>() -> RegisteredTask {
    RegisteredTask::Blocking {
        task: Arc::new(BlockingBodyOf::<D>(PhantomData)),
        metadata: TaskMetadata::in_module(module_path!()),
    }
}

/// Items that the code of `#[derive(HorsiesError)]` calls. Not part of the API.
#[doc(hidden)]
pub mod private {
    pub fn encode_error<E: serde::Serialize>(error: &E) -> Result<String, String> {
        serde_json::to_string(error).map_err(|cause| cause.to_string())
    }

    pub fn decode_error<E: serde::de::DeserializeOwned>(text: &str) -> Result<E, String> {
        serde_json::from_str(text).map_err(|cause| cause.to_string())
    }
}
