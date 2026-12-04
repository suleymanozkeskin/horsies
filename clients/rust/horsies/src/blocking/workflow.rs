//! The blocking forms of the graph starts and of the graph run handle
//! (Python's sync `builder.start` and `resend_start`, and the sync methods
//! of `GraphWorkflowHandle`).
//!
//! As for the other views, a view method has the name, the arguments and
//! the result type of the async method, and runs that method on the core's
//! process runtime.
//!
//! - On a thread that runs a tokio runtime the call runs nothing and
//!   answers the `ASYNC_CONTEXT` member of its catalog: a start answers
//!   `WorkflowStartError::AsyncContext` with the workflow id of the
//!   start, nothing written (Python `WorkflowStartAsyncContext`); `status`,
//!   `results`, `nodes`, `cancel`, `pause` and `resume` answer
//!   `WorkflowHandleError::AsyncContext` (Python `WorkflowHandleAsyncContext`); `get`
//!   and `result_for` answer `GraphWorkflowReadError::AsyncContext` (Python's
//!   `RetrievalCode.ASYNC_CONTEXT`).
//! - The thread check comes first, as in Python's `builder.start`: a
//!   builder's build runs inside its start, so on a runtime thread the
//!   build does not run either. Two checks come before it: `resend_start`
//!   checks its error (`VALIDATION_FAILED` for an error that the start
//!   cannot retry), and `get` checks its limit (`InvalidInput`) and then
//!   refuses a wait in a process that runs task bodies (`WaitInsideTask`).
//! - When the OS refused the threads of the process runtime, a start
//!   answers `ENQUEUE_FAILED` with the workflow id, a handle method
//!   `DATABASE_OPERATION_FAILED`, and `get` and `result_for` `DatabaseError`, each
//!   retryable; nothing ran.
//! - In a process that was forked without `exec` after the process runtime
//!   started, every call panics before it runs anything.

use std::collections::BTreeMap;
use std::future::Future;

use horsies_core::core::workflow::validate_start_retry;
use horsies_core::process_runtime::ProcessRuntimeRefusal;
use horsies_core::{
    process_role, wait_inside_task_message, BrokerError, CustomCode, HandleOperation, HandleResult,
    ProcessRole, RunState as WorkflowStatus, WorkflowError, WorkflowHandleError,
    WorkflowHandleErrorCode, WorkflowStartError,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use uuid::Uuid;

use super::{async_context_message, place, Place};
use crate::workflow::new_workflow_id;
use crate::{
    CustomErrorCode, GraphNodeInfo, GraphWorkflowBuilder, GraphWorkflowHandle,
    GraphWorkflowReadError, NodeKey, NodeResult, TaskOutcome, WaitLimit,
};

/// The names of a blocking start: the workflow, and the call with its
/// async form for the `ASYNC_CONTEXT` message.
struct StartNames<'a> {
    workflow_name: &'a str,
    blocking_call: String,
    async_call: &'a str,
}

/// Run a start on the process runtime, or answer why it cannot run, with
/// `workflow_id`: the id that the start would have used, so
/// `start_with_id` or `resend_start` can run the same start later.
///
/// # Panics
///
/// In a fork ([`place`]).
fn block_start<H>(
    start: impl Future<Output = Result<H, WorkflowStartError>>,
    workflow_id: Uuid,
    names: &StartNames<'_>,
) -> Result<H, WorkflowStartError> {
    match place(format_args!("blocking {}", names.blocking_call)) {
        Place::Runs(runtime) => runtime.block_on(start),
        Place::AsyncContext => Err(WorkflowStartError::AsyncContext {
            message: async_context_message(&names.blocking_call, names.async_call),
            workflow_name: names.workflow_name.to_owned(),
            workflow_id,
        }),
        Place::RuntimeStartFailed(failed) => Err(WorkflowStartError::EnqueueFailed {
            message: format!("the start did not run: {failed}"),
            retryable: true,
            workflow_name: names.workflow_name.to_owned(),
            workflow_id,
            cause: Box::new(WorkflowError::Broker(BrokerError::ProcessRuntime(
                ProcessRuntimeRefusal::StartFailed {
                    cause: failed.cause,
                    os_error: failed.os_error,
                },
            ))),
        }),
    }
}

/// The blocking starts of a graph workflow builder.
pub struct GraphWorkflowBuilderView<'a, I, T> {
    builder: &'a GraphWorkflowBuilder<I, T>,
}

impl<I, T> GraphWorkflowBuilder<I, T> {
    /// The blocking forms of this builder's starts.
    pub fn blocking(&self) -> GraphWorkflowBuilderView<'_, I, T> {
        GraphWorkflowBuilderView { builder: self }
    }
}

impl<I, T> GraphWorkflowBuilderView<'_, I, T>
where
    I: Serialize + DeserializeOwned + 'static,
    T: DeserializeOwned + 'static,
{
    /// `GraphWorkflowBuilder::start`, blocking. On a runtime thread the
    /// build does not run.
    pub fn start(&self, input: I) -> Result<GraphWorkflowHandle<T>, WorkflowStartError> {
        let run_id = new_workflow_id();
        block_start(
            self.builder.start_with_id(input, run_id),
            run_id,
            &self.names("start()", "builder.start(input)"),
        )
    }

    /// `GraphWorkflowBuilder::start_with_id`, blocking. On a runtime thread
    /// the build does not run.
    pub fn start_with_id(
        &self,
        input: I,
        run_id: Uuid,
    ) -> Result<GraphWorkflowHandle<T>, WorkflowStartError> {
        block_start(
            self.builder.start_with_id(input, run_id),
            run_id,
            &self.names("start_with_id()", "builder.start_with_id(input, run_id)"),
        )
    }

    /// `GraphWorkflowBuilder::resend_start`, blocking. The error is checked
    /// first, on any thread, as in Python: `VALIDATION_FAILED` for an error
    /// that the start cannot retry. On a runtime thread the answer is
    /// `ASYNC_CONTEXT` with the run id of the error, and the build does not
    /// run.
    pub fn resend_start(
        &self,
        input: I,
        error: &WorkflowStartError,
    ) -> Result<GraphWorkflowHandle<T>, WorkflowStartError> {
        let run_id = validate_start_retry(error, self.builder.name())?;
        block_start(
            self.builder.resend_start(input, error),
            run_id,
            &self.names("resend_start()", "builder.resend_start(input, &error)"),
        )
    }

    fn names<'s>(&'s self, method: &str, async_call: &'s str) -> StartNames<'s> {
        StartNames {
            workflow_name: self.builder.name(),
            blocking_call: format!(
                "GraphWorkflowBuilder::{method} of builder '{}'",
                self.builder.name()
            ),
            async_call,
        }
    }
}

/// The blocking reads and changes of a graph run handle.
pub struct GraphWorkflowHandleView<'a, T> {
    handle: &'a GraphWorkflowHandle<T>,
}

impl<T> GraphWorkflowHandle<T> {
    /// The blocking forms of this handle's reads and changes.
    pub fn blocking(&self) -> GraphWorkflowHandleView<'_, T> {
        GraphWorkflowHandleView { handle: self }
    }
}

impl<T> GraphWorkflowHandleView<'_, T> {
    /// `GraphWorkflowHandle::status`, blocking.
    pub fn status(&self) -> HandleResult<WorkflowStatus> {
        self.block_handle(self.handle.status(), "status()", &HandleOperation::Status)
    }

    /// `GraphWorkflowHandle::results`, blocking.
    pub fn results(&self) -> HandleResult<BTreeMap<String, NodeResult>> {
        self.block_handle(
            self.handle.results(),
            "results()",
            &HandleOperation::Results,
        )
    }

    /// `GraphWorkflowHandle::nodes`, blocking.
    pub fn nodes(&self) -> HandleResult<Vec<GraphNodeInfo>> {
        self.block_handle(self.handle.nodes(), "nodes()", &HandleOperation::Tasks)
    }

    /// `GraphWorkflowHandle::cancel`, blocking.
    pub fn cancel(&self) -> HandleResult<()> {
        self.block_handle(self.handle.cancel(), "cancel()", &HandleOperation::Cancel)
    }

    /// `GraphWorkflowHandle::pause`, blocking.
    pub fn pause(&self) -> HandleResult<bool> {
        self.block_handle(self.handle.pause(), "pause()", &HandleOperation::Pause)
    }

    /// `GraphWorkflowHandle::resume`, blocking.
    pub fn resume(&self) -> HandleResult<bool> {
        self.block_handle(self.handle.resume(), "resume()", &HandleOperation::Resume)
    }

    /// `GraphWorkflowHandle::result_for`, blocking. Not a wait: it runs in a
    /// process that runs task bodies too.
    pub fn result_for<V, E>(
        &self,
        key: &NodeKey<V>,
    ) -> Result<TaskOutcome<V, E>, GraphWorkflowReadError>
    where
        V: DeserializeOwned,
        E: CustomErrorCode,
    {
        self.block_read(
            self.handle.result_for::<V, E>(key),
            "result_for()",
            "result_for(&key)",
        )
    }

    /// Run a handle method on the process runtime, or answer why it cannot
    /// run. A process runtime that did not start is `DATABASE_OPERATION_FAILED`
    /// of `operation`, retryable, with the refusal as its cause.
    ///
    /// # Panics
    ///
    /// In a fork ([`place`]).
    fn block_handle<V>(
        &self,
        call: impl Future<Output = HandleResult<V>>,
        method: &str,
        operation: &HandleOperation,
    ) -> HandleResult<V> {
        let workflow_id = self.handle.run_id();
        match place(format_args!(
            "blocking GraphWorkflowHandle::{method} for run {workflow_id}"
        )) {
            Place::Runs(runtime) => runtime.block_on(call),
            Place::AsyncContext => Err(WorkflowHandleError::AsyncContext {
                message: async_context_message(
                    &format!("GraphWorkflowHandle::{method} for run {workflow_id}"),
                    &format!("handle.{method}"),
                ),
                workflow_id,
            }),
            Place::RuntimeStartFailed(failed) => {
                let message = operation
                    .failure_message(workflow_id, &format!("the call did not run: {failed}"));
                Err(WorkflowHandleError::DatabaseOperationFailed {
                    message,
                    retryable: true,
                    workflow_id,
                    cause: WorkflowError::Broker(BrokerError::ProcessRuntime(
                        ProcessRuntimeRefusal::StartFailed {
                            cause: failed.cause,
                            os_error: failed.os_error,
                        },
                    )),
                })
            }
        }
    }

    /// Run a read of the outcome on the process runtime, or answer why it
    /// cannot run.
    ///
    /// # Panics
    ///
    /// In a fork ([`place`]).
    fn block_read<V>(
        &self,
        read: impl Future<Output = Result<V, GraphWorkflowReadError>>,
        method: &str,
        async_method: &str,
    ) -> Result<V, GraphWorkflowReadError> {
        let workflow_id = self.handle.run_id();
        match place(format_args!(
            "blocking GraphWorkflowHandle::{method} for run {workflow_id}"
        )) {
            Place::Runs(runtime) => runtime.block_on(read),
            Place::AsyncContext => Err(GraphWorkflowReadError::AsyncContext {
                message: async_context_message(
                    &format!("GraphWorkflowHandle::{method} for run {workflow_id}"),
                    &format!("handle.{async_method}"),
                ),
            }),
            Place::RuntimeStartFailed(failed) => Err(GraphWorkflowReadError::DatabaseError {
                database_code: WorkflowHandleErrorCode::DatabaseOperationFailed,
                message: format!("the read did not run: {failed}"),
                retryable: true,
            }),
        }
    }
}

impl<T> GraphWorkflowHandleView<'_, T>
where
    T: DeserializeOwned + 'static,
{
    /// `GraphWorkflowHandle::get`, blocking. The limit is the first check, as in
    /// the async form: a `Within` limit above `MAX_WAIT_LIMIT_MS` is
    /// `InvalidInput`. Then, in Python's order: a process that runs task
    /// bodies refuses the wait (`WaitInsideTask`), then a runtime thread
    /// answers `AsyncContext`.
    pub fn get(
        &self,
        wait: WaitLimit,
    ) -> Result<TaskOutcome<T, CustomCode>, GraphWorkflowReadError> {
        let _checked = self.handle.checked_wait(wait)?;
        if process_role() == ProcessRole::RunsTaskBodies {
            return Err(GraphWorkflowReadError::WaitInsideTask {
                message: wait_inside_task_message(&format!(
                    "GraphWorkflowHandle.get() for run {}",
                    self.handle.run_id()
                )),
            });
        }
        self.block_read(self.handle.get(wait), "get()", "get(wait)")
    }
}

#[cfg(test)]
mod tests;
