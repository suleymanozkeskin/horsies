//! The handle of a started workflow (Python `GraphWorkflowHandle`): its status,
//! its result, the results of its nodes, and pause, resume and cancel.
//!
//! The core reads the stored values as text; the handle decodes them with
//! its types. Two error forms, as Python's:
//!
//! - `get` and `result_for` return
//!   `Result<TaskOutcome<..>, GraphWorkflowReadError>`:
//!   the outer error is the read failing (the wait limit passed, the
//!   workflow is not found, the stored value does not read, the database
//!   failed); the inner value is the outcome. A workflow holds the codes of
//!   many tasks, so `get` reads custom codes as checked text (`CustomCode`);
//!   `result_for` reads one node with that node's types.
//! - `status`, `results`, `nodes`, `cancel`, `pause` and `resume` return
//!   `HandleResult`, with Python's handle codes.

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use horsies_core::core::codec::{check_json_text, from_json_str};
use horsies_core::core::task::StoredErrorRefused;
use horsies_core::handle::CoreConnection;
use horsies_core::JsonText;
use horsies_core::{
    process_role, wait_inside_task_message, BuiltInTaskCode, CustomCode, HandleOperation,
    HandleResult, NodeResultRead, NodeResultsRead, NodesRead, OperationalCode, OutcomeCode,
    PostgresBroker, ProcessRole, RetrievalCode, RunState as WorkflowStatus, StoredNode,
    SubWorkflowSummary, TaskResult, TerminalErrorStatus, WaitLimit, WorkflowEnd, WorkflowError,
    WorkflowHandleError, WorkflowHandleErrorCode, WorkflowNodeStatus, WorkflowWait,
};
use serde::de::DeserializeOwned;
use uuid::Uuid;

use super::node::NodeKey;
use super::registry::WorkflowRegistry;
use crate::handle::{checked_wait, read_stored_result};
use crate::process_state::refuse_in_a_fork;
use crate::{CustomErrorCode, TaskError, TaskOutcome, UnknownCustomCode, WaitLimitRefused};

/// Why a read of a graph run gave no outcome.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphWorkflowReadError {
    /// `WAIT_TIMEOUT`: the graph run had not ended when the wait limit
    /// passed. A later read may find it ended.
    #[error("timed out waiting for graph run {run_id}; it may still run")]
    WaitTimeout { run_id: Uuid },
    /// `RUN_NOT_FOUND`: no graph run has the id.
    #[error("graph run {run_id} not found")]
    RunNotFound { run_id: Uuid },
    /// `NODE_NOT_FOUND`: the graph run exists and has no node of this id.
    /// The same id gives the same error on every read.
    #[error("graph run {run_id} has no node '{node_id}'")]
    NodeNotFound { run_id: Uuid, node_id: String },
    /// `RESULT_NOT_READY`: the node exists and stores no result yet. A later
    /// read may find one.
    #[error("node '{node_id}' of graph run {run_id} stores no result")]
    ResultNotReady { run_id: Uuid, node_id: String },
    /// `RESULT_DESERIALIZATION_ERROR`: the stored value does not read with
    /// the handle's types. `cause` names no value.
    #[error("the stored value of graph run {run_id} does not read: {cause}")]
    ResultDeserializationError { run_id: Uuid, cause: String },
    /// `UNKNOWN_CUSTOM_CODE`: the stored error has a custom code that the
    /// asked code type does not name.
    #[error("the stored error of graph run {run_id}: {cause}")]
    UnknownCustomCode {
        run_id: Uuid,
        cause: UnknownCustomCode,
    },
    /// `INVALID_INPUT`: the `WaitLimit::Within` limit is above
    /// `MAX_WAIT_LIMIT_MS`. It is the first check of `get`: nothing was
    /// read. The same limit is refused again.
    #[error("invalid input for the read of graph run {run_id}: {cause}")]
    InvalidInput {
        run_id: Uuid,
        cause: WaitLimitRefused,
    },
    /// `WAIT_INSIDE_TASK`: a result wait in a process that runs task bodies.
    /// Nothing was read.
    #[error("{message}")]
    WaitInsideTask { message: String },
    /// `ASYNC_CONTEXT`: a blocking read on a thread that runs a tokio
    /// runtime; its wait would stall the runtime. Nothing was read; the
    /// async form reads.
    #[error("{message}")]
    AsyncContext { message: String },
    /// `DATABASE_ERROR`: the database or the connection failed.
    /// `database_code` is the handle code of the failed operation;
    /// `retryable` is the classification of the cause.
    #[error("the read failed ({database_code}): {message}")]
    DatabaseError {
        database_code: WorkflowHandleErrorCode,
        message: String,
        retryable: bool,
    },
}

impl GraphWorkflowReadError {
    /// The built-in code of this failure, as Python's handle stores it.
    pub fn code(&self) -> BuiltInTaskCode {
        match self {
            Self::WaitTimeout { .. } => RetrievalCode::WaitTimeout.into(),
            Self::RunNotFound { .. } => RetrievalCode::RunNotFound.into(),
            Self::NodeNotFound { .. } => RetrievalCode::NodeNotFound.into(),
            Self::ResultNotReady { .. } => RetrievalCode::ResultNotReady.into(),
            Self::ResultDeserializationError { .. } => {
                OperationalCode::ResultDeserializationError.into()
            }
            Self::UnknownCustomCode { .. } => RetrievalCode::UnknownCustomCode.into(),
            Self::InvalidInput { .. } => RetrievalCode::InvalidInput.into(),
            Self::WaitInsideTask { .. } => RetrievalCode::WaitInsideTask.into(),
            Self::AsyncContext { .. } => RetrievalCode::AsyncContext.into(),
            Self::DatabaseError { .. } => OperationalCode::DatabaseError.into(),
        }
    }

    fn of_handle_error(error: WorkflowHandleError) -> Self {
        match error {
            WorkflowHandleError::NotFound {
                workflow_id: run_id,
                ..
            } => Self::RunNotFound { run_id },
            WorkflowHandleError::StoredDataInvalid {
                workflow_id: run_id,
                message,
                ..
            } => Self::ResultDeserializationError {
                run_id,
                cause: message,
            },
            WorkflowHandleError::AsyncContext { message, .. } => Self::AsyncContext { message },
            failed @ (WorkflowHandleError::DatabaseOperationFailed { .. }
            | WorkflowHandleError::ResumeRecoveryFailed { .. }) => Self::DatabaseError {
                database_code: failed.code(),
                message: failed.message().to_owned(),
                retryable: failed.retryable(),
            },
        }
    }
}

/// The stored result of one node, read with no type: its outcome with the
/// value as its stored text and the custom codes as text, or why it does not
/// read.
#[derive(Debug, Clone, PartialEq)]
pub enum NodeResult {
    Outcome(TaskOutcome<JsonText, CustomCode>),
    /// The stored text does not read as a result envelope.
    Unreadable {
        cause: String,
    },
}

/// One node of a workflow: the same type as the Python `GraphNodeInfo`.
#[derive(Debug, Clone, PartialEq)]
pub struct GraphNodeInfo {
    /// The node id; `None` for a node stored without one.
    pub node_id: Option<String>,
    pub index: i32,
    /// The task name, or the child's workflow name.
    pub name: String,
    pub status: WorkflowNodeStatus,
    /// The stored result, when the node has one.
    pub result: Option<NodeResult>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    /// The child graph run of a child graph node.
    pub child_run_id: Option<Uuid>,
    /// The summary of the ended child run of a child graph node.
    pub child_run_summary: Option<SubWorkflowSummary>,
}

/// The handle of one graph run whose result type is `T` (Python
/// `GraphWorkflowHandle[T]`). Clones share one run.
///
/// # Panics
///
/// Every method that runs on the core, async or blocking, panics in a
/// process that was forked without `exec` after the core's process runtime
/// started in its parent: a fork is a state of the process, never an error
/// value of a call. Nothing ran.
pub struct GraphWorkflowHandle<T> {
    run_id: Uuid,
    reads: Arc<CoreConnection>,
    workflows: Arc<WorkflowRegistry>,
    types: PhantomData<fn() -> T>,
}

impl<T> Clone for GraphWorkflowHandle<T> {
    fn clone(&self) -> Self {
        Self {
            run_id: self.run_id,
            reads: Arc::clone(&self.reads),
            workflows: Arc::clone(&self.workflows),
            types: PhantomData,
        }
    }
}

impl<T> std::fmt::Debug for GraphWorkflowHandle<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GraphWorkflowHandle")
            .field("run_id", &self.run_id)
            .finish_non_exhaustive()
    }
}

impl<T> GraphWorkflowHandle<T> {
    /// The handle of `run_id`, read through `reads`; a resume builds
    /// the owed children from `workflows`.
    pub(crate) fn new(
        run_id: Uuid,
        reads: Arc<CoreConnection>,
        workflows: Arc<WorkflowRegistry>,
    ) -> Self {
        Self {
            run_id,
            reads,
            workflows,
            types: PhantomData,
        }
    }

    /// The run id.
    pub fn run_id(&self) -> Uuid {
        self.run_id
    }

    /// The connected broker of the handle for its method `method`, which
    /// runs `operation`, or `DATABASE_OPERATION_FAILED` of `operation` with the
    /// broker error as its cause.
    ///
    /// # Panics
    ///
    /// In a fork, without `exec`, of the process that started the core's
    /// process runtime. Nothing ran.
    async fn broker(
        &self,
        method: &str,
        operation: HandleOperation,
    ) -> HandleResult<Arc<PostgresBroker>> {
        refuse_in_a_fork(format_args!(
            "GraphWorkflowHandle::{method} of workflow {}",
            self.run_id
        ));
        self.reads
            .initialized_broker()
            .await
            .map_err(|error| WorkflowHandleError::connect_failed(&operation, self.run_id, error))
    }

    /// The status of the workflow (Python `status`).
    ///
    /// Errors: `WORKFLOW_NOT_FOUND`; `STORED_DATA_INVALID`;
    /// `DATABASE_OPERATION_FAILED`.
    pub async fn status(&self) -> HandleResult<WorkflowStatus> {
        self.broker("status", HandleOperation::Status)
            .await?
            .workflow_status(self.run_id)
            .await
    }

    /// The stored result of each node that has one, by node id (Python
    /// `results`). A node stored without a node id is left out.
    ///
    /// Errors: `WORKFLOW_NOT_FOUND`; `DATABASE_OPERATION_FAILED`.
    pub async fn results(&self) -> HandleResult<BTreeMap<String, NodeResult>> {
        match self
            .broker("results", HandleOperation::Results)
            .await?
            .workflow_node_results(self.run_id)
            .await?
        {
            NodeResultsRead::WorkflowAbsent => Err(self.not_found()),
            NodeResultsRead::Nodes(nodes) => Ok(nodes
                .into_iter()
                .filter_map(|node| {
                    node.node_id
                        .map(|node_id| (node_id, node_result(&node.result)))
                })
                .collect()),
        }
    }

    /// Every node of the workflow in index order (Python `nodes`).
    ///
    /// Errors: `WORKFLOW_NOT_FOUND`; `STORED_DATA_INVALID` for a stored
    /// node status or summary that does not read; `DATABASE_OPERATION_FAILED`.
    pub async fn nodes(&self) -> HandleResult<Vec<GraphNodeInfo>> {
        match self
            .broker("nodes", HandleOperation::Tasks)
            .await?
            .workflow_nodes(self.run_id)
            .await?
        {
            NodesRead::WorkflowAbsent => Err(self.not_found()),
            NodesRead::Nodes(nodes) => nodes
                .into_iter()
                .map(|node| node_info(self.run_id, node))
                .collect(),
        }
    }

    /// Cancel the workflow and its descendants (Python `cancel`). A
    /// workflow that already ended is left as it is.
    ///
    /// Errors: `WORKFLOW_NOT_FOUND`; `DATABASE_OPERATION_FAILED`.
    pub async fn cancel(&self) -> HandleResult<()> {
        self.broker("cancel", HandleOperation::Cancel)
            .await?
            .cancel_workflow(self.run_id)
            .await
            .map(|_cancelled_now| ())
    }

    /// Pause a RUNNING workflow (Python `pause`): `true` when it paused,
    /// `false` when it is not RUNNING.
    ///
    /// Errors: `WORKFLOW_NOT_FOUND`; `DATABASE_OPERATION_FAILED`.
    pub async fn pause(&self) -> HandleResult<bool> {
        self.broker("pause", HandleOperation::Pause)
            .await?
            .pause_workflow(self.run_id)
            .await
    }

    /// Resume a PAUSED workflow (Python `resume`): `true` when it resumed,
    /// `false` when it is not PAUSED. The children that the resume owes
    /// build from the app's registered definitions.
    ///
    /// Errors: `WORKFLOW_NOT_FOUND`; `DATABASE_OPERATION_FAILED`;
    /// `STORED_DATA_INVALID`; `RESUME_RECOVERY_FAILED` (the resume
    /// committed, the work after it failed).
    pub async fn resume(&self) -> HandleResult<bool> {
        self.broker("resume", HandleOperation::Resume)
            .await?
            .resume_client_workflow(self.run_id, &*self.workflows)
            .await
    }

    /// The outcome of the node `key`, read with its output type `V` and the
    /// code type `E` (Python `result_for`). Not a wait.
    ///
    /// Errors: `RunNotFound` when no workflow has the id;
    /// `NodeNotFound` when the workflow has no node of the key's id;
    /// `ResultNotReady` while the node stores no result;
    /// `ResultDeserializationError`; `UnknownCustomCode`; `DatabaseError`.
    pub async fn result_for<V, E>(
        &self,
        key: &NodeKey<V>,
    ) -> Result<TaskOutcome<V, E>, GraphWorkflowReadError>
    where
        V: DeserializeOwned,
        E: CustomErrorCode,
    {
        let operation = HandleOperation::ResultFor {
            node_id: key.node_id().to_owned(),
        };
        let broker = self
            .broker("result_for", operation)
            .await
            .map_err(GraphWorkflowReadError::of_handle_error)?;
        let read = broker
            .workflow_node_result_read(self.run_id, key.node_id())
            .await
            .map_err(GraphWorkflowReadError::of_handle_error)?;
        match read {
            NodeResultRead::Stored(stored) => envelope_outcome(self.run_id, &stored.result),
            NodeResultRead::NotStored => Err(GraphWorkflowReadError::ResultNotReady {
                run_id: self.run_id,
                node_id: key.node_id().to_owned(),
            }),
            NodeResultRead::NodeAbsent => Err(GraphWorkflowReadError::NodeNotFound {
                run_id: self.run_id,
                node_id: key.node_id().to_owned(),
            }),
            NodeResultRead::WorkflowAbsent => Err(GraphWorkflowReadError::RunNotFound {
                run_id: self.run_id,
            }),
        }
    }

    fn not_found(&self) -> WorkflowHandleError {
        WorkflowHandleError::not_found(self.run_id)
    }
}

/// `STORED_DATA_INVALID` of `run_id` with `message`, not retryable:
/// the handle's own decode refused a stored value, `cause`.
fn stored_data_invalid(run_id: Uuid, message: String, cause: WorkflowError) -> WorkflowHandleError {
    WorkflowHandleError::StoredDataInvalid {
        message,
        workflow_id: run_id,
        cause,
    }
}

/// One stored node of `run_id`, read (Python `nodes`). Pure.
///
/// Errors: `STORED_DATA_INVALID` for a stored status outside the node
/// statuses, and for a stored sub-workflow summary that does not read. An
/// empty summary text does not read: a node without a summary stores NULL.
fn node_info(run_id: Uuid, node: StoredNode) -> HandleResult<GraphNodeInfo> {
    let status = serde_json::from_value::<WorkflowNodeStatus>(serde_json::Value::String(
        node.status.clone(),
    ))
    .map_err(|_| {
        stored_data_invalid(
            run_id,
            format!(
                "node {} has the stored status {:?}, which is not a node status",
                node.task_index, node.status
            ),
            WorkflowError::InvalidStatus(node.status.clone()),
        )
    })?;
    let child_run_summary = match node.sub_workflow_summary.as_deref() {
        None => None,
        Some(text) => Some(stored_summary(text).map_err(|cause| {
            stored_data_invalid(
                run_id,
                format!(
                    "node {} has a stored sub-workflow summary that does not read: {cause}",
                    node.task_index
                ),
                // The stored JSON does not read as a summary: a refused
                // deserialize of a stored value.
                WorkflowError::Serialization(<serde_json::Error as serde::de::Error>::custom(
                    cause,
                )),
            )
        })?),
    };
    Ok(GraphNodeInfo {
        node_id: node.node_id,
        index: node.task_index,
        name: node.task_name,
        status,
        result: node.result.as_deref().map(node_result),
        started_at: node.started_at,
        completed_at: node.completed_at,
        child_run_id: node.sub_workflow_id,
        child_run_summary,
    })
}

impl<T> GraphWorkflowHandle<T>
where
    T: DeserializeOwned + 'static,
{
    /// The result of the workflow, waiting while it runs, up to `wait`
    /// (`WaitLimit::NoLimit` waits until it ends) (Python `get`).
    ///
    /// The inner value is the workflow's outcome: its output read as `T`
    /// (`NoGraphOutput` for a workflow with no output node), or its
    /// error: the stored error of a FAILED, CANCELLED or EXPIRED workflow,
    /// the code of its status when it stored none, and `RUN_PAUSED` for
    /// a PAUSED workflow, which a resume can continue.
    ///
    /// The limit is the first check: a `Within` limit above
    /// `MAX_WAIT_LIMIT_MS` is `InvalidInput`. In a process that runs task
    /// bodies the wait is refused with `WaitInsideTask`. Both come before
    /// any statement.
    ///
    /// Errors: [`GraphWorkflowReadError`].
    pub async fn get(
        &self,
        wait: WaitLimit,
    ) -> Result<TaskOutcome<T, CustomCode>, GraphWorkflowReadError> {
        let checked = self.checked_wait(wait)?;
        if process_role() == ProcessRole::RunsTaskBodies {
            return Err(GraphWorkflowReadError::WaitInsideTask {
                message: wait_inside_task_message(&format!(
                    "GraphWorkflowHandle.get() for workflow {}",
                    self.run_id
                )),
            });
        }
        let broker = self
            .broker("get", HandleOperation::Get)
            .await
            .map_err(GraphWorkflowReadError::of_handle_error)?;
        let waited = broker
            .wait_workflow_end(self.run_id, checked)
            .await
            .map_err(GraphWorkflowReadError::of_handle_error)?;
        match waited {
            WorkflowWait::TimedOut => Err(GraphWorkflowReadError::WaitTimeout {
                run_id: self.run_id,
            }),
            WorkflowWait::NotFound => Err(GraphWorkflowReadError::RunNotFound {
                run_id: self.run_id,
            }),
            WorkflowWait::Ended(end) => end_outcome(self.run_id, end),
        }
    }

    /// The wait of a read of this workflow, as the core's wait takes it
    /// ([`checked_wait`]). Pure.
    ///
    /// Errors: `InvalidInput` with the workflow id and the refusal.
    pub(crate) fn checked_wait(
        &self,
        wait: WaitLimit,
    ) -> Result<Option<std::time::Duration>, GraphWorkflowReadError> {
        checked_wait(wait).map_err(|cause| GraphWorkflowReadError::InvalidInput {
            run_id: self.run_id,
            cause,
        })
    }
}

/// The outcome of an ended workflow (Python `get` after its wait). Pure.
fn end_outcome<T>(
    run_id: Uuid,
    end: WorkflowEnd,
) -> Result<TaskOutcome<T, CustomCode>, GraphWorkflowReadError>
where
    T: DeserializeOwned + 'static,
{
    let unreadable =
        |cause: String| GraphWorkflowReadError::ResultDeserializationError { run_id, cause };
    match end {
        WorkflowEnd::Paused => Ok(TaskOutcome::Failed(TaskError::built_in(
            OutcomeCode::RunPaused,
            "workflow is paused awaiting intervention",
        ))),
        WorkflowEnd::Ended { status, error } => match error.as_deref() {
            None => Ok(TaskOutcome::Failed(TaskError::built_in(
                status_code(status),
                status_message(status),
            ))),
            Some("") => Err(unreadable("Workflow error payload is empty".to_owned())),
            Some(text) => stored_error(run_id, text).map(TaskOutcome::Failed),
        },
        WorkflowEnd::Completed { result } => match result.as_deref() {
            None => Err(unreadable(format!(
                "Workflow {run_id} is COMPLETED and its stored result is NULL"
            ))),
            Some("") => Err(unreadable(format!(
                "Workflow {run_id} is COMPLETED and its stored result is empty"
            ))),
            Some(text) => completed_outcome(run_id, text),
        },
    }
}

/// The outcome of a COMPLETED workflow's stored result, read with the
/// handle's type `T`. A workflow with no output node stores the plain
/// envelope with `ok` null, which reads as `NoGraphOutput`. A result of
/// the form that migrations before 1009 stored for such a workflow (the key
/// `__h_outputless_terminals__`) is not an envelope of the strict form: it is
/// unreadable for every `T`. Pure.
fn completed_outcome<T>(
    run_id: Uuid,
    text: &str,
) -> Result<TaskOutcome<T, CustomCode>, GraphWorkflowReadError>
where
    T: DeserializeOwned,
{
    check_json_text(text).map_err(|error| GraphWorkflowReadError::ResultDeserializationError {
        run_id,
        cause: format!("the result is not JSON: {error}"),
    })?;
    envelope_outcome(run_id, text)
}

/// The outcome of one stored result envelope, read with `V` and `E`
/// ([`read_stored_result`]: the value decodes from its own text). Pure.
fn envelope_outcome<V, E>(
    run_id: Uuid,
    text: &str,
) -> Result<TaskOutcome<V, E>, GraphWorkflowReadError>
where
    V: DeserializeOwned,
    E: CustomErrorCode,
{
    let stored = read_stored_result::<V>(text).map_err(|refused| {
        GraphWorkflowReadError::ResultDeserializationError {
            run_id,
            cause: refused.cause,
        }
    })?;
    match stored {
        TaskResult::Ok(value) => Ok(TaskOutcome::Succeeded(value)),
        TaskResult::Err(error) => TaskError::<E>::from_stored(error)
            .map(TaskOutcome::Failed)
            .map_err(|cause| GraphWorkflowReadError::UnknownCustomCode { run_id, cause }),
    }
}

/// The stored error of a workflow, read with custom codes as text (Python
/// `_decode_stored_workflow_error`). Its `data` keeps the stored text. Pure.
fn stored_error(run_id: Uuid, text: &str) -> Result<TaskError<CustomCode>, GraphWorkflowReadError> {
    let unreadable =
        |cause: String| GraphWorkflowReadError::ResultDeserializationError { run_id, cause };
    let stored =
        horsies_core::TaskError::from_stored_text(text).map_err(|refused| match refused {
            StoredErrorRefused::NotJson(error) => {
                unreadable(format!("Workflow error payload corrupt: {error}"))
            }
            StoredErrorRefused::NotAnObject => {
                unreadable("Workflow error payload is not a JSON object".to_owned())
            }
            refused @ (StoredErrorRefused::UnknownKey(_)
            | StoredErrorRefused::MissingField(_)
            | StoredErrorRefused::FieldInvalid { .. }
            | StoredErrorRefused::UserValue { .. }) => unreadable(format!(
                "Workflow error payload validation failed: {refused}"
            )),
        })?;
    TaskError::<CustomCode>::from_stored(stored)
        .map_err(|cause| GraphWorkflowReadError::UnknownCustomCode { run_id, cause })
}

/// The stored result of a node, read with no type: the value keeps its
/// stored text. Pure.
fn node_result(text: &str) -> NodeResult {
    match from_json_str::<TaskResult<JsonText>>(text) {
        Err(error) => NodeResult::Unreadable {
            cause: error.to_string(),
        },
        Ok(TaskResult::Ok(value)) => NodeResult::Outcome(TaskOutcome::Succeeded(value)),
        Ok(TaskResult::Err(error)) => match TaskError::<CustomCode>::from_stored(error) {
            Ok(error) => NodeResult::Outcome(TaskOutcome::Failed(error)),
            Err(cause) => NodeResult::Unreadable {
                cause: cause.to_string(),
            },
        },
    }
}

/// A stored sub-workflow summary, its output kept as its stored text. Pure.
fn stored_summary(text: &str) -> Result<SubWorkflowSummary, String> {
    SubWorkflowSummary::from_stored_text(text).map_err(|refused| refused.to_string())
}

/// The code of an ended status with no stored error (Python
/// `_terminal_outcome_code`).
fn status_code(status: TerminalErrorStatus) -> OutcomeCode {
    match status {
        TerminalErrorStatus::Failed => OutcomeCode::RunFailed,
        TerminalErrorStatus::Cancelled => OutcomeCode::RunCancelled,
        TerminalErrorStatus::Expired => OutcomeCode::RunExpired,
    }
}

/// Python's message of an ended status with no stored error.
fn status_message(status: TerminalErrorStatus) -> &'static str {
    match status {
        TerminalErrorStatus::Failed => "Workflow failed",
        TerminalErrorStatus::Cancelled => "Workflow cancelled",
        TerminalErrorStatus::Expired => "Workflow expired",
    }
}

#[cfg(test)]
mod tests;
