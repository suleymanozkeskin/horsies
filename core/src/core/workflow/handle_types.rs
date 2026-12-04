/// Typed error types for WorkflowHandle operations.
use uuid::Uuid;

use crate::broker::BrokerError;
use crate::failure_cause::FailureCause;
use crate::workflow_engine::error::WorkflowError;
///
/// Two error strategies by return type:
///
/// 1. **Wrap strategy** — methods that do not read an outcome
///    (status, cancel, pause, resume, results, tasks) return
///    `HandleResult<T>`. Infrastructure errors are `Err(RunHandleError)`.
///
/// 2. **Read strategy** — the reads of an outcome (`WorkflowHandle::get`,
///    `WorkflowHandle::result_for`) return the outcome or a read error:
///    Rust `Result<TaskOutcome, WorkflowReadError>`. A
///    failed read is the read error (`DATABASE_ERROR` for an infrastructure or
///    query failure), apart from the outcome of the workflow or the node,
///    instead of `HandleResult::Err(...)`.
///
/// Categorized handle operation failure codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "workflow_handle", values = "equal_text")]
pub enum RunHandleErrorCode {
    /// Run ID does not exist in the database.
    RunNotFound,
    /// Database query or commit failed.
    DatabaseOperationFailed,
    /// A stored value of the workflow does not parse (an unknown status, a stored JSON value). Nothing
    /// changed, and the same call returns the same error. Not retryable.
    StoredDataInvalid,
    /// `resume` resumed the workflow, and the recovery pass for its tree, which runs after that, failed.
    /// The workflow is RUNNING. Not retryable.
    ResumeRecoveryFailed,
    /// A sync or blocking handle method was called on a thread that runs an event loop or a tokio
    /// runtime. Its wait would stall that loop, so nothing ran.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// The workflow id text of a handle built from text is not a UUID. No
    /// handle was built, and the same text is refused again. A client that
    /// takes the id as text produces it; no handle operation gives it.
    InvalidRunId,
}

/// A workflow handle operation that the core runs: what the message of its
/// failures names (Python's handle texts) and the name of the core
/// operation, which is the subject of the exception of a failure (the
/// values of Python's `handle_records.WorkflowOperation`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandleOperation {
    Pause,
    Cancel,
    Status,
    /// The wait for the end of the workflow (`get`).
    Get,
    /// The read of the stored result of the node `node_id` (`result_for`).
    ResultFor {
        node_id: String,
    },
    Results,
    Tasks,
    Resume,
}

impl HandleOperation {
    /// The name of the core operation: the subject of the core's exception
    /// class of a failure. Pure.
    pub fn subject(&self) -> &'static str {
        match self {
            Self::Pause => "pause_workflow",
            Self::Cancel => "cancel_workflow",
            Self::Status => "workflow_status",
            Self::Get => "wait_workflow_result",
            Self::ResultFor { .. } => "workflow_node_result",
            Self::Results => "workflow_node_results",
            Self::Tasks => "workflow_nodes",
            Self::Resume => "resume_workflow",
        }
    }

    /// Python's message of a failure of this operation on `run_id`
    /// with the text `cause`. Pure.
    ///
    /// - `ResultFor`: `DB query failed for result_for node {node_id} in
    ///   workflow {run_id}: {cause}` (Python 0.7's text).
    /// - Every other operation: `{label} failed for workflow {run_id}:
    ///   {cause}`, with the label of Python's `handle_records._label`.
    pub fn failure_message(&self, run_id: Uuid, cause: &dyn std::fmt::Display) -> String {
        let label = match self {
            Self::ResultFor { node_id } => {
                return format!(
                    "DB query failed for result_for node {node_id} in workflow {run_id}: \
                     {cause}"
                );
            }
            Self::Pause => "Pause",
            Self::Cancel => "Cancel",
            Self::Status => "Status",
            Self::Get => "Get",
            Self::Results => "Results",
            Self::Tasks => "Tasks",
            Self::Resume => "Resume",
        };
        format!("{label} failed for workflow {run_id}: {cause}")
    }
}

impl std::fmt::Display for RunHandleErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RunNotFound => write!(f, "RUN_NOT_FOUND"),
            Self::DatabaseOperationFailed => write!(f, "DATABASE_OPERATION_FAILED"),
            Self::StoredDataInvalid => write!(f, "STORED_DATA_INVALID"),
            Self::ResumeRecoveryFailed => write!(f, "RESUME_RECOVERY_FAILED"),
            Self::AsyncContext => write!(f, "ASYNC_CONTEXT"),
            Self::InvalidRunId => write!(f, "INVALID_RUN_ID"),
        }
    }
}

/// The failure of a workflow handle operation: one variant per Python class
/// of `clients/python/horsies/core/models/workflow/handle_types.py` that the core or
/// a client of the core produces, each with the facts of its state only.
/// Carried inside `Err(...)` of a [`HandleResult`]. Each variant's doc is
/// its Python class doc (`ErrorCatalog`).
///
/// A variant without `cause` has the precondition cause of its state
/// ([`Self::failure_cause`]); a variant without `retryable` never clears.
/// A variant with an `exception` carries its typed cause, the
/// [`WorkflowError`], which the client builds that exception from
/// (`ErrorClassValues`).
#[derive(Debug, horsies_core_derive::ErrorCatalog, horsies_core_derive::ErrorClassValues)]
#[error_catalog(
    module = "workflow_handle_errors",
    code = "RunHandleErrorCode",
    union = "HandleCoreError",
    union_doc = "Every failure of a workflow handle operation that the core gives: one class per state."
)]
pub enum RunHandleError {
    /// No workflow has this id. Nothing changed.
    ///
    /// Not retryable: the same call returns this error until a workflow with
    /// this id exists. A repeat does not create it.
    #[error_class(class = "RunHandleNotFound", code = "RunNotFound", never_retryable)]
    NotFound {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "UuidText")]
        run_id: Uuid,
    },
    /// The operation failed with a database or driver error.
    ///
    /// ``retryable`` is the core's classification of the cause: ``True`` when
    /// the condition may clear, for example a lost connection. A read changed
    /// nothing. A write (``cancel``, ``pause``, or ``resume`` before its commit)
    /// rolled back, or its commit outcome is unknown.
    #[error_class(
        class = "RunHandleDatabaseOperationFailed",
        code = "DatabaseOperationFailed",
        cause = "required"
    )]
    DatabaseOperationFailed {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Bool")]
        retryable: bool,
        #[error_slot(slot_type = "UuidText")]
        run_id: Uuid,
        /// The failed connect, client family check, statement or child
        /// build.
        #[error_slot(cause)]
        cause: WorkflowError,
    },
    /// A stored value of the workflow does not parse. Nothing changed.
    ///
    /// The value is a workflow status that is not a ``RunState``
    /// (``status``), or a subworkflow summary that is not valid (``tasks``).
    /// ``cause`` is a ``CoreContractViolation`` with the core's message.
    /// Not retryable: the same call returns this error until the stored value
    /// is repaired. A repeat does not repair it.
    #[error_class(
        class = "RunHandleStoredDataInvalid",
        code = "StoredDataInvalid",
        never_retryable,
        cause = "required"
    )]
    StoredDataInvalid {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "UuidText")]
        run_id: Uuid,
        /// The stored value that does not parse.
        #[error_slot(cause)]
        cause: WorkflowError,
    },
    /// ``resume`` committed, and the recovery pass for the workflow tree failed.
    ///
    /// The workflow is ``RUNNING`` and the resume enqueued its ready nodes. The
    /// recovery pass runs after the commit, in a second transaction. It
    /// completes the propagation for a task that finished while the resume
    /// transaction ran, when the completion callback saw the workflow as
    /// ``PAUSED``. That pass rolled back, or its commit outcome is unknown.
    /// ``cause`` is the core's class of the cause (a ``CoreFailure`` leaf
    /// class). The worker reaper runs the same pass over all workflows. Not
    /// retryable: a repeated ``resume`` returns ``Ok(False)``, and the reaper
    /// completes the pass.
    #[error_class(
        class = "RunHandleResumeRecoveryFailed",
        code = "ResumeRecoveryFailed",
        never_retryable,
        cause = "required"
    )]
    ResumeRecoveryFailed {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "UuidText")]
        run_id: Uuid,
        /// The failure of the work after the commit.
        #[error_slot(cause)]
        cause: WorkflowError,
    },
    /// A sync method was called on a thread that runs an event loop. Nothing ran.
    ///
    /// Its wait would stall that loop. Call the async form; a sync call on
    /// that thread returns this error again.
    #[error_class(
        class = "RunHandleAsyncContext",
        code = "AsyncContext",
        never_retryable
    )]
    AsyncContext {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "UuidText")]
        run_id: Uuid,
    },
}

impl RunHandleError {
    /// No workflow has `run_id`, with Python's message. Nothing
    /// changed. Pure.
    pub fn not_found(run_id: Uuid) -> Self {
        Self::NotFound {
            message: format!("Workflow {run_id} not found"),
            run_id,
        }
    }

    /// `operation` on `run_id` failed at the connect, before any
    /// statement: `DATABASE_OPERATION_FAILED` with the broker error's retry rule.
    /// The message holds the broker error's own text after the operation's
    /// label; the cause is the broker error. Nothing ran. Pure.
    pub fn connect_failed(operation: &HandleOperation, run_id: Uuid, error: BrokerError) -> Self {
        Self::DatabaseOperationFailed {
            message: operation.failure_message(run_id, &error),
            retryable: error.is_retryable(),
            run_id,
            cause: WorkflowError::Broker(error),
        }
    }

    /// The catalog code of the variant: the code of its Python class
    /// (`ErrorCatalog`). Pure.
    pub fn code(&self) -> RunHandleErrorCode {
        crate::error_catalog::ErrorEnum::error_code(self)
    }

    /// What failed and why. Pure.
    pub fn message(&self) -> &str {
        match self {
            Self::NotFound { message, .. }
            | Self::DatabaseOperationFailed { message, .. }
            | Self::StoredDataInvalid { message, .. }
            | Self::ResumeRecoveryFailed { message, .. }
            | Self::AsyncContext { message, .. } => message,
        }
    }

    /// Whether a repeat of the call can succeed: the classification of the
    /// cause of `DatabaseOperationFailed`, else `false`. Pure.
    pub fn retryable(&self) -> bool {
        match self {
            Self::DatabaseOperationFailed { retryable, .. } => *retryable,
            Self::NotFound { .. }
            | Self::StoredDataInvalid { .. }
            | Self::ResumeRecoveryFailed { .. }
            | Self::AsyncContext { .. } => false,
        }
    }

    /// The workflow of the handle. Pure.
    pub fn run_id(&self) -> Uuid {
        match self {
            Self::NotFound { run_id, .. }
            | Self::DatabaseOperationFailed { run_id, .. }
            | Self::StoredDataInvalid { run_id, .. }
            | Self::ResumeRecoveryFailed { run_id, .. }
            | Self::AsyncContext { run_id, .. } => *run_id,
        }
    }

    /// The cause of the failure: the cause of the variant's `cause`, else a
    /// failed precondition (an absent workflow, a refused thread). Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::DatabaseOperationFailed { cause, .. }
            | Self::StoredDataInvalid { cause, .. }
            | Self::ResumeRecoveryFailed { cause, .. } => cause.failure_cause(),
            Self::NotFound { .. } | Self::AsyncContext { .. } => FailureCause::PreconditionFailed,
        }
    }
}

impl std::fmt::Display for RunHandleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}] {} (workflow_id={}, retryable={})",
            self.code(),
            self.message(),
            self.run_id(),
            self.retryable(),
        )
    }
}

impl std::error::Error for RunHandleError {
    /// The variant's `cause`, when it has one.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DatabaseOperationFailed { cause, .. }
            | Self::StoredDataInvalid { cause, .. }
            | Self::ResumeRecoveryFailed { cause, .. } => Some(cause),
            Self::NotFound { .. } | Self::AsyncContext { .. } => None,
        }
    }
}

/// Result type for wrap-strategy workflow handle operations.
///
/// Used by methods like `status()`, `results()`, `tasks()`, `cancel()`,
/// `pause()`, and `resume()`.
///
/// `Ok(T)` on success, `Err(RunHandleError)` on failure.
pub type HandleResult<T> = Result<T, RunHandleError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_code_display() {
        assert_eq!(RunHandleErrorCode::RunNotFound.to_string(), "RUN_NOT_FOUND");
        assert_eq!(
            RunHandleErrorCode::DatabaseOperationFailed.to_string(),
            "DATABASE_OPERATION_FAILED"
        );
        assert_eq!(
            RunHandleErrorCode::StoredDataInvalid.to_string(),
            "STORED_DATA_INVALID"
        );
        assert_eq!(
            RunHandleErrorCode::ResumeRecoveryFailed.to_string(),
            "RESUME_RECOVERY_FAILED"
        );
        assert_eq!(
            RunHandleErrorCode::InvalidRunId.to_string(),
            "INVALID_RUN_ID"
        );
    }

    /// A refused connect, as the broker reports it.
    fn refused() -> WorkflowError {
        WorkflowError::Broker(BrokerError::ConnectionFailed("refused".to_owned()))
    }

    #[test]
    fn handle_operation_error_display() {
        let err = RunHandleError::DatabaseOperationFailed {
            message: "connection refused".to_owned(),
            retryable: true,
            run_id: uuid::Uuid::nil(),
            cause: refused(),
        };
        let s = format!("{}", err);
        assert!(s.contains("DATABASE_OPERATION_FAILED"));
        assert!(s.contains(&uuid::Uuid::nil().to_string()));
        assert!(s.contains("retryable=true"));
    }

    /// Each variant has the code of its Python class; only
    /// `DatabaseOperationFailed` can be retryable, and a variant without a cause
    /// has a failed precondition.
    #[test]
    fn each_variant_has_the_code_of_its_python_class() {
        let run_id = uuid::Uuid::from_u128(9);
        let cases = [
            (
                RunHandleError::NotFound {
                    message: "m".to_owned(),
                    run_id,
                },
                RunHandleErrorCode::RunNotFound,
                FailureCause::PreconditionFailed,
            ),
            (
                RunHandleError::DatabaseOperationFailed {
                    message: "m".to_owned(),
                    retryable: false,
                    run_id,
                    cause: refused(),
                },
                RunHandleErrorCode::DatabaseOperationFailed,
                FailureCause::Connection,
            ),
            (
                RunHandleError::StoredDataInvalid {
                    message: "m".to_owned(),
                    run_id,
                    cause: WorkflowError::InvalidStatus("BOGUS".to_owned()),
                },
                RunHandleErrorCode::StoredDataInvalid,
                FailureCause::ContractViolation,
            ),
            (
                RunHandleError::ResumeRecoveryFailed {
                    message: "m".to_owned(),
                    run_id,
                    cause: refused(),
                },
                RunHandleErrorCode::ResumeRecoveryFailed,
                FailureCause::Connection,
            ),
            (
                RunHandleError::AsyncContext {
                    message: "m".to_owned(),
                    run_id,
                },
                RunHandleErrorCode::AsyncContext,
                FailureCause::PreconditionFailed,
            ),
        ];
        for (error, code, cause) in cases {
            assert_eq!(error.code(), code);
            assert_eq!(error.message(), "m");
            assert_eq!(error.run_id(), run_id);
            assert_eq!(error.failure_cause(), cause);
            assert!(!error.retryable());
        }
    }

    /// Python's labels (`handle_records._label`) and operation names
    /// (`handle_records.WorkflowOperation`), one per operation.
    #[test]
    fn each_operation_has_python_s_label_and_subject() {
        let run_id = uuid::Uuid::from_u128(9);
        let operations = [
            (HandleOperation::Pause, "Pause", "pause_workflow"),
            (HandleOperation::Cancel, "Cancel", "cancel_workflow"),
            (HandleOperation::Status, "Status", "workflow_status"),
            (HandleOperation::Get, "Get", "wait_workflow_result"),
            (HandleOperation::Results, "Results", "workflow_node_results"),
            (HandleOperation::Tasks, "Tasks", "workflow_nodes"),
            (HandleOperation::Resume, "Resume", "resume_workflow"),
        ];
        for (operation, label, subject) in operations {
            assert_eq!(
                operation.failure_message(run_id, &"boom"),
                format!("{label} failed for workflow {run_id}: boom")
            );
            assert_eq!(operation.subject(), subject);
        }
    }

    /// A failed `result_for` read names the node, in Python 0.7's text.
    #[test]
    fn a_failed_node_result_read_names_the_node() {
        let run_id = uuid::Uuid::from_u128(9);
        let operation = HandleOperation::ResultFor {
            node_id: "fetch".to_owned(),
        };
        assert_eq!(operation.subject(), "workflow_node_result");
        assert_eq!(
            operation.failure_message(run_id, &"boom"),
            format!("DB query failed for result_for node fetch in workflow {run_id}: boom")
        );
    }

    /// Python's `RunHandleNotFound` message.
    #[test]
    fn an_absent_workflow_has_python_s_message() {
        let run_id = uuid::Uuid::from_u128(9);
        let missing = RunHandleError::not_found(run_id);
        assert_eq!(missing.code(), RunHandleErrorCode::RunNotFound);
        assert_eq!(missing.message(), format!("Workflow {run_id} not found"));
        assert_eq!(missing.run_id(), run_id);
        assert!(std::error::Error::source(&missing).is_none());
    }

    /// A failed connect keeps the broker error as its cause, with its retry
    /// rule, and its message holds the broker error's own text after the
    /// label.
    #[test]
    fn a_failed_connect_names_the_operation_and_keeps_the_broker_error() {
        let run_id = uuid::Uuid::from_u128(9);
        let failed = RunHandleError::connect_failed(
            &HandleOperation::Status,
            run_id,
            BrokerError::ConnectionFailed("refused".to_owned()),
        );
        assert_eq!(failed.code(), RunHandleErrorCode::DatabaseOperationFailed);
        assert_eq!(
            failed.message(),
            format!("Status failed for workflow {run_id}: connection failed: refused")
        );
        assert!(failed.retryable());
        assert_eq!(failed.failure_cause(), FailureCause::Connection);
        assert!(matches!(
            failed,
            RunHandleError::DatabaseOperationFailed {
                cause: WorkflowError::Broker(BrokerError::ConnectionFailed(ref text)),
                ..
            } if text == "refused"
        ));
        assert_eq!(
            std::error::Error::source(&failed).map(ToString::to_string),
            Some("broker error: connection failed: refused".to_owned())
        );
    }
}
