/// Typed error types for workflow start operations.
///
/// Mirrors Python's `clients/python/horsies/core/workflows/start_types.py`.
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::release_line::{
    write_line_refusal, PastLine, RefusedWriteLine, ReleaseLine, ReleaseLineMigrationFailed,
    StoredLine, WriteLineRefusal,
};
use crate::broker::workflow_start::{ClientStartError, IdHolder};
use crate::broker::BrokerError;
use crate::error_catalog::ErrorEnum;
use crate::workflow_engine::error::WorkflowError;
use crate::FailureCause;
use crate::SqlStateCode;

/// Categorized workflow start failure codes.
///
#[derive(Debug, Clone, PartialEq, Eq, Hash, horsies_core_derive::CodeCatalog)]
#[code_catalog(module = "workflow_start", values = "equal_text")]
pub enum WorkflowStartErrorCode {
    /// Config error: no database attached.
    DatabaseNotConfigured,
    /// Programmer error: bad DAG, bad args, serialization failure.
    ValidationFailed,
    /// The workflow id exists for another workflow name; nothing was written. Not retryable.
    WorkflowIdConflict,
    /// The workflow id holds a run of this workflow name that another start command started, or a
    /// sub-workflow; nothing was written. Not retryable.
    WorkflowCommandConflict,
    /// Infrastructure error: schema init, DB transaction. Conditionally retryable.
    EnqueueFailed,
    /// A sync or blocking start was called on a thread that runs an event loop or a tokio
    /// runtime; its wait would stall that loop, so nothing was written. `resend_start` accepts it.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// The database admits a newer release line than this build's; nothing was written.
    /// Not retryable for this build: a build of the database's line starts it.
    ReleaseLineNewer,
    /// An advance away from this build's release line runs; nothing was written.
    /// Not retryable for this build: a build of the line of the advance starts it.
    ReleaseLineSuperseded,
    /// The database does not admit this build's release line yet; nothing was written.
    /// Retryable: `resend_start` succeeds after the advance settles.
    ReleaseLineNotYetAdvanced,
    /// The stored release line migrates, and records a migration of the advance that failed for
    /// good; nothing was written. Not retryable until an operator fixes the cause and runs
    /// `horsies upgrade` again. `resend_start` refuses it.
    ReleaseLineMigrationFailed,
}

impl std::fmt::Display for WorkflowStartErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DatabaseNotConfigured => write!(f, "DATABASE_NOT_CONFIGURED"),
            Self::ValidationFailed => write!(f, "VALIDATION_FAILED"),
            Self::WorkflowIdConflict => write!(f, "WORKFLOW_ID_CONFLICT"),
            Self::WorkflowCommandConflict => write!(f, "WORKFLOW_COMMAND_CONFLICT"),
            Self::EnqueueFailed => write!(f, "ENQUEUE_FAILED"),
            Self::AsyncContext => write!(f, "ASYNC_CONTEXT"),
            Self::ReleaseLineNewer => write!(f, "RELEASE_LINE_NEWER"),
            Self::ReleaseLineSuperseded => write!(f, "RELEASE_LINE_SUPERSEDED"),
            Self::ReleaseLineNotYetAdvanced => write!(f, "RELEASE_LINE_NOT_YET_ADVANCED"),
            Self::ReleaseLineMigrationFailed => write!(f, "RELEASE_LINE_MIGRATION_FAILED"),
        }
    }
}

/// The failure of a workflow start: one variant per Python class of
/// `clients/python/horsies/core/workflows/start_types.py` that the core or a client
/// of the core produces, each with the facts of its state only. Carried
/// inside `Err(...)` of a [`WorkflowStartResult`]. Each variant's doc is
/// its Python class doc (`ErrorCatalog`, module
/// `horsies._catalog.workflow_start_errors`).
///
/// The class that only the Python client produces is not a variant:
/// `WorkflowStartDatabaseNotConfigured`. A variant with an `exception` carries
/// its typed cause, which the client builds that exception from
/// (`ErrorClassValues`).
#[derive(Debug, horsies_core_derive::ErrorCatalog, horsies_core_derive::ErrorClassValues)]
#[error_catalog(
    module = "workflow_start_errors",
    code = "WorkflowStartErrorCode",
    union = "WorkflowStartCoreError",
    union_doc = "Every failure of a workflow start that the core gives: one class per state."
)]
pub enum WorkflowStartError {
    /// The spec, its args or the retry input was refused. Nothing was written.
    ///
    /// The same start is refused again. ``cause`` is ``NoCause`` when a
    /// check refused the input without an exception. The resend methods
    /// refuse this error.
    // `workflow_id` is the id of the start: the caller's id, or the id
    // minted for it, as in Python.
    #[error_class(
        class = "WorkflowStartValidationFailed",
        code = "ValidationFailed",
        never_retryable,
        cause = "optional"
    )]
    ValidationFailed {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
        /// The error that refused the start, or a check.
        #[error_slot(cause)]
        cause: StartRefusalCause,
    },
    /// The workflow id exists for another workflow name. Nothing was written.
    ///
    /// ``existing_workflow_name`` names the workflow that holds the id. A start
    /// with the same id is refused again; use another id. The resend methods
    /// refuse this error.
    #[error_class(
        class = "WorkflowStartIdConflict",
        code = "WorkflowIdConflict",
        never_retryable
    )]
    IdConflict {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
        #[error_slot(slot_type = "Str")]
        existing_workflow_name: String,
    },
    /// The workflow id holds a run that another start command started. Nothing was written.
    ///
    /// The run has the name of this start. Its stored start command (the
    /// nodes, their inputs and options, and the workflow settings) differs
    /// from the command of this start, or the run is a sub-workflow, which has
    /// no start command. ``workflow_id`` is the id of that run. A start with
    /// this id must send the same command; another command is refused again,
    /// so send the same command or use another id. The resend methods refuse
    /// this error.
    #[error_class(
        class = "WorkflowStartCommandConflict",
        code = "WorkflowCommandConflict",
        never_retryable
    )]
    CommandConflict {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
    },
    /// Schema initialization or the start transaction failed with a database or driver error.
    ///
    /// ``retryable`` is the core's classification of the cause: ``True`` when
    /// the condition may clear, for example a lost connection. The transaction
    /// rolled back, or its commit outcome is unknown. ``resend_start(err)``
    /// starts again with the same id; a workflow that the failed attempt
    /// committed comes back as the existing handle.
    #[error_class(
        class = "WorkflowStartEnqueueFailed",
        code = "EnqueueFailed",
        cause = "required"
    )]
    EnqueueFailed {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Bool")]
        retryable: bool,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
        /// The failed connect, schema install, client family check,
        /// statement or child build.
        #[error_slot(cause)]
        cause: Box<WorkflowError>,
    },
    /// Sync ``start()`` or ``resend_start()`` was called on a thread that runs an event loop.
    ///
    /// Nothing was written: the wait would stall that loop. the async resend
    /// starts the workflow with the same id; a sync call on that thread returns
    /// this error again.
    // The Rust client's blocking starts give it on a thread that runs a
    // tokio runtime; `resend_start` completes the start with `workflow_id`.
    #[error_class(
        class = "WorkflowStartAsyncContext",
        code = "AsyncContext",
        never_retryable
    )]
    AsyncContext {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
    },
    /// The database admits a newer release line than this build's. Nothing was written.
    ///
    /// ``stored`` is the stored release line as text, as the read after the
    /// refusal found it; ``own_line`` is the release line of this build. The
    /// same start is refused again until a build of the database's line
    /// replaces this one. The resend methods refuse this error.
    #[error_class(
        class = "WorkflowStartReleaseLineNewer",
        code = "ReleaseLineNewer",
        never_retryable
    )]
    ReleaseLineNewer {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
        #[error_slot(slot_type = "Str", display)]
        stored: StoredLine,
        #[error_slot(slot_type = "Int")]
        own_line: ReleaseLine,
    },
    /// An advance away from this build's release line runs. Nothing was written.
    ///
    /// ``own_line`` is the release line of this build; ``to_line`` is the
    /// line of the advance. The same start is refused again: when the
    /// advance settles, the database is at ``to_line``. Run a build of
    /// ``to_line``. The resend methods refuse this error.
    #[error_class(
        class = "WorkflowStartReleaseLineSuperseded",
        code = "ReleaseLineSuperseded",
        never_retryable
    )]
    ReleaseLineSuperseded {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
        #[error_slot(slot_type = "Int")]
        own_line: ReleaseLine,
        #[error_slot(slot_type = "Int")]
        to_line: ReleaseLine,
    },
    /// The database does not admit this build's release line yet. Nothing was written.
    ///
    /// The database is at an older line, or the migrations of the advance to
    /// this build's line run. ``stored`` is the stored release line as text,
    /// as the read found it; ``own_line`` is the release line of this build.
    /// ``resend_start(err)`` starts again with the same id; it succeeds after
    /// the advance settles.
    #[error_class(
        class = "WorkflowStartReleaseLineNotYetAdvanced",
        code = "ReleaseLineNotYetAdvanced",
        always_retryable
    )]
    ReleaseLineNotYetAdvanced {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
        #[error_slot(slot_type = "Str", display)]
        stored: StoredLine,
        #[error_slot(slot_type = "Int")]
        own_line: ReleaseLine,
    },
    /// A migration of the advance that the stored release line runs failed for good. Nothing was written.
    ///
    /// ``from_line`` and ``to_line`` are the lines of the advance;
    /// ``own_line`` is the release line of this build. The server refused
    /// schema migration ``version`` with SQLSTATE ``sqlstate`` and the text
    /// ``failure``; ``failed_at`` is the time of the record, in UTC, as text.
    /// The same start is refused again until an operator fixes the cause and
    /// runs ``horsies upgrade`` with a build of ``to_line``. The resend
    /// methods refuse this error.
    #[error_class(
        class = "WorkflowStartReleaseLineMigrationFailed",
        code = "ReleaseLineMigrationFailed",
        never_retryable
    )]
    ReleaseLineMigrationFailed {
        #[error_slot(slot_type = "Str", hidden)]
        message: String,
        #[error_slot(slot_type = "Str")]
        workflow_name: String,
        #[error_slot(slot_type = "UuidText")]
        workflow_id: Uuid,
        #[error_slot(slot_type = "Int")]
        from_line: ReleaseLine,
        #[error_slot(slot_type = "Int")]
        to_line: ReleaseLine,
        #[error_slot(slot_type = "Int")]
        own_line: ReleaseLine,
        #[error_slot(slot_type = "Int")]
        version: i64,
        #[error_slot(slot_type = "Str", display)]
        sqlstate: SqlStateCode,
        #[error_slot(slot_type = "Str")]
        failure: String,
        #[error_slot(slot_type = "Str", display)]
        failed_at: DateTime<Utc>,
    },
}

/// The cause of a refused start (`exception` of
/// `WorkflowStartValidationFailed`): the workflow error that refused the
/// spec or its arguments, or a check of the client or the core that found
/// the refusal with no error. Python builds `NoCause()` for a check.
#[derive(Debug, thiserror::Error)]
pub enum StartRefusalCause {
    /// The error that refused the start.
    #[error(transparent)]
    Error(Box<WorkflowError>),
    /// A check refused the start; no error was raised.
    #[error("a check refused the start")]
    Check,
}

impl From<WorkflowError> for StartRefusalCause {
    fn from(error: WorkflowError) -> Self {
        Self::Error(Box::new(error))
    }
}

impl StartRefusalCause {
    /// The cause of the error; a check is a failed precondition. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::Error(error) => error.failure_cause(),
            Self::Check => FailureCause::PreconditionFailed,
        }
    }
}

impl WorkflowStartError {
    /// The id `workflow_id` of the start of `workflow_name` belongs to the
    /// workflow `existing_workflow_name`, with Python's message. Nothing was
    /// written. Pure.
    pub fn id_conflict(
        workflow_name: &str,
        workflow_id: Uuid,
        existing_workflow_name: String,
    ) -> Self {
        Self::IdConflict {
            message: format!(
                "workflow_id '{workflow_id}' already exists for workflow name \
                 '{existing_workflow_name}', cannot start workflow name '{workflow_name}' with \
                 the same id"
            ),
            workflow_name: workflow_name.to_owned(),
            workflow_id,
            existing_workflow_name,
        }
    }

    /// The start `workflow_id` of `workflow_name` met the run `holder`, which
    /// it cannot return. Nothing was written. Pure.
    ///
    /// | Holder | Error |
    /// |---|---|
    /// | [`IdHolder::OtherWorkflowName`] | `IdConflict` ([`Self::id_conflict`]) |
    /// | [`IdHolder::OtherCommand`] | `CommandConflict`: the run of this name has another start command |
    /// | [`IdHolder::SubWorkflow`] | `CommandConflict`: the run is a sub-workflow, with no start command |
    ///
    /// The messages hold no input value.
    pub fn id_held(workflow_name: &str, workflow_id: Uuid, holder: IdHolder) -> Self {
        let command_conflict = |message: String| Self::CommandConflict {
            message,
            workflow_name: workflow_name.to_owned(),
            workflow_id,
        };
        match holder {
            IdHolder::OtherWorkflowName { existing_name } => {
                Self::id_conflict(workflow_name, workflow_id, existing_name)
            }
            IdHolder::OtherCommand => command_conflict(format!(
                "workflow_id '{workflow_id}' already exists for workflow name '{workflow_name}' \
                 with another start command; a start with this id must send the same command"
            )),
            IdHolder::SubWorkflow => command_conflict(format!(
                "workflow_id '{workflow_id}' belongs to a sub-workflow that another workflow \
                 started; it has no start command"
            )),
        }
    }

    /// The start `workflow_id` of `workflow_name` failed with `error`: its
    /// text is the message, its rule the retry flag, and the error itself
    /// (the broker error of a failed install) the cause. Nothing committed,
    /// or the commit outcome is unknown. A broker error that is a release
    /// line refusal of the write ([`write_line_refusal`]) is
    /// `ReleaseLineNewer`, `ReleaseLineSuperseded`, `ReleaseLineNotYetAdvanced`
    /// or `ReleaseLineMigrationFailed` instead: nothing committed. Pure.
    pub fn start_failed(workflow_name: &str, workflow_id: Uuid, error: ClientStartError) -> Self {
        let refusal = match &error {
            ClientStartError::SchemaInstall(broker)
            | ClientStartError::Start(WorkflowError::Broker(broker)) => write_line_refusal(broker),
            ClientStartError::Start(_) => WriteLineRefusal::NotLineRefusal,
        };
        match refusal {
            WriteLineRefusal::Refused(refused) => {
                Self::release_line_refused(workflow_name, workflow_id, error.to_string(), refused)
            }
            WriteLineRefusal::NotLineRefusal => {
                Self::enqueue_failed(workflow_name, workflow_id, error)
            }
        }
    }

    /// The start `workflow_id` of `workflow_name` whose handle failed with
    /// `error` before any statement of the start (the connect, or the check
    /// at the first operation): `ReleaseLineNewer`, `ReleaseLineSuperseded`,
    /// `ReleaseLineNotYetAdvanced` or `ReleaseLineMigrationFailed` for a
    /// release line refusal, else
    /// `EnqueueFailed` with the error's text, its retry rule and the error as
    /// the cause. Nothing was sent. Pure.
    pub fn handle_failed(workflow_name: &str, workflow_id: Uuid, error: BrokerError) -> Self {
        match write_line_refusal(&error) {
            WriteLineRefusal::Refused(refused) => {
                Self::release_line_refused(workflow_name, workflow_id, error.to_string(), refused)
            }
            WriteLineRefusal::NotLineRefusal => Self::EnqueueFailed {
                message: error.to_string(),
                retryable: error.is_retryable(),
                workflow_name: workflow_name.to_owned(),
                workflow_id,
                cause: Box::new(WorkflowError::Broker(error)),
            },
        }
    }

    /// The start that the release line refused. Pure.
    fn release_line_refused(
        workflow_name: &str,
        workflow_id: Uuid,
        message: String,
        refused: RefusedWriteLine,
    ) -> Self {
        let workflow_name = workflow_name.to_owned();
        match refused {
            RefusedWriteLine::Advanced {
                past: PastLine::Newer { stored },
                own_line,
            } => Self::ReleaseLineNewer {
                message,
                workflow_name,
                workflow_id,
                stored: StoredLine::Stage(stored),
                own_line,
            },
            RefusedWriteLine::Advanced {
                past: PastLine::Superseded { to_line },
                own_line,
            } => Self::ReleaseLineSuperseded {
                message,
                workflow_name,
                workflow_id,
                own_line,
                to_line,
            },
            RefusedWriteLine::NotYetAdvanced { stored, own_line } => {
                Self::ReleaseLineNotYetAdvanced {
                    message,
                    workflow_name,
                    workflow_id,
                    stored,
                    own_line,
                }
            }
            RefusedWriteLine::MigrationFailed(failed) => {
                let ReleaseLineMigrationFailed {
                    from,
                    to,
                    own_line,
                    version,
                    sqlstate,
                    failure,
                    failed_at,
                } = *failed;
                Self::ReleaseLineMigrationFailed {
                    message,
                    workflow_name,
                    workflow_id,
                    from_line: from,
                    to_line: to,
                    own_line,
                    version,
                    sqlstate,
                    failure,
                    failed_at,
                }
            }
        }
    }

    /// `EnqueueFailed` of [`Self::start_failed`]. Pure.
    fn enqueue_failed(workflow_name: &str, workflow_id: Uuid, error: ClientStartError) -> Self {
        Self::EnqueueFailed {
            message: error.to_string(),
            retryable: error.is_retryable(),
            workflow_name: workflow_name.to_owned(),
            workflow_id,
            cause: Box::new(error.into_workflow_error()),
        }
    }

    /// The catalog code of the variant (the derive's one mapping,
    /// [`ErrorEnum::error_code`]). Pure.
    pub fn code(&self) -> WorkflowStartErrorCode {
        ErrorEnum::error_code(self)
    }

    /// What failed and why. Pure.
    pub fn message(&self) -> &str {
        match self {
            Self::ValidationFailed { message, .. }
            | Self::IdConflict { message, .. }
            | Self::CommandConflict { message, .. }
            | Self::EnqueueFailed { message, .. }
            | Self::AsyncContext { message, .. }
            | Self::ReleaseLineNewer { message, .. }
            | Self::ReleaseLineSuperseded { message, .. }
            | Self::ReleaseLineNotYetAdvanced { message, .. }
            | Self::ReleaseLineMigrationFailed { message, .. } => message,
        }
    }

    /// Whether a start again can succeed: the classification of the cause
    /// of `EnqueueFailed`, else `false`. Pure.
    pub fn retryable(&self) -> bool {
        match self {
            Self::EnqueueFailed { retryable, .. } => *retryable,
            Self::ReleaseLineNotYetAdvanced { .. } => true,
            Self::ValidationFailed { .. }
            | Self::IdConflict { .. }
            | Self::CommandConflict { .. }
            | Self::AsyncContext { .. }
            | Self::ReleaseLineNewer { .. }
            | Self::ReleaseLineSuperseded { .. }
            | Self::ReleaseLineMigrationFailed { .. } => false,
        }
    }

    /// The name of the workflow spec of the start. Pure.
    pub fn workflow_name(&self) -> &str {
        match self {
            Self::ValidationFailed { workflow_name, .. }
            | Self::IdConflict { workflow_name, .. }
            | Self::CommandConflict { workflow_name, .. }
            | Self::EnqueueFailed { workflow_name, .. }
            | Self::AsyncContext { workflow_name, .. }
            | Self::ReleaseLineNewer { workflow_name, .. }
            | Self::ReleaseLineSuperseded { workflow_name, .. }
            | Self::ReleaseLineNotYetAdvanced { workflow_name, .. }
            | Self::ReleaseLineMigrationFailed { workflow_name, .. } => workflow_name,
        }
    }

    /// The id of the start: the caller's id, or the id minted for it. Pure.
    pub fn workflow_id(&self) -> Uuid {
        match self {
            Self::ValidationFailed { workflow_id, .. }
            | Self::IdConflict { workflow_id, .. }
            | Self::CommandConflict { workflow_id, .. }
            | Self::EnqueueFailed { workflow_id, .. }
            | Self::AsyncContext { workflow_id, .. }
            | Self::ReleaseLineNewer { workflow_id, .. }
            | Self::ReleaseLineSuperseded { workflow_id, .. }
            | Self::ReleaseLineNotYetAdvanced { workflow_id, .. }
            | Self::ReleaseLineMigrationFailed { workflow_id, .. } => *workflow_id,
        }
    }

    /// What the start met. A variant without `cause` has the cause of its
    /// state: an id that another workflow or another start command holds, or
    /// a blocking start on a runtime thread, is a failed precondition. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::ValidationFailed { cause, .. } => cause.failure_cause(),
            Self::EnqueueFailed { cause, .. } => cause.failure_cause(),
            Self::IdConflict { .. }
            | Self::CommandConflict { .. }
            | Self::AsyncContext { .. }
            | Self::ReleaseLineNewer { .. }
            | Self::ReleaseLineSuperseded { .. }
            | Self::ReleaseLineNotYetAdvanced { .. }
            | Self::ReleaseLineMigrationFailed { .. } => FailureCause::PreconditionFailed,
        }
    }
}

impl std::fmt::Display for WorkflowStartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}] {} (workflow={}, id={}, retryable={})",
            self.code(),
            self.message(),
            self.workflow_name(),
            self.workflow_id(),
            self.retryable(),
        )
    }
}

impl std::error::Error for WorkflowStartError {}

/// Result type for workflow start operations.
///
/// `Ok(T)` on success (typically `WorkflowHandle<T>`),
/// `Err(WorkflowStartError)` on failure.
pub type WorkflowStartResult<T> = Result<T, WorkflowStartError>;

/// Validate whether a `WorkflowStartError` is eligible for resend_start.
///
/// `EnqueueFailed`, `AsyncContext` and `ReleaseLineNotYetAdvanced` errors can
/// be retried: each carries the id of a start that wrote nothing or may have
/// written. The error's
/// workflow_name must match the spec being retried (prevents cross-workflow
/// retry).
///
/// Returns `Ok(workflow_id)` if retry is valid, `Err(WorkflowStartError)`
/// with `ValidationFailed` code otherwise.
///
/// Mirrors Python's `WorkflowSpec._validate_start_retry(error)`.
pub fn validate_start_retry(
    error: &WorkflowStartError,
    spec_name: &str,
) -> Result<Uuid, WorkflowStartError> {
    let (workflow_name, workflow_id) = match error {
        WorkflowStartError::EnqueueFailed {
            workflow_name,
            workflow_id,
            ..
        }
        | WorkflowStartError::AsyncContext {
            workflow_name,
            workflow_id,
            ..
        }
        | WorkflowStartError::ReleaseLineNotYetAdvanced {
            workflow_name,
            workflow_id,
            ..
        } => (workflow_name, *workflow_id),
        WorkflowStartError::ValidationFailed { .. }
        | WorkflowStartError::IdConflict { .. }
        | WorkflowStartError::CommandConflict { .. }
        | WorkflowStartError::ReleaseLineNewer { .. }
        | WorkflowStartError::ReleaseLineSuperseded { .. }
        | WorkflowStartError::ReleaseLineMigrationFailed { .. } => {
            return Err(WorkflowStartError::ValidationFailed {
                message: format!(
                    "resend_start only accepts ENQUEUE_FAILED, ASYNC_CONTEXT and \
                     RELEASE_LINE_NOT_YET_ADVANCED errors, got {}",
                    error.code(),
                ),
                workflow_name: spec_name.to_owned(),
                workflow_id: error.workflow_id(),
                cause: StartRefusalCause::Check,
            });
        }
    };
    if workflow_name != spec_name {
        return Err(WorkflowStartError::ValidationFailed {
            message: format!(
                "cross-workflow retry rejected: error from '{workflow_name}', spec is \
                 '{spec_name}'",
            ),
            workflow_name: spec_name.to_owned(),
            workflow_id,
            cause: StartRefusalCause::Check,
        });
    }
    Ok(workflow_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::BrokerError;
    use crate::error_catalog::{
        ErrorClassValues, ErrorSlot, ExceptionType, ExceptionValue, SlotData, SlotRepr, SlotType,
    };

    /// A lost connection: the cause of a failed start that may clear.
    fn connection_lost() -> WorkflowError {
        WorkflowError::Broker(BrokerError::ConnectionFailed(
            "connection refused".to_owned(),
        ))
    }

    #[test]
    fn error_code_display() {
        assert_eq!(
            WorkflowStartErrorCode::DatabaseNotConfigured.to_string(),
            "DATABASE_NOT_CONFIGURED",
        );
        assert_eq!(
            WorkflowStartErrorCode::EnqueueFailed.to_string(),
            "ENQUEUE_FAILED",
        );
        assert_eq!(
            WorkflowStartErrorCode::WorkflowIdConflict.to_string(),
            "WORKFLOW_ID_CONFLICT",
        );
        assert_eq!(
            WorkflowStartErrorCode::WorkflowCommandConflict.to_string(),
            "WORKFLOW_COMMAND_CONFLICT",
        );
    }

    #[test]
    fn workflow_start_error_display() {
        let workflow_id = Uuid::new_v4();
        let err = WorkflowStartError::EnqueueFailed {
            message: "connection refused".to_owned(),
            retryable: true,
            workflow_name: "my_pipeline".to_owned(),
            workflow_id,
            cause: Box::new(connection_lost()),
        };
        let s = format!("{}", err);
        assert!(s.contains("ENQUEUE_FAILED"));
        assert!(s.contains("my_pipeline"));
        assert!(s.contains(&workflow_id.to_string()));
    }

    /// Each variant has the code of its Python class and the id of its
    /// start; only `EnqueueFailed` can be retryable. A variant without
    /// `cause` has a failed precondition as its cause.
    #[test]
    fn each_variant_has_the_code_of_its_python_class() {
        let workflow_id = Uuid::new_v4();
        let name = || "wf".to_owned();
        let cases = [
            (
                WorkflowStartError::ValidationFailed {
                    message: "m".to_owned(),
                    workflow_name: name(),
                    workflow_id,
                    cause: StartRefusalCause::Error(Box::new(WorkflowError::InvalidStatus(
                        "BOGUS".to_owned(),
                    ))),
                },
                WorkflowStartErrorCode::ValidationFailed,
                FailureCause::ContractViolation,
            ),
            (
                WorkflowStartError::IdConflict {
                    message: "m".to_owned(),
                    workflow_name: name(),
                    workflow_id,
                    existing_workflow_name: "other".to_owned(),
                },
                WorkflowStartErrorCode::WorkflowIdConflict,
                FailureCause::PreconditionFailed,
            ),
            (
                WorkflowStartError::CommandConflict {
                    message: "m".to_owned(),
                    workflow_name: name(),
                    workflow_id,
                },
                WorkflowStartErrorCode::WorkflowCommandConflict,
                FailureCause::PreconditionFailed,
            ),
            (
                WorkflowStartError::EnqueueFailed {
                    message: "m".to_owned(),
                    retryable: false,
                    workflow_name: name(),
                    workflow_id,
                    cause: Box::new(connection_lost()),
                },
                WorkflowStartErrorCode::EnqueueFailed,
                FailureCause::Connection,
            ),
            (
                WorkflowStartError::AsyncContext {
                    message: "m".to_owned(),
                    workflow_name: name(),
                    workflow_id,
                },
                WorkflowStartErrorCode::AsyncContext,
                FailureCause::PreconditionFailed,
            ),
        ];
        for (error, code, cause) in cases {
            assert_eq!(error.code(), code);
            assert_eq!(error.message(), "m");
            assert_eq!(error.workflow_name(), "wf");
            assert_eq!(error.workflow_id(), workflow_id);
            assert_eq!(error.failure_cause(), cause);
            assert!(!error.retryable());
        }
    }

    // -- validate_start_retry (ported from Python test_workflow_resend_start.py) --

    #[test]
    fn validate_retry_accepts_enqueue_failed() {
        let workflow_id = Uuid::new_v4();
        let error = WorkflowStartError::EnqueueFailed {
            message: "DB connection lost".to_owned(),
            retryable: true,
            workflow_name: "test-wf".to_owned(),
            workflow_id,
            cause: Box::new(connection_lost()),
        };
        let result = validate_start_retry(&error, "test-wf");
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), workflow_id);
    }

    #[test]
    fn validate_retry_accepts_async_context() {
        let workflow_id = Uuid::new_v4();
        let error = WorkflowStartError::AsyncContext {
            message: "a blocking start on a runtime thread".to_owned(),
            workflow_name: "test-wf".to_owned(),
            workflow_id,
        };
        let result = validate_start_retry(&error, "test-wf");
        assert_eq!(result.unwrap(), workflow_id);
    }

    #[test]
    fn validate_retry_rejects_async_context_of_another_workflow() {
        let error = WorkflowStartError::AsyncContext {
            message: "a blocking start on a runtime thread".to_owned(),
            workflow_name: "other-workflow".to_owned(),
            workflow_id: Uuid::new_v4(),
        };
        let result = validate_start_retry(&error, "my-workflow");
        let err = result.unwrap_err();
        assert_eq!(err.code(), WorkflowStartErrorCode::ValidationFailed);
        assert!(err.message().contains("cross-workflow"));
    }

    #[test]
    fn validate_retry_rejects_validation_failed() {
        let error = WorkflowStartError::ValidationFailed {
            message: "Bad DAG".to_owned(),
            workflow_name: "test-wf".to_owned(),
            workflow_id: Uuid::new_v4(),
            cause: StartRefusalCause::Check,
        };
        let result = validate_start_retry(&error, "test-wf");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.code(), WorkflowStartErrorCode::ValidationFailed);
        assert!(err.message().contains("ENQUEUE_FAILED"));
        assert_eq!(err.workflow_id(), error.workflow_id());
        assert_eq!(err.failure_cause(), FailureCause::PreconditionFailed);
    }

    #[test]
    fn validate_retry_rejects_workflow_id_conflict() {
        let error = WorkflowStartError::IdConflict {
            message: "id belongs to another workflow".to_owned(),
            workflow_name: "test-wf".to_owned(),
            workflow_id: Uuid::new_v4(),
            existing_workflow_name: "other-wf".to_owned(),
        };
        let result = validate_start_retry(&error, "test-wf");
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().code(),
            WorkflowStartErrorCode::ValidationFailed,
        );
    }

    /// A start that met another start command of the same id is refused
    /// again with the same id, so the retry refuses it.
    #[test]
    fn validate_retry_rejects_a_command_conflict() {
        let error = WorkflowStartError::id_held("test-wf", Uuid::new_v4(), IdHolder::OtherCommand);
        let refused = validate_start_retry(&error, "test-wf").unwrap_err();
        assert_eq!(refused.code(), WorkflowStartErrorCode::ValidationFailed);
        assert_eq!(
            refused.message(),
            "resend_start only accepts ENQUEUE_FAILED, ASYNC_CONTEXT and \
             RELEASE_LINE_NOT_YET_ADVANCED errors, got WORKFLOW_COMMAND_CONFLICT"
        );
        assert_eq!(refused.workflow_id(), error.workflow_id());
    }

    #[test]
    fn validate_retry_rejects_cross_workflow_name() {
        let error = WorkflowStartError::EnqueueFailed {
            message: "DB connection lost".to_owned(),
            retryable: true,
            workflow_name: "other-workflow".to_owned(),
            workflow_id: Uuid::new_v4(),
            cause: Box::new(connection_lost()),
        };
        let result = validate_start_retry(&error, "my-workflow");
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.code(), WorkflowStartErrorCode::ValidationFailed);
        assert!(err.message().contains("cross-workflow"));
    }

    /// The classes of the start catalog have Python's names, slots and
    /// order (`clients/python/horsies/core/workflows/start_types.py`).
    #[test]
    fn the_start_classes_have_python_s_slots_in_python_s_order() {
        let catalog = <WorkflowStartError as ErrorEnum>::ERROR_CATALOG;
        assert_eq!(catalog.module, "workflow_start_errors");
        assert_eq!(catalog.union, "WorkflowStartCoreError");
        let names: Vec<&str> = catalog
            .classes
            .iter()
            .map(|class| class.type_name)
            .collect();
        assert_eq!(
            names,
            [
                "WorkflowStartValidationFailed",
                "WorkflowStartIdConflict",
                "WorkflowStartCommandConflict",
                "WorkflowStartEnqueueFailed",
                "WorkflowStartAsyncContext",
                "WorkflowStartReleaseLineNewer",
                "WorkflowStartReleaseLineSuperseded",
                "WorkflowStartReleaseLineNotYetAdvanced",
                "WorkflowStartReleaseLineMigrationFailed",
            ]
        );
        let field = |name: &'static str, repr: SlotRepr| ErrorSlot::Field {
            name,
            slot_type: SlotType::Str,
            repr,
        };
        let workflow_id = ErrorSlot::Field {
            name: "workflow_id",
            slot_type: SlotType::UuidText,
            repr: SlotRepr::Shown,
        };
        assert_eq!(
            catalog.classes[0].slots,
            [
                ErrorSlot::CodeMember {
                    member: "VALIDATION_FAILED"
                },
                ErrorSlot::NeverRetryable,
                field("message", SlotRepr::Hidden),
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
                ErrorSlot::Exception {
                    cause_type: ExceptionType::ExceptionOrNoCause
                },
            ]
        );
        assert_eq!(
            catalog.classes[1].slots,
            [
                ErrorSlot::CodeMember {
                    member: "WORKFLOW_ID_CONFLICT"
                },
                ErrorSlot::NeverRetryable,
                field("message", SlotRepr::Hidden),
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
                field("existing_workflow_name", SlotRepr::Shown),
            ]
        );
        assert_eq!(
            catalog.classes[2].slots,
            [
                ErrorSlot::CodeMember {
                    member: "WORKFLOW_COMMAND_CONFLICT"
                },
                ErrorSlot::NeverRetryable,
                field("message", SlotRepr::Hidden),
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
            ]
        );
        assert_eq!(
            catalog.classes[3].slots,
            [
                ErrorSlot::CodeMember {
                    member: "ENQUEUE_FAILED"
                },
                field("message", SlotRepr::Hidden),
                ErrorSlot::Field {
                    name: "retryable",
                    slot_type: SlotType::Bool,
                    repr: SlotRepr::Shown,
                },
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
                ErrorSlot::Exception {
                    cause_type: ExceptionType::Exception
                },
            ]
        );
        assert_eq!(
            catalog.classes[4].slots,
            [
                ErrorSlot::CodeMember {
                    member: "ASYNC_CONTEXT"
                },
                ErrorSlot::NeverRetryable,
                field("message", SlotRepr::Hidden),
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
            ]
        );
        let own_line = ErrorSlot::Field {
            name: "own_line",
            slot_type: SlotType::Int,
            repr: SlotRepr::Shown,
        };
        let to_line = ErrorSlot::Field {
            name: "to_line",
            slot_type: SlotType::Int,
            repr: SlotRepr::Shown,
        };
        assert_eq!(
            catalog.classes[5].slots,
            [
                ErrorSlot::CodeMember {
                    member: "RELEASE_LINE_NEWER"
                },
                ErrorSlot::NeverRetryable,
                field("message", SlotRepr::Hidden),
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
                field("stored", SlotRepr::Shown),
                own_line,
            ]
        );
        assert_eq!(
            catalog.classes[6].slots,
            [
                ErrorSlot::CodeMember {
                    member: "RELEASE_LINE_SUPERSEDED"
                },
                ErrorSlot::NeverRetryable,
                field("message", SlotRepr::Hidden),
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
                own_line,
                to_line,
            ]
        );
        assert_eq!(
            catalog.classes[7].slots,
            [
                ErrorSlot::CodeMember {
                    member: "RELEASE_LINE_NOT_YET_ADVANCED"
                },
                ErrorSlot::AlwaysRetryable,
                field("message", SlotRepr::Hidden),
                field("workflow_name", SlotRepr::Shown),
                workflow_id,
                field("stored", SlotRepr::Shown),
                own_line,
            ]
        );
        assert!(catalog.classes[3]
            .doc
            .starts_with("Schema initialization or the start transaction failed"));
    }

    /// The id of a conflict is the canonical text of the UUID in the
    /// message and in the class; the message is Python's.
    #[test]
    fn an_id_conflict_has_python_s_message_and_its_values() {
        let workflow_id = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0001);
        let error = WorkflowStartError::id_conflict("nightly", workflow_id, "weekly".to_owned());
        assert_eq!(error.code(), WorkflowStartErrorCode::WorkflowIdConflict);
        assert_eq!(
            error.message(),
            format!(
                "workflow_id '{workflow_id}' already exists for workflow name 'weekly', cannot \
                 start workflow name 'nightly' with the same id"
            )
        );
        let values = error.slot_values();
        let named: Vec<(&str, SlotData<'_>)> = values
            .into_iter()
            .map(|slot| (slot.name, slot.value))
            .collect();
        assert_eq!(
            named,
            [
                ("message", SlotData::Str(error.message())),
                ("workflow_name", SlotData::Str("nightly")),
                ("workflow_id", SlotData::UuidText(workflow_id)),
                ("existing_workflow_name", SlotData::Str("weekly")),
            ]
        );
    }

    /// Each holder of an id that a start cannot return has its class and its
    /// message: another name is `IdConflict` with Python's message; another
    /// start command and a sub-workflow are `CommandConflict`, whose
    /// `workflow_id` names the run that holds the id. No message holds an
    /// input value.
    #[test]
    fn each_holder_of_the_id_has_its_class_and_its_message() {
        let workflow_id = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0002);
        let cases = [
            (
                IdHolder::OtherWorkflowName {
                    existing_name: "weekly".to_owned(),
                },
                WorkflowStartErrorCode::WorkflowIdConflict,
                format!(
                    "workflow_id '{workflow_id}' already exists for workflow name 'weekly', \
                     cannot start workflow name 'nightly' with the same id"
                ),
            ),
            (
                IdHolder::OtherCommand,
                WorkflowStartErrorCode::WorkflowCommandConflict,
                format!(
                    "workflow_id '{workflow_id}' already exists for workflow name 'nightly' with \
                     another start command; a start with this id must send the same command"
                ),
            ),
            (
                IdHolder::SubWorkflow,
                WorkflowStartErrorCode::WorkflowCommandConflict,
                format!(
                    "workflow_id '{workflow_id}' belongs to a sub-workflow that another workflow \
                     started; it has no start command"
                ),
            ),
        ];
        for (holder, code, message) in cases {
            let error = WorkflowStartError::id_held("nightly", workflow_id, holder);
            assert_eq!(error.code(), code);
            assert_eq!(error.message(), message);
            assert_eq!(error.workflow_name(), "nightly");
            assert_eq!(error.workflow_id(), workflow_id);
            assert!(!error.retryable());
            assert_eq!(error.failure_cause(), FailureCause::PreconditionFailed);
        }
        let conflict = WorkflowStartError::id_held("nightly", workflow_id, IdHolder::OtherCommand);
        let named: Vec<(&str, SlotData<'_>)> = conflict
            .slot_values()
            .into_iter()
            .map(|slot| (slot.name, slot.value))
            .collect();
        assert_eq!(
            named,
            [
                ("message", SlotData::Str(conflict.message())),
                ("workflow_name", SlotData::Str("nightly")),
                ("workflow_id", SlotData::UuidText(workflow_id)),
            ]
        );
    }

    /// A failed install keeps Python's message (the install's prefix), and
    /// its exception is the broker error's own exception: its own text and
    /// its retry rule.
    #[test]
    fn a_failed_install_is_enqueue_failed_with_the_broker_error_as_its_exception() {
        let workflow_id = Uuid::from_u128(7);
        let broker_error = || BrokerError::ConnectionFailed("connection refused".to_owned());
        let error = WorkflowStartError::start_failed(
            "nightly",
            workflow_id,
            ClientStartError::SchemaInstall(broker_error()),
        );
        assert_eq!(error.code(), WorkflowStartErrorCode::EnqueueFailed);
        assert_eq!(
            error.message(),
            format!("Schema initialization failed: {}", broker_error())
        );
        assert!(error.retryable());
        assert_eq!(error.workflow_id(), workflow_id);
        assert_eq!(error.failure_cause(), FailureCause::Connection);
        let exception = error
            .slot_values()
            .into_iter()
            .find(|slot| slot.name == "cause")
            .map(|slot| slot.value);
        assert_eq!(
            exception,
            Some(SlotData::Exception(ExceptionValue::CoreFailure {
                text: broker_error().to_string(),
                retryable: true,
                cause: FailureCause::Connection,
            }))
        );
    }

    /// A refusal that a check found has `NoCause()` as its exception; a
    /// refusal by a workflow error has that error's exception.
    #[test]
    fn a_refusal_by_a_check_has_no_cause_and_one_by_an_error_has_its_exception() {
        let refused = |cause: StartRefusalCause| WorkflowStartError::ValidationFailed {
            message: "refused".to_owned(),
            workflow_name: "nightly".to_owned(),
            workflow_id: Uuid::from_u128(8),
            cause,
        };
        fn exception_of(error: &WorkflowStartError) -> Option<SlotData<'_>> {
            error
                .slot_values()
                .into_iter()
                .find(|slot| slot.name == "cause")
                .map(|slot| slot.value)
        }
        let by_check = refused(StartRefusalCause::Check);
        assert_eq!(
            exception_of(&by_check),
            Some(SlotData::Exception(ExceptionValue::NoCause))
        );
        assert_eq!(by_check.failure_cause(), FailureCause::PreconditionFailed);
        let by_error = refused(StartRefusalCause::Error(Box::new(
            WorkflowError::Validation("unresolved queue".to_owned()),
        )));
        assert_eq!(
            exception_of(&by_error),
            Some(SlotData::Exception(ExceptionValue::CoreFailure {
                text: "workflow validation error: unresolved queue".to_owned(),
                retryable: false,
                cause: FailureCause::PreconditionFailed,
            }))
        );
    }

    fn line(value: i32) -> ReleaseLine {
        ReleaseLine::from_stored(value).expect("a line is 1 to 65535")
    }

    /// A start whose write or install the database moved past is
    /// `ReleaseLineNewer` (a line above this build's: the stored line as
    /// text and this build's line) or `ReleaseLineSuperseded` (an advance
    /// away from this build's line: this build's line and the target):
    /// never retryable, refused by `resend_start`. It comes from the
    /// statement of the start, from the install, and from the handle.
    #[test]
    fn a_start_that_the_database_moved_past_is_newer_or_superseded() {
        use crate::broker::release_line::{LineStage, ReleaseLineRefusal};
        let id = Uuid::from_u128(11);
        let newer = || {
            BrokerError::ReleaseLine(ReleaseLineRefusal::Newer {
                stored: LineStage::Settled { line: line(4) },
                own_line: line(3),
            })
        };
        for error in [
            WorkflowStartError::start_failed(
                "wf",
                id,
                ClientStartError::Start(WorkflowError::Broker(newer())),
            ),
            WorkflowStartError::start_failed("wf", id, ClientStartError::SchemaInstall(newer())),
            WorkflowStartError::handle_failed("wf", id, newer()),
        ] {
            assert_eq!(error.code(), WorkflowStartErrorCode::ReleaseLineNewer);
            assert!(!error.retryable());
            assert_eq!(error.workflow_id(), id);
            assert_eq!(error.failure_cause(), FailureCause::PreconditionFailed);
            match &error {
                WorkflowStartError::ReleaseLineNewer {
                    stored, own_line, ..
                } => {
                    assert_eq!(
                        *stored,
                        StoredLine::Stage(LineStage::Settled { line: line(4) })
                    );
                    assert_eq!(*own_line, line(3));
                }
                other => panic!("expected ReleaseLineNewer, got {other:?}"),
            }
            let refused = validate_start_retry(&error, "wf").expect_err("not resendable");
            assert_eq!(refused.code(), WorkflowStartErrorCode::ValidationFailed);
        }
        let superseded = || {
            BrokerError::ReleaseLine(ReleaseLineRefusal::Superseded {
                own_line: line(3),
                to: line(4),
            })
        };
        for error in [
            WorkflowStartError::start_failed(
                "wf",
                id,
                ClientStartError::Start(WorkflowError::Broker(superseded())),
            ),
            WorkflowStartError::start_failed(
                "wf",
                id,
                ClientStartError::SchemaInstall(superseded()),
            ),
            WorkflowStartError::handle_failed("wf", id, superseded()),
        ] {
            assert_eq!(error.code(), WorkflowStartErrorCode::ReleaseLineSuperseded);
            assert!(!error.retryable());
            assert_eq!(error.workflow_id(), id);
            assert_eq!(error.failure_cause(), FailureCause::PreconditionFailed);
            match &error {
                WorkflowStartError::ReleaseLineSuperseded {
                    own_line, to_line, ..
                } => {
                    assert_eq!(*own_line, line(3));
                    assert_eq!(*to_line, line(4));
                }
                other => panic!("expected ReleaseLineSuperseded, got {other:?}"),
            }
            let refused = validate_start_retry(&error, "wf").expect_err("not resendable");
            assert_eq!(refused.code(), WorkflowStartErrorCode::ValidationFailed);
        }
    }

    /// A start of a line that the database does not admit yet is
    /// `ReleaseLineNotYetAdvanced`: retryable, and `resend_start` accepts
    /// it with its id.
    #[test]
    fn a_start_of_a_line_not_admitted_yet_is_release_line_not_yet_advanced() {
        use crate::broker::release_line::LineStage;
        let id = Uuid::from_u128(12);
        let error = WorkflowStartError::start_failed(
            "wf",
            id,
            ClientStartError::Start(WorkflowError::Broker(
                BrokerError::ReleaseLineNotYetAdvanced {
                    stored: StoredLine::Stage(LineStage::Settled { line: line(2) }),
                    own_line: line(3),
                    cause: Box::new(crate::db::StatementFailure::NotSent {
                        statement: "workflow_start",
                        cause: crate::db::NotSentCause::TransactionAborted {
                            failed_statement: "earlier",
                        },
                    }),
                },
            )),
        );
        assert_eq!(
            error.code(),
            WorkflowStartErrorCode::ReleaseLineNotYetAdvanced
        );
        assert!(error.retryable());
        match &error {
            WorkflowStartError::ReleaseLineNotYetAdvanced {
                stored, own_line, ..
            } => {
                assert_eq!(
                    *stored,
                    StoredLine::Stage(LineStage::Settled { line: line(2) })
                );
                assert_eq!(*own_line, line(3));
            }
            other => panic!("expected ReleaseLineNotYetAdvanced, got {other:?}"),
        }
        assert_eq!(validate_start_retry(&error, "wf").expect("resendable"), id);
        assert_eq!(
            WorkflowStartErrorCode::ReleaseLineNotYetAdvanced.to_string(),
            "RELEASE_LINE_NOT_YET_ADVANCED"
        );
    }

    /// A start that met a recorded migration failure of the advance is
    /// `ReleaseLineMigrationFailed`: never retryable, refused by
    /// `resend_start`, with the lines of the advance and the record. It comes
    /// from the statement of the start, from the install, and from the
    /// handle.
    #[test]
    fn a_start_that_met_a_recorded_migration_failure_is_release_line_migration_failed() {
        let id = Uuid::from_u128(14);
        let failed_at = chrono::DateTime::parse_from_rfc3339("2026-12-02T08:30:00Z")
            .expect("a time")
            .with_timezone(&Utc);
        let failed = || {
            BrokerError::ReleaseLineMigrationFailed(Box::new(ReleaseLineMigrationFailed {
                from: line(2),
                to: line(3),
                own_line: line(3),
                version: 1031,
                sqlstate: SqlStateCode::parse("23505").expect("a SQLSTATE"),
                failure: "duplicate key value".to_owned(),
                failed_at,
            }))
        };
        for error in [
            WorkflowStartError::start_failed(
                "wf",
                id,
                ClientStartError::Start(WorkflowError::Broker(failed())),
            ),
            WorkflowStartError::start_failed("wf", id, ClientStartError::SchemaInstall(failed())),
            WorkflowStartError::handle_failed("wf", id, failed()),
        ] {
            assert_eq!(
                error.code(),
                WorkflowStartErrorCode::ReleaseLineMigrationFailed
            );
            assert!(!error.retryable());
            assert_eq!(error.workflow_id(), id);
            assert_eq!(error.failure_cause(), FailureCause::PreconditionFailed);
            assert!(
                matches!(
                    &error,
                    WorkflowStartError::ReleaseLineMigrationFailed {
                        from_line,
                        to_line,
                        own_line,
                        version: 1031,
                        sqlstate,
                        failure,
                        failed_at: at,
                        ..
                    } if *from_line == line(2)
                        && *to_line == line(3)
                        && *own_line == line(3)
                        && sqlstate.as_str() == "23505"
                        && failure == "duplicate key value"
                        && *at == failed_at
                ),
                "{error:?}"
            );
            let refused = validate_start_retry(&error, "wf").expect_err("not resendable");
            assert_eq!(refused.code(), WorkflowStartErrorCode::ValidationFailed);
        }
        assert_eq!(
            WorkflowStartErrorCode::ReleaseLineMigrationFailed.to_string(),
            "RELEASE_LINE_MIGRATION_FAILED"
        );
    }

    /// Another broker error of the handle stays `EnqueueFailed` with its
    /// retry rule.
    #[test]
    fn another_handle_failure_is_enqueue_failed() {
        let error = WorkflowStartError::handle_failed(
            "wf",
            Uuid::from_u128(13),
            BrokerError::ConnectionFailed("refused".to_owned()),
        );
        assert_eq!(error.code(), WorkflowStartErrorCode::EnqueueFailed);
        assert!(error.retryable());
    }
}
