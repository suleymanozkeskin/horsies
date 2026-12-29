use serde::{Deserialize, Serialize};

use crate::catalog::CodeEnum;

/// Error category corresponding to Python's exception subclass hierarchy.
///
/// Python has four exception subclasses of `PerennialError`:
/// - `WorkflowValidationError` -- workflow spec validation failures
/// - `TaskDefinitionError` -- task definition problems
/// - `ConfigurationError` -- app/broker configuration issues
/// - `RegistryError` -- task/workflow registry operations
///
/// In Rust, rather than separate error types, we use this enum for
/// type-level discrimination via `match error.category()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EngineErrorCategory {
    /// Workflow validation errors. Maps to Python's `WorkflowValidationError`.
    Workflow,
    /// Task definition errors. Maps to Python's `TaskDefinitionError`.
    Task,
    /// Configuration/broker errors. Maps to Python's `ConfigurationError`.
    Config,
    /// Registry errors. Maps to Python's `RegistryError`.
    Registry,
}

impl EngineErrorCategory {
    /// Default [`crate::catalog::RetryCondition`] for startup/validation errors
    /// in this category.
    pub const fn default_retry_condition(self) -> crate::catalog::RetryCondition {
        match self {
            Self::Workflow | Self::Task => crate::catalog::RetryCondition::AfterCallChange,
            Self::Config | Self::Registry => crate::catalog::RetryCondition::AfterDeploymentChange,
        }
    }
}

impl std::fmt::Display for EngineErrorCategory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Workflow => write!(f, "workflow validation"),
            Self::Task => write!(f, "task definition"),
            Self::Config => write!(f, "configuration"),
            Self::Registry => write!(f, "registry"),
        }
    }
}

/// A code that a released version had and that no check gives any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetiredErrorCode {
    /// The number that the code had in that version. No code has a number now.
    pub number: &'static str,
    /// The name of the member in the clients of that version.
    pub name: &'static str,
}

const fn retired(number: &'static str, name: &'static str) -> RetiredErrorCode {
    RetiredErrorCode { number, name }
}

/// The retired codes. A new code never takes the name of one of them: a reader of an old log, or a program that names the old member, would
/// take the old meaning for the new one.
pub const RETIRED_ERROR_CODES: [RetiredErrorCode; 7] = [
    retired("HRS-016", "WORKFLOW_NO_DEFINITION_KEY"),
    retired("HRS-017", "WORKFLOW_DUPLICATE_DEFINITION_KEY"),
    retired("HRS-022", "WORKFLOW_SUBWORKFLOW_PARAMS_REQUIRE_BUILD_WITH"),
    retired("HRS-023", "WORKFLOW_SUBWORKFLOW_BUILD_WITH_BINDING"),
    retired("HRS-032", "WORKFLOW_INVALID_ID"),
    retired("HRS-033", "WORKFLOW_INVALID_DEFINITION_CONFIG"),
    retired("HRS-106", "TASK_ASYNC_FUNCTION_NOT_SUPPORTED"),
];

/// Error codes for startup/validation errors.
///
/// Organized by category:
/// - Workflow validation
/// - Task definition
/// - Config/broker
/// - Registry
///
/// The names of [`RETIRED_ERROR_CODES`] are not used again.
///
/// This enum is the one list of the codes of both clients. `perennial-codegen`
/// renders it for each client: the member name is the variant name in
/// SCREAMING_SNAKE_CASE, the value is that name, and the member doc
/// is the variant doc.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    perennial_core_derive::CodeCatalog,
)]
#[code_catalog(module = "error_codes", values = "equal_text")]
pub enum EngineErrorCode {
    // Workflow validation
    /// The workflow has no name.
    WorkflowNoName,
    /// The workflow has no nodes.
    WorkflowNoNodes,
    /// A node id reference is not valid, or `key()` is called on a node with
    /// no `node_id`.
    WorkflowInvalidNodeId,
    /// Two nodes have the same node id.
    WorkflowDuplicateNodeId,
    /// The workflow has no root node.
    WorkflowNoRootTasks,
    /// A dependency is not valid.
    WorkflowInvalidDependency,
    /// The dependencies of the workflow make a cycle.
    WorkflowCycleDetected,
    /// An `args_from` reference is not valid.
    WorkflowInvalidArgsFrom,
    /// A `workflow_context_from` reference is not valid.
    WorkflowInvalidContextFrom,
    /// The workflow context parameter is missing.
    WorkflowContextParameterMissing,
    /// The output of the workflow is not valid.
    WorkflowInvalidOutput,
    /// The success policy is not valid.
    WorkflowInvalidSuccessPolicy,
    /// The join setting is not valid.
    WorkflowInvalidJoin,
    /// The queue of a node is not resolved.
    WorkflowUnresolvedQueue,
    /// The priority of a node is not resolved.
    WorkflowUnresolvedPriority,
    /// A sub-workflow has no app reference.
    WorkflowSubworkflowAppMissing,
    /// A node input or an `args_from` names a key that the task or the child
    /// workflow does not take.
    WorkflowInvalidKwargKey,
    /// A node does not give a required parameter of its task or child
    /// workflow.
    WorkflowMissingRequiredParams,
    /// A node's input object and its `args_from` name the same member.
    WorkflowKwargsArgsFromOverlap,
    /// The result type of an `args_from` source does not match the type of
    /// the parameter that it fills.
    WorkflowArgsFromTypeMismatch,
    /// The type of the output node does not match the output type of the
    /// workflow spec.
    WorkflowOutputTypeMismatch,
    /// A node's input is positional (not a JSON object) while the node takes
    /// `args_from` or `workflow_context_from` members, which merge only into an
    /// object.
    WorkflowPositionalArgsNotSupported,
    /// A workflow builder with parameters has no check cases.
    WorkflowCheckCasesRequired,
    /// A check case of a workflow builder is not valid.
    WorkflowCheckCaseInvalid,
    /// A workflow builder raised an exception or returned no workflow spec,
    /// or `build_with()` returned a spec that the call did not build.
    WorkflowCheckBuilderException,
    /// A function returns a workflow spec and is not decorated as a workflow
    /// builder.
    WorkflowCheckUndecoratedBuilder,
    /// A node's static input does not encode, or does not read back with the
    /// input type of its task or child workflow.
    WorkflowKwargsNotSerializable,
    /// A node's priority is outside 1 to 100.
    WorkflowInvalidPriority,
    /// A node sets a `good_until` with no time zone.
    WorkflowNaiveGoodUntil,
    /// A nesting of sub-workflows passes the depth limit for certain.
    WorkflowSubworkflowDepthLimit,
    /// A sub-workflow includes its own definition with the same params, and
    /// no node between the two waits for other nodes.
    WorkflowSubworkflowSelfNesting,
    /// A workflow spec has more than `MAX_WORKFLOW_NODES` (10,000) nodes.
    WorkflowTooManyNodes,
    /// The nesting walk of `check` for one root workflow reached its bound of
    /// builds of child workflows (`MAX_CHECK_SUBWORKFLOW_BUILDS`), so the
    /// walk stopped and part of the nesting is not checked.
    WorkflowCheckBuildLimit,

    // Task definition
    /// The task function has no return type.
    TaskNoReturnType,
    /// The return type of the task function is not a task result.
    TaskInvalidReturnType,
    /// A task option is not valid.
    TaskInvalidOptions,
    /// The queue of the task is not valid.
    TaskInvalidQueue,
    /// The task function is pre-decorated: it has a `__wrapped__` chain.
    TaskPredecoratedNotSupported,
    /// The task signature fails the strict check: a parameter that is not
    /// keyword-only, a type that is not allowed, or a return type that is not
    /// `Result[OkT, TaskError]`.
    TaskStrictSignatureViolation,
    /// `execution=SHARED_ASYNC` on a function defined with `def`.
    TaskSharedAsyncRequiresAsyncDef,
    /// `execution=SHARED_THREAD` on an async function.
    TaskSharedThreadRequiresDef,
    /// `SHARED_ASYNC` or `SHARED_THREAD` without `timeout_micros`.
    TaskSharedExecutionRequiresTimeout,
    /// `cancel_grace_micros` with `execution=SHARED_THREAD`: only `SHARED_ASYNC`
    /// and `ISOLATED` take one, since a thread cannot be stopped.
    TaskCancelGraceRequiresSharedAsync,
    /// `cancel_grace_micros` of 0, or above the stored width of `i64::MAX` microseconds.
    TaskCancelGraceOutOfRange,
    /// A code that a task declares fails the code-text rule: it is empty,
    /// not `UPPER_SNAKE_CASE`, or the name of an exception class. A
    /// reserved name or the name of a built-in code is CHECK_RESERVED_CODE_COLLISION.
    TaskInvalidErrorCode,
    /// A task declares one error code more than once.
    TaskDuplicateErrorCode,
    /// A retry policy names no code that retries the task. A policy that
    /// breaks another rule is TASK_INVALID_OPTIONS.
    TaskRetryWithoutCode,
    /// A retry code of a task fails the text rule of retry matching.
    TaskRetryCodeTextInvalid,
    /// A retry code of a task is neither a built-in code nor a custom code.
    TaskRetryCodeNotCustomCode,
    /// A custom retry code of a task is not in the list of codes that the
    /// task declares.
    TaskRetryCodeNotDeclared,
    /// The timeout of a task is below the least timeout.
    TaskTimeoutBelowMinimum,
    /// The timeout of a task is above the greatest timeout.
    TaskTimeoutAboveMaximum,

    // Config/broker
    /// The queue mode or the custom queue list is not valid.
    ConfigInvalidQueueMode,
    /// The cluster capacity is not valid.
    ConfigInvalidClusterCap,
    /// The prefetch setting is not valid.
    ConfigInvalidPrefetch,
    /// The broker URL is not valid, or the broker connectivity check failed.
    DatabaseInvalidUrl,
    /// The recovery config is not valid.
    ConfigInvalidRecovery,
    /// The schedule config is not valid.
    ConfigInvalidSchedule,
    /// The CLI arguments are not valid.
    CliInvalidArgs,
    /// The worker locator is not valid.
    WorkerInvalidLocator,
    /// An exception mapper is not valid.
    ConfigInvalidExceptionMapper,
    /// A module raised an error while it was imported.
    ModuleImportError,
    /// The broker failed to start.
    DatabaseInitFailed,
    /// A config value or a declared task code is a built-in code or a
    /// reserved name.
    CheckReservedCodeCollision,
    /// A pool value of a broker config is outside its range, or the config
    /// names a pool field that 0.7.0 moved to the worker profile.
    ConfigInvalidDatabasePool,
    /// A child start hook is not callable, or it is an async function.
    ConfigInvalidChildHook,
    /// A TCP keepalive value or the TCP user timeout is outside its range.
    ConfigInvalidKeepalive,
    /// The retention config is not valid.
    ConfigInvalidRetention,
    /// The live check was called from a blocking call on a thread that runs
    /// an event loop or a tokio runtime: the live phases did not run.
    CheckLiveAsyncContext,
    /// A worker profile that the app config validation refuses.
    ConfigInvalidWorkerProfile,
    /// The live check: one worker of a profile needs more Postgres
    /// connections than the server has usable slots, or the server limit
    /// could not be read.
    CheckWorkerConnections,
    /// The app config asks for OpenTelemetry tracing, and the OpenTelemetry
    /// API (`perennial-engine[otel]`) is not installed.
    ConfigOtelApiMissing,
    /// A trace link template of the monitoring page that the core refuses.
    ConfigInvalidTraceLink,
    /// An event handler registration names a value that is not an event
    /// type. Only a client that reads the event type from an annotation refuses
    /// with it: the Rust registration takes the event type as a type parameter.
    EventHandlerUnknownEventType,
    /// An event handler cannot take the events of its type: a value that is
    /// not a function or a bound method, a generator function, a function
    /// that does not take a call with one event, or an event parameter
    /// annotated with another event type. Only a client that reads the handler
    /// at run time refuses with it: the Rust compiler checks the handler.
    EventHandlerInvalidSignature,
    /// An earlier event handler of the app has the same name.
    EventHandlerDuplicateName,
    /// The name of an event handler is empty, longer than 255 characters, or
    /// `(unknown)`; for a handler read at run time, also a function with no
    /// module name.
    EventHandlerInvalidName,
    /// The app has 32 event handlers already, the most that one handler
    /// child runs.
    EventHandlerLimit,
    /// A payload size bound (`warn_bytes` or `reject_bytes`) is not valid.
    ConfigInvalidPayload,
    /// The live check could not read the installation id of the database
    /// after the connection check passed: the statement failed, or the row
    /// does not decode.
    CheckInstallationReadFailed,
    /// An idempotency key horizon is outside its bound: below 1
    /// microsecond, not a whole number of microseconds, or above 30 days.
    KeyHorizonInvalid,
    /// The key horizon of a task (declared on the task, or the app's) is
    /// above the retention period of the task's history record.
    KeyHorizonAboveRetention,
    /// The app databases of the app config are not valid: a name that is
    /// not 1 to 63 bytes of `[a-z][a-z0-9_]*`, or more than 64 entries.
    ConfigInvalidAppDatabases,

    // Registry
    /// The task is not registered.
    TaskNotRegistered,
    /// Two tasks have the same name.
    TaskDuplicateName,
    /// A workflow node names a task that is not registered in this process.
    /// The Rust client refuses `<task>::node()` before
    /// `<task>::register(&mut app)` with it.
    WorkflowUnregisteredTask,
}

impl EngineErrorCode {
    /// The code (e.g. `WORKFLOW_NO_NAME`): the name of the member.
    pub fn as_code_str(&self) -> &'static str {
        CodeEnum::wire_value(self)
    }
}

impl EngineErrorCode {
    /// Returns the error category for this code.
    ///
    /// Maps each error code to one of the four categories that correspond
    /// to Python's exception subclass hierarchy.
    pub fn category(&self) -> EngineErrorCategory {
        match self {
            Self::WorkflowNoName
            | Self::WorkflowNoNodes
            | Self::WorkflowInvalidNodeId
            | Self::WorkflowDuplicateNodeId
            | Self::WorkflowNoRootTasks
            | Self::WorkflowInvalidDependency
            | Self::WorkflowCycleDetected
            | Self::WorkflowInvalidArgsFrom
            | Self::WorkflowInvalidContextFrom
            | Self::WorkflowContextParameterMissing
            | Self::WorkflowInvalidOutput
            | Self::WorkflowInvalidSuccessPolicy
            | Self::WorkflowInvalidJoin
            | Self::WorkflowUnresolvedQueue
            | Self::WorkflowUnresolvedPriority
            | Self::WorkflowSubworkflowAppMissing
            | Self::WorkflowInvalidKwargKey
            | Self::WorkflowMissingRequiredParams
            | Self::WorkflowKwargsArgsFromOverlap
            | Self::WorkflowArgsFromTypeMismatch
            | Self::WorkflowOutputTypeMismatch
            | Self::WorkflowPositionalArgsNotSupported
            | Self::WorkflowCheckCasesRequired
            | Self::WorkflowCheckCaseInvalid
            | Self::WorkflowCheckBuilderException
            | Self::WorkflowCheckUndecoratedBuilder
            | Self::WorkflowKwargsNotSerializable
            | Self::WorkflowInvalidPriority
            | Self::WorkflowNaiveGoodUntil
            | Self::WorkflowSubworkflowDepthLimit
            | Self::WorkflowSubworkflowSelfNesting
            | Self::WorkflowTooManyNodes
            | Self::WorkflowCheckBuildLimit => EngineErrorCategory::Workflow,

            Self::TaskNoReturnType
            | Self::TaskInvalidReturnType
            | Self::TaskInvalidOptions
            | Self::TaskInvalidQueue
            | Self::TaskPredecoratedNotSupported
            | Self::TaskStrictSignatureViolation
            | Self::TaskSharedAsyncRequiresAsyncDef
            | Self::TaskSharedThreadRequiresDef
            | Self::TaskSharedExecutionRequiresTimeout
            | Self::TaskCancelGraceRequiresSharedAsync
            | Self::TaskCancelGraceOutOfRange
            | Self::TaskInvalidErrorCode
            | Self::TaskDuplicateErrorCode
            | Self::TaskRetryWithoutCode
            | Self::TaskRetryCodeTextInvalid
            | Self::TaskRetryCodeNotCustomCode
            | Self::TaskRetryCodeNotDeclared
            | Self::TaskTimeoutBelowMinimum
            | Self::TaskTimeoutAboveMaximum => EngineErrorCategory::Task,

            Self::ConfigInvalidQueueMode
            | Self::ConfigInvalidClusterCap
            | Self::ConfigInvalidPrefetch
            | Self::DatabaseInvalidUrl
            | Self::ConfigInvalidRecovery
            | Self::ConfigInvalidSchedule
            | Self::CliInvalidArgs
            | Self::WorkerInvalidLocator
            | Self::ConfigInvalidExceptionMapper
            | Self::ModuleImportError
            | Self::DatabaseInitFailed
            | Self::CheckReservedCodeCollision
            | Self::ConfigInvalidDatabasePool
            | Self::ConfigInvalidChildHook
            | Self::ConfigInvalidKeepalive
            | Self::ConfigInvalidRetention
            | Self::CheckLiveAsyncContext
            | Self::ConfigInvalidWorkerProfile
            | Self::CheckWorkerConnections
            | Self::ConfigOtelApiMissing
            | Self::ConfigInvalidTraceLink
            | Self::EventHandlerUnknownEventType
            | Self::EventHandlerInvalidSignature
            | Self::EventHandlerDuplicateName
            | Self::EventHandlerInvalidName
            | Self::EventHandlerLimit
            | Self::ConfigInvalidPayload
            | Self::CheckInstallationReadFailed
            | Self::KeyHorizonInvalid
            | Self::KeyHorizonAboveRetention
            | Self::ConfigInvalidAppDatabases => EngineErrorCategory::Config,

            Self::TaskNotRegistered | Self::TaskDuplicateName | Self::WorkflowUnregisteredTask => {
                EngineErrorCategory::Registry
            }
        }
    }

    /// Returns true if this is a workflow validation error.
    pub fn is_workflow_error(&self) -> bool {
        self.category() == EngineErrorCategory::Workflow
    }

    /// Returns true if this is a task definition error.
    pub fn is_task_error(&self) -> bool {
        self.category() == EngineErrorCategory::Task
    }

    /// Returns true if this is a configuration error.
    pub fn is_config_error(&self) -> bool {
        self.category() == EngineErrorCategory::Config
    }

    /// Returns true if this is a registry error.
    pub fn is_registry_error(&self) -> bool {
        self.category() == EngineErrorCategory::Registry
    }
}

impl std::fmt::Display for EngineErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_code_str())
    }
}

/// Base error type for Perennial startup/validation errors.
#[derive(Debug, Clone)]
pub struct PerennialError {
    pub message: String,
    pub code: Option<EngineErrorCode>,
    pub notes: Vec<String>,
    pub help_text: Option<String>,
}

impl std::fmt::Display for PerennialError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(code) = &self.code {
            write!(f, "error[{}]: {}", code, self.message)?;
        } else {
            write!(f, "error: {}", self.message)?;
        }
        for note in &self.notes {
            write!(f, "\n  = note: {}", note)?;
        }
        if let Some(help) = &self.help_text {
            write!(f, "\n  = help: {}", help)?;
        }
        Ok(())
    }
}

impl std::error::Error for PerennialError {}

impl PerennialError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            code: None,
            notes: Vec::new(),
            help_text: None,
        }
    }

    pub fn with_code(mut self, code: EngineErrorCode) -> Self {
        self.code = Some(code);
        self
    }

    pub fn with_note(mut self, note: impl Into<String>) -> Self {
        self.notes.push(note.into());
        self
    }

    pub fn with_help(mut self, help_text: impl Into<String>) -> Self {
        self.help_text = Some(help_text.into());
        self
    }

    /// Returns the error category derived from the error code, if present.
    ///
    /// This provides type-level discrimination matching Python's exception
    /// subclass hierarchy (`WorkflowValidationError`, `TaskDefinitionError`,
    /// `ConfigurationError`, `RegistryError`).
    ///
    /// # Example
    /// ```
    /// # use perennial_core::core::error::{PerennialError, EngineErrorCode, EngineErrorCategory};
    /// let err = PerennialError::new("bad config")
    ///     .with_code(EngineErrorCode::ConfigInvalidQueueMode);
    /// assert_eq!(err.category(), Some(EngineErrorCategory::Config));
    /// ```
    pub fn category(&self) -> Option<EngineErrorCategory> {
        self.code.map(|c| c.category())
    }

    /// Returns true if this error belongs to the given category.
    pub fn is_category(&self, category: EngineErrorCategory) -> bool {
        self.category() == Some(category)
    }

    /// Returns true if this is a workflow validation error.
    pub fn is_workflow_error(&self) -> bool {
        self.is_category(EngineErrorCategory::Workflow)
    }

    /// Returns true if this is a task definition error.
    pub fn is_task_error(&self) -> bool {
        self.is_category(EngineErrorCategory::Task)
    }

    /// Returns true if this is a configuration error.
    pub fn is_config_error(&self) -> bool {
        self.is_category(EngineErrorCategory::Config)
    }

    /// Returns true if this is a registry error.
    pub fn is_registry_error(&self) -> bool {
        self.is_category(EngineErrorCategory::Registry)
    }
}

/// The refusals of one validation phase: the container that `check`,
/// `check_live` and `Perennial::new` return on their error side.
///
/// Formats all refusals together with a summary line, similar to rustc's
/// multi-error output.
#[derive(Debug, Clone)]
pub struct ValidationReport {
    phase_name: String,
    refusals: Vec<PerennialError>,
}

impl ValidationReport {
    pub fn new(phase_name: impl Into<String>) -> Self {
        Self {
            phase_name: phase_name.into(),
            refusals: Vec::new(),
        }
    }

    /// A report of the phase `phase_name` that holds `refusals`.
    pub fn of(phase_name: impl Into<String>, refusals: Vec<PerennialError>) -> Self {
        Self {
            phase_name: phase_name.into(),
            refusals,
        }
    }

    pub fn add(&mut self, error: PerennialError) {
        self.refusals.push(error);
    }

    pub fn has_errors(&self) -> bool {
        !self.refusals.is_empty()
    }

    /// The refusals, in the order the phase found them.
    pub fn refusals(&self) -> &[PerennialError] {
        &self.refusals
    }

    /// The phase that refused, for example `check`, `config`,
    /// `worker-startup` or `scheduler-startup`.
    pub fn phase_name(&self) -> &str {
        &self.phase_name
    }

    /// `Ok` when the report holds no refusal, else the report itself.
    pub fn into_checked(self) -> Result<(), ValidationReport> {
        match self.refusals.is_empty() {
            true => Ok(()),
            false => Err(self),
        }
    }

    /// Raise collected errors following the backward-compat rule:
    /// - 0 errors: returns Ok(())
    /// - 1 error: returns the original error
    /// - 2+ errors: returns a MultipleValidationErrors wrapping all
    pub fn into_result(self) -> Result<(), PerennialError> {
        match self.refusals.len() {
            0 => Ok(()),
            1 => Err(self
                .refusals
                .into_iter()
                .next()
                .expect("length checked as 1")),
            n => {
                let message = format!("aborting due to {} previous errors", n);
                let mut combined = PerennialError::new(message);
                let common_code = self.refusals.first().and_then(|first| {
                    first
                        .code
                        .filter(|code| self.refusals.iter().all(|error| error.code == Some(*code)))
                });
                combined.code = common_code;
                for error in &self.refusals {
                    combined.notes.push(format!("{}", error));
                }
                Err(combined)
            }
        }
    }
}

impl std::fmt::Display for ValidationReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for error in &self.refusals {
            writeln!(f, "{}", error)?;
        }
        write!(
            f,
            "error: aborting due to {} previous errors",
            self.refusals.len()
        )
    }
}

impl std::error::Error for ValidationReport {}

/// One error of a refused report, for a caller whose error type is
/// [`PerennialError`]: one refusal as it is, two or more as one error with
/// each refusal as a note ([`ValidationReport::into_result`]).
///
/// # Panics
///
/// For a report with no refusal: a refused report always holds one.
impl From<ValidationReport> for PerennialError {
    fn from(report: ValidationReport) -> Self {
        match report.into_result() {
            Err(error) => error,
            Ok(()) => panic!("a refused validation report holds at least one refusal"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_code_display() {
        assert_eq!(
            EngineErrorCode::WorkflowCycleDetected.to_string(),
            "WORKFLOW_CYCLE_DETECTED"
        );
        assert_eq!(
            EngineErrorCode::TaskNotRegistered.to_string(),
            "TASK_NOT_REGISTERED"
        );
        assert_eq!(
            EngineErrorCode::ConfigInvalidRetention.to_string(),
            "CONFIG_INVALID_RETENTION"
        );
        assert_eq!(
            EngineErrorCode::ConfigInvalidRetention.category(),
            EngineErrorCategory::Config,
        );
        assert!(EngineErrorCode::ConfigInvalidRetention.is_config_error());
        assert_eq!(
            EngineErrorCode::CheckWorkerConnections.to_string(),
            "CHECK_WORKER_CONNECTIONS"
        );
        assert_eq!(
            EngineErrorCode::CheckWorkerConnections.category(),
            EngineErrorCategory::Config,
        );
        assert!(EngineErrorCode::CheckWorkerConnections.is_config_error());
        assert_eq!(
            EngineErrorCode::CheckLiveAsyncContext.to_string(),
            "CHECK_LIVE_ASYNC_CONTEXT"
        );
        assert!(EngineErrorCode::CheckLiveAsyncContext.is_config_error());
        assert_eq!(
            EngineErrorCode::CheckInstallationReadFailed.to_string(),
            "CHECK_INSTALLATION_READ_FAILED"
        );
        assert!(EngineErrorCode::CheckInstallationReadFailed.is_config_error());
        assert_eq!(
            EngineErrorCode::KeyHorizonInvalid.to_string(),
            "KEY_HORIZON_INVALID"
        );
        assert!(EngineErrorCode::KeyHorizonInvalid.is_config_error());
        assert_eq!(
            EngineErrorCode::KeyHorizonAboveRetention.to_string(),
            "KEY_HORIZON_ABOVE_RETENTION"
        );
        assert!(EngineErrorCode::KeyHorizonAboveRetention.is_config_error());
        assert_eq!(
            EngineErrorCode::ConfigInvalidAppDatabases.to_string(),
            "CONFIG_INVALID_APP_DATABASES"
        );
        assert!(EngineErrorCode::ConfigInvalidAppDatabases.is_config_error());
    }

    #[test]
    fn perennial_error_builder() {
        let err = PerennialError::new("cycle detected in workflow DAG")
            .with_code(EngineErrorCode::WorkflowCycleDetected)
            .with_note("workflows must be acyclic directed graphs")
            .with_help("remove circular dependencies between tasks");

        let display = format!("{}", err);
        assert!(display.contains("WORKFLOW_CYCLE_DETECTED"));
        assert!(display.contains("cycle detected"));
        assert!(display.contains("note:"));
        assert!(display.contains("help:"));
    }

    #[test]
    fn validation_report_empty() {
        let report = ValidationReport::new("test");
        assert!(!report.has_errors());
        assert!(report.into_result().is_ok());
    }

    #[test]
    fn validation_report_single_error() {
        let mut report = ValidationReport::new("test");
        report.add(
            PerennialError::new("bad config").with_code(EngineErrorCode::ConfigInvalidQueueMode),
        );
        assert!(report.has_errors());
        let err = report.into_result().unwrap_err();
        assert_eq!(err.code, Some(EngineErrorCode::ConfigInvalidQueueMode));
    }

    #[test]
    fn validation_report_multiple_errors() {
        let mut report = ValidationReport::new("test");
        report.add(PerennialError::new("error 1"));
        report.add(PerennialError::new("error 2"));
        report.add(PerennialError::new("error 3"));
        let err = report.into_result().unwrap_err();
        assert!(err.message.contains("3 previous errors"));
        assert_eq!(err.notes.len(), 3);
    }

    // --- EngineErrorCode catalog tests ---

    /// The code of each member is its name, and no two members have one name.
    #[test]
    fn every_code_is_the_name_of_its_member() {
        let members = <EngineErrorCode as CodeEnum>::CATALOG.members;
        let names: std::collections::HashSet<&str> =
            members.iter().map(|member| member.name).collect();
        assert_eq!(names.len(), members.len());
        for member in members {
            assert_eq!(member.value, member.name);
        }
    }

    #[test]
    fn no_code_has_the_name_of_a_retired_code() {
        for member in <EngineErrorCode as CodeEnum>::CATALOG.members {
            for retired in RETIRED_ERROR_CODES {
                assert_ne!(member.name, retired.name, "{}", member.value);
            }
        }
    }

    /// Each code has its short text: the docstring of its Python member.
    #[test]
    fn every_code_has_its_short_text() {
        for member in <EngineErrorCode as CodeEnum>::CATALOG.members {
            assert!(
                !member.doc.trim().is_empty(),
                "{} ({}) has no doc",
                member.name,
                member.value
            );
        }
    }

    /// WORKFLOW_UNREGISTERED_TASK is a registry code for `category()` and for
    /// `is_registry_error()` alike.
    #[test]
    fn the_unregistered_workflow_task_code_is_a_registry_error() {
        let code = EngineErrorCode::WorkflowUnregisteredTask;
        assert_eq!(code.as_code_str(), "WORKFLOW_UNREGISTERED_TASK");
        assert_eq!(code.category(), EngineErrorCategory::Registry);
        assert!(code.is_registry_error());
        assert!(!code.is_workflow_error());
    }

    // --- EngineErrorCode category helper tests ---

    #[test]
    fn workflow_code_is_workflow_error_only() {
        let code = EngineErrorCode::WorkflowCycleDetected;
        assert!(code.is_workflow_error());
        assert!(!code.is_task_error());
        assert!(!code.is_config_error());
        assert!(!code.is_registry_error());
    }

    #[test]
    fn task_code_is_task_error_only() {
        let code = EngineErrorCode::TaskInvalidOptions;
        assert!(!code.is_workflow_error());
        assert!(code.is_task_error());
        assert!(!code.is_config_error());
        assert!(!code.is_registry_error());
    }

    #[test]
    fn config_code_is_config_error_only() {
        let code = EngineErrorCode::ConfigInvalidQueueMode;
        assert!(!code.is_workflow_error());
        assert!(!code.is_task_error());
        assert!(code.is_config_error());
        assert!(!code.is_registry_error());
    }

    #[test]
    fn registry_code_is_registry_error_only() {
        let code = EngineErrorCode::TaskNotRegistered;
        assert!(!code.is_workflow_error());
        assert!(!code.is_task_error());
        assert!(!code.is_config_error());
        assert!(code.is_registry_error());
    }

    // --- EngineErrorCode::category() tests ---

    #[test]
    fn error_code_category_workflow() {
        assert_eq!(
            EngineErrorCode::WorkflowCycleDetected.category(),
            EngineErrorCategory::Workflow
        );
        assert_eq!(
            EngineErrorCode::WorkflowNoName.category(),
            EngineErrorCategory::Workflow
        );
        assert_eq!(
            EngineErrorCode::WorkflowSubworkflowAppMissing.category(),
            EngineErrorCategory::Workflow
        );
    }

    #[test]
    fn error_code_category_task() {
        assert_eq!(
            EngineErrorCode::TaskNoReturnType.category(),
            EngineErrorCategory::Task
        );
        assert_eq!(
            EngineErrorCode::TaskInvalidQueue.category(),
            EngineErrorCategory::Task
        );
    }

    /// TASK_INVALID_ERROR_CODE and TASK_DUPLICATE_ERROR_CODE, the refusals of a declared code, are task
    /// codes.
    #[test]
    fn the_declared_code_refusals_are_task_codes() {
        for (code, text) in [
            (
                EngineErrorCode::TaskInvalidErrorCode,
                "TASK_INVALID_ERROR_CODE",
            ),
            (
                EngineErrorCode::TaskDuplicateErrorCode,
                "TASK_DUPLICATE_ERROR_CODE",
            ),
        ] {
            assert_eq!(code.as_code_str(), text);
            assert_eq!(code.category(), EngineErrorCategory::Task);
            assert!(code.is_task_error());
            assert!(!code.is_config_error());
        }
    }

    #[test]
    fn error_code_category_config() {
        assert_eq!(
            EngineErrorCode::ConfigInvalidQueueMode.category(),
            EngineErrorCategory::Config
        );
        assert_eq!(
            EngineErrorCode::DatabaseInvalidUrl.category(),
            EngineErrorCategory::Config
        );
        assert_eq!(
            EngineErrorCode::WorkerInvalidLocator.category(),
            EngineErrorCategory::Config
        );
    }

    #[test]
    fn error_code_category_registry() {
        assert_eq!(
            EngineErrorCode::TaskNotRegistered.category(),
            EngineErrorCategory::Registry
        );
        assert_eq!(
            EngineErrorCode::TaskDuplicateName.category(),
            EngineErrorCategory::Registry
        );
    }

    // --- EngineErrorCategory Display tests ---

    #[test]
    fn error_category_display() {
        assert_eq!(
            EngineErrorCategory::Workflow.to_string(),
            "workflow validation"
        );
        assert_eq!(EngineErrorCategory::Task.to_string(), "task definition");
        assert_eq!(EngineErrorCategory::Config.to_string(), "configuration");
        assert_eq!(EngineErrorCategory::Registry.to_string(), "registry");
    }

    // --- PerennialError category methods ---

    #[test]
    fn perennial_error_category_from_code() {
        let err =
            PerennialError::new("bad config").with_code(EngineErrorCode::ConfigInvalidQueueMode);
        assert_eq!(err.category(), Some(EngineErrorCategory::Config));
        assert!(err.is_config_error());
        assert!(!err.is_workflow_error());
        assert!(!err.is_task_error());
        assert!(!err.is_registry_error());
    }

    #[test]
    fn perennial_error_category_workflow() {
        let err = PerennialError::new("cycle").with_code(EngineErrorCode::WorkflowCycleDetected);
        assert_eq!(err.category(), Some(EngineErrorCategory::Workflow));
        assert!(err.is_workflow_error());
    }

    #[test]
    fn perennial_error_category_none_without_code() {
        let err = PerennialError::new("generic error");
        assert_eq!(err.category(), None);
        assert!(!err.is_workflow_error());
        assert!(!err.is_task_error());
        assert!(!err.is_config_error());
        assert!(!err.is_registry_error());
    }

    #[test]
    fn perennial_error_is_category() {
        let err = PerennialError::new("not found").with_code(EngineErrorCode::TaskNotRegistered);
        assert!(err.is_category(EngineErrorCategory::Registry));
        assert!(!err.is_category(EngineErrorCategory::Workflow));
    }

    // -- PerennialError creation and fluent API (ported from Python test_errors.py) --

    #[test]
    fn perennial_error_basic_creation_defaults() {
        let err = PerennialError::new("something went wrong");
        assert_eq!(err.message, "something went wrong");
        assert!(err.code.is_none());
        assert!(err.notes.is_empty());
        assert!(err.help_text.is_none());
    }

    #[test]
    fn perennial_error_creation_with_code() {
        let err =
            PerennialError::new("bad cycle").with_code(EngineErrorCode::WorkflowCycleDetected);
        assert_eq!(err.code, Some(EngineErrorCode::WorkflowCycleDetected));
        assert!(err.notes.is_empty());
        assert!(err.help_text.is_none());
    }

    #[test]
    fn perennial_error_fluent_api_chained() {
        let err = PerennialError::new("problem")
            .with_code(EngineErrorCode::WorkflowNoNodes)
            .with_note("first note")
            .with_note("second note")
            .with_help("try adding tasks");
        assert_eq!(err.notes.len(), 2);
        assert_eq!(err.notes[0], "first note");
        assert_eq!(err.notes[1], "second note");
        assert_eq!(err.help_text.as_deref(), Some("try adding tasks"));
    }

    #[test]
    fn perennial_error_display_without_code() {
        let err = PerennialError::new("generic error");
        let s = err.to_string();
        assert!(s.contains("generic error"));
    }

    #[test]
    fn perennial_error_display_with_code() {
        let err =
            PerennialError::new("cycle detected").with_code(EngineErrorCode::WorkflowCycleDetected);
        let s = err.to_string();
        assert!(s.contains("cycle detected"));
    }

    #[test]
    fn perennial_error_implements_std_error() {
        let err = PerennialError::new("test");
        // Verify it implements std::error::Error
        let _: &dyn std::error::Error = &err;
    }

    // -- Error code well-formedness (ported from Python TestErrorCode) --

    #[test]
    fn error_code_display_format() {
        assert_eq!(
            EngineErrorCode::WorkflowNoName.to_string(),
            "WORKFLOW_NO_NAME"
        );
    }

    // -- ValidationReport additional tests (ported from Python test_errors.py) --

    #[test]
    fn validation_report_stores_phase_name() {
        let report = ValidationReport::new("dag_validation");
        assert_eq!(report.phase_name(), "dag_validation");
    }

    #[test]
    fn validation_report_add_multiple_errors() {
        let mut report = ValidationReport::new("test");
        report.add(PerennialError::new("err1"));
        report.add(PerennialError::new("err2"));
        report.add(PerennialError::new("err3"));
        assert_eq!(report.refusals().len(), 3);
        assert!(report.has_errors());
    }

    #[test]
    fn validation_report_display_contains_errors() {
        let mut report = ValidationReport::new("test_phase");
        report.add(PerennialError::new("first error"));
        report.add(PerennialError::new("second error"));
        let s = report.to_string();
        assert!(s.contains("first error"));
        assert!(s.contains("second error"));
    }

    #[test]
    fn validation_report_display_empty() {
        let report = ValidationReport::new("empty_phase");
        assert_eq!(
            report.to_string(),
            "error: aborting due to 0 previous errors"
        );
    }

    #[test]
    fn into_checked_is_ok_with_no_refusal_and_the_report_with_one() {
        assert!(ValidationReport::new("config").into_checked().is_ok());
        let mut report = ValidationReport::new("config");
        report.add(PerennialError::new("bad").with_code(EngineErrorCode::ConfigInvalidQueueMode));
        let refused = report.into_checked().unwrap_err();
        assert_eq!(refused.phase_name(), "config");
        assert_eq!(
            refused.refusals()[0].code,
            Some(EngineErrorCode::ConfigInvalidQueueMode)
        );
    }

    #[test]
    fn a_report_converts_into_one_error() {
        let single = ValidationReport::of("config", vec![PerennialError::new("only")]);
        assert_eq!(PerennialError::from(single).message, "only");
        let two = ValidationReport::of(
            "config",
            vec![PerennialError::new("first"), PerennialError::new("second")],
        );
        let combined = PerennialError::from(two);
        assert!(combined.message.contains("2 previous errors"));
        assert_eq!(combined.notes.len(), 2);
    }

    #[test]
    fn into_result_two_errors_message_contains_count() {
        let mut report = ValidationReport::new("test");
        report.add(PerennialError::new("err1").with_code(EngineErrorCode::WorkflowNoName));
        report.add(PerennialError::new("err2").with_code(EngineErrorCode::WorkflowNoNodes));
        let result: Result<(), PerennialError> = report.into_result();
        let err = result.unwrap_err();
        assert!(
            err.message.contains("2"),
            "multi-error message should contain count, got: {}",
            err.message,
        );
    }
}
