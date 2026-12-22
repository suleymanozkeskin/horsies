use serde::de::{DeserializeOwned, Error as _};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::catalog::CodeEnum;
use crate::core::codec::user_value::{
    check_user_value_text, UserValueRefused, MAX_VALUE_JSON_DEPTH,
};
use crate::core::codec::{check_json_text, object_members, JsonText, StrictJsonError};
use crate::core::workflow::summary::SubWorkflowSummary;

// =============================================================================
// Built-in error code families (matches Python's 4-family structure)
// =============================================================================

/// Something actually broke in execution.
///
/// Typical caller behavior: log, retry conditionally, inspect infra/runtime failure.
///
/// `RUN_START_INCOMPLETE` is held by both catalogs.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, horsies_core_derive::CodeCatalog,
)]
#[code_catalog(module = "task_codes", values = "equal_text")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OperationalCode {
    /// The task panicked or raised an error that no exception mapper turned into a task error.
    UnhandledException,
    /// The worker caught an exception outside the task wrapper, or a validator raised on a default.
    TaskException,
    WorkerCrashed,
    DatabaseError,
    WorkerResolutionError,
    WorkerSerializationError,
    ResultDeserializationError,
    RunEnqueueFailed,
    ChildGraphLoadFailed,
    /// Workflow recovery failed with a persistent error in `workflow_recovery_failure_limit` reaper
    /// passes, so the workflow failed closed.
    RunRecoveryLimitReached,
    /// A child workflow would pass the depth limit (32), so it did not start and its sub-workflow node failed.
    ChildGraphDepthLimitReached,
    /// This task held the event loop of its shared async child past the block limit, before its
    /// `timeout_micros`. The worker killed the child; a retry (only when `retry_for` names this code)
    /// runs in an isolated child.
    TaskBlockedLoop,
    /// Another task held the event loop of this task's shared async child past the block limit, before
    /// this task's `timeout_micros`. The worker killed the child. A retry runs only when `retry_for`
    /// names this code.
    NeighbourBlockedLoop,
    /// A RUNNING workflow has no node rows: its start did not finish. Recovery fails it with this code.
    RunStartIncomplete,
    /// The database refused the start of the attempt with a cause that no resend clears, or its answer did
    /// not decode. No task code ran. The worker charges the attempt under the retry policy of the task: a
    /// retry runs only when `retry_for` names this code, after the backoff of the policy.
    StartRefused,
}

impl OperationalCode {
    /// Whether an error of this code may clear on a retry. Only a database
    /// error does.
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::DatabaseError => true,
            Self::UnhandledException
            | Self::TaskException
            | Self::WorkerCrashed
            | Self::WorkerResolutionError
            | Self::WorkerSerializationError
            | Self::ResultDeserializationError
            | Self::RunEnqueueFailed
            | Self::ChildGraphLoadFailed
            | Self::RunRecoveryLimitReached
            | Self::ChildGraphDepthLimitReached
            | Self::TaskBlockedLoop
            | Self::NeighbourBlockedLoop
            | Self::RunStartIncomplete
            | Self::StartRefused => false,
        }
    }

    pub const ALL: [Self; 15] = [
        Self::UnhandledException,
        Self::TaskException,
        Self::WorkerCrashed,
        Self::DatabaseError,
        Self::WorkerResolutionError,
        Self::WorkerSerializationError,
        Self::ResultDeserializationError,
        Self::RunEnqueueFailed,
        Self::ChildGraphLoadFailed,
        Self::RunRecoveryLimitReached,
        Self::ChildGraphDepthLimitReached,
        Self::TaskBlockedLoop,
        Self::NeighbourBlockedLoop,
        Self::RunStartIncomplete,
        Self::StartRefused,
    ];
}

/// A code/typing/usage contract was violated.
///
/// Typical caller behavior: fix code or type assumptions, do not blindly retry.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, horsies_core_derive::CodeCatalog,
)]
#[code_catalog(module = "task_codes", values = "equal_text")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ContractCode {
    ReturnTypeMismatch,
    /// A workflow context read was asked for a node that has no `node_id`.
    GraphContextMissingId,
    /// A workflow context read was asked for a node that has an id, but the
    /// context holds no entry for it: the node is not named in the task
    /// node's `workflow_context_from`, or its dependency did not finish.
    NodeNotInContext,
    /// A handle-level read (`TaskHandle.get`, `WorkflowHandle.get`) asked for a typed value, but the ok
    /// type cannot be obtained, for example on a handle rebuilt by id without the task or workflow
    /// registered in this process. The result-returning form is `DatabaseErrorCode.NO_TYPE_AVAILABLE`.
    NoTypeAvailable,
}

impl ContractCode {
    /// Whether an error of this code may clear on a retry. No contract error does.
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::ReturnTypeMismatch
            | Self::GraphContextMissingId
            | Self::NodeNotInContext
            | Self::NoTypeAvailable => false,
        }
    }

    pub const ALL: [Self; 4] = [
        Self::ReturnTypeMismatch,
        Self::GraphContextMissingId,
        Self::NodeNotInContext,
        Self::NoTypeAvailable,
    ];
}

/// The caller cannot get the value right now or cannot locate it.
///
/// Typical caller behavior: wait, poll again, handle missing value as normal flow.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, horsies_core_derive::CodeCatalog,
)]
#[code_catalog(module = "task_codes", values = "equal_text")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RetrievalCode {
    WaitTimeout,
    TaskNotFound,
    RunNotFound,
    /// The workflow exists and has no node of the id that a node result read asked for. The same
    /// id gives the same answer on every read: a caller that polls does not retry it.
    NodeNotFound,
    ResultNotAvailable,
    ResultNotReady,
    /// A sync get was called on a thread that runs an event loop, so this call site cannot wait for
    /// the value. Never cached: the async form, or a sync call from a thread without a running loop,
    /// reads it.
    #[code_catalog(blocking_form_only)]
    AsyncContext,
    /// An argument of the get call was refused before anything ran, for
    /// example a wait limit above 2^32 - 1 ms. Never cached: a call with a
    /// valid argument reads the value.
    InvalidInput,
    /// A result wait was called in a process that runs task bodies, so it returns at once and waits
    /// for nothing. Never cached: a task composes with other tasks through a workflow, not through a
    /// wait.
    WaitInsideTask,
    /// The stored error has a custom code that the declared code type of the task does not name: a
    /// row of another version of the task, or of a task with another code type. The same read gives
    /// the same error until the stored value or the code type changes.
    UnknownCustomCode,
}

impl RetrievalCode {
    /// Whether an error of this code may clear on a retry. Every retrieval
    /// error does: the run or its result may exist or be ready later.
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::WaitTimeout
            | Self::TaskNotFound
            | Self::RunNotFound
            | Self::NodeNotFound
            | Self::ResultNotAvailable
            | Self::ResultNotReady
            | Self::AsyncContext
            | Self::InvalidInput
            | Self::WaitInsideTask
            | Self::UnknownCustomCode => true,
        }
    }

    pub const ALL: [Self; 10] = [
        Self::WaitTimeout,
        Self::TaskNotFound,
        Self::RunNotFound,
        Self::NodeNotFound,
        Self::ResultNotAvailable,
        Self::ResultNotReady,
        Self::AsyncContext,
        Self::InvalidInput,
        Self::WaitInsideTask,
        Self::UnknownCustomCode,
    ];
}

/// A non-bug execution outcome or control-flow result.
///
/// Typical caller behavior: branch on outcome, continue control flow.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, horsies_core_derive::CodeCatalog,
)]
#[code_catalog(module = "task_codes", values = "equal_text")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OutcomeCode {
    TaskCancelled,
    TaskExpired,
    TaskTimeout,
    RunExpired,
    RunFailed,
    RunCancelled,
    ChildRunFailed,
    RunSuccessCaseNotMet,
    /// A COMPLETED workflow has no output: its output node is SKIPPED.
    RunOutputSkipped,
}

impl OutcomeCode {
    /// Whether an error of this code may clear on a retry. No outcome code
    /// does: each names the end of a run.
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::TaskCancelled
            | Self::TaskExpired
            | Self::TaskTimeout
            | Self::RunExpired
            | Self::RunFailed
            | Self::RunCancelled
            | Self::ChildRunFailed
            | Self::RunSuccessCaseNotMet
            | Self::RunOutputSkipped => false,
        }
    }

    pub const ALL: [Self; 9] = [
        Self::TaskCancelled,
        Self::TaskExpired,
        Self::TaskTimeout,
        Self::RunExpired,
        Self::RunFailed,
        Self::RunCancelled,
        Self::ChildRunFailed,
        Self::RunSuccessCaseNotMet,
        Self::RunOutputSkipped,
    ];
}

impl std::fmt::Display for OperationalCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            serde_plain::to_string(self).unwrap_or_else(|_| format!("{:?}", self))
        )
    }
}

impl std::fmt::Display for ContractCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            serde_plain::to_string(self).unwrap_or_else(|_| format!("{:?}", self))
        )
    }
}

impl std::fmt::Display for RetrievalCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            serde_plain::to_string(self).unwrap_or_else(|_| format!("{:?}", self))
        )
    }
}

impl std::fmt::Display for OutcomeCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            serde_plain::to_string(self).unwrap_or_else(|_| format!("{:?}", self))
        )
    }
}

// =============================================================================
// BuiltInTaskCode — union of all 4 families
// =============================================================================

/// A [`crate::catalog::BuiltInCode`] whose name is in none of the four families
/// ([`OperationalCode`], [`ContractCode`], [`RetrievalCode`], [`OutcomeCode`]).
///
/// Only [`CatalogOnlyCode::of`] builds one, so a code text has one built-in
/// form: its family member when it has one, this type otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CatalogOnlyCode(crate::catalog::BuiltInCode);

impl CatalogOnlyCode {
    /// The code `code` as a catalog-only code; `None` when a family names it.
    pub fn of(code: crate::catalog::BuiltInCode) -> Option<Self> {
        match family_code(code.as_str()) {
            Some(_) => None,
            None => Some(Self(code)),
        }
    }

    /// The catalog code.
    pub const fn code(self) -> crate::catalog::BuiltInCode {
        self.0
    }
}

/// The code of the four families that has the text `text`.
fn family_code(text: &str) -> Option<BuiltInTaskCode> {
    if let Ok(c) = serde_plain::from_str::<OperationalCode>(text) {
        return Some(BuiltInTaskCode::Operational(c));
    }
    if let Ok(c) = serde_plain::from_str::<ContractCode>(text) {
        return Some(BuiltInTaskCode::Contract(c));
    }
    if let Ok(c) = serde_plain::from_str::<RetrievalCode>(text) {
        return Some(BuiltInTaskCode::Retrieval(c));
    }
    if let Ok(c) = serde_plain::from_str::<OutcomeCode>(text) {
        return Some(BuiltInTaskCode::Outcome(c));
    }
    None
}

/// Union of all built-in error codes: the four families and the catalog codes
/// that no family names. Every [`crate::catalog::BuiltInCode`] name is one
/// member, so a code text has one built-in meaning.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BuiltInTaskCode {
    Operational(OperationalCode),
    Contract(ContractCode),
    Retrieval(RetrievalCode),
    Outcome(OutcomeCode),
    Catalog(CatalogOnlyCode),
}

impl BuiltInTaskCode {
    /// Whether an error of this code may clear on a retry. A family states
    /// its own answer; a catalog-only code is not transient.
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::Operational(code) => code.is_transient(),
            Self::Contract(code) => code.is_transient(),
            Self::Retrieval(code) => code.is_transient(),
            Self::Outcome(code) => code.is_transient(),
            Self::Catalog(_) => false,
        }
    }

    /// The stored text of the code (for example `"DATABASE_ERROR"`): the wire value of its catalog member.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Operational(code) => code.wire_value(),
            Self::Contract(code) => code.wire_value(),
            Self::Retrieval(code) => code.wire_value(),
            Self::Outcome(code) => code.wire_value(),
            Self::Catalog(code) => code.code().as_str(),
        }
    }

    /// Try to parse a string into a BuiltInTaskCode.
    /// Returns None if the string does not match any known code.
    pub fn parse(text: &str) -> Option<Self> {
        match family_code(text) {
            Some(code) => Some(code),
            None => crate::catalog::BuiltInCode::from_str_code(text)
                .and_then(CatalogOnlyCode::of)
                .map(Self::Catalog),
        }
    }

    /// The built-in code of the catalog code `code`: its family member when a
    /// family names it, the catalog-only form otherwise.
    pub fn of_catalog_code(code: crate::catalog::BuiltInCode) -> Self {
        match family_code(code.as_str()) {
            Some(family) => family,
            None => Self::Catalog(CatalogOnlyCode(code)),
        }
    }
}

impl std::fmt::Display for BuiltInTaskCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Serializes as `{"__builtin_task_code__": "DATABASE_ERROR"}`.
impl Serialize for BuiltInTaskCode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry("__builtin_task_code__", self.as_str())?;
        map.end()
    }
}

/// Deserializes from `{"__builtin_task_code__": "DATABASE_ERROR"}`, exactly that one key (Python
/// `_scan_task_error_code`, `core/codec/typed.py:1253-1302`).
impl<'de> Deserialize<'de> for BuiltInTaskCode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Tagged {
            __builtin_task_code__: String,
        }
        let tagged = Tagged::deserialize(deserializer)?;
        BuiltInTaskCode::parse(&tagged.__builtin_task_code__).ok_or_else(|| {
            serde::de::Error::custom(format!(
                "unknown built-in task code: {:?}",
                tagged.__builtin_task_code__,
            ))
        })
    }
}

// Convenience From impls
impl From<OperationalCode> for BuiltInTaskCode {
    fn from(c: OperationalCode) -> Self {
        Self::Operational(c)
    }
}
impl From<ContractCode> for BuiltInTaskCode {
    fn from(c: ContractCode) -> Self {
        Self::Contract(c)
    }
}
impl From<RetrievalCode> for BuiltInTaskCode {
    fn from(c: RetrievalCode) -> Self {
        Self::Retrieval(c)
    }
}
impl From<OutcomeCode> for BuiltInTaskCode {
    fn from(c: OutcomeCode) -> Self {
        Self::Outcome(c)
    }
}

// =============================================================================
// Custom codes
// =============================================================================

/// Code texts that are reserved and are not task codes. `WORKFLOW_STOPPED` names a run that stopped before the
/// task body ran; a task cannot return it, so no finalize path can take a returned error for a stop.
pub const RESERVED_NON_TASK_CODES: [&str; 1] = ["WORKFLOW_STOPPED"];

// The text rule of a `retry_for` code. `CustomCode::parse` does not apply it.
mod code_text;

pub use code_text::{
    check_error_code_text, CodeTextRefusal, ErrorCodeText, ErrorCodeTextRefusal,
    ERROR_CODE_TEXT_MAX_BYTES, RESERVED_DECLARED_ERROR_CODES,
};

// The codes that a task declares and the `error_code` metric label.
mod declared;

pub use declared::{
    error_code_label, DeclaredCodeRefusal, DeclaredCodesRefused, DeclaredErrorCode,
    DeclaredErrorCodes, ErrorCodeLabel, UNDECLARED_LABEL,
};

/// An error code that task code chose.
///
/// Only [`CustomCode::parse`] builds one, so a custom code never has the name of a built-in code or of a reserved
/// code (Python `TaskError._validate_code`, `core/models/tasks.py:278-311`). A built-in code is carried
/// only by [`TaskErrorCode::BuiltIn`], so the `error_code` column, `retry_for` and the monitoring
/// families see one meaning for each code text.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CustomCode(String);

/// Why a text cannot be a custom error code.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CustomCodeRefused {
    /// The text is not an [`ErrorCodeText`]: it is empty, over 64 bytes, starts
    /// with no `A-Z`, or has a later byte outside `A-Z`, `0-9` and `_`.
    #[error("not an error code text: {0}")]
    Shape(#[from] ErrorCodeTextRefusal),
    /// The text is the name of a built-in code. Python: "is a reserved built-in error code"
    /// (`core/models/tasks.py:304-311`).
    #[error("'{0}' is a reserved built-in error code; pass the built-in code instead")]
    BuiltInName(BuiltInTaskCode),
    /// The text is a reserved name that is not a task code
    /// ([`RESERVED_NON_TASK_CODES`] or [`RESERVED_DECLARED_ERROR_CODES`]).
    #[error("'{0}' is a reserved error code name and is not a task code")]
    ReservedName(&'static str),
}

impl CustomCode {
    /// Build a custom code from its text. Refuses a text that is not an [`ErrorCodeText`], the name of a built-in
    /// code, and a reserved name.
    pub fn parse(text: impl Into<String>) -> Result<Self, CustomCodeRefused> {
        let text = text.into();
        ErrorCodeText::parse(&text)?;
        if let Some(builtin) = BuiltInTaskCode::parse(&text) {
            return Err(CustomCodeRefused::BuiltInName(builtin));
        }
        match RESERVED_NON_TASK_CODES
            .into_iter()
            .chain(RESERVED_DECLARED_ERROR_CODES)
            .find(|reserved| *reserved == text)
        {
            Some(reserved) => Err(CustomCodeRefused::ReservedName(reserved)),
            None => Ok(Self(text)),
        }
    }

    /// The code text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for CustomCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

// =============================================================================
// TaskErrorCode — either built-in or custom
// =============================================================================

/// Error code discriminator: either a built-in code (4 families) or a custom code.
///
/// Serialization (Python `TaskError._serialize_code`, `core/models/tasks.py:313-327`):
/// - Built-in: `{"__builtin_task_code__": "DATABASE_ERROR"}`
/// - Custom: `"MY_CUSTOM_ERROR"`
///
/// A read refuses `null`, a plain text that names a built-in or reserved code, an unknown built-in name, and a
/// tag object with any other key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskErrorCode {
    BuiltIn(BuiltInTaskCode),
    Custom(CustomCode),
}

impl std::fmt::Display for TaskErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BuiltIn(code) => write!(f, "{}", code),
            Self::Custom(code) => write!(f, "{}", code),
        }
    }
}

impl Serialize for TaskErrorCode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::BuiltIn(code) => code.serialize(serializer),
            Self::Custom(code) => serializer.serialize_str(code.as_str()),
        }
    }
}

impl<'de> Deserialize<'de> for TaskErrorCode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        match value {
            serde_json::Value::String(text) => CustomCode::parse(text)
                .map(Self::Custom)
                .map_err(D::Error::custom),
            serde_json::Value::Object(tag) => {
                serde_json::from_value::<BuiltInTaskCode>(serde_json::Value::Object(tag))
                    .map(Self::BuiltIn)
                    .map_err(D::Error::custom)
            }
            serde_json::Value::Null => Err(D::Error::custom("error_code must not be null")),
            serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::Array(_) => Err(D::Error::custom(
                "error_code must be a string or {\"__builtin_task_code__\": \"...\"}",
            )),
        }
    }
}

impl TaskErrorCode {
    /// Convert a closed 0.9.0 [`crate::catalog::BuiltInCode`] into a [`TaskErrorCode`]:
    /// always [`TaskErrorCode::BuiltIn`].
    pub fn from_built_in_code(code: crate::catalog::BuiltInCode) -> Self {
        Self::BuiltIn(BuiltInTaskCode::of_catalog_code(code))
    }

    /// Resolve this code into a closed 0.9.0 [`crate::catalog::BuiltInCode`]
    /// when its wire text matches one of the 25 built-in codes.
    pub fn as_built_in_code(&self) -> Option<crate::catalog::BuiltInCode> {
        match self {
            Self::BuiltIn(code) => crate::catalog::BuiltInCode::from_str_code(code.as_str()),
            Self::Custom(_) => None,
        }
    }

    /// Return the underlying [`CustomCode`] when this code is not a built-in code.
    pub fn as_custom_code(&self) -> Option<&CustomCode> {
        match self {
            Self::BuiltIn(_) => None,
            Self::Custom(c) => Some(c),
        }
    }
}

impl TaskError {
    /// Construct a [`TaskError`] from a closed 0.9.0 [`crate::catalog::BuiltInCode`].
    pub fn from_built_in_code(
        code: crate::catalog::BuiltInCode,
        message: impl Into<String>,
    ) -> Self {
        Self {
            exception: None,
            error_code: TaskErrorCode::from_built_in_code(code),
            data: None,
            message: Some(message.into()),
            kind: TaskErrorKind::Plain,
        }
    }

    /// Construct a [`TaskError`] from a validated [`CustomCode`].
    pub fn from_custom_code(code: CustomCode, message: impl Into<String>) -> Self {
        Self {
            exception: None,
            error_code: TaskErrorCode::Custom(code),
            data: None,
            message: Some(message.into()),
            kind: TaskErrorKind::Plain,
        }
    }

    /// Closed 0.9.0 [`crate::catalog::BuiltInCode`] of this error, if built-in.
    pub fn built_in_code(&self) -> Option<crate::catalog::BuiltInCode> {
        self.error_code.as_built_in_code()
    }

    /// Custom error code of this error, if custom (not a built-in code).
    pub fn custom_code(&self) -> Option<&CustomCode> {
        self.error_code.as_custom_code()
    }
}

impl From<BuiltInTaskCode> for TaskErrorCode {
    fn from(code: BuiltInTaskCode) -> Self {
        Self::BuiltIn(code)
    }
}
impl From<OperationalCode> for TaskErrorCode {
    fn from(code: OperationalCode) -> Self {
        Self::BuiltIn(code.into())
    }
}
impl From<ContractCode> for TaskErrorCode {
    fn from(code: ContractCode) -> Self {
        Self::BuiltIn(code.into())
    }
}
impl From<RetrievalCode> for TaskErrorCode {
    fn from(code: RetrievalCode) -> Self {
        Self::BuiltIn(code.into())
    }
}
impl From<OutcomeCode> for TaskErrorCode {
    fn from(code: OutcomeCode) -> Self {
        Self::BuiltIn(code.into())
    }
}
impl From<CustomCode> for TaskErrorCode {
    fn from(code: CustomCode) -> Self {
        Self::Custom(code)
    }
}

// =============================================================================
// The exception record
// =============================================================================

/// The stored form of an exception: Python's `ExceptionRecord`, five text keys
/// (`core/models/tasks.py:177-191`, written by `flatten_exception`, `core/codec/error_payload.py:96-118`).
/// A read refuses a missing key and any other key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExceptionRecord {
    /// The class name.
    #[serde(rename = "type")]
    pub type_name: String,
    /// The module of the class.
    pub module: String,
    /// The text of the exception.
    pub message: String,
    /// The repr of the exception.
    pub repr: String,
    /// The printed traceback.
    pub traceback: String,
}

// =============================================================================
// TaskError
// =============================================================================

/// The key of the replacement `data` of an error whose `data` cannot be stored (Python `reportable_error`,
/// `core/codec/typed.py:927`).
pub const DATA_REFUSED_KEY: &str = "data_refused";

const EXCEPTION_KEY: &str = "exception";
const ERROR_CODE_KEY: &str = "error_code";
const DATA_KEY: &str = "data";
const MESSAGE_KEY: &str = "message";
const SUB_WORKFLOW_ID_KEY: &str = "child_run_id";
const SUB_WORKFLOW_SUMMARY_KEY: &str = "child_run_summary";

/// The deepest `data` that an error stores. Python reads the whole error object as one typed value of at most
/// `MAX_TYPED_JSON_DEPTH` levels (`decode_task_error`, `core/codec/typed.py:632-680`), and the object is one of
/// those levels.
pub const ERROR_DATA_DEPTH_LIMIT: usize = MAX_VALUE_JSON_DEPTH - 1;

/// The deepest `output` that the summary of a sub-workflow error stores: the error object and the summary
/// object are two of the levels.
pub const SUMMARY_OUTPUT_DEPTH_LIMIT: usize = MAX_VALUE_JSON_DEPTH - 2;

/// Which class a stored error has (Python: `TaskError` or its subclass `SubWorkflowFailure`,
/// `core/models/tasks.py:352-367`). The stored object of a sub-workflow error has the two fields of
/// [`SubWorkflowFailure`] at its top level, next to the four keys of every error.
#[derive(Debug, Clone, PartialEq)]
pub enum TaskErrorKind {
    /// A plain `TaskError`.
    Plain,
    /// A failed child workflow (`SubWorkflowFailure`).
    SubWorkflow(Box<SubWorkflowFailure>),
}

/// The child workflow of a sub-workflow error.
#[derive(Debug, Clone, PartialEq)]
pub struct SubWorkflowFailure {
    /// ID of the failed child workflow.
    pub sub_workflow_id: uuid::Uuid,
    /// Summary of the child workflow's execution.
    pub sub_workflow_summary: SubWorkflowSummary,
}

impl SubWorkflowFailure {
    fn summary_without_output(&self) -> SubWorkflowSummary {
        SubWorkflowSummary {
            output: None,
            ..self.sub_workflow_summary.clone()
        }
    }
}

/// Error payload for a task result (Python `TaskError`, `core/models/tasks.py:214-350`).
///
/// Produced by task functions returning an error result, and by library runtime failures (execution,
/// serialization, etc.).
///
/// Stored form (Python `encode_task_error`, `core/codec/typed.py:1053-1075`): an object with the four keys
/// `exception`, `error_code`, `data` and `message` in this order, nulls kept, and for a sub-workflow error
/// `child_run_id` and `child_run_summary` after them. When the `data` (or the output of the summary)
/// breaks the rules of a user value (`crate::core::codec::user_value`), the error is stored with its code and
/// message kept and `data` = `{"data_refused": "<cause>"}`; a refused summary output is stored as `null`
/// (Python `reportable_error`, `core/codec/typed.py:885-934`). A read refuses an object with a missing or
/// `null` code, an unknown key, an exception record of another shape, or a `data` that breaks the rules.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskError {
    /// The flattened exception, when the library recorded one.
    pub exception: Option<Box<ExceptionRecord>>,

    /// Error code identifying the failure category. Required: the retry rule and outcome routing read it.
    pub error_code: TaskErrorCode,

    /// Error data, as the text it was written or stored with: an integer outside the `i64` and `u64` range
    /// keeps every digit.
    pub data: Option<JsonText>,

    /// Human-readable error message.
    pub message: Option<String>,

    /// The class of the error.
    pub kind: TaskErrorKind,
}

/// Why a stored error object does not read as a [`TaskError`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoredErrorRefused {
    /// The stored text breaks the strict read rule.
    #[error("a stored task error is not strict JSON: {0}")]
    NotJson(StrictJsonError),
    /// The stored error is not a JSON object.
    #[error("a stored task error must be a JSON object")]
    NotAnObject,
    /// The object has a key that the error class does not declare.
    #[error("unexpected key {0:?} in a stored task error")]
    UnknownKey(String),
    /// A required key is missing.
    #[error("a stored task error has no {0}")]
    MissingField(&'static str),
    /// A field does not read as its type.
    #[error("field {field} of a stored task error does not parse: {cause}")]
    FieldInvalid { field: &'static str, cause: String },
    /// A field breaks the rules of a user value.
    #[error("field {field} of a stored task error is refused: {refusal}")]
    UserValue {
        field: &'static str,
        refusal: UserValueRefused,
    },
}

impl TaskError {
    /// Create a TaskError with a built-in error code and message.
    pub fn built_in(code: impl Into<BuiltInTaskCode>, message: impl Into<String>) -> Self {
        Self {
            exception: None,
            error_code: TaskErrorCode::BuiltIn(code.into()),
            data: None,
            message: Some(message.into()),
            kind: TaskErrorKind::Plain,
        }
    }

    /// Create a TaskError with a custom error code and message.
    ///
    /// Refuses a code text that names a built-in code or a reserved code (Python refuses it at construction,
    /// `core/models/tasks.py:304-311`).
    pub fn custom(
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Result<Self, CustomCodeRefused> {
        Ok(Self {
            exception: None,
            error_code: TaskErrorCode::Custom(CustomCode::parse(code)?),
            data: None,
            message: Some(message.into()),
            kind: TaskErrorKind::Plain,
        })
    }

    /// The child workflow of a sub-workflow failure, or `None` for a plain error.
    pub fn sub_workflow_details(&self) -> Option<&SubWorkflowFailure> {
        match &self.kind {
            TaskErrorKind::Plain => None,
            TaskErrorKind::SubWorkflow(failure) => Some(failure),
        }
    }

    /// Why this error is not stored as it is, or `None`. The `data` is checked first, then the output of the
    /// sub-workflow summary. Pure.
    pub fn storage_refusal(&self) -> Option<UserValueRefused> {
        self.data_refusal()
            .or_else(|| self.summary_output_refusal())
    }

    fn data_refusal(&self) -> Option<UserValueRefused> {
        self.data
            .as_ref()
            .and_then(|data| check_user_value_text(data, ERROR_DATA_DEPTH_LIMIT).err())
    }

    fn summary_output_refusal(&self) -> Option<UserValueRefused> {
        match &self.kind {
            TaskErrorKind::Plain => None,
            TaskErrorKind::SubWorkflow(failure) => failure
                .sub_workflow_summary
                .output
                .as_ref()
                .and_then(|output| check_user_value_text(output, SUMMARY_OUTPUT_DEPTH_LIMIT).err()),
        }
    }

    /// Read a stored error object from its text (Python `loads_json`, then `decode_task_error`,
    /// `core/codec/typed.py:1078-1130`). The `data` and the output of a sub-workflow summary keep their stored
    /// text: no user value is read into a `serde_json::Value`.
    ///
    /// The object is a sub-workflow error when it has `child_run_id`; then both sub-workflow fields are
    /// required. `exception`, `data` and `message` may be missing or `null`. Pure.
    pub fn from_stored_text(text: &str) -> Result<Self, StoredErrorRefused> {
        check_json_text(text).map_err(StoredErrorRefused::NotJson)?;
        // The text is strict JSON, so it does not read as members only when it is not an object.
        let members =
            object_members(text).map_err(|_not_an_object| StoredErrorRefused::NotAnObject)?;
        let is_sub_workflow = members
            .iter()
            .any(|(key, _value)| key.as_str() == SUB_WORKFLOW_ID_KEY);
        if let Some((key, _value)) = members
            .iter()
            .find(|(key, _value)| !is_stored_error_key(key, is_sub_workflow))
        {
            return Err(StoredErrorRefused::UnknownKey(key.clone()));
        }
        let error_code: TaskErrorCode = required_field(&members, ERROR_CODE_KEY)?;
        let exception: Option<Box<ExceptionRecord>> = optional_field(&members, EXCEPTION_KEY)?;
        let message: Option<String> = optional_field(&members, MESSAGE_KEY)?;
        let data = stored_data(&members)?;
        let kind = match is_sub_workflow {
            false => TaskErrorKind::Plain,
            true => TaskErrorKind::SubWorkflow(Box::new(read_sub_workflow_failure(&members)?)),
        };
        Ok(Self {
            exception,
            error_code,
            data,
            message,
            kind,
        })
    }
}

#[cfg(test)]
impl TaskError {
    /// The `data` decoded as a JSON value, for a test that compares it with `serde_json::json!`.
    pub(crate) fn data_value(&self) -> Option<serde_json::Value> {
        self.data.as_ref().map(|data| {
            data.decode()
                .expect("the data of a task error decodes as a JSON value")
        })
    }
}

fn is_stored_error_key(key: &str, is_sub_workflow: bool) -> bool {
    match key {
        EXCEPTION_KEY | ERROR_CODE_KEY | DATA_KEY | MESSAGE_KEY => true,
        SUB_WORKFLOW_ID_KEY | SUB_WORKFLOW_SUMMARY_KEY => is_sub_workflow,
        _ => false,
    }
}

/// The text of the member `key` of a stored error, or `None` when it has no such member. Pure.
fn member<'a>(members: &[(String, &'a RawValue)], key: &str) -> Option<&'a RawValue> {
    members
        .iter()
        .find(|(name, _value)| name.as_str() == key)
        .map(|(_name, value)| *value)
}

/// A field that a stored error must have, decoded from its text. Pure.
fn required_field<T: DeserializeOwned>(
    members: &[(String, &RawValue)],
    field: &'static str,
) -> Result<T, StoredErrorRefused> {
    let text = member(members, field).ok_or(StoredErrorRefused::MissingField(field))?;
    decode_field(text, field)
}

/// A field that a stored error may leave out or set to `null`, decoded from its text. Pure.
fn optional_field<T: DeserializeOwned>(
    members: &[(String, &RawValue)],
    field: &'static str,
) -> Result<Option<T>, StoredErrorRefused> {
    match member(members, field) {
        None => Ok(None),
        Some(text) => decode_field::<Option<T>>(text, field),
    }
}

/// The value of one field from its text. Pure.
fn decode_field<T: DeserializeOwned>(
    text: &RawValue,
    field: &'static str,
) -> Result<T, StoredErrorRefused> {
    serde_json::from_str(text.get()).map_err(|error| StoredErrorRefused::FieldInvalid {
        field,
        cause: error.to_string(),
    })
}

/// The `data` of a stored error as its stored text, `None` when it is missing or `null`. It follows the rules of
/// a user value with [`ERROR_DATA_DEPTH_LIMIT`] levels. Pure.
fn stored_data(members: &[(String, &RawValue)]) -> Result<Option<JsonText>, StoredErrorRefused> {
    let data = match member(members, DATA_KEY) {
        None => return Ok(None),
        Some(text) if text.get() == "null" => return Ok(None),
        Some(text) => JsonText::of_checked_part(text),
    };
    check_user_value_text(&data, ERROR_DATA_DEPTH_LIMIT).map_err(|refusal| {
        StoredErrorRefused::UserValue {
            field: DATA_KEY,
            refusal,
        }
    })?;
    Ok(Some(data))
}

fn read_sub_workflow_failure(
    members: &[(String, &RawValue)],
) -> Result<SubWorkflowFailure, StoredErrorRefused> {
    let sub_workflow_id: uuid::Uuid = required_field(members, SUB_WORKFLOW_ID_KEY)?;
    let sub_workflow_summary: SubWorkflowSummary =
        required_field(members, SUB_WORKFLOW_SUMMARY_KEY)?;
    if let Some(output) = &sub_workflow_summary.output {
        check_user_value_text(output, SUMMARY_OUTPUT_DEPTH_LIMIT).map_err(|refusal| {
            StoredErrorRefused::UserValue {
                field: SUB_WORKFLOW_SUMMARY_KEY,
                refusal,
            }
        })?;
    }
    Ok(SubWorkflowFailure {
        sub_workflow_id,
        sub_workflow_summary,
    })
}

/// The `data` slot of a stored error.
enum StoredData<'a> {
    /// The error's own `data`, or `null`.
    Kept(Option<&'a JsonText>),
    /// `{"data_refused": <cause>}`.
    Refused(&'static str),
}

impl Serialize for StoredData<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Kept(data) => data.serialize(serializer),
            Self::Refused(cause) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry(DATA_REFUSED_KEY, cause)?;
                map.end()
            }
        }
    }
}

/// Writes the stored form (see [`TaskError`]). Never fails over `data`: a refused `data` is replaced, so the
/// code and the message are always stored.
impl Serialize for TaskError {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let data = match self.storage_refusal() {
            Some(refusal) => StoredData::Refused(refusal.stored_cause()),
            None => StoredData::Kept(self.data.as_ref()),
        };
        let key_count = match &self.kind {
            TaskErrorKind::Plain => 4,
            TaskErrorKind::SubWorkflow(_) => 6,
        };
        let mut map = serializer.serialize_map(Some(key_count))?;
        map.serialize_entry(EXCEPTION_KEY, &self.exception)?;
        map.serialize_entry(ERROR_CODE_KEY, &self.error_code)?;
        map.serialize_entry(DATA_KEY, &data)?;
        map.serialize_entry(MESSAGE_KEY, &self.message)?;
        if let TaskErrorKind::SubWorkflow(failure) = &self.kind {
            map.serialize_entry(SUB_WORKFLOW_ID_KEY, &failure.sub_workflow_id)?;
            match self.summary_output_refusal() {
                None => {
                    map.serialize_entry(SUB_WORKFLOW_SUMMARY_KEY, &failure.sub_workflow_summary)?;
                }
                Some(_) => map
                    .serialize_entry(SUB_WORKFLOW_SUMMARY_KEY, &failure.summary_without_output())?,
            }
        }
        map.end()
    }
}

/// Reads the stored form through [`TaskError::from_stored_text`]. The object is taken as raw text and read by
/// the core's strict reader, so its depth bound is the core's, not the caller's deserializer's, and the `data`
/// keeps its text.
impl<'de> Deserialize<'de> for TaskError {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        Self::from_stored_text(raw.get()).map_err(D::Error::custom)
    }
}

impl std::fmt::Display for TaskError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.message {
            Some(message) => write!(f, "[{}] {}", self.error_code, message),
            None => write!(f, "[{}]", self.error_code),
        }
    }
}

impl std::error::Error for TaskError {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::codec::JsonText;
    use crate::core::task::result::TaskResult;
    use crate::core::workflow::status::RunState;
    use serde_json::json;

    fn custom_code(text: &str) -> TaskErrorCode {
        TaskErrorCode::Custom(CustomCode::parse(text).unwrap())
    }

    /// The text of a JSON value, as the `data` of an error.
    fn text(value: &serde_json::Value) -> JsonText {
        JsonText::of(value).unwrap()
    }

    fn failed_summary() -> SubWorkflowSummary {
        SubWorkflowSummary {
            status: RunState::Failed,
            output: None,
            total_nodes: 3,
            completed_nodes: 1,
            failed_nodes: 1,
            skipped_nodes: 1,
            error_summary: Some("child task 'b' failed".to_owned()),
        }
    }

    fn sub_workflow_error(summary: SubWorkflowSummary) -> TaskError {
        TaskError {
            exception: None,
            error_code: OutcomeCode::ChildRunFailed.into(),
            data: None,
            message: Some("Subworkflow 00000000-0000-0000-0000-000000000000 failed".to_owned()),
            kind: TaskErrorKind::SubWorkflow(Box::new(SubWorkflowFailure {
                sub_workflow_id: uuid::Uuid::nil(),
                sub_workflow_summary: summary,
            })),
        }
    }

    /// A list with `depth` levels and a number inside.
    fn nested_list(depth: usize) -> serde_json::Value {
        let mut value = json!([1]);
        for _ in 1..depth {
            value = serde_json::Value::Array(vec![value]);
        }
        value
    }

    #[test]
    fn builtin_code_tagged_serde() {
        let code = BuiltInTaskCode::Operational(OperationalCode::DatabaseError);
        let json = serde_json::to_string(&code).unwrap();
        assert_eq!(json, r#"{"__builtin_task_code__":"DATABASE_ERROR"}"#);
        let back: BuiltInTaskCode = serde_json::from_str(&json).unwrap();
        assert_eq!(back, code);
    }

    /// Python `_scan_task_error_code`: the tag object has exactly one key.
    #[test]
    fn a_built_in_tag_with_another_key_is_refused() {
        for text in [
            r#"{"__builtin_task_code__":"DATABASE_ERROR","other":1}"#,
            r#"{"__builtin_task_code__":"DATABASE_ERROR","__h_x":1}"#,
            r#"{"__builtin_task_code__":"NOT_A_CODE"}"#,
            r#"{"code":"DATABASE_ERROR"}"#,
        ] {
            assert!(
                serde_json::from_str::<TaskErrorCode>(text).is_err(),
                "{text}"
            );
        }
    }

    #[test]
    fn task_error_code_builtin_serde() {
        let code = TaskErrorCode::BuiltIn(OperationalCode::WorkerCrashed.into());
        let json = serde_json::to_string(&code).unwrap();
        assert_eq!(json, r#"{"__builtin_task_code__":"WORKER_CRASHED"}"#);
        let back: TaskErrorCode = serde_json::from_str(&json).unwrap();
        assert_eq!(back, code);
    }

    #[test]
    fn task_error_code_custom_serde() {
        let code = custom_code("MY_ERROR");
        let json = serde_json::to_string(&code).unwrap();
        assert_eq!(json, "\"MY_ERROR\"");
        let back: TaskErrorCode = serde_json::from_str(&json).unwrap();
        assert_eq!(back, code);
    }

    /// Python `clients/python/tests/unit/test_error_code_families.py:200-216`: a custom code with a built-in name is refused at
    /// construction, also when the text is built at run time.
    #[test]
    fn a_custom_code_with_a_built_in_name_is_refused() {
        let dynamic = format!("{}_{}", "RUN", "EXPIRED");
        for text in [
            "RUN_EXPIRED",
            "DATABASE_ERROR",
            "RETURN_TYPE_MISMATCH",
            "RESULT_NOT_READY",
            "TASK_TIMEOUT",
            dynamic.as_str(),
        ] {
            let builtin = BuiltInTaskCode::parse(text).unwrap();
            assert_eq!(
                CustomCode::parse(text),
                Err(CustomCodeRefused::BuiltInName(builtin.clone()))
            );
            assert_eq!(
                TaskError::custom(text, "m").unwrap_err(),
                CustomCodeRefused::BuiltInName(builtin)
            );
            assert!(CustomCode::parse(text)
                .unwrap_err()
                .to_string()
                .contains("reserved built-in error code"));
        }
    }

    #[test]
    fn workflow_stopped_is_reserved_and_not_a_task_code() {
        assert_eq!(BuiltInTaskCode::parse("WORKFLOW_STOPPED"), None);
        assert_eq!(
            CustomCode::parse("WORKFLOW_STOPPED"),
            Err(CustomCodeRefused::ReservedName("WORKFLOW_STOPPED"))
        );
        assert!(serde_json::from_str::<TaskErrorCode>(r#""WORKFLOW_STOPPED""#).is_err());
        assert!(serde_json::from_str::<TaskErrorCode>(
            r#"{"__builtin_task_code__":"WORKFLOW_STOPPED"}"#
        )
        .is_err());
    }

    /// Python decode refuses a plain text with a built-in name and a null code.
    #[test]
    fn a_read_refuses_a_plain_built_in_name_and_null() {
        assert!(serde_json::from_str::<TaskErrorCode>(r#""TASK_TIMEOUT""#).is_err());
        assert!(serde_json::from_str::<TaskErrorCode>("null").is_err());
        assert!(serde_json::from_str::<TaskErrorCode>("7").is_err());
    }

    #[test]
    fn task_error_built_in_constructor() {
        let err = TaskError::built_in(RetrievalCode::WaitTimeout, "timed out");
        assert_eq!(
            err.error_code,
            TaskErrorCode::BuiltIn(BuiltInTaskCode::Retrieval(RetrievalCode::WaitTimeout))
        );
        assert_eq!(err.kind, TaskErrorKind::Plain);
    }

    #[test]
    fn task_error_custom_constructor() {
        let err = TaskError::custom("TOO_LARGE", "payload exceeds 10MB").unwrap();
        assert_eq!(err.error_code, custom_code("TOO_LARGE"));
    }

    /// A client call that builds a task error with a code that is not an error
    /// code text is refused with the shape refusal, and a stored error with
    /// such a code does not read.
    #[test]
    fn a_task_error_with_a_code_outside_the_error_code_text_is_refused() {
        let over_bound = "C".repeat(65);
        let cases = [
            ("", ErrorCodeTextRefusal::Empty),
            (
                over_bound.as_str(),
                ErrorCodeTextRefusal::OverBound { bytes: 65 },
            ),
            (
                "rate_limited",
                ErrorCodeTextRefusal::FirstCharacterNotLetter,
            ),
            (
                "RATE-LIMITED",
                ErrorCodeTextRefusal::OutsideCharacterSet { offset: 4 },
            ),
        ];
        for (code, refusal) in cases {
            assert_eq!(
                TaskError::custom(code, "m").unwrap_err(),
                CustomCodeRefused::Shape(refusal),
                "{code:?}"
            );
            let stored = format!(r#"{{"error_code":"{code}","message":"m"}}"#);
            assert!(
                serde_json::from_str::<TaskError>(&stored).is_err(),
                "{code:?}"
            );
        }
        assert!(TaskError::custom("C".repeat(64), "m").is_ok());
    }

    /// Python stores all four keys, nulls kept, in the field order of the model
    /// (`core/codec/typed.py:1053-1075`).
    #[test]
    fn the_stored_text_has_the_four_keys_with_nulls() {
        let err = TaskError::custom("RATE_LIMITED", "slow down").unwrap();
        assert_eq!(
            serde_json::to_string(&err).unwrap(),
            r#"{"exception":null,"error_code":"RATE_LIMITED","data":null,"message":"slow down"}"#
        );
        let builtin = TaskError {
            data: Some(text(&json!({"elapsed_ms": 5000}))),
            message: None,
            ..TaskError::built_in(RetrievalCode::WaitTimeout, "")
        };
        assert_eq!(
            serde_json::to_string(&builtin).unwrap(),
            r#"{"exception":null,"error_code":{"__builtin_task_code__":"WAIT_TIMEOUT"},"data":{"elapsed_ms":5000},"message":null}"#
        );
    }

    #[test]
    fn task_error_full_serde_round_trip() {
        let err = TaskError {
            exception: Some(Box::new(ExceptionRecord {
                type_name: "ValueError".to_owned(),
                module: "builtins".to_owned(),
                message: "boom".to_owned(),
                repr: "ValueError('boom')".to_owned(),
                traceback: "Traceback (most recent call last):\n".to_owned(),
            })),
            error_code: RetrievalCode::WaitTimeout.into(),
            data: Some(text(&json!({"elapsed_ms": 5000}))),
            message: Some("timeout".to_owned()),
            kind: TaskErrorKind::Plain,
        };
        let json = serde_json::to_string(&err).unwrap();
        assert!(json.starts_with(
            r#"{"exception":{"type":"ValueError","module":"builtins","message":"boom","repr":"ValueError('boom')","traceback":"#
        ));
        let back: TaskError = serde_json::from_str(&json).unwrap();
        assert_eq!(back, err);
    }

    /// Python's `exception`, `data` and `message` default to null; only `error_code` is required.
    #[test]
    fn a_read_takes_missing_optional_keys_as_null() {
        let err: TaskError = serde_json::from_str(r#"{"error_code":"X"}"#).unwrap();
        assert_eq!(err.error_code, custom_code("X"));
        assert_eq!(err.exception, None);
        assert_eq!(err.data, None);
        assert_eq!(err.message, None);
        assert_eq!(err.kind, TaskErrorKind::Plain);
    }

    /// Python `TaskError` (`extra='forbid'`, required `error_code`) refuses these objects.
    #[test]
    fn a_read_refuses_a_missing_code_and_unknown_keys() {
        for (text, refusal) in [
            (r#"{}"#, StoredErrorRefused::MissingField(ERROR_CODE_KEY)),
            (
                r#"{"message":"m"}"#,
                StoredErrorRefused::MissingField(ERROR_CODE_KEY),
            ),
            (
                r#"{"error_code":"X","extra":1}"#,
                StoredErrorRefused::UnknownKey("extra".to_owned()),
            ),
            (
                r#"{"error_code":"X","child_run_summary":null}"#,
                StoredErrorRefused::UnknownKey(SUB_WORKFLOW_SUMMARY_KEY.to_owned()),
            ),
            (
                r#"{"error_code":"X","child_run_id":"00000000-0000-0000-0000-000000000000"}"#,
                StoredErrorRefused::MissingField(SUB_WORKFLOW_SUMMARY_KEY),
            ),
        ] {
            assert_eq!(TaskError::from_stored_text(text), Err(refusal), "{text}");
        }
        for text in [
            r#"{"error_code":null}"#,
            r#"[]"#,
            r#"{"error_code":"X","exception":{"type":"E"}}"#,
            r#"{"error_code":"X","exception":{"type":"E","module":"m","message":"t","repr":"r","traceback":"","extra":1}}"#,
            r#"{"error_code":"X","exception":"text"}"#,
            r#"{"error_code":"X","message":7}"#,
        ] {
            assert!(serde_json::from_str::<TaskError>(text).is_err(), "{text}");
        }
    }

    /// A sub-workflow error takes the keys of a plain error and its two keys; any other key is refused.
    #[test]
    fn a_sub_workflow_error_refuses_an_unknown_key() {
        let text = concat!(
            r#"{"exception":null,"error_code":"X","data":null,"message":null,"#,
            r#""child_run_id":"00000000-0000-0000-0000-000000000000","#,
            r#""child_run_summary":{"status":"FAILED","output":null,"total_nodes":3,"completed_nodes":1,"#,
            r#""failed_nodes":1,"skipped_nodes":1,"error_summary":"child task 'b' failed"},"nope":1}"#,
        );
        assert_eq!(
            TaskError::from_stored_text(text),
            Err(StoredErrorRefused::UnknownKey("nope".to_owned())),
        );
    }

    /// The field names of the Python sub-workflow error are not stored keys of this one.
    #[test]
    fn the_field_names_of_a_sub_workflow_error_are_unknown_stored_keys() {
        for (text, key) in [
            (
                r#"{"error_code":"X","sub_workflow_id":"wf-child"}"#,
                "sub_workflow_id",
            ),
            (
                r#"{"error_code":"X","sub_workflow_summary":null}"#,
                "sub_workflow_summary",
            ),
        ] {
            assert_eq!(
                TaskError::from_stored_text(text),
                Err(StoredErrorRefused::UnknownKey(key.to_owned())),
                "{text}"
            );
        }
    }

    /// A key that is not valid text is a refusal of the text, and the refusal repeats no part of the key.
    #[test]
    fn a_key_with_a_lone_surrogate_is_refused_and_the_refusal_names_no_key() {
        let text = r#"{"error_code":"X","send-marker-7f3a\ud800":1}"#;
        let refusal = TaskError::from_stored_text(text).unwrap_err();
        assert!(
            matches!(refusal, StoredErrorRefused::NotJson(_)),
            "{refusal:?}"
        );
        assert!(
            !refusal.to_string().contains("send-marker-7f3a"),
            "{refusal}"
        );
        assert!(
            !format!("{refusal:?}").contains("send-marker-7f3a"),
            "{refusal:?}"
        );
    }

    /// `code` is not a key of a stored error: the key is `error_code`. Alone or beside it, `code` is refused.
    #[test]
    fn the_key_code_is_an_unknown_key_alone_and_beside_error_code() {
        for text in [
            r#"{"code":"MY_CODE","message":"m"}"#,
            r#"{"error_code":"MY_CODE","code":"MY_CODE","message":"m"}"#,
        ] {
            assert_eq!(
                TaskError::from_stored_text(text),
                Err(StoredErrorRefused::UnknownKey("code".to_owned())),
                "{text}"
            );
        }
    }

    /// Python `clients/python/tests/unit/test_strict_codec.py:650-680`: a `data` that cannot be stored keeps the code and the
    /// message; `data` becomes `{"data_refused": <cause>}`.
    #[test]
    fn a_refused_data_keeps_the_code_and_the_message() {
        for (data, cause) in [
            (json!({"__h_x": 1}), "StrictJsonError"),
            (
                json!({"a": [{"__builtin_task_code__": "X"}]}),
                "StrictJsonError",
            ),
            (json!({"__horsies_workflow_ctx__": {}}), "StrictJsonError"),
            (nested_list(MAX_VALUE_JSON_DEPTH), "ValueValidationError"),
            (nested_list(250), "ValueValidationError"),
        ] {
            let err = TaskError {
                data: Some(text(&data)),
                ..TaskError::custom("RATE_LIMITED", "m").unwrap()
            };
            let text = serde_json::to_string(&TaskResult::<serde_json::Value>::Err(err)).unwrap();
            let stored: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert_eq!(stored["err"]["data"], json!({ DATA_REFUSED_KEY: cause }));
            let read = serde_json::from_str::<TaskResult<serde_json::Value>>(&text)
                .unwrap()
                .unwrap_err();
            assert_eq!(read.error_code, custom_code("RATE_LIMITED"));
            assert_eq!(read.message.as_deref(), Some("m"));
        }
    }

    /// The error object is one of the `MAX_VALUE_JSON_DEPTH` levels, so `data` keeps 199.
    #[test]
    fn data_of_199_levels_is_kept() {
        let data = nested_list(ERROR_DATA_DEPTH_LIMIT);
        let err = TaskError {
            data: Some(text(&data)),
            ..TaskError::built_in(OperationalCode::DatabaseError, "m")
        };
        assert_eq!(err.storage_refusal(), None);
        let back: TaskError = serde_json::from_str(&serde_json::to_string(&err).unwrap()).unwrap();
        assert_eq!(back.data, Some(text(&data)));
    }

    #[test]
    fn good_data_is_unchanged() {
        for data in [
            json!({"a": 1.5}),
            json!("x"),
            json!([1, "y", null]),
            json!(5),
        ] {
            let err = TaskError {
                data: Some(text(&data)),
                ..TaskError::custom("RATE_LIMITED", "m").unwrap()
            };
            let back: TaskError =
                serde_json::from_str(&serde_json::to_string(&err).unwrap()).unwrap();
            assert_eq!(back.data, Some(text(&data)));
        }
    }

    /// A stored `data` outside the `i64` and `u64` range keeps its stored text through the read and the write,
    /// and decodes as `u128` or `i128`.
    #[test]
    fn data_outside_i64_and_u64_keeps_its_stored_text() {
        for data in [
            "340282366920938463463374607431768211455",
            r#"{"below": -9223372036854775809}"#,
        ] {
            let stored = format!(
                r#"{{"exception":null,"error_code":"RATE_LIMITED","data":{data},"message":"m"}}"#
            );
            let read = TaskError::from_stored_text(&stored).unwrap();
            assert_eq!(read.data.as_ref().map(JsonText::get), Some(data));
            assert_eq!(serde_json::to_string(&read).unwrap(), stored);
            let via_serde: TaskError = serde_json::from_str(&stored).unwrap();
            assert_eq!(via_serde, read);
        }
        let wide = TaskError::from_stored_text(
            r#"{"error_code":"X","data":340282366920938463463374607431768211455}"#,
        )
        .unwrap();
        assert_eq!(wide.data.unwrap().decode::<u128>().unwrap(), u128::MAX);
        let written = TaskError {
            data: Some(JsonText::of(&(i128::from(i64::MIN) - 1)).unwrap()),
            ..TaskError::custom("RATE_LIMITED", "m").unwrap()
        };
        let envelope =
            crate::core::codec::task_result_to_json_string(&TaskResult::<()>::Err(written))
                .unwrap();
        assert!(
            envelope.contains(r#""data":-9223372036854775809,"#),
            "{envelope}"
        );
    }

    /// Python decodes `data` with the reserved-key scan: a stored error with an engine key in `data` does not
    /// read.
    #[test]
    fn a_read_refuses_data_with_an_engine_key() {
        let text = r#"{"exception":null,"error_code":"X","data":{"__h_task_result__":true},"message":null}"#;
        assert!(serde_json::from_str::<TaskError>(text).is_err());
    }

    /// The two fields of a sub-workflow error are top-level keys of the stored error, `child_run_id` and
    /// `child_run_summary`, after the four keys (Python `SubWorkflowFailure`, `core/models/tasks.py:352-367`).
    #[test]
    fn a_sub_workflow_error_stores_its_fields_at_the_top_level() {
        let err = sub_workflow_error(failed_summary());
        let text = serde_json::to_string(&err).unwrap();
        assert_eq!(
            text,
            concat!(
                r#"{"exception":null,"error_code":{"__builtin_task_code__":"CHILD_RUN_FAILED"},"data":null,"#,
                r#""message":"Subworkflow 00000000-0000-0000-0000-000000000000 failed","#,
                r#""child_run_id":"00000000-0000-0000-0000-000000000000","#,
                r#""child_run_summary":{"status":"FAILED","output":null,"total_nodes":3,"completed_nodes":1,"#,
                r#""failed_nodes":1,"skipped_nodes":1,"error_summary":"child task 'b' failed"}}"#,
            )
        );
        let back: TaskError = serde_json::from_str(&text).unwrap();
        assert_eq!(back, err);
        let details = back.sub_workflow_details().expect("a sub-workflow error");
        assert_eq!(details.sub_workflow_id, uuid::Uuid::nil());
        assert_eq!(details.sub_workflow_summary.failed_nodes, 1);
    }

    #[test]
    fn sub_workflow_details_survive_the_result_envelope() {
        let err = sub_workflow_error(failed_summary());
        let json = serde_json::to_string(&TaskResult::<serde_json::Value>::Err(err)).unwrap();
        let decoded: TaskResult<serde_json::Value> = serde_json::from_str(&json).unwrap();
        let recovered = decoded.unwrap_err();
        let details = recovered.sub_workflow_details().unwrap();
        assert_eq!(details.sub_workflow_summary.completed_nodes, 1);
    }

    /// A summary output outside the `i64` and `u64` range is written with its text.
    #[test]
    fn a_summary_output_is_written_as_its_text() {
        for output in [
            "340282366920938463463374607431768211455",
            "-9223372036854775809",
        ] {
            let summary = SubWorkflowSummary {
                output: Some(JsonText::parse(output).unwrap()),
                ..failed_summary()
            };
            let text = serde_json::to_string(&sub_workflow_error(summary)).unwrap();
            assert!(text.contains(&format!(r#""output":{output},"#)), "{text}");
        }
    }

    #[test]
    fn sub_workflow_details_none_for_plain_error() {
        let err = TaskError::custom("SOME_OTHER_ERROR", "nope").unwrap();
        assert!(err.sub_workflow_details().is_none());
        let bare = TaskError::built_in(OutcomeCode::ChildRunFailed, "no child");
        assert!(bare.sub_workflow_details().is_none());
    }

    /// Python `_repaired_subworkflow_error`: a summary output that cannot be stored is stored as null, the class
    /// and the code are kept, and `data` names the cause.
    #[test]
    fn a_refused_summary_output_is_stored_as_null() {
        let summary = SubWorkflowSummary {
            output: Some(JsonText::parse(r#"{"__h_task_result__": true}"#).unwrap()),
            ..failed_summary()
        };
        let err = sub_workflow_error(summary);
        let stored: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&err).unwrap()).unwrap();
        assert_eq!(
            stored["child_run_summary"]["output"],
            serde_json::Value::Null
        );
        assert_eq!(
            stored["data"],
            json!({ DATA_REFUSED_KEY: "StrictJsonError" })
        );
        let back = TaskError::from_stored_text(&stored.to_string()).unwrap();
        assert_eq!(
            back.error_code,
            TaskErrorCode::from(OutcomeCode::ChildRunFailed)
        );
        assert!(back.sub_workflow_details().is_some());
    }

    #[test]
    fn all_operational_codes_round_trip() {
        for code in OperationalCode::ALL {
            let builtin = BuiltInTaskCode::Operational(code);
            let json = serde_json::to_string(&builtin).unwrap();
            let back: BuiltInTaskCode = serde_json::from_str(&json).unwrap();
            assert_eq!(back, builtin);
        }
    }

    /// Python `OperationalCode` names the two codes of a blocked event
    /// loop this way.
    #[test]
    fn the_blocked_loop_codes_have_python_names() {
        assert_eq!(
            serde_json::to_string(&OperationalCode::TaskBlockedLoop).unwrap(),
            "\"TASK_BLOCKED_LOOP\""
        );
        assert_eq!(
            serde_json::to_string(&OperationalCode::NeighbourBlockedLoop).unwrap(),
            "\"NEIGHBOUR_BLOCKED_LOOP\""
        );
    }

    #[test]
    fn all_outcome_codes_round_trip() {
        for code in OutcomeCode::ALL {
            let builtin = BuiltInTaskCode::Outcome(code);
            let json = serde_json::to_string(&builtin).unwrap();
            let back: BuiltInTaskCode = serde_json::from_str(&json).unwrap();
            assert_eq!(back, builtin);
        }
    }

    #[test]
    fn task_timeout_code_string_value() {
        assert_eq!(
            BuiltInTaskCode::Outcome(OutcomeCode::TaskTimeout).as_str(),
            "TASK_TIMEOUT"
        );
        assert_eq!(
            BuiltInTaskCode::parse("TASK_TIMEOUT"),
            Some(BuiltInTaskCode::Outcome(OutcomeCode::TaskTimeout))
        );
    }

    #[test]
    fn builtin_from_str_known() {
        assert!(BuiltInTaskCode::parse("DATABASE_ERROR").is_some());
        assert!(BuiltInTaskCode::parse("WAIT_TIMEOUT").is_some());
        assert!(BuiltInTaskCode::parse("TASK_CANCELLED").is_some());
        assert!(BuiltInTaskCode::parse("NO_TYPE_AVAILABLE").is_some());
        assert!(BuiltInTaskCode::parse("WAIT_INSIDE_TASK").is_some());
        assert!(BuiltInTaskCode::parse("UNKNOWN_CUSTOM_CODE").is_some());
        assert!(BuiltInTaskCode::parse("NEIGHBOUR_BLOCKED_LOOP").is_some());
        assert!(BuiltInTaskCode::parse("RETURN_TYPE_MISMATCH").is_some());
    }

    #[test]
    fn builtin_from_str_unknown() {
        assert!(BuiltInTaskCode::parse("NOT_A_CODE").is_none());
        assert!(BuiltInTaskCode::parse("my_user_code").is_none());
    }

    #[test]
    fn names_that_python_does_not_have_are_not_built_in() {
        // The core's former names and members; Python's catalogs
        // (`clients/python/horsies/core/models/tasks.py`) hold none of them.
        for text in [
            "UNHANDLED_ERROR",
            "TASK_ERROR",
            "ARGUMENT_TYPE_MISMATCH",
            "SEND_SUPPRESSED",
        ] {
            assert!(BuiltInTaskCode::parse(text).is_none(), "{text}");
            assert!(CustomCode::parse(text).is_ok(), "{text}");
        }
    }

    /// Every name of the catalog is one built-in code: reserved from user
    /// codes, parsed from a stored tag, and written as a built-in code.
    #[test]
    fn every_catalog_code_name_is_one_built_in_code() {
        use crate::catalog::BuiltInCode;
        for code in BuiltInCode::ALL {
            let text = code.as_str();
            let built_in = BuiltInTaskCode::parse(text).expect(text);
            assert_eq!(built_in.as_str(), text);
            assert_eq!(built_in, BuiltInTaskCode::of_catalog_code(code), "{text}");
            assert_eq!(
                CustomCode::parse(text),
                Err(CustomCodeRefused::BuiltInName(built_in.clone())),
                "{text}"
            );
            let written = TaskErrorCode::from_built_in_code(code);
            assert_eq!(written, TaskErrorCode::BuiltIn(built_in), "{text}");
            assert_eq!(written.as_built_in_code(), Some(code), "{text}");
            assert_eq!(written.as_custom_code(), None, "{text}");
            let stored = serde_json::to_string(&written).unwrap();
            assert_eq!(
                serde_json::from_str::<TaskErrorCode>(&stored).unwrap(),
                written
            );
            assert!(
                serde_json::from_str::<TaskErrorCode>(&format!("\"{text}\"")).is_err(),
                "a plain text that names {text} is refused"
            );
        }
    }

    #[test]
    fn python_s_added_members_are_built_in_names() {
        for text in [
            "UNHANDLED_EXCEPTION",
            "TASK_EXCEPTION",
            "TASK_BLOCKED_LOOP",
            "NEIGHBOUR_BLOCKED_LOOP",
            "NO_TYPE_AVAILABLE",
            "ASYNC_CONTEXT",
            "WAIT_INSIDE_TASK",
            "UNKNOWN_CUSTOM_CODE",
        ] {
            assert!(BuiltInTaskCode::parse(text).is_some(), "{text}");
            assert!(
                matches!(
                    CustomCode::parse(text),
                    Err(CustomCodeRefused::BuiltInName(_))
                ),
                "{text}"
            );
        }
    }

    #[test]
    fn display_codes_and_errors() {
        assert_eq!(
            BuiltInTaskCode::Operational(OperationalCode::DatabaseError).to_string(),
            "DATABASE_ERROR",
        );
        assert_eq!(custom_code("CUSTOM").to_string(), "CUSTOM");
        assert_eq!(
            TaskError::custom("CUSTOM", "went wrong")
                .unwrap()
                .to_string(),
            "[CUSTOM] went wrong"
        );
        let no_message = TaskError {
            message: None,
            ..TaskError::built_in(OperationalCode::DatabaseError, "")
        };
        assert_eq!(no_message.to_string(), "[DATABASE_ERROR]");
    }

    /// Each family states its own transience: a database error and every
    /// retrieval error are transient; no other operational, contract or outcome
    /// code, no catalog-only code and no custom code is.
    #[test]
    fn a_task_error_is_transient_by_the_answer_of_its_family() {
        let transient: Vec<&str> = OperationalCode::ALL
            .iter()
            .filter(|code| code.is_transient())
            .map(OperationalCode::wire_value)
            .collect();
        assert_eq!(transient, vec!["DATABASE_ERROR"]);
        assert!(RetrievalCode::ALL.iter().all(RetrievalCode::is_transient));
        assert!(!ContractCode::ALL.iter().any(ContractCode::is_transient));
        assert!(!OutcomeCode::ALL.iter().any(OutcomeCode::is_transient));
        let catalog_only = BuiltInTaskCode::parse("STEP_INPUT_REFUSED").expect("a built-in code");
        assert!(!catalog_only.is_transient());
        assert!(!TaskError::custom("MY_CODE", "x")
            .expect("a custom code")
            .is_transient());
    }
}
