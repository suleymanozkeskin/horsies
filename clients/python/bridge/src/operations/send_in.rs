//! The send of a task in the caller's transaction, and the answer of a
//! command, over the core's steps (`horsies_core::core::task::send_in`,
//! `PostgresBroker::{send_in_installation, send_in_failure,
//! task_send_command_result}`).
//!
//! The core checks the send, reads the installation id on the app's handle
//! and builds the one statement (`SendInPrepared`). The Python caller runs
//! the statement on its own connection, in its own transaction, and passes
//! the row back (`decode_send_in`) or the driver's SQLSTATE of a failed
//! statement (`CoreHandle.send_in_failure`). Nothing here commits.
//!
//! A statement that found another installation id (`SendInOtherInstallation`)
//! wrote nothing. The caller then asks the handle to read its own id again
//! (`CoreHandle.recheck_send_in`, `PostgresBroker::recheck_installation`):
//! when the handle's database holds the found id, the answer is the same send
//! on that id (`SendInPrepared`), which the caller runs once more in the same
//! transaction.
//!
//! Every failure record carries the core's text of the error (`message`),
//! the state of the caller's transaction after it (`transaction_after`, a
//! `CallerTransactionAfter` text) and its retry rule (`retry`, a
//! `SendInRetry` text), as the core decides them
//! (`TaskSendInError::transaction_after`, `TaskSendInError::retry`). A
//! read error carries its retry rule in the same catalog
//! (`CommandReadError::retry`).

use std::fmt;

use horsies_core::catalog::CodeEnum;
use horsies_core::{
    classify_send_in_failure, AppDatabaseLocation, AppDatabases, BrokerError,
    CallerTransactionAfter, CommandId, CommandIdInvalid, CommandReadError, CommandReadHandleError,
    CommandResult, DeclaredAppDatabase, FoundInstallation, InstallationId, InstallationRecheck,
    LineAdvanceSeen, LineStage, NotYetAdvancedRecord, ReleaseLineMigrationFailed, SendInFailure,
    SendInHandleError, SendInRefusal, SendInRetry, SendInStatement, SendKind, SqlStateCode,
    SqlStateOf, TaskSendApplied, TaskSendInError, TaskSendRefused, RELEASE_LINE,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use pyo3::IntoPyObjectExt;
use uuid::Uuid;

use super::enqueue::{checked_send, refusal_failure, EnqueueCommand};
use super::rerun::{caller_row, pure_call_allowed, PreparedStatementRecord};
use crate::handle::BrokerConnection;
use crate::records::BrokerFailure;

/// One app database that the handle's manifest declares, as the send in the
/// caller's transaction names it in its errors. Built only by
/// `CoreHandle.app_database`.
#[pyclass(module = "horsies._core", name = "DeclaredAppDatabase", frozen)]
#[derive(Clone, Debug)]
pub struct DeclaredAppDatabaseRecord {
    declared: DeclaredAppDatabase,
}

impl DeclaredAppDatabaseRecord {
    /// The declared app database.
    pub fn declared(&self) -> DeclaredAppDatabase {
        self.declared.clone()
    }
}

#[pymethods]
impl DeclaredAppDatabaseRecord {
    /// The name of the app database.
    #[getter]
    fn name(&self) -> &str {
        self.declared.name().as_str()
    }
}

/// The manifest of the handle declares no app database `database`;
/// `declared` holds the names that it declares, in name order.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct AppDatabaseNotDeclaredRecord {
    pub database: String,
    pub declared: Vec<String>,
}

/// The app database `name` of the manifest of `connection`. Pure: reads the
/// manifest, connects nothing.
pub fn app_database_record(connection: &BrokerConnection, name: &str) -> AppDatabaseAnswer {
    match connection.lazy_handle().app_database(name) {
        Ok(declared) => AppDatabaseAnswer::Declared(DeclaredAppDatabaseRecord { declared }),
        Err(not_declared) => AppDatabaseAnswer::NotDeclared(AppDatabaseNotDeclaredRecord {
            database: not_declared.database,
            declared: not_declared
                .declared
                .iter()
                .map(|name| name.as_str().to_owned())
                .collect(),
        }),
    }
}

/// The answer of `CoreHandle.app_database`.
pub enum AppDatabaseAnswer {
    Declared(DeclaredAppDatabaseRecord),
    NotDeclared(AppDatabaseNotDeclaredRecord),
}

impl<'py> IntoPyObject<'py> for AppDatabaseAnswer {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Declared(record) => record.into_bound_py_any(py),
            Self::NotDeclared(record) => record.into_bound_py_any(py),
        }
    }
}

/// The statement of one checked send, for the caller's connection, with
/// the command id that it carries (the id of the task that it creates).
/// It keeps the checked command, so the recheck after an installation
/// reset builds the same send on the new id.
#[pyclass(module = "horsies._core", frozen)]
pub struct SendInPrepared {
    prepared: SendInStatement,
    command: std::sync::Arc<EnqueueCommand>,
}

#[pymethods]
impl SendInPrepared {
    /// The statement that the caller's connection runs.
    #[getter]
    fn statement(&self) -> PreparedStatementRecord {
        PreparedStatementRecord {
            statement: self.prepared.statement().clone(),
        }
    }

    /// The command id: a UUIDv7, the id of the task that the send creates.
    #[getter]
    fn command_id(&self) -> Uuid {
        self.prepared.command_id().as_uuid()
    }
}

impl SendInPrepared {
    /// The checked command of the send.
    pub fn command(&self) -> std::sync::Arc<EnqueueCommand> {
        std::sync::Arc::clone(&self.command)
    }
}

/// The app's handle could not give what the send needs: the schema install,
/// the client family check or the installation id (also its second read
/// after a statement found another id). Nothing was written in the caller's
/// transaction. `retry` is the core's rule (`WHEN_CAUSE_CLEARS` or `NEVER`).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInHandleFailed {
    pub message: String,
    pub retry: &'static str,
}

/// What `CoreHandle.prepare_send_in` gives.
pub enum SendInPrepareOutcome {
    Prepared(SendInPrepared),
    /// The core's check refused the send before any statement: the broker
    /// catalog's class, as an enqueue refusal has it.
    CheckRefused(BrokerFailure),
    HandleFailed(SendInHandleFailed),
}

impl<'py> IntoPyObject<'py> for SendInPrepareOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Prepared(record) => record.into_bound_py_any(py),
            Self::CheckRefused(failure) => failure.into_pyobject(py),
            Self::HandleFailed(record) => record.into_bound_py_any(py),
        }
    }
}

/// The driver error of a statement that the Python caller ran. The bridge
/// holds no driver error: the caller keeps the exception, and names it in
/// its own error.
#[derive(Clone, Copy, Debug)]
pub struct CallerDriverError;

impl fmt::Display for CallerDriverError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the error that the caller's driver raised")
    }
}

/// A send error of the core, as the bridge converts it.
pub type BridgeSendInError = TaskSendInError<CallerDriverError>;

/// The record of a failure of the app's handle: the core's text and retry
/// rule of `TaskSendInError::HandleConnectFailed`. Pure.
fn handle_failed(error: SendInHandleError) -> SendInHandleFailed {
    let error = BridgeSendInError::HandleConnectFailed(error);
    SendInHandleFailed {
        message: error.to_string(),
        retry: error.retry().wire_value(),
    }
}

/// The command id of a send in the caller's transaction: the task id of
/// `command`, which the client minted. Pure.
///
/// Errors: `PyValueError` for a command whose send kind is `REPEAT`, or
/// whose task id is not a UUIDv7: a defect of the client, which builds the
/// first send of a minted id.
pub fn first_send_command_id(command: &EnqueueCommand) -> PyResult<CommandId> {
    match command.send_kind() {
        SendKind::First => command_id_of(command.task_id()),
        SendKind::Repeat => Err(PyValueError::new_err(
            "a send in the caller's transaction is the first send of its command id",
        )),
    }
}

/// Check the send of `command`, read the installation id on the app's
/// handle (installing the schema first, by the handle's schema mode), and
/// build the statement. `command_id` is the task id of `command`
/// (`first_send_command_id`). Writes only what the schema install writes,
/// on the handle's own connections; never in the caller's transaction.
///
/// Panics: when the statement refuses `command_id`, which
/// `first_send_command_id` proved a UUIDv7: a defect of this bridge.
pub async fn prepare_send_in_operation(
    connection: BrokerConnection,
    command: std::sync::Arc<EnqueueCommand>,
    command_id: CommandId,
) -> SendInPrepareOutcome {
    let send = match checked_send(&command, connection.retain_rerun_input_default()) {
        Ok(send) => send,
        Err(error) => {
            return SendInPrepareOutcome::CheckRefused(refusal_failure(command.task_name(), error))
        }
    };
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            return SendInPrepareOutcome::HandleFailed(handle_failed(SendInHandleError::Connect(
                error,
            )))
        }
    };
    let installation = match broker.send_in_installation().await {
        Ok(installation) => installation,
        Err(error) => return SendInPrepareOutcome::HandleFailed(handle_failed(error)),
    };
    let prepared = send
        .send_in_statement(installation)
        .unwrap_or_else(|invalid| panic!("the command id {command_id} is refused: {invalid}"));
    SendInPrepareOutcome::Prepared(SendInPrepared { prepared, command })
}

/// The handle's own database does not hold the installation id that the
/// statement found: the refusal of the statement (`SendInOtherInstallation`)
/// stands, and the handle keeps its id.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct SendInRefusalStands;

/// What `CoreHandle.recheck_send_in` gives.
pub enum SendInRecheckOutcome {
    /// The handle's database holds the found id (an installation reset
    /// after the handle read its id), and the handle keeps it now: the same
    /// send on that id, to run once more in the caller's transaction.
    SendAgain(SendInPrepared),
    RefusalStands(SendInRefusalStands),
    /// The handle could not be opened, or its second read of the id
    /// failed. The first statement wrote nothing.
    HandleFailed(SendInHandleFailed),
}

impl<'py> IntoPyObject<'py> for SendInRecheckOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::SendAgain(record) => record.into_bound_py_any(py),
            Self::RefusalStands(record) => record.into_bound_py_any(py),
            Self::HandleFailed(record) => record.into_bound_py_any(py),
        }
    }
}

/// The installation that a statement found, from the record's `found`
/// (`None`: the database holds no installation row). Pure.
pub fn found_installation(found: Option<Uuid>) -> FoundInstallation {
    match found {
        Some(id) => FoundInstallation::Recorded(InstallationId::from_uuid(id)),
        None => FoundInstallation::NotRecorded,
    }
}

/// After the statement of the send `command` found the installation
/// `found`, read the handle's own id again
/// (`PostgresBroker::recheck_installation`). Reads only; writes nothing in
/// the caller's transaction.
///
/// Panics: when the check of `command` refuses it, or the statement refuses
/// its command id: the prepare of the same send passed both, so a refusal is
/// a defect of this bridge.
pub async fn recheck_send_in_operation(
    connection: BrokerConnection,
    command: std::sync::Arc<EnqueueCommand>,
    found: FoundInstallation,
) -> SendInRecheckOutcome {
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            return SendInRecheckOutcome::HandleFailed(handle_failed(SendInHandleError::Connect(
                error,
            )))
        }
    };
    let current = match broker.recheck_installation(found).await {
        Ok(InstallationRecheck::Reset { current }) => current,
        Ok(InstallationRecheck::Differs) => {
            return SendInRecheckOutcome::RefusalStands(SendInRefusalStands)
        }
        Err(failure) => {
            return SendInRecheckOutcome::HandleFailed(handle_failed(
                SendInHandleError::InstallationRead(failure),
            ))
        }
    };
    let send =
        checked_send(&command, connection.retain_rerun_input_default()).unwrap_or_else(|error| {
            panic!("the prepare checked this send, and now it is refused: {error}")
        });
    let prepared = send.send_in_statement(current).unwrap_or_else(|invalid| {
        panic!("the prepare built this command id, and now it is refused: {invalid}")
    });
    SendInRecheckOutcome::SendAgain(SendInPrepared { prepared, command })
}

/// What `CoreHandle.send_in_line_record` gives.
pub enum SendInLineRecordOutcome {
    /// No failed migration of the advance is on record, or the read of the
    /// record failed: the refusal as not yet advanced stands.
    RefusalStands(SendInLineNotYetAdvanced),
    /// The stored line records a migration of the advance that failed for
    /// good.
    MigrationFailed(SendInLineMigrationFailed),
}

impl<'py> IntoPyObject<'py> for SendInLineRecordOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::RefusalStands(record) => record.into_bound_py_any(py),
            Self::MigrationFailed(record) => record.into_bound_py_any(py),
        }
    }
}

/// After the statement of a send answered `record`, the refusal as not yet
/// advanced, read the failure record of the advance on the app's handle
/// (`PostgresBroker::not_yet_advanced_record`). Reads only; writes nothing in
/// the caller's transaction. A failed read gives the refusal back.
pub async fn send_in_line_record_operation(
    connection: BrokerConnection,
    record: SendInLineNotYetAdvanced,
) -> SendInLineRecordOutcome {
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            tracing::warn!(
                error = %error,
                "the failure record of the advance was not read: the broker could not connect; \
                 the refusal as not yet advanced stands"
            );
            return SendInLineRecordOutcome::RefusalStands(record);
        }
    };
    match broker
        .not_yet_advanced_record(record.stage, RELEASE_LINE)
        .await
    {
        NotYetAdvancedRecord::RefusalStands => SendInLineRecordOutcome::RefusalStands(record),
        NotYetAdvancedRecord::MigrationFailed(failed) => {
            match error_record(TaskSendInError::ReleaseLineMigrationFailed { failed }) {
                SendInErrorRecord::LineMigrationFailed(failed_record) => {
                    SendInLineRecordOutcome::MigrationFailed(failed_record)
                }
                other => panic!(
                    "the error record of a failed migration is another record: {:?}",
                    std::mem::discriminant(&other)
                ),
            }
        }
    }
}

/// The send is queued: its command id. The caller's commit makes it final.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInQueued {
    pub command_id: Uuid,
}

/// The statement refused the command `command_id`: the idempotency key
/// holds `holder_task_id` with another command. It wrote only its answer.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInKeyConflict {
    pub command_id: Uuid,
    pub holder_task_id: Uuid,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The statement refused the command `command_id`: the database has no
/// retention class `class_key`. It wrote nothing.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInClassNotRegistered {
    pub command_id: Uuid,
    pub class_key: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The database admits a newer release line than this build's
/// (`own_line`); `stored` is the stored line as text.
/// `missing_function_sql_state` is `None` when the write fence of the
/// statement answered (nothing written, the transaction usable), else the
/// SQLSTATE of the missing function or table after which the line was read
/// (the transaction aborted).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInLineNewer {
    pub stored: String,
    pub own_line: u16,
    pub missing_function_sql_state: Option<String>,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// An advance away from this build's release line (`own_line`) runs;
/// `to_line` is the line of the advance. `missing_function_sql_state` is as
/// in [`SendInLineNewer`].
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInLineSuperseded {
    pub own_line: u16,
    pub to_line: u16,
    pub missing_function_sql_state: Option<String>,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The database does not admit this build's release line (`own_line`)
/// yet; `stored` is the stored line as text. Nothing written. `stage` is
/// the stored line as the core types it; it has no Python attribute, and
/// `CoreHandle.send_in_line_record` reads it.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct SendInLineNotYetAdvanced {
    #[pyo3(get)]
    pub stored: String,
    #[pyo3(get)]
    pub own_line: u16,
    #[pyo3(get)]
    pub message: String,
    #[pyo3(get)]
    pub transaction_after: &'static str,
    #[pyo3(get)]
    pub retry: &'static str,
    pub stage: LineStage,
}

/// The advance to this build's release line (`to_line`, from `from_line`)
/// stopped: the stored line records a migration of it that failed for
/// good. The server refused schema migration `version` with the SQLSTATE
/// `sqlstate` and the text `failure`; `failed_at` is the time of the record,
/// in UTC, as text. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInLineMigrationFailed {
    pub from_line: u16,
    pub to_line: u16,
    pub own_line: u16,
    pub version: i64,
    pub sqlstate: String,
    pub failure: String,
    pub failed_at: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The statement ran on a horsies database of another installation than
/// the app's handle (`expected`). `found` is the installation id that the
/// database holds, or `None` when it holds no installation row. Nothing
/// written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInOtherInstallation {
    pub database: String,
    pub expected: Uuid,
    pub found: Option<Uuid>,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The database of the caller's transaction has no horsies schema, an
/// older one, or `search_path` does not reach it (`sql_state`, `42883` or
/// `42P01`). The server aborted the transaction.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInSchemaMissing {
    pub database: String,
    pub sql_state: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The statement met a missing function or table (`sql_state`), and the
/// read of the stored line on the app's handle failed (`message` names the
/// cause). The server aborted the transaction.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInLineNotRead {
    pub database: String,
    pub sql_state: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The caller's driver failed the statement. `sql_state_kind` is
/// `DATABASE` (the server's SQLSTATE, the text the caller passed),
/// `DATABASE_CODE_MALFORMED` (a code that is not five ASCII digits or
/// uppercase letters), `CONNECTION_LOST` (no SQLSTATE, and the driver
/// reports its connection gone) or `NOT_A_DATABASE_ERROR` (no SQLSTATE).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInStatementFailed {
    pub database: String,
    pub sql_state_kind: &'static str,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The row does not fit the statement (`detail`): a defect of the reader
/// of the row, or of the statement. The statement may have written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct SendInRowRefused {
    pub database: String,
    pub detail: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The SQLSTATE of the missing function or table after which the stored
/// line was read, or `None` when the write fence of the statement answered.
/// Pure.
pub fn missing_function_sql_state(seen: LineAdvanceSeen) -> Option<String> {
    match seen {
        LineAdvanceSeen::FenceAnswered => None,
        LineAdvanceSeen::MissingFunction { sql_state } => Some(sql_state.as_str().to_owned()),
    }
}

/// A failure of the send in the caller's transaction that the core names.
pub enum SendInErrorRecord {
    KeyConflict(SendInKeyConflict),
    ClassNotRegistered(SendInClassNotRegistered),
    LineNewer(SendInLineNewer),
    LineSuperseded(SendInLineSuperseded),
    LineNotYetAdvanced(SendInLineNotYetAdvanced),
    LineMigrationFailed(SendInLineMigrationFailed),
    OtherInstallation(SendInOtherInstallation),
    SchemaMissing(SendInSchemaMissing),
    LineNotRead(SendInLineNotRead),
    StatementFailed(SendInStatementFailed),
    RowRefused(SendInRowRefused),
}

impl<'py> IntoPyObject<'py> for SendInErrorRecord {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::KeyConflict(record) => record.into_bound_py_any(py),
            Self::ClassNotRegistered(record) => record.into_bound_py_any(py),
            Self::LineNewer(record) => record.into_bound_py_any(py),
            Self::LineSuperseded(record) => record.into_bound_py_any(py),
            Self::LineNotYetAdvanced(record) => record.into_bound_py_any(py),
            Self::LineMigrationFailed(record) => record.into_bound_py_any(py),
            Self::OtherInstallation(record) => record.into_bound_py_any(py),
            Self::SchemaMissing(record) => record.into_bound_py_any(py),
            Self::LineNotRead(record) => record.into_bound_py_any(py),
            Self::StatementFailed(record) => record.into_bound_py_any(py),
            Self::RowRefused(record) => record.into_bound_py_any(py),
        }
    }
}

/// The answer of `decode_send_in`.
pub enum SendInAnswer {
    Queued(SendInQueued),
    Refused(SendInErrorRecord),
}

impl<'py> IntoPyObject<'py> for SendInAnswer {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Queued(record) => record.into_bound_py_any(py),
            Self::Refused(record) => record.into_pyobject(py),
        }
    }
}

/// The text of the `SqlStateOf` kind of a statement failure. Pure.
pub(crate) fn sql_state_kind(sql_state: SqlStateOf) -> &'static str {
    match sql_state {
        SqlStateOf::Database(_) => "DATABASE",
        SqlStateOf::DatabaseCodeAbsent => "DATABASE_CODE_ABSENT",
        SqlStateOf::DatabaseCodeMalformed => "DATABASE_CODE_MALFORMED",
        SqlStateOf::ConnectionLost => "CONNECTION_LOST",
        SqlStateOf::NotADatabaseError => "NOT_A_DATABASE_ERROR",
    }
}

/// The record of a send error that the statement's row, or the
/// classification of a driver error, gives. Pure.
///
/// Panics: for a variant that only a client produces before any statement
/// (`Suppressed`, `AsyncContext`, `ValidationFailed`, `PayloadTooLarge`,
/// `AppDatabaseNotDeclared`, `TransactionNotUsable`, `HandleConnectFailed`):
/// neither `SendInRefusal::into_error` nor `PostgresBroker::send_in_failure`
/// gives one, so it is a defect of this bridge.
pub fn error_record(error: BridgeSendInError) -> SendInErrorRecord {
    let transaction_after = error.transaction_after().wire_value();
    let retry = error.retry().wire_value();
    let message = error.to_string();
    match error {
        TaskSendInError::Refused {
            command_id,
            refusal: TaskSendRefused::KeyConflict { holder_task_id },
        } => SendInErrorRecord::KeyConflict(SendInKeyConflict {
            command_id: command_id.as_uuid(),
            holder_task_id,
            message,
            transaction_after,
            retry,
        }),
        TaskSendInError::Refused {
            command_id,
            refusal: TaskSendRefused::RetentionClassNotRegistered { class_key },
        } => SendInErrorRecord::ClassNotRegistered(SendInClassNotRegistered {
            command_id: command_id.as_uuid(),
            class_key,
            message,
            transaction_after,
            retry,
        }),
        TaskSendInError::ReleaseLineNewer {
            stored,
            own_line: own,
            seen,
        } => SendInErrorRecord::LineNewer(SendInLineNewer {
            stored: stored.to_string(),
            own_line: own.get(),
            missing_function_sql_state: missing_function_sql_state(seen),
            message,
            transaction_after,
            retry,
        }),
        TaskSendInError::ReleaseLineSuperseded {
            own_line: own,
            to_line,
            seen,
        } => SendInErrorRecord::LineSuperseded(SendInLineSuperseded {
            own_line: own.get(),
            to_line: to_line.get(),
            missing_function_sql_state: missing_function_sql_state(seen),
            message,
            transaction_after,
            retry,
        }),
        TaskSendInError::ReleaseLineNotYetAdvanced {
            stored,
            own_line: own,
        } => SendInErrorRecord::LineNotYetAdvanced(SendInLineNotYetAdvanced {
            stored: stored.to_string(),
            own_line: own.get(),
            message,
            transaction_after,
            retry,
            stage: stored,
        }),
        TaskSendInError::ReleaseLineMigrationFailed { failed } => {
            let ReleaseLineMigrationFailed {
                from,
                to,
                own_line: own,
                version,
                sqlstate,
                failure,
                failed_at,
            } = *failed;
            SendInErrorRecord::LineMigrationFailed(SendInLineMigrationFailed {
                from_line: from.get(),
                to_line: to.get(),
                own_line: own.get(),
                version,
                sqlstate: sqlstate.as_str().to_owned(),
                failure,
                failed_at: failed_at.to_string(),
                message,
                transaction_after,
                retry,
            })
        }
        TaskSendInError::TransactionOnOtherDatabase {
            database,
            expected,
            found,
        } => SendInErrorRecord::OtherInstallation(SendInOtherInstallation {
            database: database.as_str().to_owned(),
            expected: expected.as_uuid(),
            found: match found {
                FoundInstallation::Recorded(id) => Some(id.as_uuid()),
                FoundInstallation::NotRecorded => None,
            },
            message,
            transaction_after,
            retry,
        }),
        TaskSendInError::HorsiesSchemaMissing {
            database,
            sql_state,
        } => SendInErrorRecord::SchemaMissing(SendInSchemaMissing {
            database: database.as_str().to_owned(),
            sql_state: sql_state.as_str().to_owned(),
            message,
            transaction_after,
            retry,
        }),
        TaskSendInError::ReleaseLineNotRead {
            database,
            sql_state,
            cause: _,
        } => SendInErrorRecord::LineNotRead(SendInLineNotRead {
            database: database.as_str().to_owned(),
            sql_state: sql_state.as_str().to_owned(),
            message,
            transaction_after,
            retry,
        }),
        TaskSendInError::StatementFailed {
            database,
            sql_state,
            driver_error: CallerDriverError,
        } => SendInErrorRecord::StatementFailed(SendInStatementFailed {
            database: database.as_str().to_owned(),
            sql_state_kind: sql_state_kind(sql_state),
            transaction_after,
            retry,
        }),
        TaskSendInError::RowRefused { database, detail } => {
            SendInErrorRecord::RowRefused(SendInRowRefused {
                database: database.as_str().to_owned(),
                detail,
                message,
                transaction_after,
                retry,
            })
        }
        TaskSendInError::Suppressed
        | TaskSendInError::AsyncContext
        | TaskSendInError::ValidationFailed { .. }
        | TaskSendInError::PayloadTooLarge { .. }
        | TaskSendInError::AppDatabaseNotDeclared(_)
        | TaskSendInError::TransactionNotUsable { .. }
        | TaskSendInError::HandleConnectFailed(_) => panic!(
            "the core gave the send error {error:?} after a statement; only a client gives it, \
             before any statement"
        ),
    }
}

/// The answer of `row`, the row that the caller's connection gave for the
/// statement of `prepared`, on the app database `database`. Pure.
pub fn send_in_answer(
    prepared: &SendInStatement,
    row: &horsies_core::CallerRow,
    database: &DeclaredAppDatabase,
) -> SendInAnswer {
    match prepared.answer(row) {
        Ok(command_id) => SendInAnswer::Queued(SendInQueued {
            command_id: command_id.as_uuid(),
        }),
        Err(refusal) => {
            SendInAnswer::Refused(refusal_record(refusal, database, prepared.command_id()))
        }
    }
}

/// The record of a refusal of the statement's row to the command
/// `command_id`. Pure.
fn refusal_record(
    refusal: SendInRefusal,
    database: &DeclaredAppDatabase,
    command_id: CommandId,
) -> SendInErrorRecord {
    error_record(refusal.into_error::<CallerDriverError>(database.name().clone(), command_id))
}

/// The answer of the row of a send in the caller's transaction (a tuple in
/// column order): `SendInQueued`, or the record of the refusal. Pure. A row
/// whose length or value types do not fit the statement's columns raises
/// `CoreDefect`: the caller's reader is defective.
#[pyfunction(name = "decode_send_in")]
pub fn decode_send_in_function(
    prepared: &Bound<'_, SendInPrepared>,
    row: &Bound<'_, PyTuple>,
    database: &Bound<'_, DeclaredAppDatabaseRecord>,
) -> PyResult<SendInAnswer> {
    pure_call_allowed()?;
    let prepared = &prepared.get().prepared;
    let row = caller_row(prepared.statement(), row)?;
    Ok(send_in_answer(prepared, &row, &database.get().declared))
}

/// Whether the caller's driver reports the connection of a failed statement
/// gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverConnection {
    Open,
    Lost,
}

impl DriverConnection {
    /// The connection state that the caller passed (`connection_lost`).
    /// Pure.
    pub fn of_lost(connection_lost: bool) -> Self {
        match connection_lost {
            true => Self::Lost,
            false => Self::Open,
        }
    }
}

/// The classification of the SQLSTATE `code` that the caller's driver gave
/// for a failed statement (`None`: it gave none), with the state of its
/// connection after the error. A code wins: class `08` has its own rule.
/// Pure.
pub fn driver_sql_state(code: Option<&str>, connection: DriverConnection) -> SqlStateOf {
    match (code, connection) {
        (Some(code), _) => SqlStateOf::of_database_error_code(Some(code)),
        (None, DriverConnection::Lost) => SqlStateOf::ConnectionLost,
        (None, DriverConnection::Open) => SqlStateOf::NotADatabaseError,
    }
}

/// The send error of a statement that the caller's driver failed with the
/// SQLSTATE `code` (`None`: the driver gave none), on the app database
/// `database`, with the state of the driver's connection after the error.
/// Only a missing function or table (`42883`, `42P01`) reads: the stored
/// release line, once, on the app's handle
/// (`PostgresBroker::send_in_failure`). Every other code is
/// `SendInStatementFailed` with no I/O. The caller's transaction is aborted
/// in every case.
pub async fn send_in_failure_operation(
    connection: BrokerConnection,
    database: DeclaredAppDatabase,
    code: Option<String>,
    driver_connection: DriverConnection,
) -> SendInErrorRecord {
    let sql_state = driver_sql_state(code.as_deref(), driver_connection);
    let missing = match classify_send_in_failure(sql_state) {
        SendInFailure::Statement { sql_state } => {
            return error_record(TaskSendInError::StatementFailed {
                database: database.name().clone(),
                sql_state,
                driver_error: CallerDriverError,
            })
        }
        SendInFailure::MissingSchemaObject { sql_state } => sql_state,
    };
    match connection.broker().await {
        Ok(broker) => error_record(
            broker
                .send_in_failure(
                    database.name().clone(),
                    SqlStateOf::Database(missing),
                    CallerDriverError,
                )
                .await,
        ),
        Err(error) => line_not_read_on_connect(&database, missing, &error),
    }
}

/// The record of a missing function or table (`missing`) whose line read
/// could not start: the app's handle could not connect (`error`). As the
/// core's `ReleaseLineNotRead`: the transaction is aborted, and the send can
/// succeed when the cause of the connect clears. Pure.
fn line_not_read_on_connect(
    database: &DeclaredAppDatabase,
    missing: SqlStateCode,
    error: &BrokerError,
) -> SendInErrorRecord {
    let retry = match error.is_retryable() {
        true => SendInRetry::WhenCauseClears,
        false => SendInRetry::Never,
    };
    SendInErrorRecord::LineNotRead(SendInLineNotRead {
        database: database.name().as_str().to_owned(),
        sql_state: missing.as_str().to_owned(),
        message: format!(
            "the send statement on app database {} met a missing function or table ({}), \
             and the release line read failed: the app's handle could not connect: {error}",
            database.name(),
            missing,
        ),
        transaction_after: CallerTransactionAfter::Aborted.wire_value(),
        retry: retry.wire_value(),
    })
}

/// The send created the task `task_id` (the command id).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandEnqueuedRecord {
    pub task_id: Uuid,
}

/// The idempotency key held the task `task_id` with the same command; the
/// send created no task.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandKeyReplayedRecord {
    pub task_id: Uuid,
}

/// The send was refused: the idempotency key held `holder_task_id` with
/// another command.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandKeyConflictRecord {
    pub holder_task_id: Uuid,
}

/// The send was refused: the database had no retention class `class_key`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandClassNotRegisteredRecord {
    pub class_key: String,
}

/// The command is committed and not yet applied.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct CommandPendingRecord {}

/// No record of the command.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct CommandNotRecordedRecord {}

/// The app's handle could not connect, or its pools could not be opened
/// again, so the answer was not read. `retry` is the core's rule
/// (`CommandReadError::retry`).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandReadHandleFailedRecord {
    pub message: String,
    pub retry: &'static str,
}

/// The read of the answer failed. `retry` is the core's rule
/// (`CommandReadError::retry`).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandReadFailedRecord {
    pub message: String,
    pub retry: &'static str,
}

/// The stored answer of the command does not decode (`detail`): a defect of
/// the stored row or of the reader. Not retryable.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandAnswerUnreadableRecord {
    pub detail: String,
    pub message: String,
}

/// The answer of `CoreHandle.task_send_command_result`.
pub enum CommandResultRecord {
    Enqueued(CommandEnqueuedRecord),
    KeyReplayed(CommandKeyReplayedRecord),
    KeyConflict(CommandKeyConflictRecord),
    ClassNotRegistered(CommandClassNotRegisteredRecord),
    Pending(CommandPendingRecord),
    NotRecorded(CommandNotRecordedRecord),
    HandleFailed(CommandReadHandleFailedRecord),
    ReadFailed(CommandReadFailedRecord),
    AnswerUnreadable(CommandAnswerUnreadableRecord),
}

impl<'py> IntoPyObject<'py> for CommandResultRecord {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Enqueued(record) => record.into_bound_py_any(py),
            Self::KeyReplayed(record) => record.into_bound_py_any(py),
            Self::KeyConflict(record) => record.into_bound_py_any(py),
            Self::ClassNotRegistered(record) => record.into_bound_py_any(py),
            Self::Pending(record) => record.into_bound_py_any(py),
            Self::NotRecorded(record) => record.into_bound_py_any(py),
            Self::HandleFailed(record) => record.into_bound_py_any(py),
            Self::ReadFailed(record) => record.into_bound_py_any(py),
            Self::AnswerUnreadable(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a task-send answer, or of the read error. Pure.
pub fn command_result_record(
    read: Result<CommandResult<TaskSendApplied, TaskSendRefused>, CommandReadError>,
) -> CommandResultRecord {
    match read {
        Ok(CommandResult::Applied(TaskSendApplied::Enqueued { task_id })) => {
            CommandResultRecord::Enqueued(CommandEnqueuedRecord { task_id })
        }
        Ok(CommandResult::Applied(TaskSendApplied::KeyReplayed { task_id })) => {
            CommandResultRecord::KeyReplayed(CommandKeyReplayedRecord { task_id })
        }
        Ok(CommandResult::Refused(TaskSendRefused::KeyConflict { holder_task_id })) => {
            CommandResultRecord::KeyConflict(CommandKeyConflictRecord { holder_task_id })
        }
        Ok(CommandResult::Refused(TaskSendRefused::RetentionClassNotRegistered { class_key })) => {
            CommandResultRecord::ClassNotRegistered(CommandClassNotRegisteredRecord { class_key })
        }
        Ok(CommandResult::Pending) => CommandResultRecord::Pending(CommandPendingRecord {}),
        Ok(CommandResult::NotRecorded) => {
            CommandResultRecord::NotRecorded(CommandNotRecordedRecord {})
        }
        Err(error) => read_error_record(error),
    }
}

/// The record of a read error, with the core's text and retry rule. Pure.
fn read_error_record(error: CommandReadError) -> CommandResultRecord {
    let message = error.to_string();
    let retry = error.retry().wire_value();
    match error {
        CommandReadError::AnswerUnreadable { detail, .. } => {
            CommandResultRecord::AnswerUnreadable(CommandAnswerUnreadableRecord { detail, message })
        }
        CommandReadError::HandleConnectFailed(_) => {
            CommandResultRecord::HandleFailed(CommandReadHandleFailedRecord { message, retry })
        }
        CommandReadError::ReadFailed(_) => {
            CommandResultRecord::ReadFailed(CommandReadFailedRecord { message, retry })
        }
    }
}

/// The answer of the task send `command_id`
/// (`PostgresBroker::task_send_command_result`): one read on the app's
/// handle. Reads only; installs no schema.
pub async fn task_send_command_result_operation(
    connection: BrokerConnection,
    command_id: CommandId,
) -> CommandResultRecord {
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            return command_result_record(Err(CommandReadError::HandleConnectFailed(
                CommandReadHandleError::Open(error),
            )))
        }
    };
    command_result_record(broker.task_send_command_result(command_id).await)
}

/// The command id of `id`, as the client passes it back.
///
/// Errors: `PyValueError` for a UUID that is not of version 7: the client
/// builds a command id only from a minted id or `parse_command_id`, so it is
/// a defect of the client.
pub fn command_id_of(id: Uuid) -> PyResult<CommandId> {
    CommandId::of_uuid(id).map_err(|invalid| PyValueError::new_err(invalid.to_string()))
}

/// Why a text is not a command id: `reason` is `NOT_A_UUID`,
/// `NOT_CANONICAL` or `NOT_VERSION_7`; `version` is the UUID version for
/// `NOT_VERSION_7`, else `None`; `message` names the rule.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct CommandIdRefused {
    pub reason: &'static str,
    pub version: Option<usize>,
    pub message: String,
}

/// The record of a refused command id text. Pure.
fn command_id_refused(invalid: CommandIdInvalid) -> CommandIdRefused {
    let (reason, version) = match invalid {
        CommandIdInvalid::NotAUuid => ("NOT_A_UUID", None),
        CommandIdInvalid::NotCanonical => ("NOT_CANONICAL", None),
        CommandIdInvalid::NotVersion7 { version } => ("NOT_VERSION_7", Some(version)),
    };
    CommandIdRefused {
        reason,
        version,
        message: invalid.to_string(),
    }
}

/// The answer of `parse_command_id`.
pub enum ParsedCommandId {
    Parsed(Uuid),
    Refused(CommandIdRefused),
}

impl<'py> IntoPyObject<'py> for ParsedCommandId {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Parsed(id) => id.into_bound_py_any(py),
            Self::Refused(record) => record.into_bound_py_any(py),
        }
    }
}

/// The command id of its text form, the canonical text of a UUIDv7: the
/// `uuid.UUID`, or `CommandIdRefused`. Pure: starts no runtime.
#[pyfunction(name = "parse_command_id")]
pub fn parse_command_id_function(text: &str) -> PyResult<ParsedCommandId> {
    pure_call_allowed()?;
    Ok(match CommandId::parse(text) {
        Ok(id) => ParsedCommandId::Parsed(id.as_uuid()),
        Err(invalid) => ParsedCommandId::Refused(command_id_refused(invalid)),
    })
}

/// The app databases are valid: each name follows the rule, and there are
/// at most 64.
#[pyclass(module = "horsies._core", frozen)]
#[derive(Clone, Debug)]
pub struct AppDatabasesAccepted {}

/// The app databases are refused; `message` names the entry and the rule,
/// and `code` is the core's catalog code of the refusal (`HRS-235`).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct AppDatabasesRefusedRecord {
    pub message: String,
    pub code: &'static str,
}

/// The answer of `check_app_databases`.
pub enum AppDatabasesCheck {
    Accepted(AppDatabasesAccepted),
    Refused(AppDatabasesRefusedRecord),
}

impl<'py> IntoPyObject<'py> for AppDatabasesCheck {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Accepted(record) => record.into_bound_py_any(py),
            Self::Refused(record) => record.into_bound_py_any(py),
        }
    }
}

/// The check of the app database names `names`, in the order the app
/// config gives them, by the core's rule (`AppDatabases::new`). Pure.
pub fn app_databases_check(names: &[String]) -> AppDatabasesCheck {
    let entries = names
        .iter()
        .map(|name| (name.as_str(), AppDatabaseLocation::SameAsHorsiesDatabase));
    match AppDatabases::new(entries) {
        Ok(_declared) => AppDatabasesCheck::Accepted(AppDatabasesAccepted {}),
        Err(refused) => AppDatabasesCheck::Refused(AppDatabasesRefusedRecord {
            message: refused.to_string(),
            code: refused.code().wire_value(),
        }),
    }
}

/// The check of the app database names of an app config:
/// `AppDatabasesAccepted`, or `AppDatabasesRefusedRecord` with the rule
/// that an entry breaks. Pure: starts no runtime.
#[pyfunction(name = "check_app_databases")]
#[expect(
    clippy::needless_pass_by_value,
    reason = "PyO3 extracts a Python list into an owned `Vec`, not into a slice"
)]
pub fn check_app_databases_function(names: Vec<String>) -> PyResult<AppDatabasesCheck> {
    pure_call_allowed()?;
    Ok(app_databases_check(&names))
}

#[cfg(test)]
mod tests;
