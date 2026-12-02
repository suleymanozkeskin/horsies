//! The rerun of a terminal task in the caller's transaction, and the answer
//! of a rerun command, over the core's steps
//! (`horsies_core::{rerun_in_read, RerunInRead, RerunInWrite}`,
//! `PostgresBroker::{send_in_installation, caller_statement_failure,
//! rerun_command_answer}`).
//!
//! The core mints the command id, reads the installation id on the app's
//! handle and builds the first statement (`RerunInReadPrepared`). The Python
//! caller runs each statement on its own connection, in its own transaction.
//! It passes the row of the first statement to `decide_rerun_in`, which
//! gives the second statement (`RerunInWritePrepared`) or the record of the
//! error that ends the rerun. It passes the row of the second statement to
//! `decode_rerun_in`. A driver error of either statement goes to
//! `CoreHandle.rerun_in_failure`. Nothing here commits.
//!
//! Every error record carries the core's text of the error (`message`), the
//! state of the caller's transaction after it (`transaction_after`, a
//! `CallerTransactionAfter` text) and its retry rule (`retry`, a
//! `SendInRetry` text), as the core decides them
//! (`RerunInError::transaction_after`, `RerunInError::retry`). The records
//! that a rerun error shares with a send error in the caller's transaction
//! are the records of `send_in.rs`.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use horsies_core::catalog::CodeEnum;
use horsies_core::{
    classify_send_in_failure, rerun_in_read, BrokerError, CallerTransactionAfter, ClientFamily,
    CommandId, CommandReadError, CommandReadHandleError, CommandResult, DeclaredAppDatabase,
    FoundInstallation, NotYetAdvancedRecord, RecordedFamily, ReleaseLineMigrationFailed,
    RerunApplied, RerunCommand, RerunEnqueuePolicy, RerunInError, RerunInRead, RerunInStop,
    RerunInWrite, RerunRefused, SendInFailure, SendInHandleError, SendInRetry, SqlStateCode,
    SqlStateOf, RELEASE_LINE,
};
use pyo3::prelude::*;
use pyo3::types::PyTuple;
use pyo3::IntoPyObjectExt;
use uuid::Uuid;

use super::arguments::utc_instant;
use super::rerun::{caller_row, pure_call_allowed, registered_task_codes, PreparedStatementRecord};
use super::send_in::{
    driver_sql_state, missing_function_sql_state, sql_state_kind, CallerDriverError,
    CommandAnswerUnreadableRecord, CommandNotRecordedRecord, CommandPendingRecord,
    CommandReadFailedRecord, CommandReadHandleFailedRecord, DeclaredAppDatabaseRecord,
    DriverConnection, SendInHandleFailed, SendInLineNewer, SendInLineNotRead,
    SendInLineNotYetAdvanced, SendInLineSuperseded, SendInOtherInstallation, SendInQueued,
    SendInRowRefused, SendInSchemaMissing, SendInStatementFailed,
};
use crate::handle::BrokerConnection;

/// A rerun error of the core, as the bridge converts it.
pub type BridgeRerunError = RerunInError<CallerDriverError>;

/// The first statement of one rerun (`horsies_rerun_in_read`), for the
/// caller's connection, with the command id that it carries (the id of the
/// new task). Built only by `CoreHandle.prepare_rerun_in`.
#[pyclass(module = "horsies._core", frozen)]
pub struct RerunInReadPrepared {
    read: RerunInRead,
}

#[pymethods]
impl RerunInReadPrepared {
    /// The statement that the caller's connection runs first.
    #[getter]
    fn statement(&self) -> PreparedStatementRecord {
        PreparedStatementRecord {
            statement: self.read.statement().clone(),
        }
    }

    /// The command id: a UUIDv7, the id of the task that the rerun creates.
    #[getter]
    fn command_id(&self) -> Uuid {
        self.read.command_id().as_uuid()
    }
}

/// The second statement of one rerun, for the caller's connection: the new
/// task of an eligible source, or the recorded refusal of the source. Built
/// only by `decide_rerun_in`.
#[pyclass(module = "horsies._core", frozen)]
pub struct RerunInWritePrepared {
    write: RerunInWrite,
}

#[pymethods]
impl RerunInWritePrepared {
    /// The statement that the caller's connection runs second.
    #[getter]
    fn statement(&self) -> PreparedStatementRecord {
        PreparedStatementRecord {
            statement: self.write.statement().clone(),
        }
    }

    /// The command id: the id of the task that the rerun creates.
    #[getter]
    fn command_id(&self) -> Uuid {
        self.write.command_id().as_uuid()
    }
}

/// The rerun was refused before any statement because its command id could
/// not be minted (the clock of the id source is outside the UUIDv7 range).
/// `message` is the core's text. Nothing was sent; the caller's transaction
/// is unchanged.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInValidationFailedRecord {
    pub message: String,
}

/// What `CoreHandle.prepare_rerun_in` gives. The prepared read is boxed: it
/// is larger than both failures.
pub enum RerunInPrepareOutcome {
    Prepared(Box<RerunInReadPrepared>),
    ValidationFailed(RerunInValidationFailedRecord),
    HandleFailed(SendInHandleFailed),
}

impl<'py> IntoPyObject<'py> for RerunInPrepareOutcome {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Prepared(record) => (*record).into_bound_py_any(py),
            Self::ValidationFailed(record) => record.into_bound_py_any(py),
            Self::HandleFailed(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a failure of the app's handle: the core's text and retry
/// rule of `RerunInError::HandleConnectFailed`. Pure.
fn handle_failed(error: SendInHandleError) -> SendInHandleFailed {
    let error = BridgeRerunError::HandleConnectFailed(error);
    SendInHandleFailed {
        message: error.to_string(),
        retry: error.retry().wire_value(),
    }
}

/// Mint the command id of the rerun of `command`, read the installation id
/// on the app's handle (installing the schema first, by the handle's schema
/// mode), and build the first statement. Writes only what the schema install
/// writes, on the handle's own connections; never in the caller's
/// transaction.
pub async fn prepare_rerun_in_operation(
    connection: BrokerConnection,
    command: RerunCommand,
    policy: RerunEnqueuePolicy,
) -> RerunInPrepareOutcome {
    let command_id = match CommandId::mint() {
        Ok(command_id) => command_id,
        Err(error) => {
            return RerunInPrepareOutcome::ValidationFailed(RerunInValidationFailedRecord {
                message: BridgeRerunError::of_mint_refused(&error).to_string(),
            })
        }
    };
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            return RerunInPrepareOutcome::HandleFailed(handle_failed(SendInHandleError::Connect(
                error,
            )))
        }
    };
    let installation = match broker.send_in_installation().await {
        Ok(installation) => installation,
        Err(error) => return RerunInPrepareOutcome::HandleFailed(handle_failed(error)),
    };
    RerunInPrepareOutcome::Prepared(Box::new(RerunInReadPrepared {
        read: rerun_in_read(&command, &policy, command_id, installation),
    }))
}

/// The source is live; its own lifecycle owns its retry.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunSourceLiveRecord {
    pub source_task_id: Uuid,
}

/// No live or history record has the source id; `reason` is
/// `PREDATES_RETAINED_HISTORY`, `WITHIN_RETAINED_HISTORY` or
/// `NOT_CLASSIFIED`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunSourceAbsentRecord {
    pub source_task_id: Uuid,
    pub reason: &'static str,
}

/// The source history row does not decode; `detail` names why.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunSourceCorruptRecord {
    pub source_task_id: Uuid,
    pub detail: String,
}

/// The source is not eligible; `reason` is `COMPLETED_SOURCE` or
/// `WORKFLOW_TASK`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunNotEligibleRecord {
    pub source_task_id: Uuid,
    pub reason: &'static str,
}

/// The source stores no input envelope; `disposition` is its stored reason.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInputUnavailableRecord {
    pub source_task_id: Uuid,
    pub disposition: &'static str,
}

/// The stored envelope, its input or its options fail their checks;
/// `detail` names why.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInputCorruptRecord {
    pub source_task_id: Uuid,
    pub detail: String,
}

/// The idempotency key holds the task `owner_task_id` with another command
/// (the source's own included).
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunKeyConflictRecord {
    pub source_task_id: Uuid,
    pub owner_task_id: Uuid,
}

/// The database has no retention class `class_key`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunClassNotRegisteredRecord {
    pub source_task_id: Uuid,
    pub class_key: String,
}

/// A refusal of a rerun that the statements or the recorded answer name.
#[derive(Clone, Debug)]
pub enum RerunRefusalRecord {
    SourceLive(RerunSourceLiveRecord),
    SourceAbsent(RerunSourceAbsentRecord),
    SourceCorrupt(RerunSourceCorruptRecord),
    NotEligible(RerunNotEligibleRecord),
    InputUnavailable(RerunInputUnavailableRecord),
    InputCorrupt(RerunInputCorruptRecord),
    KeyConflict(RerunKeyConflictRecord),
    ClassNotRegistered(RerunClassNotRegisteredRecord),
}

impl<'py> IntoPyObject<'py> for RerunRefusalRecord {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::SourceLive(record) => record.into_bound_py_any(py),
            Self::SourceAbsent(record) => record.into_bound_py_any(py),
            Self::SourceCorrupt(record) => record.into_bound_py_any(py),
            Self::NotEligible(record) => record.into_bound_py_any(py),
            Self::InputUnavailable(record) => record.into_bound_py_any(py),
            Self::InputCorrupt(record) => record.into_bound_py_any(py),
            Self::KeyConflict(record) => record.into_bound_py_any(py),
            Self::ClassNotRegistered(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a refusal. Pure.
pub fn refusal_record(refusal: RerunRefused) -> RerunRefusalRecord {
    match refusal {
        RerunRefused::SourceLive { source_task_id } => {
            RerunRefusalRecord::SourceLive(RerunSourceLiveRecord { source_task_id })
        }
        RerunRefused::SourceAbsent {
            source_task_id,
            reason,
        } => RerunRefusalRecord::SourceAbsent(RerunSourceAbsentRecord {
            source_task_id,
            reason: reason.as_str(),
        }),
        RerunRefused::SourceCorrupt {
            source_task_id,
            detail,
        } => RerunRefusalRecord::SourceCorrupt(RerunSourceCorruptRecord {
            source_task_id,
            detail: detail.as_str().to_owned(),
        }),
        RerunRefused::NotEligible {
            source_task_id,
            reason,
        } => RerunRefusalRecord::NotEligible(RerunNotEligibleRecord {
            source_task_id,
            reason: reason.as_str(),
        }),
        RerunRefused::InputUnavailable {
            source_task_id,
            disposition,
        } => RerunRefusalRecord::InputUnavailable(RerunInputUnavailableRecord {
            source_task_id,
            disposition: disposition.as_str(),
        }),
        RerunRefused::InputCorrupt {
            source_task_id,
            detail,
        } => RerunRefusalRecord::InputCorrupt(RerunInputCorruptRecord {
            source_task_id,
            detail: detail.as_str().to_owned(),
        }),
        RerunRefused::KeyConflict {
            source_task_id,
            owner_task_id,
        } => RerunRefusalRecord::KeyConflict(RerunKeyConflictRecord {
            source_task_id,
            owner_task_id,
        }),
        RerunRefused::RetentionClassNotRegistered {
            source_task_id,
            class_key,
        } => RerunRefusalRecord::ClassNotRegistered(RerunClassNotRegisteredRecord {
            source_task_id,
            class_key,
        }),
    }
}

/// The statements refused the rerun command `command_id` (`refusal`). Every
/// refusal but an unregistered class wrote only its answer; an unregistered
/// class wrote nothing.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInRefusedRecord {
    pub command_id: Uuid,
    pub refusal: RerunRefusalRecord,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The database records another client family (`stored` is `RUST` or
/// `TYPESCRIPT`) or none (`stored` is `None`). Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInClientFamilyMismatchRecord {
    pub stored: Option<&'static str>,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The family row of the database holds a value that is not a client family
/// (`stored`): corrupt stored data. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInUnknownStoredFamilyRecord {
    pub stored: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The idempotency key of the rerun is not valid; `cause` names why.
/// Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInIdempotencyKeyRefusedRecord {
    pub cause: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The stored retry list of the source names the custom code `retry_code`,
/// and the task `task_name` of the calling app does not declare it. Nothing
/// written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInRetryCodeNotDeclaredRecord {
    pub task_name: String,
    pub retry_code: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The stored retry list of the source names a custom code, and the calling
/// app does not register the task `task_name`. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInTaskNotRegisteredRecord {
    pub task_name: String,
    pub message: String,
    pub transaction_after: &'static str,
    pub retry: &'static str,
}

/// The advance to this build's release line (`to_line`, from `from_line`)
/// stopped: the stored line records a migration of it that failed for
/// good. The server refused schema migration `version` with the SQLSTATE
/// `sqlstate` and the text `failure`; `failed_at` is the time of the record,
/// in UTC, as text. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInLineMigrationFailed {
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

/// What `CoreHandle.rerun_in_line_record` gives.
pub enum RerunInLineRecordOutcome {
    /// No failed migration of the advance is on record, or the read of the
    /// record failed: the refusal as not yet advanced stands.
    RefusalStands(SendInLineNotYetAdvanced),
    /// The stored line records a migration of the advance that failed for
    /// good.
    MigrationFailed(RerunInLineMigrationFailed),
}

impl<'py> IntoPyObject<'py> for RerunInLineRecordOutcome {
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

/// After the statement of a rerun answered `record`, the refusal as not yet
/// advanced, read the failure record of the advance on the app's handle
/// (`PostgresBroker::not_yet_advanced_record`). Reads only; writes nothing in
/// the caller's transaction. A failed read gives the refusal back.
pub async fn rerun_in_line_record_operation(
    connection: BrokerConnection,
    record: SendInLineNotYetAdvanced,
) -> RerunInLineRecordOutcome {
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            tracing::warn!(
                error = %error,
                "the failure record of the advance was not read: the broker could not connect; \
                 the refusal as not yet advanced stands"
            );
            return RerunInLineRecordOutcome::RefusalStands(record);
        }
    };
    match broker
        .not_yet_advanced_record(record.stage, RELEASE_LINE)
        .await
    {
        NotYetAdvancedRecord::RefusalStands => RerunInLineRecordOutcome::RefusalStands(record),
        NotYetAdvancedRecord::MigrationFailed(failed) => {
            match rerun_error_record(RerunInError::ReleaseLineMigrationFailed { failed }) {
                RerunInErrorRecord::LineMigrationFailed(failed_record) => {
                    RerunInLineRecordOutcome::MigrationFailed(failed_record)
                }
                other => panic!(
                    "the error record of a failed migration is another record: {:?}",
                    std::mem::discriminant(&other)
                ),
            }
        }
    }
}

/// A failure of the rerun in the caller's transaction that the core names
/// after a statement or a row.
pub enum RerunInErrorRecord {
    Refused(RerunInRefusedRecord),
    LineNewer(SendInLineNewer),
    LineSuperseded(SendInLineSuperseded),
    LineNotYetAdvanced(SendInLineNotYetAdvanced),
    LineMigrationFailed(RerunInLineMigrationFailed),
    OtherInstallation(SendInOtherInstallation),
    ClientFamilyMismatch(RerunInClientFamilyMismatchRecord),
    UnknownStoredFamily(RerunInUnknownStoredFamilyRecord),
    IdempotencyKeyRefused(RerunInIdempotencyKeyRefusedRecord),
    RetryCodeNotDeclared(RerunInRetryCodeNotDeclaredRecord),
    TaskNotRegistered(RerunInTaskNotRegisteredRecord),
    SchemaMissing(SendInSchemaMissing),
    LineNotRead(SendInLineNotRead),
    StatementFailed(SendInStatementFailed),
    RowRefused(SendInRowRefused),
}

impl<'py> IntoPyObject<'py> for RerunInErrorRecord {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Refused(record) => record.into_bound_py_any(py),
            Self::LineNewer(record) => record.into_bound_py_any(py),
            Self::LineSuperseded(record) => record.into_bound_py_any(py),
            Self::LineNotYetAdvanced(record) => record.into_bound_py_any(py),
            Self::LineMigrationFailed(record) => record.into_bound_py_any(py),
            Self::OtherInstallation(record) => record.into_bound_py_any(py),
            Self::ClientFamilyMismatch(record) => record.into_bound_py_any(py),
            Self::UnknownStoredFamily(record) => record.into_bound_py_any(py),
            Self::IdempotencyKeyRefused(record) => record.into_bound_py_any(py),
            Self::RetryCodeNotDeclared(record) => record.into_bound_py_any(py),
            Self::TaskNotRegistered(record) => record.into_bound_py_any(py),
            Self::SchemaMissing(record) => record.into_bound_py_any(py),
            Self::LineNotRead(record) => record.into_bound_py_any(py),
            Self::StatementFailed(record) => record.into_bound_py_any(py),
            Self::RowRefused(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a rerun error that the statements' rows, or the
/// classification of a driver error, give. Pure.
///
/// Panics: for a variant that only a client produces before any statement
/// (`AsyncContext`, `AppDatabaseNotDeclared`, `TransactionNotUsable`,
/// `HandleConnectFailed`, `ValidationFailed`): neither `RerunInStop::into_error`
/// nor `PostgresBroker::caller_statement_failure` gives one, so it is a
/// defect of this bridge.
pub fn rerun_error_record(error: BridgeRerunError) -> RerunInErrorRecord {
    let transaction_after = error.transaction_after().wire_value();
    let retry = error.retry().wire_value();
    let message = error.to_string();
    match error {
        RerunInError::Refused {
            command_id,
            refusal,
        } => RerunInErrorRecord::Refused(RerunInRefusedRecord {
            command_id: command_id.as_uuid(),
            refusal: refusal_record(refusal),
            message,
            transaction_after,
            retry,
        }),
        RerunInError::ReleaseLineNewer {
            stored,
            own_line: own,
            seen,
        } => RerunInErrorRecord::LineNewer(SendInLineNewer {
            stored: stored.to_string(),
            own_line: own.get(),
            missing_function_sql_state: missing_function_sql_state(seen),
            message,
            transaction_after,
            retry,
        }),
        RerunInError::ReleaseLineSuperseded {
            own_line: own,
            to_line,
            seen,
        } => RerunInErrorRecord::LineSuperseded(SendInLineSuperseded {
            own_line: own.get(),
            to_line: to_line.get(),
            missing_function_sql_state: missing_function_sql_state(seen),
            message,
            transaction_after,
            retry,
        }),
        RerunInError::ReleaseLineNotYetAdvanced {
            stored,
            own_line: own,
        } => RerunInErrorRecord::LineNotYetAdvanced(SendInLineNotYetAdvanced {
            stored: stored.to_string(),
            own_line: own.get(),
            message,
            transaction_after,
            retry,
            stage: stored,
        }),
        RerunInError::ReleaseLineMigrationFailed { failed } => {
            let ReleaseLineMigrationFailed {
                from,
                to,
                own_line: own,
                version,
                sqlstate,
                failure,
                failed_at,
            } = *failed;
            RerunInErrorRecord::LineMigrationFailed(RerunInLineMigrationFailed {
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
        RerunInError::TransactionOnOtherDatabase {
            database,
            expected,
            found,
        } => RerunInErrorRecord::OtherInstallation(SendInOtherInstallation {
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
        RerunInError::ClientFamilyMismatch { stored, own: _ } => {
            RerunInErrorRecord::ClientFamilyMismatch(RerunInClientFamilyMismatchRecord {
                stored: match stored {
                    RecordedFamily::Recorded(family) => Some(family.as_str()),
                    RecordedFamily::NotRecorded => None,
                },
                message,
                transaction_after,
                retry,
            })
        }
        RerunInError::UnknownStoredFamily(unknown) => {
            RerunInErrorRecord::UnknownStoredFamily(RerunInUnknownStoredFamilyRecord {
                stored: unknown.stored,
                message,
                transaction_after,
                retry,
            })
        }
        RerunInError::IdempotencyKeyRefused(refused) => {
            RerunInErrorRecord::IdempotencyKeyRefused(RerunInIdempotencyKeyRefusedRecord {
                cause: refused.to_string(),
                message,
                transaction_after,
                retry,
            })
        }
        RerunInError::RetryCodeNotDeclared {
            task_name,
            retry_code,
        } => RerunInErrorRecord::RetryCodeNotDeclared(RerunInRetryCodeNotDeclaredRecord {
            task_name,
            retry_code,
            message,
            transaction_after,
            retry,
        }),
        RerunInError::TaskNotRegistered { task_name } => {
            RerunInErrorRecord::TaskNotRegistered(RerunInTaskNotRegisteredRecord {
                task_name,
                message,
                transaction_after,
                retry,
            })
        }
        RerunInError::HorsiesSchemaMissing {
            database,
            sql_state,
        } => RerunInErrorRecord::SchemaMissing(SendInSchemaMissing {
            database: database.as_str().to_owned(),
            sql_state: sql_state.as_str().to_owned(),
            message,
            transaction_after,
            retry,
        }),
        RerunInError::ReleaseLineNotRead {
            database,
            sql_state,
            cause: _,
        } => RerunInErrorRecord::LineNotRead(SendInLineNotRead {
            database: database.as_str().to_owned(),
            sql_state: sql_state.as_str().to_owned(),
            message,
            transaction_after,
            retry,
        }),
        RerunInError::StatementFailed {
            database,
            sql_state,
            driver_error: CallerDriverError,
        } => RerunInErrorRecord::StatementFailed(SendInStatementFailed {
            database: database.as_str().to_owned(),
            sql_state_kind: sql_state_kind(sql_state),
            transaction_after,
            retry,
        }),
        RerunInError::RowRefused { database, detail } => {
            RerunInErrorRecord::RowRefused(SendInRowRefused {
                database: database.as_str().to_owned(),
                detail,
                message,
                transaction_after,
                retry,
            })
        }
        RerunInError::AsyncContext
        | RerunInError::AppDatabaseNotDeclared(_)
        | RerunInError::TransactionNotUsable { .. }
        | RerunInError::HandleConnectFailed(_)
        | RerunInError::ValidationFailed { .. } => panic!(
            "the core gave the rerun error {error:?} after a statement; only a client gives it, \
             before any statement"
        ),
    }
}

/// What `decide_rerun_in` gives.
pub enum RerunInDecision {
    Write(RerunInWritePrepared),
    Stopped(RerunInErrorRecord),
}

impl<'py> IntoPyObject<'py> for RerunInDecision {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Write(record) => record.into_bound_py_any(py),
            Self::Stopped(record) => record.into_pyobject(py),
        }
    }
}

/// The record of the stop of the rerun after its first statement or its
/// second one, on the app database `database`. Pure.
fn stop_record(
    stop: RerunInStop,
    database: &DeclaredAppDatabase,
    command_id: CommandId,
) -> RerunInErrorRecord {
    rerun_error_record(stop.into_error::<CallerDriverError>(database.name().clone(), command_id))
}

/// Decide the rerun from the row of its first statement (a tuple in column
/// order): `RerunInWritePrepared`, or the record of the error that ends the
/// rerun (it wrote nothing, or only its answer). `registered_task_codes`
/// maps the name of each task that the calling app registers to the custom
/// codes that it declares; the stored retry list of the source is checked
/// against it. `sent_at` is the send instant of the new task (aware). Pure.
/// A row that does not fit the statement's columns raises `CoreDefect`; a
/// code set that the core refuses raises `ValueError`.
#[pyfunction(name = "decide_rerun_in")]
#[pyo3(signature = (read, row, database, *, registered_task_codes, sent_at))]
pub fn decide_rerun_in_function(
    read: &Bound<'_, RerunInReadPrepared>,
    row: &Bound<'_, PyTuple>,
    database: &Bound<'_, DeclaredAppDatabaseRecord>,
    registered_task_codes: BTreeMap<String, Vec<String>>,
    sent_at: &Bound<'_, PyAny>,
) -> PyResult<RerunInDecision> {
    pure_call_allowed()?;
    let sent_at: DateTime<Utc> = utc_instant(sent_at)?;
    let codes = self::registered_task_codes(registered_task_codes)?;
    let read = &read.get().read;
    let row = caller_row(read.statement(), row)?;
    Ok(
        match read.decide(&row, &codes, ClientFamily::Python, sent_at) {
            Ok(write) => RerunInDecision::Write(RerunInWritePrepared { write }),
            Err(stop) => RerunInDecision::Stopped(stop_record(
                stop,
                &database.get().declared(),
                read.command_id(),
            )),
        },
    )
}

/// The answer of `decode_rerun_in`.
pub enum RerunInAnswer {
    Queued(SendInQueued),
    Refused(RerunInErrorRecord),
}

impl<'py> IntoPyObject<'py> for RerunInAnswer {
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

/// The answer of `row`, the row that the caller's connection gave for the
/// statement of `write`, on the app database `database`. Pure.
pub fn rerun_in_answer(
    write: &RerunInWrite,
    row: &horsies_core::CallerRow,
    database: &DeclaredAppDatabase,
) -> RerunInAnswer {
    match write.answer(row) {
        Ok(RerunApplied::Enqueued { .. } | RerunApplied::KeyReplayed { .. }) => {
            RerunInAnswer::Queued(SendInQueued {
                command_id: write.command_id().as_uuid(),
            })
        }
        Err(stop) => RerunInAnswer::Refused(stop_record(stop, database, write.command_id())),
    }
}

/// The answer of the row of the second statement of a rerun (a tuple in
/// column order): `SendInQueued` (the rerun created its task, or the key
/// held the same command), or the record of the refusal. Pure. A row whose
/// length or value types do not fit the statement's columns raises
/// `CoreDefect`: the caller's reader is defective.
#[pyfunction(name = "decode_rerun_in")]
pub fn decode_rerun_in_function(
    write: &Bound<'_, RerunInWritePrepared>,
    row: &Bound<'_, PyTuple>,
    database: &Bound<'_, DeclaredAppDatabaseRecord>,
) -> PyResult<RerunInAnswer> {
    pure_call_allowed()?;
    let write = &write.get().write;
    let row = caller_row(write.statement(), row)?;
    Ok(rerun_in_answer(write, &row, &database.get().declared()))
}

/// The record of the failure of an app's handle that could not connect, for
/// a missing function or table (`missing`) whose line read could not start
/// (`error`). As the core's `ReleaseLineNotRead`: the transaction is
/// aborted, and the rerun can succeed when the cause of the connect clears.
/// Pure.
fn line_not_read_on_connect(
    database: &DeclaredAppDatabase,
    missing: SqlStateCode,
    error: &BrokerError,
) -> RerunInErrorRecord {
    let retry = match error.is_retryable() {
        true => SendInRetry::WhenCauseClears,
        false => SendInRetry::Never,
    };
    RerunInErrorRecord::LineNotRead(SendInLineNotRead {
        database: database.name().as_str().to_owned(),
        sql_state: missing.as_str().to_owned(),
        message: format!(
            "a rerun statement on app database {} met a missing function or table ({}), \
             and the release line read failed: the app's handle could not connect: {error}",
            database.name(),
            missing,
        ),
        transaction_after: CallerTransactionAfter::Aborted.wire_value(),
        retry: retry.wire_value(),
    })
}

/// The rerun error of a statement that the caller's driver failed with the
/// SQLSTATE `code` (`None`: the driver gave none), on the app database
/// `database`, with the state of the driver's connection after the error.
/// Only a missing function or table (`42883`, `42P01`) reads: the stored
/// release line, once, on the app's handle
/// (`PostgresBroker::caller_statement_failure`). Every other code is
/// `SendInStatementFailed` with no I/O. The caller's transaction is aborted
/// in every case.
pub async fn rerun_in_failure_operation(
    connection: BrokerConnection,
    database: DeclaredAppDatabase,
    code: Option<String>,
    driver_connection: DriverConnection,
) -> RerunInErrorRecord {
    let sql_state = driver_sql_state(code.as_deref(), driver_connection);
    let missing = match classify_send_in_failure(sql_state) {
        SendInFailure::Statement { sql_state } => {
            return rerun_error_record(RerunInError::StatementFailed {
                database: database.name().clone(),
                sql_state,
                driver_error: CallerDriverError,
            })
        }
        SendInFailure::MissingSchemaObject { sql_state } => sql_state,
    };
    match connection.broker().await {
        Ok(broker) => {
            let failure = broker
                .caller_statement_failure(
                    database.name().clone(),
                    SqlStateOf::Database(missing),
                    CallerDriverError,
                )
                .await;
            rerun_error_record(BridgeRerunError::from(failure))
        }
        Err(error) => line_not_read_on_connect(&database, missing, &error),
    }
}

/// The new task `new_task_id` of the rerun command: a rerun of
/// `source_task_id` in the chain rooted at `rerun_root_task_id`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunCommandEnqueuedRecord {
    pub new_task_id: Uuid,
    pub source_task_id: Uuid,
    pub rerun_root_task_id: Uuid,
}

/// The idempotency key held the task `existing_task_id` with the same
/// rerun command; the rerun created no task.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunCommandKeyReplayedRecord {
    pub existing_task_id: Uuid,
}

/// The answer of `CoreHandle.rerun_command_result`.
pub enum RerunCommandResultRecord {
    Enqueued(RerunCommandEnqueuedRecord),
    KeyReplayed(RerunCommandKeyReplayedRecord),
    Refused(RerunRefusalRecord),
    Pending(CommandPendingRecord),
    NotRecorded(CommandNotRecordedRecord),
    HandleFailed(CommandReadHandleFailedRecord),
    ReadFailed(CommandReadFailedRecord),
    AnswerUnreadable(CommandAnswerUnreadableRecord),
}

impl<'py> IntoPyObject<'py> for RerunCommandResultRecord {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Enqueued(record) => record.into_bound_py_any(py),
            Self::KeyReplayed(record) => record.into_bound_py_any(py),
            Self::Refused(record) => record.into_pyobject(py),
            Self::Pending(record) => record.into_bound_py_any(py),
            Self::NotRecorded(record) => record.into_bound_py_any(py),
            Self::HandleFailed(record) => record.into_bound_py_any(py),
            Self::ReadFailed(record) => record.into_bound_py_any(py),
            Self::AnswerUnreadable(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a rerun answer, or of the read error. Pure.
pub fn rerun_command_result_record(
    read: Result<CommandResult<RerunApplied, RerunRefused>, CommandReadError>,
) -> RerunCommandResultRecord {
    match read {
        Ok(CommandResult::Applied(RerunApplied::Enqueued {
            new_task_id,
            source_task_id,
            rerun_root_task_id,
        })) => RerunCommandResultRecord::Enqueued(RerunCommandEnqueuedRecord {
            new_task_id,
            source_task_id,
            rerun_root_task_id,
        }),
        Ok(CommandResult::Applied(RerunApplied::KeyReplayed { existing_task_id })) => {
            RerunCommandResultRecord::KeyReplayed(RerunCommandKeyReplayedRecord {
                existing_task_id,
            })
        }
        Ok(CommandResult::Refused(refusal)) => {
            RerunCommandResultRecord::Refused(refusal_record(refusal))
        }
        Ok(CommandResult::Pending) => RerunCommandResultRecord::Pending(CommandPendingRecord {}),
        Ok(CommandResult::NotRecorded) => {
            RerunCommandResultRecord::NotRecorded(CommandNotRecordedRecord {})
        }
        Err(error) => read_error_record(error),
    }
}

/// The record of a read error, with the core's text and retry rule. Pure.
fn read_error_record(error: CommandReadError) -> RerunCommandResultRecord {
    let message = error.to_string();
    let retry = error.retry().wire_value();
    match error {
        CommandReadError::AnswerUnreadable { detail, .. } => {
            RerunCommandResultRecord::AnswerUnreadable(CommandAnswerUnreadableRecord {
                detail,
                message,
            })
        }
        CommandReadError::HandleConnectFailed(_) => {
            RerunCommandResultRecord::HandleFailed(CommandReadHandleFailedRecord { message, retry })
        }
        CommandReadError::ReadFailed(_) => {
            RerunCommandResultRecord::ReadFailed(CommandReadFailedRecord { message, retry })
        }
    }
}

/// The answer of the rerun command `command_id`
/// (`PostgresBroker::rerun_command_answer`): one read on the app's handle.
/// Reads only; installs no schema.
pub async fn rerun_command_result_operation(
    connection: BrokerConnection,
    command_id: CommandId,
) -> RerunCommandResultRecord {
    let broker = match connection.broker().await {
        Ok(broker) => broker,
        Err(error) => {
            return read_error_record(CommandReadError::HandleConnectFailed(
                CommandReadHandleError::Open(error),
            ))
        }
    };
    rerun_command_result_record(broker.rerun_command_answer(command_id).await)
}

#[cfg(test)]
mod tests {
    use horsies_core::{
        rerun_command_result, InputDisposition, NotEligibleReason, RecordedRerunCommand,
        RefusalDetail, TaskAbsenceReason,
    };

    use super::*;

    const SOURCE: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00e1);
    const ROOT: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00e2);
    const OWNER: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00e3);

    fn command_id() -> CommandId {
        CommandId::mint().expect("the generator mints")
    }

    #[test]
    fn each_refusal_has_its_record_with_python_values() {
        assert!(matches!(
            refusal_record(RerunRefused::SourceLive {
                source_task_id: SOURCE
            }),
            RerunRefusalRecord::SourceLive(RerunSourceLiveRecord { source_task_id })
                if source_task_id == SOURCE
        ));
        assert!(matches!(
            refusal_record(RerunRefused::SourceAbsent {
                source_task_id: SOURCE,
                reason: TaskAbsenceReason::PredatesRetainedHistory,
            }),
            RerunRefusalRecord::SourceAbsent(RerunSourceAbsentRecord {
                reason: "PREDATES_RETAINED_HISTORY",
                ..
            })
        ));
        assert!(matches!(
            refusal_record(RerunRefused::NotEligible {
                source_task_id: SOURCE,
                reason: NotEligibleReason::WorkflowTask,
            }),
            RerunRefusalRecord::NotEligible(RerunNotEligibleRecord {
                reason: "WORKFLOW_TASK",
                ..
            })
        ));
        assert!(matches!(
            refusal_record(RerunRefused::InputUnavailable {
                source_task_id: SOURCE,
                disposition: InputDisposition::DeclinedByPolicy,
            }),
            RerunRefusalRecord::InputUnavailable(RerunInputUnavailableRecord {
                disposition: "DECLINED_BY_POLICY",
                ..
            })
        ));
        assert!(matches!(
            refusal_record(RerunRefused::SourceCorrupt {
                source_task_id: SOURCE,
                detail: RefusalDetail::of("bad\u{0}status"),
            }),
            RerunRefusalRecord::SourceCorrupt(RerunSourceCorruptRecord { ref detail, .. })
                if !detail.contains('\u{0}')
        ));
        assert!(matches!(
            refusal_record(RerunRefused::KeyConflict {
                source_task_id: SOURCE,
                owner_task_id: OWNER
            }),
            RerunRefusalRecord::KeyConflict(RerunKeyConflictRecord {
                source_task_id,
                owner_task_id,
            }) if source_task_id == SOURCE && owner_task_id == OWNER
        ));
        assert!(matches!(
            refusal_record(RerunRefused::RetentionClassNotRegistered {
                source_task_id: SOURCE,
                class_key: "standard_8d".to_owned()
            }),
            RerunRefusalRecord::ClassNotRegistered(RerunClassNotRegisteredRecord {
                ref class_key,
                ..
            }) if class_key == "standard_8d"
        ));
    }

    #[test]
    fn a_refusal_at_the_call_is_usable_and_carries_its_command_id() {
        let command_id = command_id();
        match rerun_error_record(RerunInError::Refused {
            command_id,
            refusal: RerunRefused::SourceLive {
                source_task_id: SOURCE,
            },
        }) {
            RerunInErrorRecord::Refused(record) => {
                assert_eq!(record.command_id, command_id.as_uuid());
                assert_eq!(record.transaction_after, "USABLE_ANSWER_WRITTEN");
                assert_eq!(record.retry, "WHEN_CAUSE_CLEARS");
                assert!(
                    record.message.contains(&command_id.to_string()),
                    "{}",
                    record.message
                );
            }
            _ => panic!("a refusal has its own record"),
        }
    }

    #[test]
    fn an_unregistered_class_writes_nothing_and_retries_in_a_new_transaction() {
        match rerun_error_record(RerunInError::Refused {
            command_id: command_id(),
            refusal: RerunRefused::RetentionClassNotRegistered {
                source_task_id: SOURCE,
                class_key: "standard_8d".to_owned(),
            },
        }) {
            RerunInErrorRecord::Refused(record) => {
                assert_eq!(record.transaction_after, "USABLE_NOTHING_WRITTEN");
                assert_eq!(record.retry, "IN_NEW_TRANSACTION");
            }
            _ => panic!("a refusal has its own record"),
        }
    }

    #[test]
    fn the_checks_of_the_read_row_leave_the_transaction_usable() {
        match rerun_error_record(RerunInError::TaskNotRegistered {
            task_name: "charge".to_owned(),
        }) {
            RerunInErrorRecord::TaskNotRegistered(record) => {
                assert_eq!(record.task_name, "charge");
                assert_eq!(record.transaction_after, "USABLE_NOTHING_WRITTEN");
                assert_eq!(record.retry, "NEVER");
                assert!(record.message.contains("'charge'"), "{}", record.message);
            }
            _ => panic!("an unregistered task has its own record"),
        }
        match rerun_error_record(RerunInError::RetryCodeNotDeclared {
            task_name: "charge".to_owned(),
            retry_code: "TRANSIENT".to_owned(),
        }) {
            RerunInErrorRecord::RetryCodeNotDeclared(record) => {
                assert_eq!(record.retry_code, "TRANSIENT");
                assert_eq!(record.transaction_after, "USABLE_NOTHING_WRITTEN");
            }
            _ => panic!("an undeclared retry code has its own record"),
        }
    }

    #[test]
    fn a_recorded_answer_has_its_record() {
        let command_id = command_id();
        assert!(matches!(
            rerun_command_result_record(rerun_command_result(
                command_id,
                RecordedRerunCommand::Task {
                    rerun_of_task_id: Some(SOURCE),
                    rerun_root_task_id: Some(ROOT),
                },
            )),
            RerunCommandResultRecord::Enqueued(RerunCommandEnqueuedRecord {
                source_task_id,
                rerun_root_task_id,
                ..
            }) if source_task_id == SOURCE && rerun_root_task_id == ROOT
        ));
        assert!(matches!(
            rerun_command_result_record(rerun_command_result(
                command_id,
                RecordedRerunCommand::NotRecorded,
            )),
            RerunCommandResultRecord::NotRecorded(_)
        ));
        assert!(matches!(
            rerun_command_result_record(rerun_command_result(
                command_id,
                RecordedRerunCommand::Task {
                    rerun_of_task_id: None,
                    rerun_root_task_id: None,
                },
            )),
            RerunCommandResultRecord::AnswerUnreadable(_)
        ));
    }
}
