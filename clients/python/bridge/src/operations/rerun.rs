//! The rerun in the caller's transaction: three pure functions of
//! `horsies._core` over the core's rerun steps
//! (`horsies_core::{rerun_read, prepare_rerun_write, decode_rerun_write}`).
//! The core builds each statement and decides the outcome; the Python caller
//! runs each statement on its own connection, so the rerun commits or rolls
//! back with the caller's own writes.
//!
//! A statement crosses as a frozen `PreparedStatement`: its text with a named
//! bind and a cast for each parameter (`CAST(:p1 AS uuid)`, the SQLAlchemy
//! `text()` form), one Python value per bind, and its result columns. The
//! caller passes the row back as a tuple in column order; a value of another
//! type than its column is a defect of the caller (`CoreDefect`). A uuid
//! column takes a `uuid.UUID` or its text: a psycopg connection that reads
//! uuid columns as text (`register_identity_text_reads`, the broker's own
//! engines) gives the text, as Python's `uuid_column_value` takes.
//!
//! The functions do no I/O and start no runtime; the fork and stop rules
//! apply, as for `mint_task_id`.

use std::collections::BTreeMap;

use chrono::{DateTime, Duration, Utc};
use horsies_core::{
    decode_rerun_write, named_bind, prepare_rerun_write, rerun_read, CallerRow, CallerStatement,
    CallerType, ClientFamily, DeclaredErrorCodes, EnqueueRetention, FailureCause,
    NotEligibleReason, RecordedFamily, RegisteredTaskCodes, RerunCommand, RerunEnqueuePolicy,
    RerunError, RerunPreparation, RerunRefusal, RerunWrite, RerunWriteOutcome, StatementValue,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyInt, PyString, PyTuple};
use pyo3::IntoPyObjectExt;
use uuid::Uuid;

use crate::core_failures::FailureException;
use crate::errors::{self, CoreDefect};
use crate::operations::arguments::{utc_instant, TraceArgument};
use crate::process_core;
use crate::IdMintRefused;

/// The family of every rerun that this module prepares.
const OWN_FAMILY: ClientFamily = ClientFamily::Python;

/// One rerun command. A naive `good_until` raises `TypeError`. `trace` is
/// `NoTraceCarrier` or the `TraceCarrier` of the caller's current context;
/// the new task stores it (`RerunCommand::with_trace`).
#[pyclass(module = "horsies._core", name = "RerunCommandRecord", frozen)]
pub struct RerunCommandArgument {
    command: RerunCommand,
}

#[pymethods]
impl RerunCommandArgument {
    #[new]
    #[pyo3(signature = (*, source_task_id, good_until, idempotency_key, trace))]
    fn new(
        source_task_id: Uuid,
        good_until: Option<&Bound<'_, PyAny>>,
        idempotency_key: Option<String>,
        trace: TraceArgument<'_>,
    ) -> PyResult<Self> {
        let good_until = match good_until {
            Some(value) => Some(utc_instant(value)?),
            None => None,
        };
        Ok(Self {
            command: RerunCommand::new(source_task_id, good_until, idempotency_key)
                .with_trace(trace.send_trace()),
        })
    }
}

/// The enqueue policy of the new task: its retention class key, whether it
/// keeps its input for a rerun, and the reservation window of an idempotency
/// key in microseconds. A window that is not above 0 or is above 30 days, or
/// a text that is not the key of a retention class, raises `ValueError`.
#[pyclass(module = "horsies._core", name = "RerunPolicyRecord", frozen)]
pub struct RerunPolicyArgument {
    policy: RerunEnqueuePolicy,
}

#[pymethods]
impl RerunPolicyArgument {
    #[new]
    #[pyo3(signature = (*, retention_class_key, retain_rerun_input, reservation_window_us))]
    fn new(
        retention_class_key: &str,
        retain_rerun_input: bool,
        reservation_window_us: i64,
    ) -> PyResult<Self> {
        let retention = EnqueueRetention::from_class_key(retention_class_key)
            .map_err(|refused| PyValueError::new_err(refused.to_string()))?;
        let policy = RerunEnqueuePolicy::new(
            retention,
            retain_rerun_input,
            Duration::microseconds(reservation_window_us),
        )
        .map_err(|refused| PyValueError::new_err(refused.to_string()))?;
        Ok(Self { policy })
    }
}

/// One statement for the caller's connection: `sql` (named binds with a
/// cast each), `parameters` (one value per bind, `p1` first), `columns`
/// (the result columns as (name, SQL type), in row order). A driver with
/// positional binds (psycopg) runs `positional_sql` with
/// `positional_parameters`.
#[pyclass(module = "horsies._core", name = "PreparedStatement", frozen)]
#[derive(Clone)]
pub struct PreparedStatementRecord {
    pub(crate) statement: CallerStatement,
}

#[pymethods]
impl PreparedStatementRecord {
    #[getter]
    fn name(&self) -> &'static str {
        self.statement.name()
    }

    #[getter]
    fn sql(&self) -> String {
        self.statement.named_sql().to_owned()
    }

    #[getter]
    fn parameters<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let parameters = PyDict::new(py);
        for (index, value) in self.statement.parameters().iter().enumerate() {
            parameters.set_item(named_bind(index + 1), python_value(py, value)?)?;
        }
        Ok(parameters)
    }

    /// The SQL text with the PostgreSQL placeholders `$1`, `$2`, ..., with a
    /// cast on each, for a driver that sends positional parameters
    /// (psycopg's `RawCursor`).
    #[getter]
    fn positional_sql(&self) -> String {
        self.statement.sql().to_owned()
    }

    /// One value per placeholder of `positional_sql`, `$1` first.
    #[getter]
    fn positional_parameters<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyAny>>> {
        self.statement
            .parameters()
            .iter()
            .map(|value| python_value(py, value))
            .collect()
    }

    #[getter]
    fn columns(&self) -> Vec<(&'static str, &'static str)> {
        self.statement
            .columns()
            .iter()
            .map(|column| (column.name, column.value_type.sql_name()))
            .collect()
    }
}

/// The Python value of one parameter.
fn python_value<'py>(py: Python<'py>, value: &StatementValue) -> PyResult<Bound<'py, PyAny>> {
    match value {
        StatementValue::Bool(value) => (*value).into_bound_py_any(py),
        StatementValue::Int2(value) => (*value).into_bound_py_any(py),
        StatementValue::Int4(value) => (*value).into_bound_py_any(py),
        StatementValue::Int8(value) => (*value).into_bound_py_any(py),
        StatementValue::Text(value) => value.as_str().into_bound_py_any(py),
        StatementValue::Bytea(value) => Ok(PyBytes::new(py, value).into_any()),
        StatementValue::Uuid(value) => (*value).into_bound_py_any(py),
        StatementValue::Timestamptz(value) => (*value).into_bound_py_any(py),
        StatementValue::Null(_) => Ok(py.None().into_bound(py)),
    }
}

/// The row that the caller read for `statement`, by the declared column
/// types. A row of another length, or a value of another type than its
/// column, is a defect of the caller: `CoreDefect` names the statement and
/// the column.
pub(crate) fn caller_row(
    statement: &CallerStatement,
    row: &Bound<'_, PyTuple>,
) -> PyResult<CallerRow> {
    let columns = statement.columns();
    if row.len() != columns.len() {
        return Err(CoreDefect::new_err(format!(
            "statement `{}` has {} result columns; the row has {} values",
            statement.name(),
            columns.len(),
            row.len()
        )));
    }
    let mut values = Vec::with_capacity(columns.len());
    for (cell, column) in row.iter().zip(columns) {
        let value = statement_value(&cell, column.value_type).map_err(|cause| {
            CoreDefect::new_err(format!(
                "statement `{}` column `{}` is {}: {cause}",
                statement.name(),
                column.name,
                column.value_type.sql_name()
            ))
        })?;
        values.push(value);
    }
    Ok(CallerRow::new(values))
}

/// One cell as a value of `value_type`; `None` is SQL `NULL`. A uuid column
/// takes a `uuid.UUID` or the text of a UUID. The refusal names what the cell
/// holds.
fn statement_value(
    cell: &Bound<'_, PyAny>,
    value_type: CallerType,
) -> Result<StatementValue, String> {
    if cell.is_none() {
        return Ok(StatementValue::Null(value_type));
    }
    let held = || match cell.get_type().name() {
        Ok(name) => format!("the row holds a {name}"),
        Err(_) => "the row holds a value of an unknown type".to_owned(),
    };
    match value_type {
        CallerType::Bool => match cell.is_instance_of::<PyBool>() {
            true => cell
                .extract::<bool>()
                .map(StatementValue::Bool)
                .map_err(|_| held()),
            false => Err(held()),
        },
        CallerType::Int2 | CallerType::Int4 | CallerType::Int8 => {
            match (
                cell.is_instance_of::<PyInt>(),
                cell.is_instance_of::<PyBool>(),
            ) {
                (true, false) => integer_value(cell, value_type).ok_or_else(held),
                (true, true) | (false, _) => Err(held()),
            }
        }
        CallerType::Text => match cell.is_instance_of::<PyString>() {
            true => cell
                .extract::<String>()
                .map(StatementValue::Text)
                .map_err(|_| held()),
            false => Err(held()),
        },
        CallerType::Bytea => match cell.cast::<PyBytes>() {
            Ok(bytes) => Ok(StatementValue::Bytea(bytes.as_bytes().to_vec())),
            Err(_) => Err(held()),
        },
        CallerType::Uuid => match cell.is_instance_of::<PyString>() {
            true => {
                let text = cell.extract::<String>().map_err(|_| held())?;
                Uuid::parse_str(&text)
                    .map(StatementValue::Uuid)
                    .map_err(|error| format!("the row holds a str that is not a UUID: {error}"))
            }
            false => cell
                .extract::<Uuid>()
                .map(StatementValue::Uuid)
                .map_err(|_| held()),
        },
        CallerType::Timestamptz => utc_instant(cell)
            .map(StatementValue::Timestamptz)
            .map_err(|_| held()),
    }
}

/// An `int` cell of an integer column, or `None` when it does not fit.
fn integer_value(cell: &Bound<'_, PyAny>, value_type: CallerType) -> Option<StatementValue> {
    match value_type {
        CallerType::Int2 => cell.extract::<i16>().ok().map(StatementValue::Int2),
        CallerType::Int4 => cell.extract::<i32>().ok().map(StatementValue::Int4),
        CallerType::Int8 => cell.extract::<i64>().ok().map(StatementValue::Int8),
        CallerType::Bool
        | CallerType::Text
        | CallerType::Bytea
        | CallerType::Uuid
        | CallerType::Timestamptz => None,
    }
}

/// The write of a rerun: run `statement`, then pass its row to
/// `decode_rerun_write`. `new_task_id` is the id minted for the new task.
#[pyclass(module = "horsies._core", frozen)]
pub struct RerunWriteRecord {
    write: RerunWrite,
}

#[pymethods]
impl RerunWriteRecord {
    #[getter]
    fn statement(&self) -> PreparedStatementRecord {
        PreparedStatementRecord {
            statement: self.write.statement().clone(),
        }
    }

    #[getter]
    fn new_task_id(&self) -> Uuid {
        self.write.new_task_id()
    }
}

/// The source is live; its own lifecycle owns its retry. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunSourceLiveRecord {
    pub task_id: Uuid,
}

/// No live or history record has the source id; `reason` is
/// `PREDATES_RETAINED_HISTORY`, `WITHIN_RETAINED_HISTORY` or `NOT_CLASSIFIED`.
/// Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunSourceAbsentRecord {
    pub task_id: Uuid,
    pub reason: &'static str,
}

/// The source history row does not decode; `detail` names why. Nothing
/// written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunSourceCorruptRecord {
    pub task_id: Uuid,
    pub detail: String,
}

/// The source is not eligible; `reason` is `COMPLETED_SOURCE` or
/// `WORKFLOW_TASK`. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunNotEligibleRecord {
    pub task_id: Uuid,
    pub reason: &'static str,
}

/// The source stores no input envelope; `disposition` is its stored reason.
/// Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInputUnavailableRecord {
    pub task_id: Uuid,
    pub disposition: String,
}

/// The stored envelope, its input or its options fail their checks;
/// `detail` names why. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunInputCorruptRecord {
    pub task_id: Uuid,
    pub detail: String,
}

/// The new task's retention class has no class row. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunClassNotRegistered {
    pub class_key: String,
}

/// The database records another client family (`stored` is `RUST` or
/// `TYPESCRIPT`) or none (`stored` is `None`). Nothing written. `message`
/// names both.
/// `exception` is the refusal, a `CorePreconditionFailed` with the subject
/// `rerun_task_in`, not retryable.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunClientFamilyMismatch {
    pub stored: Option<&'static str>,
    pub message: String,
    pub exception: FailureException,
}

/// The family row of the database holds a value that is not a client family
/// (`stored`): corrupt stored data. Nothing written. `message` names the
/// table, the column and the value. `exception` is the refusal, a
/// `CoreContractViolation` with the subject `rerun_task_in`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunUnknownStoredFamily {
    pub stored: String,
    pub message: String,
    pub exception: FailureException,
}

/// The subject of the exception of a refused rerun.
const RERUN_SUBJECT: &str = "rerun_task_in";

/// The idempotency key is not valid; `cause` names why. Nothing written.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunIdempotencyKeyRefused {
    pub cause: String,
}

/// The stored retry list of the source names the custom code `code`, and
/// the task `task_name` of the calling app does not declare it
/// (`RETRY_CODE_NOT_DECLARED`). Nothing written. `message` names both.
/// `exception` is the refusal, a `CorePreconditionFailed` with the subject
/// `rerun_task`, not retryable.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunRetryCodeNotDeclared {
    pub task_name: String,
    pub retry_code: String,
    pub message: String,
    pub exception: FailureException,
}

/// The stored retry list of the source names a custom code, and the calling
/// app does not register the task `task_name` (`TASK_NOT_REGISTERED`).
/// Nothing written. `message` names the task. `exception` is the refusal, a
/// `CorePreconditionFailed` with the subject `rerun_task`, not retryable.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunTaskNotRegistered {
    pub task_name: String,
    pub message: String,
    pub exception: FailureException,
}

/// The new task exists: this write, or this write already run in the
/// caller's transaction.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunEnqueuedRecord {
    pub new_task_id: Uuid,
    pub source_task_id: Uuid,
    pub rerun_root_task_id: Uuid,
}

/// The idempotency key already holds this rerun command, as `existing_task_id`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunKeyReplayRecord {
    pub existing_task_id: Uuid,
}

/// The idempotency key holds another command (the source's own included),
/// as `owner_task_id`.
#[pyclass(module = "horsies._core", frozen, get_all)]
#[derive(Clone, Debug)]
pub struct RerunKeyConflictRecord {
    pub task_id: Uuid,
    pub owner_task_id: Uuid,
}

/// What the read's row decides.
pub enum PreparationRecord {
    Write(RerunWriteRecord),
    SourceLive(RerunSourceLiveRecord),
    SourceAbsent(RerunSourceAbsentRecord),
    SourceCorrupt(RerunSourceCorruptRecord),
    NotEligible(RerunNotEligibleRecord),
    InputUnavailable(RerunInputUnavailableRecord),
    InputCorrupt(RerunInputCorruptRecord),
    ClassNotRegistered(RerunClassNotRegistered),
    ClientFamilyMismatch(RerunClientFamilyMismatch),
    UnknownStoredFamily(RerunUnknownStoredFamily),
    IdempotencyKeyRefused(RerunIdempotencyKeyRefused),
    RetryCodeNotDeclared(RerunRetryCodeNotDeclared),
    TaskNotRegistered(RerunTaskNotRegistered),
    IdMintRefused(IdMintRefused),
}

impl<'py> IntoPyObject<'py> for PreparationRecord {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Write(record) => record.into_bound_py_any(py),
            Self::SourceLive(record) => record.into_bound_py_any(py),
            Self::SourceAbsent(record) => record.into_bound_py_any(py),
            Self::SourceCorrupt(record) => record.into_bound_py_any(py),
            Self::NotEligible(record) => record.into_bound_py_any(py),
            Self::InputUnavailable(record) => record.into_bound_py_any(py),
            Self::InputCorrupt(record) => record.into_bound_py_any(py),
            Self::ClassNotRegistered(record) => record.into_bound_py_any(py),
            Self::ClientFamilyMismatch(record) => record.into_bound_py_any(py),
            Self::UnknownStoredFamily(record) => record.into_bound_py_any(py),
            Self::IdempotencyKeyRefused(record) => record.into_bound_py_any(py),
            Self::RetryCodeNotDeclared(record) => record.into_bound_py_any(py),
            Self::TaskNotRegistered(record) => record.into_bound_py_any(py),
            Self::IdMintRefused(record) => record.into_bound_py_any(py),
        }
    }
}

/// The outcome of a rerun write.
pub enum WriteOutcomeRecord {
    Enqueued(RerunEnqueuedRecord),
    KeyReplay(RerunKeyReplayRecord),
    KeyConflict(RerunKeyConflictRecord),
}

impl<'py> IntoPyObject<'py> for WriteOutcomeRecord {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        match self {
            Self::Enqueued(record) => record.into_bound_py_any(py),
            Self::KeyReplay(record) => record.into_bound_py_any(py),
            Self::KeyConflict(record) => record.into_bound_py_any(py),
        }
    }
}

/// The record of a refusal. Pure.
fn refusal_record(refusal: RerunRefusal) -> PreparationRecord {
    match refusal {
        RerunRefusal::SourceLive { task_id } => {
            PreparationRecord::SourceLive(RerunSourceLiveRecord { task_id })
        }
        RerunRefusal::SourceAbsent { task_id, reason } => {
            PreparationRecord::SourceAbsent(RerunSourceAbsentRecord {
                task_id,
                reason: reason.as_str(),
            })
        }
        RerunRefusal::SourceCorrupt { task_id, detail } => {
            PreparationRecord::SourceCorrupt(RerunSourceCorruptRecord { task_id, detail })
        }
        RerunRefusal::NotEligible { task_id, reason } => {
            PreparationRecord::NotEligible(RerunNotEligibleRecord {
                task_id,
                reason: not_eligible_text(reason),
            })
        }
        RerunRefusal::InputUnavailable {
            task_id,
            disposition,
        } => PreparationRecord::InputUnavailable(RerunInputUnavailableRecord {
            task_id,
            disposition,
        }),
        RerunRefusal::InputCorrupt { task_id, detail } => {
            PreparationRecord::InputCorrupt(RerunInputCorruptRecord { task_id, detail })
        }
    }
}

/// Python's `NotEligibleReason` value. Pure.
fn not_eligible_text(reason: NotEligibleReason) -> &'static str {
    match reason {
        NotEligibleReason::CompletedSource => "COMPLETED_SOURCE",
        NotEligibleReason::WorkflowTask => "WORKFLOW_TASK",
    }
}

/// The record of what the read's row decides. Pure.
fn preparation_record(preparation: RerunPreparation) -> PreparationRecord {
    match preparation {
        RerunPreparation::Write(write) => PreparationRecord::Write(RerunWriteRecord { write }),
        RerunPreparation::Refused(refusal) => refusal_record(refusal),
        RerunPreparation::ClassNotRegistered { class_key } => {
            PreparationRecord::ClassNotRegistered(RerunClassNotRegistered { class_key })
        }
        RerunPreparation::ClientFamilyMismatch { stored, own } => {
            let message = format!(
                "rerun refused: this database was installed by {stored}; this is the {} client",
                own.as_str()
            );
            PreparationRecord::ClientFamilyMismatch(RerunClientFamilyMismatch {
                stored: match stored {
                    RecordedFamily::Recorded(family) => Some(family.as_str()),
                    RecordedFamily::NotRecorded => None,
                },
                exception: FailureException::new(
                    RERUN_SUBJECT,
                    message.clone(),
                    false,
                    FailureCause::PreconditionFailed,
                ),
                message,
            })
        }
        RerunPreparation::UnknownStoredFamily(unknown) => {
            let message = format!("rerun refused: {unknown}");
            PreparationRecord::UnknownStoredFamily(RerunUnknownStoredFamily {
                exception: FailureException::new(
                    RERUN_SUBJECT,
                    message.clone(),
                    false,
                    FailureCause::ContractViolation,
                ),
                message,
                stored: unknown.stored,
            })
        }
        RerunPreparation::IdempotencyKeyRefused(refused) => {
            PreparationRecord::IdempotencyKeyRefused(RerunIdempotencyKeyRefused {
                cause: refused.to_string(),
            })
        }
        RerunPreparation::RetryCodeNotDeclared {
            task_name,
            retry_code,
        } => {
            let message = RerunError::RetryCodeNotDeclared {
                task_name: task_name.clone(),
                retry_code: retry_code.clone(),
            }
            .to_string();
            PreparationRecord::RetryCodeNotDeclared(RerunRetryCodeNotDeclared {
                task_name,
                retry_code,
                exception: precondition_failed(&message),
                message,
            })
        }
        RerunPreparation::TaskNotRegistered { task_name } => {
            let message = RerunError::TaskNotRegistered {
                task_name: task_name.clone(),
            }
            .to_string();
            PreparationRecord::TaskNotRegistered(RerunTaskNotRegistered {
                task_name,
                exception: precondition_failed(&message),
                message,
            })
        }
        RerunPreparation::IdMintRefused(refused) => {
            PreparationRecord::IdMintRefused(IdMintRefused {
                cause: refused.to_string(),
            })
        }
    }
}

/// The `CorePreconditionFailed` of a refused rerun with `message`, not
/// retryable: the call meets it again until the caller changes its app.
/// Pure.
fn precondition_failed(message: &str) -> FailureException {
    FailureException::new(
        RERUN_SUBJECT,
        message.to_owned(),
        false,
        FailureCause::PreconditionFailed,
    )
}

/// The declared custom codes of the calling app's tasks, from the map
/// `tasks` of task name to code texts. Pure.
///
/// Errors: `ValueError` naming the task and the refused codes, for a code
/// set that the core refuses (`DeclaredErrorCodes::parse`): a text outside
/// the code-text rule, the name of a built-in code, or a repeated code.
fn registered_task_codes(tasks: BTreeMap<String, Vec<String>>) -> PyResult<RegisteredTaskCodes> {
    let mut parsed: BTreeMap<String, DeclaredErrorCodes> = BTreeMap::new();
    for (task_name, codes) in tasks {
        let declared = DeclaredErrorCodes::parse(&codes).map_err(|refused| {
            PyValueError::new_err(format!(
                "registered_task_codes of task '{task_name}': {refused}"
            ))
        })?;
        let _absent = parsed.insert(task_name, declared);
    }
    Ok(RegisteredTaskCodes::new(parsed))
}

/// The record of a write outcome. Pure.
fn write_outcome_record(outcome: &RerunWriteOutcome) -> WriteOutcomeRecord {
    match *outcome {
        RerunWriteOutcome::Enqueued {
            new_task_id,
            source_task_id,
            rerun_root_task_id,
        } => WriteOutcomeRecord::Enqueued(RerunEnqueuedRecord {
            new_task_id,
            source_task_id,
            rerun_root_task_id,
        }),
        RerunWriteOutcome::KeyReplay { existing_task_id } => {
            WriteOutcomeRecord::KeyReplay(RerunKeyReplayRecord { existing_task_id })
        }
        RerunWriteOutcome::KeyConflict {
            task_id,
            owner_task_id,
        } => WriteOutcomeRecord::KeyConflict(RerunKeyConflictRecord {
            task_id,
            owner_task_id,
        }),
    }
}

/// Refuses a pure call in a forked or stopped core process.
pub(crate) fn pure_call_allowed() -> PyResult<()> {
    match process_core::pure_call_refusal() {
        Some(refusal) => Err(errors::refusal_error(refusal)),
        None => Ok(()),
    }
}

/// The source read of a rerun (`horsies_rerun_source_read`) as a
/// `PreparedStatement`. Pure: no I/O, and it starts no runtime.
#[pyfunction(name = "rerun_read")]
pub fn rerun_read_function(
    command: &Bound<'_, RerunCommandArgument>,
    policy: &Bound<'_, RerunPolicyArgument>,
) -> PyResult<PreparedStatementRecord> {
    pure_call_allowed()?;
    Ok(PreparedStatementRecord {
        statement: rerun_read(&command.get().command, &policy.get().policy),
    })
}

/// Decide the rerun from the row of `read` (a tuple in column order):
/// `RerunWriteRecord`, a refusal record, `RerunClassNotRegistered`,
/// `RerunClientFamilyMismatch`, `RerunUnknownStoredFamily`,
/// `RerunIdempotencyKeyRefused`, `RerunRetryCodeNotDeclared`,
/// `RerunTaskNotRegistered` or `IdMintRefused`.
/// `registered_task_codes` maps the name of each task that the calling app
/// registers to the custom codes that it declares; the stored retry list of
/// the source is checked against it. `sent_at` is the send instant of the
/// new task (aware). Pure apart from the id mint. A row that does not fit
/// the read's columns raises `CoreDefect`; a code set that the core refuses
/// raises `ValueError`.
#[pyfunction(name = "prepare_rerun_write")]
#[pyo3(signature = (read, row, command, policy, *, registered_task_codes, sent_at))]
pub fn prepare_rerun_write_function(
    read: &Bound<'_, PreparedStatementRecord>,
    row: &Bound<'_, PyTuple>,
    command: &Bound<'_, RerunCommandArgument>,
    policy: &Bound<'_, RerunPolicyArgument>,
    registered_task_codes: BTreeMap<String, Vec<String>>,
    sent_at: &Bound<'_, PyAny>,
) -> PyResult<PreparationRecord> {
    pure_call_allowed()?;
    let sent_at: DateTime<Utc> = utc_instant(sent_at)?;
    let codes = self::registered_task_codes(registered_task_codes)?;
    let read = &read.get().statement;
    let caller_row = caller_row(read, row)?;
    let preparation = prepare_rerun_write(
        read,
        &caller_row,
        &command.get().command,
        &policy.get().policy,
        &codes,
        OWN_FAMILY,
        sent_at,
    )
    .map_err(|defect| CoreDefect::new_err(defect.to_string()))?;
    Ok(preparation_record(preparation))
}

/// The outcome of the row of `write` (a tuple in column order):
/// `RerunEnqueuedRecord`, `RerunKeyReplayRecord` or `RerunKeyConflictRecord`.
/// Pure. A row that does not fit the write's columns raises `CoreDefect`; an
/// answer that contradicts the minted id raises `PanicException`.
#[pyfunction(name = "decode_rerun_write")]
pub fn decode_rerun_write_function(
    write: &Bound<'_, RerunWriteRecord>,
    row: &Bound<'_, PyTuple>,
) -> PyResult<WriteOutcomeRecord> {
    pure_call_allowed()?;
    let write = &write.get().write;
    let caller_row = caller_row(write.statement(), row)?;
    let outcome = decode_rerun_write(write, &caller_row)
        .map_err(|defect| CoreDefect::new_err(defect.to_string()))?;
    Ok(write_outcome_record(&outcome))
}

#[cfg(test)]
mod tests {
    use horsies_core::{IdempotencyKeyError, TaskAbsenceReason, UnknownStoredFamily, Uuid7Error};

    use super::*;

    const SOURCE: Uuid = Uuid::from_u128(0x0190_f0f0_0000_7000_8000_0000_0000_00e0);

    /// A connection that reads uuid columns as text gives the UUID's text;
    /// the cell is the uuid, as a `uuid.UUID` is. Any other text or type is
    /// a defect of the caller.
    #[test]
    fn a_uuid_column_takes_a_uuid_or_its_text() {
        Python::initialize();
        Python::attach(|py| {
            let value = |source: &str| {
                py.eval(&std::ffi::CString::new(source).expect("no NUL"), None, None)
                    .expect("the expression evaluates")
            };
            for source in [
                format!("'{SOURCE}'"),
                format!("__import__('uuid').UUID('{SOURCE}')"),
            ] {
                assert!(
                    matches!(
                        statement_value(&value(&source), CallerType::Uuid),
                        Ok(StatementValue::Uuid(id)) if id == SOURCE
                    ),
                    "{source}"
                );
            }
            assert!(matches!(
                statement_value(&value("'not-a-uuid'"), CallerType::Uuid),
                Err(ref held) if held.starts_with("the row holds a str that is not a UUID")
            ));
            assert!(matches!(
                statement_value(&value("7"), CallerType::Uuid),
                Err(ref held) if held == "the row holds a int"
            ));
        });
    }

    #[test]
    fn each_refusal_has_its_record_with_python_values() {
        assert!(matches!(
            refusal_record(RerunRefusal::SourceAbsent {
                task_id: SOURCE,
                reason: TaskAbsenceReason::PredatesRetainedHistory,
            }),
            PreparationRecord::SourceAbsent(RerunSourceAbsentRecord {
                reason: "PREDATES_RETAINED_HISTORY",
                ..
            })
        ));
        assert!(matches!(
            refusal_record(RerunRefusal::NotEligible {
                task_id: SOURCE,
                reason: NotEligibleReason::WorkflowTask,
            }),
            PreparationRecord::NotEligible(RerunNotEligibleRecord {
                reason: "WORKFLOW_TASK",
                ..
            })
        ));
        assert_eq!(
            not_eligible_text(NotEligibleReason::CompletedSource),
            "COMPLETED_SOURCE"
        );
        assert!(matches!(
            refusal_record(RerunRefusal::SourceLive { task_id: SOURCE }),
            PreparationRecord::SourceLive(RerunSourceLiveRecord { task_id }) if task_id == SOURCE
        ));
        assert!(matches!(
            refusal_record(RerunRefusal::InputCorrupt {
                task_id: SOURCE,
                detail: "digest".to_owned(),
            }),
            PreparationRecord::InputCorrupt(RerunInputCorruptRecord { ref detail, .. })
                if detail == "digest"
        ));
    }

    #[test]
    fn the_preconditions_have_their_records() {
        assert!(matches!(
            preparation_record(RerunPreparation::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(ClientFamily::Rust),
                own: ClientFamily::Python,
            }),
            PreparationRecord::ClientFamilyMismatch(RerunClientFamilyMismatch {
                stored: Some("RUST"),
                ref message,
                ..
            }) if message.contains("the RUST client") && message.contains("PYTHON")
        ));
        assert!(matches!(
            preparation_record(RerunPreparation::ClientFamilyMismatch {
                stored: RecordedFamily::Recorded(ClientFamily::TypeScript),
                own: ClientFamily::Python,
            }),
            PreparationRecord::ClientFamilyMismatch(RerunClientFamilyMismatch {
                stored: Some("TYPESCRIPT"),
                ref message,
                ..
            }) if message.contains("the TYPESCRIPT client") && message.contains("PYTHON")
        ));
        assert!(matches!(
            preparation_record(RerunPreparation::ClientFamilyMismatch {
                stored: RecordedFamily::NotRecorded,
                own: ClientFamily::Python,
            }),
            PreparationRecord::ClientFamilyMismatch(RerunClientFamilyMismatch { stored: None, .. })
        ));
        match preparation_record(RerunPreparation::UnknownStoredFamily(UnknownStoredFamily {
            stored: "GO".to_owned(),
        })) {
            PreparationRecord::UnknownStoredFamily(record) => {
                assert_eq!(record.stored, "GO");
                assert!(
                    record
                        .message
                        .contains("horsies_client_family.family holds \"GO\""),
                    "{}",
                    record.message
                );
                assert_eq!(
                    record.exception,
                    FailureException::new(
                        RERUN_SUBJECT,
                        record.message.clone(),
                        false,
                        FailureCause::ContractViolation,
                    )
                );
            }
            _ => panic!("an unknown stored family has its own record"),
        }
        assert!(matches!(
            preparation_record(RerunPreparation::IdempotencyKeyRefused(
                IdempotencyKeyError::Empty {
                    label: "idempotency key"
                }
            )),
            PreparationRecord::IdempotencyKeyRefused(RerunIdempotencyKeyRefused { ref cause })
                if cause.contains("must be non-empty")
        ));
        assert!(matches!(
            preparation_record(RerunPreparation::IdMintRefused(Uuid7Error::ClockOutOfRange)),
            PreparationRecord::IdMintRefused(_)
        ));
        assert!(matches!(
            preparation_record(RerunPreparation::ClassNotRegistered {
                class_key: "standard_8d".to_owned()
            }),
            PreparationRecord::ClassNotRegistered(RerunClassNotRegistered { ref class_key })
                if class_key == "standard_8d"
        ));
    }

    #[test]
    fn the_retry_code_refusals_have_their_records() {
        match preparation_record(RerunPreparation::RetryCodeNotDeclared {
            task_name: "charge".to_owned(),
            retry_code: "TRANSIENT".to_owned(),
        }) {
            PreparationRecord::RetryCodeNotDeclared(record) => {
                assert_eq!(record.task_name, "charge");
                assert_eq!(record.retry_code, "TRANSIENT");
                assert!(
                    record.message.contains("'charge'") && record.message.contains("'TRANSIENT'"),
                    "{}",
                    record.message
                );
                assert_eq!(record.exception, precondition_failed(&record.message));
            }
            _ => panic!("an undeclared retry code has its own record"),
        }
        match preparation_record(RerunPreparation::TaskNotRegistered {
            task_name: "charge".to_owned(),
        }) {
            PreparationRecord::TaskNotRegistered(record) => {
                assert_eq!(record.task_name, "charge");
                assert!(record.message.contains("'charge'"), "{}", record.message);
                assert_eq!(record.exception, precondition_failed(&record.message));
            }
            _ => panic!("an unregistered task has its own record"),
        }
    }

    #[test]
    fn a_registered_code_set_that_the_core_refuses_is_a_value_error() {
        Python::initialize();
        Python::attach(|py| {
            let accepted = registered_task_codes(BTreeMap::from([(
                "charge".to_owned(),
                vec!["TRANSIENT".to_owned()],
            )]))
            .expect("a valid code set");
            assert!(matches!(
                accepted.of("charge"),
                horsies_core::DeclaredCodes::Registered { custom }
                    if custom.get("TRANSIENT").is_some()
            ));
            let refused = registered_task_codes(BTreeMap::from([(
                "charge".to_owned(),
                vec!["DATABASE_ERROR".to_owned()],
            )]))
            .expect_err("a built-in name is not a custom code");
            assert!(refused.is_instance_of::<PyValueError>(py));
            assert!(refused.to_string().contains("task 'charge'"), "{refused}");
        });
    }

    #[test]
    fn each_write_outcome_has_its_record() {
        assert!(matches!(
            write_outcome_record(&RerunWriteOutcome::KeyReplay {
                existing_task_id: SOURCE
            }),
            WriteOutcomeRecord::KeyReplay(RerunKeyReplayRecord { existing_task_id })
                if existing_task_id == SOURCE
        ));
        assert!(matches!(
            write_outcome_record(&RerunWriteOutcome::KeyConflict {
                task_id: SOURCE,
                owner_task_id: SOURCE,
            }),
            WriteOutcomeRecord::KeyConflict(_)
        ));
    }

    #[test]
    fn the_read_statement_has_named_binds_and_its_columns() {
        let command = RerunCommand::new(SOURCE, None, None);
        let policy = RerunEnqueuePolicy::new(EnqueueRetention::Forever, true, Duration::hours(24))
            .expect("a valid policy");
        let record = PreparedStatementRecord {
            statement: rerun_read(&command, &policy),
        };
        assert!(record
            .sql()
            .ends_with("horsies_rerun_source_read(CAST(:p1 AS uuid), CAST(:p2 AS text))"));
        let columns = record.columns();
        assert_eq!(columns.len(), 19);
        assert_eq!(columns[0], ("class_registered", "bool"));
        assert_eq!(columns[1], ("client_family", "text"));
    }

    #[test]
    fn row_cells_convert_by_their_column_type() {
        Python::initialize();
        Python::attach(|py| {
            let none = py.None().into_bound(py);
            assert_eq!(
                statement_value(&none, CallerType::Int4),
                Ok(StatementValue::Null(CallerType::Int4))
            );
            let flag = true.into_bound_py_any(py).expect("a bool");
            assert_eq!(
                statement_value(&flag, CallerType::Bool),
                Ok(StatementValue::Bool(true))
            );
            assert!(statement_value(&flag, CallerType::Int4).is_err());
            let number = 7_i64.into_bound_py_any(py).expect("an int");
            assert_eq!(
                statement_value(&number, CallerType::Int2),
                Ok(StatementValue::Int2(7))
            );
            let large = 70_000_i64.into_bound_py_any(py).expect("an int");
            assert!(statement_value(&large, CallerType::Int2).is_err());
            let text = "x".into_bound_py_any(py).expect("a str");
            assert!(statement_value(&text, CallerType::Bytea).is_err());
            let bytes = PyBytes::new(py, b"ab").into_any();
            assert_eq!(
                statement_value(&bytes, CallerType::Bytea),
                Ok(StatementValue::Bytea(b"ab".to_vec()))
            );
        });
    }
}
