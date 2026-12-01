//! The statements and the values of a rerun that a Python caller runs on its
//! own connection: the rerun command and policy records, the
//! `PreparedStatement` record, and the reader of a row that the caller
//! passes back. The steps of the rerun in the caller's transaction are in
//! `rerun_in.rs`.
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

use chrono::Duration;
use horsies_core::{
    named_bind, CallerRow, CallerStatement, CallerType, DeclaredErrorCodes, EnqueueRetention,
    RegisteredTaskCodes, RerunCommand, RerunEnqueuePolicy, StatementValue,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDict, PyInt, PyString, PyTuple};
use pyo3::IntoPyObjectExt;
use uuid::Uuid;

use crate::errors::{self, CoreDefect};
use crate::operations::arguments::{utc_instant, TraceArgument};
use crate::process_core;

/// One rerun command. A naive `good_until` raises `TypeError`. `trace` is
/// `NoTraceCarrier` or the `TraceCarrier` of the caller's current context;
/// the new task stores it (`RerunCommand::with_trace`).
#[pyclass(module = "horsies._core", name = "RerunCommandRecord", frozen)]
pub struct RerunCommandArgument {
    command: RerunCommand,
}

impl RerunCommandArgument {
    /// The core's rerun command.
    pub(crate) fn command(&self) -> &RerunCommand {
        &self.command
    }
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

impl RerunPolicyArgument {
    /// The core's enqueue policy of the new task.
    pub(crate) fn policy(&self) -> &RerunEnqueuePolicy {
        &self.policy
    }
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

/// The declared custom codes of the calling app's tasks, from the map
/// `tasks` of task name to code texts. Pure.
///
/// Errors: `ValueError` naming the task and the refused codes, for a code
/// set that the core refuses (`DeclaredErrorCodes::parse`): a text outside
/// the code-text rule, the name of a built-in code, or a repeated code.
pub(crate) fn registered_task_codes(
    tasks: BTreeMap<String, Vec<String>>,
) -> PyResult<RegisteredTaskCodes> {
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

/// Refuses a pure call in a forked or stopped core process.
pub(crate) fn pure_call_allowed() -> PyResult<()> {
    match process_core::pure_call_refusal() {
        Some(refusal) => Err(errors::refusal_error(refusal)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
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
