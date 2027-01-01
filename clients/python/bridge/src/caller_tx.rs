//! `CallerTransaction` adapters for async and blocking Python database drivers
//! (`asyncpg`, `psycopg`, SQLAlchemy sync/async).
//!
//! - `AsyncPyCallerTransaction` schedules each `CallerStatement` onto the
//!   caller's own `asyncio` event loop via `loop.call_soon_threadsafe`, so
//!   loop-affine connections (`asyncpg`, `psycopg.AsyncConnection`,
//!   `AsyncSession`) execute on the exact event loop that owns them.
//! - `BlockingPyCallerTransaction` pumps each `CallerStatement` back to the
//!   calling Python thread over a bounded channel while the calling thread
//!   releases the GIL only while waiting for the next statement or completion.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use perennial_core::client::{
    BoundedRows, CallerColumn, CallerResult, CallerRow, CallerStatement, CallerTransaction,
    CallerType, RowShape, SqlStateOf, StatementValue,
};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

use crate::thread_state::attach;

/// Error returned by a Python caller-transaction driver runner.
#[derive(Debug)]
pub struct PyDriverError {
    pub sqlstate: Option<String>,
    pub lost_connection: bool,
    pub message: String,
}

impl fmt::Display for PyDriverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for PyDriverError {}

impl PyDriverError {
    /// The failure of a statement whose caller is gone: it left the call, or
    /// its event loop or its interpreter ended. The statement did not run.
    /// The core reads a lost connection, so the call ends with no statement
    /// after it.
    fn caller_gone(message: &str) -> Self {
        Self {
            sqlstate: None,
            lost_connection: true,
            message: message.to_owned(),
        }
    }
}

fn classify_sqlstate(error: &PyDriverError) -> SqlStateOf {
    if let Some(code_str) = &error.sqlstate {
        return SqlStateOf::of_database_error_code(Some(code_str.as_str()));
    }
    if error.lost_connection {
        return SqlStateOf::ConnectionLost;
    }
    SqlStateOf::NotADatabaseError
}

/// Async `CallerTransaction` dispatching statements onto the caller's asyncio loop.
pub struct AsyncPyCallerTransaction {
    event_loop: Py<PyAny>,
    driver_runner: Py<PyAny>,
}

impl AsyncPyCallerTransaction {
    pub fn new(event_loop: Py<PyAny>, driver_runner: Py<PyAny>) -> Self {
        Self {
            event_loop,
            driver_runner,
        }
    }
}

type CallerReplySlot = Arc<Mutex<Option<oneshot::Sender<Result<CallerResult, PyDriverError>>>>>;

/// One-shot bridge callable registered as the done callback of the Python
/// asyncio task executing a caller statement.
#[pyclass(module = "perennial._core", name = "_CallerStmtDone", frozen)]
struct CallerStmtDone {
    columns: &'static [CallerColumn],
    shape: RowShape,
    stmt_name: &'static str,
    reply: CallerReplySlot,
}

#[pymethods]
impl CallerStmtDone {
    fn __call__(&self, py: Python<'_>, task: &Bound<'_, PyAny>) -> PyResult<()> {
        let tx = self
            .reply
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(tx) = tx else {
            return Ok(());
        };
        let outcome = extract_task_outcome(py, task, self.stmt_name, self.columns, self.shape);
        let _ignored = tx.send(outcome);
        Ok(())
    }
}

/// Scheduled onto the caller's asyncio loop to launch `driver_runner(stmt_dict)`.
#[pyclass(module = "perennial._core", name = "_CallerStmtStart", frozen)]
struct CallerStmtStart {
    event_loop: Py<PyAny>,
    driver_runner: Py<PyAny>,
    statement: CallerStatement,
    reply: CallerReplySlot,
}

#[pymethods]
impl CallerStmtStart {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let dict = match statement_to_py_dict(py, &self.statement) {
            Ok(d) => d,
            Err(err) => {
                send_error(
                    &self.reply,
                    format!("encode caller statement failed: {err}"),
                );
                return Ok(());
            }
        };
        let coro = match self.driver_runner.bind(py).call1((dict,)) {
            Ok(c) => c,
            Err(err) => {
                send_error(&self.reply, format_py_err(py, &err));
                return Ok(());
            }
        };
        let task = match self
            .event_loop
            .bind(py)
            .call_method1(pyo3::intern!(py, "create_task"), (coro,))
        {
            Ok(t) => t,
            Err(err) => {
                send_error(&self.reply, format_py_err(py, &err));
                return Ok(());
            }
        };
        let done_cb = CallerStmtDone {
            columns: self.statement.columns(),
            shape: self.statement.shape(),
            stmt_name: self.statement.name(),
            reply: Arc::clone(&self.reply),
        };
        if let Err(err) = task.call_method1(pyo3::intern!(py, "add_done_callback"), (done_cb,)) {
            send_error(&self.reply, format_py_err(py, &err));
        }
        Ok(())
    }
}

fn send_error(reply: &CallerReplySlot, message: String) {
    if let Some(tx) = reply.lock().unwrap_or_else(PoisonError::into_inner).take() {
        let _ignored = tx.send(Err(PyDriverError {
            sqlstate: None,
            lost_connection: false,
            message,
        }));
    }
}

impl CallerTransaction for AsyncPyCallerTransaction {
    type Error = PyDriverError;

    fn run(
        &mut self,
        statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerResult, Self::Error>> + Send {
        let statement = statement.clone();
        let (tx, rx) = oneshot::channel();
        let reply = Arc::new(Mutex::new(Some(tx)));
        let scheduled = attach(|py| -> Result<(), String> {
            let start = CallerStmtStart {
                event_loop: self.event_loop.clone_ref(py),
                driver_runner: self.driver_runner.clone_ref(py),
                statement,
                reply: Arc::clone(&reply),
            };
            self.event_loop
                .bind(py)
                .call_method1(pyo3::intern!(py, "call_soon_threadsafe"), (start,))
                .map_err(|e| format_py_err(py, &e))?;
            Ok(())
        });
        async move {
            match scheduled {
                Some(Ok(())) => {}
                // The loop takes no callback: it is closed.
                Some(Err(message)) => return Err(PyDriverError::caller_gone(&message)),
                None => {
                    return Err(PyDriverError::caller_gone(
                        "Python interpreter shutting down",
                    ))
                }
            }
            rx.await.unwrap_or_else(|_| {
                Err(PyDriverError::caller_gone(
                    "caller statement channel closed without answer",
                ))
            })
        }
    }

    fn sql_state(error: &Self::Error) -> SqlStateOf {
        classify_sqlstate(error)
    }
}

/// Request sent from the tokio task back to the blocking calling thread.
pub struct BlockingStmtRequest {
    pub statement: CallerStatement,
    pub reply: oneshot::Sender<Result<CallerResult, PyDriverError>>,
}

/// Blocking `CallerTransaction` forwarding each statement to the calling Python thread.
pub struct BlockingPyCallerTransaction {
    requests: mpsc::Sender<BlockingStmtRequest>,
}

impl BlockingPyCallerTransaction {
    pub fn pair() -> (Self, mpsc::Receiver<BlockingStmtRequest>) {
        let (tx, rx) = mpsc::channel(1);
        (Self { requests: tx }, rx)
    }
}

impl CallerTransaction for BlockingPyCallerTransaction {
    type Error = PyDriverError;

    fn run(
        &mut self,
        statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerResult, Self::Error>> + Send {
        let sender = self.requests.clone();
        let statement = statement.clone();
        async move {
            let (reply, rx) = oneshot::channel();
            if sender
                .send(BlockingStmtRequest { statement, reply })
                .await
                .is_err()
            {
                return Err(PyDriverError::caller_gone(
                    "blocking caller thread left before statement ran",
                ));
            }
            rx.await.unwrap_or_else(|_| {
                Err(PyDriverError::caller_gone(
                    "blocking caller statement dropped without answer",
                ))
            })
        }
    }

    fn sql_state(error: &Self::Error) -> SqlStateOf {
        classify_sqlstate(error)
    }
}

/// Execute one `BlockingStmtRequest` directly on the calling Python thread,
/// and answer it with the outcome of the driver.
///
/// Errors: the exception that `driver_runner` raised. The runner answers every
/// failure of a statement as a value, so an exception that leaves it is the
/// caller's own (`KeyboardInterrupt`, `SystemExit`) or a defect. The request
/// then has no answer.
pub fn run_blocking_statement_on_thread(
    py: Python<'_>,
    driver_runner: &Bound<'_, PyAny>,
    request: BlockingStmtRequest,
) -> PyResult<()> {
    let stmt = request.statement;
    let outcome = match statement_to_py_dict(py, &stmt) {
        Err(err) => Err(PyDriverError {
            sqlstate: None,
            lost_connection: false,
            message: format!("encode caller statement failed: {err}"),
        }),
        Ok(dict) => {
            let answer = driver_runner.call1((dict,))?;
            decode_driver_answer(py, &answer, stmt.name(), stmt.columns(), stmt.shape())
        }
    };
    let _ignored = request.reply.send(outcome);
    Ok(())
}

fn extract_task_outcome(
    py: Python<'_>,
    task: &Bound<'_, PyAny>,
    stmt_name: &'static str,
    columns: &'static [CallerColumn],
    shape: RowShape,
) -> Result<CallerResult, PyDriverError> {
    if task
        .call_method0(pyo3::intern!(py, "cancelled"))
        .and_then(|v| v.is_truthy())
        .unwrap_or(false)
    {
        return Err(PyDriverError::caller_gone(
            "caller statement asyncio task was cancelled",
        ));
    }
    match task.call_method0(pyo3::intern!(py, "exception")) {
        Ok(exc) if !exc.is_none() => {
            return Err(PyDriverError {
                sqlstate: None,
                lost_connection: false,
                message: exc
                    .str()
                    .map(|s| s.to_string_lossy().into_owned())
                    .unwrap_or_else(|_| "driver runner raised".to_owned()),
            });
        }
        Ok(_) => {}
        Err(err) => {
            return Err(PyDriverError {
                sqlstate: None,
                lost_connection: false,
                message: format_py_err(py, &err),
            });
        }
    }
    let answer = task
        .call_method0(pyo3::intern!(py, "result"))
        .map_err(|err| PyDriverError {
            sqlstate: None,
            lost_connection: false,
            message: format_py_err(py, &err),
        })?;
    decode_driver_answer(py, &answer, stmt_name, columns, shape)
}

fn statement_to_py_dict<'py>(
    py: Python<'py>,
    stmt: &CallerStatement,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item(pyo3::intern!(py, "name"), stmt.name())?;
    dict.set_item(pyo3::intern!(py, "sql"), stmt.sql())?;
    dict.set_item(pyo3::intern!(py, "named_sql"), stmt.named_sql())?;
    let params = PyList::empty(py);
    for val in stmt.parameters() {
        params.append(statement_value_to_py(py, val)?)?;
    }
    dict.set_item(pyo3::intern!(py, "parameters"), params)?;
    let cols = PyList::empty(py);
    for col in stmt.columns() {
        cols.append((col.name, caller_type_name(col.value_type)))?;
    }
    dict.set_item(pyo3::intern!(py, "columns"), cols)?;
    let (shape_kind, shape_bound) = match stmt.shape() {
        RowShape::NoRows => ("NO_ROWS", None),
        RowShape::One => ("ONE", None),
        RowShape::AtMost(b) => ("AT_MOST", Some(b.get())),
    };
    dict.set_item(pyo3::intern!(py, "shape"), shape_kind)?;
    dict.set_item(pyo3::intern!(py, "row_bound"), shape_bound)?;
    Ok(dict)
}

fn statement_value_to_py<'py>(
    py: Python<'py>,
    value: &StatementValue,
) -> PyResult<Bound<'py, PyTuple>> {
    let ty = caller_type_name(value.caller_type());
    let obj: Bound<'py, PyAny> = match value {
        StatementValue::Null(_) => py.None().into_bound(py),
        StatementValue::Bool(v) => v.into_pyobject(py)?.to_owned().into_any(),
        StatementValue::Int2(v) => v.into_pyobject(py)?.into_any(),
        StatementValue::Int4(v) => v.into_pyobject(py)?.into_any(),
        StatementValue::Int8(v) => v.into_pyobject(py)?.into_any(),
        StatementValue::Text(v) => v.into_pyobject(py)?.into_any(),
        StatementValue::Bytea(v) => PyBytes::new(py, v).into_any(),
        StatementValue::Uuid(v) => v.into_pyobject(py)?.into_any(),
        StatementValue::Timestamptz(v) => v.into_pyobject(py)?.into_any(),
        StatementValue::Int2Array(vs) => vs.into_pyobject(py)?.into_any(),
        StatementValue::Int4Array(vs) => vs.into_pyobject(py)?.into_any(),
        StatementValue::Int8Array(vs) => vs.into_pyobject(py)?.into_any(),
        StatementValue::TextArray(vs) => vs.into_pyobject(py)?.into_any(),
        StatementValue::ByteaArray(vs) => {
            let list = PyList::empty(py);
            for b in vs {
                list.append(PyBytes::new(py, b))?;
            }
            list.into_any()
        }
        StatementValue::UuidArray(vs) => vs.into_pyobject(py)?.into_any(),
        StatementValue::TimestamptzArray(vs) => vs.into_pyobject(py)?.into_any(),
    };
    PyTuple::new(py, [ty.into_pyobject(py)?.into_any(), obj])
}

fn driver_answer_item<'py>(
    dict: &Bound<'py, PyDict>,
    key: &str,
    subject: &str,
) -> Option<Bound<'py, PyAny>> {
    match dict.get_item(key) {
        Ok(item) => item,
        Err(err) => panic!("client defect: cannot read {subject}.{key}: {err}"),
    }
}

fn required_driver_text(dict: &Bound<'_, PyDict>, key: &str, subject: &str) -> String {
    match driver_answer_item(dict, key, subject) {
        Some(value) if !value.is_none() => match value.extract::<String>() {
            Ok(text) => text,
            Err(err) => panic!("client defect: {subject}.{key} is not text: {err}"),
        },
        _ => panic!("client defect: {subject} names no {key}"),
    }
}

fn optional_driver_text(dict: &Bound<'_, PyDict>, key: &str, subject: &str) -> Option<String> {
    match driver_answer_item(dict, key, subject) {
        None => None,
        Some(value) if value.is_none() => None,
        Some(value) => match value.extract::<String>() {
            Ok(text) => Some(text),
            Err(err) => panic!("client defect: {subject}.{key} is not text: {err}"),
        },
    }
}

fn required_driver_bool(dict: &Bound<'_, PyDict>, key: &str, subject: &str) -> bool {
    match driver_answer_item(dict, key, subject) {
        Some(value) if !value.is_none() => match value.extract::<bool>() {
            Ok(flag) => flag,
            Err(err) => panic!("client defect: {subject}.{key} is not a bool: {err}"),
        },
        _ => panic!("client defect: {subject} names no {key}"),
    }
}

fn required_driver_count(dict: &Bound<'_, PyDict>, key: &str, subject: &str) -> u64 {
    match driver_answer_item(dict, key, subject) {
        Some(value) if !value.is_none() => match value.extract::<u64>() {
            Ok(count) => count,
            Err(err) => {
                panic!("client defect: {subject}.{key} is not a whole non-negative count: {err}")
            }
        },
        _ => panic!("client defect: {subject} names no {key}"),
    }
}

fn decode_driver_error(dict: &Bound<'_, PyDict>) -> PyDriverError {
    let subject = "driver error answer";
    PyDriverError {
        sqlstate: optional_driver_text(dict, "sqlstate", subject),
        lost_connection: required_driver_bool(dict, "lost_connection", subject),
        message: required_driver_text(dict, "message", subject),
    }
}

fn decode_driver_answer(
    py: Python<'_>,
    answer: &Bound<'_, PyAny>,
    stmt_name: &'static str,
    columns: &'static [CallerColumn],
    shape: RowShape,
) -> Result<CallerResult, PyDriverError> {
    let dict = answer
        .cast::<PyDict>()
        .map_err(|_| driver_err("driver runner must return dict"))?;
    let ok = required_driver_bool(dict, "ok", "driver answer");
    if !ok {
        return Err(decode_driver_error(dict));
    }
    match shape {
        RowShape::NoRows => {
            let affected = required_driver_count(dict, "affected", "driver answer NO_ROWS");
            Ok(CallerResult::Affected(affected))
        }
        RowShape::One => {
            let rows_val = dict
                .get_item(pyo3::intern!(py, "rows"))
                .ok()
                .flatten()
                .ok_or_else(|| driver_err("missing 'rows' in driver answer"))?;
            one_row_result(&rows_val, columns)
        }
        RowShape::AtMost(bound) => {
            let rows_val = dict
                .get_item(pyo3::intern!(py, "rows"))
                .ok()
                .flatten()
                .ok_or_else(|| driver_err("missing 'rows' in driver answer"))?;
            let rows = decode_rows(&rows_val, columns)?;
            let bounded = BoundedRows::new(stmt_name, bound, rows)
                .map_err(|err| driver_err(&err.to_string()))?;
            Ok(CallerResult::Rows(bounded))
        }
    }
}

fn decode_one_row(
    row_obj: &Bound<'_, PyAny>,
    columns: &[CallerColumn],
) -> Result<CallerRow, PyDriverError> {
    let mut values = Vec::with_capacity(columns.len());
    let mut iter = row_obj
        .try_iter()
        .map_err(|_| driver_err("each row must be iterable"))?;
    let mut count = 0usize;
    for col in columns {
        let Some(cell) = iter.next() else {
            return Err(driver_err(&format!(
                "expected {} columns, got {count}",
                columns.len()
            )));
        };
        let cell = cell.map_err(|e| driver_err(&e.to_string()))?;
        values.push(decode_cell(&cell, col.value_type)?);
        count += 1;
    }
    if iter.next().is_some() {
        let extra = 1 + iter.count();
        return Err(driver_err(&format!(
            "expected {} columns, got {}",
            columns.len(),
            count + extra
        )));
    }
    Ok(CallerRow::new(values))
}

/// The result of a statement of one row from the `rows` of a driver answer, by the rule of the
/// core ([`CallerResult::of_one_row_statement`]): only the one row is read.
///
/// Errors: a driver error for `rows` that is no list or tuple, and for a row that does not read.
fn one_row_result(
    rows_val: &Bound<'_, PyAny>,
    columns: &[CallerColumn],
) -> Result<CallerResult, PyDriverError> {
    if let Ok(rows_list) = rows_val.cast::<PyList>() {
        return CallerResult::of_one_row_statement(rows_list.iter(), |row| {
            decode_one_row(&row, columns)
        });
    }
    if let Ok(rows_tuple) = rows_val.cast::<PyTuple>() {
        return CallerResult::of_one_row_statement(rows_tuple.iter(), |row| {
            decode_one_row(&row, columns)
        });
    }
    Err(driver_err("'rows' must be a list or tuple"))
}

fn decode_rows(
    rows_val: &Bound<'_, PyAny>,
    columns: &[CallerColumn],
) -> Result<Vec<CallerRow>, PyDriverError> {
    if let Ok(rows_list) = rows_val.cast::<PyList>() {
        let mut out = Vec::with_capacity(rows_list.len());
        for row_obj in rows_list.iter() {
            out.push(decode_one_row(&row_obj, columns)?);
        }
        return Ok(out);
    }
    if let Ok(rows_tuple) = rows_val.cast::<PyTuple>() {
        let mut out = Vec::with_capacity(rows_tuple.len());
        for row_obj in rows_tuple.iter() {
            out.push(decode_one_row(&row_obj, columns)?);
        }
        return Ok(out);
    }
    Err(driver_err("'rows' must be a list or tuple"))
}

fn decode_cell(cell: &Bound<'_, PyAny>, ty: CallerType) -> Result<StatementValue, PyDriverError> {
    if cell.is_none() {
        return Ok(StatementValue::Null(ty));
    }
    let bad = |e: PyErr| driver_err(&format!("column decode as {ty:?} failed: {e}"));
    match ty {
        CallerType::Bool => Ok(StatementValue::Bool(cell.extract::<bool>().map_err(bad)?)),
        CallerType::Int2 => Ok(StatementValue::Int2(cell.extract::<i16>().map_err(bad)?)),
        CallerType::Int4 => Ok(StatementValue::Int4(cell.extract::<i32>().map_err(bad)?)),
        CallerType::Int8 => Ok(StatementValue::Int8(cell.extract::<i64>().map_err(bad)?)),
        CallerType::Text => Ok(StatementValue::Text(cell.extract::<String>().map_err(bad)?)),
        CallerType::Bytea => Ok(StatementValue::Bytea(extract_bytes(cell)?)),
        CallerType::Uuid => Ok(StatementValue::Uuid(extract_uuid(cell)?)),
        CallerType::Timestamptz => Ok(StatementValue::Timestamptz(
            cell.extract::<DateTime<Utc>>().map_err(bad)?,
        )),
        CallerType::Int2Array => Ok(StatementValue::Int2Array(
            cell.extract::<Vec<i16>>().map_err(bad)?,
        )),
        CallerType::Int4Array => Ok(StatementValue::Int4Array(
            cell.extract::<Vec<i32>>().map_err(bad)?,
        )),
        CallerType::Int8Array => Ok(StatementValue::Int8Array(
            cell.extract::<Vec<i64>>().map_err(bad)?,
        )),
        CallerType::TextArray => Ok(StatementValue::TextArray(
            cell.extract::<Vec<String>>().map_err(bad)?,
        )),
        CallerType::ByteaArray => {
            let list = cell
                .try_iter()
                .map_err(bad)?
                .map(|item| extract_bytes(&item.map_err(bad)?))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(StatementValue::ByteaArray(list))
        }
        CallerType::UuidArray => {
            let list = cell
                .try_iter()
                .map_err(bad)?
                .map(|item| extract_uuid(&item.map_err(bad)?))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(StatementValue::UuidArray(list))
        }
        CallerType::TimestamptzArray => Ok(StatementValue::TimestamptzArray(
            cell.extract::<Vec<DateTime<Utc>>>().map_err(bad)?,
        )),
    }
}

fn extract_bytes(cell: &Bound<'_, PyAny>) -> Result<Vec<u8>, PyDriverError> {
    if let Ok(b) = cell.cast::<PyBytes>() {
        return Ok(b.as_bytes().to_vec());
    }
    if let Ok(v) = cell.extract::<Vec<u8>>() {
        return Ok(v);
    }
    Err(driver_err("expected bytes-like value for bytea column"))
}

fn extract_uuid(cell: &Bound<'_, PyAny>) -> Result<Uuid, PyDriverError> {
    if let Ok(u) = cell.extract::<Uuid>() {
        return Ok(u);
    }
    if let Ok(s) = cell.extract::<String>() {
        return Uuid::parse_str(&s).map_err(|e| driver_err(&format!("invalid uuid {s:?}: {e}")));
    }
    Err(driver_err("expected uuid.UUID or str for uuid column"))
}

fn caller_type_name(ty: CallerType) -> &'static str {
    match ty {
        CallerType::Bool => "BOOL",
        CallerType::Int2 => "INT2",
        CallerType::Int4 => "INT4",
        CallerType::Int8 => "INT8",
        CallerType::Text => "TEXT",
        CallerType::Bytea => "BYTEA",
        CallerType::Uuid => "UUID",
        CallerType::Timestamptz => "TIMESTAMPTZ",
        CallerType::Int2Array => "INT2_ARRAY",
        CallerType::Int4Array => "INT4_ARRAY",
        CallerType::Int8Array => "INT8_ARRAY",
        CallerType::TextArray => "TEXT_ARRAY",
        CallerType::ByteaArray => "BYTEA_ARRAY",
        CallerType::UuidArray => "UUID_ARRAY",
        CallerType::TimestamptzArray => "TIMESTAMPTZ_ARRAY",
    }
}

fn driver_err(message: &str) -> PyDriverError {
    PyDriverError {
        sqlstate: None,
        lost_connection: false,
        message: message.to_owned(),
    }
}

fn format_py_err(py: Python<'_>, err: &PyErr) -> String {
    let msg = match err.value(py).str() {
        Ok(message) => message.to_string_lossy().into_owned(),
        Err(read_error) => read_error.to_string(),
    };
    match err.get_type(py).name() {
        Ok(name) => format!("{}: {msg}", name.to_string_lossy()),
        Err(read_error) => format!("{msg} ({read_error})"),
    }
}

#[cfg(test)]
mod one_row_tests {
    use super::*;

    static COLUMNS: [CallerColumn; 1] = [CallerColumn {
        name: "n",
        value_type: CallerType::Int4,
    }];

    /// A driver answer that succeeded with one row of one `int4` cell for each of `values`.
    fn answer_with_rows<'py>(py: Python<'py>, values: &[i32]) -> Bound<'py, PyDict> {
        let rows = PyList::empty(py);
        for value in values {
            rows.append(PyTuple::new(py, [*value]).expect("a row"))
                .expect("the row is added");
        }
        let answer = PyDict::new(py);
        answer.set_item("ok", true).expect("ok is set");
        answer.set_item("rows", rows).expect("rows are set");
        answer
    }

    #[test]
    fn an_answer_of_no_row_or_more_rows_to_a_one_row_statement_is_a_result_of_its_own() {
        Python::initialize();
        Python::attach(|py| {
            let decode = |values: &[i32]| {
                let answer = answer_with_rows(py, values);
                decode_driver_answer(py, answer.as_any(), "s", &COLUMNS, RowShape::One)
            };
            assert!(matches!(
                decode(&[]),
                Ok(CallerResult::OneRowStatementGaveNoRow)
            ));
            assert!(matches!(
                decode(&[1, 2]),
                Ok(CallerResult::OneRowStatementGaveRows { given: 2 })
            ));
            let Ok(CallerResult::One(row)) = decode(&[7]) else {
                panic!("one row is the result");
            };
            assert_eq!(row.values(), &[StatementValue::Int4(7)]);
        });
    }
}

#[cfg(test)]
mod efficiency_tests {
    use super::*;

    #[test]
    fn decode_rows_avoids_per_row_pyany_vec() {
        Python::initialize();
        Python::attach(|py| {
            const ROWS: usize = 50;
            let cols = [
                CallerColumn {
                    name: "a",
                    value_type: CallerType::Int8,
                },
                CallerColumn {
                    name: "b",
                    value_type: CallerType::Int8,
                },
                CallerColumn {
                    name: "c",
                    value_type: CallerType::Int8,
                },
                CallerColumn {
                    name: "d",
                    value_type: CallerType::Int8,
                },
            ];
            let rows_list = PyList::empty(py);
            for i in 0..ROWS {
                let row = PyTuple::new(py, [i as i64, 1, 2, 3]).expect("tuple");
                rows_list.append(row).expect("append");
            }
            let (decoded, stats) =
                crate::efficiency_counts::measure_allocs(|| decode_rows(rows_list.as_any(), &cols));
            assert_eq!(decoded.expect("decode succeeds").len(), ROWS);
            // 1 outer Vec + ROWS inner Vec<StatementValue> = 51 allocations.
            // Intermediate Vec<Bound<PyAny>> per row doubles it to >= 101.
            assert!(
                stats.allocs <= ROWS + 2,
                "decode_rows made {} Rust heap allocs for {} rows (expected <= {}, extra per-row Vec<Bound<PyAny>>)",
                stats.allocs,
                ROWS,
                ROWS + 2
            );
        });
    }
}
