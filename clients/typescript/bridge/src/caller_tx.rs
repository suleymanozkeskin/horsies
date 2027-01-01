//! `JsCallerTransaction`: implements `perennial_core::client::CallerTransaction`
//! by dispatching each `CallerStatement` to the TypeScript caller-connection
//! callback via `JsCallback`.

use std::future::Future;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use napi::bindgen_prelude::{BigInt, FnArgs, Function, Uint8Array};
use napi_derive::napi;
use perennial_core::client::{
    BoundedRows, CallerResult, CallerRow, CallerStatement, CallerTransaction, CallerType, RowShape,
    SqlStateOf, StatementValue,
};
use uuid::Uuid;

use crate::call::callback::{CallbackFailure, CallbackWait, JsCallback, NotRunCause};
use crate::values::boundary::{bigint_of_i64, i64_of_bigint};
use crate::values::js_bytes::JsBytes;

/// One typed parameter sent to JS for a `CallerStatement`.
#[napi(object)]
pub struct NativeCallerParam {
    pub kind: String,
    pub bool_value: Option<bool>,
    pub int_value: Option<BigInt>,
    pub text_value: Option<String>,
    pub bytes_value: Option<Uint8Array>,
    pub int_array: Option<Vec<BigInt>>,
    pub text_array: Option<Vec<String>>,
    pub bytes_array: Option<Vec<Uint8Array>>,
}

/// One expected output column description sent to JS.
#[napi(object)]
pub struct NativeCallerColumn {
    pub name: String,
    pub value_type: String,
}

/// Statement request sent from Rust to JS inside `runCallerWire`.
#[napi(object)]
pub struct NativeCallerStatement {
    pub name: String,
    pub sql: String,
    pub parameters: Vec<NativeCallerParam>,
    pub columns: Vec<NativeCallerColumn>,
    pub shape: String,
    pub row_bound: u32,
}

/// One typed cell settled by JS for a `CallerRow`.
#[napi(object, object_to_js = false)]
pub struct NativeCallerCell {
    pub is_null: bool,
    pub bool_value: Option<bool>,
    pub int_value: Option<BigInt>,
    pub text_value: Option<String>,
    #[napi(ts_type = "Uint8Array")]
    pub bytes_value: Option<JsBytes>,
    pub int_array: Option<Vec<BigInt>>,
    pub text_array: Option<Vec<String>>,
    #[napi(ts_type = "Array<Uint8Array>")]
    pub bytes_array: Option<Vec<JsBytes>>,
}

/// Answer settled by JS after executing one `CallerStatement`.
#[napi(object, object_to_js = false)]
pub struct NativeCallerAnswer {
    pub ok: bool,
    pub rows_affected: Option<BigInt>,
    pub rows: Option<Vec<Vec<NativeCallerCell>>>,
    pub sqlstate: Option<String>,
    pub lost_connection: Option<bool>,
    pub message: Option<String>,
}

/// Driver error returned by the TypeScript caller transaction callback.
#[derive(Debug, Clone)]
pub struct JsDriverError {
    pub sqlstate: Option<String>,
    pub lost_connection: bool,
    pub message: String,
}

impl std::fmt::Display for JsDriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JsDriverError {}

/// Async `CallerTransaction` backed by a JS `JsCallback`.
pub struct JsCallerTransaction {
    callback: Arc<JsCallback<NativeCallerStatement, NativeCallerAnswer>>,
}

impl JsCallerTransaction {
    pub fn register(
        function: &Function<FnArgs<(BigInt, NativeCallerStatement)>, ()>,
    ) -> napi::Result<Self> {
        let callback = JsCallback::register(function)?;
        Ok(Self {
            callback: Arc::new(callback),
        })
    }
}

impl CallerTransaction for JsCallerTransaction {
    type Error = JsDriverError;

    fn run(
        &mut self,
        statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerResult, Self::Error>> + Send {
        let native_stmt = encode_caller_statement(statement);
        let stmt_name = statement.name();
        let shape = statement.shape();
        let columns = statement.columns();
        let callback = Arc::clone(&self.callback);
        async move {
            let answer = callback
                .call(native_stmt, CallbackWait::NoBound)
                .await
                .map_err(callback_failure_to_driver_err)?;
            decode_caller_answer(answer, stmt_name, shape, columns)
        }
    }

    fn sql_state(error: &Self::Error) -> SqlStateOf {
        if let Some(code) = error.sqlstate.as_deref() {
            return SqlStateOf::of_database_error_code(Some(code));
        }
        if error.lost_connection {
            return SqlStateOf::ConnectionLost;
        }
        SqlStateOf::NotADatabaseError
    }
}

/// The driver error of a statement that the callback did not answer. Pure.
fn callback_failure_to_driver_err(failure: CallbackFailure) -> JsDriverError {
    match failure {
        CallbackFailure::Threw { name, message, .. } => JsDriverError {
            sqlstate: None,
            lost_connection: false,
            message: format!("{name}: {message}"),
        },
        // The connection ends with its JavaScript environment, and the server
        // rolls its transaction back.
        CallbackFailure::NotRun {
            cause: NotRunCause::EnvClosing,
        } => JsDriverError {
            sqlstate: None,
            lost_connection: true,
            message: "the JavaScript environment of the caller's connection ended".to_owned(),
        },
        // A full queue is no lost connection: the statement did not run, and
        // the transaction is still open. The core takes a lost connection as a
        // rollback by the server, so the caller could commit a part of the
        // call.
        other @ (CallbackFailure::NotRun {
            cause: NotRunCause::QueueFull,
        }
        | CallbackFailure::NoAnswer { .. }
        | CallbackFailure::Panicked { .. }
        | CallbackFailure::AnswerRefused { .. }
        | CallbackFailure::NodeApiRefused { .. }
        | CallbackFailure::OnJavaScriptThread) => JsDriverError {
            sqlstate: None,
            lost_connection: false,
            message: format!("caller statement callback failed: {other:?}"),
        },
    }
}

fn encode_caller_statement(statement: &CallerStatement) -> NativeCallerStatement {
    let (shape, row_bound) = match statement.shape() {
        RowShape::NoRows => ("NO_ROWS", 0),
        RowShape::One => ("ONE", 1),
        RowShape::AtMost(bound) => ("AT_MOST", u32::try_from(bound.get()).unwrap_or(u32::MAX)),
    };
    NativeCallerStatement {
        name: statement.name().to_owned(),
        sql: statement.sql().to_owned(),
        parameters: statement.parameters().iter().map(encode_param).collect(),
        columns: statement
            .columns()
            .iter()
            .map(|c| NativeCallerColumn {
                name: c.name.to_owned(),
                value_type: caller_type_name(c.value_type).to_owned(),
            })
            .collect(),
        shape: shape.to_owned(),
        row_bound,
    }
}

fn encode_param(val: &StatementValue) -> NativeCallerParam {
    let mut p = NativeCallerParam {
        kind: String::new(),
        bool_value: None,
        int_value: None,
        text_value: None,
        bytes_value: None,
        int_array: None,
        text_array: None,
        bytes_array: None,
    };
    match val {
        StatementValue::Null(ty) => {
            p.kind = format!("NULL:{}", caller_type_name(*ty));
        }
        StatementValue::Bool(b) => {
            p.kind = "BOOL".to_owned();
            p.bool_value = Some(*b);
        }
        StatementValue::Int2(n) => {
            p.kind = "INT2".to_owned();
            p.int_value = Some(bigint_of_i64(i64::from(*n)));
        }
        StatementValue::Int4(n) => {
            p.kind = "INT4".to_owned();
            p.int_value = Some(bigint_of_i64(i64::from(*n)));
        }
        StatementValue::Int8(n) => {
            p.kind = "INT8".to_owned();
            p.int_value = Some(bigint_of_i64(*n));
        }
        StatementValue::Text(s) => {
            p.kind = "TEXT".to_owned();
            p.text_value = Some(s.clone());
        }
        StatementValue::Bytea(b) => {
            p.kind = "BYTEA".to_owned();
            p.bytes_value = Some(Uint8Array::new(b.clone()));
        }
        StatementValue::Uuid(u) => {
            p.kind = "UUID".to_owned();
            p.text_value = Some(u.to_string());
        }
        StatementValue::Timestamptz(dt) => {
            p.kind = "TIMESTAMPTZ".to_owned();
            p.int_value = Some(bigint_of_i64(dt.timestamp_micros()));
        }
        StatementValue::Int2Array(v) => {
            p.kind = "INT2_ARRAY".to_owned();
            p.int_array = Some(v.iter().map(|n| bigint_of_i64(i64::from(*n))).collect());
        }
        StatementValue::Int4Array(v) => {
            p.kind = "INT4_ARRAY".to_owned();
            p.int_array = Some(v.iter().map(|n| bigint_of_i64(i64::from(*n))).collect());
        }
        StatementValue::Int8Array(v) => {
            p.kind = "INT8_ARRAY".to_owned();
            p.int_array = Some(v.iter().map(|n| bigint_of_i64(*n)).collect());
        }
        StatementValue::TextArray(v) => {
            p.kind = "TEXT_ARRAY".to_owned();
            p.text_array = Some(v.clone());
        }
        StatementValue::ByteaArray(v) => {
            p.kind = "BYTEA_ARRAY".to_owned();
            p.bytes_array = Some(v.iter().map(|b| Uint8Array::new(b.clone())).collect());
        }
        StatementValue::UuidArray(v) => {
            p.kind = "UUID_ARRAY".to_owned();
            p.text_array = Some(v.iter().map(Uuid::to_string).collect());
        }
        StatementValue::TimestamptzArray(v) => {
            p.kind = "TIMESTAMPTZ_ARRAY".to_owned();
            p.int_array = Some(
                v.iter()
                    .map(|dt| bigint_of_i64(dt.timestamp_micros()))
                    .collect(),
            );
        }
    }
    p
}

fn decode_caller_answer(
    answer: NativeCallerAnswer,
    stmt_name: &'static str,
    shape: RowShape,
    columns: &[perennial_core::client::CallerColumn],
) -> Result<CallerResult, JsDriverError> {
    if !answer.ok {
        return Err(JsDriverError {
            sqlstate: answer.sqlstate,
            lost_connection: answer.lost_connection.unwrap_or(false),
            message: answer
                .message
                .unwrap_or_else(|| "caller query failed".to_owned()),
        });
    }
    match shape {
        RowShape::NoRows => {
            let count = match answer.rows_affected {
                Some(bi) => {
                    let v = i64_of_bigint("rowsAffected", &bi).map_err(|e| driver_err(&e.rule))?;
                    u64::try_from(v).unwrap_or(0)
                }
                None => 0,
            };
            Ok(CallerResult::Affected(count))
        }
        // The rule of the core: only the one row is read.
        RowShape::One => {
            CallerResult::of_one_row_statement(answer.rows.unwrap_or_default(), |row| {
                decode_row(row, columns)
            })
        }
        RowShape::AtMost(bound) => {
            let rows = decode_rows(answer.rows.unwrap_or_default(), columns)?;
            let bounded = BoundedRows::new(stmt_name, bound, rows)
                .map_err(|err| driver_err(&err.to_string()))?;
            Ok(CallerResult::Rows(bounded))
        }
    }
}

fn decode_rows(
    raw_rows: Vec<Vec<NativeCallerCell>>,
    columns: &[perennial_core::client::CallerColumn],
) -> Result<Vec<CallerRow>, JsDriverError> {
    let mut out = Vec::with_capacity(raw_rows.len());
    for raw_row in raw_rows {
        out.push(decode_row(raw_row, columns)?);
    }
    Ok(out)
}

/// One row of cells, read by the column types of `columns`.
///
/// Errors: a driver error for another count of cells than columns, and for a
/// cell that its column type does not read.
fn decode_row(
    raw_row: Vec<NativeCallerCell>,
    columns: &[perennial_core::client::CallerColumn],
) -> Result<CallerRow, JsDriverError> {
    if raw_row.len() != columns.len() {
        return Err(driver_err(&format!(
            "expected {} columns, got {}",
            columns.len(),
            raw_row.len()
        )));
    }
    let mut values = Vec::with_capacity(columns.len());
    for (cell, col) in raw_row.into_iter().zip(columns.iter()) {
        values.push(decode_cell(cell, col.value_type)?);
    }
    Ok(CallerRow::new(values))
}

fn decode_cell(cell: NativeCallerCell, ty: CallerType) -> Result<StatementValue, JsDriverError> {
    if cell.is_null {
        return Ok(StatementValue::Null(ty));
    }
    match ty {
        CallerType::Bool => {
            Ok(StatementValue::Bool(cell.bool_value.ok_or_else(|| {
                driver_err("expected bool_value for BOOL column")
            })?))
        }
        CallerType::Int2 => {
            let v = req_i64(cell.int_value, "INT2")?;
            let n = i16::try_from(v).map_err(|_| driver_err("INT2 out of range"))?;
            Ok(StatementValue::Int2(n))
        }
        CallerType::Int4 => {
            let v = req_i64(cell.int_value, "INT4")?;
            let n = i32::try_from(v).map_err(|_| driver_err("INT4 out of range"))?;
            Ok(StatementValue::Int4(n))
        }
        CallerType::Int8 => Ok(StatementValue::Int8(req_i64(cell.int_value, "INT8")?)),
        CallerType::Text => {
            Ok(StatementValue::Text(cell.text_value.ok_or_else(|| {
                driver_err("expected text_value for TEXT column")
            })?))
        }
        CallerType::Bytea => Ok(StatementValue::Bytea(
            cell.bytes_value
                .ok_or_else(|| driver_err("expected bytes_value for BYTEA column"))?
                .into_vec(),
        )),
        CallerType::Uuid => {
            let text = cell
                .text_value
                .ok_or_else(|| driver_err("expected text_value for UUID column"))?;
            let u = Uuid::parse_str(&text)
                .map_err(|e| driver_err(&format!("invalid UUID {text:?}: {e}")))?;
            Ok(StatementValue::Uuid(u))
        }
        CallerType::Timestamptz => {
            let micros = req_i64(cell.int_value, "TIMESTAMPTZ")?;
            let dt = DateTime::<Utc>::from_timestamp_micros(micros)
                .ok_or_else(|| driver_err("TIMESTAMPTZ out of range"))?;
            Ok(StatementValue::Timestamptz(dt))
        }
        CallerType::Int2Array => {
            let raw = cell
                .int_array
                .ok_or_else(|| driver_err("expected int_array for INT2_ARRAY column"))?;
            let mut out = Vec::with_capacity(raw.len());
            for bi in raw {
                let v = i64_of_bigint("INT2_ARRAY", &bi).map_err(|e| driver_err(&e.rule))?;
                out.push(i16::try_from(v).map_err(|_| driver_err("INT2_ARRAY item out of range"))?);
            }
            Ok(StatementValue::Int2Array(out))
        }
        CallerType::Int4Array => {
            let raw = cell
                .int_array
                .ok_or_else(|| driver_err("expected int_array for INT4_ARRAY column"))?;
            let mut out = Vec::with_capacity(raw.len());
            for bi in raw {
                let v = i64_of_bigint("INT4_ARRAY", &bi).map_err(|e| driver_err(&e.rule))?;
                out.push(i32::try_from(v).map_err(|_| driver_err("INT4_ARRAY item out of range"))?);
            }
            Ok(StatementValue::Int4Array(out))
        }
        CallerType::Int8Array => {
            let raw = cell
                .int_array
                .ok_or_else(|| driver_err("expected int_array for INT8_ARRAY column"))?;
            let mut out = Vec::with_capacity(raw.len());
            for bi in raw {
                out.push(i64_of_bigint("INT8_ARRAY", &bi).map_err(|e| driver_err(&e.rule))?);
            }
            Ok(StatementValue::Int8Array(out))
        }
        CallerType::TextArray => Ok(StatementValue::TextArray(
            cell.text_array
                .ok_or_else(|| driver_err("expected text_array for TEXT_ARRAY column"))?,
        )),
        CallerType::ByteaArray => {
            let raw = cell
                .bytes_array
                .ok_or_else(|| driver_err("expected bytes_array for BYTEA_ARRAY column"))?;
            Ok(StatementValue::ByteaArray(
                raw.into_iter().map(JsBytes::into_vec).collect(),
            ))
        }
        CallerType::UuidArray => {
            let raw = cell
                .text_array
                .ok_or_else(|| driver_err("expected text_array for UUID_ARRAY column"))?;
            let mut out = Vec::with_capacity(raw.len());
            for s in raw {
                out.push(
                    Uuid::parse_str(&s)
                        .map_err(|e| driver_err(&format!("invalid UUID {s:?}: {e}")))?,
                );
            }
            Ok(StatementValue::UuidArray(out))
        }
        CallerType::TimestamptzArray => {
            let raw = cell
                .int_array
                .ok_or_else(|| driver_err("expected int_array for TIMESTAMPTZ_ARRAY column"))?;
            let mut out = Vec::with_capacity(raw.len());
            for bi in raw {
                let micros =
                    i64_of_bigint("TIMESTAMPTZ_ARRAY", &bi).map_err(|e| driver_err(&e.rule))?;
                let dt = DateTime::<Utc>::from_timestamp_micros(micros)
                    .ok_or_else(|| driver_err("TIMESTAMPTZ_ARRAY item out of range"))?;
                out.push(dt);
            }
            Ok(StatementValue::TimestamptzArray(out))
        }
    }
}

fn req_i64(val: Option<BigInt>, label: &str) -> Result<i64, JsDriverError> {
    let bi = val.ok_or_else(|| driver_err(&format!("expected int_value for {label} column")))?;
    i64_of_bigint(label, &bi).map_err(|e| driver_err(&e.rule))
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

fn driver_err(message: &str) -> JsDriverError {
    JsDriverError {
        sqlstate: None,
        lost_connection: false,
        message: message.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sql_state_of(failure: CallbackFailure) -> SqlStateOf {
        JsCallerTransaction::sql_state(&callback_failure_to_driver_err(failure))
    }

    #[test]
    fn the_end_of_the_environment_is_a_lost_connection() {
        let ended = sql_state_of(CallbackFailure::NotRun {
            cause: NotRunCause::EnvClosing,
        });
        assert_eq!(ended, SqlStateOf::ConnectionLost);
    }

    static TEXT_COLUMN: [perennial_core::client::CallerColumn; 1] =
        [perennial_core::client::CallerColumn {
            name: "t",
            value_type: perennial_core::client::CallerType::Text,
        }];

    /// A settled answer with one row of one text cell for each of `texts`.
    fn answer_with_rows(texts: &[&str]) -> NativeCallerAnswer {
        let rows = texts
            .iter()
            .map(|text| {
                vec![NativeCallerCell {
                    is_null: false,
                    bool_value: None,
                    int_value: None,
                    text_value: Some((*text).to_owned()),
                    bytes_value: None,
                    int_array: None,
                    text_array: None,
                    bytes_array: None,
                }]
            })
            .collect();
        NativeCallerAnswer {
            ok: true,
            rows_affected: None,
            rows: Some(rows),
            sqlstate: None,
            lost_connection: None,
            message: None,
        }
    }

    #[test]
    fn an_answer_of_no_row_or_more_rows_to_a_one_row_statement_is_a_result_of_its_own() {
        let decode = |texts: &[&str]| {
            decode_caller_answer(answer_with_rows(texts), "s", RowShape::One, &TEXT_COLUMN)
        };
        assert!(matches!(
            decode(&[]),
            Ok(CallerResult::OneRowStatementGaveNoRow)
        ));
        assert!(matches!(
            decode(&["a", "b"]),
            Ok(CallerResult::OneRowStatementGaveRows { given: 2 })
        ));
        let Ok(CallerResult::One(row)) = decode(&["a"]) else {
            panic!("one row is the result");
        };
        assert_eq!(row.values(), &[StatementValue::Text("a".to_owned())]);
    }

    #[test]
    fn a_full_queue_is_no_lost_connection_because_the_transaction_is_still_open() {
        let full = sql_state_of(CallbackFailure::NotRun {
            cause: NotRunCause::QueueFull,
        });
        assert_eq!(full, SqlStateOf::NotADatabaseError);
    }
}
