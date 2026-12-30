//! The statements of a database step body that runs in a host program.
//!
//! A Python or TypeScript database step body holds a connection whose
//! `execute` and `query` cross to the core as the context call
//! `StepStatement`. The core runs each statement on the transaction of the
//! step ([`DatabaseStepTx`]) and answers its rows or its failure.
//!
//! The core refuses a statement that ends the transaction or leaves its
//! savepoint (`COMMIT`, `ROLLBACK` and the like): the step's end owns both.
//! It reads the first word that the server reads: the server skips white
//! space, comments and empty statements before it. The server itself refuses a
//! text with a second statement (SQLSTATE 42601), so no other word of the text
//! can end the transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use tokio_postgres::types::{FromSql, ToSql, Type};
use uuid::Uuid;

use crate::durable::database_step::{DatabaseStepTx, StepStopCause};
use perennial_core_db::db::{
    starts_with_words, AbortedBy, CommandCount, FirstRows, NotSentCause, ParameterType,
    StatementFailure,
};
use perennial_core_model::own_frame::EntryFuture;

/// The most rows that one statement answers over the wire. Reason: the
/// answer crosses to a host thread whole. The core holds no more rows of an
/// answer than these while it reads the answer to its end.
pub const STEP_STATEMENT_ROWS_MAXIMUM: usize = 10_000;

/// The name that the statement log gives a statement of a host body.
const HOST_STATEMENT_LOG_NAME: &str = "host_database_step_statement";

/// The words that start a statement of transaction control. The step's end
/// owns the transaction and its savepoint. `PREPARE TRANSACTION` takes the
/// transaction out of its session, with its rows and its locks; a `PREPARE` of
/// a statement does not.
const TRANSACTION_CONTROL_WORDS: [&str; 9] = [
    "COMMIT",
    "END",
    "ROLLBACK",
    "ABORT",
    "RELEASE",
    "SAVEPOINT",
    "BEGIN",
    "START",
    "PREPARE TRANSACTION",
];

/// One parameter of a statement: a closed set.
///
/// A `Null` parameter is sent as a `text` parameter with no value: a
/// statement that compares it with a column of another type casts it
/// (`$1::integer`).
#[derive(Debug, Clone, PartialEq)]
pub enum StepParam {
    Null,
    Text(String),
    /// Raw bytes (`bytea`).
    Bytes(Vec<u8>),
    Int64(i64),
    Float64(f64),
    Bool(bool),
    /// JSON text (`jsonb`).
    Json(String),
    Timestamp(DateTime<Utc>),
    Uuid(Uuid),
}

/// One statement: its SQL and its parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct StepStatement {
    pub sql: String,
    pub params: Vec<StepParam>,
}

/// One value of a row that a statement answers.
#[derive(Debug, Clone, PartialEq)]
pub enum StepValue {
    Null,
    Text(String),
    Bytes(Vec<u8>),
    Int64(i64),
    Float64(f64),
    Bool(bool),
    /// JSON text.
    Json(String),
    Timestamp(DateTime<Utc>),
    Uuid(Uuid),
}

/// One row: its values in column order.
#[derive(Debug, Clone, PartialEq)]
pub struct StepRow {
    pub values: Vec<StepValue>,
}

/// Why the core does not run or answer a statement. The statement did not
/// run, except for [`StepStatementRefusal::AnswerTooLarge`] and
/// [`StepStatementRefusal::ColumnTypeNotSupported`], which refuse the answer
/// of a statement that ran.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StepStatementRefusal {
    /// No database step is open, or the token names an earlier one.
    #[error("no database step is open with this transaction")]
    NoOpenStep,
    /// The first word of the statement controls the transaction: `word`.
    #[error("a database step statement does not control the transaction: it starts with {word}")]
    TransactionControl { word: &'static str },
    /// The transaction of the step can only roll back, because an earlier
    /// statement of it failed or an earlier call in it was refused. The core
    /// does not send the statement.
    #[error("the transaction is aborted: {by}")]
    TransactionAborted { by: AbortedBy },
    /// The step was stopped before the statement, and its body went on. The
    /// core does not send the statement.
    #[error("the statement was not sent: {by}")]
    StepStopped { by: StepStopCause },
    /// The statement answered more than [`STEP_STATEMENT_ROWS_MAXIMUM`] rows.
    #[error("the statement answered {rows} rows, above {STEP_STATEMENT_ROWS_MAXIMUM}")]
    AnswerTooLarge { rows: usize },
    /// A column of the answer has a type that the answer form does not hold.
    #[error("column {column} has the type {type_name}, which a step answer does not hold")]
    ColumnTypeNotSupported { column: usize, type_name: String },
}

/// How a statement that reached the server failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepStatementFailure {
    /// The server refused the statement. The transaction of the step is
    /// aborted until the step ends.
    ServerRefused { sqlstate: String, message: String },
    /// The statement did not reach the server.
    NotSent { message: String },
    /// The statement went to the server and the reply was lost.
    OutcomeUnknown { message: String },
}

/// What a statement answers.
#[derive(Debug, Clone, PartialEq)]
pub enum StepStatementOutcome {
    /// The statement ran. A statement with no result set answers no rows;
    /// `count` is the count of its command in each case.
    Rows {
        rows: Vec<StepRow>,
        count: CommandCount,
    },
    /// The statement failed.
    Failed(StepStatementFailure),
    /// The core did not run or answer the statement.
    Refused(StepStatementRefusal),
}

/// The words of transaction control that the command `sql` starts with, if it
/// has them. A comment before or between the words does not hide them. Pure.
pub fn transaction_control_word(sql: &str) -> Option<&'static str> {
    TRANSACTION_CONTROL_WORDS
        .into_iter()
        .find(|words| starts_with_words(sql, words))
}

/// Borrowed wrapper around a [`StepParam`] that implements [`ToSql`] and
/// [`perennial_core_db::db::SizedValue`] directly without boxing or cloning the payload.
#[derive(Debug, Clone, Copy)]
struct BorrowedStepParam<'a>(&'a StepParam);

static NULL_STEP_PARAM: StepParam = StepParam::Null;
static NULL_BORROWED_PARAM: BorrowedStepParam<'static> = BorrowedStepParam(&NULL_STEP_PARAM);

/// Stack slot count for step statement parameter binding before spilling to a
/// `Vec`. Kept compact so the enum stays small and async futures stay lean.
const INLINE_STEP_PARAMS: usize = 6;

impl BorrowedStepParam<'_> {
    const fn parameter_type(self) -> ParameterType {
        match self.0 {
            StepParam::Null | StepParam::Text(_) => ParameterType::Text,
            StepParam::Bytes(_) => ParameterType::Bytea,
            StepParam::Int64(_) => ParameterType::Int8,
            StepParam::Float64(_) => ParameterType::Float8,
            StepParam::Bool(_) => ParameterType::Bool,
            StepParam::Json(_) => ParameterType::Jsonb,
            StepParam::Timestamp(_) => ParameterType::Timestamptz,
            StepParam::Uuid(_) => ParameterType::Uuid,
        }
    }
}

impl ToSql for BorrowedStepParam<'_> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut tokio_postgres::types::private::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match self.0 {
            StepParam::Null => Ok(tokio_postgres::types::IsNull::Yes),
            StepParam::Text(text) => text.as_str().to_sql_checked(ty, out),
            StepParam::Bytes(bytes) => bytes.as_slice().to_sql_checked(ty, out),
            StepParam::Int64(number) => number.to_sql_checked(ty, out),
            StepParam::Float64(number) => number.to_sql_checked(ty, out),
            StepParam::Bool(flag) => flag.to_sql_checked(ty, out),
            StepParam::Json(text) => {
                if *ty != Type::JSONB {
                    return Err(format!("expected jsonb parameter, got {}", ty.name()).into());
                }
                // The binary form of jsonb is its version byte 1 and the text.
                out.extend_from_slice(&[1]);
                out.extend_from_slice(text.as_bytes());
                Ok(tokio_postgres::types::IsNull::No)
            }
            StepParam::Timestamp(instant) => instant.to_sql_checked(ty, out),
            StepParam::Uuid(id) => id.to_sql_checked(ty, out),
        }
    }

    fn accepts(ty: &Type) -> bool {
        <&str as ToSql>::accepts(ty)
            || <&[u8] as ToSql>::accepts(ty)
            || <i64 as ToSql>::accepts(ty)
            || <f64 as ToSql>::accepts(ty)
            || <bool as ToSql>::accepts(ty)
            || *ty == Type::JSONB
            || <DateTime<Utc> as ToSql>::accepts(ty)
            || <Uuid as ToSql>::accepts(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

impl perennial_core_db::db::SizedValue for BorrowedStepParam<'_> {
    fn encoded_bytes(&self) -> usize {
        match self.0 {
            StepParam::Null => 0,
            StepParam::Text(text) => text.as_str().encoded_bytes(),
            StepParam::Bytes(bytes) => bytes.as_slice().encoded_bytes(),
            StepParam::Int64(number) => number.encoded_bytes(),
            StepParam::Float64(number) => number.encoded_bytes(),
            StepParam::Bool(flag) => flag.encoded_bytes(),
            // The version byte and the text.
            StepParam::Json(text) => 1 + text.len(),
            StepParam::Timestamp(instant) => instant.encoded_bytes(),
            StepParam::Uuid(id) => id.encoded_bytes(),
        }
    }
}

/// Borrowed parameter storage for [`answer_step_statement`]: inline on the
/// stack up to [`INLINE_STEP_PARAMS`], spilling to a `Vec` beyond that, with
/// zero boxing and zero payload cloning in both cases.
enum BorrowedParamStorage<'a> {
    Inline {
        len: usize,
        items: [BorrowedStepParam<'a>; INLINE_STEP_PARAMS],
    },
    Heap(Vec<BorrowedStepParam<'a>>),
}

impl<'a> BorrowedParamStorage<'a> {
    fn of(params: &'a [StepParam]) -> Self {
        if params.len() <= INLINE_STEP_PARAMS {
            let mut items = [NULL_BORROWED_PARAM; INLINE_STEP_PARAMS];
            for (slot, param) in items.iter_mut().zip(params) {
                *slot = BorrowedStepParam(param);
            }
            Self::Inline {
                len: params.len(),
                items,
            }
        } else {
            Self::Heap(params.iter().map(BorrowedStepParam).collect())
        }
    }

    fn as_slice(&self) -> &[BorrowedStepParam<'a>] {
        match self {
            Self::Inline { len, items } => &items[..*len],
            Self::Heap(items) => items.as_slice(),
        }
    }
}

/// Parameter references built over a [`BorrowedParamStorage`]: inline on the
/// stack up to [`INLINE_STEP_PARAMS`], spilling to a `Vec` beyond that.
enum BoundParamRefs<'a> {
    Inline {
        len: usize,
        refs: [(ParameterType, &'a dyn perennial_core_db::db::SizedValue); INLINE_STEP_PARAMS],
    },
    Heap(Vec<(ParameterType, &'a dyn perennial_core_db::db::SizedValue)>),
}

impl<'a> BoundParamRefs<'a> {
    fn of(values: &'a [BorrowedStepParam<'a>]) -> Self {
        if values.len() <= INLINE_STEP_PARAMS {
            let mut refs: [(ParameterType, &'a dyn perennial_core_db::db::SizedValue);
                INLINE_STEP_PARAMS] =
                [(ParameterType::Text, &NULL_BORROWED_PARAM); INLINE_STEP_PARAMS];
            for (slot, value) in refs.iter_mut().zip(values) {
                *slot = (
                    value.parameter_type(),
                    value as &dyn perennial_core_db::db::SizedValue,
                );
            }
            Self::Inline {
                len: values.len(),
                refs,
            }
        } else {
            Self::Heap(
                values
                    .iter()
                    .map(|value| {
                        (
                            value.parameter_type(),
                            value as &dyn perennial_core_db::db::SizedValue,
                        )
                    })
                    .collect(),
            )
        }
    }

    fn as_slice(&self) -> &[(ParameterType, &'a dyn perennial_core_db::db::SizedValue)] {
        match self {
            Self::Inline { len, refs } => &refs[..*len],
            Self::Heap(refs) => refs.as_slice(),
        }
    }
}

/// The text of a `json` or `jsonb` column as the server sends it. The text is
/// not parsed, so a number keeps every digit.
#[derive(Debug)]
struct JsonColumnText(String);

impl<'a> FromSql<'a> for JsonColumnText {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        // The binary form of jsonb is its version byte 1 and the text.
        let text_bytes = match *ty {
            Type::JSONB => match raw.split_first() {
                Some((1, rest)) => rest,
                _ => return Err("the jsonb value does not start with version 1".into()),
            },
            _ => raw,
        };
        Ok(Self(std::str::from_utf8(text_bytes)?.to_owned()))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSON || *ty == Type::JSONB
    }
}

/// The value of column `column` of `row`. Pure.
fn value_of(row: &tokio_postgres::Row, column: usize) -> Result<StepValue, StepStatementRefusal> {
    let kind = row.columns()[column].type_();
    let unsupported = |_| StepStatementRefusal::ColumnTypeNotSupported {
        column,
        type_name: kind.name().to_owned(),
    };
    macro_rules! read {
        ($rust:ty, $variant:ident) => {
            row.try_get::<_, Option<$rust>>(column)
                .map(|value| value.map_or(StepValue::Null, StepValue::$variant))
                .map_err(unsupported)
        };
    }
    match *kind {
        Type::BOOL => read!(bool, Bool),
        Type::INT2 => row
            .try_get::<_, Option<i16>>(column)
            .map(|value| value.map_or(StepValue::Null, |n| StepValue::Int64(i64::from(n))))
            .map_err(unsupported),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(column)
            .map(|value| value.map_or(StepValue::Null, |n| StepValue::Int64(i64::from(n))))
            .map_err(unsupported),
        Type::INT8 => read!(i64, Int64),
        Type::FLOAT4 => row
            .try_get::<_, Option<f32>>(column)
            .map(|value| value.map_or(StepValue::Null, |n| StepValue::Float64(f64::from(n))))
            .map_err(unsupported),
        Type::FLOAT8 => read!(f64, Float64),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => read!(String, Text),
        Type::BYTEA => read!(Vec<u8>, Bytes),
        Type::UUID => read!(Uuid, Uuid),
        Type::TIMESTAMPTZ => read!(DateTime<Utc>, Timestamp),
        // A function that returns nothing gives one `void` column, whose value
        // is an empty text and no fact.
        Type::VOID => Ok(StepValue::Null),
        Type::JSON | Type::JSONB => row
            .try_get::<_, Option<JsonColumnText>>(column)
            .map(|value| value.map_or(StepValue::Null, |json| StepValue::Json(json.0)))
            .map_err(unsupported),
        ref other => Err(StepStatementRefusal::ColumnTypeNotSupported {
            column,
            type_name: other.name().to_owned(),
        }),
    }
}

/// The rows of an answer as the answer form. Pure.
///
/// Errors: the answer has more rows than the first rows that were kept; a
/// column of a type that the answer form does not hold.
fn step_rows(first: &FirstRows<tokio_postgres::Row>) -> Result<Vec<StepRow>, StepStatementRefusal> {
    if first.answered > first.rows.len() {
        return Err(StepStatementRefusal::AnswerTooLarge {
            rows: first.answered,
        });
    }
    first
        .rows
        .iter()
        .map(|row| {
            (0..row.len())
                .map(|column| value_of(row, column))
                .collect::<Result<Vec<_>, _>>()
                .map(|values| StepRow { values })
        })
        .collect()
}

/// The failure of a statement as the answer form. Pure.
fn failure_of(failure: &StatementFailure) -> StepStatementFailure {
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            let server = cause.server_error();
            StepStatementFailure::ServerRefused {
                sqlstate: server.code().code().to_owned(),
                message: server.message().to_owned(),
            }
        }
        StatementFailure::NotSent { .. } => StepStatementFailure::NotSent {
            message: failure.to_string(),
        },
        StatementFailure::OutcomeUnknown { .. } => StepStatementFailure::OutcomeUnknown {
            message: failure.to_string(),
        },
    }
}

/// Runs `statement` on the transaction of the step.
///
/// Does not commit, roll back or release the savepoint. A statement that
/// failed on the server leaves the transaction aborted until the step ends.
pub fn run_step_statement<'a>(
    tx: &'a mut DatabaseStepTx<'_, '_>,
    statement: &'a StepStatement,
) -> EntryFuture<'a, StepStatementOutcome> {
    Box::pin(outcome_of_step_statement(tx, statement))
}

/// The body of [`run_step_statement`].
pub(crate) async fn outcome_of_step_statement(
    tx: &mut DatabaseStepTx<'_, '_>,
    statement: &StepStatement,
) -> StepStatementOutcome {
    match answer_step_statement(tx, statement).await {
        Ok(outcome) => outcome,
        Err(failure) => StepStatementOutcome::Failed(failure_of(&failure)),
    }
}

/// Runs `statement` as [`run_step_statement`] does, for a host that ends the
/// attempt of the step by the cause of a failure: a statement that failed is
/// the [`StatementFailure`] itself, and never [`StepStatementOutcome::Failed`].
pub async fn answer_step_statement(
    tx: &mut DatabaseStepTx<'_, '_>,
    statement: &StepStatement,
) -> Result<StepStatementOutcome, StatementFailure> {
    if let Some(word) = transaction_control_word(&statement.sql) {
        return Ok(StepStatementOutcome::Refused(
            StepStatementRefusal::TransactionControl { word },
        ));
    }
    let storage = BorrowedParamStorage::of(&statement.params);
    let parameters = BoundParamRefs::of(storage.as_slice());
    let answer = tx
        .query_first_rows_sql(
            HOST_STATEMENT_LOG_NAME,
            &statement.sql,
            parameters.as_slice(),
            STEP_STATEMENT_ROWS_MAXIMUM,
        )
        .await;
    let answer = match answer {
        Ok(answer) => answer,
        Err(StatementFailure::NotSent {
            cause: NotSentCause::TransactionAborted { by },
            ..
        }) => {
            return Ok(StepStatementOutcome::Refused(
                StepStatementRefusal::TransactionAborted { by },
            ));
        }
        Err(failure @ StatementFailure::NotSent { .. }) => {
            return match tx.stopped_by() {
                Some(by) => Ok(StepStatementOutcome::Refused(
                    StepStatementRefusal::StepStopped { by },
                )),
                None => Err(failure),
            };
        }
        Err(failure) => return Err(failure),
    };
    Ok(match step_rows(&answer.first) {
        Ok(rows) => StepStatementOutcome::Rows {
            rows,
            count: answer.count,
        },
        Err(refusal) => StepStatementOutcome::Refused(refusal),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transaction_control_statement_is_named_by_its_first_words() {
        for (sql, word) in [
            ("COMMIT", Some("COMMIT")),
            ("  rollback to savepoint x", Some("ROLLBACK")),
            ("release savepoint perennial_db_step_body", Some("RELEASE")),
            ("Begin", Some("BEGIN")),
            ("start transaction", Some("START")),
            ("/* paid */ COMMIT", Some("COMMIT")),
            ("-- paid\nCOMMIT", Some("COMMIT")),
            (";COMMIT", Some("COMMIT")),
            ("PREPARE TRANSACTION 'x'", Some("PREPARE TRANSACTION")),
            (
                "prepare /* it */ transaction 'x'",
                Some("PREPARE TRANSACTION"),
            ),
            (
                "PREPARE -- it\n TRANSACTION 'x'",
                Some("PREPARE TRANSACTION"),
            ),
            ("PREPARE find_order AS SELECT 1", None),
            ("PREPARE", None),
            ("/* COMMIT */ SELECT 1", None),
            ("SELECT 1", None),
            ("INSERT INTO t VALUES (1)", None),
            ("", None),
        ] {
            assert_eq!(transaction_control_word(sql), word, "{sql}");
        }
    }

    /// The server skips comments, white space and empty statements before the
    /// first word: none of them hides the word.
    #[test]
    fn a_comment_or_an_empty_statement_does_not_hide_a_transaction_control_word() {
        for (sql, word) in [
            ("/* x */ COMMIT", Some("COMMIT")),
            ("-- x\nCOMMIT", Some("COMMIT")),
            ("-- x\rCOMMIT", Some("COMMIT")),
            ("/* a /* b */ COMMIT */ ROLLBACK", Some("ROLLBACK")),
            ("/***/COMMIT", Some("COMMIT")),
            ("/* a */ -- b\n\t/* c */\nend", Some("END")),
            ("; COMMIT", Some("COMMIT")),
            (" ;/* x */; abort", Some("ABORT")),
            ("/* COMMIT */ SELECT 1", None),
            ("-- COMMIT\nSELECT 1", None),
            ("-- COMMIT", None),
            ("/* a /* b */ COMMIT", None),
            ("SELECT 1 /* x */", None),
            ("/", None),
        ] {
            assert_eq!(transaction_control_word(sql), word, "{sql}");
        }
    }

    #[test]
    fn a_json_column_keeps_the_digits_of_a_number_outside_the_float_range() {
        let text = r#"{"n": 123456789012345678901234567890}"#;
        let mut jsonb = vec![1_u8];
        jsonb.extend_from_slice(text.as_bytes());
        let from_jsonb = JsonColumnText::from_sql(&Type::JSONB, &jsonb).expect("jsonb");
        let from_json = JsonColumnText::from_sql(&Type::JSON, text.as_bytes()).expect("json");
        assert_eq!(from_jsonb.0, text);
        assert_eq!(from_json.0, text);
    }

    #[test]
    fn a_jsonb_column_of_an_unknown_version_is_refused() {
        assert!(JsonColumnText::from_sql(&Type::JSONB, &[2, b'1']).is_err());
        assert!(JsonColumnText::from_sql(&Type::JSONB, &[]).is_err());
    }

    /// Exact-count test: reading fixed-width and null columns in
    /// `value_of` matches `&Type` by reference without cloning `Type` or
    /// allocating on the heap.
    #[tokio::test]
    async fn value_of_matches_column_type_by_reference_with_zero_allocs() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;
        use perennial_core_store::test_support::TestDatabase;

        let database = TestDatabase::create_empty().await;
        let row = database
            .client()
            .query_one(
                "SELECT true, 7::int2, 42::int4, 99::int8, 1.5::float4, 2.5::float8, \
                 '0190a000-0000-7000-8000-000000000009'::uuid, \
                 '2026-01-02T03:04:05Z'::timestamptz, NULL::text",
                &[],
            )
            .await
            .expect("query scalar row");

        let before = alloc_count_of_this_thread();
        for _ in 0..100 {
            for column in 0..row.len() {
                let value = value_of(&row, column).expect("supported scalar column");
                assert!(!matches!(value, StepValue::Text(_) | StepValue::Bytes(_)));
            }
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "value_of over 900 scalar columns must make 0 heap allocations, got {allocs}"
        );

        database.drop().await;
    }

    /// Exact-count test: binding `StepParam` values (including 64 KiB
    /// `Text`, `Bytes`, and `Json` payloads) borrows directly without boxing
    /// or cloning payload bytes (0 heap allocs up to `INLINE_STEP_PARAMS`, and
    /// 0 payload-sized allocations when spilling past `INLINE_STEP_PARAMS`).
    #[test]
    fn step_params_bind_by_borrow_with_zero_payload_clones_and_zero_boxes() {
        use perennial_core_model::model_test_support::allocator::{
            alloc_count_of_this_thread, held_bytes_of_this_thread, peak_bytes_of_this_thread,
            start_peak_of_this_thread,
        };

        let large_text = "t".repeat(64 * 1024);
        let large_bytes = vec![0xAB_u8; 64 * 1024];
        let large_json = format!("{{\"k\":\"{}\"}}", "j".repeat(64 * 1024));
        let params = vec![
            StepParam::Null,
            StepParam::Text(large_text),
            StepParam::Bytes(large_bytes),
            StepParam::Int64(42),
            StepParam::Json(large_json),
            StepParam::Uuid(Uuid::from_u128(9)),
        ];

        let before = alloc_count_of_this_thread();
        let storage = BorrowedParamStorage::of(&params);
        let refs = BoundParamRefs::of(storage.as_slice());
        let slice = refs.as_slice();
        assert_eq!(slice.len(), 6);
        assert_eq!(slice[0].0, ParameterType::Text);
        assert_eq!(slice[1].0, ParameterType::Text);
        assert_eq!(slice[1].1.encoded_bytes(), 64 * 1024);
        assert_eq!(slice[2].0, ParameterType::Bytea);
        assert_eq!(slice[2].1.encoded_bytes(), 64 * 1024);
        assert_eq!(slice[4].0, ParameterType::Jsonb);
        assert_eq!(slice[4].1.encoded_bytes(), 1 + 64 * 1024 + 8);
        let inline_allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            inline_allocs, 0,
            "binding 6 StepParams (including 192 KiB of payloads) must make 0 heap allocations, got {inline_allocs}"
        );

        let mut wide = params;
        wide.push(StepParam::Float64(3.25));
        wide.push(StepParam::Bool(true));
        wide.push(StepParam::Timestamp(DateTime::UNIX_EPOCH));
        wide.push(StepParam::Int64(99));
        let base_held = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        let wide_storage = BorrowedParamStorage::of(&wide);
        let wide_refs = BoundParamRefs::of(wide_storage.as_slice());
        assert_eq!(wide_refs.as_slice().len(), 10);
        let peak_delta = peak_bytes_of_this_thread() - base_held;
        assert!(
            peak_delta < 4096,
            "spilling 10 StepParams with 192 KiB payloads must never copy payloads, peak delta was {peak_delta} bytes"
        );
    }
}
