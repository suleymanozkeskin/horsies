//! The values of caller statements: the parameter of a Rust value and the
//! Rust value of a result column.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::caller_transaction::runner::CallerTxError;
use crate::core::history::rerun::{
    CallerColumn, CallerRow, CallerRowRefused, CallerStatement, CallerType, RowBound, RowShape,
    StatementValue, CALLER_ROWS_MAXIMUM,
};

/// A Rust type that a caller statement binds and reads: it has one
/// [`CallerType`].
pub trait StatementField: Sized {
    /// The type of the column or the parameter.
    const CALLER_TYPE: CallerType;

    /// The value of `self` as a parameter.
    fn into_value(self) -> StatementValue;

    /// The Rust value of a result value, or `None` when the value is of
    /// another type or is `NULL`.
    fn from_value(value: &StatementValue) -> Option<Self>;
}

macro_rules! statement_field {
    ($rust:ty, $variant:ident, $caller:ident) => {
        impl StatementField for $rust {
            const CALLER_TYPE: CallerType = CallerType::$caller;

            fn into_value(self) -> StatementValue {
                StatementValue::$variant(self)
            }

            fn from_value(value: &StatementValue) -> Option<Self> {
                match value {
                    StatementValue::$variant(inner) => Some(inner.clone()),
                    _ => None,
                }
            }
        }
    };
}

statement_field!(bool, Bool, Bool);
statement_field!(i16, Int2, Int2);
statement_field!(i32, Int4, Int4);
statement_field!(i64, Int8, Int8);
statement_field!(String, Text, Text);
statement_field!(Vec<u8>, Bytea, Bytea);
statement_field!(Uuid, Uuid, Uuid);
statement_field!(DateTime<Utc>, Timestamptz, Timestamptz);
statement_field!(Vec<i16>, Int2Array, Int2Array);
statement_field!(Vec<i32>, Int4Array, Int4Array);
statement_field!(Vec<i64>, Int8Array, Int8Array);
statement_field!(Vec<String>, TextArray, TextArray);
statement_field!(Vec<Vec<u8>>, ByteaArray, ByteaArray);
statement_field!(Vec<Uuid>, UuidArray, UuidArray);
statement_field!(Vec<DateTime<Utc>>, TimestamptzArray, TimestamptzArray);

/// The parameter value of `value`.
pub fn param<T: StatementField>(value: T) -> StatementValue {
    value.into_value()
}

/// The parameter value of `value`, or SQL `NULL` of its type.
pub fn param_opt<T: StatementField>(value: Option<T>) -> StatementValue {
    match value {
        Some(value) => value.into_value(),
        None => StatementValue::Null(T::CALLER_TYPE),
    }
}

/// The value of the column `column` of `row`, which must not be `NULL`.
///
/// Errors: [`CallerTxError::Row`] for a column that the statement does not
/// declare or that holds a value of another type;
/// [`CallerTxError::NullInRequiredColumn`] for `NULL`.
pub fn read<T: StatementField>(
    row: &CallerRow,
    statement: &CallerStatement,
    column: &'static str,
) -> Result<T, CallerTxError> {
    let value = row.value(statement, column)?;
    check_type::<T>(value, statement, column)?;
    T::from_value(value).ok_or(CallerTxError::NullInRequiredColumn {
        statement: statement.name(),
        column,
    })
}

/// The refusal of a value whose type is not the type that the reader wants.
fn check_type<T: StatementField>(
    value: &StatementValue,
    statement: &CallerStatement,
    column: &'static str,
) -> Result<(), CallerTxError> {
    match value.caller_type() == T::CALLER_TYPE {
        true => Ok(()),
        false => Err(CallerTxError::Row(CallerRowRefused::TypeMismatch {
            statement: statement.name(),
            column,
            declared: T::CALLER_TYPE,
            given: value.caller_type(),
        })),
    }
}

/// The value of the column `column` of `row`, or `None` for SQL `NULL`.
///
/// Errors: [`CallerTxError::Row`] for a column that the statement does not
/// declare or that holds a value of another type.
pub fn read_opt<T: StatementField>(
    row: &CallerRow,
    statement: &CallerStatement,
    column: &'static str,
) -> Result<Option<T>, CallerTxError> {
    let value = row.value(statement, column)?;
    check_type::<T>(value, statement, column)?;
    Ok(T::from_value(value))
}

/// The shape of a statement that gives 0 to the most rows that a caller
/// statement may give ([`CALLER_ROWS_MAXIMUM`]).
///
/// Errors: [`CallerTxError::RowBound`] never for the constant bound; the type
/// states what the bound constructor may refuse.
pub fn at_most_batch() -> Result<RowShape, CallerTxError> {
    Ok(RowShape::AtMost(RowBound::new(CALLER_ROWS_MAXIMUM)?))
}

/// A result column of the name `name` and the type `value_type`.
pub const fn column(name: &'static str, value_type: CallerType) -> CallerColumn {
    CallerColumn { name, value_type }
}
