//! Rows and parameters above the payload limit of a kept connection.

use crate::db::{CorePool, ParameterType, PooledConnection, TypedStatement};
use std::future::Future;

/// The 4-byte length that a row holds before the bytes of each column.
pub(crate) const COLUMN_LENGTH_BYTES: u64 = 4;

pub(crate) static SEND_TEXT: TypedStatement = TypedStatement::new(
    "send_text",
    "SELECT octet_length($1)",
    &[ParameterType::Text],
);

pub(crate) static READ_ROW: TypedStatement =
    TypedStatement::new("read_row", "SELECT repeat('x', $1)", &[ParameterType::Int4]);

/// Sends a text parameter of `bytes` bytes: the driver encodes exactly
/// `bytes` bytes for it.
pub async fn send_text(connection: &mut PooledConnection, pool: &CorePool, bytes: u64) {
    let text = "x".repeat(usize::try_from(bytes).expect("a test size fits usize"));
    let rows = connection
        .query(
            &SEND_TEXT.bind().value(&text).finish(),
            pool.caller_work_deadline(),
        )
        .await
        .expect("the server reads the text");
    let length: i32 = rows.first().expect("one row").get(0);
    assert_eq!(u64::try_from(length).expect("a length"), bytes);
}

/// Reads one row of one text column of `row_bytes` bytes, its length
/// included.
pub async fn read_row(connection: &mut PooledConnection, pool: &CorePool, row_bytes: u64) {
    let repeat = i32::try_from(row_bytes - COLUMN_LENGTH_BYTES).expect("a test size fits int4");
    let rows = connection
        .query(
            &READ_ROW.bind().value(&repeat).finish(),
            pool.caller_work_deadline(),
        )
        .await
        .expect("the server sends the row");
    let row = rows.first().expect("one row");
    assert_eq!(
        u64::try_from(row.raw_size_bytes()).expect("a size"),
        row_bytes
    );
}
