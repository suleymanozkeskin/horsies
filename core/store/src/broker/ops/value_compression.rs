//! The method that compresses the long stored values of the Perennial schema. The
//! baseline gives lz4 to each `bytea` column on a server that is built with it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;

use crate::broker::core_rows::{checkout_batch, column, one_row, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::{CorePool, TypedStatement};

/// What the server can do, and the `bytea` columns whose new long values it
/// does not compress with lz4. A column with no method of its own takes the
/// default of the server. The partitions are not read: each one is made with
/// the method of its parent.
static READ_VALUE_COMPRESSION: TypedStatement = TypedStatement::new(
    "ops_read_value_compression",
    "SELECT 'lz4' = ANY (s.enumvals) AS server_has_lz4, \
            (SELECT count(*) \
             FROM pg_class c \
             JOIN pg_attribute a ON a.attrelid = c.oid \
             WHERE c.relnamespace = 'perennial'::regnamespace::oid \
               AND c.relkind IN ('r', 'p') \
               AND NOT c.relispartition \
               AND a.attnum > 0 \
               AND NOT a.attisdropped \
               AND a.atttypid = 'bytea'::regtype::oid \
               AND coalesce(nullif(a.attcompression::text, ''), left(s.setting, 1)) <> 'l' \
            ) AS columns_without_lz4 \
     FROM pg_settings s \
     WHERE s.name = 'default_toast_compression'",
    &[],
);

/// How the schema compresses its long stored values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueCompression {
    /// Each value column uses lz4.
    Lz4,
    /// Some value column uses pglz.
    Pglz(PglzCause),
}

/// Why a value column uses pglz.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PglzCause {
    /// The server is built without lz4.
    ServerHasNoLz4,
    /// The server has lz4, and `columns` value columns do not use it: for
    /// example, the schema was restored from a server without lz4.
    ColumnsWithoutLz4 { columns: u64 },
}

impl fmt::Display for ValueCompression {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Lz4 => formatter.write_str("lz4"),
            Self::Pglz(PglzCause::ServerHasNoLz4) => {
                formatter.write_str("pglz: this server has no lz4")
            }
            Self::Pglz(PglzCause::ColumnsWithoutLz4 { columns }) => {
                write!(
                    formatter,
                    "pglz in {columns} columns: they have no lz4 setting"
                )
            }
        }
    }
}

/// The compression that these facts of the server and its columns mean. Pure.
fn compression_of(server_has_lz4: bool, columns_without_lz4: u64) -> ValueCompression {
    match (server_has_lz4, columns_without_lz4) {
        (false, _) => ValueCompression::Pglz(PglzCause::ServerHasNoLz4),
        (true, 0) => ValueCompression::Lz4,
        (true, columns) => ValueCompression::Pglz(PglzCause::ColumnsWithoutLz4 { columns }),
    }
}

/// Reads how the schema compresses its long stored values.
///
/// Errors: [`BrokerError`] for a failed read or a row outside the statement.
pub async fn read_value_compression(
    pool: &CorePool,
    log: StatementLog,
) -> Result<ValueCompression, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_VALUE_COMPRESSION, deadline).await?;
    let statement = READ_VALUE_COMPRESSION.bind().finish();
    let rows = read_on(&mut conn, log, &statement, deadline).await?;
    let row = one_row(rows, &READ_VALUE_COMPRESSION)?;
    let columns: i64 = column(&row, &READ_VALUE_COMPRESSION, "columns_without_lz4")?;
    Ok(compression_of(
        column(&row, &READ_VALUE_COMPRESSION, "server_has_lz4")?,
        columns.unsigned_abs(),
    ))
}

#[cfg(test)]
#[path = "value_compression_tests.rs"]
mod tests;
