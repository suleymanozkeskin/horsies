//! Why a row that a statement returned does not decode.

/// A row of a core statement that does not have the shape its reader
/// requires. The same statement meets it again, so it is not retryable.
#[derive(Debug, thiserror::Error)]
pub enum RowDecodeError {
    /// The statement returned no row where its reader requires one.
    #[error("statement `{statement}` returned no row")]
    NoRow { statement: &'static str },
    /// A column is missing, or its value does not decode into the reader's
    /// Rust type.
    #[error("statement `{statement}`: column `{column}` did not decode: {cause}")]
    Column {
        statement: &'static str,
        column: &'static str,
        cause: tokio_postgres::Error,
    },
    /// The rows break the result contract of the SQL function the statement
    /// calls (an unknown row kind, a missing end row).
    #[error("statement `{statement}` returned rows outside its contract: {reason}")]
    Shape {
        statement: &'static str,
        reason: String,
    },
}
