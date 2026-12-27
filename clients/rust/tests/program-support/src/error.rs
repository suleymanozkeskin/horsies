//! The failures of the support code. Each one names the subject and the cause.

use std::fmt;

#[derive(Debug)]
pub enum SupportError {
    /// `PERENNIAL_TEST_DATABASE_URL` is not set. Nothing was changed.
    ServerUrlMissing,
    /// The server URL does not parse, or has no database path to replace. Nothing was changed.
    ServerUrlInvalid { cause: String },
    /// `PERENNIAL_TEST_DATABASE_PREFIX` is not a lowercase identifier of at most 24 bytes that ends in `_`.
    PrefixInvalid { prefix: String },
    /// A statement or a connection of the test server failed. A database may be left behind.
    Server { subject: String, cause: String },
    /// A worker process did not start, or did not stop. A process may be left behind.
    Process { subject: String, cause: String },
    /// A condition did not hold within its bound.
    TimedOut { subject: String },
}

impl fmt::Display for SupportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SupportError::ServerUrlMissing => {
                formatter.write_str("PERENNIAL_TEST_DATABASE_URL names the test server")
            }
            SupportError::ServerUrlInvalid { cause } => {
                write!(formatter, "the test server URL is invalid: {cause}")
            }
            SupportError::PrefixInvalid { prefix } => {
                write!(
                    formatter,
                    "PERENNIAL_TEST_DATABASE_PREFIX {prefix:?} is not a lowercase identifier of at most 24 bytes that ends in `_`"
                )
            }
            SupportError::Server { subject, cause } => write!(formatter, "{subject}: {cause}"),
            SupportError::Process { subject, cause } => write!(formatter, "{subject}: {cause}"),
            SupportError::TimedOut { subject } => write!(formatter, "timed out: {subject}"),
        }
    }
}

impl std::error::Error for SupportError {}
