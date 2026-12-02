//! Whether the server of a long-lived session takes writes: the answer that
//! the probes of the worker liveness lock and of the listener read, and its
//! decode.
//!
//! A session keeps its server. PostgreSQL cannot turn a running primary into
//! a standby, so a session on a server in recovery was opened on a standby.
//! A primary that a failover fences with `default_transaction_read_only`
//! keeps its sessions, and answers each write with
//! `read_only_sql_transaction` (25006). Both servers report
//! `transaction_read_only` as `on`; `pg_is_in_recovery()` tells them apart.
//! The probes read both, as text: `pg_is_in_recovery()::text` (`true` or
//! `false`) and `current_setting('transaction_read_only')` (`on` or `off`).

use std::fmt;

/// The statement of the listener probe: the two columns that
/// [`server_writes_of`] reads.
pub(crate) const SERVER_WRITES_SQL: &str = "SELECT pg_is_in_recovery()::text AS in_recovery, \
     current_setting('transaction_read_only') AS transaction_read_only";

/// Whether the server of a session takes writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ServerWrites {
    /// A primary whose transactions are read-write by default.
    Accepted,
    /// The server takes no writes: every write of the session is refused
    /// with 25006.
    Refused(ReadOnlyServer),
}

/// Why a server takes no writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadOnlyServer {
    /// A standby: `pg_is_in_recovery()` is true.
    InRecovery,
    /// A primary whose transactions are read-only (`transaction_read_only`
    /// is on, from `default_transaction_read_only`): for example an old
    /// primary that a failover fenced.
    ReadOnlyTransactions,
}

impl fmt::Display for ReadOnlyServer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InRecovery => {
                formatter.write_str("the server of the session is a standby (in recovery)")
            }
            Self::ReadOnlyTransactions => formatter.write_str(
                "the server of the session runs read-only transactions \
                 (transaction_read_only is on)",
            ),
        }
    }
}

/// Two column values that are not an answer of a server: a text outside
/// `true`/`false` and `on`/`off`, or a server in recovery whose transactions
/// are not read-only (PostgreSQL makes every transaction of a standby
/// read-only).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "in_recovery {in_recovery:?} with transaction_read_only {transaction_read_only:?} is not an \
     answer of a server"
)]
pub(crate) struct ServerWritesUnknown {
    in_recovery: String,
    transaction_read_only: String,
}

/// The answer of the two columns: `in_recovery` is the text of
/// `pg_is_in_recovery()`, `transaction_read_only` the text of the setting.
/// Pure.
///
/// Errors: [`ServerWritesUnknown`].
pub(crate) fn server_writes_of(
    in_recovery: &str,
    transaction_read_only: &str,
) -> Result<ServerWrites, ServerWritesUnknown> {
    match (in_recovery, transaction_read_only) {
        ("false", "off") => Ok(ServerWrites::Accepted),
        ("true", "on") => Ok(ServerWrites::Refused(ReadOnlyServer::InRecovery)),
        ("false", "on") => Ok(ServerWrites::Refused(ReadOnlyServer::ReadOnlyTransactions)),
        (recovery, read_only) => Err(ServerWritesUnknown {
            in_recovery: recovery.to_owned(),
            transaction_read_only: read_only.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_primary_with_read_write_transactions_accepts_writes() {
        assert_eq!(server_writes_of("false", "off"), Ok(ServerWrites::Accepted));
    }

    #[test]
    fn a_standby_and_a_read_only_primary_refuse_writes() {
        assert_eq!(
            server_writes_of("true", "on"),
            Ok(ServerWrites::Refused(ReadOnlyServer::InRecovery))
        );
        assert_eq!(
            server_writes_of("false", "on"),
            Ok(ServerWrites::Refused(ReadOnlyServer::ReadOnlyTransactions))
        );
    }

    #[test]
    fn an_answer_outside_the_contract_does_not_decode() {
        for (recovery, read_only) in [("true", "off"), ("t", "off"), ("false", "true"), ("", "")] {
            assert_eq!(
                server_writes_of(recovery, read_only),
                Err(ServerWritesUnknown {
                    in_recovery: recovery.to_owned(),
                    transaction_read_only: read_only.to_owned(),
                }),
                "{recovery:?} {read_only:?}"
            );
        }
    }
}
