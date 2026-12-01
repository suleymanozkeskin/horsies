//! What a failed start of a claimed task means for the task: a refusal of
//! this start, which the worker charges as an attempt, or a fault of the
//! child's process or environment, which charges nothing.
//!
//! One function decides ([`StartFailureKind::of`]) for every client: the
//! Rust child host and the TypeScript child (both through the core child
//! host), and the Python child (the bridge records `StartFailed.kind` and
//! `StopBeforeStartFailed.kind` from it).

use tokio_postgres::error::SqlState;

use crate::broker::error::BrokerError;
use crate::db::{sqlstate_transience, RefusalCause, StatementFailure, Transience};

/// SQLSTATEs of a permanent class that a server answers for its own state,
/// not for the statement: `read_only_sql_transaction` (25006), the answer of
/// a standby or of a demoted primary during a failover. A start refused
/// with one of them is not a refusal of this start.
const SERVER_STATE_SQLSTATES: [SqlState; 1] = [SqlState::READ_ONLY_SQL_TRANSACTION];

/// What a failed start, or a failed stop of a start that missed, means for
/// the task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartFailureKind {
    /// The start is not confirmed, and no server refused this start for
    /// good: nothing reached the server (no connection, a refused login,
    /// a refused TLS certificate, a closed pool, a statement-pooled URL,
    /// refused pool settings), the reply was lost, a cause that may clear
    /// (SQLSTATE classes 08, 40, 53, 55, 57; a cancel at the bound), or a
    /// server that answers for its own state (`read_only_sql_transaction`).
    /// The run ends `OWNERSHIP_UNCONFIRMED`: the worker releases the row
    /// with no attempt charged, and the next claim waits for the reclaim
    /// delay.
    Unconfirmed,
    /// The server ran the statement and refused it with a permanent
    /// SQLSTATE, or its answer does not decode or breaks the function's
    /// contract. The same start meets it again. The run ends
    /// `START_REFUSED`: the worker charges the attempt under the task's
    /// retry policy.
    Refused,
}

impl StartFailureKind {
    /// The kind of the start failure `error`. Pure.
    ///
    /// Variants that the start and its miss path do not produce
    /// (`Serialization`, `InvalidStatus`, `InvalidExecutionClass`,
    /// `HistoryReadContract`) are answers that do not decode, so they are
    /// [`StartFailureKind::Refused`]; the variants of an install, a send
    /// and the process runtime are faults of the environment, so they are
    /// [`StartFailureKind::Unconfirmed`].
    pub fn of(error: &BrokerError) -> Self {
        match error {
            BrokerError::Statement(failure) => Self::of_statement(failure),
            BrokerError::RowDecode(_)
            | BrokerError::ClaimContract(_)
            | BrokerError::TerminalizationContract(_)
            | BrokerError::InvalidWorkflowNodeStatus
            | BrokerError::Serialization(_)
            | BrokerError::InvalidStatus(_)
            | BrokerError::InvalidExecutionClass(_)
            | BrokerError::HistoryReadContract(_) => Self::Refused,
            BrokerError::PoolSettings(_)
            | BrokerError::ConnectionFailed(_)
            | BrokerError::InvalidConnectionSettings(_)
            | BrokerError::ListenerClosed
            | BrokerError::ProcessRuntime(_)
            | BrokerError::ReleaseLineAdvanced { .. }
            | BrokerError::ReleaseLine(_)
            | BrokerError::ReleaseLineChanged
            | BrokerError::ReleaseLineNotYetAdvanced { .. }
            | BrokerError::ClientFamilyMismatch { .. }
            | BrokerError::UnknownStoredFamily(_)
            | BrokerError::SchemaRefused(_)
            | BrokerError::InstallLock(_)
            | BrokerError::InstallCoverage(_)
            | BrokerError::IncompleteTaskHistoryCutover
            | BrokerError::InvalidClaimArgument(_)
            | BrokerError::PayloadMismatch { .. }
            | BrokerError::EnqueueConflictUnverifiable { .. }
            | BrokerError::IdempotencyKeyConflict { .. }
            | BrokerError::EnqueueContract(_)
            | BrokerError::RetentionClassKey(_) => Self::Unconfirmed,
        }
    }

    /// The kind of a failed statement: only a server refusal of the
    /// statement can be [`StartFailureKind::Refused`]. Pure.
    fn of_statement(failure: &StatementFailure) -> Self {
        match failure {
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => {
                Self::Unconfirmed
            }
            StatementFailure::StatementRefused { cause, .. } => match cause {
                RefusalCause::Server(error) => Self::of_server_refusal(error.code()),
                RefusalCause::CancelledAfterBound { .. } => Self::Unconfirmed,
            },
        }
    }

    /// The kind of a server refusal with SQLSTATE `code`. Pure.
    fn of_server_refusal(code: &SqlState) -> Self {
        match (
            sqlstate_transience(code),
            SERVER_STATE_SQLSTATES.contains(code),
        ) {
            (Transience::Transient, _) | (Transience::Permanent, true) => Self::Unconfirmed,
            (Transience::Permanent, false) => Self::Refused,
        }
    }

    /// The wire name of the kind in the Python bridge records. Pure.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unconfirmed => "UNCONFIRMED",
            Self::Refused => "REFUSED",
        }
    }
}

#[cfg(test)]
mod tests;
