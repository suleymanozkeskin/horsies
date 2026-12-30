//! History/database contract errors.

use crate::broker::contract_breach::ContractBreach;
use crate::broker::is_retryable_statement_failure;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::StatementFailure;

/// The SQLSTATE that means "a partition leaf that the statement needs is
/// missing, detached, or being detached".
///
/// No SQL function of the baseline raises it. A send and a start check their id
/// range before they write, and a statement that names a missing leaf gets the
/// `42P01` of the server. The readers of SQLSTATEs know the code as retryable:
/// it is in class 55 (object not in prerequisite state), nothing of such a
/// statement committed, and the periodic coverage pass creates the leaf.
pub const HISTORY_LEAF_MISSING_SQLSTATE: &str = "55H01";

/// Whether a failed statement was refused because a history leaf that it
/// needs is missing ([`HISTORY_LEAF_MISSING_SQLSTATE`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryLeafRefusal {
    /// The server refused the statement with `55H01`: nothing of it
    /// committed, and a coverage pass clears the cause.
    LeafMissing,
    /// Any other failure: another SQLSTATE, a statement that was not sent,
    /// or a statement whose outcome is unknown.
    OtherCause,
}

impl HistoryLeafRefusal {
    /// The refusal of a statement that failed with `failure`. Pure.
    pub(crate) fn of_statement_failure(failure: &StatementFailure) -> HistoryLeafRefusal {
        match failure {
            StatementFailure::StatementRefused { cause, .. } => {
                HistoryLeafRefusal::of_sqlstate(cause.server_error().code().code())
            }
            StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => {
                HistoryLeafRefusal::OtherCause
            }
        }
    }

    /// The refusal of a broker call that failed with `error`: a statement
    /// failure by [`HistoryLeafRefusal::of_statement_failure`]; any other
    /// broker error sent no statement that a history leaf refused. Pure.
    pub(crate) fn of_broker_error(error: &crate::broker::BrokerError) -> HistoryLeafRefusal {
        use crate::broker::BrokerError;
        match error {
            BrokerError::Statement(failure) => HistoryLeafRefusal::of_statement_failure(failure),
            BrokerError::InvalidWorkflowNodeStatus
            | BrokerError::Serialization(_)
            | BrokerError::InvalidStatus(_)
            | BrokerError::InvalidExecutionClass(_)
            | BrokerError::ConnectionFailed(_)
            | BrokerError::InvalidConnectionSettings(_)
            | BrokerError::ClientFamilyMismatch { .. }
            | BrokerError::SchemaRefused(_)
            | BrokerError::InstallLock(_)
            | BrokerError::ListenerClosed
            | BrokerError::TerminalizationContract(_)
            | BrokerError::ReadContract(_)
            | BrokerError::ClaimContract(_)
            | BrokerError::EndingCauseMissing { .. }
            | BrokerError::EndNotEncoded(_)
            | BrokerError::PoolSettings(_)
            | BrokerError::RowDecode(_)
            | BrokerError::ProcessRuntime(_) => HistoryLeafRefusal::OtherCause,
        }
    }

    /// The refusal of a statement that the server refused with the
    /// five-character SQLSTATE `code`. Pure.
    pub(crate) fn of_sqlstate(code: &str) -> HistoryLeafRefusal {
        match code == HISTORY_LEAF_MISSING_SQLSTATE {
            true => HistoryLeafRefusal::LeafMissing,
            false => HistoryLeafRefusal::OtherCause,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum HistoryError {
    /// A statement on a core pool failed with one of the statement layer's
    /// three outcomes. Retryable when its cause may clear.
    #[error("database error: {0}")]
    Statement(#[from] StatementFailure),

    /// A row of a core statement does not have the shape its reader
    /// requires. Not retryable.
    #[error("{0}")]
    RowDecode(#[from] RowDecodeError),

    /// A stored row, or an answer of the database, breaks the contract of its
    /// reader, or a call asks for a partition that cannot be: the breach names
    /// the subject and what is wrong with it. Not retryable: the same call
    /// meets it again.
    #[error("{0}")]
    ReadContract(#[from] ContractBreach),

    #[error("history leaf advisory lock is not held")]
    LeafLockNotHeld,
}

impl HistoryError {
    /// Whether the call failed because its pool is closed. Pure.
    pub fn pool_is_closed(&self) -> bool {
        matches!(self, Self::Statement(failure) if failure.pool_is_closed())
    }

    /// Whether the call may be retried: a core statement failure by its
    /// transience. Every other variant is not retryable (the rule of
    /// `WorkerError::is_retryable` for history errors).
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Statement(failure) => is_retryable_statement_failure(failure),
            Self::RowDecode(_) | Self::ReadContract(_) | Self::LeafLockNotHeld => false,
        }
    }
}

#[cfg(test)]
mod leaf_refusal_tests {
    use std::time::Duration;

    use super::*;
    use perennial_core_db::db::{
        CancelRequestOutcome, CheckoutFailure, NotSentCause, PoolRole, RefusalCause,
        UnknownOutcomeCause,
    };

    /// A statement that the server refused with SQLSTATE `code`.
    async fn refused(code: &str) -> StatementFailure {
        StatementFailure::StatementRefused {
            statement: "end_write",
            cause: RefusalCause::Server(Box::new(
                perennial_core_db::db_test_support::errors::raised_server_error(
                    code,
                    "test refusal",
                )
                .await,
            )),
        }
    }

    /// `55H01` refused is a missing leaf; every other SQLSTATE (the missing
    /// relation `42P01` of an older reader, the lock refusal `55P03` of the
    /// same class, a CHECK `23514`) is another cause.
    #[tokio::test]
    async fn only_a_refusal_with_55h01_is_a_missing_leaf() {
        assert_eq!(
            HistoryLeafRefusal::of_statement_failure(&refused("55H01").await),
            HistoryLeafRefusal::LeafMissing
        );
        for code in ["42P01", "55P03", "23514"] {
            assert_eq!(
                HistoryLeafRefusal::of_statement_failure(&refused(code).await),
                HistoryLeafRefusal::OtherCause,
                "{code}"
            );
        }
        assert_eq!(
            HistoryLeafRefusal::of_broker_error(&crate::broker::BrokerError::Statement(
                refused("55H01").await
            )),
            HistoryLeafRefusal::LeafMissing
        );
        assert_eq!(
            HistoryLeafRefusal::of_broker_error(&crate::broker::BrokerError::ListenerClosed),
            HistoryLeafRefusal::OtherCause
        );
    }

    /// A statement that was not sent and a statement whose reply was lost
    /// are another cause: no server refused them.
    #[test]
    fn a_statement_not_sent_or_with_an_unknown_outcome_is_another_cause() {
        let not_sent = StatementFailure::NotSent {
            statement: "end_write",
            cause: NotSentCause::Checkout(CheckoutFailure::PoolClosed {
                role: PoolRole::Main,
            }),
        };
        let unknown = StatementFailure::OutcomeUnknown {
            statement: "end_write",
            cause: UnknownOutcomeCause::NoReplyWithinBound {
                bound: Duration::from_secs(1),
                grace: Duration::from_secs(1),
                cancel: CancelRequestOutcome::TimedOut {
                    bound: Duration::from_secs(1),
                },
            },
        };
        assert_eq!(
            HistoryLeafRefusal::of_statement_failure(&not_sent),
            HistoryLeafRefusal::OtherCause
        );
        assert_eq!(
            HistoryLeafRefusal::of_statement_failure(&unknown),
            HistoryLeafRefusal::OtherCause
        );
    }

    /// A history failure is retryable only when it is a statement failure
    /// whose cause may clear; a row of the wrong shape, a contract violation
    /// and a leaf lock that is not held are not.
    #[tokio::test]
    async fn a_history_failure_is_retryable_only_when_its_statement_cause_may_clear() {
        for (code, retryable) in [
            ("40001", true),
            ("55P03", true),
            ("42P01", false),
            ("23514", false),
        ] {
            assert_eq!(
                HistoryError::Statement(refused(code).await).is_retryable(),
                retryable,
                "{code}"
            );
        }
        let not_sent = StatementFailure::NotSent {
            statement: "end_write",
            cause: NotSentCause::Checkout(CheckoutFailure::PoolClosed {
                role: PoolRole::Main,
            }),
        };
        assert!(!HistoryError::Statement(not_sent).is_retryable());
        assert!(
            !HistoryError::RowDecode(RowDecodeError::NoRow { statement: "read" }).is_retryable()
        );
        let breach = ContractBreach::partition_missing("task run 7", "perennial_task_runs_c1");
        assert!(!HistoryError::from(breach).is_retryable());
        assert!(!HistoryError::LeafLockNotHeld.is_retryable());
    }
}
