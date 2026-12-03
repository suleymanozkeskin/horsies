//! History/database contract errors.

use crate::broker::core_rows::RowDecodeError;
use crate::broker::is_retryable_statement_failure;
use crate::db::StatementFailure;

/// The SQLSTATE of a statement that needs a history leaf that is missing.
/// Two checks raise it:
/// - a terminal write whose row no history leaf can take: the class
///   partition or the leaf of the row's UTC day does not exist, or the leaf
///   is detached or being detached (`horsies_require_history_leaf`,
///   `core/baseline/0006_history_functions.sql`, replaced by
///   `core/migrations/1023_history_leaf_detached.sql`). The message names
///   the class and the missing range; DETAIL names the missing relation.
/// - a published history reader that names a leaf whose relation is gone
///   (`horsies_render_history_reader`, replaced by
///   `core/migrations/1031_history_readers_refuse_a_missing_leaf.sql`): the
///   duplicate guard of each move, the provenance reader of a repeat send, a
///   send or a rerun in a caller's transaction, a cancel, and the detail and
///   result reads. The message names the reader; DETAIL names the relation.
///
/// Nothing of the statement committed. The code is in class 55, object not
/// in prerequisite state, so the statement is retryable: the next coverage
/// pass (the schema install, the worker start, the reaper, and the early
/// pass that a worker starts when an end write meets this refusal) creates
/// the leaf, or publishes the readers without a leaf that it cannot create,
/// and the same statement then succeeds.
pub const HISTORY_LEAF_MISSING_SQLSTATE: &str = "55H01";

/// Whether a failed statement was refused because a history leaf that it
/// needs is missing ([`HISTORY_LEAF_MISSING_SQLSTATE`]). The worker requests
/// an early coverage pass for [`HistoryLeafRefusal::LeafMissing`] only.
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
            | BrokerError::IncompleteTaskHistoryCutover
            | BrokerError::Serialization(_)
            | BrokerError::InvalidStatus(_)
            | BrokerError::InvalidExecutionClass(_)
            | BrokerError::ConnectionFailed(_)
            | BrokerError::InvalidConnectionSettings(_)
            | BrokerError::PayloadMismatch { .. }
            | BrokerError::EnqueueConflictUnverifiable { .. }
            | BrokerError::IdempotencyKeyConflict { .. }
            | BrokerError::EnqueueContract(_)
            | BrokerError::RetentionClassKey(_)
            | BrokerError::ClientFamilyMismatch { .. }
            | BrokerError::UnknownStoredFamily(_)
            | BrokerError::SchemaRefused(_)
            | BrokerError::InstallLock(_)
            | BrokerError::InstallCoverage(_)
            | BrokerError::ListenerClosed
            | BrokerError::TerminalizationContract(_)
            | BrokerError::HistoryReadContract(_)
            | BrokerError::InvalidClaimArgument(_)
            | BrokerError::ClaimContract(_)
            | BrokerError::PoolSettings(_)
            | BrokerError::RowDecode(_)
            | BrokerError::ReleaseLineNewer { .. }
            | BrokerError::ReleaseLineSuperseded { .. }
            | BrokerError::ReleaseLineNotYetAdvanced { .. }
            | BrokerError::ReleaseLine(_)
            | BrokerError::ReleaseLineMigrationFailed(_)
            | BrokerError::ReleaseLineChanged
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

    #[error("history archive decode error: {0}")]
    ArchiveDecode(#[from] crate::core::history::archive::versions::ArchiveDecodeError),

    #[error("history contract violation: {0}")]
    Contract(String),

    #[error("history leaf advisory lock is not held")]
    LeafLockNotHeld,
}

impl HistoryError {
    pub fn contract(detail: impl Into<String>) -> Self {
        Self::Contract(detail.into())
    }

    /// Whether the call may be retried: a core statement failure by its
    /// transience. Every other variant is not retryable (the rule of
    /// `WorkerError::is_retryable` for history errors).
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Statement(failure) => is_retryable_statement_failure(failure),
            Self::RowDecode(_)
            | Self::ArchiveDecode(_)
            | Self::Contract(_)
            | Self::LeafLockNotHeld => false,
        }
    }
}

#[cfg(test)]
mod leaf_refusal_tests {
    use std::time::Duration;

    use super::*;
    use crate::db::{
        CancelRequestOutcome, CheckoutFailure, NotSentCause, PoolRole, RefusalCause,
        UnknownOutcomeCause,
    };

    /// A statement that the server refused with SQLSTATE `code`.
    async fn refused(code: &str) -> StatementFailure {
        StatementFailure::StatementRefused {
            statement: "end_write",
            cause: RefusalCause::Server(Box::new(
                crate::test_support::raised_server_error(code, "test refusal").await,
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
}
