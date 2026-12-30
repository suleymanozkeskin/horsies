//! The cause of a failed core operation, as a client names it to its user.
//!
//! A client turns the failure of a core operation into its own error value
//! (Python: the exception classes of `perennial._core`). [`FailureCause`] is
//! the closed set of causes:
//! - [`FailureCause::Server`]: the server answered a statement, or the start
//!   of a connection, with an error. It carries the SQLSTATE and the
//!   server's primary message.
//! - [`FailureCause::Connection`]: the operation got no answer from the
//!   server: a connect or a checkout that failed or timed out, a lost
//!   connection, or a reply that did not come within its bound.
//! - [`FailureCause::ContractViolation`]: a row, a stored value or a result
//!   broke the contract that the core reads it with. The same call meets it
//!   again.
//! - [`FailureCause::PreconditionFailed`]: a precondition of the operation
//!   does not hold: the settings, the database's client family or schema, an
//!   argument, a row that the call names, a key or a lock that another
//!   command holds, a usable transaction, or a client that can build a child
//!   spec now.
//!
//! Each error type of the core that a client turns into a failure record has
//! a `failure_cause` method with one exhaustive match, so a new variant has
//! to name its cause. Whether the cause may clear stays the error's own
//! `is_retryable` (or `transience`) rule.

use crate::broker::process_listener::ListenError;
use crate::broker::BrokerError;
use crate::history::errors::HistoryError;
use perennial_core_db::db::failure_cause::{FailureCause, ServerErrorFacts};

impl ListenError {
    /// The cause of a refused subscription on the broker's listener. A
    /// broker without a listener and refused session settings are
    /// preconditions. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            ListenError::NoSessionUrl | ListenError::PlanRefused(_) => {
                FailureCause::PreconditionFailed
            }
            ListenError::Subscribe(refused) => refused.failure_cause(),
        }
    }
}

impl BrokerError {
    /// The cause of a broker error. Pure.
    ///
    /// - A statement or a driver error: by its outcome and SQLSTATE.
    /// - A lost connection or a stopped listener: [`FailureCause::Connection`].
    /// - Stored data or rows that break their reader: [`FailureCause::ContractViolation`].
    /// - Refused settings, a database of another family or schema, a claim argument out of range, a held install lock, a
    ///   release line that refuses the process or changed during its check, a
    ///   process runtime that refused the call, a value codec that failed on the end of a run:
    ///   [`FailureCause::PreconditionFailed`].
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::Statement(failure) => failure.failure_cause(),
            Self::ConnectionFailed(_) | Self::ListenerClosed => FailureCause::Connection,
            Self::Serialization(_)
            | Self::InvalidStatus(_)
            | Self::InvalidExecutionClass(_)
            | Self::TerminalizationContract(_)
            | Self::ReadContract(_)
            | Self::ClaimContract(_)
            | Self::EndingCauseMissing { .. }
            | Self::RowDecode(_) => FailureCause::ContractViolation,
            Self::InvalidWorkflowNodeStatus
            | Self::InvalidConnectionSettings(_)
            | Self::ClientFamilyMismatch { .. }
            | Self::SchemaRefused(_)
            | Self::InstallLock(_)
            | Self::PoolSettings(_)
            | Self::EndNotEncoded(_)
            | Self::ProcessRuntime(_) => FailureCause::PreconditionFailed,
        }
    }
}

impl HistoryError {
    /// The cause of a history error. A leaf lock that is not held is a
    /// precondition. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::Statement(failure) => failure.failure_cause(),
            Self::RowDecode(_) | Self::ReadContract(_) => FailureCause::ContractViolation,
            Self::LeafLockNotHeld => FailureCause::PreconditionFailed,
        }
    }
}

// Deferred to task-path, workflow-engine, and observability phases:
// `failure_cause` impls for `ChildSpecUnavailable`, `WorkflowError`,
// `ClientStartError`, `BatchWriteError`, `CoveragePassError`,
// `PrunePassError`, `MonitoringQueryErrorSource`, `MonitoringQueryError`.

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_postgres::error::SqlState;

    use super::*;
    use crate::broker::contract_breach::ContractBreach;
    use perennial_core_db::db::{
        AbortedBy, CancelRequestOutcome, NotSentCause, StatementFailure, UnknownOutcomeCause,
    };

    #[test]
    fn a_reply_lost_after_its_bound_is_a_connection_failure() {
        let failure = StatementFailure::OutcomeUnknown {
            statement: "probe",
            cause: UnknownOutcomeCause::NoReplyWithinBound {
                bound: Duration::from_secs(1),
                grace: Duration::from_secs(1),
                cancel: CancelRequestOutcome::Sent,
            },
        };
        assert_eq!(failure.failure_cause(), FailureCause::Connection);
    }

    #[test]
    fn an_aborted_transaction_is_a_failed_precondition() {
        let failure = StatementFailure::NotSent {
            statement: "probe",
            cause: NotSentCause::TransactionAborted {
                by: AbortedBy::RefusedCall,
            },
        };
        assert_eq!(failure.failure_cause(), FailureCause::PreconditionFailed);
    }

    #[test]
    fn a_broken_row_contract_is_a_contract_violation() {
        let breach =
            || ContractBreach::impossible("the release of workflow run 8", "it answered no row");
        for error in [
            BrokerError::ReadContract(breach()),
            BrokerError::ClaimContract(breach()),
            BrokerError::TerminalizationContract(breach()),
        ] {
            assert_eq!(error.failure_cause(), FailureCause::ContractViolation);
            assert!(!error.is_retryable());
        }
    }

    #[test]
    fn a_lost_connection_and_a_stopped_listener_are_connection_failures() {
        assert_eq!(
            BrokerError::ConnectionFailed("reset".to_owned()).failure_cause(),
            FailureCause::Connection
        );
        assert_eq!(
            BrokerError::ListenerClosed.failure_cause(),
            FailureCause::Connection
        );
    }

    #[test]
    fn server_facts_keep_the_sqlstate_and_the_primary_message() {
        let facts = ServerErrorFacts::new(
            SqlState::LOCK_NOT_AVAILABLE,
            "could not obtain lock".to_owned(),
        );
        assert_eq!(facts.sqlstate().code(), "55P03");
        assert_eq!(facts.primary_message(), "could not obtain lock");
    }
}
