//! The cause of a failed statement or connection, in the few classes that a reader decides on.
//!
//! Each error type of the database layer has a `failure_cause` method with one exhaustive match, so a new variant has to
//! name its cause. The errors of the store have theirs in `perennial_core_store::failure_cause`.

use tokio_postgres::error::{DbError, SqlState};

use super::listener::{ListenerStartFailure, SubscribeError};
use super::{
    CheckoutFailure, ConnectError, ConnectFailure, NotSentCause, PoolingCheckFailure,
    SessionCheckUnfinished, StatementFailure, UnknownOutcomeCause,
};

/// What a failed core operation met.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FailureCause {
    /// The server answered with an error.
    Server(ServerErrorFacts),
    /// No answer from the server.
    Connection,
    /// A row, a stored value or a result broke the core's read contract.
    ContractViolation,
    /// A precondition of the operation does not hold.
    PreconditionFailed,
}

/// The facts of a server error that a client shows: the SQLSTATE and the
/// server's primary message (no detail, hint or context).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerErrorFacts {
    sqlstate: SqlState,
    primary_message: String,
}

impl ServerErrorFacts {
    /// The facts of `sqlstate` and `primary_message`. Pure.
    pub fn new(sqlstate: SqlState, primary_message: String) -> Self {
        Self {
            sqlstate,
            primary_message,
        }
    }

    /// The facts of the five-character SQLSTATE `code` and
    /// `primary_message`, for a caller that holds the code as text. Pure.
    pub fn of_code(code: &str, primary_message: String) -> Self {
        Self::new(SqlState::from_code(code), primary_message)
    }

    /// The facts of a server error of the driver. Pure.
    pub fn of(error: &DbError) -> Self {
        Self::new(error.code().clone(), error.message().to_owned())
    }

    /// The five-character SQLSTATE.
    pub fn sqlstate(&self) -> &SqlState {
        &self.sqlstate
    }

    /// The server's primary message.
    pub fn primary_message(&self) -> &str {
        &self.primary_message
    }
}

impl FailureCause {
    /// A server error. Pure.
    pub fn of_server_error(error: &DbError) -> Self {
        Self::Server(ServerErrorFacts::of(error))
    }

    /// A driver error: a server error when the driver carries one, else no
    /// answer from the server. Pure.
    pub fn of_driver_error(error: &tokio_postgres::Error) -> Self {
        match error.as_db_error() {
            Some(server_error) => Self::of_server_error(server_error),
            None => Self::Connection,
        }
    }

    /// Classify a [`FailureCause::Server`] or [`FailureCause::Connection`] into
    /// the closed SQLSTATE classification (`TransientCode` / `DeployCode` /
    /// `OutcomeUnknown` / `Unrecognized`).
    pub fn classify_sqlstate(&self, is_read_only: bool) -> crate::db::SqlStateClassification {
        match self {
            Self::Server(facts) => {
                crate::db::classify_transient_or_deploy(Some(facts.sqlstate().code()), is_read_only)
            }
            Self::Connection => crate::db::classify_transient_or_deploy(None, is_read_only),
            Self::ContractViolation | Self::PreconditionFailed => {
                crate::db::SqlStateClassification::Unrecognized
            }
        }
    }
}

impl ConnectError {
    /// The cause of a failed connection attempt. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match &self.cause {
            ConnectFailure::TimedOut { .. } | ConnectFailure::TransportFailed(_) => {
                FailureCause::Connection
            }
            ConnectFailure::ServerRefused(error) => FailureCause::of_server_error(error),
            ConnectFailure::SessionSetupFailed { error, .. } => {
                FailureCause::of_driver_error(error)
            }
            ConnectFailure::PasswordMissing(_)
            | ConnectFailure::AuthenticationFailedInClient(_)
            | ConnectFailure::ServerCertificateRefused(_)
            | ConnectFailure::SettingsRefusedByDriver(_)
            | ConnectFailure::RuntimeUnavailable(_) => FailureCause::PreconditionFailed,
        }
    }
}

impl CheckoutFailure {
    /// The cause of a failed checkout. A closed pool and a statement-pooled
    /// URL are preconditions of the checkout. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            CheckoutFailure::TimedOut { .. } => FailureCause::Connection,
            CheckoutFailure::ConnectFailed { cause, .. } => cause.failure_cause(),
            CheckoutFailure::PoolClosed { .. }
            | CheckoutFailure::StatementPooledUrl { .. }
            | CheckoutFailure::UrlKeepsNoSession { .. } => FailureCause::PreconditionFailed,
            CheckoutFailure::PoolingCheckFailed { cause, .. } => cause.failure_cause(),
            CheckoutFailure::SessionCheckUnfinished { cause, .. } => cause.failure_cause(),
        }
    }
}

impl PoolingCheckFailure {
    /// The cause of a statement-pooling check that could not finish. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            PoolingCheckFailure::SelectFailed(error) => FailureCause::of_driver_error(error),
            PoolingCheckFailure::ConnectionLost(_) | PoolingCheckFailure::TimedOut { .. } => {
                FailureCause::Connection
            }
        }
    }
}

impl SessionCheckUnfinished {
    /// The cause of a session check that could not finish. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            Self::Listen(refused) => refused.failure_cause(),
            Self::Connect(error) => error.failure_cause(),
            Self::Notify(error) => FailureCause::of_driver_error(error),
            Self::NotifyTimedOut { .. } | Self::ListenerInterrupted => FailureCause::Connection,
        }
    }
}

impl StatementFailure {
    /// The cause of a failed statement. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            StatementFailure::NotSent { cause, .. } => cause.failure_cause(),
            StatementFailure::StatementRefused { cause, .. } => {
                FailureCause::of_server_error(cause.server_error())
            }
            StatementFailure::OutcomeUnknown { cause, .. } => cause.failure_cause(),
        }
    }
}

impl NotSentCause {
    /// The cause of a statement that did not reach the server. An aborted
    /// transaction is a precondition of the statement. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            NotSentCause::Checkout(failure) => failure.failure_cause(),
            NotSentCause::ConnectionClosed
            | NotSentCause::ConnectionDiscarded
            | NotSentCause::StatementNameLost(_) => FailureCause::Connection,
            NotSentCause::PrepareFailed(error) => FailureCause::of_driver_error(error),
            NotSentCause::TransactionAborted { .. } => FailureCause::PreconditionFailed,
        }
    }
}

impl UnknownOutcomeCause {
    /// The cause of a statement whose reply was lost. A session that the
    /// server ended carries the server's error. A success reply after the
    /// replication-wait warning counts as no answer: the commit is not
    /// confirmed. So does work of the core that ended before it gave the
    /// answer. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            UnknownOutcomeCause::ConnectionLost(_)
            | UnknownOutcomeCause::DriverFailed(_)
            | UnknownOutcomeCause::NoReplyWithinBound { .. }
            | UnknownOutcomeCause::CommitNotAnswered { .. }
            | UnknownOutcomeCause::ReplicationWaitCancelled
            | UnknownOutcomeCause::WorkEndedWithNoAnswer => FailureCause::Connection,
            UnknownOutcomeCause::SessionTerminated(error) => FailureCause::of_server_error(error),
        }
    }
}

impl ListenerStartFailure {
    /// The cause of a listener that could not start. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            ListenerStartFailure::Connect(error) => error.failure_cause(),
            ListenerStartFailure::Listen(error) => FailureCause::of_driver_error(error),
            ListenerStartFailure::ListenTimedOut { .. } => FailureCause::Connection,
        }
    }
}

impl SubscribeError {
    /// The cause of a refused subscription. A full subscription table is a
    /// precondition of the subscription. Pure.
    pub fn failure_cause(&self) -> FailureCause {
        match self {
            SubscribeError::ListenerStopped | SubscribeError::TimedOut { .. } => {
                FailureCause::Connection
            }
            SubscribeError::SubscriptionLimit { .. } => FailureCause::PreconditionFailed,
            SubscribeError::StartFailed { cause } => cause.failure_cause(),
        }
    }
}
