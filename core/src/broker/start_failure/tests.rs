//! The kind of each start failure: only a refusal by the server of the
//! statement, with a permanent SQLSTATE that does not describe the server's
//! own state, and an answer that breaks the contract, are refusals of the
//! start.

use std::time::Duration;

use tokio_postgres::error::DbError;

use super::StartFailureKind;
use crate::broker::core_rows::RowDecodeError;
use crate::broker::error::BrokerError;
use crate::db::{
    CheckoutFailure, ConnectError, ConnectFailure, MaskedUrl, NotSentCause, PoolRole, RefusalCause,
    StatementFailure,
};

/// The server error of a statement that raises SQLSTATE `code`.
async fn server_error(code: &str) -> DbError {
    crate::test_support::raised_server_error(code, "test refusal").await
}

fn refused_with(error: DbError) -> BrokerError {
    BrokerError::Statement(StatementFailure::StatementRefused {
        statement: "start_attempt",
        cause: RefusalCause::Server(Box::new(error)),
    })
}

fn not_sent(cause: NotSentCause) -> BrokerError {
    BrokerError::Statement(StatementFailure::NotSent {
        statement: "start_attempt",
        cause,
    })
}

/// A checkout whose new connection the server refused at login with
/// `error`.
fn login_refused(error: DbError) -> BrokerError {
    not_sent(NotSentCause::Checkout(CheckoutFailure::ConnectFailed {
        role: PoolRole::Main,
        cause: Box::new(ConnectError {
            masked_url: MaskedUrl::for_tests("postgresql://horsies:***@db:5432/app"),
            cause: ConnectFailure::ServerRefused(Box::new(error)),
        }),
    }))
}

/// A refused login (bad password 28P01, no such role 28000, no such
/// database 3D000), a closed pool and a statement-pooled URL are permanent,
/// and no statement reached the server: the start is unconfirmed, not
/// refused. The task is not charged for a fault of the child's
/// environment.
#[tokio::test]
async fn a_failure_that_never_reached_the_server_is_unconfirmed() {
    for code in ["28P01", "28000", "3D000"] {
        let error = login_refused(server_error(code).await);
        assert!(!error.is_retryable(), "{code} is permanent");
        assert_eq!(
            StartFailureKind::of(&error),
            StartFailureKind::Unconfirmed,
            "{code}"
        );
    }
    for cause in [
        CheckoutFailure::PoolClosed {
            role: PoolRole::Main,
        },
        CheckoutFailure::StatementPooledUrl {
            masked_url: MaskedUrl::for_tests("postgresql://horsies:***@pgbouncer:6432/app"),
        },
        CheckoutFailure::TimedOut {
            role: PoolRole::Main,
            waited: Duration::from_secs(30),
        },
    ] {
        let error = not_sent(NotSentCause::Checkout(cause));
        assert_eq!(
            StartFailureKind::of(&error),
            StartFailureKind::Unconfirmed,
            "{error}"
        );
    }
    for error in [
        not_sent(NotSentCause::ConnectionClosed),
        not_sent(NotSentCause::TransactionAborted {
            failed_statement: "start_attempt",
        }),
        BrokerError::ConnectionFailed("the connection was lost".to_owned()),
    ] {
        assert_eq!(
            StartFailureKind::of(&error),
            StartFailureKind::Unconfirmed,
            "{error}"
        );
    }
}

/// The answers of a server for its own state (25006, the answer of a
/// standby or a demoted primary during a failover; 25P03; 58030) are
/// transient, and the start that met one is unconfirmed. A refusal whose
/// cause may clear is unconfirmed too, and so is a cancel at the bound.
#[tokio::test]
async fn a_server_state_refusal_and_a_refusal_that_may_clear_are_unconfirmed() {
    for code in ["25006", "25P03", "58030"] {
        let server_state = refused_with(server_error(code).await);
        assert!(server_state.is_retryable(), "{code} is transient");
        assert_eq!(
            StartFailureKind::of(&server_state),
            StartFailureKind::Unconfirmed,
            "{code}"
        );
    }
    for code in ["40001", "40P01", "55P03", "57014", "08006", "53300"] {
        assert_eq!(
            StartFailureKind::of(&refused_with(server_error(code).await)),
            StartFailureKind::Unconfirmed,
            "{code}"
        );
    }
    let cancelled = BrokerError::Statement(StatementFailure::StatementRefused {
        statement: "start_attempt",
        cause: RefusalCause::CancelledAfterBound {
            bound: Duration::from_secs(10),
            error: Box::new(server_error("57014").await),
        },
    });
    assert_eq!(
        StartFailureKind::of(&cancelled),
        StartFailureKind::Unconfirmed
    );
}

/// A refusal by the server of the statement with a permanent SQLSTATE
/// (a raise of a trigger, a check, corrupt data) and an answer that breaks
/// the contract of the function are refusals of the start: the same start
/// meets them again.
#[tokio::test]
async fn a_permanent_refusal_and_a_broken_answer_are_refused() {
    for code in ["P0001", "XX001", "23514", "22P02"] {
        assert_eq!(
            StartFailureKind::of(&refused_with(server_error(code).await)),
            StartFailureKind::Refused,
            "{code}"
        );
    }
    for error in [
        BrokerError::RowDecode(RowDecodeError::NoRow {
            statement: "start_attempt",
        }),
        BrokerError::ClaimContract("horsies_start_attempt returned 0 rows".to_owned()),
        BrokerError::TerminalizationContract(
            "horsies_workflow_task_stop_before_start returned 0 rows".to_owned(),
        ),
        BrokerError::InvalidWorkflowNodeStatus,
    ] {
        assert_eq!(
            StartFailureKind::of(&error),
            StartFailureKind::Refused,
            "{error}"
        );
    }
}

#[test]
fn each_kind_has_its_wire_name() {
    assert_eq!(StartFailureKind::Unconfirmed.as_str(), "UNCONFIRMED");
    assert_eq!(StartFailureKind::Refused.as_str(), "REFUSED");
}
