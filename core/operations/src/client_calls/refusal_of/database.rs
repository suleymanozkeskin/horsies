//! The database failure rule: how a failed statement becomes a [`Failure`].
//!
//! One function, [`database_failure`], serves every call that runs a
//! statement. The rule:
//! - a statement that never reached the server (`NotSent`) wrote nothing, so
//!   its answer never is "outcome unknown";
//! - a statement that the server refused wrote nothing;
//! - a statement whose reply was lost may have committed: the answer follows
//!   how the call is repaired ([`LostReplyRepair`]);
//! - a commit of a call of an attempt whose claim is gone is
//!   [`RefusalKind::AttemptLostClaim`]: nothing was written;
//! - on the caller's transaction, a failed statement is
//!   [`RefusalKind::CallerTransactionFailed`] with the code that names why.
//!
//! The SQLSTATE of the failure decides the code ([`classify_transient_or_deploy`]).
//! A SQLSTATE that the classification does not know is a defect.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::{Failure, RefusalOf};
use crate::operations::{CallSite, LostReplyRepair, StatementAccess};
use perennial_core_db::db::claim_of_call::is_claim_of_call_lost;
use perennial_core_db::db::{
    classify_transient_or_deploy, CheckoutFailure, ConnectError, ConnectFailure,
    ListenerStartFailure, NotSentCause, PoolingCheckFailure, SessionCheckUnfinished,
    SqlStateClassification, StatementFailure, SubscribeError, UnknownOutcomeCause,
    IN_FAILED_SQL_TRANSACTION,
};
use perennial_core_db::process_runtime::ProcessRuntimeRefusal;
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::sql_state::SqlStateCode;
use perennial_core_model::refusal::WhyUnknown;
use perennial_core_model::refusal::{
    CallerStatementCause, ContractDefect, CoreComponent, DefectCause, DefectSubject,
    PerennialDefect, RefusalDetail, RefusalKind, UnclassifiedSqlState,
};

/// What the database answered, as far as the call can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reach<'a> {
    /// The statement was never sent or the server refused it: nothing was
    /// written, and the SQLSTATE (if the server gave one) says why.
    NothingWritten(Option<&'a str>),
    /// The statement was sent and its answer is not known, for the reason
    /// `why`: it may have committed. The SQLSTATE is the one with which the
    /// server ended the session.
    MayHaveWritten {
        sqlstate: Option<&'a str>,
        why: WhyUnknown,
    },
}

/// The detail of a call that an attempt made after it lost its claim.
const CLAIM_OF_CALL_LOST_DETAIL: &str =
    "the attempt that made the call no longer holds its claim: \
     it ended, or its worker gave it back or was lost; nothing of the call was written";

/// The failure of `failure` at `site`: the one database failure rule. Pure.
pub fn database_failure(failure: &StatementFailure, site: &CallSite) -> Failure {
    let detail = failure.to_string();
    match failure {
        StatementFailure::NotSent { cause, .. } => not_sent_failure(cause, site, &detail),
        StatementFailure::StatementRefused { .. } if is_claim_of_call_lost(failure) => {
            Failure::refused(RefusalKind::AttemptLostClaim, CLAIM_OF_CALL_LOST_DETAIL)
        }
        StatementFailure::StatementRefused { cause, .. } => classified(
            Reach::NothingWritten(Some(cause.server_error().code().code())),
            site,
            &detail,
        ),
        StatementFailure::OutcomeUnknown { cause, .. } => {
            let (sqlstate, why) = match cause {
                UnknownOutcomeCause::SessionTerminated(error) => {
                    (Some(error.code().code()), WhyUnknown::ReplyLost)
                }
                UnknownOutcomeCause::ConnectionLost(_)
                | UnknownOutcomeCause::DriverFailed(_)
                | UnknownOutcomeCause::NoReplyWithinBound { .. }
                | UnknownOutcomeCause::CommitNotAnswered { .. }
                | UnknownOutcomeCause::ReplicationWaitCancelled => (None, WhyUnknown::ReplyLost),
                UnknownOutcomeCause::WorkEndedWithNoAnswer => {
                    (None, WhyUnknown::WorkEndedWithNoAnswer)
                }
            };
            classified(Reach::MayHaveWritten { sqlstate, why }, site, &detail)
        }
    }
}

/// The failure of a statement that never reached the server.
fn not_sent_failure(cause: &NotSentCause, site: &CallSite, detail: &str) -> Failure {
    match cause {
        NotSentCause::Checkout(checkout) => checkout_failure(checkout, site, detail),
        NotSentCause::ConnectionClosed => {
            transient(TransientCode::DatabaseConnectionClosed, site, detail)
        }
        NotSentCause::ConnectionDiscarded | NotSentCause::StatementNameLost(_) => {
            transient(TransientCode::DatabaseConnectionDiscarded, site, detail)
        }
        NotSentCause::PrepareFailed(error) => classified(
            Reach::NothingWritten(error.as_db_error().map(|server| server.code().code())),
            site,
            detail,
        ),
        NotSentCause::TransactionAborted { .. } => match site.access {
            // A call in the transaction of a database step, after a statement
            // of the body failed or an earlier call was refused.
            StatementAccess::CallerTransaction => {
                transaction_already_aborted(RefusalDetail::new(detail))
            }
            StatementAccess::ReadOnly | StatementAccess::Writes => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::StatementOnAbortedTransaction,
                },
                CoreComponent::Conversion,
            ),
        },
    }
}

/// The failure of a checkout from a pool.
fn checkout_failure(checkout: &CheckoutFailure, site: &CallSite, detail: &str) -> Failure {
    match checkout {
        CheckoutFailure::TimedOut { .. } => {
            transient(TransientCode::DatabasePoolWaitTimedOut, site, detail)
        }
        CheckoutFailure::ConnectFailed { cause, .. } => connect_failure(&cause.cause, site, detail),
        CheckoutFailure::PoolClosed { .. } => defect(
            DefectCause::ClientUsedAfterClose,
            CoreComponent::ClientHandle,
        ),
        CheckoutFailure::StatementPooledUrl { .. } => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::StatementPooledUrl,
            },
            CoreComponent::Conversion,
        ),
        CheckoutFailure::PoolingCheckFailed { cause, .. } => match cause {
            PoolingCheckFailure::SelectFailed(error) => classified(
                Reach::NothingWritten(error.as_db_error().map(|server| server.code().code())),
                site,
                detail,
            ),
            PoolingCheckFailure::ConnectionLost(_) => {
                transient(TransientCode::DatabaseConnectionLost, site, detail)
            }
            PoolingCheckFailure::TimedOut { .. } => {
                transient(TransientCode::DatabasePoolWaitTimedOut, site, detail)
            }
        },
        CheckoutFailure::UrlKeepsNoSession { .. } => {
            deploy(DeployCode::SessionUrlKeepsNoSessionState, site, detail)
        }
        CheckoutFailure::SessionCheckUnfinished { cause, .. } => {
            unfinished_check_failure(cause, site, detail)
        }
    }
}

/// The failure of a checkout whose session check could not finish. Pure.
fn unfinished_check_failure(
    cause: &SessionCheckUnfinished,
    site: &CallSite,
    detail: &str,
) -> Failure {
    match cause {
        SessionCheckUnfinished::Connect(error) => connect_failure(&error.cause, site, detail),
        SessionCheckUnfinished::Notify(error) => driver_error_failure(error, site, detail),
        SessionCheckUnfinished::Listen(SubscribeError::StartFailed { cause }) => {
            match cause.as_ref() {
                ListenerStartFailure::Connect(error) => connect_failure(&error.cause, site, detail),
                ListenerStartFailure::Listen(error) => driver_error_failure(error, site, detail),
                ListenerStartFailure::ListenTimedOut { .. } => {
                    transient(TransientCode::DatabaseStatementTimedOut, site, detail)
                }
            }
        }
        SessionCheckUnfinished::Listen(SubscribeError::ListenerStopped)
        | SessionCheckUnfinished::ListenerInterrupted => {
            transient(TransientCode::DatabaseConnectionLost, site, detail)
        }
        SessionCheckUnfinished::Listen(SubscribeError::SubscriptionLimit { .. }) => {
            deploy(DeployCode::ListenerSubscriptionLimitReached, site, detail)
        }
        SessionCheckUnfinished::Listen(SubscribeError::TimedOut { .. })
        | SessionCheckUnfinished::NotifyTimedOut { .. } => {
            transient(TransientCode::DatabaseStatementTimedOut, site, detail)
        }
    }
}

/// The failure of a connection attempt that a checkout made.
fn connect_failure(cause: &ConnectFailure, site: &CallSite, detail: &str) -> Failure {
    match cause {
        ConnectFailure::TimedOut { .. } | ConnectFailure::TransportFailed(_) => {
            transient(TransientCode::DatabaseUnreachable, site, detail)
        }
        ConnectFailure::ServerRefused(error) => classified(
            Reach::NothingWritten(Some(error.code().code())),
            site,
            detail,
        ),
        ConnectFailure::PasswordMissing(_) => {
            deploy(DeployCode::DatabasePasswordMissing, site, detail)
        }
        ConnectFailure::AuthenticationFailedInClient(_) => deploy(
            DeployCode::DatabaseAuthenticationFailedInClient,
            site,
            detail,
        ),
        ConnectFailure::ServerCertificateRefused(_) => {
            deploy(DeployCode::DatabaseServerCertificateRefused, site, detail)
        }
        ConnectFailure::SettingsRefusedByDriver(_) => deploy(
            DeployCode::DatabaseConnectionSettingsUnreadable,
            site,
            detail,
        ),
        ConnectFailure::SessionSetupFailed { error, .. } => match error.as_db_error() {
            Some(server) => classified(
                Reach::NothingWritten(Some(server.code().code())),
                site,
                detail,
            ),
            None => transient(TransientCode::DatabaseUnreachable, site, detail),
        },
        ConnectFailure::RuntimeUnavailable(refusal) => match refusal {
            ProcessRuntimeRefusal::StartFailed { .. } => defect(
                DefectCause::ProcessRuntimeStartRefused,
                CoreComponent::ProcessRuntime,
            ),
            ProcessRuntimeRefusal::ForkedAfterStart { .. } => defect(
                DefectCause::ProcessForkedAfterRuntimeStart,
                CoreComponent::ProcessRuntime,
            ),
        },
    }
}

/// The failure of a connection attempt `error`, made by a listener or a
/// relay outside any pool: the rule of a connect that a checkout made. Pure.
pub fn connect_error_failure(error: &ConnectError, site: &CallSite) -> Failure {
    connect_failure(&error.cause, site, &error.to_string())
}

/// The failure of a statement `error` that the driver refused before any
/// write: a server error follows the SQLSTATE rule; any other driver error is
/// a lost connection. Pure.
pub fn driver_error_failure(
    error: &tokio_postgres::Error,
    site: &CallSite,
    detail: &str,
) -> Failure {
    match error.as_db_error() {
        Some(server) => classified(
            Reach::NothingWritten(Some(server.code().code())),
            site,
            detail,
        ),
        None => transient(TransientCode::DatabaseConnectionLost, site, detail),
    }
}

/// A transient refusal `code` of a call that runs no statement of the
/// caller: its subject is the call. Pure.
pub(crate) fn transient_refusal(code: TransientCode, detail: &str) -> Failure {
    Failure::refused(RefusalKind::Transient(code), detail)
}

/// SQLSTATE `40003`: the server does not know if the statement completed.
const STATEMENT_COMPLETION_UNKNOWN: &str = "40003";
/// SQLSTATE `08007`: the server does not know if the transaction committed.
const TRANSACTION_RESOLUTION_UNKNOWN: &str = "08007";

/// The failure of a classified SQLSTATE at `site`.
fn classified(reach: Reach<'_>, site: &CallSite, detail: &str) -> Failure {
    let (sqlstate, may_have_written) = match reach {
        Reach::NothingWritten(sqlstate) => (sqlstate, None),
        Reach::MayHaveWritten { sqlstate, why } => (sqlstate, Some(why)),
    };
    match (site.access, may_have_written) {
        // A write whose reply is lost or whose session ended may have
        // committed: every SQLSTATE answers `OutcomeUnknown`, because a
        // caller told "transient" may repeat an unkeyed write. The SQLSTATE
        // stays in `detail`.
        (StatementAccess::Writes, Some(why)) => return outcome_unknown(site, why, detail),
        (StatementAccess::ReadOnly | StatementAccess::CallerTransaction, _)
        | (StatementAccess::Writes, None) => {}
    }
    // A statement of the caller's transaction that meets an aborted
    // transaction: the caller's own statement or an earlier call aborted it.
    if site.access == StatementAccess::CallerTransaction
        && sqlstate == Some(IN_FAILED_SQL_TRANSACTION)
    {
        return transaction_already_aborted(RefusalDetail::new(detail));
    }
    // A server that answers `40003` or `08007` to a statement of a write says
    // that it does not know if the statement completed: the reply of the write
    // is lost. Every other SQLSTATE of a refused statement is read as the
    // answer of a read: a write that may have written has returned above.
    let is_read_only = match (site.access, sqlstate) {
        (
            StatementAccess::Writes,
            Some(STATEMENT_COMPLETION_UNKNOWN | TRANSACTION_RESOLUTION_UNKNOWN),
        ) => false,
        (StatementAccess::Writes, _)
        | (StatementAccess::ReadOnly | StatementAccess::CallerTransaction, _) => true,
    };
    match classify_transient_or_deploy(sqlstate, is_read_only) {
        SqlStateClassification::Transient(code) => transient(code, site, detail),
        SqlStateClassification::Deploy(code) => deploy(code, site, detail),
        SqlStateClassification::OutcomeUnknown => {
            outcome_unknown(site, WhyUnknown::ReplyLost, detail)
        }
        SqlStateClassification::Unrecognized => unrecognized(sqlstate),
    }
}

/// The refusal of a call that meets a caller transaction that is aborted
/// already. The call changed nothing; the caller's transaction can only roll
/// back. Pure.
pub(crate) fn transaction_already_aborted(detail: RefusalDetail) -> Failure {
    Failure::refused_with_detail(
        RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::TransactionAlreadyAborted,
        },
        detail,
    )
}

/// A transient refusal at `site`.
fn transient(code: TransientCode, site: &CallSite, detail: &str) -> Failure {
    let kind = match site.access {
        StatementAccess::CallerTransaction => RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Transient(code),
        },
        StatementAccess::ReadOnly | StatementAccess::Writes => RefusalKind::Transient(code),
    };
    Failure::refused(kind, detail)
}

/// A deploy refusal at `site`.
fn deploy(code: DeployCode, site: &CallSite, detail: &str) -> Failure {
    let kind = match site.access {
        StatementAccess::CallerTransaction => RefusalKind::CallerTransactionFailed {
            cause: CallerStatementCause::Deploy(code),
        },
        StatementAccess::ReadOnly | StatementAccess::Writes => RefusalKind::Deploy(code),
    };
    Failure::refused(kind, detail)
}

/// The refusal of a write whose outcome is unknown for the reason `why`, by how the call is
/// repaired. The class of a call that a repeat repairs holds the reason. The two other classes of
/// a write hold none: no call of theirs is a send, and only a send can end with
/// [`WhyUnknown::WorkEndedWithNoAnswer`].
fn outcome_unknown(site: &CallSite, why: WhyUnknown, detail: &str) -> Failure {
    match &site.lost_reply {
        LostReplyRepair::Repeat(record) => Failure::refused(
            RefusalKind::OutcomeUnknown {
                why,
                lost_call: record.clone(),
            },
            detail,
        ),
        LostReplyRepair::CallAgain => {
            Failure::refused(RefusalKind::OutcomeUnknownCallAgain, detail)
        }
        LostReplyRepair::ReadsTheState => {
            Failure::refused(RefusalKind::OutcomeUnknownReadsTheState, detail)
        }
        LostReplyRepair::ReadOnly => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::ReadAnsweredOutcomeUnknown,
            },
            CoreComponent::Conversion,
        ),
    }
}

/// The defect of a SQLSTATE that no classification knows.
fn unrecognized(sqlstate: Option<&str>) -> Failure {
    let sqlstate = match sqlstate.map(SqlStateCode::parse) {
        Some(Ok(code)) => UnclassifiedSqlState::Code(code),
        Some(Err(_)) => UnclassifiedSqlState::CodeMalformed,
        None => UnclassifiedSqlState::NoCode,
    };
    defect(
        DefectCause::UnrecognizedSqlState { sqlstate },
        CoreComponent::Conversion,
    )
}

/// A defect failure of `cause` at the part `component`.
pub fn defect(cause: DefectCause, component: CoreComponent) -> Failure {
    Failure::Defect(PerennialDefect {
        subject: DefectSubject::Component(component),
        cause,
    })
}

impl RefusalOf for CheckoutFailure {
    fn failure(self, site: &CallSite) -> Failure {
        checkout_failure(&self, site, &self.to_string())
    }
}

impl RefusalOf for StatementFailure {
    fn failure(self, site: &CallSite) -> Failure {
        database_failure(&self, site)
    }
}
