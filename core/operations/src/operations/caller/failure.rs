//! The failure of a statement on the caller's transaction, as a [`Failure`].
//!
//! The caller's transaction commits nothing before the caller commits, so a
//! failed statement is a read: its SQLSTATE decides the code, and the answer
//! is [`RefusalKind::CallerTransactionFailed`] with that code. A failure that
//! only a defect of the core or of the adapter can make is a [`Failure::Defect`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::{defect, transaction_already_aborted};
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::caller::runner::CallerTxError;
use crate::operations::CallSite;
use perennial_core_db::db::{
    classify_transient_or_deploy, SqlStateClassification, IN_FAILED_SQL_TRANSACTION,
};
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::core::sql_state::SqlStateOf;
use perennial_core_model::refusal::{
    CallerStatementCause, ContractDefect, CoreComponent, DefectCause, Failure, Refusal,
    RefusalKind, StoredWhat,
};

/// The failure of a statement that the caller's driver failed with `sqlstate`. `detail`
/// has the text of the driver. Every failure is a refusal of the call: the server or the
/// driver made it, and no caller can rule it out.
///
/// A SQLSTATE comes before the text of the driver (`SQLSTATE XX000: ...`). The text has no
/// bound: the server adds the whole SQL of a schema function as its CONTEXT, and the bound
/// of the detail cuts the end of a long text, so a code after it would be lost.
fn driver_failure(sqlstate: &SqlStateOf, detail: &str) -> Failure {
    let refused = |cause: CallerStatementCause, detail: &str| {
        Failure::refused(RefusalKind::CallerTransactionFailed { cause }, detail)
    };
    let code = match sqlstate {
        SqlStateOf::Database(code) => Some(code.as_str()),
        SqlStateOf::ConnectionLost => None,
        SqlStateOf::DatabaseCodeAbsent
        | SqlStateOf::DatabaseCodeMalformed
        | SqlStateOf::NotADatabaseError => {
            return refused(CallerStatementCause::CallerDriverFailed, detail)
        }
    };
    if code == Some(IN_FAILED_SQL_TRANSACTION) {
        return transaction_already_aborted(detail);
    }
    let cause = match classify_transient_or_deploy(code, true) {
        SqlStateClassification::Transient(code) => CallerStatementCause::Transient(code),
        SqlStateClassification::Deploy(code) => CallerStatementCause::Deploy(code),
        SqlStateClassification::OutcomeUnknown => {
            CallerStatementCause::Transient(TransientCode::DatabaseConnectionLost)
        }
        SqlStateClassification::Unrecognized => CallerStatementCause::SqlstateNotClassified,
    };
    match code {
        Some(code) => refused(cause, &format!("SQLSTATE {code}: {detail}")),
        None => refused(cause, detail),
    }
}

/// The fault of the Perennial database that the refusal `kind` names, or none
/// for a refusal that is no such fault. A code that names a registration or a
/// value of the call (`TASK_NOT_REGISTERED`, `SENDS_AND_STARTS_TURNED_OFF`,
/// ...) is no fault of the database. Pure.
///
/// A call inside the caller's transaction opens the Perennial database before
/// it runs a statement on the caller's connection. The refusal of that
/// database leaves the caller's transaction able only to roll back, so the
/// same call again is not an answer: it is a failure of the caller's
/// transaction with the code of the fault as its cause.
///
/// A call of the app reads it too: a fault of the database says nothing about
/// an earlier try of the call ([`crate::operations::repair`]).
pub(crate) fn perennial_database_fault(kind: &RefusalKind) -> Option<CallerStatementCause> {
    if let RefusalKind::Transient(code) = kind {
        return is_transient_database_fault(*code)
            .then_some(CallerStatementCause::Transient(*code));
    }
    let RefusalKind::Deploy(code) = kind else {
        return None;
    };
    let is_fault = matches!(
        code,
        DeployCode::DatabaseServerDiskFull
            | DeployCode::DatabaseAuthenticationRefused
            | DeployCode::DatabaseAuthorizationSpecificationInvalid
            | DeployCode::DatabasePermissionDenied
            | DeployCode::DatabaseSchemaObjectMissing
            | DeployCode::DatabaseTableMissing
            | DeployCode::DatabaseColumnMissing
            | DeployCode::DatabaseFunctionMissing
            | DeployCode::DatabaseSchemaMissing
            | DeployCode::DatabaseInstallationNotRecorded
            | DeployCode::DatabaseInstallationTableMissing
            | DeployCode::DatabaseSchemaNewerThanClient
            | DeployCode::DatabaseSchemaOlderThanClient
            | DeployCode::DatabaseSchemaNotOwnChain
            | DeployCode::DatabaseSchemaHasNoUpgradePath
            | DeployCode::DatabaseSchemaVersionDiffersFromClient
            | DeployCode::DatabaseOfOtherClientFamily
            | DeployCode::DatabaseReadOnly
            | DeployCode::DatabaseConfigurationLimitReached
            | DeployCode::DatabaseDropped
            | DeployCode::DatabaseDataCorrupted
            | DeployCode::DatabaseConnectionSettingsUnreadable
            | DeployCode::DatabaseConnectionVariableRefused
            | DeployCode::SessionUrlKeepsNoSessionState
            | DeployCode::DatabasePasswordMissing
            | DeployCode::DatabaseAuthenticationFailedInClient
            | DeployCode::DatabaseServerCertificateRefused
            | DeployCode::DatabasePartitionMissing
    );
    is_fault.then_some(CallerStatementCause::Deploy(*code))
}

/// Whether `code` names a fault of the Perennial database. A key that moved, an
/// app database, a full queue of the client and a test database in use are none.
/// Pure.
const fn is_transient_database_fault(code: TransientCode) -> bool {
    match code {
        TransientCode::DatabaseUnreachable
        | TransientCode::DatabaseConnectionLost
        | TransientCode::DatabasePoolWaitTimedOut
        | TransientCode::DatabaseConnectionLimitReached
        | TransientCode::DatabaseServerResourcesExhausted
        | TransientCode::DatabaseServerOutOfMemory
        | TransientCode::DatabaseTransactionConflict
        | TransientCode::DatabaseTransactionRolledBack
        | TransientCode::DatabaseLockWaitTimedOut
        | TransientCode::DatabaseStatementTimedOut
        | TransientCode::DatabaseServerUnavailable
        | TransientCode::DatabaseServerInternalError
        | TransientCode::DatabaseStatementCompletionUnknown
        | TransientCode::DatabaseConnectionException
        | TransientCode::DatabaseConnectionRejected
        | TransientCode::DatabaseConnectionClosed
        | TransientCode::DatabaseConnectionDiscarded
        | TransientCode::DatabaseProtocolViolation
        | TransientCode::DatabaseIdleInTransactionSessionTimeout
        | TransientCode::DatabaseTransactionResolutionUnknown
        | TransientCode::DatabaseDeadlockDetected
        | TransientCode::DatabaseTransactionIntegrityViolation
        | TransientCode::DatabaseServerAdminShutdown
        | TransientCode::DatabaseServerCrashShutdown
        | TransientCode::DatabaseObjectNotInPrerequisiteState
        | TransientCode::DatabaseObjectInUse
        | TransientCode::DatabaseStorageFailed
        | TransientCode::IdRangeNotOpen => true,
        TransientCode::KeyMovedDuringCall
        | TransientCode::AppDatabaseUnreachable
        | TransientCode::ClientCallsInFlightLimitReached
        | TransientCode::TestDatabaseInUse => false,
    }
}

/// The failure of a call inside the caller's transaction that its steps on
/// the Perennial database gave: a fault of that database becomes
/// [`RefusalKind::CallerTransactionFailed`] with its code as the cause; every
/// other failure stays as it is. Pure.
pub(crate) fn lift_perennial_database_fault(failure: Failure) -> Failure {
    match failure {
        Failure::Refused {
            kind,
            detail,
            target,
        } => match perennial_database_fault(&kind) {
            Some(cause) => Failure::Refused {
                kind: RefusalKind::CallerTransactionFailed { cause },
                detail,
                target,
            },
            None => Failure::Refused {
                kind,
                detail,
                target,
            },
        },
        defect @ Failure::Defect(_) => defect,
    }
}

/// The refusal of a call inside the caller's transaction, as
/// [`lift_perennial_database_fault`] gives it for a failure. Pure.
pub fn lift_refusal(refusal: Refusal) -> Refusal {
    match perennial_database_fault(&refusal.kind) {
        Some(cause) => Refusal::new(
            RefusalKind::CallerTransactionFailed { cause },
            refusal.subject,
            refusal.detail,
        ),
        None => refusal,
    }
}

impl RefusalOf for CallerTxError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            CallerTxError::Driver { sqlstate, .. } => driver_failure(&sqlstate, &detail),
            CallerTxError::StatementBuild(_) | CallerTxError::RowBound(_) => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::CallerStatementRefusedByTheCore,
                },
                CoreComponent::Conversion,
            ),
            CallerTxError::Row(_) => defect(
                DefectCause::ContractBroken {
                    what: ContractDefect::CallerDriverAnswerRefused,
                },
                CoreComponent::Conversion,
            ),
            CallerTxError::NullInRequiredColumn { .. } | CallerTxError::StoredRow(_) => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            ),
            CallerTxError::OtherInstallation { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::CallerConnectionOtherDatabase),
                &detail,
            ),
            CallerTxError::InstallationNotRead(error) => error.failure(site),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::sql_state::SqlStateCode;
    use perennial_core_model::refusal::{REFUSAL_DETAIL_MAXIMUM_BYTES, TRUNCATION_MARK};

    /// The cause and the detail of the refusal for a driver failure with `sqlstate`.
    fn refused_for(sqlstate: SqlStateOf) -> (CallerStatementCause, String) {
        match driver_failure(&sqlstate, "the text of the driver") {
            Failure::Refused {
                kind: RefusalKind::CallerTransactionFailed { cause },
                detail,
                ..
            } => (cause, detail.as_str().to_owned()),
            other @ (Failure::Refused { .. } | Failure::Defect(_)) => {
                panic!("expected a failed caller transaction, met {other:?}")
            }
        }
    }

    /// The install of the schema is the one step that reads the version of the
    /// server, so no call in a transaction meets this code.
    const CODE_OF_THE_INSTALL: DeployCode = DeployCode::DatabaseServerVersionUnsupported;

    #[test]
    fn every_fault_of_the_perennial_database_is_the_cause_of_the_failed_transaction() {
        let database_codes = DeployCode::ALL
            .iter()
            .copied()
            .filter(|code| code.as_str().starts_with("DATABASE_"));
        for code in database_codes {
            let fault = Failure::refused(RefusalKind::Deploy(code), "a fault of the database");
            let Failure::Refused { kind, .. } = lift_perennial_database_fault(fault) else {
                panic!("a refusal stays a refusal");
            };
            let expected = match code == CODE_OF_THE_INSTALL {
                true => RefusalKind::Deploy(code),
                false => RefusalKind::CallerTransactionFailed {
                    cause: CallerStatementCause::Deploy(code),
                },
            };
            assert_eq!(kind, expected);
        }
    }

    /// `26000`: a pooler that keeps no prepared statement. `0A000`: a server without a
    /// feature. `54001`: a limit of the server.
    #[test]
    fn a_sqlstate_that_perennial_does_not_classify_is_a_refusal_with_the_sqlstate() {
        for code in ["26000", "42P05", "0A000", "54001"] {
            let sqlstate = SqlStateOf::Database(SqlStateCode::parse(code).expect("a code"));
            let detail = format!("SQLSTATE {code}: the text of the driver");
            let expected = (CallerStatementCause::SqlstateNotClassified, detail);
            assert_eq!(refused_for(sqlstate), expected);
        }
    }

    /// `XX000` to `XX002`: a failure of the server inside a schema function, whose text holds
    /// the whole SQL of the function as its CONTEXT. `26000`: a code that Perennial does
    /// not classify.
    #[test]
    fn the_sqlstate_stays_in_a_detail_whose_driver_text_passes_the_bound() {
        let long_text = "c".repeat(REFUSAL_DETAIL_MAXIMUM_BYTES * 2);
        for code in ["XX000", "XX001", "XX002", "26000"] {
            let sqlstate = SqlStateOf::Database(SqlStateCode::parse(code).expect("a code"));
            let Failure::Refused { detail, .. } = driver_failure(&sqlstate, &long_text) else {
                panic!("a driver failure is a refusal");
            };
            let detail = detail.as_str();
            assert!(
                detail.starts_with(&format!("SQLSTATE {code}: cc")),
                "{code}: {}",
                &detail[..40]
            );
            assert!(
                detail.ends_with(TRUNCATION_MARK),
                "{code}: the detail is cut"
            );
            assert_eq!(detail.len(), REFUSAL_DETAIL_MAXIMUM_BYTES, "{code}");
        }
    }

    #[test]
    fn a_driver_failure_with_no_readable_sqlstate_is_a_refusal_with_the_text_of_the_driver() {
        for sqlstate in [
            SqlStateOf::NotADatabaseError,
            SqlStateOf::DatabaseCodeAbsent,
            SqlStateOf::DatabaseCodeMalformed,
        ] {
            let detail = "the text of the driver".to_owned();
            let expected = (CallerStatementCause::CallerDriverFailed, detail);
            assert_eq!(refused_for(sqlstate), expected, "{sqlstate:?}");
        }
    }

    /// Only the schema install reads the version of the server, and no call
    /// installs the schema. The connect of a call checks the session URL.
    #[test]
    fn each_database_code_that_a_call_can_meet_is_a_fault_of_the_perennial_database() {
        for code in DeployCode::ALL {
            let names_the_database = code.as_str().starts_with("DATABASE_")
                || code == DeployCode::SessionUrlKeepsNoSessionState;
            let met_by_a_call =
                names_the_database && code != DeployCode::DatabaseServerVersionUnsupported;
            let fault = perennial_database_fault(&RefusalKind::Deploy(code));
            assert_eq!(
                fault,
                met_by_a_call.then_some(CallerStatementCause::Deploy(code)),
                "{code:?}"
            );
        }
    }
}
