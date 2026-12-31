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
    BoundedText, CallerStatementCause, ContractDefect, CoreComponent, DefectCause, Failure,
    Refusal, RefusalKind, StoredWhat, UnclassifiedSqlState,
};

/// The failure of a statement that the caller's driver failed with `sqlstate`.
fn driver_failure(sqlstate: &SqlStateOf, detail: &str) -> Failure {
    let sqlstate_text = match sqlstate {
        SqlStateOf::Database(code) => Some(code.as_str()),
        SqlStateOf::ConnectionLost => None,
        SqlStateOf::DatabaseCodeAbsent => {
            return defect(
                DefectCause::UnrecognizedSqlState {
                    sqlstate: UnclassifiedSqlState::NoCode,
                },
                CoreComponent::Conversion,
            )
        }
        SqlStateOf::DatabaseCodeMalformed => {
            return defect(
                DefectCause::UnrecognizedSqlState {
                    sqlstate: UnclassifiedSqlState::CodeMalformed,
                },
                CoreComponent::Conversion,
            )
        }
        SqlStateOf::NotADatabaseError => {
            return defect(
                DefectCause::CallerDriverFailed {
                    message: BoundedText::new(detail),
                },
                CoreComponent::Conversion,
            )
        }
    };
    let detail_with_sqlstate = match sqlstate_text {
        Some(code) => format!("{detail} (SQLSTATE {code})"),
        None => detail.to_owned(),
    };
    let refused = |cause: CallerStatementCause| {
        Failure::refused(
            RefusalKind::CallerTransactionFailed { cause },
            &detail_with_sqlstate,
        )
    };
    if sqlstate_text == Some(IN_FAILED_SQL_TRANSACTION) {
        return transaction_already_aborted(detail);
    }
    match classify_transient_or_deploy(sqlstate_text, true) {
        SqlStateClassification::Transient(code) => refused(CallerStatementCause::Transient(code)),
        SqlStateClassification::Deploy(code) => refused(CallerStatementCause::Deploy(code)),
        SqlStateClassification::OutcomeUnknown => refused(CallerStatementCause::Transient(
            TransientCode::DatabaseConnectionLost,
        )),
        SqlStateClassification::Unrecognized => defect(
            DefectCause::UnrecognizedSqlState {
                sqlstate: match sqlstate {
                    SqlStateOf::Database(code) => UnclassifiedSqlState::Code(*code),
                    SqlStateOf::DatabaseCodeAbsent | SqlStateOf::ConnectionLost => {
                        UnclassifiedSqlState::NoCode
                    }
                    SqlStateOf::DatabaseCodeMalformed => UnclassifiedSqlState::CodeMalformed,
                    SqlStateOf::NotADatabaseError => UnclassifiedSqlState::NoCode,
                },
            },
            CoreComponent::Conversion,
        ),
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
        return match code {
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
            | TransientCode::IdRangeNotOpen => Some(CallerStatementCause::Transient(*code)),
            TransientCode::KeyMovedDuringCall
            | TransientCode::AppDatabaseUnreachable
            | TransientCode::ClientCallsInFlightLimitReached => None,
        };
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
            | DeployCode::DatabasePartitionMissing
    );
    is_fault.then_some(CallerStatementCause::Deploy(*code))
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
    use perennial_core_model::refusal::PerennialDefect;

    fn defect_cause_of(sqlstate: SqlStateOf) -> DefectCause {
        match driver_failure(&sqlstate, "the driver failed the statement") {
            Failure::Defect(PerennialDefect { cause, .. }) => cause,
            Failure::Refused { kind, .. } => panic!("expected a defect, met {kind:?}"),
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

    #[test]
    fn a_failure_of_the_driver_itself_keeps_the_text_of_the_driver() {
        let cause = defect_cause_of(SqlStateOf::NotADatabaseError);
        assert_eq!(
            cause.text(),
            "the driver of the caller's transaction failed a statement by itself, not by an \
             answer of the server: the driver failed the statement"
        );
    }

    #[test]
    fn an_absent_sqlstate_and_a_malformed_one_are_two_defect_states() {
        assert_eq!(
            defect_cause_of(SqlStateOf::DatabaseCodeAbsent),
            DefectCause::UnrecognizedSqlState {
                sqlstate: UnclassifiedSqlState::NoCode
            }
        );
        assert_eq!(
            defect_cause_of(SqlStateOf::DatabaseCodeMalformed),
            DefectCause::UnrecognizedSqlState {
                sqlstate: UnclassifiedSqlState::CodeMalformed
            }
        );
        assert_ne!(
            UnclassifiedSqlState::NoCode.to_string(),
            UnclassifiedSqlState::CodeMalformed.to_string()
        );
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
