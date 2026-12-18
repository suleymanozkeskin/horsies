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

use crate::catalog::TransientCode;
use crate::core::history::rerun::SqlStateOf;
use crate::db::{classify_transient_or_deploy, SqlStateClassification, IN_FAILED_SQL_TRANSACTION};
use crate::operations::caller::runner::CallerTxError;
use crate::operations::CallSite;
use crate::refusal::convert::database::{defect, transaction_already_aborted};
use crate::refusal::{
    CallerStatementCause, ContractDefect, CoreComponent, DefectCause, Failure, RefusalKind,
    RefusalOf, StoredWhat, UnclassifiedSqlState,
};

/// The failure of a statement that the caller's driver failed with `sqlstate`.
fn driver_failure(sqlstate: &SqlStateOf, detail: &str) -> Failure {
    let sqlstate_text = match sqlstate {
        SqlStateOf::Database(code) => Some(code.as_str()),
        SqlStateOf::DatabaseCodeAbsent | SqlStateOf::ConnectionLost => None,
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
                DefectCause::ContractBroken {
                    what: ContractDefect::CallerDriverFailedOutsideTheServer,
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
                    SqlStateOf::DatabaseCodeAbsent
                    | SqlStateOf::DatabaseCodeMalformed
                    | SqlStateOf::ConnectionLost
                    | SqlStateOf::NotADatabaseError => UnclassifiedSqlState::CodeMalformed,
                },
            },
            CoreComponent::Conversion,
        ),
    }
}

impl RefusalOf for CallerTxError {
    fn failure(self, _site: &CallSite) -> Failure {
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
            CallerTxError::NullInRequiredColumn { .. } => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            ),
        }
    }
}
