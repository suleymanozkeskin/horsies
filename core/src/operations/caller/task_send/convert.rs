//! The conversion of [`OutboxError`]: the error of the caller transaction
//! paths, the outbox and `call_answer`. It wraps the errors of the send, the
//! start and the signal families, so it converts each of them with the
//! conversion of its family.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::outbox::OutboxError;
use crate::catalog::{DeployCode, InvalidCallCode};
use crate::operations::CallSite;
use crate::refusal::convert::database::defect;
use crate::refusal::{
    CallField, CoreComponent, DefectCause, Failure, RefusalKind, RefusalOf, StoredWhat,
};

/// The defect of a stored record that does not read.
fn stored_record_defect() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RowShape,
        },
        CoreComponent::Conversion,
    )
}

fn invalid_call(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

impl RefusalOf for OutboxError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            OutboxError::Send(error) => error.failure(site),
            OutboxError::Start(error) => error.failure(site),
            OutboxError::HeldSignal(error) => error.failure(site),
            OutboxError::Validation(error) => error.failure(site),
            OutboxError::Broker(error) => error.failure(site),
            OutboxError::Installation(error) => error.failure(site),
            OutboxError::StatementBuild(_) => defect(
                DefectCause::ContractBroken {
                    what: crate::refusal::ContractDefect::CallerStatementRefusedByTheCore,
                },
                CoreComponent::Conversion,
            ),
            OutboxError::InvalidCommandId { .. } => {
                invalid_call(InvalidCallCode::InputRefused, CallField::Id, &detail)
            }
            OutboxError::PayloadOverMaximum { .. } => {
                invalid_call(InvalidCallCode::ValueTooLarge, CallField::Payload, &detail)
            }
            OutboxError::SeparateDatabaseIsHorsiesDatabase { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::CallerConnectionOtherDatabase),
                &detail,
            ),
            OutboxError::AppOutboxTableMissing => Failure::refused(
                RefusalKind::Deploy(DeployCode::DatabaseSchemaObjectMissing),
                &detail,
            ),
            OutboxError::AppOutboxSchemaOld { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::AppDatabaseOutboxSchemaOld),
                &detail,
            ),
            OutboxError::CallOfAnotherDatabase { .. } | OutboxError::CallStorageMismatch { .. } => {
                invalid_call(
                    InvalidCallCode::CallOfAnotherDatabase,
                    CallField::Call,
                    &detail,
                )
            }
            OutboxError::AnswerDetailOverMaximum { .. }
            | OutboxError::MalformedPayload { .. }
            | OutboxError::CorruptCommandRecord { .. } => stored_record_defect(),
        }
    }
}
