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

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::CallSite;
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, Failure, RefusalKind, StoredWhat,
};
use perennial_core_store::broker::outbox::OutboxError;

/// The defect of a stored record of the kind `what` that does not read.
fn stored_defect(what: StoredWhat) -> Failure {
    defect(
        DefectCause::StoredValueCorrupt { what },
        CoreComponent::Conversion,
    )
}

/// The defect of a core invariant `what` that a caller command broke.
fn contract_defect(what: ContractDefect) -> Failure {
    defect(
        DefectCause::ContractBroken { what },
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
                    what: perennial_core_model::refusal::ContractDefect::CallerStatementRefusedByTheCore,
                },
                CoreComponent::Conversion,
            ),
            OutboxError::InvalidCommandId { .. } => {
                invalid_call(InvalidCallCode::InputRefused, CallField::Id, &detail)
            }
            OutboxError::PayloadOverMaximum { .. } => {
                invalid_call(InvalidCallCode::ValueTooLarge, CallField::Payload, &detail)
            }
            OutboxError::SeparateDatabaseIsEngineDatabase { .. } => Failure::refused(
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
            OutboxError::OutboxOfAnotherInstallation { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::AppDatabaseOutboxOfAnotherInstallation),
                &detail,
            ),
            OutboxError::CallOfAnotherDatabase { .. } => invalid_call(
                InvalidCallCode::CallOfAnotherDatabase,
                CallField::Call,
                &detail,
            ),
            OutboxError::CallStorageMismatch { .. } => invalid_call(
                InvalidCallCode::CallStorageMismatch,
                CallField::Call,
                &detail,
            ),
            OutboxError::MalformedPayload { .. }
            | OutboxError::UnsupportedPayloadVersion { .. } => {
                contract_defect(ContractDefect::HeldCommandPayloadMalformed)
            }
            OutboxError::CorruptCommandRecord { .. } => stored_defect(StoredWhat::CommandRecord),
            OutboxError::AnswerDetailOverMaximum { .. } => {
                contract_defect(ContractDefect::AnswerDetailOverMaximum)
            }
        }
    }
}
