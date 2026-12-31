//! The codes with which the apply of a held call can refuse it, as one closed
//! list: the reasons of the call, and the deploy and invalid call codes of
//! `ApplyRefused` (the set `apply_refused` of the model).

use crate::catalog::{DeployCode, InvalidCallCode};
use crate::events::{HeldCallReasonNotice, HeldCallRefusalNotice};

/// The reasons, each with its public text.
pub const REASON_CODES: [(HeldCallReasonNotice, &str); 21] = [
    (HeldCallReasonNotice::KeyConflict, "KEY_CONFLICT"),
    (HeldCallReasonNotice::RunLimitFull, "RUN_LIMIT_FULL"),
    (HeldCallReasonNotice::IdRangeClosed, "ID_RANGE_CLOSED"),
    (HeldCallReasonNotice::ValueErased, "VALUE_ERASED"),
    (
        HeldCallReasonNotice::RerunRefusedSourceCompleted,
        "RERUN_REFUSED_SOURCE_COMPLETED",
    ),
    (
        HeldCallReasonNotice::RerunRefusedSourceNotEnded,
        "RERUN_REFUSED_SOURCE_NOT_ENDED",
    ),
    (
        HeldCallReasonNotice::RerunSourceIsChild,
        "RERUN_SOURCE_IS_CHILD",
    ),
    (HeldCallReasonNotice::RunNotFound, "RUN_NOT_FOUND"),
    (
        HeldCallReasonNotice::RunDroppedByRetention,
        "RUN_DROPPED_BY_RETENTION",
    ),
    (
        HeldCallReasonNotice::RunDroppedOutsideRetention,
        "RUN_DROPPED_OUTSIDE_RETENTION",
    ),
    (
        HeldCallReasonNotice::RunNotFoundMayStillCommit,
        "RUN_NOT_FOUND_MAY_STILL_COMMIT",
    ),
    (
        HeldCallReasonNotice::RunOfAnotherDefinition,
        "RUN_OF_ANOTHER_DEFINITION",
    ),
    (HeldCallReasonNotice::RunAlreadyEnded, "RUN_ALREADY_ENDED"),
    (
        HeldCallReasonNotice::SignalRefusedWorkflowRunEnding,
        "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
    ),
    (HeldCallReasonNotice::SignalBufferFull, "SIGNAL_BUFFER_FULL"),
    (
        HeldCallReasonNotice::SignalDedupKeyConflict,
        "SIGNAL_DEDUP_KEY_CONFLICT",
    ),
    (HeldCallReasonNotice::KeyRunEnding, "KEY_RUN_ENDING"),
    (
        HeldCallReasonNotice::KeyRunEndedInsideWindow,
        "KEY_RUN_ENDED_INSIDE_WINDOW",
    ),
    (
        HeldCallReasonNotice::KeyRunEndedKeyKeptForever,
        "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
    ),
    (HeldCallReasonNotice::RunIdTaken, "RUN_ID_TAKEN"),
    (HeldCallReasonNotice::CallNotReadable, "CALL_NOT_READABLE"),
];

/// The deploy codes of `ApplyRefused`.
pub const DEPLOY_CODES: [DeployCode; 30] = [
    DeployCode::DatabaseAuthenticationRefused,
    DeployCode::DatabaseSchemaNewerThanClient,
    DeployCode::DatabaseSchemaOlderThanClient,
    DeployCode::DatabaseSchemaNotOwnChain,
    DeployCode::DatabaseSchemaHasNoUpgradePath,
    DeployCode::DatabaseSchemaVersionDiffersFromClient,
    DeployCode::DatabaseOfOtherClientFamily,
    DeployCode::TaskNotRegistered,
    DeployCode::WorkflowVersionNotRegistered,
    DeployCode::QueueNotRegistered,
    DeployCode::QueueNotServedForTaskMode,
    DeployCode::RetentionClassNotRegistered,
    DeployCode::RunLimitNotRegistered,
    DeployCode::RunLimitOfDefinitionDiffers,
    DeployCode::ClusterSettingsNotRegistered,
    DeployCode::SendsAndStartsTurnedOff,
    DeployCode::ClientClockSkewTooLarge,
    DeployCode::ValueOverRegisteredLimit,
    DeployCode::BatchTooLarge,
    DeployCode::RunValueUnreadable,
    DeployCode::ValueCodecRefused,
    DeployCode::DatabaseConnectionSettingsUnreadable,
    DeployCode::DatabaseInstallationNotRecorded,
    DeployCode::DatabaseInstallationTableMissing,
    DeployCode::WakeUpRouteNotRegistered,
    DeployCode::TaskNotQueued,
    DeployCode::DatabaseConnectionVariableRefused,
    DeployCode::SessionUrlKeepsNoSessionState,
    DeployCode::DatabasePasswordMissing,
    DeployCode::DatabaseAuthenticationFailedInClient,
    DeployCode::DatabaseServerCertificateRefused,
];

/// The invalid call codes of `ApplyRefused`. `TEXT_NOT_UTF8` of the model is
/// none of them: only a client gives it, before it sends the call.
pub const INVALID_CALL_CODES: [InvalidCallCode; 9] = [
    InvalidCallCode::InputRefused,
    InvalidCallCode::PayloadRefused,
    InvalidCallCode::ValueTooLarge,
    InvalidCallCode::DeadlineNotAfterDueTime,
    InvalidCallCode::DueTimeOverMaximum,
    InvalidCallCode::NameInvalid,
    InvalidCallCode::SignalNotDeclared,
    InvalidCallCode::SignalNameReserved,
    InvalidCallCode::InputNotJson,
];

/// What a refusal says about its cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldCallRefusalKind {
    /// A result of the call, with a reason of its own.
    Reason,
    /// The deployment refuses the call.
    Deploy,
    /// The call is not valid.
    InvalidCall,
}

impl HeldCallRefusalKind {
    /// The kind of `refusal`. Pure.
    pub const fn of(refusal: HeldCallRefusalNotice) -> Self {
        match refusal {
            HeldCallRefusalNotice::Reason { .. } => Self::Reason,
            HeldCallRefusalNotice::Deploy { .. } => Self::Deploy,
            HeldCallRefusalNotice::InvalidCall { .. } => Self::InvalidCall,
        }
    }

    /// The public text of the kind.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reason => "REASON",
            Self::Deploy => "DEPLOY",
            Self::InvalidCall => "INVALID_CALL",
        }
    }
}

/// The refusal of `kind` with the public text `text`; `None` when no code of
/// that kind has it. Pure.
pub fn refusal_of_text(kind: HeldCallRefusalKind, text: &str) -> Option<HeldCallRefusalNotice> {
    match kind {
        HeldCallRefusalKind::Reason => REASON_CODES
            .iter()
            .find(|(_, listed)| *listed == text)
            .map(|(code, _)| HeldCallRefusalNotice::Reason { code: *code }),
        HeldCallRefusalKind::Deploy => {
            DeployCode::from_str_code(text).map(|code| HeldCallRefusalNotice::Deploy { code })
        }
        HeldCallRefusalKind::InvalidCall => InvalidCallCode::from_str_code(text)
            .map(|code| HeldCallRefusalNotice::InvalidCall { code }),
    }
}

/// The public text of `refusal`. Pure.
pub fn code_text(refusal: HeldCallRefusalNotice) -> &'static str {
    match refusal {
        HeldCallRefusalNotice::Reason { code } => {
            match REASON_CODES.iter().find(|(reason, _)| *reason == code) {
                Some((_, text)) => text,
                None => panic!("the reason {code:?} of a refused held call has no public text"),
            }
        }
        HeldCallRefusalNotice::Deploy { code } => code.as_str(),
        HeldCallRefusalNotice::InvalidCall { code } => code.as_str(),
    }
}

/// Every text of the list, in its order.
pub fn all_texts() -> Vec<&'static str> {
    let reasons = REASON_CODES.iter().map(|(_, text)| *text);
    let deploys = DEPLOY_CODES.iter().map(|code| code.as_str());
    let invalid = INVALID_CALL_CODES.iter().map(|code| code.as_str());
    reasons.chain(deploys).chain(invalid).collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::core::defaults::DECLARED_ERROR_CODE_MAX_BYTES;

    /// The health answer writes a code text under the bound of an error code.
    #[test]
    fn each_code_text_keeps_the_bound_of_an_error_code() {
        for text in all_texts() {
            assert!(text.len() <= DECLARED_ERROR_CODE_MAX_BYTES, "{text}");
        }
    }

    #[test]
    fn each_code_has_one_text_and_no_two_codes_share_one() {
        let texts = all_texts();
        let distinct: HashSet<&str> = texts.iter().copied().collect();
        assert_eq!(texts.len(), distinct.len());
    }

    #[test]
    fn a_reason_has_the_text_of_its_event_form() {
        for (reason, text) in REASON_CODES {
            let refusal = HeldCallRefusalNotice::Reason { code: reason };
            assert_eq!(code_text(refusal), text);
            let kind = HeldCallRefusalKind::of(refusal);
            assert_eq!(refusal_of_text(kind, text), Some(refusal));
            assert_eq!(format!("{reason:?}").to_uppercase(), text.replace('_', ""));
        }
    }
}
