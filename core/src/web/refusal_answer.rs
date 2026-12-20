//! The answers of the web routes for what a client call gives back: a
//! refusal ([`Refusal`]) or a connect failure that has no call subject
//! ([`RefusalKind`] with its detail). One exhaustive match maps each
//! refusal class to one status and one [`ApiCode`]; one cause keeps one code.
//!
//! A defect is never an answer. Two causes of a defect have an answer that
//! the web has always given, because an HTTP caller can make them: a stored
//! row that does not read back (500 `STORED_ROW_REFUSED`) and a command id
//! that the caller reused for another command (409 `COMMAND_ID_REUSED`).
//! [`answer_of_panic`] separates those from every other payload, which
//! unwinds on.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::any::Any;

use axum::http::StatusCode;

use crate::catalog::{DeployCode, InvalidCallCode, TransientCode};
use crate::refusal::{ContractDefect, DefectCause, HorsiesDefect, Refusal, RefusalKind};

use super::common::{ApiCode, ApiError};

/// The two arguments of an `InvalidCall` that have a web code of their own.
/// Every other `InvalidCall` code answers 400 `INVALID_INPUT`.
const OWN_INVALID_CALL_CODES: [(InvalidCallCode, ApiCode); 2] = [
    (
        InvalidCallCode::RunLimitHasNoKeyField,
        ApiCode::RunLimitHasNoKeyField,
    ),
    (
        InvalidCallCode::RunLimitNotKeyedByCreatingRun,
        ApiCode::RunLimitNotKeyedByCreatingRun,
    ),
];

/// The answer for the refusal `refusal` of a call. Pure.
pub(crate) fn api_error_of_refusal(refusal: &Refusal) -> ApiError {
    api_error_of_kind(&refusal.kind, refusal.detail.as_str())
}

/// The answer for a refusal of class `kind` with the text `detail`. Pure.
///
/// Every class has its arm. A class that no web operation can produce
/// answers 500 `UNEXPECTED_REFUSAL`.
pub(crate) fn api_error_of_kind(kind: &RefusalKind, detail: &str) -> ApiError {
    let (status, code) = status_and_code(kind);
    match code == ApiCode::OutcomeUnknown {
        true => ApiError::outcome_unknown(detail),
        false => ApiError::new(status, code, detail),
    }
}

const NOT_FOUND: StatusCode = StatusCode::NOT_FOUND;
const CONFLICT: StatusCode = StatusCode::CONFLICT;
const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
const SERVER_ERROR: StatusCode = StatusCode::INTERNAL_SERVER_ERROR;

/// The status and the code of the class `kind`. Pure.
fn status_and_code(kind: &RefusalKind) -> (StatusCode, ApiCode) {
    match kind {
        RefusalKind::Transient(code) => transient_answer(*code),
        RefusalKind::Deploy(code) => deploy_answer(*code),
        RefusalKind::InvalidCall { code, .. } => invalid_call_answer(*code),
        RefusalKind::RunNotFound => (NOT_FOUND, ApiCode::RunNotFound),
        RefusalKind::RunDroppedByRetention => (NOT_FOUND, ApiCode::RunDroppedByRetention),
        RefusalKind::RunNotFoundMayStillCommit => (NOT_FOUND, ApiCode::RunNotFoundMayStillCommit),
        RefusalKind::WorkerNotFound => (NOT_FOUND, ApiCode::ObjectNotFound),
        RefusalKind::RunAlreadyEnded { .. } => (CONFLICT, ApiCode::RunAlreadyEnded),
        RefusalKind::CommandNotAllowedInState { .. } | RefusalKind::CancelRefusedTaskRunning => {
            (CONFLICT, ApiCode::CommandNotAllowedInState)
        }
        RefusalKind::TaskRunIsStepOfWorkflowRun { .. } => {
            (CONFLICT, ApiCode::TaskRunIsStepOfWorkflowRun)
        }
        RefusalKind::CommandOnOwnRun => (CONFLICT, ApiCode::CommandOnOwnRun),
        RefusalKind::NotQuarantined => (CONFLICT, ApiCode::NotQuarantined),
        RefusalKind::QuarantineNotCurrent { .. } => (CONFLICT, ApiCode::QuarantineNotCurrent),
        RefusalKind::VersionMoveOfGraphRun => (CONFLICT, ApiCode::VersionMoveOfGraphRun),
        RefusalKind::VersionMoveChangesRunLimit => (CONFLICT, ApiCode::VersionMoveChangesRunLimit),
        RefusalKind::VersionMoveDropsBufferedSignal { .. } => {
            (CONFLICT, ApiCode::VersionMoveDropsBufferedSignal)
        }
        RefusalKind::OutcomeUnknowable { .. } => (CONFLICT, ApiCode::RequestRecordLostToRetention),
        RefusalKind::WorkerAlreadyDeclaredDead { .. } => (CONFLICT, ApiCode::WorkerDeclaredDead),
        RefusalKind::ScheduleWasRemoved => (CONFLICT, ApiCode::ScheduleWasRemoved),
        RefusalKind::OutcomeUnknown { .. } | RefusalKind::OutcomeUnknownCallAgain => {
            (UNAVAILABLE, ApiCode::OutcomeUnknown)
        }
        RefusalKind::FeedPositionAheadOfReader => (CONFLICT, ApiCode::FeedPositionAhead),
        RefusalKind::FeedGap { .. } => (CONFLICT, ApiCode::FeedGap),
        RefusalKind::KeyConflict { .. }
        | RefusalKind::RunOfAnotherDefinition { .. }
        | RefusalKind::GraphRunRefusesEndRequest
        | RefusalKind::SignalDedupKeyConflict { .. }
        | RefusalKind::ScheduleNameTaken
        | RefusalKind::SignalRefusedWorkflowRunEnding
        | RefusalKind::AttemptLostClaim
        | RefusalKind::OutputAfterLimit
        | RefusalKind::InlineStepHasNoOutput
        | RefusalKind::SignalAlreadyReplied { .. }
        | RefusalKind::RepeatRefusedFirstCallNotCommitted
        | RefusalKind::RunLimitFull { .. }
        | RefusalKind::SignalBufferFull { .. }
        | RefusalKind::StepLimitReached { .. }
        | RefusalKind::ApplyRefused { .. }
        | RefusalKind::CallerTransactionFailed { .. }
        | RefusalKind::RerunSourceIsChild { .. }
        | RefusalKind::TokenOfAnotherRun
        | RefusalKind::WaitTargetRunsInsideWakeUp
        | RefusalKind::NewSegmentWithOpenSteps { .. }
        | RefusalKind::FireTimeTakenByAnotherRun { .. }
        | RefusalKind::ScheduleOwnedByCode
        | RefusalKind::BatchItemRefused { .. }
        | RefusalKind::BatchItemRunLimitFull { .. }
        | RefusalKind::BatchItemKeyConflict { .. }
        | RefusalKind::RerunRefusedSourceCompleted
        | RefusalKind::StepNotInGraph
        | RefusalKind::IdRangeClosed
        | RefusalKind::ValueErased
        | RefusalKind::RerunRefusedSourceNotEnded
        | RefusalKind::KeyRunEnding { .. }
        | RefusalKind::KeyRunEndedInsideWindow { .. }
        | RefusalKind::KeyRunEndedKeyKeptForever { .. }
        | RefusalKind::StepNotRecordedYet
        | RefusalKind::GraphNotBuiltYet
        | RefusalKind::FeedReaderNotRegistered
        | RefusalKind::ChildStepReleased { .. } => (SERVER_ERROR, ApiCode::UnexpectedRefusal),
    }
}

/// A transient code: the same request may succeed later (503). A leaf that
/// does not exist yet has its own code.
fn transient_answer(code: TransientCode) -> (StatusCode, ApiCode) {
    match code {
        TransientCode::IdRangeNotOpen => (UNAVAILABLE, ApiCode::RetentionLeafMissing),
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
        | TransientCode::DatabaseStatementCompletionUnknown
        | TransientCode::KeyMovedDuringCall
        | TransientCode::DatabaseServerInternalError
        | TransientCode::AppDatabaseUnreachable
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
        | TransientCode::DatabaseStorageFailed => (UNAVAILABLE, ApiCode::DatabaseUnavailable),
    }
}

/// A deploy code: the deployment is not ready for the call. The schema causes
/// have 409 codes of their own; a failure of the database that stays has 500
/// `READ_FAILED`; a name that is not registered has 404 or 409 as the
/// command always answered. One arm per code of the closed set.
macro_rules! deploy_answer_arms {
    ($code:expr) => {
        match $code {
            DeployCode::DatabaseSchemaObjectMissing
            | DeployCode::DatabaseTableMissing
            | DeployCode::DatabaseColumnMissing
            | DeployCode::DatabaseFunctionMissing
            | DeployCode::DatabaseSchemaMissing => (CONFLICT, ApiCode::DatabaseSchemaObjectMissing),
            DeployCode::DatabaseSchemaNotOwnChain => (CONFLICT, ApiCode::DatabaseSchemaNotOwnChain),
            DeployCode::DatabaseSchemaNewerThanClient => {
                (CONFLICT, ApiCode::DatabaseSchemaNewerThanClient)
            }
            DeployCode::DatabaseSchemaOlderThanClient => {
                (CONFLICT, ApiCode::DatabaseSchemaOlderThanClient)
            }
            DeployCode::SchemaMigrationBlockedByOlderWorkers => {
                (CONFLICT, ApiCode::SchemaMigrationBlockedByOlderWorkers)
            }
            DeployCode::DatabaseSchemaVersionDiffersFromClient => {
                (CONFLICT, ApiCode::DatabaseSchemaVersionDiffersFromClient)
            }
            DeployCode::DatabaseOfOtherClientFamily => {
                (CONFLICT, ApiCode::DatabaseOfOtherClientFamily)
            }
            DeployCode::QueueNotRegistered
            | DeployCode::ScheduleNotRegistered
            | DeployCode::RunLimitNotRegistered => (NOT_FOUND, ApiCode::ObjectNotFound),
            DeployCode::WorkflowVersionNotRegistered => (CONFLICT, ApiCode::VersionNotRegistered),
            DeployCode::DatabaseServerDiskFull
            | DeployCode::DatabaseAuthenticationRefused
            | DeployCode::DatabaseAuthorizationSpecificationInvalid
            | DeployCode::DatabasePermissionDenied
            | DeployCode::DatabaseReadOnly
            | DeployCode::DatabaseConfigurationLimitReached
            | DeployCode::DatabaseDropped
            | DeployCode::DatabaseConnectionSettingsUnreadable
            | DeployCode::SessionUrlKeepsNoSessionState
            | DeployCode::AppDatabaseRelayListenNotDelivered
            | DeployCode::DatabaseDataCorrupted
            | DeployCode::DatabaseInstallationNotRecorded
            | DeployCode::DatabaseInstallationTableMissing
            | DeployCode::WorkerStoppedDuringCheck
            | DeployCode::AppDatabaseIsHorsiesDatabase
            | DeployCode::AppDatabaseOutboxSchemaOld
            | DeployCode::ListenerSubscriptionLimitReached => (SERVER_ERROR, ApiCode::ReadFailed),
            DeployCode::TaskNotRegistered
            | DeployCode::NameNeverRegistered
            | DeployCode::QueueNotServedForTaskMode
            | DeployCode::RetentionClassNotRegistered
            | DeployCode::RunLimitOfDefinitionDiffers
            | DeployCode::ScheduleTargetNotRegistered
            | DeployCode::ClusterSettingsNotRegistered
            | DeployCode::SendsAndStartsTurnedOff
            | DeployCode::ClientClockSkewTooLarge
            | DeployCode::ValueOverRegisteredLimit
            | DeployCode::BatchTooLarge
            | DeployCode::CallerConnectionOtherDatabase
            | DeployCode::AppDatabaseReadRefused
            | DeployCode::RunValueUnreadable
            | DeployCode::RunErrorCodeUnknown
            | DeployCode::ValueCodecRefused
            | DeployCode::EndHookTargetMaximumReached
            | DeployCode::RunLimitDefinitionConflict
            | DeployCode::TaskRunLimitConflict
            | DeployCode::WorkflowFormConflict
            | DeployCode::VersionDefinitionConflict
            | DeployCode::ScheduleNameOwnedByData
            | DeployCode::WorkerHostNameInvalid
            | DeployCode::RegistryIdRangeExhausted
            | DeployCode::WorkerPlacementNotOnLinux
            | DeployCode::WorkerAllowedCpusUnreadable
            | DeployCode::WorkerTooFewCoresForOwnCore
            | DeployCode::WorkerCpuTopologyUnreadable
            | DeployCode::WorkerThreadsUnlisted
            | DeployCode::WorkerThreadsAboveMaximum
            | DeployCode::WorkerThreadCpusRefused
            | DeployCode::ChildStartHookFailed
            | DeployCode::ChildBootAttemptsExhausted
            | DeployCode::ChildSlotDefectsRepeated
            | DeployCode::ChildBaselineOverLimit => (SERVER_ERROR, ApiCode::UnexpectedRefusal),
        }
    };
}

fn deploy_answer(code: DeployCode) -> (StatusCode, ApiCode) {
    deploy_answer_arms!(code)
}

/// An argument that failed its boundary check: 400, with the web code of the
/// argument when it has one.
fn invalid_call_answer(code: InvalidCallCode) -> (StatusCode, ApiCode) {
    let api_code = OWN_INVALID_CALL_CODES
        .iter()
        .find(|(call_code, _)| *call_code == code)
        .map_or(ApiCode::InvalidInput, |(_, api_code)| *api_code);
    (StatusCode::BAD_REQUEST, api_code)
}

/// Where a defect was raised: the connect gate of a request, or its call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DefectSite {
    /// The lazy connect that every request waits for.
    Gate,
    /// The operation that the route runs.
    Call,
}

/// The answer for the panic payload `payload` that a call of the web raised.
///
/// A stored row that does not read back answers 500 (`DATABASE_SCHEMA_ROW_UNREADABLE`
/// at the gate, `STORED_ROW_REFUSED` in a call). A command id that the caller
/// used for another command answers 409 `COMMAND_ID_REUSED`. Every other
/// payload is a defect of the program: this function unwinds with it.
pub(crate) fn answer_of_panic(payload: Box<dyn Any + Send>, site: DefectSite) -> ApiError {
    let defect = match payload.downcast::<HorsiesDefect>() {
        Ok(defect) => *defect,
        Err(other) => std::panic::resume_unwind(other),
    };
    let stored_value_corrupt = matches!(defect.cause, DefectCause::StoredValueCorrupt { .. });
    let command_id_reused = matches!(
        defect.cause,
        DefectCause::ContractBroken {
            what: ContractDefect::CommandIdReused
        }
    );
    match (stored_value_corrupt, command_id_reused, site) {
        (true, _, DefectSite::Gate) => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::DatabaseSchemaRowUnreadable,
            defect.to_string(),
        ),
        (true, _, DefectSite::Call) => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::StoredRowRefused,
            defect.to_string(),
        ),
        (false, true, DefectSite::Gate | DefectSite::Call) => {
            ApiError::conflict(ApiCode::CommandIdReused, defect.to_string())
        }
        (false, false, DefectSite::Gate | DefectSite::Call) => defect.raise(),
    }
}
