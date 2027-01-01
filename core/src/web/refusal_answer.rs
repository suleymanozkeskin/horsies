//! The answers of the web routes for what a client call gives back: a
//! refusal ([`Refusal`]) or a connect failure that has no call subject
//! ([`RefusalKind`] with its detail). One exhaustive match maps each
//! refusal class to one status and one [`ApiCode`]; one cause keeps one code.
//!
//! A defect is never an answer. One cause of a defect has an answer that the
//! web has always given, because an HTTP caller can make it: a stored row
//! that does not read back (500 `STORED_ROW_REFUSED`). [`answer_of_panic`]
//! separates that from every other payload, which unwinds on. A command id
//! that the caller reused for another command is the refusal
//! `COMMAND_ID_REUSED` (409), never a defect.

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

use perennial_core_model::catalog::{DeployCode, InvalidCallCode, TransientCode};
use perennial_core_model::refusal::{
    ContractDefect, DefectCause, PerennialDefect, Refusal, RefusalKind,
};
use perennial_core_operations::operations::CallName;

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

/// The answer for the refusal `refusal` of a call. It logs a cause that the answer does not show
/// ([`ApiError::new`]).
///
/// The web names no definition with a run, so a version move refuses a run as
/// a run of another definition for one cause: the run is a graph run. That
/// cause has a web code of its own.
pub(crate) fn api_error_of_refusal(refusal: &Refusal) -> ApiError {
    let detail = refusal.detail.as_str();
    match (&refusal.kind, refusal.subject.call) {
        (RefusalKind::RunOfAnotherDefinition { .. }, CallName::MoveWorkflowToVersion) => {
            ApiError::new(CONFLICT, ApiCode::VersionMoveOfGraphRun, detail)
        }
        (kind, _) => api_error_of_kind(kind, detail),
    }
}

/// The answer for a refusal of class `kind` with the text `detail`. It logs a cause that the
/// answer does not show ([`ApiError::new`]).
///
/// Every class has its arm. A class that no web operation can produce
/// answers 500 `UNEXPECTED_REFUSAL`.
pub(crate) fn api_error_of_kind(kind: &RefusalKind, detail: &str) -> ApiError {
    let (status, code) = status_and_code(kind);
    match code == ApiCode::LostReply {
        true => ApiError::lost_reply(detail),
        false => ApiError::new(status, code, detail),
    }
}

const NOT_FOUND: StatusCode = StatusCode::NOT_FOUND;
const CONFLICT: StatusCode = StatusCode::CONFLICT;
const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
const SERVER_ERROR: StatusCode = StatusCode::INTERNAL_SERVER_ERROR;

/// The status and the code of the class `kind`. Pure.
fn status_and_code(kind: &RefusalKind) -> (StatusCode, ApiCode) {
    use RefusalKind as Kind;
    match kind {
        Kind::Transient(code) => transient_answer(*code),
        Kind::Deploy(code) => deploy_answer(*code),
        Kind::InvalidCall { code, .. } => invalid_call_answer(*code),
        Kind::RunNotFound => (NOT_FOUND, ApiCode::RunNotFound),
        Kind::RunDroppedByRetention => (NOT_FOUND, ApiCode::RunDroppedByRetention),
        Kind::RunDroppedOutsideRetention => (NOT_FOUND, ApiCode::RunDroppedOutsideRetention),
        Kind::RunNotFoundMayStillCommit => (NOT_FOUND, ApiCode::RunNotFoundMayStillCommit),
        Kind::WorkerNotFound => (NOT_FOUND, ApiCode::WorkerNotFound),
        Kind::RunAlreadyEnded { .. } => (CONFLICT, ApiCode::RunAlreadyEnded),
        Kind::CommandNotAllowedInState { .. } => (CONFLICT, ApiCode::CommandNotAllowedInState),
        Kind::CancelRefusedTaskRunning => (CONFLICT, ApiCode::CancelRefusedTaskRunning),
        Kind::TaskRunIsStepOfWorkflowRun { .. } => (CONFLICT, ApiCode::TaskRunIsStepOfWorkflowRun),
        Kind::CommandOnOwnRun => (CONFLICT, ApiCode::CommandOnOwnRun),
        Kind::CommandIdReused => (CONFLICT, ApiCode::CommandIdReused),
        Kind::NotQuarantined => (CONFLICT, ApiCode::NotQuarantined),
        Kind::QuarantineNotCurrent { .. } => (CONFLICT, ApiCode::QuarantineNotCurrent),
        Kind::VersionMoveChangesRunLimit => (CONFLICT, ApiCode::VersionMoveChangesRunLimit),
        Kind::VersionMoveDropsBufferedSignal { .. } => {
            (CONFLICT, ApiCode::VersionMoveDropsBufferedSignal)
        }
        Kind::OutcomeUnknowable { .. } => (CONFLICT, ApiCode::OutcomeUnknowable),
        Kind::WorkerAlreadyDeclaredDead { .. } => (CONFLICT, ApiCode::WorkerAlreadyDeclaredDead),
        Kind::ScheduleWasRemoved => (CONFLICT, ApiCode::ScheduleWasRemoved),
        Kind::OutcomeUnknown { .. }
        | Kind::OutcomeUnknownCallAgain
        | Kind::OutcomeUnknownReadsTheState => (UNAVAILABLE, ApiCode::LostReply),
        Kind::FeedPositionAheadOfReader => (CONFLICT, ApiCode::FeedPositionAheadOfReader),
        Kind::FeedGap { .. } => (CONFLICT, ApiCode::FeedGap),
        Kind::KeyConflict { .. }
        | Kind::RunOfAnotherDefinition { .. }
        | Kind::SignalDedupKeyConflict { .. }
        | Kind::ScheduleNameTaken
        | Kind::SignalRefusedWorkflowRunEnding
        | Kind::AttemptLostClaim
        | Kind::OutputAfterLimit
        | Kind::InlineStepHasNoOutput
        | Kind::SignalAlreadyReplied { .. }
        | Kind::RepeatRefusedFirstCallNotCommitted
        | Kind::RunLimitFull { .. }
        | Kind::SignalBufferFull { .. }
        | Kind::ItemLimitReached { .. }
        | Kind::ApplyRefused { .. }
        | Kind::CallerTransactionFailed { .. }
        | Kind::RerunSourceIsChild { .. }
        | Kind::TokenOfAnotherRun
        | Kind::WaitTargetRunsInsideWakeUp
        | Kind::NewSegmentWithOpenSteps { .. }
        | Kind::FireTimeTakenByAnotherRun { .. }
        | Kind::ScheduleOwnedByCode
        | Kind::BatchItemRefused { .. }
        | Kind::BatchItemRunLimitFull { .. }
        | Kind::BatchItemKeyConflict { .. }
        | Kind::RerunRefusedSourceCompleted
        | Kind::StepNotInGraph
        | Kind::IdRangeClosed
        | Kind::ValueErased
        | Kind::RerunRefusedSourceNotEnded
        | Kind::KeyRunEnding { .. }
        | Kind::KeyRunEndedInsideWindow { .. }
        | Kind::KeyRunEndedKeyKeptForever { .. }
        | Kind::StepNotRecordedYet
        | Kind::GraphNotBuiltYet
        | Kind::FeedReaderNotRegistered
        | Kind::ChildStepKeptRunning { .. } => (SERVER_ERROR, ApiCode::UnexpectedRefusal),
    }
}

/// A transient code: the same request may succeed later (503). A leaf that
/// does not exist yet has its own code.
fn transient_answer(code: TransientCode) -> (StatusCode, ApiCode) {
    match code {
        TransientCode::IdRangeNotOpen => (UNAVAILABLE, ApiCode::IdRangeNotOpen),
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
        // The operations of the web run in the core and enter no call queue of a client.
        TransientCode::ClientCallsInFlightLimitReached => {
            (SERVER_ERROR, ApiCode::UnexpectedRefusal)
        }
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
            DeployCode::DatabasePartitionMissing => (CONFLICT, ApiCode::DatabasePartitionMissing),
            DeployCode::DatabaseSchemaNotOwnChain => (CONFLICT, ApiCode::DatabaseSchemaNotOwnChain),
            DeployCode::DatabaseSchemaHasNoUpgradePath => {
                (CONFLICT, ApiCode::DatabaseSchemaHasNoUpgradePath)
            }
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
            DeployCode::QueueNotRegistered => (NOT_FOUND, ApiCode::QueueNotRegistered),
            DeployCode::ScheduleNotRegistered => (NOT_FOUND, ApiCode::ScheduleNotRegistered),
            DeployCode::RunLimitNotRegistered => (NOT_FOUND, ApiCode::RunLimitNotRegistered),
            DeployCode::WorkflowVersionNotRegistered => {
                (CONFLICT, ApiCode::WorkflowVersionNotRegistered)
            }
            DeployCode::WakeUpRouteNotRegistered => (CONFLICT, ApiCode::WakeUpRouteNotRegistered),
            DeployCode::DatabaseServerDiskFull
            | DeployCode::DatabaseAuthenticationRefused
            | DeployCode::DatabaseAuthorizationSpecificationInvalid
            | DeployCode::DatabasePermissionDenied
            | DeployCode::DatabaseReadOnly
            | DeployCode::DatabaseConfigurationLimitReached
            | DeployCode::DatabaseDropped
            | DeployCode::DatabaseConnectionSettingsUnreadable
            | DeployCode::DatabaseConnectionVariableRefused
            | DeployCode::DatabasePasswordMissing
            | DeployCode::DatabaseAuthenticationFailedInClient
            | DeployCode::DatabaseServerCertificateRefused
            | DeployCode::SessionUrlKeepsNoSessionState
            | DeployCode::AppDatabaseRelayListenNotDelivered
            | DeployCode::DatabaseDataCorrupted
            | DeployCode::DatabaseInstallationNotRecorded
            | DeployCode::DatabaseInstallationTableMissing
            | DeployCode::WorkerStoppedDuringCheck
            | DeployCode::AppDatabaseIsEngineDatabase
            | DeployCode::AppDatabaseOutboxSchemaOld
            | DeployCode::AppDatabaseOutboxOfAnotherInstallation
            | DeployCode::ListenerSubscriptionLimitReached => (SERVER_ERROR, ApiCode::ReadFailed),
            DeployCode::TaskNotRegistered
            | DeployCode::TaskNotQueued
            | DeployCode::NameNeverRegistered
            | DeployCode::QueueNotServedForTaskMode
            | DeployCode::RetentionClassNotRegistered
            | DeployCode::RunLimitOfDefinitionDiffers
            | DeployCode::OptionsOfDefinitionDiffer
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
            | DeployCode::RunLimitWaitCycleWithAnotherBuild
            | DeployCode::WorkflowFormConflict
            | DeployCode::VersionDefinitionConflict
            | DeployCode::ScheduleNameOwnedByData
            | DeployCode::ScheduleNameOwnedByOtherSet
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
            | DeployCode::ChildBaselineOverLimit
            | DeployCode::AppPreloadRefused
            | DeployCode::DatabaseServerVersionUnsupported => {
                (SERVER_ERROR, ApiCode::UnexpectedRefusal)
            }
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
/// at the gate, `STORED_ROW_REFUSED` in a call). Every other payload is a
/// defect of the program: this function unwinds with it.
pub(crate) fn answer_of_panic(payload: Box<dyn Any + Send>, site: DefectSite) -> ApiError {
    let defect = match payload.downcast::<PerennialDefect>() {
        Ok(defect) => *defect,
        Err(other) => std::panic::resume_unwind(other),
    };
    let stored_value_corrupt = matches!(defect.cause, DefectCause::StoredValueCorrupt { .. });
    match (stored_value_corrupt, site) {
        (true, DefectSite::Gate) => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::DatabaseSchemaRowUnreadable,
            defect.to_string(),
        ),
        (true, DefectSite::Call) => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ApiCode::StoredRowRefused,
            defect.to_string(),
        ),
        (false, DefectSite::Gate | DefectSite::Call) => defect.raise(),
    }
}
