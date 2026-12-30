//! The conversion of the errors of the ops calls into [`Failure`]s.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::database::{database_failure, defect};
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::support::{invalid_call, page_field, record_lost_to_retention};
use crate::operations::CallSite;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, Failure, RefusalKind, StoredWhat,
};
use perennial_core_store::broker::ops::child_exits::ChildExitsError;
use perennial_core_store::broker::ops::drain::DrainError;
use perennial_core_store::broker::ops::health::HealthReadError;
use perennial_core_store::broker::ops::health_facts::{FeedLagFailure, HealthInputsError};
use perennial_core_store::broker::ops::list_runs::ListRunsError;
use perennial_core_store::broker::ops::refused_calls::RefusedCallsError;
use perennial_core_store::broker::ops::registered::RegisteredWorkflowError;
use perennial_core_store::broker::ops::worker_facts::WorkerFactsError;
use perennial_core_store::history::errors::HistoryError;

fn stored_corrupt() -> Failure {
    defect(
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RowShape,
        },
        CoreComponent::Conversion,
    )
}

fn typed_value_refused() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: ContractDefect::TypedValueRefusedByBroker,
        },
        CoreComponent::Conversion,
    )
}

/// The refusal of a list that holds more members than the read lists: the
/// deployment is beyond what the read serves.
fn beyond_the_read(detail: &str) -> Failure {
    Failure::refused(
        RefusalKind::Deploy(DeployCode::DatabaseConfigurationLimitReached),
        detail,
    )
}

impl RefusalOf for ListRunsError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            ListRunsError::Page(page) => invalid_call(
                page.invalid_call_code(),
                page_field(&page),
                &page.to_string(),
            ),
            ListRunsError::Broker(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for RegisteredWorkflowError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            RegisteredWorkflowError::InvalidName { .. } => typed_value_refused(),
            RegisteredWorkflowError::Broker(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for DrainError {
    fn failure(self, site: &CallSite) -> Failure {
        let detail = self.to_string();
        match self {
            DrainError::InvalidOperatorReason { .. } | DrainError::InvalidCommandId { .. } => {
                typed_value_refused()
            }
            DrainError::WorkerNotFound { .. } => {
                Failure::refused(RefusalKind::WorkerNotFound, &detail)
            }
            DrainError::WorkerAlreadyDeclaredDead { dead_at, .. } => {
                Failure::refused(RefusalKind::WorkerAlreadyDeclaredDead { dead_at }, &detail)
            }
            DrainError::CommandIdReused { .. } => {
                Failure::refused(RefusalKind::CommandIdReused, &detail)
            }
            DrainError::RequestRecordLostToRetention { .. } => {
                record_lost_to_retention(None, &detail)
            }
            DrainError::OutcomeUnknown { source, .. } => source.failure(site),
            DrainError::Broker(broker) => broker.failure(site),
        }
    }
}

/// The failure of a history read that a health read makes.
fn history_failure(error: HistoryError, site: &CallSite) -> Failure {
    match error {
        HistoryError::Statement(failure) => database_failure(&failure, site),
        HistoryError::RowDecode(row) => row.failure(site),
        HistoryError::ReadContract(_) | HistoryError::LeafLockNotHeld => defect(
            DefectCause::ContractBroken {
                what: ContractDefect::HistoryReadContract,
            },
            CoreComponent::Conversion,
        ),
    }
}

impl RefusalOf for HealthInputsError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            HealthInputsError::Feed { failure } => match failure {
                FeedLagFailure::Statement(failure) => database_failure(&failure, site),
                FeedLagFailure::Unreadable(row) => row.failure(site),
                FeedLagFailure::StoredPositionNegative(_) => stored_corrupt(),
            },
            HealthInputsError::Retention(history) => history_failure(history, site),
            HealthInputsError::DatabaseTime(broker) => broker.failure(site),
        }
    }
}

impl RefusalOf for HealthReadError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            HealthReadError::Workers(error) => match error {
                WorkerFactsError::TooManyWorkers { .. } => beyond_the_read(&error.to_string()),
                WorkerFactsError::StoredFact { .. } => stored_corrupt(),
                WorkerFactsError::Broker(broker) => broker.failure(site),
            },
            HealthReadError::ChildExits(error) => match error {
                ChildExitsError::TooManyGroups { .. } => beyond_the_read(&error.to_string()),
                ChildExitsError::StoredExit { .. } => stored_corrupt(),
                ChildExitsError::Broker(broker) => broker.failure(site),
            },
            HealthReadError::RefusedCalls(error) => match error {
                RefusedCallsError::StoredRefusal { .. } => stored_corrupt(),
                RefusedCallsError::Broker(broker) => broker.failure(site),
            },
            HealthReadError::Inputs(inputs) => inputs.failure(site),
            HealthReadError::Broker(broker) => broker.failure(site),
        }
    }
}
