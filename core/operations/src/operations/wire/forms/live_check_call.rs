//! How types of this layer stand on the wire.

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::core::call_site::CallSite;
use perennial_core_model::refusal::defect::{CoreComponent, DefectCause, StoredWhat};
use perennial_core_model::refusal::failure::Failure;
use perennial_core_model::refusal::kind::RefusalKind;
use perennial_core_store::broker::ops::worker_facts::WorkerFactsError;

impl RefusalOf for WorkerFactsError {
    fn failure(self, site: &CallSite) -> Failure {
        match self {
            WorkerFactsError::TooManyWorkers { .. } => Failure::refused(
                RefusalKind::Deploy(DeployCode::DatabaseConfigurationLimitReached),
                &self.to_string(),
            ),
            WorkerFactsError::StoredFact { .. } => defect(
                DefectCause::StoredValueCorrupt {
                    what: StoredWhat::RowShape,
                },
                CoreComponent::Conversion,
            ),
            WorkerFactsError::Broker(broker) => broker.failure(site),
        }
    }
}
