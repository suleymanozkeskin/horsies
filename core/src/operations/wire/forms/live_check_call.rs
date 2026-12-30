//! How types of this layer stand on the wire.

use crate::broker::ops::worker_facts::WorkerFactsError;
use crate::catalog::DeployCode;
use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::core::call_site::CallSite;
use crate::refusal::defect::{CoreComponent, DefectCause, StoredWhat};
use crate::refusal::failure::Failure;
use crate::refusal::kind::RefusalKind;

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
