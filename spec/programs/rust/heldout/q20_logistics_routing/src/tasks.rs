use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Execution, PROCESS_LOSS_CODES, PerennialError, Queue, Retention, Retry,
    Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use crate::clients::{
    CarrierApiClient, CustomsBrokerClient, HubDispatchClient, LogisticsClientError,
};
use crate::domain::{
    CarrierBooking, CarrierBookingInput, CustomsClearance, CustomsClearanceInput, HubDispatchInput,
    HubDispatchReceipt,
};

pub const LOGISTICS_TASKS_QUEUE: Queue = Queue::new("logistics.tasks", 20);

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum RoutingTaskError {
    #[perennial(code = "PARTNER_UNAVAILABLE")]
    PartnerUnavailable { message: String },
    #[perennial(code = "SHIPMENT_REJECTED")]
    ShipmentRejected { detail: String },
}

fn map_client_error(err: LogisticsClientError) -> RoutingTaskError {
    match err {
        LogisticsClientError::PartnerUnavailable(message) => {
            RoutingTaskError::PartnerUnavailable { message }
        }
        LogisticsClientError::ShipmentRejected(detail) => {
            RoutingTaskError::ShipmentRejected { detail }
        }
    }
}

/// Every partner call: shared, 2 minutes per attempt, up to 5 attempts on an unavailable partner or a process loss,
/// 90 days of records. A partner deduplicates by the operation key, which is the same in every attempt.
fn partner_task_spec<D: Task<Error = RoutingTaskError>>() -> TaskSpec<D> {
    let retry = Retry::exponential(5, Duration::from_secs(5), Duration::from_secs(120))
        .jitter_pct(20)
        .on(RoutingTaskError::PARTNER_UNAVAILABLE)
        .on_built_in(PROCESS_LOSS_CODES);
    TaskSpec::new(Execution::Shared, Duration::from_secs(120))
        .queue(LOGISTICS_TASKS_QUEUE)
        .retry(retry)
        .retention(Retention::days(90))
        .cancel_grace(Duration::from_secs(20))
}

pub struct ClearCustoms;

#[perennial::task]
impl Task for ClearCustoms {
    const NAME: &'static str = "logistics.clear_customs";
    type Input = CustomsClearanceInput;
    type Output = CustomsClearance;
    type Error = RoutingTaskError;

    fn spec() -> TaskSpec<Self> {
        partner_task_spec()
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = CustomsBrokerClient::connect();
        let output = client
            .clear_shipment(&input, attempt.operation_key())
            .await
            .map_err(map_client_error)?;
        Ok(output)
    }
}

pub struct BookCarrier;

#[perennial::task]
impl Task for BookCarrier {
    const NAME: &'static str = "logistics.book_carrier";
    type Input = CarrierBookingInput;
    type Output = CarrierBooking;
    type Error = RoutingTaskError;

    fn spec() -> TaskSpec<Self> {
        partner_task_spec()
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = CarrierApiClient::connect();
        let output = client
            .book_carrier(&input, attempt.operation_key())
            .await
            .map_err(map_client_error)?;
        Ok(output)
    }
}

pub struct DispatchToHub;

#[perennial::task]
impl Task for DispatchToHub {
    const NAME: &'static str = "logistics.dispatch_to_hub";
    type Input = HubDispatchInput;
    type Output = HubDispatchReceipt;
    type Error = RoutingTaskError;

    fn spec() -> TaskSpec<Self> {
        partner_task_spec()
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let client = HubDispatchClient::connect();
        let output = client
            .dispatch_to_hub(&input, attempt.operation_key())
            .await
            .map_err(map_client_error)?;
        Ok(output)
    }
}
