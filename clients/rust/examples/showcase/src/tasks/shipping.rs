//! Shipping tasks: the courier booking, the label and the tracking code.
//! Each step reads the result of the step before it.

use perennial::{Attempt, AttemptStop, Execution, NodeOutcome, NodeOutcomeValue, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{AcmeCode, CourierBooking, ShippingLabel, TrackingSeed};

use super::{
    courier_retry, crash_retry, runtime, task_store, ISOLATED_TASK_TIMEOUT, QUEUE_FULFILLMENT,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookCourierInput {
    pub order_id: String,
    pub courier: String,
    pub express: bool,
}

/// Book the courier of an order. A drawn flake fails the first attempts
/// with `COURIER_UNAVAILABLE`, which the retry policy retries.
pub struct BookCourier;

#[perennial::task]
impl Task for BookCourier {
    const NAME: &'static str = "book_courier";
    type Input = BookCourierInput;
    type Output = CourierBooking;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(courier_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: BookCourierInput,
    ) -> Result<CourierBooking, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::book(&store, &input.order_id, &input.courier, input.express).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrintLabelInput {
    pub order_id: String,
    pub booking: NodeOutcomeValue<CourierBooking, AcmeCode>,
}

/// Print the label of the booked shipment.
pub struct PrintLabel;

#[perennial::task]
impl Task for PrintLabel {
    const NAME: &'static str = "print_label";
    type Input = PrintLabelInput;
    type Output = ShippingLabel;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: PrintLabelInput,
    ) -> Result<ShippingLabel, AttemptStop<AcmeCode>> {
        if let NodeOutcome::Failed(error) = input.booking.into_inner() {
            return Err(error.into());
        }
        let store = task_store().await?;
        Ok(runtime::label(&store, &input.order_id).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackingSeedInput {
    pub order_id: String,
    pub label: NodeOutcomeValue<ShippingLabel, AcmeCode>,
}

/// Seed the tracking code of the labelled shipment and mark the order
/// shipped.
pub struct TrackingSeedTask;

#[perennial::task]
impl Task for TrackingSeedTask {
    const NAME: &'static str = "tracking_seed";
    type Input = TrackingSeedInput;
    type Output = TrackingSeed;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: TrackingSeedInput,
    ) -> Result<TrackingSeed, AttemptStop<AcmeCode>> {
        if let NodeOutcome::Failed(error) = input.label.into_inner() {
            return Err(error.into());
        }
        let store = task_store().await?;
        Ok(runtime::track(&store, &input.order_id).await?)
    }
}
