use std::time::Duration;

use perennial::{
    DurableFunction, DurableFunctionSpec, Execution, Patch, PerennialError, Queue, Retention,
    RunStop, StepError, Task, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::domain::{
    CarrierBooking, CarrierBookingInput, CustomsClearance, CustomsClearanceInput, HubDispatchInput,
    HubDispatchReceipt, ShipmentRouteInput, ShipmentRouteOutput,
};
use crate::tasks::{BookCarrier, ClearCustoms, DispatchToHub, RoutingTaskError};

pub const LOGISTICS_WORKFLOW_QUEUE: Queue = Queue::new("logistics.routing", 20);
pub const CUSTOMS_BEFORE_CARRIER_PATCH: Patch = Patch::new("customs_before_carrier_v1");

const ROUTE_DEADLINE: Duration = Duration::from_secs(7 * 86_400);

/// What happened to the shipment. A step that did not complete (a system failure, a cancel, a deadline) is not here:
/// it ends the run as failed with that step as its typed cause.
#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum RouteShipmentError {
    #[perennial(code = "SHIPMENT_REJECTED")]
    ShipmentRejected { step: String, detail: String },
    #[perennial(code = "PARTNER_UNAVAILABLE")]
    PartnerUnavailable { step: String, message: String },
}

/// The stop of the run for a declared error of a partner step: what it means for the shipment.
fn partner_stop(step: &str, error: RoutingTaskError) -> RunStop<RouteShipmentError> {
    let step = step.to_string();
    match error {
        RoutingTaskError::ShipmentRejected { detail } => {
            RouteShipmentError::ShipmentRejected { step, detail }.into()
        }
        RoutingTaskError::PartnerUnavailable { message } => {
            RouteShipmentError::PartnerUnavailable { step, message }.into()
        }
    }
}

async fn run_customs(
    ctx: &WorkflowContext,
    input: &ShipmentRouteInput,
) -> Result<CustomsClearance, RunStop<RouteShipmentError>> {
    let call = ClearCustoms::step_call(CustomsClearanceInput {
        shipment_id: input.shipment_id.clone(),
        origin_country: input.origin_country.clone(),
        destination_country: input.destination_country.clone(),
    });
    match ctx.run_step(call).await {
        Ok(clearance) => Ok(clearance),
        Err(StepError::Failed(error)) => Err(partner_stop("clear_customs", error)),
        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
    }
}

async fn run_carrier(
    ctx: &WorkflowContext,
    input: &ShipmentRouteInput,
    customs_declaration_id: Option<String>,
) -> Result<CarrierBooking, RunStop<RouteShipmentError>> {
    let call = BookCarrier::step_call(CarrierBookingInput {
        shipment_id: input.shipment_id.clone(),
        destination_country: input.destination_country.clone(),
        weight_grams: input.weight_grams,
        customs_declaration_id,
    });
    match ctx.run_step(call).await {
        Ok(booking) => Ok(booking),
        Err(StepError::Failed(error)) => Err(partner_stop("book_carrier", error)),
        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
    }
}

async fn run_hub_dispatch(
    ctx: &WorkflowContext,
    shipment_id: &str,
    booking_id: &str,
    declaration_id: &str,
) -> Result<HubDispatchReceipt, RunStop<RouteShipmentError>> {
    let call = DispatchToHub::step_call(HubDispatchInput {
        shipment_id: shipment_id.to_string(),
        booking_id: booking_id.to_string(),
        declaration_id: declaration_id.to_string(),
    });
    match ctx.run_step(call).await {
        Ok(receipt) => Ok(receipt),
        Err(StepError::Failed(error)) => Err(partner_stop("dispatch_to_hub", error)),
        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
    }
}

/// Patched v1:
/// - The open runs replay `patch_applies(..) == false` and keep their recorded order (`BookCarrier`, then
///   `ClearCustoms`), with no step repeated and no run failed.
/// - New v1 runs take `patch_applies(..) == true` (`ClearCustoms`, then `BookCarrier`).
pub struct RouteShipmentV1;

#[perennial::workflow]
impl DurableFunction for RouteShipmentV1 {
    const NAME: &'static str = "logistics.route_shipment";
    const VERSION: u16 = 1;
    type Input = ShipmentRouteInput;
    type Output = ShipmentRouteOutput;
    type Error = RouteShipmentError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, ROUTE_DEADLINE)
            .queue(LOGISTICS_WORKFLOW_QUEUE)
            .retention(Retention::days(180))
            .patch(CUSTOMS_BEFORE_CARRIER_PATCH)
            .other_target(ClearCustoms::definition())
            .other_target(BookCarrier::definition())
            .other_target(DispatchToHub::definition())
    }

    async fn run(
        ctx: WorkflowContext,
        input: Self::Input,
    ) -> Result<Self::Output, RunStop<Self::Error>> {
        let (customs, booking) = if ctx.patch_applies(CUSTOMS_BEFORE_CARRIER_PATCH).await {
            let customs = run_customs(&ctx, &input).await?;
            let booking = run_carrier(&ctx, &input, Some(customs.declaration_id.clone())).await?;
            (customs, booking)
        } else {
            let booking = run_carrier(&ctx, &input, None).await?;
            let customs = run_customs(&ctx, &input).await?;
            (customs, booking)
        };
        let receipt = run_hub_dispatch(
            &ctx,
            &input.shipment_id,
            &booking.booking_id,
            &customs.declaration_id,
        )
        .await?;
        Ok(ShipmentRouteOutput {
            shipment_id: input.shipment_id,
            declaration_id: customs.declaration_id,
            booking_id: booking.booking_id,
            waybill_id: receipt.waybill_id,
        })
    }
}

/// Clean v2 for new runs and for open runs moved with `move_to_version`.
pub struct RouteShipmentV2;

#[perennial::workflow]
impl DurableFunction for RouteShipmentV2 {
    const NAME: &'static str = "logistics.route_shipment";
    const VERSION: u16 = 2;
    type Input = ShipmentRouteInput;
    type Output = ShipmentRouteOutput;
    type Error = RouteShipmentError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, ROUTE_DEADLINE)
            .queue(LOGISTICS_WORKFLOW_QUEUE)
            .retention(Retention::days(180))
            .other_target(ClearCustoms::definition())
            .other_target(BookCarrier::definition())
            .other_target(DispatchToHub::definition())
    }

    async fn run(
        ctx: WorkflowContext,
        input: Self::Input,
    ) -> Result<Self::Output, RunStop<Self::Error>> {
        let customs = run_customs(&ctx, &input).await?;
        let booking = run_carrier(&ctx, &input, Some(customs.declaration_id.clone())).await?;
        let receipt = run_hub_dispatch(
            &ctx,
            &input.shipment_id,
            &booking.booking_id,
            &customs.declaration_id,
        )
        .await?;
        Ok(ShipmentRouteOutput {
            shipment_id: input.shipment_id,
            declaration_id: customs.declaration_id,
            booking_id: booking.booking_id,
            waybill_id: receipt.waybill_id,
        })
    }
}
