//! Order tasks: validation, pick and pack, warehouse allocation, invoice.

use std::time::Duration;

use perennial::{Attempt, AttemptStop, Execution, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{AcmeCode, Invoice, OrderValidation, PickPack, WarehouseAllocation};
use crate::{simulate, tuning};

use super::{
    crash_retry, runtime, task_store, ISOLATED_TASK_TIMEOUT, QUEUE_FULFILLMENT, SHARED_TASK_TIMEOUT,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidateOrderInput {
    pub order_id: String,
}

/// Check that the order exists and has lines, and mark it validated.
pub struct ValidateOrder;

#[perennial::task]
impl Task for ValidateOrder {
    const NAME: &'static str = "validate_order";
    type Input = ValidateOrderInput;
    type Output = OrderValidation;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ValidateOrderInput,
    ) -> Result<OrderValidation, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::validate(&store, &input.order_id).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PickPackInput {
    pub order_id: String,
}

/// Consume the reserved units of the order and mark it packed.
pub struct PickPackTask;

#[perennial::task]
impl Task for PickPackTask {
    const NAME: &'static str = "pick_pack";
    type Input = PickPackInput;
    type Output = PickPack;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: PickPackInput,
    ) -> Result<PickPack, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::pick_and_pack(&store, &input.order_id).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AllocateWarehouseInput {
    pub sku: String,
    pub quantity: i32,
}

/// Pick the warehouse that a stock transfer draws from.
pub struct AllocateWarehouse;

#[perennial::task]
impl Task for AllocateWarehouse {
    const NAME: &'static str = "allocate_warehouse";
    type Input = AllocateWarehouseInput;
    type Output = WarehouseAllocation;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: AllocateWarehouseInput,
    ) -> Result<WarehouseAllocation, AttemptStop<AcmeCode>> {
        let distance_km = simulate::integer(20, 1_400, &[&input.sku, "distance"]);
        Ok(WarehouseAllocation {
            order_id: format!("transfer:{}:{}", input.sku, input.quantity),
            warehouse_code: simulate::choice(tuning::WAREHOUSES, &[&input.sku, "warehouse"])
                .to_owned(),
            distance_km: i32::try_from(distance_km).unwrap_or(i32::MAX),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenerateInvoiceInput {
    pub order_id: String,
}

/// Render the invoice of the order. The deadline is
/// `tuning::INVOICE_TIMEOUT_MS`.
pub struct GenerateInvoice;

#[perennial::task]
impl Task for GenerateInvoice {
    const NAME: &'static str = "generate_invoice";
    type Input = GenerateInvoiceInput;
    type Output = Invoice;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(
            Execution::Isolated,
            Duration::from_millis(u64::from(tuning::INVOICE_TIMEOUT_MS)),
        )
        .queue(QUEUE_FULFILLMENT)
        .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: GenerateInvoiceInput,
    ) -> Result<Invoice, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::invoice(&store, &input.order_id).await?)
    }
}
