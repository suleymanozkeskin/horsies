//! Return tasks: receipt, inspection, and the restock or write-off.
//!
//! A damaged item is an error of the inspection. The settle node takes a
//! failed dependency too, so it writes the item off.

use chrono::Utc;
use horsies::{Attempt, AttemptStop, Execution, NodeOutcome, NodeOutcomeValue, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{AcmeCode, Inspection, RestockDecision, ReturnCase, ReturnReceipt};
use crate::store::Store;
use crate::{simulate, tuning};

use super::{crash_retry, store_failure, task_store, ISOLATED_TASK_TIMEOUT, QUEUE_FULFILLMENT};

/// The condition of a resellable item.
const RESELLABLE: &str = "resellable";
/// The condition of a damaged item.
const DAMAGED: &str = "damaged";
/// The status of a return whose item is back in stock.
const RESTOCKED: &str = "restocked";
/// The status of a return whose item is written off.
const WRITTEN_OFF: &str = "written_off";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReceiveReturnInput {
    pub return_id: String,
    pub order_id: String,
    pub sku: String,
    pub quantity: i32,
}

/// Book the returned item in. A return that is booked already stays as it
/// is.
pub struct ReceiveReturn;

#[horsies::task]
impl Task for ReceiveReturn {
    const NAME: &'static str = "receive_return";
    type Input = ReceiveReturnInput;
    type Output = ReturnReceipt;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ReceiveReturnInput,
    ) -> Result<ReturnReceipt, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        store
            .open_return(&ReturnCase {
                return_id: input.return_id.clone(),
                order_id: input.order_id.clone(),
                sku: input.sku.clone(),
                quantity: input.quantity,
                status: "received".to_owned(),
                condition: None,
                created_at: Utc::now(),
            })
            .await
            .map_err(|error| store_failure("open_return", error))?;
        Ok(ReturnReceipt {
            return_id: input.return_id,
            order_id: input.order_id,
            sku: input.sku,
            quantity: input.quantity,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InspectItemInput {
    pub return_id: String,
}

/// Inspect the returned item. The damage is recorded either way; a damaged
/// item is reported as `DAMAGED_ITEM`, which is not retried.
pub struct InspectItem;

#[horsies::task]
impl Task for InspectItem {
    const NAME: &'static str = "inspect_item";
    type Input = InspectItemInput;
    type Output = Inspection;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: InspectItemInput,
    ) -> Result<Inspection, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        let case = return_case(&store, &input.return_id).await?;
        let damaged = simulate::draw(tuning::RETURN_DAMAGE_RATE, &[&input.return_id, "damage"]);
        let condition = match damaged {
            true => DAMAGED,
            false => RESELLABLE,
        };
        let _recorded = store
            .record_inspection(&input.return_id, &condition.to_owned())
            .await
            .map_err(|error| store_failure("record_inspection", error))?;
        match damaged {
            true => Err(AcmeCode::DamagedItem.into()),
            false => Ok(Inspection {
                return_id: input.return_id,
                sku: case.sku,
                condition: RESELLABLE.to_owned(),
                notes: "no visible wear, tags intact".to_owned(),
            }),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestockOrWriteoffInput {
    pub return_id: String,
    pub inspection: NodeOutcomeValue<Inspection, AcmeCode>,
}

/// Restock a resellable item, or write a damaged one off. The workflow runs
/// this node when the inspection failed too.
pub struct RestockOrWriteoff;

#[horsies::task]
impl Task for RestockOrWriteoff {
    const NAME: &'static str = "restock_or_writeoff";
    type Input = RestockOrWriteoffInput;
    type Output = RestockDecision;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_FULFILLMENT)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: RestockOrWriteoffInput,
    ) -> Result<RestockDecision, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        let case = return_case(&store, &input.return_id).await?;
        let outcome = match input.inspection.into_inner() {
            NodeOutcome::Completed(_) => {
                let _adjusted = store
                    .adjust_stock(&case.sku, case.quantity)
                    .await
                    .map_err(|error| store_failure("adjust_stock", error))?;
                RESTOCKED
            }
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => WRITTEN_OFF,
        };
        let _closed = store
            .close_return(&input.return_id, &outcome.to_owned())
            .await
            .map_err(|error| store_failure("close_return", error))?;
        Ok(RestockDecision {
            return_id: input.return_id,
            sku: case.sku,
            quantity: case.quantity,
            outcome: outcome.to_owned(),
            available_after: None,
        })
    }
}

/// The return `return_id`.
///
/// Errors: `RETURN_NOT_FOUND`, `STORE_UNAVAILABLE`.
async fn return_case(store: &Store, return_id: &str) -> Result<ReturnCase, AcmeCode> {
    store
        .get_return(return_id)
        .await
        .map_err(|error| store_failure("get_return", error))?
        .ok_or(AcmeCode::ReturnNotFound)
}
