//! The returns workflow: receive the item, inspect it, then restock it. A
//! damaged item waits for a person, who writes it off or keeps the return
//! open.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, Execution, RunDeadline, RunStop,
    Signal, StepError, Task, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use super::{REVIEW_STAGE, ReviewStage};
use crate::domain::{AcmeCode, RestockDecision};
use crate::tasks::returns::{
    InspectItem, InspectItemInput, ReceiveReturn, ReceiveReturnInput, RestockOrWriteoff,
    RestockOrWriteoffInput, SettleAction,
};
use crate::tuning::HUMAN_DECISION_TIMEOUT;

/// The params of one return.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReturnsParams {
    pub return_id: String,
    pub order_id: String,
    pub sku: String,
    pub quantity: i32,
}

/// What a person does with a damaged item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReturnDecision {
    WriteOff,
    KeepOpen,
}

/// The decision about one damaged item. A run takes one.
pub const RETURN_DECISION: Signal<ReturnDecision, Infallible> = Signal::new("return_decision", 1);

/// The returns workflow. Its output is the restock decision.
pub struct ReturnsReview;

#[horsies::workflow]
impl DurableFunction for ReturnsReview {
    const NAME: &'static str = "returns_review";
    const VERSION: u16 = 1;
    type Input = ReturnsParams;
    type Output = RestockDecision;
    type Error = AcmeCode;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
        )
        .signal(RETURN_DECISION)
        .publish(REVIEW_STAGE)
    }

    async fn run(
        ctx: WorkflowContext,
        params: ReturnsParams,
    ) -> Result<RestockDecision, RunStop<AcmeCode>> {
        let return_id = params.return_id.clone();
        let receive = ReceiveReturn::step_call(ReceiveReturnInput {
            return_id: params.return_id,
            order_id: params.order_id,
            sku: params.sku,
            quantity: params.quantity,
        });
        match ctx.run_step(receive).await {
            Ok(_receipt) => {}
            Err(StepError::Failed(code)) => return Err(code.into()),
            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
        }

        let inspect = InspectItem::step_call(InspectItemInput {
            return_id: return_id.clone(),
        });
        let action = match ctx.run_step(inspect).await {
            Ok(_inspection) => SettleAction::Restock,
            Err(StepError::Failed(AcmeCode::DamagedItem)) => {
                ctx.publish(REVIEW_STAGE, ReviewStage::WaitingForPerson)
                    .await;
                match ctx
                    .wait(RETURN_DECISION.arrival(), HUMAN_DECISION_TIMEOUT)
                    .await
                {
                    BoundedWaitAnswer::Member(received) => {
                        ctx.publish(REVIEW_STAGE, ReviewStage::Decided).await;
                        match received.payload {
                            ReturnDecision::WriteOff => SettleAction::WriteOff,
                            ReturnDecision::KeepOpen => return Err(AcmeCode::ReturnKeptOpen.into()),
                        }
                    }
                    BoundedWaitAnswer::TimeReached(_) => {
                        return Err(AcmeCode::ReturnDecisionExpired.into());
                    }
                }
            }
            Err(StepError::Failed(code)) => return Err(code.into()),
            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
        };

        let settle = RestockOrWriteoff::step_call(RestockOrWriteoffInput { return_id, action });
        match ctx.run_step(settle).await {
            Ok(decision) => Ok(decision),
            Err(StepError::Failed(code)) => Err(code.into()),
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}
