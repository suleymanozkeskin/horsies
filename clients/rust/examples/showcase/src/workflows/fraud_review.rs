//! The fraud review: reconcile the disputed window, then refund the order.
//! When the reconciliation reports an error, a person decides on the refund.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    BoundedWaitAnswer, DurableFunction, DurableFunctionSpec, Execution, RunDeadline, RunStop,
    Signal, StepError, Task, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use super::{REVIEW_STAGE, ReviewStage};
use crate::domain::{AcmeCode, PaymentRefund};
use crate::tasks::payments::{
    ReconcilePayments, ReconcilePaymentsInput, RefundPayment, RefundPaymentInput,
};
use crate::tuning::HUMAN_DECISION_TIMEOUT;

/// The disputed order of the workflow.
pub const ORDER_ID: &str = "ACME-CHECK-0001";
/// The refunded amount.
pub const AMOUNT_CENTS: i32 = 4_900;

/// What a person does with a disputed order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RefundDecision {
    Refund,
    Refuse,
}

/// The decision about one refund. A run takes one.
pub const REFUND_DECISION: Signal<RefundDecision, Infallible> = Signal::new("refund_decision", 1);

/// The fraud review workflow. Its output is the refund.
pub struct FraudReview;

#[horsies::workflow]
impl DurableFunction for FraudReview {
    const NAME: &'static str = "fraud_review";
    const VERSION: u16 = 1;
    type Input = ();
    type Output = PaymentRefund;
    type Error = AcmeCode;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(
            Execution::Shared,
            RunDeadline::After(Duration::from_secs(3_600)),
        )
        .signal(REFUND_DECISION)
        .publish(REVIEW_STAGE)
    }

    async fn run(ctx: WorkflowContext, _input: ()) -> Result<PaymentRefund, RunStop<AcmeCode>> {
        let reconcile = ReconcilePayments::step_call(ReconcilePaymentsInput {
            window: format!("dispute-{ORDER_ID}"),
        });
        match ctx.run_step(reconcile).await {
            Ok(_reconciled) => {}
            Err(StepError::Failed(_code)) => {
                ctx.publish(REVIEW_STAGE, ReviewStage::WaitingForPerson)
                    .await;
                match ctx
                    .wait(REFUND_DECISION.arrival(), HUMAN_DECISION_TIMEOUT)
                    .await
                {
                    BoundedWaitAnswer::Member(received) => {
                        ctx.publish(REVIEW_STAGE, ReviewStage::Decided).await;
                        match received.payload {
                            RefundDecision::Refund => {}
                            RefundDecision::Refuse => return Err(AcmeCode::RefundRefused.into()),
                        }
                    }
                    BoundedWaitAnswer::TimeReached(_) => {
                        return Err(AcmeCode::RefundDecisionExpired.into());
                    }
                }
            }
            Err(StepError::NotCompleted(failure)) => return Err(failure.into()),
        }

        let refund = RefundPayment::step_call(RefundPaymentInput {
            order_id: ORDER_ID.to_owned(),
            amount_cents: AMOUNT_CENTS,
        });
        match ctx.run_step(refund).await {
            Ok(refund) => Ok(refund),
            Err(StepError::Failed(code)) => Err(code.into()),
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}
