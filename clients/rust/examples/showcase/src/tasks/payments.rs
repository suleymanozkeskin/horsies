//! Payment tasks: authorization, capture, refund and reconciliation.
//!
//! `PSP_UNAVAILABLE` is operational: the provider is unreachable, and the
//! retry policy backs off exponentially. `CARD_DECLINED` is domain: no
//! retry, and the draw is a stable hash of the order id, so a rerun of a
//! declined payment declines again.

use perennial::{Attempt, AttemptStop, Execution, NodeOutcome, NodeOutcomeValue, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{
    AcmeCode, PaymentAuthorization, PaymentCapture, PaymentRefund, ReconciliationReport,
};
use crate::simulate;

use super::{
    crash_retry, psp_retry, runtime, task_store, ISOLATED_TASK_TIMEOUT, QUEUE_PAYMENTS,
    SHARED_TASK_TIMEOUT,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthorizePaymentInput {
    pub order_id: String,
    pub amount_cents: i32,
}

/// Hold the order total on the customer's card.
pub struct AuthorizePayment;

#[perennial::task]
impl Task for AuthorizePayment {
    const NAME: &'static str = "authorize_payment";
    type Input = AuthorizePaymentInput;
    type Output = PaymentAuthorization;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_PAYMENTS)
            .retry(psp_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: AuthorizePaymentInput,
    ) -> Result<PaymentAuthorization, AttemptStop<AcmeCode>> {
        let store = task_store().await?;
        Ok(runtime::authorize(&store, &input.order_id, input.amount_cents).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapturePaymentInput {
    pub order_id: String,
    pub authorization: NodeOutcomeValue<PaymentAuthorization, AcmeCode>,
}

/// Settle the hold that the authorization node produced.
pub struct CapturePayment;

#[perennial::task]
impl Task for CapturePayment {
    const NAME: &'static str = "capture_payment";
    type Input = CapturePaymentInput;
    type Output = PaymentCapture;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, ISOLATED_TASK_TIMEOUT)
            .queue(QUEUE_PAYMENTS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: CapturePaymentInput,
    ) -> Result<PaymentCapture, AttemptStop<AcmeCode>> {
        let hold = match input.authorization.into_inner() {
            NodeOutcome::Completed(hold) => hold,
            NodeOutcome::Failed(error) => return Err(error.into()),
            NodeOutcome::NotCompleted(_) | NodeOutcome::NodeNotEnded(_) => {
                return Err(AcmeCode::DependencyNotCompleted.into());
            }
        };
        let store = task_store().await?;
        Ok(runtime::capture(&store, &input.order_id, &hold).await?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefundPaymentInput {
    pub order_id: String,
    pub amount_cents: i32,
}

/// Refund a disputed order.
pub struct RefundPayment;

#[perennial::task]
impl Task for RefundPayment {
    const NAME: &'static str = "refund_payment";
    type Input = RefundPaymentInput;
    type Output = PaymentRefund;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_PAYMENTS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: RefundPaymentInput,
    ) -> Result<PaymentRefund, AttemptStop<AcmeCode>> {
        Ok(PaymentRefund {
            refund_id: format!("rfd_{}", input.order_id),
            order_id: input.order_id,
            amount_cents: input.amount_cents,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcilePaymentsInput {
    pub window: String,
}

/// Compare the authorizations and captures of one reconciliation window.
pub struct ReconcilePayments;

#[perennial::task]
impl Task for ReconcilePayments {
    const NAME: &'static str = "reconcile_payments";
    type Input = ReconcilePaymentsInput;
    type Output = ReconciliationReport;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_PAYMENTS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: ReconcilePaymentsInput,
    ) -> Result<ReconciliationReport, AttemptStop<AcmeCode>> {
        let authorizations = simulate::integer(10, 400, &[&input.window, "authorizations"]);
        let unmatched = simulate::integer(0, 3, &[&input.window, "unmatched"]);
        Ok(ReconciliationReport {
            authorizations: i32::try_from(authorizations).unwrap_or(i32::MAX),
            captures: i32::try_from(authorizations - unmatched).unwrap_or(i32::MAX),
            unmatched: i32::try_from(unmatched).unwrap_or(i32::MAX),
        })
    }
}
