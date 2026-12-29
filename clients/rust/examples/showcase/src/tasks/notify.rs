//! Notification tasks: order emails, shipping messages and marketing sends.

use perennial::{Attempt, AttemptStop, Execution, NodeOutcome, NodeOutcomeValue, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::domain::{
    AbandonedCartSweep, AcmeCode, EmailReceipt, MarketingBlast, PaymentCapture, ShippingNotice,
};
use crate::{simulate, tuning};

use super::{crash_retry, payload_len, QUEUE_NOTIFICATIONS, SHARED_TASK_TIMEOUT};

/// The recipient of every demo email and message.
const DEMO_RECIPIENT: &str = "customer@example.invalid";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendOrderEmailInput {
    pub order_id: String,
    pub capture: NodeOutcomeValue<PaymentCapture, AcmeCode>,
}

/// Email the customer the end of the order: a confirmation when the payment
/// was captured, a notice otherwise. The order workflow runs this node even
/// when the capture failed.
pub struct SendOrderEmail;

#[perennial::task]
impl Task for SendOrderEmail {
    const NAME: &'static str = "send_order_email";
    type Input = SendOrderEmailInput;
    type Output = EmailReceipt;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_NOTIFICATIONS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: SendOrderEmailInput,
    ) -> Result<EmailReceipt, AttemptStop<AcmeCode>> {
        let template = match input.capture.into_inner() {
            NodeOutcome::Completed(_) => "order-confirmation",
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => "order-not-completed",
        };
        Ok(EmailReceipt {
            order_id: input.order_id,
            template: template.to_owned(),
            recipient: DEMO_RECIPIENT.to_owned(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendShippingSmsInput {
    pub order_id: String,
    pub tracking_code: String,
}

/// Text the customer the tracking code of a shipment.
pub struct SendShippingSms;

#[perennial::task]
impl Task for SendShippingSms {
    const NAME: &'static str = "send_shipping_sms";
    type Input = SendShippingSmsInput;
    type Output = ShippingNotice;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_NOTIFICATIONS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: SendShippingSmsInput,
    ) -> Result<ShippingNotice, AttemptStop<AcmeCode>> {
        Ok(ShippingNotice {
            order_id: input.order_id,
            recipient: DEMO_RECIPIENT.to_owned(),
            tracking_code: input.tracking_code,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketingBlastInput {
    pub segment: String,
}

/// Send one marketing segment.
pub struct MarketingBlastTask;

#[perennial::task]
impl Task for MarketingBlastTask {
    const NAME: &'static str = "marketing_blast";
    type Input = MarketingBlastInput;
    type Output = MarketingBlast;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_NOTIFICATIONS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: MarketingBlastInput,
    ) -> Result<MarketingBlast, AttemptStop<AcmeCode>> {
        let recipients = segment_size(&input.segment);
        Ok(MarketingBlast {
            segment: input.segment,
            recipients,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WinbackBlastInput {
    pub segment: String,
    pub sweep: NodeOutcomeValue<AbandonedCartSweep, AcmeCode>,
}

/// Send the win-back segment to the carts that the sweep found.
pub struct WinbackBlast;

#[perennial::task]
impl Task for WinbackBlast {
    const NAME: &'static str = "winback_blast";
    type Input = WinbackBlastInput;
    type Output = MarketingBlast;
    type Error = AcmeCode;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, SHARED_TASK_TIMEOUT)
            .queue(QUEUE_NOTIFICATIONS)
            .retry(crash_retry())
    }

    async fn run(
        _attempt: Attempt,
        input: WinbackBlastInput,
    ) -> Result<MarketingBlast, AttemptStop<AcmeCode>> {
        let swept = match input.sweep.into_inner() {
            NodeOutcome::Completed(sweep) => sweep.swept,
            NodeOutcome::Failed(error) => return Err(error.into()),
            NodeOutcome::NotCompleted(_) | NodeOutcome::NodeNotEnded(_) => {
                return Err(AcmeCode::DependencyNotCompleted.into());
            }
        };
        Ok(MarketingBlast {
            recipients: swept.min(segment_size(&input.segment)),
            segment: input.segment,
        })
    }
}

/// The recipients of `segment`, at most `MARKETING_SEGMENT_SIZE`.
fn segment_size(segment: &str) -> i32 {
    let largest = i64::from(payload_len(tuning::MARKETING_SEGMENT_SIZE));
    i32::try_from(simulate::integer(1, largest, &[segment, "recipients"])).unwrap_or(i32::MAX)
}
