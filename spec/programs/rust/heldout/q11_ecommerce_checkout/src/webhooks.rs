use std::convert::Infallible;

use horsies::{
    Client, DurableFunction, DurableRunRef, KeyedRun, LostReply, Reason, RepairBySameCall,
    RunForKeyAnswer, SignalDelivery, SignalOutcome, sets::SignalReason,
};

use super::domain::{
    CheckoutInput, CheckoutOpsError, CheckoutOutput, PaymentResultPayload, PaymentWebhookStatus,
    checkout_idempotency_key,
};
use super::workflow::{CheckoutError, CheckoutWorkflow, PAYMENT_RESULT};

type CheckoutRun = DurableRunRef<CheckoutInput, CheckoutOutput, CheckoutError>;

fn to_ops_error(reason: &impl Reason) -> CheckoutOpsError {
    CheckoutOpsError {
        code: reason.code().text().to_string(),
        retry_guidance: reason.retry().text().to_string(),
        detail: reason.detail().unwrap_or_default().to_string(),
    }
}

fn map_delivery(delivery: SignalDelivery) -> PaymentWebhookStatus {
    match delivery {
        SignalDelivery::Delivered | SignalDelivery::Buffered => PaymentWebhookStatus::AcceptedNew,
        SignalDelivery::Duplicate => PaymentWebhookStatus::DuplicateIgnored,
    }
}

/// The status of a payment signal that the run did not take.
fn not_signaled(reason: &SignalReason) -> Result<PaymentWebhookStatus, CheckoutOpsError> {
    match reason {
        SignalReason::SignalRefusedWorkflowRunEnding(_) | SignalReason::RunAlreadyEnded(_) => {
            Ok(PaymentWebhookStatus::CheckoutAlreadyClosed)
        }
        SignalReason::RunNotFound(_) => Ok(PaymentWebhookStatus::CheckoutNotFound),
        other => Err(to_ops_error(other)),
    }
}

/// Signals the payment result with the provider event id as its dedup key.
async fn signal_payment(
    app: &Client,
    run: &CheckoutRun,
    provider_event_id: &str,
    payload: PaymentResultPayload,
) -> SignalOutcome<Infallible, SignalReason, LostReply<RepairBySameCall>> {
    let signal = PAYMENT_RESULT.with(payload).dedup_key(provider_event_id);
    app.signal(run, signal).await
}

/// Delivers a payment provider webhook result to the order's checkout run. The dedup key (the provider event id)
/// applies a repeated webhook once, and it makes the same signal again safe: a signal that may have happened is sent
/// again once.
pub async fn handle_payment_webhook(
    app: &Client,
    order_id: &str,
    provider_event_id: &str,
    payload: PaymentResultPayload,
) -> Result<PaymentWebhookStatus, CheckoutOpsError> {
    let key = checkout_idempotency_key(order_id);
    let checkout_run = match app.run_for_key(CheckoutWorkflow::definition(), &key).await {
        Ok(RunForKeyAnswer::Found(KeyedRun::Open(open))) => open.run,
        Ok(RunForKeyAnswer::Found(KeyedRun::Ended(ended))) => ended.run,
        Ok(RunForKeyAnswer::NoRunForKey) => return Ok(PaymentWebhookStatus::CheckoutNotFound),
        Err(reason) => return Err(to_ops_error(&reason)),
    };

    match signal_payment(app, &checkout_run, provider_event_id, payload.clone()).await {
        SignalOutcome::Signaled(signaled) => Ok(map_delivery(signaled.delivery)),
        SignalOutcome::NotSignaled(reason) => not_signaled(&reason),
        SignalOutcome::MaybeSignaled(_) => {
            match signal_payment(app, &checkout_run, provider_event_id, payload).await {
                SignalOutcome::Signaled(signaled) => Ok(map_delivery(signaled.delivery)),
                SignalOutcome::NotSignaled(reason) => not_signaled(&reason),
                SignalOutcome::MaybeSignaled(maybe) => Err(to_ops_error(&maybe.reason)),
            }
        }
    }
}
