//! Caller of durable order: keyed start, payment signal, reply wait (5 s), order result wait (10 s).

use std::time::Duration;

use horsies::{
    Client, DurableFunction, KeyedSendError, Once, RepeatError, RepeatRefusal, ReplyWaitError,
    SignalDelivery, SignalError, WorkflowWaitError,
};

use crate::durable_order::app::{build_app, exit_with};
use crate::durable_order::domain::{OrderInput, PaymentConfirmation};
use crate::durable_order::shared::{OrderError, DAY, PAYMENT_CONFIRMED};
use crate::durable_order::workflow::ProcessOrder;

fn describe_repeat_error<S>(context: &str, error: RepeatError<S>) -> String {
    match error {
        RepeatError::Refused(RepeatRefusal::KeyConflict(conflict)) => {
            format!(
                "{context} key conflict after repair: existing run {}",
                conflict.existing
            )
        }
        RepeatError::OutcomeUnknowable(r) => {
            format!("{context} outcome unknowable (runs {:?}): {r}", r.run_ids)
        }
        other => format!("{context} repair refused: {other}"),
    }
}

pub async fn submit_and_pay_order(
    app: &Client,
    order: OrderInput,
    payment_id: String,
) -> Result<(), String> {
    let key = Once::new(
        format!("order-{}", order.order_id),
        Duration::from_secs(7 * DAY),
    );
    let call = ProcessOrder::call(order);
    let run = match app.start_keyed(call, key).await {
        Ok(started) => {
            if started.replayed {
                println!("replayed order run {}", started.run.id());
            } else {
                println!("started order run {}", started.run.id());
            }
            started.run
        }
        Err(KeyedSendError::KeyConflict(conflict)) => {
            return Err(format!(
                "order key conflict: existing run {}",
                conflict.existing
            ));
        }
        Err(KeyedSendError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(repaired) => {
                println!(
                    "order run {} repaired (replayed={}, first_call_committed={})",
                    repaired.answer.run.id(),
                    repaired.answer.replayed,
                    repaired.first_call_committed,
                );
                repaired.answer.run
            }
            Err(error) => return Err(describe_repeat_error("order start", error)),
        },
        Err(other) => return Err(format!("start refused: {other}")),
    };

    let dedup = format!("payment-{payment_id}");
    let signal = PAYMENT_CONFIRMED
        .with(PaymentConfirmation { payment_id })
        .dedup_key(dedup);
    let sent = match app.signal(&run, signal).await {
        Ok(sent) => sent,
        Err(SignalError::OutcomeUnknown(lost)) => match app.repeat(lost).await {
            Ok(repaired) => repaired.answer,
            Err(error) => return Err(describe_repeat_error("payment signal", error)),
        },
        Err(other) => return Err(format!("signal refused: {other}")),
    };
    match sent.delivery {
        SignalDelivery::Delivered => println!("payment signal delivered to {}", sent.run),
        SignalDelivery::Buffered => println!("payment signal buffered for {}", sent.run),
        SignalDelivery::Duplicate => println!("payment signal already recorded for {}", sent.run),
    }

    match app.wait_reply(&sent, Duration::from_secs(5)).await {
        Ok(ack) => println!(
            "payment acknowledged for order {} at {}",
            ack.order_id, ack.recorded_at
        ),
        Err(ReplyWaitError::ReplyNotComing(not_coming)) => {
            return Err(format!(
                "no payment reply will come ({:?}, run end: {:?})",
                not_coming.cause, not_coming.receiver_end,
            ));
        }
        Err(ReplyWaitError::WaitTimedOut(timed_out)) => {
            return Err(format!(
                "payment reply timed out after 5s (state: {})",
                timed_out.state
            ));
        }
        Err(ReplyWaitError::ValueErased(erased)) => {
            return Err(format!("payment reply erased: {erased}"))
        }
        Err(ReplyWaitError::Refused(refusal)) => {
            return Err(format!("reply wait refused: {refusal}"))
        }
    }

    match app.wait(&run, Duration::from_secs(10)).await {
        Ok(shipment) => {
            println!(
                "order {} shipped via {} (tracking: {})",
                shipment.order_id, shipment.carrier, shipment.tracking_number,
            );
            Ok(())
        }
        Err(WorkflowWaitError::Failed(OrderError::OutOfStock { sku, available })) => Err(format!(
            "order failed: out of stock for {sku} (available: {available})"
        )),
        Err(WorkflowWaitError::Failed(OrderError::PaymentExpired { order_id })) => {
            Err(format!("order {order_id} failed: payment expired"))
        }
        Err(WorkflowWaitError::Failed(OrderError::ShippingFailed { reason })) => Err(format!(
            "order failed: shipping rejected ({reason}); stock released and payment refunded"
        )),
        Err(WorkflowWaitError::Failed(OrderError::StepUnavailable { step, detail })) => {
            Err(format!("order failed: step {step} unavailable ({detail})"))
        }
        Err(WorkflowWaitError::SystemFailure(failure)) => Err(format!(
            "order system failure ({:?}): {}",
            failure.code, failure.detail
        )),
        Err(WorkflowWaitError::Cancelled(cancelled)) => {
            Err(format!("order cancelled ({:?})", cancelled.cause))
        }
        Err(WorkflowWaitError::DeadlinePassed(deadline)) => {
            Err(format!("order deadline passed ({:?})", deadline.cause))
        }
        Err(WorkflowWaitError::EndJoinNotMet(not_met)) => Err(format!(
            "order end join not met ({} incomplete)",
            not_met.total
        )),
        Err(WorkflowWaitError::WaitTimedOut(timed_out)) => Err(format!(
            "order wait timed out after 10s for run {} (state: {})",
            run.id(),
            timed_out.state
        )),
        Err(WorkflowWaitError::ValueErased(erased)) => {
            Err(format!("order output erased: {erased}"))
        }
        Err(WorkflowWaitError::Refused(refusal)) => Err(format!("order wait refused: {refusal}")),
    }
}

pub async fn run(order: OrderInput, payment_id: String) {
    let app = build_app();
    let result = submit_and_pay_order(&app, order, payment_id).await;
    app.close().await;
    match result {
        Ok(()) => {}
        Err(message) => exit_with(message),
    }
}
