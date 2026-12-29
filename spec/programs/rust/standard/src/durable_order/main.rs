//! Caller of durable order: keyed start, payment signal, reply wait (5 s), order result wait (10 s).

use std::time::Duration;

use perennial::{
    Client, DurableFunction, KeyedSignalOutcome, KeyedStartOutcome, Once, Reason, ReplyWaitAnswer,
    SignalDelivery, WaitAnswer, WaitError,
};

use crate::durable_order::app::{build_app, exit_with};
use crate::durable_order::domain::{OrderInput, PaymentConfirmation};
use crate::durable_order::shared::{DAY, OrderError, PAYMENT_CONFIRMED};
use crate::durable_order::workflow::ProcessOrder;

pub async fn submit_and_pay_order(
    app: &Client,
    order: OrderInput,
    payment_id: String,
) -> Result<(), String> {
    let key = Once::keep(
        format!("order-{}", order.order_id),
        Duration::from_secs(7 * DAY),
    );
    let call = ProcessOrder::call(order);
    // The start repeats a lost reply inside the call. With a key, a start that may have happened is repaired by the
    // same keyed start again.
    let run = match app.start_keyed(call, key).await {
        KeyedStartOutcome::Started(started) => {
            println!("started order run {}", started.run.id());
            started.run
        }
        KeyedStartOutcome::AlreadyStarted(already) => {
            println!("an earlier equal start made order run {}", already.run.id());
            already.run
        }
        KeyedStartOutcome::KeyConflict(conflict) => {
            return Err(format!(
                "order key conflict: the key names run {}",
                conflict.run.id()
            ));
        }
        KeyedStartOutcome::NotStarted(reason) => {
            return Err(format!(
                "order not started: {}: {}",
                reason.code(),
                reason.detail().unwrap_or("")
            ));
        }
        KeyedStartOutcome::MaybeKeyedStarted(maybe) => {
            return Err(format!(
                "order run {} not confirmed yet ({}); start again",
                maybe.run.id(),
                maybe.reason
            ));
        }
    };

    // The dedup key makes the same signal again safe.
    let dedup = format!("payment-{payment_id}");
    let signal = PAYMENT_CONFIRMED
        .with(PaymentConfirmation { payment_id })
        .dedup_key(dedup);
    let signaled = match app.signal(&run, signal).await {
        KeyedSignalOutcome::Signaled(signaled) => signaled,
        KeyedSignalOutcome::NotSignaled(reason) => {
            return Err(format!(
                "payment signal not written: {}: {}",
                reason.code(),
                reason.detail().unwrap_or("")
            ));
        }
        KeyedSignalOutcome::MaybeKeyedSignaled(maybe) => {
            return Err(format!(
                "payment signal not confirmed yet ({}); signal again",
                maybe.reason
            ));
        }
    };
    match signaled.delivery {
        SignalDelivery::Delivered => println!("payment signal delivered to {}", signaled.run_id),
        SignalDelivery::Buffered => println!("payment signal buffered for {}", signaled.run_id),
        SignalDelivery::Duplicate => {
            println!("payment signal already recorded for {}", signaled.run_id)
        }
    }

    match app.wait_reply(&signaled, Duration::from_secs(5)).await {
        Ok(ReplyWaitAnswer::Replied(ack)) => {
            println!(
                "payment acknowledged for order {} at {}",
                ack.order_id, ack.recorded_at
            );
        }
        Ok(ReplyWaitAnswer::ReplyNotComing(not_coming)) => {
            return Err(format!(
                "no payment reply will come ({:?}, run end: {:?})",
                not_coming.cause, not_coming.receiver_end,
            ));
        }
        Ok(ReplyWaitAnswer::StillOpen(open)) => {
            return Err(format!(
                "no payment reply within 5 s (state: {})",
                open.state
            ));
        }
        Err(reason) => return Err(format!("payment reply not read: {reason}")),
    }

    match app.wait(&run, Duration::from_secs(10)).await {
        Ok(WaitAnswer::Completed(shipment)) => {
            println!(
                "order {} shipped via {} (tracking: {})",
                shipment.order_id, shipment.carrier, shipment.tracking_number,
            );
            Ok(())
        }
        Ok(WaitAnswer::StillOpen(open)) => Err(format!(
            "order run {} still open after 10 s (state: {})",
            run.id(),
            open.state
        )),
        Err(WaitError::Failed(OrderError::OutOfStock { sku, available })) => Err(format!(
            "order failed: out of stock for {sku} (available: {available})"
        )),
        Err(WaitError::Failed(OrderError::PaymentExpired { order_id })) => {
            Err(format!("order {order_id} failed: payment expired"))
        }
        Err(WaitError::Failed(OrderError::ShippingFailed { reason })) => Err(format!(
            "order failed: shipping rejected ({reason}); stock released and payment refunded"
        )),
        // The cause names the step that did not complete, with its typed reason.
        Err(WaitError::NotCompleted(failure)) => {
            Err(format!("order not completed: {}", failure.reason))
        }
        Err(WaitError::NotRead(reason)) => Err(format!("order run not read: {reason}")),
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
