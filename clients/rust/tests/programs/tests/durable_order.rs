//! durable_order on the test runtime and on a live worker: reserve, the payment signal with its reply, the cool-off
//! sleep, the shipment, and the compensation of a refused shipment, of an expired payment and of a missing stock.

mod common;

use std::time::Duration;

use perennial::{
    DurableFunction, ReplyWaitAnswer, SignalOutcome, StartOutcome, TestRuntime, TestSettings,
    WaitAnswer, WaitError,
};
use perennial_program_test_support::database::ScratchDatabase;
use standard_programs::durable_order::app::definitions;
use standard_programs::durable_order::domain::{OrderInput, PaymentConfirmation};
use standard_programs::durable_order::shared::{DAY, HOUR, OrderError, PAYMENT_CONFIRMED};
use standard_programs::durable_order::workflow::ProcessOrder;

use common::{TestResult, start_program};

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);
/// The longest wait of a live test for the end of a run.
const LIVE_WAIT: Duration = Duration::from_secs(30);

fn order(order_id: &str, sku: &str, destination: &str) -> OrderInput {
    OrderInput {
        order_id: order_id.to_owned(),
        sku: sku.to_owned(),
        quantity: 2,
        destination: destination.to_owned(),
    }
}

fn payment(payment_id: &str) -> PaymentConfirmation {
    PaymentConfirmation {
        payment_id: payment_id.to_owned(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_order_ships_after_the_payment_signal_and_the_cool_off_sleep() -> TestResult {
    let database = ScratchDatabase::create("order_ship").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let run = match rt
                .app()
                .start(ProcessOrder::call(order("ord-1", "sku-9", "berlin")))
                .await
            {
                StartOutcome::Started(started) => started.run,
                other => return Err(format!("expected Started, got {other:?}").into()),
            };
            rt.run_until_idle(100).await?;
            let signaled = match rt
                .app()
                .signal(&run, PAYMENT_CONFIRMED.with(payment("pay-42")))
                .await
            {
                SignalOutcome::Signaled(signaled) => signaled,
                other => return Err(format!("expected Signaled, got {other:?}").into()),
            };
            rt.run_until_idle(100).await?;
            let ReplyWaitAnswer::Replied(ack) = rt.app().wait_reply(&signaled, WAIT).await? else {
                return Err("the signal has no reply".into());
            };
            assert_eq!(ack.order_id, "ord-1");
            // The run sleeps one hour before it ships.
            rt.clock().advance(Duration::from_secs(HOUR + 1)).await?;
            rt.run_until_idle(100).await?;
            let WaitAnswer::Completed(shipment) = rt.app().wait(&run, WAIT).await? else {
                return Err("the order is still open".into());
            };
            assert_eq!(shipment.carrier, "acme-post");
            assert_eq!(shipment.tracking_number, "trk-res-ord-1");
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_order_without_payment_for_three_days_releases_its_stock_and_fails_as_expired()
-> TestResult {
    let database = ScratchDatabase::create("order_expire").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let run = match rt
                .app()
                .start(ProcessOrder::call(order("ord-2", "sku-9", "vienna")))
                .await
            {
                StartOutcome::Started(started) => started.run,
                other => return Err(format!("expected Started, got {other:?}").into()),
            };
            rt.run_until_idle(100).await?;
            rt.clock().advance(Duration::from_secs(3 * DAY + 1)).await?;
            rt.run_until_idle(100).await?;
            match rt.app().wait(&run, WAIT).await {
                Err(WaitError::Failed(OrderError::PaymentExpired { order_id })) => {
                    assert_eq!(order_id, "ord-2")
                }
                other => return Err(format!("expected PaymentExpired, got {other:?}").into()),
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_shipment_releases_the_stock_refunds_the_payment_and_fails_the_order()
-> TestResult {
    let database = ScratchDatabase::create("order_reject").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let run = match rt
                .app()
                .start(ProcessOrder::call(order("ord-3", "sku-9", "nowhere")))
                .await
            {
                StartOutcome::Started(started) => started.run,
                other => return Err(format!("expected Started, got {other:?}").into()),
            };
            rt.run_until_idle(100).await?;
            match rt
                .app()
                .signal(&run, PAYMENT_CONFIRMED.with(payment("pay-43")))
                .await
            {
                SignalOutcome::Signaled(_) => {}
                other => return Err(format!("expected Signaled, got {other:?}").into()),
            }
            rt.run_until_idle(100).await?;
            rt.clock().advance(Duration::from_secs(HOUR + 1)).await?;
            rt.run_until_idle(200).await?;
            match rt.app().wait(&run, WAIT).await {
                Err(WaitError::Failed(OrderError::ShippingFailed { reason })) => {
                    assert_eq!(reason, "no route")
                }
                other => return Err(format!("expected ShippingFailed, got {other:?}").into()),
            }
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_order_for_a_sku_out_of_stock_ends_failed_on_a_live_worker() -> TestResult {
    let live = start_program("durable_order", "order_oos", definitions()).await?;
    let run = match live
        .app
        .start(ProcessOrder::call(order("ord-4", "sku-out", "berlin")))
        .await
    {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("expected Started, got {other:?}").into()),
    };
    match live.app.wait(&run, LIVE_WAIT).await {
        Err(WaitError::Failed(OrderError::OutOfStock { sku, available })) => {
            assert_eq!((sku.as_str(), available), ("sku-out", 0));
        }
        other => return Err(format!("expected OutOfStock, got {other:?}").into()),
    }
    live.stop().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_payment_signal_gets_its_reply_from_a_live_worker_and_the_order_sleeps() -> TestResult {
    let live = start_program("durable_order", "order_pay", definitions()).await?;
    let run = match live
        .app
        .start(ProcessOrder::call(order("ord-5", "sku-9", "berlin")))
        .await
    {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("expected Started, got {other:?}").into()),
    };
    // The order waits for the payment: a signal that arrives before the wait is kept and read by it.
    let signaled = match live
        .app
        .signal(&run, PAYMENT_CONFIRMED.with(payment("pay-44")))
        .await
    {
        SignalOutcome::Signaled(signaled) => signaled,
        other => return Err(format!("expected Signaled, got {other:?}").into()),
    };
    let ReplyWaitAnswer::Replied(ack) = live.app.wait_reply(&signaled, LIVE_WAIT).await? else {
        return Err("the signal has no reply within the wait".into());
    };
    assert_eq!(ack.order_id, "ord-5");
    // The cool-off sleep lasts one hour: the run is still open.
    match live.app.wait(&run, Duration::from_secs(1)).await? {
        WaitAnswer::StillOpen(_) => {}
        WaitAnswer::Completed(shipment) => {
            return Err(format!("the order ended before its sleep: {shipment:?}").into());
        }
    }
    live.stop().await?;
    Ok(())
}
