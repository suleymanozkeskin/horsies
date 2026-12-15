//! End-to-end execution of the `durable_order` and `graph_fanout` standard programs
//! on `TestRuntime` against a real PostgreSQL test database.

use std::time::Duration;

use horsies::{DurableFunction, Graph, TestRuntime, WorkflowWaitError};
use horsies_standard_programs::durable_order::app as order_app;
use horsies_standard_programs::durable_order::domain::{
    OrderInput, PaymentConfirmation, ShipmentRecord, StockReservation,
};
use horsies_standard_programs::durable_order::shared::{OrderError, DAY, HOUR, PAYMENT_CONFIRMED};
use horsies_standard_programs::durable_order::tasks::{ReleaseStock, ReserveStock, ShipOrder};
use horsies_standard_programs::durable_order::workflow::ProcessOrder;
use horsies_standard_programs::graph_fanout::app as batch_app;
use horsies_standard_programs::graph_fanout::domain::{BatchInput, FileProcessed};
use horsies_standard_programs::graph_fanout::shared::FileError;
use horsies_standard_programs::graph_fanout::tasks::ProcessFile;
use horsies_standard_programs::graph_fanout::workflow::ProcessBatch;

fn database_url() -> String {
    match std::env::var("HORSIES_TEST_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => panic!("HORSIES_TEST_DATABASE_URL names the test database"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_order_completes_after_signal_and_sleep() {
    let runtime = TestRuntime::create(order_app::definitions(), &database_url())
        .await
        .expect("durable_order TestRuntime should create");

    runtime.with_body::<ReserveStock, _, _>(|_attempt, input| async move {
        Ok(StockReservation {
            reservation_id: format!("res-{}", input.order_id),
        })
    });
    runtime.with_body::<ShipOrder, _, _>(|_attempt, input| async move {
        Ok(ShipmentRecord {
            order_id: input.order_id,
            carrier: "acme-post".to_owned(),
            tracking_number: format!("trk-{}", input.reservation_id),
        })
    });

    let started = runtime
        .app()
        .start(ProcessOrder::call(OrderInput {
            order_id: "ord-1".to_owned(),
            sku: "sku-9".to_owned(),
            quantity: 2,
            destination: "berlin".to_owned(),
        }))
        .await
        .expect("start ProcessOrder should succeed");

    // Step 1 (ReserveStock) runs, then workflow suspends waiting for PAYMENT_CONFIRMED.
    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle after start");

    let _sent = runtime
        .app()
        .signal(
            &started.run,
            PAYMENT_CONFIRMED.with(PaymentConfirmation {
                payment_id: "pay-42".to_owned(),
            }),
        )
        .await
        .expect("signal PAYMENT_CONFIRMED should succeed");

    // Workflow receives signal, replies, then suspends on 1-hour sleep.
    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle after signal");

    // Advance virtual clock past the 1-hour cool-off sleep.
    runtime
        .clock()
        .advance(Duration::from_secs(HOUR + 1))
        .await
        .expect("clock advance");

    // Workflow wakes from sleep, runs ShipOrder, and completes.
    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle after sleep");

    let shipment = runtime
        .app()
        .wait(&started.run, Duration::from_secs(5))
        .await
        .expect("ProcessOrder should complete");
    assert_eq!(shipment.order_id, "ord-1");
    assert_eq!(shipment.carrier, "acme-post");
    assert_eq!(shipment.tracking_number, "trk-res-ord-1");

    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_order_releases_stock_when_payment_times_out() {
    let runtime = TestRuntime::create(order_app::definitions(), &database_url())
        .await
        .expect("durable_order TestRuntime should create");

    runtime.with_body::<ReserveStock, _, _>(|_attempt, input| async move {
        Ok(StockReservation {
            reservation_id: format!("res-{}", input.order_id),
        })
    });
    runtime.with_body::<ReleaseStock, _, _>(|_attempt, _input| async move { Ok(()) });

    let started = runtime
        .app()
        .start(ProcessOrder::call(OrderInput {
            order_id: "ord-timeout".to_owned(),
            sku: "sku-9".to_owned(),
            quantity: 1,
            destination: "vienna".to_owned(),
        }))
        .await
        .expect("start ProcessOrder should succeed");

    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle after start");

    // Advance past the 3-day payment window without signaling.
    runtime
        .clock()
        .advance(Duration::from_secs(3 * DAY + 1))
        .await
        .expect("clock advance");

    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle after timeout");

    let err = runtime
        .app()
        .wait(&started.run, Duration::from_secs(5))
        .await
        .expect_err("ProcessOrder should fail with PaymentExpired");
    match err {
        WorkflowWaitError::Failed(OrderError::PaymentExpired { order_id }) => {
            assert_eq!(order_id, "ord-timeout");
        }
        other => panic!("expected PaymentExpired, got {other:?}"),
    }

    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graph_fanout_summarizes_mixed_and_empty_batches() {
    let runtime = TestRuntime::create(batch_app::definitions(), &database_url())
        .await
        .expect("graph_fanout TestRuntime should create (check_inputs validated)");

    runtime.with_body::<ProcessFile, _, _>(|_attempt, input| async move {
        if input.file_name.contains("bad") {
            Err(FileError::FileCorrupt {
                file_name: input.file_name,
                reason: "checksum mismatch".to_owned(),
            })
        } else {
            Ok(FileProcessed { byte_count: 128 })
        }
    });

    // 1. Mixed batch: 2 good files, 1 corrupt file.
    let mixed = runtime
        .app()
        .start(ProcessBatch::call(BatchInput {
            files: vec![
                "good-1.csv".to_owned(),
                "bad-2.csv".to_owned(),
                "good-3.csv".to_owned(),
            ],
        }))
        .await
        .expect("start mixed ProcessBatch");

    runtime
        .run_until_idle(200)
        .await
        .expect("run_until_idle mixed batch");

    let summary = runtime
        .app()
        .wait(&mixed.run, Duration::from_secs(5))
        .await
        .expect("mixed ProcessBatch should complete");
    assert_eq!(summary.good_files, 2);
    assert_eq!(summary.corrupt_files, 1);
    assert_eq!(summary.unfinished_files, 0);
    assert_eq!(summary.total_bytes, 256);

    // 2. Empty batch: outcomes_of(&[]) -> static empty array, no bindings.
    let empty = runtime
        .app()
        .start(ProcessBatch::call(BatchInput { files: Vec::new() }))
        .await
        .expect("start empty ProcessBatch");

    runtime
        .run_until_idle(200)
        .await
        .expect("run_until_idle empty batch");

    let empty_summary = runtime
        .app()
        .wait(&empty.run, Duration::from_secs(5))
        .await
        .expect("empty ProcessBatch should complete");
    assert_eq!(empty_summary.good_files, 0);
    assert_eq!(empty_summary.corrupt_files, 0);
    assert_eq!(empty_summary.unfinished_files, 0);
    assert_eq!(empty_summary.total_bytes, 0);

    runtime.close().await;
}
