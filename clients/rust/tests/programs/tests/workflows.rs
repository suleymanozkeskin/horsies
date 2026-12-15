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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keyed_send_repairs_lost_reply_replays_and_detects_conflict() {
    use horsies::{CallName, KeyedSendError, Once, Task};
    use horsies_standard_programs::keyed_send::app as report_app;
    use horsies_standard_programs::keyed_send::domain::{ReportFormat, ReportInput, ReportOutput};
    use horsies_standard_programs::keyed_send::tasks::GenerateReport;

    let runtime = TestRuntime::create(report_app::definitions(), &database_url())
        .await
        .expect("keyed_send TestRuntime should create");

    runtime.with_body::<GenerateReport, _, _>(|_attempt, input| async move {
        Ok(ReportOutput {
            download_url: format!(
                "https://reports.test/{}.{:?}",
                input.report_id, input.format
            ),
        })
    });

    // 1. Keyed send with lost reply repaired via `repeat`.
    let key = Once::new("report-r1", Duration::from_secs(24 * 3_600));
    let call = GenerateReport::call(ReportInput {
        report_id: "r1".to_owned(),
        format: ReportFormat::Pdf,
    });
    runtime.lose_next_reply(CallName::Send);
    let lost = match runtime.app().send_keyed(call, key.clone()).await {
        Err(KeyedSendError::OutcomeUnknown(lost)) => lost,
        other => panic!("expected OutcomeUnknown after lose_next_reply, got {other:?}"),
    };
    let repaired = runtime
        .app()
        .repeat(lost)
        .await
        .expect("repeat of lost keyed send should succeed");
    assert!(repaired.first_call_committed);
    assert!(!repaired.answer.replayed);
    let first_run = repaired.answer.run;

    // 2. Identical keyed send replays the same run.
    let replayed = runtime
        .app()
        .send_keyed(
            GenerateReport::call(ReportInput {
                report_id: "r1".to_owned(),
                format: ReportFormat::Pdf,
            }),
            key.clone(),
        )
        .await
        .expect("identical keyed send should replay");
    assert!(replayed.replayed);
    assert_eq!(replayed.run.id(), first_run.id());

    // 3. Different input under the same key refuses with KeyConflict.
    match runtime
        .app()
        .send_keyed(
            GenerateReport::call(ReportInput {
                report_id: "r1".to_owned(),
                format: ReportFormat::Csv,
            }),
            key,
        )
        .await
    {
        Err(KeyedSendError::KeyConflict(conflict)) => {
            assert_eq!(
                conflict.existing,
                horsies::RunId::Task(first_run.id().clone())
            );
        }
        other => panic!("expected KeyConflict for differing input, got {other:?}"),
    }

    // 4. `run_for_key` locates the keyed run before and after completion.
    let found = runtime
        .app()
        .run_for_key(GenerateReport::definition(), "report-r1")
        .await
        .expect("run_for_key should succeed")
        .expect("key row should exist");
    assert_eq!(found.run.id(), first_run.id());
    assert!(found.end.is_none());

    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle GenerateReport");
    let output = runtime
        .app()
        .wait(&first_run, Duration::from_secs(5))
        .await
        .expect("GenerateReport should complete");
    assert!(output.download_url.contains("r1"));

    runtime.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_repair_unblocks_quarantined_workflow_run() {
    use horsies::{
        Definitions, DurableFunction, DurableFunctionDefinitionSpec, NoError, Queue, Retention,
        WorkflowContext, WorkflowExecution, WorkflowResult,
    };
    use horsies_standard_programs::operator_repair::domain::RepairAction;
    use horsies_standard_programs::operator_repair::main::repair_quarantined_runs;
    use std::sync::atomic::{AtomicBool, Ordering};

    static SHOULD_PANIC: AtomicBool = AtomicBool::new(true);
    const REPAIR_QUEUE: Queue = Queue::new("repair_q", 1);

    struct FlakyWorkflow;
    impl DurableFunction for FlakyWorkflow {
        const NAME: &'static str = "flaky_repair_wf";
        const VERSION: u16 = 1;
        type Input = u32;
        type Output = u32;
        type Error = NoError;

        fn spec() -> DurableFunctionDefinitionSpec<Self> {
            DurableFunctionDefinitionSpec::new(
                WorkflowExecution::shared_async(REPAIR_QUEUE),
                None,
                Retention::days(7),
            )
        }

        async fn run(_ctx: WorkflowContext, input: u32) -> WorkflowResult<u32, NoError> {
            if SHOULD_PANIC.load(Ordering::SeqCst) {
                panic!("simulated transient workflow bug");
            }
            WorkflowResult::Completed(input + 1)
        }
    }

    SHOULD_PANIC.store(true, Ordering::SeqCst);
    let defs = Definitions::new().durable_function::<FlakyWorkflow>();
    let runtime = TestRuntime::create(defs, &database_url())
        .await
        .expect("operator_repair TestRuntime should create");

    let started = runtime
        .app()
        .start(FlakyWorkflow::call(41))
        .await
        .expect("start FlakyWorkflow");

    // First pass panics and quarantines the run with WorkflowCodeRaised.
    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle until quarantine");

    // "Deploy" the fix and run the operator_repair program.
    SHOULD_PANIC.store(false, Ordering::SeqCst);
    let records = repair_quarantined_runs(runtime.app(), FlakyWorkflow::NAME)
        .await
        .expect("repair_quarantined_runs should succeed");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].run_id, started.run.id().to_text());
    assert!(
        matches!(records[0].action, RepairAction::Unblocked),
        "expected Unblocked, got {:?}",
        records[0].action
    );

    runtime
        .run_until_idle(100)
        .await
        .expect("run_until_idle after unblock");
    let answer = runtime
        .app()
        .wait(&started.run, Duration::from_secs(5))
        .await
        .expect("FlakyWorkflow should complete after repair");
    assert_eq!(answer, 42);

    runtime.close().await;
}
