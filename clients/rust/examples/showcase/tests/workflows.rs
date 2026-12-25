//! The order workflow through a worker of the `acme` binary, the check of
//! every workflow, and a schedule that fires.

mod support;

use std::time::Duration;

use acme_showcase::app::{build_app_for_url, definitions};
use acme_showcase::domain::{Order, OrderLine, Product, StockLevel};
use acme_showcase::store::Store;
use acme_showcase::tasks::promotions::{PrewarmSearch, PrewarmSearchInput};
use acme_showcase::tasks::shipping::{BookCourier, BookCourierInput};
use acme_showcase::workflows::order_fulfillment::{self, OrderFulfillment};
use acme_showcase::workflows::{ALL_WORKFLOW_NAMES, DURABLE_FUNCTION_NAMES};
use acme_showcase::{simulate, tuning};
use chrono::Utc;
use horsies::{
    Graph, Schedule, ScheduleCreateOutcome, SchedulePattern, SendOutcome, Task, WaitAnswer,
};
use serial_test::serial;
use uuid::Uuid;

async fn seed_order_with_id(
    store: &Store,
    order_id: String,
    prefix: &str,
    stock: i32,
    quantity: i32,
) -> Order {
    let token = Uuid::new_v4().simple().to_string();
    let sku = format!("s3-sku-{prefix}-{}", &token[..12]);
    store
        .load_catalog(
            &[Product {
                sku: sku.clone(),
                name: "S3 test item".into(),
                category: "test".into(),
                price_cents: 1_000,
            }],
            &[StockLevel {
                sku: sku.clone(),
                on_hand: stock,
                reserved: 0,
            }],
        )
        .await
        .expect("catalog");
    let order = Order {
        order_id,
        customer_id: format!("customer-{prefix}"),
        status: "placed".into(),
        total_cents: 1_000 * quantity,
        lines: vec![OrderLine {
            line_no: 1,
            sku,
            size_code: "M".into(),
            quantity,
            unit_price_cents: 1_000,
        }],
        created_at: Utc::now(),
    };
    store.insert_order(&order).await.expect("order");
    order
}

async fn seed_order(store: &Store, prefix: &str, stock: i32, quantity: i32) -> Order {
    let token = Uuid::new_v4().simple().to_string();
    seed_order_with_id(
        store,
        format!("s3-{prefix}-{}", &token[..12]),
        prefix,
        stock,
        quantity,
    )
    .await
}

async fn seed_successful_order(store: &Store, prefix: &str, stock: i32, quantity: i32) -> Order {
    let identity_prefix = Uuid::new_v4().simple().to_string();
    let order_id = (0..100_000)
        .map(|index| format!("s3-{prefix}-{identity_prefix}-{index}"))
        .find(|id| {
            !simulate::draw(tuning::CARD_DECLINE_RATE, &[id, "card"])
                && !simulate::draw(tuning::INVOICE_HANG_RATE, &[id, "invoice"])
                && !simulate::draw(tuning::PSP_UNAVAILABLE_RATE, &[id, "psp"])
                && !simulate::draw(tuning::COURIER_FLAKE_RATE, &[id, "courier"])
        })
        .expect("seeded population contains a successful order");
    seed_order_with_id(store, order_id, prefix, stock, quantity).await
}

/// Start the order workflow of `order` and read its outcome while a worker
/// runs.
async fn run_order(order: Order, url: &str) -> String {
    let showcase = build_app_for_url(url).expect("the showcase app");
    let worker = support::WorkerProcess::start(&showcase).await;
    let handle = match showcase.app.start(OrderFulfillment::call(order)).await {
        horsies::StartOutcome::Started(started) => started.run,
        other => panic!("expected Started, got {other:?}"),
    };
    let outcome = showcase.app.wait(&handle, support::RESULT_WAIT).await;
    drop(worker);
    showcase.app.close().await;
    match outcome {
        Ok(WaitAnswer::Completed(receipt)) => format!("completed {}", receipt.template),
        Ok(WaitAnswer::StillOpen(open)) => format!("still open: {}", open.state),
        Err(error) => format!("failed: {error}"),
    }
}

#[tokio::test]
#[serial]
async fn order_fulfillment_happy_path_completes_and_moves_stock() {
    let Some((settings, store)) = support::database().await else {
        return;
    };
    let order = seed_successful_order(&store, "happy", 4, 1).await;
    let outcome = run_order(order.clone(), settings.sqlx_url()).await;
    assert!(
        outcome == "completed order-confirmation",
        "happy workflow: {outcome}"
    );
    let status = store
        .get_order(&order.order_id)
        .await
        .expect("order read")
        .expect("order exists")
        .status;
    assert_eq!(status, "captured");
    let shipment = store
        .get_shipment(&order.order_id)
        .await
        .expect("shipment read")
        .expect("shipment exists");
    assert!(shipment.attempts >= 1);
    assert!(shipment.tracking_code.is_some());
}

#[tokio::test]
#[serial]
async fn order_fulfillment_courier_retry_records_attempts_before_success() {
    let Some((settings, store)) = support::database().await else {
        return;
    };
    let identity_prefix = Uuid::new_v4().simple().to_string();
    let order_id = (0..100_000)
        .map(|index| format!("s3-courier-{identity_prefix}-{index}"))
        .find(|id| simulate::draw(tuning::COURIER_FLAKE_RATE, &[id, "courier"]))
        .expect("courier retry identity");
    let order = seed_order_with_id(&store, order_id, "courier", 4, 1).await;
    let showcase = build_app_for_url(settings.sqlx_url()).expect("the showcase app");
    let _worker = support::WorkerProcess::start(&showcase).await;
    let run = match showcase
        .app
        .send(BookCourier::call(BookCourierInput {
            order_id: order.order_id.clone(),
            courier: "fleetline".to_owned(),
            express: false,
        }))
        .await
    {
        SendOutcome::Sent(sent) => sent.run,
        other => panic!("expected Sent, got {other:?}"),
    };
    let outcome = showcase.app.wait(&run, support::RESULT_WAIT).await;
    assert!(
        matches!(outcome, Ok(WaitAnswer::Completed(_))),
        "courier retry: {outcome:?}"
    );
    let shipment = store
        .get_shipment(&order.order_id)
        .await
        .expect("shipment read")
        .expect("shipment exists");
    assert!(
        shipment.attempts >= 2,
        "the retry must persist its attempts"
    );
}

#[tokio::test]
#[serial]
async fn order_fulfillment_insufficient_stock_ends_with_the_notice_before_payment() {
    let Some((settings, store)) = support::database().await else {
        return;
    };
    let order = seed_order(&store, "short", 0, 1).await;
    let outcome = run_order(order.clone(), settings.sqlx_url()).await;
    assert_eq!(
        outcome, "completed order-not-completed",
        "the email runs after the refused reservation and tells the customer"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i32>(
            "SELECT authorization_attempts FROM acme_orders WHERE order_id = $1",
        )
        .bind(&order.order_id)
        .fetch_one(store.pool())
        .await
        .expect("authorization count"),
        0,
        "payment must not start after a refused reservation"
    );
}

#[test]
fn all_showcase_workflows_validate() {
    let passed = horsies::check(&definitions()).expect("the definitions check");
    assert_eq!(
        passed.builders_run,
        u32::try_from(ALL_WORKFLOW_NAMES.len() - DURABLE_FUNCTION_NAMES.len()).unwrap_or(0)
    );
    assert!(order_fulfillment::check_order().lines.len() >= tuning::MIN_LINES_PER_ORDER);
}

#[tokio::test]
#[serial]
async fn compressed_schedule_sends_a_due_task() {
    let Some((settings, store)) = support::database().await else {
        return;
    };
    let marker = format!("s3-schedule-{}", Uuid::new_v4().simple());
    let showcase = build_app_for_url(settings.sqlx_url()).expect("the showcase app");
    let _worker = support::WorkerProcess::start(&showcase).await;
    let schedule = Schedule::new(
        marker.clone(),
        PrewarmSearch::call(PrewarmSearchInput {
            campaign_id: marker.clone(),
        }),
        SchedulePattern::interval(Duration::from_secs(1)),
        chrono_tz::Tz::UTC,
        1,
    );
    match showcase.app.schedules().create(schedule, "test").await {
        ScheduleCreateOutcome::ScheduleCreated { .. } => {}
        other => panic!("the schedule was not created: {other:?}"),
    }
    let mut count = 0_i64;
    for _ in 0..50 {
        count = sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM horsies.horsies_task_runs r \
             JOIN horsies.horsies_schedule_names s ON s.schedule_name_id = r.schedule_name_id \
             WHERE s.name = $1",
        )
        .bind(&marker)
        .fetch_one(store.pool())
        .await
        .expect("scheduled task count");
        if count >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(count >= 1, "the compressed schedule must send one task");
}
