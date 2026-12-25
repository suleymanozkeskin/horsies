//! A capture that runs again: after a run that ended between the capture and
//! the order status, and after the capture of another hold.

mod support;

use acme_showcase::domain::{
    AcmeCode, Order, OrderLine, PaymentAuthorization, Product, StockLevel, ORDER_PLACED,
};
use acme_showcase::store::Store;
use acme_showcase::tasks::runtime;
use chrono::Utc;
use serial_test::serial;
use uuid::Uuid;

const AMOUNT_CENTS: i32 = 1_000;

async fn seed_order(store: &Store) -> String {
    let token = Uuid::new_v4().simple().to_string();
    let sku = format!("capture-{token}");
    let product = Product {
        sku: sku.clone(),
        name: "Capture regression item".into(),
        category: "tests".into(),
        price_cents: AMOUNT_CENTS,
    };
    let stock = StockLevel {
        sku: sku.clone(),
        on_hand: 1,
        reserved: 0,
    };
    store
        .load_catalog(&[product], &[stock])
        .await
        .expect("catalog");
    let order = Order {
        order_id: format!("capture-{token}"),
        customer_id: format!("customer-{token}"),
        status: ORDER_PLACED.to_owned(),
        total_cents: AMOUNT_CENTS,
        lines: vec![OrderLine {
            line_no: 1,
            sku,
            size_code: "M".into(),
            quantity: 1,
            unit_price_cents: AMOUNT_CENTS,
        }],
        created_at: Utc::now(),
    };
    store.insert_order(&order).await.expect("order");
    order.order_id
}

fn hold_of(order_id: &str, psp_reference: &str) -> PaymentAuthorization {
    PaymentAuthorization {
        order_id: order_id.to_owned(),
        authorization_id: format!("auth-{order_id}"),
        amount_cents: AMOUNT_CENTS,
        psp_reference: psp_reference.to_owned(),
        attempt: 1,
        replayed: false,
    }
}

async fn status_of(store: &Store, order_id: &str) -> String {
    store
        .get_order(order_id)
        .await
        .expect("order read")
        .expect("order")
        .status
}

#[tokio::test]
#[serial]
async fn a_capture_after_a_lost_run_is_given_again_and_marks_the_order() {
    let Some((_settings, store)) = support::database().await else {
        return;
    };
    let order_id = seed_order(&store).await;
    let hold = hold_of(&order_id, "psp-first");
    // The run before it: the capture is recorded, and the process ended before the status.
    let recorded = store
        .record_payment(
            &order_id,
            &"capture".to_owned(),
            AMOUNT_CENTS,
            &hold.psp_reference,
        )
        .await
        .expect("capture row")
        .expect("the first capture");
    assert_eq!(status_of(&store, &order_id).await, ORDER_PLACED);

    let repeated = runtime::capture(&store, &order_id, &hold)
        .await
        .expect("the capture that worked");

    assert!(repeated.replayed);
    assert_eq!(repeated.capture_id, recorded.payment_id);
    assert_eq!(status_of(&store, &order_id).await, "captured");
}

#[tokio::test]
#[serial]
async fn a_first_capture_is_recorded_and_marks_the_order() {
    let Some((_settings, store)) = support::database().await else {
        return;
    };
    let order_id = seed_order(&store).await;

    let captured = runtime::capture(&store, &order_id, &hold_of(&order_id, "psp-first"))
        .await
        .expect("first capture");

    assert!(!captured.replayed);
    assert_eq!(status_of(&store, &order_id).await, "captured");
}

#[tokio::test]
#[serial]
async fn a_capture_of_another_hold_is_refused() {
    let Some((_settings, store)) = support::database().await else {
        return;
    };
    let order_id = seed_order(&store).await;
    let _first = runtime::capture(&store, &order_id, &hold_of(&order_id, "psp-first"))
        .await
        .expect("first capture");

    let refused = runtime::capture(&store, &order_id, &hold_of(&order_id, "psp-other"))
        .await
        .expect_err("another hold");

    assert_eq!(refused, AcmeCode::PaymentAlreadyCaptured);
}
