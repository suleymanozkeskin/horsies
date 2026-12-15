//! End-to-end execution of `acme-billing` workflows on `TestRuntime` against
//! a real PostgreSQL test database.

use std::time::Duration;

use acme_billing::app::definitions;
use acme_billing::domain::ReconcileInput;
use acme_billing::tests_invoice_lifecycle;
use acme_billing::workflows::nightly_reconcile::NightlyReconcile;
use horsies::{Graph, TestRuntime};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invoice_lifecycle_high_value_expires_after_24h() {
    tests_invoice_lifecycle::high_value_invoice_expires_after_24h().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invoice_lifecycle_high_value_approved_and_charged() {
    tests_invoice_lifecycle::high_value_invoice_approved_and_charged().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nightly_reconcile_graph_runs_quorum_and_summarizes() {
    let url =
        std::env::var("HORSIES_TEST_DATABASE_URL").expect("HORSIES_TEST_DATABASE_URL must be set");
    let runtime = TestRuntime::create(definitions(), &url)
        .await
        .expect("acme-billing TestRuntime should create");

    let started = runtime
        .app()
        .start(NightlyReconcile::call(ReconcileInput {
            tenant_id: "acme".to_owned(),
            account_ids: vec![
                "acct-1".to_owned(),
                "acct-2".to_owned(),
                "acct-3".to_owned(),
            ],
        }))
        .await
        .expect("start NightlyReconcile");

    runtime
        .run_until_idle(200)
        .await
        .expect("run_until_idle NightlyReconcile");

    let summary = runtime
        .app()
        .wait(&started.run, Duration::from_secs(5))
        .await
        .expect("NightlyReconcile should complete");
    assert_eq!(summary.tenant_id, "acme");
    assert_eq!(summary.checked, 3);
    assert_eq!(summary.failed, 0);
    assert_eq!(summary.total_discrepancy_cents, 0);

    runtime.close().await;
}
