//! The nightly reconciliation graph: on the test runtime, and on the live billing worker.

mod common;

use std::time::{Duration, Instant};

use billing::app::definitions;
use billing::shared::{InvoiceEmailInput, ReconcileInput};
use billing::tasks::payments::SendInvoiceEmail;
use billing::workflows::invoice_lifecycle::InvoiceLifecycle;
use billing::workflows::nightly_reconcile::NightlyReconcile;
use horsies::{
    Client, DurableFunction, Graph, SendOutcome, SendReason, SendTransient, StartOutcome,
    StartReason, StartTransient, Task, TestRuntime, TestSettings, WaitAnswer,
};
use horsies_program_test_support::database::ScratchDatabase;

use common::{TestResult, start_billing_worker};

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);
/// The longest wait of a live test for the end of a run.
const LIVE_WAIT: Duration = Duration::from_secs(30);
/// The longest wait until a new worker has opened the id range of today.
const ID_RANGE_WAIT: Duration = Duration::from_secs(10);

async fn wait_for_id_ranges(app: &Client) -> TestResult {
    let deadline = Instant::now() + ID_RANGE_WAIT;
    loop {
        let email = InvoiceEmailInput {
            invoice_id: "probe".to_owned(),
            to_email: "probe@acme.test".to_owned(),
            subject: "probe".to_owned(),
            body: String::new(),
        };
        let email_range_open = match app.send(SendInvoiceEmail::call(email)).await {
            SendOutcome::Sent(_) => true,
            SendOutcome::NotSent(SendReason::TransientError(transient))
                if matches!(transient.code, SendTransient::IdRangeNotOpen) =>
            {
                false
            }
            other => return Err(format!("the probe send did not work: {other:?}").into()),
        };
        let run_range_open = match app
            .start(InvoiceLifecycle::call(high_value_invoice("probe")))
            .await
        {
            StartOutcome::Started(_) => true,
            StartOutcome::NotStarted(StartReason::TransientError(transient))
                if matches!(transient.code, StartTransient::IdRangeNotOpen) =>
            {
                false
            }
            other => return Err(format!("the probe start did not work: {other:?}").into()),
        };
        if email_range_open && run_range_open {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err("the id ranges of today are not open".into());
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn high_value_invoice(invoice_id: &str) -> billing::shared::InvoiceInput {
    billing::shared::InvoiceInput {
        invoice_id: invoice_id.to_owned(),
        tenant_id: "acme".to_owned(),
        customer_id: "cus_42".to_owned(),
        customer_email: "buyer@acme.test".to_owned(),
        amount_cents: 250_000,
    }
}

fn reconcile_input(accounts: &[&str]) -> ReconcileInput {
    ReconcileInput {
        tenant_id: "acme".to_owned(),
        account_ids: accounts
            .iter()
            .map(|account| (*account).to_owned())
            .collect(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_graph_verifies_every_account_and_summarizes_on_the_test_runtime() -> TestResult {
    let database = ScratchDatabase::create("acme_graph_rt").await?;
    TestRuntime::run(
        definitions(),
        TestSettings::new(database.url()),
        async |rt| -> TestResult {
            let run = match rt
                .app()
                .start(NightlyReconcile::call(reconcile_input(&[
                    "acct-1",
                    "acct-2",
                    "acct-drift",
                ])))
                .await
            {
                StartOutcome::Started(started) => started.run,
                other => return Err(format!("expected Started, got {other:?}").into()),
            };
            rt.run_until_idle(200).await?;
            let WaitAnswer::Completed(summary) = rt.app().wait(&run, WAIT).await? else {
                return Err("the reconciliation is still open".into());
            };
            assert_eq!(
                (
                    summary.checked,
                    summary.failed,
                    summary.total_discrepancy_cents
                ),
                (3, 0, 100)
            );
            Ok(())
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_graph_runs_on_the_live_billing_worker() -> TestResult {
    let live = start_billing_worker("acme_graph_live").await?;
    wait_for_id_ranges(&live.app).await?;
    let run = match live
        .app
        .start(NightlyReconcile::call(reconcile_input(&[
            "acct-1",
            "acct-drift",
        ])))
        .await
    {
        StartOutcome::Started(started) => started.run,
        other => return Err(format!("expected Started, got {other:?}").into()),
    };
    let WaitAnswer::Completed(summary) = live.app.wait(&run, LIVE_WAIT).await? else {
        return Err("the reconciliation is still open".into());
    };
    assert_eq!(
        (
            summary.tenant_id.as_str(),
            summary.checked,
            summary.failed,
            summary.total_discrepancy_cents
        ),
        ("acme", 2, 0, 100)
    );
    live.stop().await?;
    Ok(())
}
