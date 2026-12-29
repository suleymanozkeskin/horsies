//! The nightly reconciliation graph: on the test runtime, and on the live billing worker.

mod common;

use std::time::{Duration, Instant};

use billing::app::definitions;
use billing::shared::ReconcileInput;
use billing::workflows::nightly_reconcile::NightlyReconcile;
use perennial::{
    Graph, StartOutcome, TestRuntime, TestSettings, WaitAnswer,
    sets::{StartReason, StartTransient},
};
use perennial_program_test_support::database::ScratchDatabase;

use common::{TestResult, start_billing_worker};

/// The longest wait of a test on the test runtime for the end of a run.
const WAIT: Duration = Duration::from_secs(5);
/// The longest wait of a live test for the end of a run.
const LIVE_WAIT: Duration = Duration::from_secs(30);
/// The longest wait until a new worker has opened the id range of the graph for today.
const ID_RANGE_WAIT: Duration = Duration::from_secs(10);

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
    // Each retention has id ranges of its own, and a new worker opens them a moment after it starts. So the test
    // repeats the start of this graph, and no probe of another definition.
    let deadline = Instant::now() + ID_RANGE_WAIT;
    let run = loop {
        let call = NightlyReconcile::call(reconcile_input(&["acct-1", "acct-drift"]));
        match live.app.start(call).await {
            StartOutcome::Started(started) => break started.run,
            StartOutcome::NotStarted(StartReason::TransientError(transient))
                if matches!(transient.code, StartTransient::IdRangeNotOpen)
                    && Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            other => return Err(format!("expected Started, got {other:?}").into()),
        }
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
