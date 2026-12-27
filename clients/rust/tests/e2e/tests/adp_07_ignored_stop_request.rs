//! A stop request that an async body on a shared seat does not read: Perennial drops the body future at its await when
//! `cancel_grace` passes.

use perennial::{
    CancelScope, CommandOutcome, WaitError,
    sets::{TaskRunEndCancel, TaskRunEndReason},
};
use perennial_e2e::flt_helpers::wait_body_starts;
use perennial_e2e::harness::{Scenario, live_worker_id, producer};
use perennial_e2e::ledger;
use perennial_e2e::liveness::STEP_BOUND;
use perennial_e2e::mod_helpers::send_task;
use perennial_e2e::programs::ignored_stop::{self as program, CANCEL_GRACE, DeafIn};
use perennial_e2e::sch_helpers::database_time;
use perennial_e2e::selection::{Mode, Program, Selection};

const WORKER: &str = env!("CARGO_BIN_EXE_e2e-worker");
const KEY: &str = "deaf";
/// The grace plus one round of the seat, as for left work: 2.5 s after the cancel.
const DROP_BOUND: std::time::Duration = std::time::Duration::from_millis(2_500);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_async_body_that_ignores_the_stop_request_is_dropped_at_its_await_after_the_grace() {
    let mut scenario = Scenario::start(WORKER, "ignored_stop")
        .await
        .expect("the scenario starts");
    let url = scenario.url.clone();
    let worker = scenario
        .workers
        .start(
            Selection::standard(Program::IgnoredStop, Mode::SharedAsync),
            "w1",
            &[],
        )
        .expect("the worker starts");
    let app = producer(program::definitions(), &url).expect("the producer");
    let _worker_id = live_worker_id(&app, scenario.workers.pid(worker)).await;
    let run = send_task(&app, || {
        program::ignores_stop_call(DeafIn {
            key: KEY.to_owned(),
        })
    })
    .await;
    let _starts = wait_body_starts(&url, "ignores_stop", KEY, 1).await;
    let cancelled_at = database_time(&app).await;
    match app
        .cancel(&run, CancelScope::StopIfRunning, "the body does not look")
        .await
    {
        CommandOutcome::Applied { .. } => {}
        other => panic!("the cancel: {other:?}"),
    }
    match app.wait(&run, STEP_BOUND).await {
        Err(WaitError::NotCompleted(failure)) => assert!(
            matches!(
                &failure.reason,
                TaskRunEndReason::Cancelled(cancelled)
                    if cancelled.code == TaskRunEndCancel::TaskRunCancelledByOperator
            ),
            "{:?}",
            failure.reason
        ),
        other => panic!("the end of the cancelled run: {other:?}"),
    }
    let dropped = ledger::effect_times(&url, "dropped_at_await")
        .await
        .expect("the drop records");
    let ran_to_end = ledger::effect_times(&url, "ran_to_end")
        .await
        .expect("the end records");
    let dropped_after = dropped
        .get(KEY)
        .and_then(|at| (*at - cancelled_at).to_std().ok());
    // guarantee: X12
    assert!(
        dropped_after.is_some_and(|after| (CANCEL_GRACE..=DROP_BOUND).contains(&after)),
        "the body future was dropped {dropped_after:?} after the cancel"
    );
    assert!(ran_to_end.is_empty(), "the await ran to its end");
    app.close().await;
    scenario.finish().expect("the scenario finishes clean");
}
