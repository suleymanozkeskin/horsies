//! Tests of a worker whose ends wait for a lock that another transaction holds
//! for longer than the self-stop time of the worker: the worker serves on, and
//! each end is written once the lock is gone.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::step_stop_tests::sessions_that_wait;
use super::test_child::{core_test_child_command, LINGER_FLOW, PAUSE_TASK};
use super::tests::{until, END_WAIT};
use super::wake_up_seat_tests::{app_definitions, manifest_document_of, Children, Workflow};
use super::wake_up_tests::{ended_workflow_run, start_when_open, wake_up_records, workflow_class};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::{WaitTarget, WorkflowForm};
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

/// The self-stop time of the worker of these tests.
const SELF_STOP_AFTER: Duration = Duration::from_secs(3);

/// The input of [`LINGER_FLOW`]: its step runs for longer than its first
/// wake-up, which suspends after the linger time of 2 s.
const STEP_OF_SIX_SECONDS: &[u8] = br#"{"micros": 6000000}"#;

/// A worker of [`LINGER_FLOW`] on `database` with the self-stop time
/// [`SELF_STOP_AFTER`] and a beat each second.
fn worker_with_a_short_self_stop(database: &TestDatabase, pids: &TestDir) -> RunningWorker {
    let workflows = vec![Workflow {
        name: LINGER_FLOW,
        form: WorkflowForm::DurableFunction,
        mode: ExecutionMode::Isolated,
        steps: vec![WaitTarget::Task(PAUSE_TASK.to_owned())],
    }];
    let children = Children {
        isolated: 2,
        shared_async: 0,
        shared_thread: 0,
    };
    let command = core_test_child_command(pids.path());
    let mut document = manifest_document_of(database.url(), &command, &children, &[]);
    let recovery = &mut document["recovery"];
    recovery["claim_lease_micros"] = json!(3_000_000);
    recovery["beat_interval_micros"] = json!(1_000_000);
    recovery["self_stop_after_micros"] = json!(SELF_STOP_AFTER.as_micros());
    recovery["liveness_margin_micros"] = json!(1_000_000);
    let definitions = app_definitions(&[(PAUSE_TASK, ExecutionMode::Isolated)], workflows);
    RunningWorker::start(parsed(&document), definitions)
}

/// A session of its own with an open transaction that holds the lock of `run`,
/// as an app has that sent a signal to the run and did not commit yet.
async fn hold_the_run(database: &TestDatabase, run: Uuid) -> tokio_postgres::Client {
    let holder = database.connect().await;
    holder.batch_execute("BEGIN").await.expect("begin");
    let _locked = holder
        .execute(
            "SELECT pg_advisory_xact_lock($1, perennial.perennial_workflow_run_lock_key($2))",
            &[&LOCK_NS_WORKFLOW_RUN, &run],
        )
        .await
        .expect("lock the run");
    holder
}

/// The step of a run ends while a transaction of an app holds the run, and the
/// transaction stays open for two times the self-stop time of the worker. The
/// database works, so the worker serves on; the end is written after the
/// commit, and the run goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_that_holds_a_run_for_long_stops_no_worker_that_ends_a_step_of_it() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = worker_with_a_short_self_stop(&database, &pids);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let run = start_when_open(&pool, LINGER_FLOW, class, STEP_OF_SIX_SECONDS).await;
    until("the first wake-up suspends", END_WAIT, || async {
        wake_up_records(&database, run).await.len() == 1
    })
    .await;
    let holder = hold_the_run(&database, run).await;
    until(
        "the end of the step waits for the run",
        END_WAIT,
        || async { sessions_that_wait(&database).await > 0 },
    )
    .await;

    tokio::time::sleep(SELF_STOP_AFTER * 2).await;

    assert!(
        !worker.has_self_stopped(),
        "the database answers the worker, so it has no reason to stop"
    );
    holder.batch_execute("COMMIT").await.expect("commit");
    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    database.drop().await;
}
