//! A live test of a run that its engine cannot go on with: the server refuses
//! its end for a cause that stays, in each wake-up. The run is quarantined at
//! the crash limit with the refused statement. Its neighbour on the same shared
//! child goes on, and the child process lives. The worker runs in this test
//! process, and its child is a real process of the core test child.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};
use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::step_stop_tests::{
    hold_the_step_lock, lock_step_definitions, sessions_that_wait, STEP_LOCK,
};
use super::test_child::step_bodies::LOCK_STEP_FLOW;
use super::test_child::{core_test_child_command, LEAF_FLOW};
use super::tests::{until, END_WAIT};
use super::wake_up_seat_tests::{manifest_document_of, Children, Workflow};
use super::wake_up_tests::{
    assert_nothing_left, ended_workflow_run, start_when_open, wake_up_records, workflow_class,
};
use perennial_core_model::catalog::{QuarantineReason, SeatEndCode, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::TestDatabase;

/// The wake-ups in a row that fail before the run is quarantined.
const CRASH_LIMIT: usize = 3;

/// A worker on `database` with one shared async child of two seats, which serves
/// a function with a step that waits for a lock and a function that returns at
/// once.
fn shared_worker(database: &TestDatabase, pids: &TestDir) -> RunningWorker {
    let mode = ExecutionMode::SharedAsync;
    let children = Children {
        isolated: 0,
        shared_async: 1,
        shared_thread: 0,
    };
    let command = core_test_child_command(pids.path());
    let mut document = manifest_document_of(database.url(), &command, &children, &[]);
    document["recovery"]["wake_up_crash_limit"] = json!({"kind": "LIMIT", "limit": CRASH_LIMIT});
    let returns_at_once = Workflow {
        name: LEAF_FLOW,
        form: WorkflowForm::DurableFunction,
        mode,
        steps: Vec::new(),
    };
    RunningWorker::start(
        parsed(&document),
        lock_step_definitions(mode, vec![returns_at_once]),
    )
}

/// Refuses the end of every run but `spared`, for a cause that stays.
async fn refuse_every_end_but(database: &TestDatabase, spared: Uuid) {
    database
        .client()
        .batch_execute(&format!(
            "CREATE FUNCTION public.test_refuse_an_end() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN \
                 RAISE EXCEPTION 'the test refuses this end' USING ERRCODE = '23514'; \
             END $$; \
             CREATE TRIGGER test_refuse_an_end \
                 BEFORE INSERT ON perennial.perennial_workflow_run_wake_ups FOR EACH ROW \
                 WHEN (NEW.ended_how = 4 AND NEW.workflow_run_id <> '{spared}') \
                 EXECUTE FUNCTION public.test_refuse_an_end()"
        ))
        .await
        .expect("install the trigger that refuses the ends");
}

/// The state, the quarantine reason and the quarantine detail of `run`.
async fn quarantine_of(database: &TestDatabase, run: Uuid) -> (i16, Option<i16>, Value) {
    let row = database
        .client()
        .query_one(
            "SELECT state, quarantine_reason, quarantine_detail \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("read the run");
    let stored: Option<Vec<u8>> = row.get(2);
    let detail = stored.map_or(Value::Null, |bytes| {
        serde_json::from_slice(&bytes).expect("the detail is JSON")
    });
    (row.get(0), row.get(1), detail)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_run_is_quarantined_and_its_neighbour_on_the_same_child_completes() {
    let database = TestDatabase::create_empty().await;
    let pids = TestDir::new();
    let worker = shared_worker(&database, &pids);
    let holder = hold_the_step_lock(&database).await;
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 1);
    let input = json!({ "lock": STEP_LOCK }).to_string();
    let neighbour = start_when_open(&pool, LOCK_STEP_FLOW, class, input.as_bytes()).await;
    until("the step of the neighbour waits", END_WAIT, || async {
        sessions_that_wait(&database).await == 1
    })
    .await;
    refuse_every_end_but(&database, neighbour).await;

    let refused = start_when_open(&pool, LEAF_FLOW, class, b"{}").await;
    until("the refused run is quarantined", END_WAIT, || async {
        quarantine_of(&database, refused).await.0 == WorkflowRunState::Quarantined.to_db_code()
    })
    .await;

    let (_state, reason, detail) = quarantine_of(&database, refused).await;
    assert_eq!(
        reason,
        Some(QuarantineReason::DatabaseStatementRefused.to_db_code()),
        "{detail}"
    );
    assert_eq!(detail["sqlstate"], "23514", "{detail}");
    assert_eq!(detail["message"], "the test refuses this end", "{detail}");
    let mut ends = vec![(SeatEndCode::DatabaseStatementRefused, None); CRASH_LIMIT - 1];
    ends.push((SeatEndCode::QuarantinedWorkflowRun, None));
    assert_eq!(wake_up_records(&database, refused).await, ends);
    assert_eq!(
        sessions_that_wait(&database).await,
        1,
        "the step of the neighbour still waits"
    );
    drop(holder);
    let ended = ended_workflow_run(&pool, neighbour).await;
    assert_eq!(ended.run.state, WorkflowRunState::Completed);
    assert_eq!(
        wake_up_records(&database, neighbour).await,
        vec![(SeatEndCode::WorkflowRunEnded, None)],
        "the neighbour ran in one wake-up"
    );
    pool.close();
    let stopped = worker.stop().await;
    assert_stopped_clean(&stopped);
    assert_eq!(
        assert_nothing_left(pids.path(), &database).await,
        1,
        "one child ran both runs"
    );
    database.drop().await;
}
