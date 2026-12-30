//! Tests of the segment limit of a workflow version through a worker: the
//! quarantine at the declared limit, and the unblock after a raised limit.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::serve_tests::{assert_stopped_clean, RunningWorker};
use super::test_child::segment_bodies::{segment_child_command, SEGMENT_FLOW};
use super::test_child::FLOW_OUTPUT;
use super::tests::{until, worker_document_on, BOOT_WAIT};
use super::wake_up_seat_tests::{app_definitions, Workflow};
use super::wake_up_tests::{ended_workflow_run, start_when_open, steps_of, workflow_class};
use super::*;
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::{QuarantineReason, WorkflowRunState};
use perennial_core_model::core::declarations::{
    SegmentStepLimit, WorkflowForm, WorkflowVersionBody,
};
use perennial_core_model::core::id_texts::QuarantineId;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::model_test_support::test_dir::TestDir;
use perennial_core_model::model_test_support::worker_manifests::parsed;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::broker::workflow_reads::{
    read_workflow_run, WorkflowReadOutcome, WorkflowRunDetail, WorkflowRunLocation,
};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandIssuer, WorkflowRunCommand, WorkflowRunCommandAction,
};

/// The segment limit of the version before the deploy.
const LOW_LIMIT: u32 = 3;
/// The segment limit of the version after the deploy.
const RAISED_LIMIT: u32 = 10;
/// The values that the run records: more than [`LOW_LIMIT`], fewer than
/// [`RAISED_LIMIT`].
const RECORDS: u32 = 5;

/// A worker on `database` that serves [`SEGMENT_FLOW`] with the segment
/// limit `limit`, in its declaration and in the registry of its child.
fn segment_worker(database: &TestDatabase, pid_directory: &TestDir, limit: u32) -> RunningWorker {
    let limit = SegmentStepLimit::new(limit).expect("a segment limit");
    let command = segment_child_command(pid_directory.path());
    let manifest = parsed(&worker_document_on(database.url(), &command));
    let mut app = app_definitions(
        &[],
        vec![Workflow {
            name: SEGMENT_FLOW,
            form: WorkflowForm::DurableFunction,
            mode: ExecutionMode::Isolated,
            steps: Vec::new(),
        }],
    );
    app.workflow_versions[0].body = WorkflowVersionBody::DurableFunction {
        segment_limit: limit,
        observed_definitions: Vec::new(),
        sent_definitions: Vec::new(),
    };
    RunningWorker::start(manifest, app)
}

/// The run `run`, read.
async fn read_run(pool: &CorePool, class: i16, run: Uuid) -> WorkflowRunDetail {
    match read_workflow_run(pool, StatementLog::Off, run, Some(class), None)
        .await
        .expect("read the run")
    {
        WorkflowReadOutcome::Found(detail) => detail,
        WorkflowReadOutcome::Absent(reason) => panic!("the run is absent: {reason:?}"),
    }
}

/// Waits until the run is quarantined, and gives it.
async fn quarantined_run(pool: &CorePool, class: i16, run: Uuid) -> WorkflowRunDetail {
    until("the run is quarantined", BOOT_WAIT, || async move {
        read_run(pool, class, run)
            .await
            .run
            .quarantine_reason
            .is_some()
    })
    .await;
    read_run(pool, class, run).await
}

/// A version whose declaration gives a segment limit of three steps is
/// served through a worker: a run that records five values is quarantined
/// `SEGMENT_FULL` at the fourth, with three steps recorded. The limit comes
/// from the declaration of the version in the child's registry, not from the
/// engine's default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_version_with_a_declared_segment_limit_is_quarantined_at_that_limit_through_a_worker() {
    let database = TestDatabase::create_empty().await;
    let pid_directory = TestDir::new();
    let worker = segment_worker(&database, &pid_directory, LOW_LIMIT);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let input = format!(r#"{{"records":{RECORDS}}}"#);
    let run = start_when_open(&pool, SEGMENT_FLOW, class, input.as_bytes()).await;

    let detail = quarantined_run(&pool, class, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Quarantined);
    assert_eq!(
        detail.run.quarantine_reason,
        Some(QuarantineReason::SegmentFull)
    );
    assert_eq!(steps_of(&database, run).await.len(), LOW_LIMIT as usize);
    pool.close();

    assert_stopped_clean(&worker.stop().await);
    database.drop().await;
}

/// The run of the test above, quarantined `SEGMENT_FULL` at a limit of
/// three, goes on after the version is deployed with a raised limit and the
/// operator unblocks the run: a worker whose declaration has the raised
/// limit replays the three recorded steps, records the other two, and the
/// run completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_segment_full_run_unblocked_after_a_raised_limit_goes_on() {
    let database = TestDatabase::create_empty().await;
    let before_pids = TestDir::new();
    let before = segment_worker(&database, &before_pids, LOW_LIMIT);
    let class = workflow_class(&database).await;
    let pool = session_core_pool_for_test_url(database.url(), 2);
    let input = format!(r#"{{"records":{RECORDS}}}"#);
    let run = start_when_open(&pool, SEGMENT_FLOW, class, input.as_bytes()).await;
    let quarantined = quarantined_run(&pool, class, run).await;
    assert_stopped_clean(&before.stop().await);

    let event_seq = quarantined
        .run
        .quarantine_event_seq
        .expect("a quarantined run has its quarantine event");
    let unblock = WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: run,
            retention_class_id: class,
        },
        command_id: perennial_core_store::history::identity::uuid7::mint_workflow_id()
            .expect("a command id"),
        operator_reason: "the raised limit is deployed".to_owned(),
        issuer: CommandIssuer::Operator,
        action: WorkflowRunCommandAction::Unblock {
            quarantine: QuarantineId::from_event_seq(event_seq),
        },
    };
    run_workflow_run_command(&pool, StatementLog::Off, None, &unblock)
        .await
        .expect("the unblock applies");

    let after_pids = TestDir::new();
    let after = segment_worker(&database, &after_pids, RAISED_LIMIT);
    let detail = ended_workflow_run(&pool, run).await;
    assert_eq!(detail.run.state, WorkflowRunState::Completed);
    assert_eq!(
        detail.result_or_error,
        Some(DecodedValue::Decoded(FLOW_OUTPUT.to_vec()))
    );
    assert_eq!(steps_of(&database, run).await.len(), RECORDS as usize);
    pool.close();

    assert_stopped_clean(&after.stop().await);
    database.drop().await;
}
