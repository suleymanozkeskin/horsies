//! The 15 crash points of a test runtime: each point fires at its site in the
//! engine, the runtime recovers as a new worker would, and the work ends as
//! the engine promises (no lost step, no duplicate step).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::tests::{
    app_call, definitions, end_outcome, idle, runtime_on, send_args, send_echo, start_flow,
    workflow_state, ECHO, FOREIGN_WRITE_FLOW, PANIC_FLOW, RECORDED_CALL_FLOW, SEGMENT_FLOW,
    STOP_FLOW, STOP_FLOW_FIRST_STEP_RECORDED, STOP_FLOW_GO_ON, TASK_FLOW, WRITE_FLOW,
};
use super::*;
use crate::client::operation_tests::wire_sends_test_support::{run_of, whole, workflow_item};
use crate::client::operation_tests::wire_support::{answered, refused};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_store::test_support::TestDatabase;

/// What a crash point is tested with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scenario {
    /// The crash is in the call that sends.
    Send,
    /// A plain task: the crash is on its attempt, and the attempt ends as
    /// `expected` says.
    Attempt { expected: i16 },
    /// A workflow that runs a task step and completes.
    DurableFlow,
    /// A durable function with a database step.
    DatabaseStep,
    /// A durable function that calls another run.
    RecordedCall,
    /// A durable function that ends in its second segment.
    TwoSegments,
    /// A durable function whose body raises: its run is quarantined.
    Quarantine,
}

const COMPLETED: i16 = 1;
const FAILED: i16 = 2;

/// The scenario of each crash point. Exhaustive: a new point is a new case.
fn scenario_of(point: CrashPoint) -> Scenario {
    match point {
        CrashPoint::AfterSendCommit => Scenario::Send,
        CrashPoint::AfterClaimCommit => Scenario::Attempt {
            expected: COMPLETED,
        },
        CrashPoint::AfterBeginCommit
        | CrashPoint::ChildProcessDiesInBody
        | CrashPoint::BeforeEndCommit => Scenario::Attempt { expected: FAILED },
        CrashPoint::AfterEndCommit => Scenario::Attempt {
            expected: COMPLETED,
        },
        CrashPoint::AfterWakeUpClaimCommit
        | CrashPoint::AfterWakeUpBeginCommit
        | CrashPoint::ChildProcessDiesInWakeUp
        | CrashPoint::BeforeWakeUpSliceCommit
        | CrashPoint::AfterWakeUpSliceCommit
        | CrashPoint::AfterFrontierCommit
        | CrashPoint::AfterRunEndBeforeNotice => Scenario::DurableFlow,
        CrashPoint::BeforeDatabaseStepCommit => Scenario::DatabaseStep,
        CrashPoint::AfterRecordedCallCommit => Scenario::RecordedCall,
        CrashPoint::AfterSegmentCommit => Scenario::TwoSegments,
        CrashPoint::AfterQuarantineCommit => Scenario::Quarantine,
    }
}

async fn task_runs_of(database: &TestDatabase, run: Uuid) -> i64 {
    database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_task_runs WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the task runs of the run")
        .get(0)
}

async fn assert_attempt_point(point: CrashPoint, expected: i16) {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let id = match point == CrashPoint::AfterSendCommit {
        true => crashed_send(&runtime, &database).await,
        false => {
            let id = send_echo(&runtime, b"1").await;
            runtime.crash_at(point);
            id
        }
    };
    idle(&runtime).await;
    assert_eq!(runtime.crash_armed(), None, "{point:?} fired");
    assert_eq!(
        end_outcome(&database, id).await,
        Some(expected),
        "{point:?}"
    );
    runtime.close().await.expect("close");
}

/// A send that crashes after its commit; the id of the run that it sent. The
/// call answers its lost reply form, `OutcomeUnknown`, and the runtime has
/// recovered as a new worker.
async fn crashed_send(runtime: &TestRuntime, database: &TestDatabase) -> Uuid {
    let before = runtime.registered_ids().await.worker_id;
    runtime.crash_at(CrashPoint::AfterSendCommit);
    let record = refused(app_call(runtime, "send_task", send_args(ECHO, b"1", None), b"1").await);
    assert_eq!(record["class"], "OutcomeUnknown", "{record}");
    assert_eq!(runtime.crash_armed(), None, "the crash point fired");
    assert_ne!(
        runtime.registered_ids().await.worker_id,
        before,
        "the runtime recovered as a new worker"
    );
    database
        .client()
        .query_one(
            "SELECT task_run_id FROM perennial.perennial_attempt_queue",
            &[],
        )
        .await
        .expect("the send committed before the crash")
        .get(0)
}

async fn assert_flow_point(point: CrashPoint, flow: &str, input: &[u8]) {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let args = json!({
        "workflow": { "name": flow, "version": 1, "form": { "kind": "durable_function" } },
        "item": workflow_item(whole(input)),
    });
    let (answer, _) = answered(app_call(&runtime, "start_workflow", args, input).await);
    let run = run_of(&answer["answer"]["item"]);
    runtime.crash_at(point);
    idle(&runtime).await;
    assert_eq!(runtime.crash_armed(), None, "{point:?} fired");
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Completed,
        "{point:?}"
    );
    if flow == TASK_FLOW {
        assert_eq!(task_runs_of(&database, run).await, 1, "no duplicate step");
    }
    runtime.close().await.expect("close");
}

async fn assert_quarantine_point(point: CrashPoint) {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = start_flow(&runtime, PANIC_FLOW).await;
    runtime.crash_at(point);
    idle(&runtime).await;
    assert_eq!(runtime.crash_armed(), None, "{point:?} fired");
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Quarantined
    );
    runtime.close().await.expect("close");
}

async fn assert_point(point: CrashPoint) {
    match scenario_of(point) {
        Scenario::Send => assert_attempt_point(point, COMPLETED).await,
        Scenario::Attempt { expected } => assert_attempt_point(point, expected).await,
        Scenario::DurableFlow => assert_flow_point(point, TASK_FLOW, b"{}").await,
        Scenario::DatabaseStep => assert_flow_point(point, WRITE_FLOW, b"{}").await,
        Scenario::RecordedCall => assert_flow_point(point, RECORDED_CALL_FLOW, b"{}").await,
        Scenario::TwoSegments => assert_flow_point(point, SEGMENT_FLOW, b"1").await,
        Scenario::Quarantine => assert_quarantine_point(point).await,
    }
}

/// A crash that a call raises, where the body's own task made the call and
/// ignored its failure, still ends the pass as a crash: the engine settles
/// the body end with the crash, and the flow completes after the recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_in_a_call_that_a_foreign_task_of_the_body_made_ends_the_pass_as_a_crash() {
    assert_flow_point(
        CrashPoint::BeforeDatabaseStepCommit,
        FOREIGN_WRITE_FLOW,
        b"{}",
    )
    .await;
}

/// A child process that dies takes back nothing that its body did: the body of the
/// lost attempt ran to its end, and a retry makes its effect again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_body_of_an_attempt_runs_to_its_end_before_its_child_process_dies() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let effects = Arc::new(AtomicUsize::new(0));
    let effect = Arc::clone(&effects);
    runtime
        .with_body(
            ECHO,
            Arc::new(move |_attempt, view| {
                let effect = Arc::clone(&effect);
                Box::pin(async move {
                    let _before = effect.fetch_add(1, Ordering::SeqCst);
                    StandInResult::Completed(view.input)
                })
            }),
        )
        .expect("the echo task is declared");
    let id = send_echo(&runtime, b"1").await;
    runtime.crash_at(CrashPoint::ChildProcessDiesInBody);
    idle(&runtime).await;

    assert_eq!(effects.load(Ordering::SeqCst), 1, "the body ran");
    assert_eq!(end_outcome(&database, id).await, Some(FAILED));
    runtime.close().await.expect("close");
}

macro_rules! crash_point_test {
    ($name:ident, $point:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            assert_point($point).await;
        }
    };
}

crash_point_test!(
    a_crash_after_the_send_commit_leaves_the_run_sent_and_it_runs_once,
    CrashPoint::AfterSendCommit
);
crash_point_test!(
    a_crash_after_the_claim_commit_releases_the_claim_and_the_attempt_runs_again,
    CrashPoint::AfterClaimCommit
);
crash_point_test!(
    a_crash_after_the_begin_commit_ends_the_begun_attempt_as_lost,
    CrashPoint::AfterBeginCommit
);
crash_point_test!(
    a_child_process_that_dies_in_the_body_ends_the_attempt_by_the_child_exit_settlement,
    CrashPoint::ChildProcessDiesInBody
);
crash_point_test!(
    a_crash_before_the_end_commit_ends_the_attempt_as_lost,
    CrashPoint::BeforeEndCommit
);
crash_point_test!(
    a_crash_after_the_end_commit_leaves_the_end_written_once,
    CrashPoint::AfterEndCommit
);
crash_point_test!(
    a_crash_after_the_wake_up_claim_commit_releases_the_wake_up_and_the_flow_completes,
    CrashPoint::AfterWakeUpClaimCommit
);
crash_point_test!(
    a_crash_after_the_wake_up_begin_commit_runs_the_wake_up_again_and_the_flow_completes,
    CrashPoint::AfterWakeUpBeginCommit
);
crash_point_test!(
    a_child_process_that_dies_in_a_wake_up_runs_the_wake_up_again_and_the_flow_completes,
    CrashPoint::ChildProcessDiesInWakeUp
);
crash_point_test!(
    a_crash_before_the_wake_up_slice_commit_loses_the_slice_and_the_flow_completes,
    CrashPoint::BeforeWakeUpSliceCommit
);
crash_point_test!(
    a_crash_after_the_wake_up_slice_commit_keeps_the_slice_and_the_flow_completes,
    CrashPoint::AfterWakeUpSliceCommit
);
crash_point_test!(
    a_crash_after_the_frontier_commit_keeps_the_step_and_starts_no_second_one,
    CrashPoint::AfterFrontierCommit
);
crash_point_test!(
    a_crash_before_the_database_step_commit_rolls_the_step_back_and_it_runs_again,
    CrashPoint::BeforeDatabaseStepCommit
);
crash_point_test!(
    a_crash_after_a_recorded_call_commit_keeps_its_answer_and_the_flow_completes,
    CrashPoint::AfterRecordedCallCommit
);
crash_point_test!(
    a_crash_after_the_segment_commit_goes_on_in_the_next_segment_and_the_flow_completes,
    CrashPoint::AfterSegmentCommit
);
crash_point_test!(
    a_crash_after_the_quarantine_commit_leaves_the_run_quarantined,
    CrashPoint::AfterQuarantineCommit
);
crash_point_test!(
    a_crash_after_the_run_end_commit_before_the_notice_leaves_the_run_ended,
    CrashPoint::AfterRunEndBeforeNotice
);

/// Runs due items until the armed crash fired, and moves the clock over the delay
/// of a due time when nothing is due.
async fn step_until_the_crash(runtime: &TestRuntime) {
    const MOST_STEPS: usize = 100;
    for _step in 0..MOST_STEPS {
        if runtime.crash_armed().is_none() {
            return;
        }
        if !runtime.step().await.expect("a step") {
            let moved = runtime.clock().advance(Duration::from_secs(60)).await;
            let _now = moved.expect("the clock advances");
        }
    }
    panic!("the crash did not fire in {MOST_STEPS} steps");
}

/// The crash limit of the runtime counts the child processes that died with a
/// wake-up of the run: the run is quarantined when the last of them died, and the
/// worker lives on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_whose_child_processes_die_is_quarantined_at_the_crash_limit_of_the_runtime() {
    const LIMIT: u32 = 2;
    let database = TestDatabase::create_empty().await;
    let created = TestRuntime::create(definitions(), database.url())
        .wake_up_crash_limit(LIMIT)
        .await;
    let runtime = match created {
        Ok(runtime) => runtime,
        Err(refused) => panic!("the test runtime was refused: {refused}"),
    };
    let worker = runtime.registered_ids().await.worker_id;
    let run = start_flow(&runtime, TASK_FLOW).await;
    for death in 1..=LIMIT {
        assert_ne!(
            workflow_state(&database, run).await,
            WorkflowRunState::Quarantined,
            "before death {death}"
        );
        runtime.crash_at(CrashPoint::ChildProcessDiesInWakeUp);
        step_until_the_crash(&runtime).await;
    }
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Quarantined
    );
    assert_eq!(
        runtime.registered_ids().await.worker_id,
        worker,
        "the worker lives on"
    );
    runtime.close().await.expect("close");
}

/// Every crash point has a scenario, and the scenarios name 17 points.
#[test]
fn every_crash_point_has_a_scenario_and_the_list_names_seventeen() {
    assert_eq!(CrashPoint::ALL.len(), 17);
    let distinct: std::collections::HashSet<_> = CrashPoint::ALL.iter().copied().collect();
    assert_eq!(distinct.len(), 17);
    for point in CrashPoint::ALL {
        let _scenario = scenario_of(point);
    }
}

/// A cancel that reaches a run as an inbox command (as the cascade of a
/// parent's end writes it) while its wake-up runs: the next recorded call of
/// that wake-up records no step, and the next wake-up ends the run cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recorded_call_after_an_accepted_cancel_records_no_step() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_on(&database).await;
    let run = start_flow(&runtime, STOP_FLOW).await;
    let cancel = async {
        STOP_FLOW_FIRST_STEP_RECORDED.notified().await;
        database
            .client()
            .execute(
                "INSERT INTO perennial.perennial_workflow_run_inbox \
                 (workflow_run_id, seq, kind, command, ending_task_policy) \
                 VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), 4, 3, 1)",
                &[&run],
            )
            .await
            .expect("insert the cancel command");
        STOP_FLOW_GO_ON.notify_one();
    };
    let (_steps, ()) = tokio::join!(idle(&runtime), cancel);
    let steps: i64 = database
        .client()
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_run_steps WHERE workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("count the steps")
        .get(0);
    assert_eq!(steps, 1, "the second call recorded no step");
    assert_eq!(
        workflow_state(&database, run).await,
        WorkflowRunState::Cancelled
    );
    runtime.close().await.expect("close");
}
