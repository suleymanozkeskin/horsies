//! The recovery cases of the reaper's workflow pass, each on its own database.
//! Python: `clients/python/tests/integration/test_workflow_recovery.py` and
//! `test_orphaned_workflow_task_repro.py`.

use uuid::Uuid;

use super::support::{
    advance_parent_of, args_from_inner, broker, child_of, child_specs_of, claim_once, claim_pass,
    code, error_of, finish_phase1, handle, node, node_status, node_task_input, ok, required,
    run_node_task, seed_node, seed_node_task, seed_workflow, spec, start, start_claimed_task,
    sub_workflow_node, task_node, workflow, workflow_error_code, workflow_status, IsolatedDatabase,
    LiveStatus, NodeSeed, ParentLink, WorkflowSeed, WORKER,
};
use crate::broker::attempt_writes::{
    AttemptFailure, AttemptFailureKind, FinishFailedAttempt, RetryPlacement, RetryRequest,
};
use crate::broker::{OrphanSelfHeal, StopBeforeStart, StopMove};
use crate::core::lifecycle::OwnedClaim;
use crate::core::{OperationalCode, TaskError, TaskResult, WorkflowSpec};
use crate::test_support::child_specs::TestChildSpecs;
use crate::test_support::sql::{self, TestPool};
use crate::worker::execution::{persist_failed_attempt, FinalizeOutcome};
use crate::worker::executor::slots::AttemptLog;
use crate::workflow_engine::phase2_recovery::drive_phase2_recovery_with;
use crate::workflow_engine::recovery::{
    recover_stuck_workflows_observed_with, settle_ended_node, settle_ended_nodes_with_cap,
    EndedNodeSettle, RecoveryReport,
};

/// `workflow_recovery_failure_limit` of each pass.
const LIMIT: u32 = 3;

async fn pass(pool: &TestPool, child_specs: &TestChildSpecs) -> RecoveryReport {
    recover_stuck_workflows_observed_with(
        &crate::broker::PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust),
        child_specs,
        LIMIT,
    )
    .await
    .expect("the recovery pass returns its report")
}

fn ok_text(value: serde_json::Value) -> String {
    serde_json::to_string(&ok(value)).expect("encode a result")
}

fn err_text(error_code: &str) -> String {
    serde_json::to_string(&super::support::err(error_code, "fail")).expect("encode a failure")
}

/// The child of the sub-workflow cases: one task node that is its output.
fn recovery_child() -> WorkflowSpec {
    let mut child = spec("recovery_child", vec![task_node(0, "recovery_child_task")]);
    child.output_index = Some(0);
    child
}

/// `test_recover_ready_not_enqueued` (case 1) and `test_recover_idempotent`:
/// a READY node with no task is enqueued once; a second pass finds nothing.
#[tokio::test]
async fn a_ready_node_with_no_task_is_enqueued_once() {
    let db = IsolatedDatabase::create().await;
    let child_specs = TestChildSpecs::empty();
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(&db.pool, &NodeSeed::task(workflow_id, 0, "READY")).await;

    let first = pass(&db.pool, &child_specs).await;
    let second = pass(&db.pool, &child_specs).await;

    assert_eq!(first.total(), 1, "{first:?}");
    assert_eq!(second.total(), 0, "{second:?}");
    let row = node(&db.pool, workflow_id, 0).await;
    assert_eq!(row.status, "ENQUEUED");
    assert!(row.task_id.is_some());
    db.drop().await;
}

/// `test_recover_paused_not_touched`
#[tokio::test]
async fn recovery_leaves_a_paused_workflow_alone() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(
        &db.pool,
        &WorkflowSeed::running().status("PAUSED").on_error("pause"),
    )
    .await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "FAILED").result(err_text("FAIL")),
    )
    .await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 1, "PENDING").deps(&[0]),
    )
    .await;

    let _report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(workflow_status(&db.pool, workflow_id).await, "PAUSED");
    assert_eq!(node_status(&db.pool, workflow_id, 1).await, "PENDING");
    db.drop().await;
}

/// `test_recover_completed_sets_timestamp` (case 2+3)
#[tokio::test]
async fn recovery_completes_a_workflow_whose_nodes_all_ended_and_sets_completed_at() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "COMPLETED").result(ok_text(serde_json::json!(10))),
    )
    .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.total(), 1, "{report:?}");
    let row = workflow(&db.pool, workflow_id).await;
    assert_eq!(row.status, "COMPLETED");
    assert!(row.completed_at.is_some());
    db.drop().await;
}

/// `test_recover_respects_success_policy` and `test_recover_success_policy_not_satisfied`:
/// each workflow counts one recovery; the workflow whose case is not met ends
/// FAILED with the error of its failed required node.
#[tokio::test]
async fn recovery_decides_by_the_success_policy() {
    let db = IsolatedDatabase::create().await;
    let mut cases = Vec::new();
    for (policy, expected) in [
        (required(&[&[0]]), "COMPLETED"),
        (required(&[&[0, 1]]), "FAILED"),
    ] {
        let workflow_id = seed_workflow(
            &db.pool,
            &WorkflowSeed::running()
                .policy(serde_json::to_value(policy).expect("encode the policy")),
        )
        .await;
        seed_node(
            &db.pool,
            &NodeSeed::task(workflow_id, 0, "COMPLETED").result(ok_text(serde_json::json!(2))),
        )
        .await;
        seed_node(
            &db.pool,
            &NodeSeed::task(workflow_id, 1, "FAILED").result(err_text("TEST")),
        )
        .await;
        cases.push((workflow_id, expected));
    }
    let cases_failed = cases[1];

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.total(), 2, "{report:?}");
    for (workflow_id, expected) in cases {
        assert_eq!(workflow_status(&db.pool, workflow_id).await, expected);
    }
    let (failed, _) = cases_failed;
    assert_eq!(
        workflow_error_code(&db.pool, failed).await.as_deref(),
        Some("TEST")
    );
    db.drop().await;
}

/// `test_recover_pending_deps_failed_skip` (case 0): the node is skipped and
/// the workflow fails. One step does both: `horsies_workflow_node_reevaluate`
/// runs the completion check (`horsies_workflow_try_complete`) in the
/// transaction of the skip, so the pass counts one case-0 recovery and case
/// 2/3 finds no workflow left.
#[tokio::test]
async fn a_pending_node_after_a_failed_dependency_is_skipped_and_the_workflow_fails() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "FAILED").result(err_text("TEST_FAIL")),
    )
    .await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 1, "PENDING").deps(&[0]),
    )
    .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.case0_pending_reevaluated, 1, "{report:?}");
    assert_eq!(report.total(), 1, "{report:?}");
    assert_eq!(node_status(&db.pool, workflow_id, 1).await, "SKIPPED");
    assert_eq!(workflow_status(&db.pool, workflow_id).await, "FAILED");
    db.drop().await;
}

/// `test_recover_pending_deps_failed_allow_continue` (case 0)
#[tokio::test]
async fn a_pending_allow_failed_dependencies_node_after_a_failure_is_enqueued() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "FAILED").result(err_text("TEST_FAIL")),
    )
    .await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 1, "PENDING")
            .deps(&[0])
            .allow_failed_dependencies(),
    )
    .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.total(), 1, "{report:?}");
    let row = node(&db.pool, workflow_id, 1).await;
    assert_eq!(row.status, "ENQUEUED");
    assert!(row.task_id.is_some());
    db.drop().await;
}

/// `test_recover_subworkflow_ready_with_broker` (case 1.5)
#[tokio::test]
async fn a_ready_sub_workflow_node_with_no_child_starts_its_child() {
    let db = IsolatedDatabase::create().await;
    let child = recovery_child();
    let key = child
        .definition_key
        .clone()
        .expect("the child has a definition key");
    let child_specs = child_specs_of(&[child]);
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running().output(1)).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "COMPLETED").result(ok_text(serde_json::json!(2))),
    )
    .await;
    seed_node(
        &db.pool,
        &NodeSeed::sub_workflow(workflow_id, 1, "READY", &key, None).deps(&[0]),
    )
    .await;

    let report = pass(&db.pool, &child_specs).await;

    assert_eq!(report.total(), 1, "{report:?}");
    let sub = node(&db.pool, workflow_id, 1).await;
    assert_eq!(sub.status, "RUNNING");
    let child_id = sub.sub_workflow_id.expect("the child started");
    assert_eq!(workflow_status(&db.pool, child_id).await, "RUNNING");
    db.drop().await;
}

/// A RUNNING parent whose sub-workflow node 0 is RUNNING and linked to a
/// child that ended with `child_status`.
async fn seed_parent_of_an_ended_child(
    pool: &TestPool,
    child_status: &'static str,
    child_result: Option<String>,
) -> (Uuid, Uuid) {
    let parent = seed_workflow(pool, &WorkflowSeed::running().output(0)).await;
    let mut child_seed = WorkflowSeed::child(ParentLink::of_root(parent, 0))
        .status(child_status)
        .output(0);
    child_seed.result = child_result;
    let child_node = match child_status {
        "FAILED" => {
            child_seed.error = Some(
                serde_json::to_string(
                    &TaskError::custom("CHILD_CRASH", "child task crashed")
                        .expect("a custom error code"),
                )
                .expect("encode the child error"),
            );
            NodeSeed::task(Uuid::nil(), 0, "FAILED").result(err_text("CHILD_CRASH"))
        }
        _ => NodeSeed::task(Uuid::nil(), 0, "COMPLETED").result(ok_text(serde_json::json!(42))),
    };
    let child = seed_workflow(pool, &child_seed).await;
    seed_node(
        pool,
        &NodeSeed {
            workflow_id: child,
            ..child_node
        },
    )
    .await;
    seed_node(
        pool,
        &NodeSeed::sub_workflow(
            parent,
            0,
            "RUNNING",
            "tests.port.recovery_child.v1",
            Some(child),
        ),
    )
    .await;
    (parent, child)
}

/// `test_recover_child_completed_parent_not_updated` (case 1.6)
#[tokio::test]
async fn a_completed_child_advances_its_parent_node() {
    let db = IsolatedDatabase::create().await;
    let (parent, _child) =
        seed_parent_of_an_ended_child(&db.pool, "COMPLETED", Some(ok_text(serde_json::json!(42))))
            .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert!(report.total() >= 1, "{report:?}");
    assert_eq!(node_status(&db.pool, parent, 0).await, "COMPLETED");
    assert_eq!(workflow_status(&db.pool, parent).await, "COMPLETED");
    db.drop().await;
}

/// `test_recover_child_cancelled_parent_not_updated` (case 1.6) and
/// `test_workflow_subworkflow.py::TestSubworkflowIntegration.test_recovery_child_failed_parent_still_running`:
/// a child that did not complete fails its parent node.
#[tokio::test]
async fn a_cancelled_or_failed_child_fails_its_parent_node() {
    let db = IsolatedDatabase::create().await;
    let mut parents = Vec::new();
    for child_status in ["CANCELLED", "FAILED"] {
        let (parent, _child) = seed_parent_of_an_ended_child(&db.pool, child_status, None).await;
        parents.push((parent, child_status));
    }

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert!(report.total() >= 2, "{report:?}");
    for (parent, child_status) in parents {
        assert_eq!(
            node_status(&db.pool, parent, 0).await,
            "FAILED",
            "{child_status}"
        );
    }
    db.drop().await;
}

/// `test_orphaned_workflow_task_repro.py::test_workflow_check_failed_disabled_leaves_orphan_claimed`:
/// a claimed workflow task with no runnable node is not run: the start of
/// the child host misses with `NODE_NOT_LINKED` and writes nothing, so the
/// task stays CLAIMED. With orphan self-heal off the outcome writer then
/// writes nothing either
/// (`worker/executor/slots/settle_tests.rs::a_task_whose_node_is_not_linked_stays_claimed_when_the_self_heal_is_off`).
#[tokio::test]
async fn an_orphan_stays_claimed_when_self_heal_is_off() {
    let db = IsolatedDatabase::create().await;
    let task_id = Uuid::new_v4();
    let claimed_at = seed_node_task(&db.pool, task_id, LiveStatus::Claimed)
        .await
        .expect("a CLAIMED row has a claim generation");
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "COMPLETED")
            .task_id(task_id)
            .result(ok_text(serde_json::json!(1))),
    )
    .await;

    let outcome = start_claimed_task(&db.pool, task_id, claimed_at).await;

    assert_eq!(
        outcome,
        crate::broker::claims::StartOutcome::Missed(
            crate::broker::claims::StartMiss::NodeNotLinked
        )
    );
    let status: String = sql::query_scalar("SELECT status FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(&db.pool)
        .await
        .expect("the orphan keeps its live row");
    assert_eq!(status, "CLAIMED");
    db.drop().await;
}

/// `test_recover_completed_not_marked` (case 2+3): a RUNNING workflow whose
/// only node COMPLETED ends COMPLETED and stores its result.
#[tokio::test]
async fn recovery_completes_a_workflow_whose_node_completed_and_stores_its_result() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "COMPLETED").result(ok_text(serde_json::json!(10))),
    )
    .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.total(), 1, "{report:?}");
    let row = workflow(&db.pool, workflow_id).await;
    assert_eq!(row.status, "COMPLETED");
    assert!(row.result.is_some(), "{row:?}");
    db.drop().await;
}

/// `test_recover_failed_not_marked` (case 2+3): a RUNNING workflow whose only
/// node FAILED, with no stored workflow error, ends FAILED with the node's
/// error and no result.
#[tokio::test]
async fn recovery_fails_a_workflow_whose_node_failed_with_its_error_and_no_result() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "FAILED").result(err_text("TEST_ERROR")),
    )
    .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.total(), 1, "{report:?}");
    let row = workflow(&db.pool, workflow_id).await;
    assert_eq!(row.status, "FAILED");
    assert_eq!(row.result, None);
    assert_eq!(
        workflow_error_code(&db.pool, workflow_id).await.as_deref(),
        Some("TEST_ERROR")
    );
    db.drop().await;
}

/// `test_recover_failed_recomputes_first_failed_error` (case 2+3): a RUNNING
/// workflow that stores the error of its second failed node is finalized
/// FAILED with the error of its first failed node by index, and no result.
#[tokio::test]
async fn recovery_fails_a_workflow_with_the_error_of_its_first_failed_node() {
    let db = IsolatedDatabase::create().await;
    let later = serde_json::to_string(
        &TaskError::custom("SECOND_ERROR", "Second failure").expect("a custom error code"),
    )
    .expect("encode the stored error");
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running().error(later)).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "FAILED").result(err_text("FIRST_ERROR")),
    )
    .await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 1, "FAILED").result(err_text("SECOND_ERROR")),
    )
    .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.total(), 1, "{report:?}");
    let row = workflow(&db.pool, workflow_id).await;
    assert_eq!(row.status, "FAILED");
    assert_eq!(row.result, None);
    let error = row.error.expect("the workflow stores an error");
    assert!(error.contains("FIRST_ERROR"), "{error}");
    assert!(!error.contains("SECOND_ERROR"), "{error}");
    db.drop().await;
}

/// `test_recover_pending_dep_without_stored_result_injects_the_error`
/// (case 0): a COMPLETED dependency with no stored result gives its
/// `args_from` consumer `RESULT_DESERIALIZATION_ERROR` naming the node, its
/// index, its task and its status, with the dependency index in `data`; the
/// envelope names the source task.
#[tokio::test]
async fn a_dependency_with_no_stored_result_gives_its_consumer_the_missing_result_error() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    let mut source = NodeSeed::task(workflow_id, 0, "COMPLETED");
    source.task_name = "recover_pend_nores_a".to_owned();
    seed_node(&db.pool, &source).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 1, "PENDING")
            .deps(&[0])
            .args_from("input_result", 0),
    )
    .await;

    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.total(), 1, "{report:?}");
    let input = node_task_input(&db.pool, workflow_id, 1).await;
    assert_eq!(
        input["input_result"]["source_task_name"],
        serde_json::json!("recover_pend_nores_a")
    );
    let injected = args_from_inner(&input, "input_result");
    let error = error_of(&injected);
    assert_eq!(code(error).as_deref(), Some("RESULT_DESERIALIZATION_ERROR"));
    assert_eq!(
        error.message.as_deref(),
        Some(
            "Dependency node node_0 (index 0, task recover_pend_nores_a) \
             is COMPLETED with no stored result"
        )
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"dependency_index": 0}))
    );
    db.drop().await;
}

/// One phase-2 recovery pass with no grace, as the reaper runs it. Returns
/// the nodes it advanced.
async fn phase2_pass(pool: &TestPool) -> u64 {
    drive_phase2_recovery_with(
        &crate::broker::PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust),
        &TestChildSpecs::empty(),
        0,
        100,
        25,
    )
    .await
    .expect("the phase-2 pass")
    .applied
}

/// The task of node 0 of `workflow_id` ends FAILED with `WORKER_CRASHED` in
/// phase 1 alone (Python `force_terminal`): the node stays RUNNING and its
/// phase 2 stays owed. The phase-2 record is aged past any grace.
async fn crash_the_task_of_node_0(pool: &TestPool, workflow_id: Uuid) {
    let task_id = node(pool, workflow_id, 0)
        .await
        .task_id
        .expect("node 0 has a task");
    let crashed: TaskResult<serde_json::Value> = TaskResult::Err(TaskError::built_in(
        OperationalCode::WorkerCrashed,
        "Worker died",
    ));
    let _stored = finish_phase1(pool, task_id, &crashed).await;
    assert_eq!(node_status(pool, workflow_id, 0).await, "RUNNING");
    sql::query(
        "UPDATE horsies_workflow_phase2_pending
         SET created_at = NOW() - INTERVAL '1 hour'
         WHERE task_id = $1",
    )
    .bind(task_id)
    .execute(pool)
    .await
    .expect("age the phase-2 record");
}

/// `test_recover_crashed_worker_workflow_task` (case 1.7): a RUNNING node
/// whose task already FAILED with `WORKER_CRASHED` is FAILED by the phase-2
/// pass, and the workflow ends FAILED.
#[tokio::test]
async fn a_crashed_task_of_a_running_node_fails_the_node_and_the_workflow() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = start(
        &db.pool,
        &spec("recover_crash", vec![task_node(0, "recover_crash_a")]),
        &TestChildSpecs::empty(),
    )
    .await;
    crash_the_task_of_node_0(&db.pool, workflow_id).await;

    let applied = phase2_pass(&db.pool).await;

    assert_eq!(applied, 1);
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "FAILED");
    assert_eq!(workflow_status(&db.pool, workflow_id).await, "FAILED");
    db.drop().await;
}

/// `test_recover_crashed_worker_idempotent` (case 1.7): a second phase-2
/// pass after the pass that failed the crashed node advances nothing.
#[tokio::test]
async fn a_second_pass_after_a_crashed_task_advances_nothing() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = start(
        &db.pool,
        &spec(
            "recover_idem_crash",
            vec![task_node(0, "recover_idem_crash_a")],
        ),
        &TestChildSpecs::empty(),
    )
    .await;
    crash_the_task_of_node_0(&db.pool, workflow_id).await;

    let first = phase2_pass(&db.pool).await;
    let second = phase2_pass(&db.pool).await;

    assert_eq!(first, 1);
    assert_eq!(second, 0);
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "FAILED");
    db.drop().await;
}

/// `test_recover_crashed_worker_dependent_propagation` (case 1.7): after the
/// phase-2 pass fails the crashed node, its dependent is SKIPPED.
#[tokio::test]
async fn a_crashed_task_fails_its_node_and_skips_the_dependent() {
    let db = IsolatedDatabase::create().await;
    let mut dependent = task_node(1, "recover_dep_b");
    dependent.dependencies = vec![0];
    let workflow_id = start(
        &db.pool,
        &spec(
            "recover_dep",
            vec![task_node(0, "recover_dep_a"), dependent],
        ),
        &TestChildSpecs::empty(),
    )
    .await;
    crash_the_task_of_node_0(&db.pool, workflow_id).await;

    let applied = phase2_pass(&db.pool).await;

    assert_eq!(applied, 1);
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "FAILED");
    assert_eq!(node_status(&db.pool, workflow_id, 1).await, "SKIPPED");
    db.drop().await;
}

// ---------------------------------------------------------------------------
// Case 5: a RUNNING node of an ended workflow
// ---------------------------------------------------------------------------

/// The terminal time and the kind of a task's history row.
async fn history_end(pool: &TestPool, task_id: Uuid) -> (chrono::DateTime<chrono::Utc>, String) {
    sql::query_as(
        "SELECT terminal_at, terminalization_kind FROM horsies_task_history WHERE task_id = $1",
    )
    .bind(task_id)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|error| panic!("read the history row of task {task_id}: {error}"))
}

/// The status of a task's live row, `None` when it has none.
async fn live_status(pool: &TestPool, task_id: Uuid) -> Option<String> {
    sql::query_scalar("SELECT status FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_optional(pool)
        .await
        .expect("read the live row")
}

/// Case 5 of one node through the core step.
async fn settle(
    pool: &TestPool,
    workflow_id: Uuid,
    task_index: i32,
) -> Result<EndedNodeSettle, crate::workflow_engine::error::WorkflowError> {
    settle_ended_node(
        &crate::broker::PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust),
        workflow_id,
        task_index,
    )
    .await
}

/// How the workflow of a draining node ended.
#[derive(Debug, Clone, Copy)]
enum DrainEnd {
    /// `cancel()` through the handle: CANCELLED.
    Cancel,
    /// `pause()` through the handle (a RUNNING task is not abandoned), then
    /// the expiry of the paused workflow with age 0: EXPIRED.
    PauseThenExpiry,
}

/// Ends `workflow_id`, whose node 0 runs, as `end` says; the node stays
/// RUNNING and its task live.
async fn end_while_draining(pool: &TestPool, workflow_id: Uuid, end: DrainEnd) {
    let status = match end {
        DrainEnd::Cancel => {
            assert!(handle(pool, workflow_id).cancel().await.expect("cancel()"));
            "CANCELLED"
        }
        DrainEnd::PauseThenExpiry => {
            assert!(handle(pool, workflow_id).pause().await.expect("pause()"));
            assert_eq!(workflow_status(pool, workflow_id).await, "PAUSED");
            // The core builds this error (`OutcomeCode::WorkflowExpired`); the SQL error helper's
            // closed set holds only the codes the engine builds in SQL.
            let expiry_error = serde_json::to_string(&TaskError {
                exception: None,
                error_code: crate::core::OutcomeCode::WorkflowExpired.into(),
                data: None,
                message: Some("expired by the test".to_owned()),
                kind: crate::core::TaskErrorKind::Plain,
            })
            .expect("encode the expiry error");
            let expired: String =
                sql::query_scalar("SELECT outcome FROM horsies_workflow_expire_paused($1, 0, $2)")
                    .bind(workflow_id)
                    .bind(expiry_error)
                    .fetch_one(pool)
                    .await
                    .expect("expire the paused workflow");
            assert_eq!(expired, "EXPIRED");
            "EXPIRED"
        }
    };
    assert_eq!(workflow_status(pool, workflow_id).await, status);
    assert_eq!(node_status(pool, workflow_id, 0).await, "RUNNING");
}

/// A draining node whose task is retried and then claimed again: a
/// one-node workflow starts; its attempt starts (node RUNNING); the workflow
/// is cancelled (the node stays RUNNING, its task live); the attempt fails
/// and the retry policy retries it (task PENDING); a worker claims the
/// retry. Returns the workflow, the task and the claim generation of the
/// second claim.
async fn claimed_retry_of_a_draining_node(
    pool: &TestPool,
    name: &str,
) -> (Uuid, Uuid, chrono::DateTime<chrono::Utc>) {
    claimed_retry_of_a_draining_node_ended_by(pool, name, DrainEnd::Cancel).await
}

/// [`claimed_retry_of_a_draining_node`] with the workflow ended as `end`
/// says.
async fn claimed_retry_of_a_draining_node_ended_by(
    pool: &TestPool,
    name: &str,
    end: DrainEnd,
) -> (Uuid, Uuid, chrono::DateTime<chrono::Utc>) {
    let workflow_id = start(
        pool,
        &spec(name, vec![task_node(0, &format!("{name}_a"))]),
        &TestChildSpecs::empty(),
    )
    .await;
    let running = run_node_task(pool, workflow_id, 0).await;
    end_while_draining(pool, workflow_id, end).await;

    let broker = broker(pool);
    let retried = persist_failed_attempt(
        &broker,
        &FinishFailedAttempt {
            task_id: running.task_id,
            fence: OwnedClaim {
                worker_id: WORKER.to_owned(),
                claimed_at: running.claimed_at,
            },
            retry: RetryRequest::RetryAfter {
                expected_retry_count: 0,
                delay_seconds: 0.0,
                placement: RetryPlacement::SameClass,
            },
            result_json: err_text("BOOM"),
            error_code: Some("BOOM".to_owned()),
            failed_reason: None,
            attempt: AttemptFailure {
                kind: AttemptFailureKind::Failed,
                error_message: Some("boom".to_owned()),
                failed_reason: None,
            },
            placement: crate::core::lifecycle::AttemptPlacement::NotObserved,
        },
        AttemptLog::FIRST_UNTRACED,
        true,
        crate::worker::execution::test_end_write_deadline(&broker),
    )
    .await
    .expect("the failed attempt is written");
    assert!(
        matches!(retried, FinalizeOutcome::Retried { .. }),
        "the failed attempt of task {} is not retried",
        running.task_id
    );
    assert_eq!(
        live_status(pool, running.task_id).await.as_deref(),
        Some("PENDING")
    );
    assert_eq!(node_status(pool, workflow_id, 0).await, "RUNNING");

    let claimed = claim_once(pool, &claim_pass(&running.queue_name, 1)).await;
    let [claim] = claimed.as_slice() else {
        panic!("one claim of the retry, got {claimed:?}");
    };
    assert_eq!(claim.id, running.task_id);
    (workflow_id, running.task_id, claim.claimed_at)
}

/// The node of `workflow_id` at index 0 is SKIPPED with the terminal time of
/// its cancelled task as `completed_at`, after one global pass that counts
/// it in case 5.
async fn assert_one_pass_skips_the_draining_node(
    pool: &TestPool,
    workflow_id: Uuid,
    task_id: Uuid,
    kind: &str,
) {
    let (terminal_at, stored_kind) = history_end(pool, task_id).await;
    assert_eq!(stored_kind, kind);
    assert_eq!(node_status(pool, workflow_id, 0).await, "RUNNING");

    let report = pass(pool, &TestChildSpecs::empty()).await;

    assert_eq!(report.case5_ended_workflow_node_settled, 1, "{report:?}");
    assert_eq!(report.metrics.case5.rows_selected, 1, "{report:?}");
    assert_eq!(report.errors, 0, "{report:?}");
    let row = node(pool, workflow_id, 0).await;
    assert_eq!(row.status, "SKIPPED");
    assert_eq!(row.completed_at, Some(terminal_at));
}

/// The draining hole, claim-time path: the claim-time check cancels the
/// retry of a draining node (`WORKFLOW_CANCEL_CLAIM_BATCH`) and skips only a
/// PENDING, READY or ENQUEUED node, so the RUNNING node stays RUNNING. One
/// global pass writes it SKIPPED at the task's terminal time.
#[tokio::test]
async fn a_draining_node_whose_retry_the_claim_check_cancels_is_skipped_by_one_pass() {
    let db = IsolatedDatabase::create().await;
    let (workflow_id, task_id, claimed_at) =
        claimed_retry_of_a_draining_node(&db.pool, "drain_claim_check").await;

    let blocked = broker(&db.pool)
        .filter_non_runnable_workflow_tasks(&[(task_id, claimed_at)], WORKER)
        .await
        .expect("the claim-time check");

    assert_eq!(blocked, vec![task_id]);
    assert_eq!(live_status(&db.pool, task_id).await, None);
    assert_one_pass_skips_the_draining_node(
        &db.pool,
        workflow_id,
        task_id,
        "WORKFLOW_CANCEL_CLAIM_BATCH",
    )
    .await;
    db.drop().await;
}

/// The draining hole, stop-before-start path: the stop of the claimed retry
/// before its start cancels it (`WORKFLOW_CANCEL_CLAIM`) and skips only an
/// ENQUEUED or READY node. One global pass writes the RUNNING node SKIPPED at
/// the task's terminal time.
#[tokio::test]
async fn a_draining_node_whose_retry_the_stop_before_start_cancels_is_skipped_by_one_pass() {
    let db = IsolatedDatabase::create().await;
    let (workflow_id, task_id, claimed_at) =
        claimed_retry_of_a_draining_node(&db.pool, "drain_stop_before_start").await;

    let stopped = broker(&db.pool)
        .stop_workflow_task_before_start(
            task_id,
            &OwnedClaim {
                worker_id: WORKER.to_owned(),
                claimed_at,
            },
            OrphanSelfHeal::On,
            crate::db::WorkDeadline::start_attempt(),
        )
        .await
        .expect("the stop before start");

    assert_eq!(stopped, StopBeforeStart::Cancelled(StopMove::Applied));
    assert_eq!(live_status(&db.pool, task_id).await, None);
    assert_one_pass_skips_the_draining_node(
        &db.pool,
        workflow_id,
        task_id,
        "WORKFLOW_CANCEL_CLAIM",
    )
    .await;
    db.drop().await;
}

/// A second call on a settled node answers `Stale` and writes nothing.
#[tokio::test]
async fn a_second_settle_of_a_settled_node_is_stale() {
    let db = IsolatedDatabase::create().await;
    let (workflow_id, task_id, claimed_at) =
        claimed_retry_of_a_draining_node(&db.pool, "drain_settle_twice").await;
    let _blocked = broker(&db.pool)
        .filter_non_runnable_workflow_tasks(&[(task_id, claimed_at)], WORKER)
        .await
        .expect("the claim-time check");

    let first = settle(&db.pool, workflow_id, 0).await.expect("the settle");
    let settled = node(&db.pool, workflow_id, 0).await;
    let second = settle(&db.pool, workflow_id, 0)
        .await
        .expect("the second settle");

    assert_eq!(first, EndedNodeSettle::SkippedTaskCancelled);
    assert_eq!(second, EndedNodeSettle::Stale);
    let after = node(&db.pool, workflow_id, 0).await;
    assert_eq!(after.status, "SKIPPED");
    assert_eq!(after.completed_at, settled.completed_at);
    db.drop().await;
}

/// A RUNNING node of an EXPIRED workflow whose task has no live row, no
/// phase-2 record and no history row (past its retention) is SKIPPED at the
/// statement time.
#[tokio::test]
async fn a_node_whose_task_record_is_gone_is_skipped_at_the_statement_time() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running().status("EXPIRED")).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "RUNNING").task_id(Uuid::new_v4()),
    )
    .await;
    let before: chrono::DateTime<chrono::Utc> = sql::query_scalar("SELECT now()")
        .fetch_one(&db.pool)
        .await
        .expect("read the database clock");

    let answer = settle(&db.pool, workflow_id, 0).await.expect("the settle");

    assert_eq!(answer, EndedNodeSettle::SkippedTaskRecordAbsent);
    let row = node(&db.pool, workflow_id, 0).await;
    assert_eq!(row.status, "SKIPPED");
    let completed_at = row.completed_at.expect("the settle sets completed_at");
    assert!(completed_at >= before, "{completed_at} < {before}");
    db.drop().await;
}

/// A draining node whose task is live is not written: the answer is
/// `TaskLive`, and the pass does not select it.
#[tokio::test]
async fn a_draining_node_with_a_live_task_is_not_written() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = start(
        &db.pool,
        &spec("drain_live", vec![task_node(0, "drain_live_a")]),
        &TestChildSpecs::empty(),
    )
    .await;
    let _running = run_node_task(&db.pool, workflow_id, 0).await;
    assert!(handle(&db.pool, workflow_id)
        .cancel()
        .await
        .expect("cancel()"));

    let answer = settle(&db.pool, workflow_id, 0).await.expect("the settle");
    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(answer, EndedNodeSettle::TaskLive);
    assert_eq!(report.metrics.case5.rows_selected, 0, "{report:?}");
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "RUNNING");
    db.drop().await;
}

/// A draining node whose task ended with a phase-2 record is not written:
/// the answer is `PhaseTwoOwed`, the pass does not select it, and phase-2
/// recovery writes the node FAILED.
#[tokio::test]
async fn a_draining_node_with_a_phase_two_record_is_left_to_phase_two() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = start(
        &db.pool,
        &spec("drain_phase2", vec![task_node(0, "drain_phase2_a")]),
        &TestChildSpecs::empty(),
    )
    .await;
    let _running = run_node_task(&db.pool, workflow_id, 0).await;
    assert!(handle(&db.pool, workflow_id)
        .cancel()
        .await
        .expect("cancel()"));
    crash_the_task_of_node_0(&db.pool, workflow_id).await;

    let answer = settle(&db.pool, workflow_id, 0).await.expect("the settle");
    let report = pass(&db.pool, &TestChildSpecs::empty()).await;
    assert_eq!(answer, EndedNodeSettle::PhaseTwoOwed);
    assert_eq!(report.metrics.case5.rows_selected, 0, "{report:?}");
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "RUNNING");

    // The workflow has ended, so phase-2 recovery counts the write as superseded, not applied.
    let _applied = phase2_pass(&db.pool).await;

    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "FAILED");
    db.drop().await;
}

/// A node of a workflow that is not CANCELLED or EXPIRED is not written.
#[tokio::test]
async fn a_node_of_a_running_workflow_is_not_written() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running()).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(workflow_id, 0, "RUNNING").task_id(Uuid::new_v4()),
    )
    .await;

    let answer = settle(&db.pool, workflow_id, 0).await.expect("the settle");

    assert_eq!(answer, EndedNodeSettle::NotEnded);
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "RUNNING");
    db.drop().await;
}

/// An absent workflow, and an absent node of an ended workflow, answer
/// `NotFound`.
#[tokio::test]
async fn an_absent_workflow_or_node_is_not_found() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running().status("CANCELLED")).await;

    let no_workflow = settle(&db.pool, Uuid::new_v4(), 0)
        .await
        .expect("the settle");
    let no_node = settle(&db.pool, workflow_id, 0).await.expect("the settle");

    assert_eq!(no_workflow, EndedNodeSettle::NotFound);
    assert_eq!(no_node, EndedNodeSettle::NotFound);
    db.drop().await;
}

/// A NULL argument is refused with `invalid_parameter_value` (22023).
#[tokio::test]
async fn a_null_argument_is_refused() {
    let db = IsolatedDatabase::create().await;

    let refused = sql::query("SELECT * FROM horsies_workflow_settle_ended_node(NULL, 0)")
        .execute(&db.pool)
        .await
        .expect_err("a NULL workflow id is refused");

    assert_eq!(refused.sqlstate(), Some("22023"), "{refused}");
    db.drop().await;
}

/// A RUNNING node of a CANCELLED workflow whose task ended with a kind that
/// writes the node (here `COMPLETE_LOCKED`), with no phase-2 record, is an
/// impossible state: the step raises `data_corrupted` naming the workflow,
/// the node, the task and the kind, and writes nothing. The pass logs the
/// candidate, counts it in the errors of the case, does not count it toward
/// the recovery limit, and goes on.
#[tokio::test]
async fn a_node_whose_task_ended_with_a_non_cancel_kind_raises_and_the_pass_goes_on() {
    let db = IsolatedDatabase::create().await;
    let workflow_id = start(
        &db.pool,
        &spec("drain_impossible", vec![task_node(0, "drain_impossible_a")]),
        &TestChildSpecs::empty(),
    )
    .await;
    let running = run_node_task(&db.pool, workflow_id, 0).await;
    assert!(handle(&db.pool, workflow_id)
        .cancel()
        .await
        .expect("cancel()"));
    let _stored = finish_phase1(&db.pool, running.task_id, &ok(serde_json::json!(1))).await;
    sql::query("DELETE FROM horsies_workflow_phase2_pending WHERE task_id = $1")
        .bind(running.task_id)
        .execute(&db.pool)
        .await
        .expect("remove the phase-2 record");
    let other = seed_workflow(&db.pool, &WorkflowSeed::running().status("CANCELLED")).await;
    seed_node(
        &db.pool,
        &NodeSeed::task(other, 0, "RUNNING").task_id(Uuid::new_v4()),
    )
    .await;

    let raised = settle(&db.pool, workflow_id, 0).await;
    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    match raised {
        Err(crate::workflow_engine::error::WorkflowError::Broker(
            crate::broker::BrokerError::Statement(crate::db::StatementFailure::StatementRefused {
                cause,
                ..
            }),
        )) => {
            let error = cause.server_error();
            assert_eq!(error.code().code(), "XX001", "{error}");
            for fragment in [
                workflow_id.to_string(),
                running.task_id.to_string(),
                "COMPLETE_LOCKED".to_owned(),
            ] {
                assert!(error.message().contains(&fragment), "{error}");
            }
        }
        other => panic!("the settle raises data_corrupted, got {other:?}"),
    }
    assert_eq!(report.metrics.case5.rows_selected, 2, "{report:?}");
    assert_eq!(report.metrics.case5.errors, 1, "{report:?}");
    assert_eq!(report.metrics.case5.failures_counted, 0, "{report:?}");
    assert_eq!(report.case5_ended_workflow_node_settled, 1, "{report:?}");
    assert_eq!(report.errors, 1, "{report:?}");
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "RUNNING");
    assert_eq!(node_status(&db.pool, other, 0).await, "SKIPPED");
    let counted: i64 = sql::query_scalar("SELECT count(*) FROM horsies_workflow_recovery_failures")
        .fetch_one(&db.pool)
        .await
        .expect("count the recovery failures");
    assert_eq!(counted, 0);
    db.drop().await;
}

/// With more candidates than the row cap, one pass settles at most the cap;
/// the next pass settles the rest.
#[tokio::test]
async fn one_pass_settles_at_most_the_row_cap() {
    const CAP: i64 = 2;
    let db = IsolatedDatabase::create().await;
    let workflow_id = seed_workflow(&db.pool, &WorkflowSeed::running().status("CANCELLED")).await;
    for task_index in 0..=2 {
        seed_node(
            &db.pool,
            &NodeSeed::task(workflow_id, task_index, "RUNNING").task_id(Uuid::new_v4()),
        )
        .await;
    }
    let broker =
        crate::broker::PostgresBroker::from_test_url(db.pool.url(), crate::ClientFamily::Rust);

    let first = settle_ended_nodes_with_cap(&broker, CAP)
        .await
        .expect("the first capped pass");
    let second = settle_ended_nodes_with_cap(&broker, CAP)
        .await
        .expect("the second capped pass");

    assert_eq!(first.case5_ended_workflow_node_settled, 2, "{first:?}");
    assert_eq!(first.metrics.case5.rows_selected, 2, "{first:?}");
    assert_eq!(second.case5_ended_workflow_node_settled, 1, "{second:?}");
    for task_index in 0..=2 {
        assert_eq!(
            node_status(&db.pool, workflow_id, task_index).await,
            "SKIPPED"
        );
    }
    db.drop().await;
}

/// The sub-workflow hole: a cancel ends the child workflow of a RUNNING
/// sub-workflow node (CANCELLED) and leaves the parent node RUNNING, and the
/// parent advance of case 1.6 selects RUNNING parents only, so a pass with no
/// case 5 leaves it RUNNING. Case 5 writes it SKIPPED at the child's
/// completion time.
#[tokio::test]
async fn a_running_sub_workflow_node_of_a_cancelled_parent_is_skipped_by_one_pass() {
    let db = IsolatedDatabase::create().await;
    let child = recovery_child();
    let child_specs = child_specs_of(std::slice::from_ref(&child));
    let mut parent = spec("drain_sub", vec![sub_workflow_node(0, &child)]);
    parent.output_index = Some(0);
    let workflow_id = start(&db.pool, &parent, &child_specs).await;
    let child_id = child_of(&db.pool, workflow_id, 0).await;
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "RUNNING");

    assert!(handle(&db.pool, workflow_id)
        .cancel()
        .await
        .expect("cancel()"));
    assert_eq!(workflow_status(&db.pool, child_id).await, "CANCELLED");
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "RUNNING");
    let child_completed_at = workflow(&db.pool, child_id).await.completed_at;

    let report = pass(&db.pool, &child_specs).await;

    assert_eq!(report.case5_ended_workflow_node_settled, 1, "{report:?}");
    assert_eq!(report.case1_6_subworkflow_completed, 0, "{report:?}");
    let row = node(&db.pool, workflow_id, 0).await;
    assert_eq!(row.status, "SKIPPED");
    assert_eq!(row.completed_at, child_completed_at);
    assert_eq!(
        settle(&db.pool, workflow_id, 0).await.expect("the settle"),
        EndedNodeSettle::Stale
    );
    db.drop().await;
}

/// A RUNNING sub-workflow node of an EXPIRED parent whose child is not
/// terminal (PAUSED: the expiry of a paused parent does not end its child) is
/// not written.
#[tokio::test]
async fn a_sub_workflow_node_whose_child_is_live_is_not_written() {
    let db = IsolatedDatabase::create().await;
    let parent = seed_workflow(&db.pool, &WorkflowSeed::running().status("EXPIRED")).await;
    let child = seed_workflow(
        &db.pool,
        &WorkflowSeed::child(ParentLink::of_root(parent, 0)).status("PAUSED"),
    )
    .await;
    seed_node(
        &db.pool,
        &NodeSeed::sub_workflow(
            parent,
            0,
            "RUNNING",
            "tests.port.recovery_child.v1",
            Some(child),
        ),
    )
    .await;

    let answer = settle(&db.pool, parent, 0).await.expect("the settle");
    let report = pass(&db.pool, &TestChildSpecs::empty()).await;

    assert_eq!(answer, EndedNodeSettle::ChildLive);
    assert_eq!(report.metrics.case5.rows_selected, 0, "{report:?}");
    assert_eq!(node_status(&db.pool, parent, 0).await, "RUNNING");
    db.drop().await;
}

// ---------------------------------------------------------------------------
// Case 5: a sub-workflow node whose child COMPLETED or FAILED
// ---------------------------------------------------------------------------

/// How the child of a result case ended.
#[derive(Debug, Clone, Copy)]
enum EndedChild {
    /// COMPLETED with a value result: the node goes COMPLETED.
    Completed,
    /// FAILED with a stored error: the node goes FAILED with
    /// `SUB_WORKFLOW_FAILED`.
    Failed,
}

impl EndedChild {
    const ALL: [EndedChild; 2] = [EndedChild::Completed, EndedChild::Failed];

    /// The child seed, linked at index 0 of `parent`.
    fn seed(self, parent: Uuid) -> WorkflowSeed {
        let child = WorkflowSeed::child(ParentLink::of_root(parent, 0));
        match self {
            EndedChild::Completed => child
                .status("COMPLETED")
                .result(ok_text(serde_json::json!({"value": 7}))),
            EndedChild::Failed => child.status("FAILED").error(
                serde_json::to_string(
                    &TaskError::custom("CHILD_BROKE", "the child failed")
                        .expect("a custom error code"),
                )
                .expect("encode the child error"),
            ),
        }
    }

    /// The status of the parent node after the child's result is applied.
    fn node_status(self) -> &'static str {
        match self {
            EndedChild::Completed => "COMPLETED",
            EndedChild::Failed => "FAILED",
        }
    }
}

/// A RUNNING parent with one RUNNING sub-workflow node linked to a child
/// that ended as `ended` says, with no parent advance; then `cancel()` of
/// the parent, which leaves the node RUNNING (draining) and the terminal
/// child as it is. Returns the parent and the child.
async fn cancelled_parent_of_an_ended_child(pool: &TestPool, ended: EndedChild) -> (Uuid, Uuid) {
    let parent = seed_workflow(pool, &WorkflowSeed::running()).await;
    let child = ended.seed(parent);
    let child_status = child.status;
    let child_id = seed_workflow(pool, &child).await;
    seed_node(
        pool,
        &NodeSeed::sub_workflow(
            parent,
            0,
            "RUNNING",
            "tests.port.recovery_child.v1",
            Some(child_id),
        ),
    )
    .await;
    assert!(handle(pool, parent).cancel().await.expect("cancel()"));
    assert_eq!(workflow_status(pool, parent).await, "CANCELLED");
    assert_eq!(workflow_status(pool, child_id).await, child_status);
    assert_eq!(node_status(pool, parent, 0).await, "RUNNING");
    (parent, child_id)
}

/// What `horsies_workflow_child_node_result` gives for `child_id`: the node
/// status, result and summary that the parent advance writes.
async fn child_node_answer(
    pool: &TestPool,
    child_id: Uuid,
) -> (String, Option<String>, Option<String>) {
    sql::query_as(
        "SELECT node_status, node_result, summary FROM horsies_workflow_child_node_result($1)",
    )
    .bind(child_id)
    .fetch_one(pool)
    .await
    .expect("read the child node answer")
}

/// The status, result and summary of node 0 of `workflow_id`.
async fn node_answer(
    pool: &TestPool,
    workflow_id: Uuid,
) -> (String, Option<String>, Option<String>) {
    let row = node(pool, workflow_id, 0).await;
    (row.status, row.result, row.sub_workflow_summary)
}

/// A child that COMPLETED or FAILED before the cancel of its parent, whose
/// parent advance did not run: one pass gives the RUNNING node the row that
/// the parent advance writes (COMPLETED with the child's result, or FAILED
/// with `SUB_WORKFLOW_FAILED`), at the child's completion time. The parent
/// stays CANCELLED with its completion time: no failure policy, no
/// promotion.
#[tokio::test]
async fn a_sub_workflow_node_whose_child_ended_before_the_cancel_gets_the_child_result() {
    let db = IsolatedDatabase::create().await;
    for ended in EndedChild::ALL {
        let (parent, child_id) = cancelled_parent_of_an_ended_child(&db.pool, ended).await;
        let parent_before = workflow(&db.pool, parent).await;
        let child_completed_at = workflow(&db.pool, child_id).await.completed_at;

        let report = pass(&db.pool, &TestChildSpecs::empty()).await;

        assert_eq!(
            report.case5_ended_workflow_node_settled, 1,
            "{ended:?}: {report:?}"
        );
        assert_eq!(report.errors, 0, "{ended:?}: {report:?}");
        let (status, result, summary) = node_answer(&db.pool, parent).await;
        assert_eq!(status, ended.node_status(), "{ended:?}");
        assert_eq!(
            (status, result, summary),
            child_node_answer(&db.pool, child_id).await,
            "{ended:?}"
        );
        assert_eq!(
            node(&db.pool, parent, 0).await.completed_at,
            child_completed_at,
            "{ended:?}"
        );
        let parent_after = workflow(&db.pool, parent).await;
        assert_eq!(
            (
                parent_after.status,
                parent_after.error,
                parent_after.completed_at
            ),
            (
                parent_before.status,
                parent_before.error,
                parent_before.completed_at
            ),
            "{ended:?}"
        );
        assert_eq!(
            settle(&db.pool, parent, 0).await.expect("the settle"),
            EndedNodeSettle::Stale
        );
    }
    db.drop().await;
}

/// The two writers of a RUNNING sub-workflow node of a cancelled parent
/// whose child COMPLETED or FAILED give one row: the parent advance that
/// runs after the cancel (`horsies_workflow_child_finish`) and the settle of
/// case 5 (`CHILD_RESULT_APPLIED`) both write the status, result and summary
/// of `horsies_workflow_child_node_result`.
#[tokio::test]
async fn the_parent_advance_and_the_settle_give_one_row_for_a_cancelled_parent() {
    let db = IsolatedDatabase::create().await;
    for ended in EndedChild::ALL {
        let (advanced_parent, advanced_child) =
            cancelled_parent_of_an_ended_child(&db.pool, ended).await;
        let (settled_parent, settled_child) =
            cancelled_parent_of_an_ended_child(&db.pool, ended).await;

        advance_parent_of(&db.pool, advanced_child, &TestChildSpecs::empty()).await;
        let answer = settle(&db.pool, settled_parent, 0)
            .await
            .expect("the settle");

        assert_eq!(answer, EndedNodeSettle::ChildResultApplied, "{ended:?}");
        assert_eq!(
            node_answer(&db.pool, advanced_parent).await,
            child_node_answer(&db.pool, advanced_child).await,
            "{ended:?}: the parent advance"
        );
        assert_eq!(
            node_answer(&db.pool, settled_parent).await,
            child_node_answer(&db.pool, settled_child).await,
            "{ended:?}: the settle"
        );
        assert_eq!(
            workflow_status(&db.pool, advanced_parent).await,
            "CANCELLED"
        );
        assert_eq!(workflow_status(&db.pool, settled_parent).await, "CANCELLED");
    }
    db.drop().await;
}

// ---------------------------------------------------------------------------
// A retry of a draining node of an EXPIRED workflow
// ---------------------------------------------------------------------------

/// The claim-time check blocks the claimed retry of a draining node of an
/// EXPIRED workflow: the task is cancelled (`WORKFLOW_CANCEL_CLAIM_BATCH`)
/// and is not dispatched, and one pass writes the RUNNING node SKIPPED at the
/// task's terminal time.
#[tokio::test]
async fn a_retry_of_a_draining_node_of_an_expired_workflow_is_blocked_at_the_claim() {
    let db = IsolatedDatabase::create().await;
    let (workflow_id, task_id, claimed_at) = claimed_retry_of_a_draining_node_ended_by(
        &db.pool,
        "drain_expired_claim_check",
        DrainEnd::PauseThenExpiry,
    )
    .await;

    let blocked = broker(&db.pool)
        .filter_non_runnable_workflow_tasks(&[(task_id, claimed_at)], WORKER)
        .await
        .expect("the claim-time check");

    assert_eq!(blocked, vec![task_id]);
    assert_eq!(live_status(&db.pool, task_id).await, None);
    assert_one_pass_skips_the_draining_node(
        &db.pool,
        workflow_id,
        task_id,
        "WORKFLOW_CANCEL_CLAIM_BATCH",
    )
    .await;
    db.drop().await;
}

/// The stop before start cancels the claimed retry of a draining node of an
/// EXPIRED workflow (`WORKFLOW_CANCEL_CLAIM`), and one pass writes the
/// RUNNING node SKIPPED at the task's terminal time.
#[tokio::test]
async fn a_retry_of_a_draining_node_of_an_expired_workflow_is_cancelled_before_its_start() {
    let db = IsolatedDatabase::create().await;
    let (workflow_id, task_id, claimed_at) = claimed_retry_of_a_draining_node_ended_by(
        &db.pool,
        "drain_expired_stop_before_start",
        DrainEnd::PauseThenExpiry,
    )
    .await;

    let stopped = broker(&db.pool)
        .stop_workflow_task_before_start(
            task_id,
            &OwnedClaim {
                worker_id: WORKER.to_owned(),
                claimed_at,
            },
            OrphanSelfHeal::On,
            crate::db::WorkDeadline::start_attempt(),
        )
        .await
        .expect("the stop before start");

    assert_eq!(stopped, StopBeforeStart::Cancelled(StopMove::Applied));
    assert_eq!(live_status(&db.pool, task_id).await, None);
    assert_one_pass_skips_the_draining_node(
        &db.pool,
        workflow_id,
        task_id,
        "WORKFLOW_CANCEL_CLAIM",
    )
    .await;
    db.drop().await;
}

/// The start of a claimed task of an EXPIRED workflow misses with
/// `WORKFLOW_EXPIRED` and writes nothing: the task stays CLAIMED and the
/// node RUNNING.
#[tokio::test]
async fn the_start_of_a_task_of_an_expired_workflow_misses() {
    let db = IsolatedDatabase::create().await;
    let (workflow_id, task_id, claimed_at) = claimed_retry_of_a_draining_node_ended_by(
        &db.pool,
        "drain_expired_start",
        DrainEnd::PauseThenExpiry,
    )
    .await;
    let core = crate::broker::pools::core_pool_for_test_url(db.pool.url());

    let started = crate::broker::claims::start_attempt(
        &core,
        crate::broker::core_rows::StatementLog::Off,
        &crate::broker::claims::StartAttempt {
            task_id,
            fence: OwnedClaim {
                worker_id: WORKER.to_owned(),
                claimed_at,
            },
            worker_pid: 4242,
            worker_hostname: "expired-host".to_owned(),
            worker_process_name: "expired-process".to_owned(),
        },
        crate::db::WorkDeadline::start_attempt(),
    )
    .await
    .expect("the start");
    core.close();

    assert_eq!(
        started,
        crate::broker::claims::StartOutcome::Missed(
            crate::broker::claims::StartMiss::WorkflowExpired
        )
    );
    assert_eq!(
        live_status(&db.pool, task_id).await.as_deref(),
        Some("CLAIMED")
    );
    assert_eq!(node_status(&db.pool, workflow_id, 0).await, "RUNNING");
    db.drop().await;
}
