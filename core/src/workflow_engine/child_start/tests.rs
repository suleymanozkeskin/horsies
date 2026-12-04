//! Tests of the owed child start.
//!
//! - The host build (pure): the kind that each owed child start passes.
//! - Each step that can owe a child start commits the child with the step
//!   (database, needs `0005_workflow_functions.sql`): phase 2 in the
//!   transaction form, the parent advance, the start with a failed-node
//!   record, and the resume. Each checks the parent node RUNNING with its
//!   `sub_workflow_id` and the child rows present.
//! - The room of one unit (pure), and the owed child starts past one unit
//!   (database, needs migration 1032): each unit commits before the next
//!   builds, slow builds past one unit's bound, a failed unit after the
//!   commit and the recovery that follows, the answers of a deferred chunk
//!   (STALE, NOT_RUNNING, NOT_FOUND, a chunk taken in part), the bound of a
//!   drive, the time budget of a drive in recovery (a drive alone, phase-2
//!   recovery, workflow recovery case 1.6), the deferral function, and the
//!   fence of a drive in a fenced pass.

use std::collections::HashMap;
use std::sync::Arc;

use super::*;
use crate::broker::workflow_start::ClientStartOutcome;
use crate::broker::PostgresBroker;
use crate::core::lifecycle::TerminalizationOutcome;
use crate::core::workflow::node::{
    ActionDeclaration, FailedDependencyTolerance, JoinType, NodeAction, SubWorkflowParameters,
};
use crate::core::{AnyNode, OnError, TaskResult, WorkflowSpec};
use crate::db::CheckoutClass;
use crate::test_support::child_specs::{TestBuildRefused, TestChildBuild, TestChildSpecs};
use crate::test_support::sql::{self, TestPool};
use crate::test_support::terminal_writes;
use crate::worker::recovery::fence::{AdmitFirstUnits, Fenced, Unfenced};
use crate::workflow_engine::child_spec::{
    ChildSpecFuture, ChildSpecRequest, ChildSpecSource, ChildSpecUnavailable,
};
use crate::workflow_engine::lifecycle::{pause_workflow, resume_client_workflow};
use crate::workflow_engine::phase2_recovery::{
    drive_phase2_recovery_under, drive_phase2_recovery_with,
};
use crate::workflow_engine::recovery::{
    recover_stuck_workflows_observed_with, recover_workflow_tree, GLOBAL_SCAN_ROW_CAP,
};
use crate::workflow_engine::start_statement::{merged_child_input, NodeInput};
use crate::workflow_engine::steps::{
    advance_parents, node_finish_in_transaction, start_deferred_child_starts, ChildStartSource,
    DeferredChildStartsOutcome, DriveBudget, LeftReadyCause, NodeFinishDisposition, ParentAdvance,
    MAX_DEFERRED_CHILD_START_UNITS,
};

const CHILD_KEY: &str = "tests.child_start.child.v1";
const CHILD_NAME: &str = "child_start_child";
/// The name of the parent workflow that [`seed_workflow`] writes.
const PARENT_NAME: &str = "child_start_parent";
const WORKER: &str = "child-start-worker";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// The host build of `owed`. The test source answers when its future is
/// made, so the future ends on its first poll.
fn host_build(
    owed: &OwedChildStart,
    build: &dyn ChildSpecSource,
) -> Result<ChildStartKind, WorkflowError> {
    futures::executor::block_on(child_start_kind(owed, build))
}

/// The request that the host build of `owed` makes for a child at depth
/// `parent_depth + 1`.
fn request_of(owed: &OwedChildStart) -> ChildSpecRequest {
    ChildSpecRequest {
        parent_workflow_id: owed.workflow_id,
        parent_workflow_name: owed.workflow_name.clone(),
        task_index: owed.task_index,
        child_depth: owed.parent_depth + 1,
        definition_key: owed.sub_definition_key.clone(),
        params: owed.sub_workflow_params,
        node_input: owed.node_input.clone(),
        args_from: owed.args_from.clone(),
        sources: owed.sources.clone(),
    }
}

/// The child under [`CHILD_KEY`]: one task node on the `default` queue,
/// which is its output.
fn child_spec() -> WorkflowSpec {
    WorkflowSpec {
        name: CHILD_NAME.to_owned(),
        definition_key: Some(CHILD_KEY.to_owned()),
        tasks: vec![AnyNode {
            task_name: "child_start_task".to_owned(),
            input_json: "{}".to_owned(),
            dependencies: Vec::new(),
            args_from: HashMap::new(),
            workflow_context_from: None,
            queue: Some("default".to_owned()),
            priority: Some(100),
            allow_failed_dependencies: FailedDependencyTolerance::None,
            join: JoinType::All,
            min_success: None,
            good_until: None,
            index: 0,
            node_id: Some(format!("{CHILD_NAME}:0")),
            task_options_json: None,
            is_subworkflow: false,
            sub_definition_key: None,
            sub_workflow_params: SubWorkflowParameters::NotGiven,
            action: NodeAction::None,
        }],
        on_error: OnError::Fail,
        output_index: Some(0),
        success_policy: None,
    }
}

/// A sub-workflow node at `index` of the child `name` under
/// `definition_key`, with the empty input and no params.
fn sub_workflow_node(index: usize, name: &str, definition_key: &str) -> AnyNode {
    AnyNode {
        task_name: name.to_owned(),
        input_json: "{}".to_owned(),
        dependencies: Vec::new(),
        args_from: HashMap::new(),
        workflow_context_from: None,
        queue: None,
        priority: None,
        allow_failed_dependencies: FailedDependencyTolerance::None,
        join: JoinType::All,
        min_success: None,
        good_until: None,
        index,
        node_id: None,
        task_options_json: None,
        is_subworkflow: true,
        sub_definition_key: Some(definition_key.to_owned()),
        sub_workflow_params: SubWorkflowParameters::NotGiven,
        action: NodeAction::None,
    }
}

/// The child specs with [`child_spec`] under [`CHILD_KEY`].
fn children_with_child() -> TestChildSpecs {
    TestChildSpecs::empty().with_spec(child_spec())
}

/// An owed child start of node 1 of `workflow_id` at depth `parent_depth`,
/// whose child is registered under `definition_key`.
fn owed(workflow_id: Uuid, parent_depth: i32, definition_key: &str) -> OwedChildStart {
    OwedChildStart {
        workflow_id,
        workflow_name: PARENT_NAME.to_owned(),
        task_index: 1,
        node_input: "{}".to_owned(),
        args_from: None,
        sub_workflow_name: Some(CHILD_NAME.to_owned()),
        sub_definition_key: Some(definition_key.to_owned()),
        sub_workflow_params: SubWorkflowParameters::NotGiven,
        parent_depth,
        sources: Vec::new(),
    }
}

/// The error of a `FAILURE` kind.
fn failure_error(kind: ChildStartKind) -> crate::core::TaskError {
    let ChildStartKind::Failure { failure_result } = kind else {
        panic!("expected a FAILURE child start, got {kind:?}");
    };
    let stored: TaskResult<serde_json::Value> =
        serde_json::from_str(&failure_result).expect("an error envelope");
    let TaskResult::Err(error) = stored else {
        panic!("a failure result stores an error");
    };
    error
}

async fn test_broker() -> PostgresBroker {
    PostgresBroker::from_test_url(
        crate::test_support::migrated_pool().await.url(),
        crate::ClientFamily::Rust,
    )
}

/// A workflow row; a child names its parent, the node index 0 and depth 1.
async fn seed_workflow(
    pool: &TestPool,
    id: Uuid,
    status: &str,
    parent: Option<Uuid>,
    result: Option<&str>,
) {
    sql::query(
        "INSERT INTO horsies_runs (
             id, name, status, on_error, definition_key, depth, result,
             root_run_id, parent_run_id, parent_node_index,
             sent_at, created_at, started_at, updated_at, completed_at, form, build_stage
         ) VALUES ($1, 'child_start_parent', $2, 'fail', $3, $4, $5, $6, $7, $8,
                   NOW(), NOW(), NOW(), NOW(),
                   CASE WHEN $2 IN ('COMPLETED', 'FAILED') THEN NOW() END, 'GRAPH', 'BUILT')",
    )
    .bind(id)
    .bind(status)
    .bind(format!("tests.child_start.{id}"))
    .bind(if parent.is_some() { 1_i32 } else { 0_i32 })
    .bind(result)
    .bind(parent.unwrap_or(id))
    .bind(parent)
    .bind(parent.map(|_| 0_i32))
    .execute(pool)
    .await
    .expect("seed workflow");
}

/// A sub-workflow node at `index` of `workflow_id` whose child is registered
/// under `definition_key`.
async fn seed_subworkflow_node(
    pool: &TestPool,
    workflow_id: Uuid,
    index: i32,
    status: &str,
    dependencies: &str,
    child: Option<Uuid>,
    definition_key: &str,
) {
    sql::query(
        "INSERT INTO horsies_graph_nodes (
             downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
             queue_name, priority, dependencies, allow_failed_dependencies, join_type, status,
             node_kind, child_run_id, child_workflow_name, child_builder_name,
             child_input_given, created_at, started_at
         ) VALUES (
             'NONE', $1, $2, $3, $4, $5, '{}', 'default', 100, $6::int[], 'NONE', 'all', $7,
             'CHILD_GRAPH', $8, $5, $9, 'NOT_GIVEN', NOW(),
             CASE WHEN $7 = 'RUNNING' THEN NOW() END
         )",
    )
    .bind(Uuid::new_v4())
    .bind(workflow_id)
    .bind(index)
    .bind(format!("node_{index}"))
    .bind(CHILD_NAME)
    .bind(dependencies)
    .bind(status)
    .bind(child)
    .bind(definition_key)
    .execute(pool)
    .await
    .expect("seed sub-workflow node");
}

/// A RUNNING task claimed by [`WORKER`], with the process facts of its start,
/// behind the RUNNING task node 0 of `workflow_id`, from which a sub-workflow
/// node is reachable.
async fn seed_running_task_node(pool: &TestPool, workflow_id: Uuid, task_id: Uuid) {
    sql::query(
        "INSERT INTO horsies_tasks (
             id, task_name, queue_name, priority, input, status, sent_at, enqueued_at,
             started_at, claimed_at, claimed_by_worker_id, task_origin, retry_count,
             max_retries, command_fingerprint_version, command_fingerprint,
             retention_class_key, retain_rerun_input, created_at, updated_at, execution,
             worker_pid, worker_hostname, worker_process_name
         ) VALUES (
             $1, 'child_start_root', 'default', 100, '{}', 'RUNNING', NOW(), NOW(), NOW(),
             NOW(), $2, 'GRAPH_NODE', 0, 0, NULL, NULL, 'standard_30d', FALSE, NOW(), NOW(),
             'ISOLATED', 4242, 'child-start-host', 'child-start-process'
         )",
    )
    .bind(task_id)
    .bind(WORKER)
    .execute(pool)
    .await
    .expect("seed task");
    sql::query(
        "INSERT INTO horsies_graph_nodes (
             downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
             queue_name, priority, dependencies, allow_failed_dependencies, join_type, status,
             node_kind, task_id, created_at, started_at, max_retries, execution,
             retention_class_key
         ) VALUES (
             'REACHABLE', $1, $2, 0, 'node_0', 'child_start_root', '{}', 'default', 100, '{}',
             'NONE', 'all', 'RUNNING', 'TASK', $3, NOW(), NOW(), 0, 'ISOLATED', 'standard_30d'
         )",
    )
    .bind(Uuid::new_v4())
    .bind(workflow_id)
    .bind(task_id)
    .execute(pool)
    .await
    .expect("seed task node");
}

/// Completes the task: phase 1 of a worker, which writes its phase-2 record.
async fn complete_task(pool: &TestPool, task_id: Uuid) {
    let result = serde_json::to_string(&TaskResult::Ok(serde_json::json!({"value": 7}))).unwrap();
    let outcomes = terminal_writes::complete_workflow_task(pool, task_id, WORKER, &result)
        .await
        .expect("terminalize the workflow task");
    assert!(matches!(
        outcomes.as_slice(),
        [TerminalizationOutcome::Applied { .. }]
    ));
}

/// The status and child of the node at `index`.
async fn node(pool: &TestPool, workflow_id: Uuid, index: i32) -> (String, Option<Uuid>) {
    sql::query_as(
        "SELECT status, child_run_id FROM horsies_graph_nodes
         WHERE run_id = $1 AND node_index = $2",
    )
    .bind(workflow_id)
    .bind(index)
    .fetch_one(pool)
    .await
    .expect("read the node")
}

/// The node at `index` is RUNNING and linked to a RUNNING child of depth
/// `parent_depth + 1` under that node, whose root task node is ENQUEUED with
/// a PENDING task row.
async fn assert_child_started(pool: &TestPool, workflow_id: Uuid, index: i32, parent_depth: i32) {
    let (status, child) = node(pool, workflow_id, index).await;
    assert_eq!(status, "RUNNING");
    let child = child.expect("the sub-workflow node links its child");
    let (child_status, parent, parent_index, depth): (String, Option<Uuid>, Option<i32>, i32) =
        sql::query_as(
            "SELECT status, parent_run_id, parent_node_index, depth
             FROM horsies_runs WHERE id = $1",
        )
        .bind(child)
        .fetch_one(pool)
        .await
        .expect("the child workflow row");
    assert_eq!(
        (child_status.as_str(), parent, parent_index, depth),
        ("ACTIVE", Some(workflow_id), Some(index), parent_depth + 1)
    );
    let (child_node_status, task_status): (String, String) = sql::query_as(
        "SELECT n.status, t.status FROM horsies_graph_nodes n
         JOIN horsies_tasks t ON t.id = n.task_id
         WHERE n.run_id = $1 AND n.node_index = 0",
    )
    .bind(child)
    .fetch_one(pool)
    .await
    .expect("the child's root task");
    assert_eq!(
        (child_node_status.as_str(), task_status.as_str()),
        ("ENQUEUED", "PENDING")
    );
}

// ---------------------------------------------------------------------------
// Dispositions and the host build
// ---------------------------------------------------------------------------

#[test]
fn every_child_start_disposition_text_reads_and_others_do_not() {
    for (text, disposition) in [
        ("STARTED", ChildStartDisposition::Started),
        ("NODE_FAILED", ChildStartDisposition::NodeFailed),
        ("STALE", ChildStartDisposition::Stale),
        (
            "WORKFLOW_NOT_RUNNING",
            ChildStartDisposition::WorkflowNotRunning,
        ),
    ] {
        assert_eq!(ChildStartDisposition::from_text(text), Some(disposition));
    }
    assert_eq!(ChildStartDisposition::from_text("APPLIED"), None);
}

/// A registered child builds into a tree whose top row names the node and
/// has the parent's depth plus one.
#[test]
fn a_registered_child_is_a_tree_under_its_node() {
    let workflow_id = Uuid::new_v4();
    let children = children_with_child();
    let build: &dyn ChildSpecSource = &children;

    let kind = host_build(&owed(workflow_id, 3, CHILD_KEY), build).expect("host build");

    let ChildStartKind::Tree(arguments) = kind else {
        panic!("expected a TREE child start, got {kind:?}");
    };
    assert_eq!(
        arguments.top_row_for_test(),
        (Some(workflow_id), Some(1), 4)
    );
    assert!(!arguments.has_failed_records());
}

/// A child with no registration under its key fails the node with
/// `CHILD_GRAPH_LOAD_FAILED`; a child past the depth limit with
/// `CHILD_GRAPH_DEPTH_LIMIT_REACHED`. Each message names the parent workflow
/// by the name on its `CHILD_START` row (Python
/// `core/workflows/engine.py:577-581`, `:1017-1033`).
#[test]
fn a_child_that_cannot_load_or_is_too_deep_fails_its_node() {
    let workflow_id = Uuid::new_v4();
    let children = children_with_child();
    let build: &dyn ChildSpecSource = &children;

    let missing = failure_error(
        host_build(&owed(workflow_id, 0, "tests.child_start.missing.v1"), build)
            .expect("host build"),
    );
    assert_eq!(missing.error_code.to_string(), "CHILD_GRAPH_LOAD_FAILED");
    assert_eq!(
        missing.message.as_deref(),
        Some("Failed to load subworkflow definition for child_start_parent:1")
    );
    assert_eq!(
        missing.data_value(),
        Some(serde_json::json!({"definition_key": "tests.child_start.missing.v1"}))
    );
    let too_deep = host_build(
        &owed(
            workflow_id,
            crate::workflow_engine::start::MAX_SUBWORKFLOW_DEPTH,
            CHILD_KEY,
        ),
        build,
    )
    .expect("host build");
    let too_deep = failure_error(too_deep);
    assert_eq!(
        too_deep.error_code.to_string(),
        "CHILD_GRAPH_DEPTH_LIMIT_REACHED"
    );
    assert_eq!(
        too_deep.message.as_deref(),
        Some(
            "Subworkflow not started: the child workflow would have depth 33, \
             and the limit is 32 (workflow child_start_parent:1)"
        )
    );
    assert_eq!(
        too_deep.data_value(),
        Some(serde_json::json!({"run_id": workflow_id.to_string(), "node_index": 1}))
    );
}

/// `TestEnqueueSubworkflowTask::test_a_child_past_the_depth_limit_fails_the_node_and_loads_nothing`,
/// `test_a_child_at_the_depth_limit_goes_on_to_load_its_definition`: the
/// depth check comes before the child definition is resolved. A child past
/// the limit fails with `CHILD_GRAPH_DEPTH_LIMIT_REACHED` although no child
/// is registered under its key; a child that reaches the limit exactly goes
/// on to resolve its definition, and the unregistered key fails it with
/// `CHILD_GRAPH_LOAD_FAILED`.
#[test]
fn the_depth_limit_is_checked_before_the_child_definition_is_resolved() {
    let workflow_id = Uuid::new_v4();
    let children = children_with_child();
    let build: &dyn ChildSpecSource = &children;
    let missing_key = "tests.child_start.missing.v1";
    let depth_limit = crate::workflow_engine::start::MAX_SUBWORKFLOW_DEPTH;

    let past = failure_error(
        host_build(&owed(workflow_id, depth_limit, missing_key), build).expect("host build"),
    );
    let at_limit = failure_error(
        host_build(&owed(workflow_id, depth_limit - 1, missing_key), build).expect("host build"),
    );

    assert_eq!(
        past.error_code.to_string(),
        "CHILD_GRAPH_DEPTH_LIMIT_REACHED"
    );
    assert_eq!(at_limit.error_code.to_string(), "CHILD_GRAPH_LOAD_FAILED");
}

/// An `args_from` key that the static input also sets fails the node with
/// Python's conflict error.
#[test]
fn an_args_from_key_that_names_a_static_member_fails_the_node() {
    let workflow_id = Uuid::new_v4();
    let children = children_with_child();
    let mut conflicting = owed(workflow_id, 0, CHILD_KEY);
    conflicting.node_input = r#"{"value": 1}"#.to_owned();
    conflicting.args_from = Some(r#"{"value": 0}"#.to_owned());

    let kind = host_build(&conflicting, &children).expect("host build");

    let error = failure_error(kind);
    assert_eq!(error.error_code.to_string(), "RUN_ENQUEUE_FAILED");
    assert_eq!(
        error.message.as_deref(),
        Some("args_from key 'value' conflicts with static kwarg (subworkflow task 1)")
    );
}

/// The registered builder gets the node input with each `args_from` member
/// set to the stored result of its `SOURCE` dependency; a builder that fails
/// fails the node with `RUN_ENQUEUE_FAILED`, the Python class of its
/// error and its text, and the parent workflow by name (Python
/// `core/workflows/engine.py:1196-1211`).
#[test]
fn the_builder_takes_the_merged_input_and_a_failing_builder_fails_the_node() {
    let workflow_id = Uuid::new_v4();
    let builder: TestChildBuild =
        Arc::new(|input: &str| -> Result<WorkflowSpec, TestBuildRefused> {
            let parsed: serde_json::Value =
                serde_json::from_str(input).expect("the merged input is JSON");
            match parsed["value"]["ok"] == serde_json::json!(7) {
                true => Ok(child_spec()),
                false => Err(TestBuildRefused::Failed(crate::core::HorsiesError::new(
                    "no merged value",
                ))),
            }
        });
    let children = TestChildSpecs::empty().with_build(CHILD_KEY, builder);
    let build: &dyn ChildSpecSource = &children;
    let mut merged = owed(workflow_id, 0, CHILD_KEY);
    merged.sub_workflow_params = SubWorkflowParameters::Given;
    merged.args_from = Some(r#"{"value": 0}"#.to_owned());
    merged.sources = vec![ChildStartSource {
        task_index: 0,
        node_id: Some("source".to_owned()),
        status: "COMPLETED".to_owned(),
        task_name: "source_task".to_owned(),
        definition_key: None,
        result: Some(r#"{"__h_task_result__":true,"ok":7,"err":null}"#.to_owned()),
    }];

    assert!(matches!(
        host_build(&merged, build).expect("host build"),
        ChildStartKind::Tree(_)
    ));

    merged.sources = Vec::new();
    let error = failure_error(host_build(&merged, build).expect("host build"));
    assert_eq!(error.error_code.to_string(), "RUN_ENQUEUE_FAILED");
    assert_eq!(
        error.message.as_deref(),
        Some(
            "Subworkflow build failed: HorsiesError: error: no merged value \
             (workflow child_start_parent:1)"
        )
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"run_id": workflow_id.to_string(), "node_index": 1}))
    );
}

/// The child specs whose child under [`CHILD_KEY`] has `builder`, for the
/// client whose builder hook is `hook`.
fn children_with_builder(hook: &'static str, builder: TestChildBuild) -> TestChildSpecs {
    TestChildSpecs::empty()
        .with_builder_hook(hook)
        .with_build(CHILD_KEY, builder)
}

/// A static input member that the builder's decode refuses fails the node
/// with `WORKER_SERIALIZATION_ERROR` and Python's text, not as a build
/// failure (Python `core/workflows/engine.py:1063-1080`).
#[test]
fn a_static_member_that_the_builder_refuses_fails_the_node_as_a_serialization_error() {
    let workflow_id = Uuid::new_v4();
    let builder: TestChildBuild =
        Arc::new(|_input: &str| -> Result<WorkflowSpec, TestBuildRefused> {
            Err(TestBuildRefused::Member {
                key: "count".to_owned(),
                cause: "count: invalid type: string \"x\", expected i64".to_owned(),
            })
        });
    let children = children_with_builder("spec_builder", builder);
    let mut refused = owed(workflow_id, 0, CHILD_KEY);
    refused.node_input = r#"{"count": "x"}"#.to_owned();
    refused.sub_workflow_params = SubWorkflowParameters::Given;

    let error = failure_error(host_build(&refused, &children).expect("host build"));

    assert_eq!(error.error_code.to_string(), "WORKER_SERIALIZATION_ERROR");
    assert_eq!(
        error.message.as_deref(),
        Some(
            "Typed decode of subworkflow kwargs failed for task 1: \
             count: invalid type: string \"x\", expected i64"
        )
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"run_id": workflow_id.to_string(), "node_index": 1}))
    );
}

/// An `args_from` value that the builder's decode refuses fails the node with
/// `WORKER_SERIALIZATION_ERROR`; the text names the client's builder hook and
/// keeps 200 characters of the refusal (Python
/// `core/workflows/engine.py:1134-1157`). The builder gets the static
/// members before the `args_from` members, so it meets a static member first,
/// as Python's decode does.
#[test]
fn an_args_from_value_that_the_builder_refuses_fails_the_node_as_a_serialization_error() {
    let workflow_id = Uuid::new_v4();
    let builder: TestChildBuild =
        Arc::new(|input: &str| -> Result<WorkflowSpec, TestBuildRefused> {
            match input.starts_with(r#"{"zeta":"#) {
                true => Err(TestBuildRefused::Member {
                    key: "alpha".to_owned(),
                    cause: "x".repeat(250),
                }),
                false => Err(TestBuildRefused::Failed(crate::core::HorsiesError::new(
                    format!("the static members are not first: {input}"),
                ))),
            }
        });
    let children = children_with_builder("build_with()", builder);
    let mut refused = owed(workflow_id, 0, CHILD_KEY);
    refused.node_input = r#"{"zeta": 1}"#.to_owned();
    refused.sub_workflow_params = SubWorkflowParameters::Given;
    refused.args_from = Some(r#"{"alpha": 0}"#.to_owned());
    refused.sources = vec![ChildStartSource {
        task_index: 0,
        node_id: Some("source".to_owned()),
        status: "COMPLETED".to_owned(),
        task_name: "source_task".to_owned(),
        definition_key: None,
        result: Some(r#"{"__h_task_result__":true,"ok":"seven","err":null}"#.to_owned()),
    }];

    let error = failure_error(host_build(&refused, &children).expect("host build"));

    assert_eq!(error.error_code.to_string(), "WORKER_SERIALIZATION_ERROR");
    assert_eq!(
        error.message,
        Some(format!(
            "args_from value for 'alpha' does not fit the type that build_with() declares \
             (subworkflow task 1): {}",
            "x".repeat(200)
        ))
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"run_id": workflow_id.to_string(), "node_index": 1}))
    );
}

/// A COMPLETED dependency with no stored result gives its `args_from` member
/// a `RESULT_DESERIALIZATION_ERROR` that names the node id of the `SOURCE`
/// row, the same text as `horsies_run_source_value` and Python
/// `_missing_result_entry` (`core/workflows/engine.py:169-194`).
#[test]
fn a_source_with_no_stored_result_is_named_by_its_node_id() {
    let mut merged = owed(Uuid::new_v4(), 0, CHILD_KEY);
    merged.args_from = Some(r#"{"value": 0}"#.to_owned());
    merged.sources = vec![ChildStartSource {
        task_index: 0,
        node_id: Some("fetch".to_owned()),
        status: "COMPLETED".to_owned(),
        task_name: "source_task".to_owned(),
        definition_key: None,
        result: None,
    }];

    let NodeInput::Input(input) = merged_child_input(&request_of(&merged)).expect("the merge")
    else {
        panic!("the merge failed the node");
    };
    let members: serde_json::Value =
        serde_json::from_str(&input.text).expect("the merged input parses");
    let entry: TaskResult<serde_json::Value> = serde_json::from_str(&members["value"].to_string())
        .expect("the member is a result envelope");
    let TaskResult::Err(error) = entry else {
        panic!("a source with no stored result gives an error entry");
    };
    assert_eq!(error.error_code.to_string(), "RESULT_DESERIALIZATION_ERROR");
    assert_eq!(
        error.message.as_deref(),
        Some(
            "Dependency node fetch (index 0, task source_task) is COMPLETED with no stored result"
        )
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"dependency_index": 0}))
    );
}

/// An `args_from` text that does not parse fails the node with
/// `WORKER_SERIALIZATION_ERROR` and Python's text (`_args_from_map`,
/// `core/workflows/child_build.py`), with the workflow id and the node in
/// `data`; it is not an error of the step.
#[test]
fn an_args_from_text_that_does_not_parse_fails_the_node() {
    let workflow_id = Uuid::new_v4();
    let mut corrupt = owed(workflow_id, 0, CHILD_KEY);
    corrupt.args_from = Some("{not json".to_owned());

    let NodeInput::NodeFails(error) =
        merged_child_input(&request_of(&corrupt)).expect("a node failure, not a step error")
    else {
        panic!("the merge took an args_from text that does not parse");
    };
    assert_eq!(error.error_code.to_string(), "WORKER_SERIALIZATION_ERROR");
    assert_eq!(
        error.message.as_deref(),
        Some("Corrupt args_from JSON for subworkflow task 1")
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"run_id": workflow_id.to_string(), "node_index": 1}))
    );
}

/// The node error of a merge that fails the node; a merge that builds an
/// input fails the test.
fn merge_refusal(owed: &OwedChildStart) -> crate::core::TaskError {
    match merged_child_input(&request_of(owed)).expect("a node failure, not a step error") {
        NodeInput::NodeFails(error) => error,
        NodeInput::Input(input) => panic!("the merge built the input {}", input.text),
    }
}

/// The builder input of a merge; a merge that fails the node fails the test.
fn merge_input(owed: &OwedChildStart) -> String {
    match merged_child_input(&request_of(owed)).expect("the merge") {
        NodeInput::Input(input) => input.text,
        NodeInput::NodeFails(error) => panic!("the merge failed the node: {error:?}"),
    }
}

/// A stored input that is empty, that the strict read refuses, or `null`,
/// fails the node with `WORKER_SERIALIZATION_ERROR`, `Corrupt kwargs JSON for
/// subworkflow task <index>` (Python `_input_kwargs`,
/// `core/workflows/child_build.py`), with the workflow id and the node in
/// `data`; with `args_from` too, the input is refused first. A node without
/// params stores `{}`; no writer stores an empty input.
#[test]
fn a_stored_input_that_does_not_read_fails_the_node() {
    let workflow_id = Uuid::new_v4();
    for (input, args_from) in [
        ("", None),
        ("broken{json", None),
        ("null", None),
        (r#"{"a": 1, "a": 2}"#, None),
        ("broken{json", Some(r#"{"x": "not_an_int"}"#)),
    ] {
        let mut corrupt = owed(workflow_id, 0, CHILD_KEY);
        corrupt.node_input = input.to_owned();
        corrupt.args_from = args_from.map(str::to_owned);

        let error = merge_refusal(&corrupt);

        assert_eq!(
            error.error_code.to_string(),
            "WORKER_SERIALIZATION_ERROR",
            "{input}"
        );
        assert_eq!(
            error.message.as_deref(),
            Some("Corrupt kwargs JSON for subworkflow task 1"),
            "{input}"
        );
        assert_eq!(
            error.data_value(),
            Some(serde_json::json!({"run_id": workflow_id.to_string(), "node_index": 1})),
            "{input}"
        );
    }
}

/// An `args_from` member value that is not a JSON integer fails the node
/// with `WORKER_SERIALIZATION_ERROR`, `args_from has non-int values for
/// subworkflow task <index>` (Python `_args_from_map`); `null` or an empty
/// text as the whole text fails it with `Corrupt args_from JSON for
/// subworkflow task <index>`. A node without `args_from` stores NULL; no
/// writer stores an empty text.
/// `true` is refused as a non-integer, as Python's `_args_from_map` refuses a
/// `bool`.
#[test]
fn an_args_from_value_that_is_not_an_index_fails_the_node() {
    let workflow_id = Uuid::new_v4();
    for (args_from, expected) in [
        (
            r#"{"x": "not_an_int"}"#,
            "args_from has non-int values for subworkflow task 1",
        ),
        (
            r#"{"x": 1.5}"#,
            "args_from has non-int values for subworkflow task 1",
        ),
        (
            r#"{"x": 1e2}"#,
            "args_from has non-int values for subworkflow task 1",
        ),
        (
            r#"{"x": null}"#,
            "args_from has non-int values for subworkflow task 1",
        ),
        (
            r#"{"x": 0, "y": "bad"}"#,
            "args_from has non-int values for subworkflow task 1",
        ),
        (
            r#"{"x": true}"#,
            "args_from has non-int values for subworkflow task 1",
        ),
        ("null", "Corrupt args_from JSON for subworkflow task 1"),
        ("", "Corrupt args_from JSON for subworkflow task 1"),
    ] {
        let mut refused = owed(workflow_id, 0, CHILD_KEY);
        refused.args_from = Some(args_from.to_owned());

        let error = merge_refusal(&refused);

        assert_eq!(
            error.error_code.to_string(),
            "WORKER_SERIALIZATION_ERROR",
            "{args_from}"
        );
        assert_eq!(error.message.as_deref(), Some(expected), "{args_from}");
        assert_eq!(
            error.data_value(),
            Some(serde_json::json!({"run_id": workflow_id.to_string(), "node_index": 1})),
            "{args_from}"
        );
    }
}

/// Stored data that Python reads with no refusal: an input that is not an
/// object gives no static members (the builder input is `{}`); no `args_from`
/// (NULL) and an `args_from` that is not an object give no members; an index
/// outside the `integer` range names no node, so its member is left out.
#[test]
fn stored_data_that_python_reads_as_no_members_builds_the_input() {
    let source = ChildStartSource {
        task_index: 0,
        node_id: Some("source".to_owned()),
        status: "COMPLETED".to_owned(),
        task_name: "source_task".to_owned(),
        definition_key: None,
        result: Some(r#"{"__h_task_result__":true,"ok":7,"err":null}"#.to_owned()),
    };
    for (input, args_from) in [
        ("[1, 2]", None),
        (" \"text\" ", None),
        ("7", Some("[]")),
        ("{}", Some("false")),
        ("{}", Some(r#"{"x": 99999999999999999999999}"#)),
        ("{}", Some(r#"{"x": 4294967296}"#)),
    ] {
        let mut readable = owed(Uuid::new_v4(), 0, CHILD_KEY);
        readable.node_input = input.to_owned();
        readable.args_from = args_from.map(str::to_owned);
        readable.sources = vec![source.clone()];

        let text = merge_input(&readable);

        let members: serde_json::Value =
            serde_json::from_str(&text).expect("the builder input parses");
        assert_eq!(members, serde_json::json!({}), "{input} {args_from:?}");
    }
}
// ---------------------------------------------------------------------------
// The room of one unit
// ---------------------------------------------------------------------------

/// The bound of the units of the gate tests.
const GATE_BOUND: Duration = Duration::from_secs(30);

/// The first child start of a unit is taken with no time left, so each
/// unit starts at least one child.
#[test]
fn a_unit_takes_its_first_child_start_with_no_time_left() {
    assert_eq!(unit_room(0, None, GATE_BOUND), UnitRoom::Take);
    assert_eq!(
        unit_room(0, Some(Duration::from_millis(1)), GATE_BOUND),
        UnitRoom::Take
    );
}

/// A further child start is taken while more than half of the bound is left
/// and fewer than `MAX_CHILD_STARTS_PER_UNIT` were taken.
#[test]
fn a_unit_takes_a_further_child_start_with_room_left() {
    let more_than_half = GATE_BOUND / CHILD_START_WINDOW_DIVISOR + Duration::from_millis(1);
    assert_eq!(
        unit_room(1, Some(more_than_half), GATE_BOUND),
        UnitRoom::Take
    );
    assert_eq!(
        unit_room(MAX_CHILD_STARTS_PER_UNIT - 1, Some(GATE_BOUND), GATE_BOUND),
        UnitRoom::Take
    );
}

/// A unit that took `MAX_CHILD_STARTS_PER_UNIT` child starts takes no more,
/// with the whole bound left.
#[test]
fn a_unit_stops_at_its_count_of_child_starts() {
    assert_eq!(
        unit_room(MAX_CHILD_STARTS_PER_UNIT, Some(GATE_BOUND), GATE_BOUND),
        UnitRoom::CountReached
    );
}

/// A unit with half of its bound or less left takes no further child start.
#[test]
fn a_unit_stops_when_half_its_bound_is_used() {
    let half = GATE_BOUND / CHILD_START_WINDOW_DIVISOR;
    assert_eq!(
        unit_room(1, Some(half), GATE_BOUND),
        UnitRoom::TimeShareUsed
    );
    assert_eq!(unit_room(1, None, GATE_BOUND), UnitRoom::TimeShareUsed);
}

/// A deferred list of more than `MAX_CHILD_STARTS_PER_UNIT` nodes of one
/// workflow gives chunks of that size, in order; then the next workflow.
#[test]
fn deferred_nodes_come_in_chunks_of_one_workflow() {
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let count = i32::try_from(MAX_CHILD_STARTS_PER_UNIT).expect("the bound fits i32") + 2;
    let mut deferred = DeferredChildStarts::default();
    deferred.add(DeferredWorkflowNodes {
        workflow_id: first,
        task_indexes: (1..=count).collect(),
    });
    deferred.add(DeferredWorkflowNodes {
        workflow_id: second,
        task_indexes: vec![4],
    });
    deferred.add(DeferredWorkflowNodes {
        workflow_id: second,
        task_indexes: Vec::new(),
    });
    assert_eq!(deferred.node_count(), MAX_CHILD_STARTS_PER_UNIT + 3);

    let chunk = deferred.take_chunk().expect("a first chunk");
    assert_eq!(chunk.workflow_id, first);
    assert_eq!(chunk.task_indexes, (1..count - 1).collect::<Vec<i32>>());
    assert_eq!(
        deferred.take_chunk(),
        Some(DeferredWorkflowNodes {
            workflow_id: first,
            task_indexes: vec![count - 1, count],
        })
    );
    assert_eq!(
        deferred.take_chunk(),
        Some(DeferredWorkflowNodes {
            workflow_id: second,
            task_indexes: vec![4],
        })
    );
    assert_eq!(deferred.take_chunk(), None);
    assert!(deferred.is_empty());
}

/// The left owed child starts group by workflow, in the order of each
/// workflow's first node; each workflow's indexes in order, each once.
#[test]
fn left_child_starts_group_by_workflow_in_owed_order() {
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let left: VecDeque<OwedChildStart> = [(second, 7), (first, 3), (second, 2), (second, 7)]
        .into_iter()
        .map(|(workflow_id, task_index)| OwedChildStart {
            task_index,
            ..owed(workflow_id, 0, CHILD_KEY)
        })
        .collect();

    assert_eq!(
        nodes_by_workflow(left),
        vec![(second, vec![2, 7]), (first, vec![3])]
    );
}

/// A deferral row that names an index the call was not given breaks the
/// contract of the function.
#[test]
fn a_deferral_that_writes_a_node_it_was_not_given_breaks_the_contract() {
    assert_eq!(
        written_within_given(vec![1, 3], &[1, 2, 3]).expect("within the given indexes"),
        vec![1, 3]
    );
    assert!(matches!(
        written_within_given(vec![4], &[1, 2, 3]),
        Err(RowDecodeError::Shape { statement, .. }) if statement == "horsies_run_child_starts_defer"
    ));
}

// ---------------------------------------------------------------------------
// Each step commits the child with the step
// ---------------------------------------------------------------------------

/// Phase 2 in the transaction form promotes a sub-workflow node; its child
/// starts in the same transaction.
#[tokio::test]
async fn phase_two_commits_the_child_of_the_node_it_promotes() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    let task_id = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_running_task_node(&pool, workflow_id, task_id).await;
    seed_subworkflow_node(&pool, workflow_id, 1, "PENDING", "{0}", None, CHILD_KEY).await;
    complete_task(&pool, task_id).await;
    let children = children_with_child();

    let committed = node_finish_in_transaction(&broker, task_id, false, &children)
        .await
        .expect("phase 2");

    assert_eq!(committed.disposition, NodeFinishDisposition::Applied);
    assert!(committed.parent_advances.is_empty());
    assert_eq!(node(&pool, workflow_id, 0).await.0, "COMPLETED");
    assert_child_started(&pool, workflow_id, 1, 0).await;
}

/// An owed child start writes the action declaration of each child node that
/// declares one, as a top-level start does: one row, with the facts of the
/// declaration.
#[tokio::test]
async fn an_owed_child_start_writes_the_actions_of_the_child_nodes() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    let task_id = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_running_task_node(&pool, workflow_id, task_id).await;
    seed_subworkflow_node(&pool, workflow_id, 1, "PENDING", "{0}", None, CHILD_KEY).await;
    complete_task(&pool, task_id).await;
    let mut child = child_spec();
    child.tasks[0].action = NodeAction::Declared(ActionDeclaration::for_test(
        "child_start_undo",
        r#"{"reason":"run did not complete"}"#,
        None,
    ));
    let children = TestChildSpecs::empty().with_spec(child);

    let committed = node_finish_in_transaction(&broker, task_id, false, &children)
        .await
        .expect("phase 2");

    assert_eq!(committed.disposition, NodeFinishDisposition::Applied);
    assert_child_started(&pool, workflow_id, 1, 0).await;
    let rows: Vec<(String, String, String)> = sql::query_as(
        "SELECT a.task_name, a.output_parameter, a.bound_arguments
         FROM horsies_graph_node_actions a
         JOIN horsies_graph_nodes n ON n.id = a.node_row_id
         JOIN horsies_runs r ON r.id = n.run_id
         WHERE r.parent_run_id = $1 AND n.node_index = 0",
    )
    .bind(workflow_id)
    .fetch_all(&pool)
    .await
    .expect("the declaration rows of the child");
    assert_eq!(
        rows,
        vec![(
            "child_start_undo".to_owned(),
            "output".to_owned(),
            r#"{"reason":"run did not complete"}"#.to_owned(),
        )]
    );
}

/// A promoted sub-workflow node whose child has no registration fails in the
/// same transaction (`FAILURE`), and the failure policy ends the workflow.
#[tokio::test]
async fn phase_two_fails_a_promoted_node_whose_child_cannot_load() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    let task_id = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_running_task_node(&pool, workflow_id, task_id).await;
    seed_subworkflow_node(&pool, workflow_id, 1, "PENDING", "{0}", None, CHILD_KEY).await;
    complete_task(&pool, task_id).await;
    let children = TestChildSpecs::empty();

    let committed = node_finish_in_transaction(&broker, task_id, false, &children)
        .await
        .expect("phase 2");

    assert_eq!(committed.disposition, NodeFinishDisposition::Applied);
    assert_eq!(
        node(&pool, workflow_id, 1).await,
        ("FAILED".to_owned(), None)
    );
    let (status, result): (String, Option<String>) = sql::query_as(
        "SELECT w.status, n.result FROM horsies_runs w
         JOIN horsies_graph_nodes n ON n.run_id = w.id AND n.node_index = 1
         WHERE w.id = $1",
    )
    .bind(workflow_id)
    .fetch_one(&pool)
    .await
    .expect("workflow and node");
    assert_eq!(status, "FAILED");
    let stored: TaskResult<serde_json::Value> =
        serde_json::from_str(&result.expect("the failed node stores its error")).unwrap();
    let TaskResult::Err(error) = stored else {
        panic!("the failed node stores an error");
    };
    assert_eq!(error.error_code.to_string(), "CHILD_GRAPH_LOAD_FAILED");
    assert_eq!(
        error.message.as_deref(),
        Some("Failed to load subworkflow definition for child_start_parent:1")
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"definition_key": CHILD_KEY}))
    );
}

/// The advance of a parent node promotes its sub-workflow dependent; that
/// child starts in the advance's transaction.
#[tokio::test]
async fn a_parent_advance_commits_the_child_of_the_node_it_promotes() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let parent = Uuid::new_v4();
    let ended_child = Uuid::new_v4();
    seed_workflow(&pool, parent, "ACTIVE", None, None).await;
    seed_workflow(
        &pool,
        ended_child,
        "COMPLETED",
        Some(parent),
        Some(r#"{"__h_task_result__":true,"ok":1,"err":null}"#),
    )
    .await;
    seed_subworkflow_node(
        &pool,
        parent,
        0,
        "RUNNING",
        "{}",
        Some(ended_child),
        CHILD_KEY,
    )
    .await;
    seed_subworkflow_node(&pool, parent, 1, "PENDING", "{0}", None, CHILD_KEY).await;
    let children = children_with_child();

    advance_parents(
        &broker,
        CheckoutClass::Batch,
        OwedParentAdvances::of(ParentAdvance::Owed {
            child_workflow_id: ended_child,
        }),
        &children,
        DriveBudget::UnitCountOnly,
    )
    .await
    .expect("parent advance");

    assert_eq!(node(&pool, parent, 0).await.0, "COMPLETED");
    assert_child_started(&pool, parent, 1, 0).await;
}

/// A start whose sub-workflow root cannot load fails that node only; the
/// failure promotes a sub-workflow node that allows failed dependencies, and
/// its child starts in the start's transaction.
#[tokio::test]
async fn a_start_with_a_failed_root_commits_the_child_its_progression_owes() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = Arc::new(PostgresBroker::from_test_url(
        pool.url(),
        crate::ClientFamily::Rust,
    ));
    let workflow_id = Uuid::new_v4();
    let unloadable = sub_workflow_node(0, "child_start_missing", "tests.child_start.missing.v1");
    let mut dependent = sub_workflow_node(1, CHILD_NAME, CHILD_KEY);
    dependent.dependencies = vec![0];
    dependent.allow_failed_dependencies = FailedDependencyTolerance::All;
    let spec = WorkflowSpec {
        name: "child_start_failed_root".to_owned(),
        definition_key: Some("tests.child_start.failed_root.v1".to_owned()),
        tasks: vec![unloadable, dependent],
        on_error: OnError::Fail,
        output_index: None,
        success_policy: None,
    };

    let children = children_with_child();
    let started = broker
        .start_client_workflow(
            &children.client_spec(&spec),
            workflow_id,
            chrono::Utc::now(),
            crate::telemetry::trace_carrier::SendTrace::NoCarrier,
            false,
            &children,
        )
        .await
        .expect("start");
    assert_eq!(started, ClientStartOutcome::Started);

    let (status, result): (String, Option<String>) = sql::query_as(
        "SELECT status, result FROM horsies_graph_nodes
         WHERE run_id = $1 AND node_index = 0",
    )
    .bind(workflow_id)
    .fetch_one(&pool)
    .await
    .expect("the failed root");
    assert_eq!(status, "FAILED");
    let stored: TaskResult<serde_json::Value> =
        serde_json::from_str(&result.expect("the failed root stores its error")).unwrap();
    let TaskResult::Err(error) = stored else {
        panic!("the failed root stores an error");
    };
    assert_eq!(error.error_code.to_string(), "CHILD_GRAPH_LOAD_FAILED");
    assert_eq!(
        error.message.as_deref(),
        Some("Failed to load subworkflow definition for child_start_failed_root:0")
    );
    assert_eq!(
        error.data_value(),
        Some(serde_json::json!({"definition_key": "tests.child_start.missing.v1"}))
    );
    assert_child_started(&pool, workflow_id, 1, 0).await;
}

/// A resume enqueues a READY sub-workflow node; its child starts in the
/// resume's transaction.
#[tokio::test]
async fn a_resume_commits_the_child_of_a_ready_subworkflow_node() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_subworkflow_node(&pool, workflow_id, 1, "READY", "{}", None, CHILD_KEY).await;
    assert!(pause_workflow(&broker, workflow_id).await.expect("pause"));

    assert!(
        resume_client_workflow(&broker, workflow_id, &children_with_child())
            .await
            .expect("resume")
    );

    assert_child_started(&pool, workflow_id, 1, 0).await;
}

// ---------------------------------------------------------------------------
// Owed child starts past one unit
// ---------------------------------------------------------------------------

/// `MAX_CHILD_STARTS_PER_UNIT` as a node index.
fn unit_count() -> i32 {
    i32::try_from(MAX_CHILD_STARTS_PER_UNIT).expect("the bound fits i32")
}

/// A RUNNING workflow whose RUNNING task node 0 has `count` PENDING
/// sub-workflow dependents (nodes 1 to `count`), each with its child under
/// [`CHILD_KEY`]. The task completed (phase 1), so phase 2 promotes every
/// dependent at once. Returns the workflow and the task.
async fn seed_fan_out(pool: &TestPool, count: i32) -> (Uuid, Uuid) {
    let workflow_id = Uuid::new_v4();
    let task_id = Uuid::new_v4();
    seed_workflow(pool, workflow_id, "ACTIVE", None, None).await;
    seed_running_task_node(pool, workflow_id, task_id).await;
    for index in 1..=count {
        seed_subworkflow_node(pool, workflow_id, index, "PENDING", "{0}", None, CHILD_KEY).await;
    }
    complete_task(pool, task_id).await;
    (workflow_id, task_id)
}

/// The count of nodes of `workflow_id` that are linked to a child, read on a
/// connection of `pool`: the links that committed.
async fn linked_nodes(pool: &TestPool, workflow_id: Uuid) -> i64 {
    sql::query_scalar(
        "SELECT count(*) FROM horsies_graph_nodes
         WHERE run_id = $1 AND child_run_id IS NOT NULL",
    )
    .bind(workflow_id)
    .fetch_one(pool)
    .await
    .expect("count the linked nodes")
}

/// The nodes of `workflow_id` that are READY sub-workflow nodes with no
/// child and no start time, in index order.
async fn ready_unstarted_nodes(pool: &TestPool, workflow_id: Uuid) -> Vec<i32> {
    sql::query_scalar(
        "SELECT node_index FROM horsies_graph_nodes
         WHERE run_id = $1 AND status = 'READY' AND node_kind = 'CHILD_GRAPH'
           AND child_run_id IS NULL AND started_at IS NULL
         ORDER BY node_index",
    )
    .bind(workflow_id)
    .fetch_all(pool)
    .await
    .expect("read the READY nodes")
}

/// Builds as [`TestChildSpecs`] does, after it records the count of linked
/// nodes of one workflow that another connection reads.
struct CommittedLinksAtEachBuild<'p> {
    inner: TestChildSpecs,
    pool: &'p TestPool,
    workflow_id: Uuid,
    seen: std::sync::Mutex<Vec<i64>>,
}

impl ChildSpecSource for CommittedLinksAtEachBuild<'_> {
    fn child_spec(&self, request: ChildSpecRequest) -> ChildSpecFuture<'_> {
        Box::pin(async move {
            let linked = linked_nodes(self.pool, self.workflow_id).await;
            self.seen.lock().expect("the record of links").push(linked);
            self.inner.child_spec(request).await
        })
    }
}

/// Builds as [`TestChildSpecs`] does, after `delay`.
struct SlowBuild {
    inner: TestChildSpecs,
    delay: Duration,
}

impl ChildSpecSource for SlowBuild {
    fn child_spec(&self, request: ChildSpecRequest) -> ChildSpecFuture<'_> {
        Box::pin(async move {
            tokio::time::sleep(self.delay).await;
            self.inner.child_spec(request).await
        })
    }
}

/// Builds as [`TestChildSpecs`] does until its call `refused_from`; that
/// call and every later one gives no answer.
struct RefusedFromCall {
    inner: TestChildSpecs,
    refused_from: usize,
    calls: std::sync::atomic::AtomicUsize,
}

impl ChildSpecSource for RefusedFromCall {
    fn child_spec(&self, request: ChildSpecRequest) -> ChildSpecFuture<'_> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        match call >= self.refused_from {
            true => Box::pin(async move {
                Err(ChildSpecUnavailable::NotRun {
                    subject: format!("the build of node {}", request.task_index),
                    cause: "the test source refuses it".to_owned(),
                })
            }),
            false => self.inner.child_spec(request),
        }
    }
}

/// A step that owes two child starts past one unit commits the first
/// `MAX_CHILD_STARTS_PER_UNIT` before the next build runs, then starts the
/// rest in one unit after the commit.
#[tokio::test]
async fn a_step_past_one_unit_commits_each_chunk_before_the_next_builds() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let count = unit_count() + 2;
    let (workflow_id, task_id) = seed_fan_out(&pool, count).await;
    let children = CommittedLinksAtEachBuild {
        inner: children_with_child(),
        pool: &pool,
        workflow_id,
        seen: std::sync::Mutex::new(Vec::new()),
    };

    let committed = node_finish_in_transaction(&broker, task_id, false, &children)
        .await
        .expect("phase 2");

    assert_eq!(committed.disposition, NodeFinishDisposition::Applied);
    let unit = i64::from(unit_count());
    let mut expected = vec![0_i64; MAX_CHILD_STARTS_PER_UNIT];
    expected.extend([unit, unit]);
    assert_eq!(
        *children.seen.lock().expect("the record of links"),
        expected,
        "the builds of the first unit see no link; those after its commit see its links"
    );
    for index in 1..=count {
        assert_child_started(&pool, workflow_id, index, 0).await;
    }
}

/// A step whose child builds take longer in sum than the bound of one unit
/// starts every child: each unit stops taking child starts at half its
/// bound and commits, and the next unit goes on.
#[tokio::test]
async fn a_step_whose_builds_outlast_one_unit_starts_every_child() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = PostgresBroker::connect_worker_with_loops(
        &crate::core::config::PostgresConfig::from_database_url(pool.url()),
        crate::db::LoopWork::WorkerParent {
            runner_heartbeat_interval: Duration::from_secs(2),
        },
        crate::ClientFamily::Rust,
    )
    .await
    .expect("the broker of a worker with a unit bound of 2 s");
    let (workflow_id, task_id) = seed_fan_out(&pool, 4).await;
    let children = SlowBuild {
        inner: children_with_child(),
        delay: Duration::from_millis(600),
    };

    let committed = node_finish_in_transaction(&broker, task_id, false, &children)
        .await
        .expect("phase 2 within the bound of each unit");

    assert_eq!(committed.disposition, NodeFinishDisposition::Applied);
    for index in 1..=4 {
        assert_child_started(&pool, workflow_id, index, 0).await;
    }
}

/// A unit after the commit that fails leaves its nodes READY with no child;
/// the step and the first unit's children stay committed. A drive of those
/// nodes whose unit fails again ends `LeftReady` with the failure, and the
/// recovery pass of the tree starts them.
#[tokio::test]
async fn a_failed_unit_after_the_commit_leaves_its_nodes_ready_for_recovery() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let count = unit_count() + 2;
    let (workflow_id, task_id) = seed_fan_out(&pool, count).await;
    let children = RefusedFromCall {
        inner: children_with_child(),
        refused_from: MAX_CHILD_STARTS_PER_UNIT + 1,
        calls: std::sync::atomic::AtomicUsize::new(0),
    };

    let committed = node_finish_in_transaction(&broker, task_id, false, &children)
        .await
        .expect("the step and its first unit commit");

    assert_eq!(committed.disposition, NodeFinishDisposition::Applied);
    assert_eq!(node(&pool, workflow_id, 0).await.0, "COMPLETED");
    for index in 1..=unit_count() {
        assert_child_started(&pool, workflow_id, index, 0).await;
    }
    assert_eq!(
        ready_unstarted_nodes(&pool, workflow_id).await,
        vec![count - 1, count]
    );
    let mut left = DeferredChildStarts::default();
    left.add(DeferredWorkflowNodes {
        workflow_id,
        task_indexes: vec![count - 1, count],
    });

    let drive = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        left,
        &children,
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;

    assert!(
        matches!(
            &drive.outcome,
            DeferredChildStartsOutcome::LeftReady {
                nodes: 2,
                cause: LeftReadyCause::UnitFailed(error),
            } if matches!(**error, WorkflowError::ChildSpecSource(_))
        ),
        "{:?}",
        drive.outcome
    );
    assert_eq!(
        ready_unstarted_nodes(&pool, workflow_id).await,
        vec![count - 1, count]
    );

    let report = recover_workflow_tree(
        &broker,
        &children_with_child(),
        workflow_id,
        DriveBudget::OneUnitDeadline,
    )
    .await
    .expect("the recovery pass of the tree");

    assert_eq!(report.case1_5_subworkflow_started, 2);
    for index in 1..=count {
        assert_child_started(&pool, workflow_id, index, 0).await;
    }
}

/// A deferred chunk whose nodes another unit started is done: its unit
/// answers STALE and writes nothing.
#[tokio::test]
async fn a_deferred_chunk_that_another_unit_started_is_done() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    let child = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_workflow(&pool, child, "ACTIVE", Some(workflow_id), None).await;
    seed_subworkflow_node(
        &pool,
        workflow_id,
        1,
        "RUNNING",
        "{}",
        Some(child),
        CHILD_KEY,
    )
    .await;
    let mut deferred = DeferredChildStarts::default();
    deferred.add(DeferredWorkflowNodes {
        workflow_id,
        task_indexes: vec![1],
    });

    let drive = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        deferred,
        &children_with_child(),
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;

    assert!(
        matches!(
            drive.outcome,
            DeferredChildStartsOutcome::AllRan { units: 1 }
        ),
        "{:?}",
        drive.outcome
    );
    assert!(drive.parent_advances.is_empty());
    assert_eq!(
        node(&pool, workflow_id, 1).await,
        ("RUNNING".to_owned(), Some(child))
    );
}

/// A deferred chunk of a paused workflow is left to the resume: its unit
/// answers NOT_RUNNING and writes nothing, and the resume starts the child.
#[tokio::test]
async fn a_deferred_chunk_of_a_paused_workflow_is_left_to_the_resume() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_subworkflow_node(&pool, workflow_id, 1, "READY", "{}", None, CHILD_KEY).await;
    assert!(pause_workflow(&broker, workflow_id).await.expect("pause"));
    let mut deferred = DeferredChildStarts::default();
    deferred.add(DeferredWorkflowNodes {
        workflow_id,
        task_indexes: vec![1],
    });

    let drive = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        deferred,
        &children_with_child(),
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;

    assert!(
        matches!(
            drive.outcome,
            DeferredChildStartsOutcome::AllRan { units: 1 }
        ),
        "{:?}",
        drive.outcome
    );
    assert_eq!(ready_unstarted_nodes(&pool, workflow_id).await, vec![1]);
    assert!(
        resume_client_workflow(&broker, workflow_id, &children_with_child())
            .await
            .expect("resume")
    );
    assert_child_started(&pool, workflow_id, 1, 0).await;
}

/// A deferred chunk of a workflow that does not exist is done: its unit
/// answers NOT_FOUND.
#[tokio::test]
async fn a_deferred_chunk_of_a_missing_workflow_is_done() {
    let broker = test_broker().await;
    let mut deferred = DeferredChildStarts::default();
    deferred.add(DeferredWorkflowNodes {
        workflow_id: Uuid::new_v4(),
        task_indexes: vec![1],
    });

    let drive = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        deferred,
        &children_with_child(),
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;

    assert!(
        matches!(
            drive.outcome,
            DeferredChildStartsOutcome::AllRan { units: 1 }
        ),
        "{:?}",
        drive.outcome
    );
}

/// A drive at its bound of units ends with the rest READY with no child,
/// and a later drive starts them; a drive with nothing deferred runs no
/// unit.
#[tokio::test]
async fn a_drive_at_its_unit_bound_leaves_the_rest_ready() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let mut deferred = DeferredChildStarts::default();
    for workflow_id in [first, second] {
        seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
        seed_subworkflow_node(&pool, workflow_id, 1, "READY", "{}", None, CHILD_KEY).await;
        deferred.add(DeferredWorkflowNodes {
            workflow_id,
            task_indexes: vec![1],
        });
    }

    let drive = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        deferred,
        &children_with_child(),
        1,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;

    assert!(
        matches!(
            drive.outcome,
            DeferredChildStartsOutcome::LeftReady {
                nodes: 1,
                cause: LeftReadyCause::DriveBound { bound: 1 },
            }
        ),
        "{:?}",
        drive.outcome
    );
    assert_child_started(&pool, first, 1, 0).await;
    assert_eq!(ready_unstarted_nodes(&pool, second).await, vec![1]);
    let mut rest = DeferredChildStarts::default();
    rest.add(DeferredWorkflowNodes {
        workflow_id: second,
        task_indexes: vec![1],
    });

    let later = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        rest,
        &children_with_child(),
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;

    assert!(
        matches!(
            later.outcome,
            DeferredChildStartsOutcome::AllRan { units: 1 }
        ),
        "{:?}",
        later.outcome
    );
    assert_child_started(&pool, second, 1, 0).await;

    let nothing = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        DeferredChildStarts::default(),
        &children_with_child(),
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;
    assert!(
        matches!(nothing.outcome, DeferredChildStartsOutcome::NoneDeferred),
        "{:?}",
        nothing.outcome
    );
}

/// A deferred chunk whose nodes recovery took in part: the unit of the
/// chunk promotes the READY rest (`APPLIED`) and starts its child; the node
/// that another unit started stays as it is.
#[tokio::test]
async fn a_deferred_chunk_that_recovery_took_in_part_starts_the_rest() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    let child = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_workflow(&pool, child, "ACTIVE", Some(workflow_id), None).await;
    seed_subworkflow_node(
        &pool,
        workflow_id,
        1,
        "RUNNING",
        "{}",
        Some(child),
        CHILD_KEY,
    )
    .await;
    seed_subworkflow_node(&pool, workflow_id, 2, "READY", "{}", None, CHILD_KEY).await;
    let mut deferred = DeferredChildStarts::default();
    deferred.add(DeferredWorkflowNodes {
        workflow_id,
        task_indexes: vec![1, 2],
    });

    let drive = start_deferred_child_starts(
        &broker,
        CheckoutClass::Batch,
        deferred,
        &children_with_child(),
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::UnitCountOnly,
        &Unfenced,
    )
    .await;

    assert!(
        matches!(
            drive.outcome,
            DeferredChildStartsOutcome::AllRan { units: 1 }
        ),
        "{:?}",
        drive.outcome
    );
    assert_eq!(
        node(&pool, workflow_id, 1).await,
        ("RUNNING".to_owned(), Some(child))
    );
    assert_child_started(&pool, workflow_id, 2, 0).await;
}

// ---------------------------------------------------------------------------
// The time budget of a drive in recovery
// ---------------------------------------------------------------------------

/// The unit bound of the time budget tests: one runner heartbeat interval of
/// a worker broker. A drive with [`DriveBudget::OneUnitDeadline`] has the
/// same budget.
const BUDGET_UNIT_BOUND: Duration = Duration::from_secs(2);

/// The build time of one child in the time budget tests. A unit with the
/// whole bound takes two child starts: after the first, 1.4 s of 2 s is
/// left (more than half); after the second, 0.8 s (half or less). A drive
/// then has 0.8 s of its budget left after its first unit, so it starts no
/// second unit.
const BUDGET_SLOW_BUILD: Duration = Duration::from_millis(600);

/// The owed child starts of the time budget tests: four units of two child
/// starts each, which need more than one budget.
const BUDGET_FAN_OUT: i32 = 8;

/// A broker of a worker whose unit bound is [`BUDGET_UNIT_BOUND`].
async fn budget_worker_broker(pool: &TestPool) -> PostgresBroker {
    PostgresBroker::connect_worker_with_loops(
        &crate::core::config::PostgresConfig::from_database_url(pool.url()),
        crate::db::LoopWork::WorkerParent {
            runner_heartbeat_interval: BUDGET_UNIT_BOUND,
        },
        crate::ClientFamily::Rust,
    )
    .await
    .expect("the broker of a worker with a unit bound of 2 s")
}

/// The builds of the time budget tests: [`BUDGET_SLOW_BUILD`] each.
fn budget_slow_builds() -> SlowBuild {
    SlowBuild {
        inner: children_with_child(),
        delay: BUDGET_SLOW_BUILD,
    }
}

/// The sub-workflow nodes 1 to `count` of `workflow_id` after a drive that
/// stopped at its time budget: the nodes 1 to `started` have their child,
/// with `at_least <= started < count`, and the nodes after `started` are
/// READY with no child. Returns `started`.
async fn assert_started_then_left_ready(
    pool: &TestPool,
    workflow_id: Uuid,
    count: i32,
    at_least: i32,
) -> i32 {
    let left = ready_unstarted_nodes(pool, workflow_id).await;
    let started = count - i32::try_from(left.len()).expect("the count fits i32");
    assert!(
        (at_least..count).contains(&started),
        "the drive started {started} of {count} child starts; it must start at least \
         {at_least} and stop at its budget with nodes left (READY: {left:?})"
    );
    assert_eq!(left, ((started + 1)..=count).collect::<Vec<i32>>());
    for index in 1..=started {
        assert_child_started(pool, workflow_id, index, 0).await;
    }
    started
}

/// A drive with a time budget of one unit deadline stops once half of its
/// budget is used (`BudgetUsed`), and the nodes that it did not start stay
/// READY with no child. With no budget, the same drive runs four units.
#[tokio::test]
async fn a_drive_with_a_time_budget_stops_at_it_and_leaves_the_rest_ready() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = budget_worker_broker(&pool).await;
    let workflow_id = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    for index in 1..=BUDGET_FAN_OUT {
        seed_subworkflow_node(&pool, workflow_id, index, "READY", "{}", None, CHILD_KEY).await;
    }
    let mut deferred = DeferredChildStarts::default();
    deferred.add(DeferredWorkflowNodes {
        workflow_id,
        task_indexes: (1..=BUDGET_FAN_OUT).collect(),
    });

    let drive = start_deferred_child_starts(
        &broker,
        CheckoutClass::Reserved,
        deferred,
        &budget_slow_builds(),
        MAX_DEFERRED_CHILD_START_UNITS,
        DriveBudget::OneUnitDeadline,
        &Unfenced,
    )
    .await;

    let started = assert_started_then_left_ready(&pool, workflow_id, BUDGET_FAN_OUT, 1).await;
    let left = usize::try_from(BUDGET_FAN_OUT - started).expect("a count of nodes");
    assert!(
        matches!(
            &drive.outcome,
            DeferredChildStartsOutcome::LeftReady {
                nodes,
                cause: LeftReadyCause::BudgetUsed { budget },
            } if *nodes == left && *budget == BUDGET_UNIT_BOUND
        ),
        "{:?}",
        drive.outcome
    );
}

/// Phase-2 recovery of a step that owes more child starts than one unit
/// takes: the units after the step's commit stop at their time budget of
/// one unit deadline, because the reaper runs the pass under its gate. The
/// nodes left are READY with no child, and the next workflow recovery pass
/// starts them (case 1.5).
#[tokio::test]
async fn a_phase_two_recovery_drive_stops_at_its_budget_and_leaves_the_rest_ready() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = budget_worker_broker(&pool).await;
    let (workflow_id, _task_id) = seed_fan_out(&pool, BUDGET_FAN_OUT).await;

    let summary =
        drive_phase2_recovery_with(&broker, &budget_slow_builds(), 0, GLOBAL_SCAN_ROW_CAP, 3)
            .await
            .expect("the phase-2 recovery pass");

    assert_eq!(
        (summary.considered, summary.applied, summary.failed),
        (1, 1, 0),
        "{summary:?}"
    );
    assert_eq!(node(&pool, workflow_id, 0).await.0, "COMPLETED");
    let started = assert_started_then_left_ready(&pool, workflow_id, BUDGET_FAN_OUT, 2).await;

    let report = recover_stuck_workflows_observed_with(&broker, &children_with_child(), 3)
        .await
        .expect("the workflow recovery pass");

    assert_eq!(
        i64::from(report.case1_5_subworkflow_started),
        i64::from(BUDGET_FAN_OUT - started)
    );
    for index in 1..=BUDGET_FAN_OUT {
        assert_child_started(&pool, workflow_id, index, 0).await;
    }
}

/// Workflow recovery of a parent node whose child ended (case 1.6), whose
/// advance promotes more sub-workflow nodes than one unit takes: the units
/// after the advance's commit stop at their time budget, and the nodes left
/// are READY with no child for case 1.5 of a later pass.
#[tokio::test]
async fn a_workflow_recovery_drive_stops_at_its_budget_and_leaves_the_rest_ready() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = budget_worker_broker(&pool).await;
    let parent = Uuid::new_v4();
    let ended_child = Uuid::new_v4();
    seed_workflow(&pool, parent, "ACTIVE", None, None).await;
    seed_workflow(
        &pool,
        ended_child,
        "COMPLETED",
        Some(parent),
        Some(r#"{"__h_task_result__":true,"ok":1,"err":null}"#),
    )
    .await;
    seed_subworkflow_node(
        &pool,
        parent,
        0,
        "RUNNING",
        "{}",
        Some(ended_child),
        CHILD_KEY,
    )
    .await;
    for index in 1..=BUDGET_FAN_OUT {
        seed_subworkflow_node(&pool, parent, index, "PENDING", "{0}", None, CHILD_KEY).await;
    }

    let report = recover_stuck_workflows_observed_with(&broker, &budget_slow_builds(), 3)
        .await
        .expect("the workflow recovery pass");

    assert_eq!(report.case1_6_subworkflow_completed, 1, "{report:?}");
    assert_eq!(node(&pool, parent, 0).await.0, "COMPLETED");
    assert_started_then_left_ready(&pool, parent, BUDGET_FAN_OUT, 2).await;
}

/// A resume of a paused parent whose sub-workflow node has an ended child,
/// and whose advance promotes more sub-workflow nodes than one unit takes:
/// the tree recovery pass of the resume (case 1.6) owes the child starts,
/// and the resume returns after its last unit, with no time budget on the
/// units. No node is left READY with no child.
#[tokio::test]
async fn a_resume_starts_every_owed_child_start_before_it_returns() {
    let pool = crate::test_support::migrated_pool().await;
    let broker = budget_worker_broker(&pool).await;
    let parent = Uuid::new_v4();
    let ended_child = Uuid::new_v4();
    seed_workflow(&pool, parent, "PAUSED", None, None).await;
    seed_workflow(
        &pool,
        ended_child,
        "COMPLETED",
        Some(parent),
        Some(r#"{"__h_task_result__":true,"ok":1,"err":null}"#),
    )
    .await;
    seed_subworkflow_node(
        &pool,
        parent,
        0,
        "RUNNING",
        "{}",
        Some(ended_child),
        CHILD_KEY,
    )
    .await;
    for index in 1..=BUDGET_FAN_OUT {
        seed_subworkflow_node(&pool, parent, index, "PENDING", "{0}", None, CHILD_KEY).await;
    }

    let resumed = resume_client_workflow(&broker, parent, &budget_slow_builds())
        .await
        .expect("resume");

    assert!(resumed);
    assert_eq!(node(&pool, parent, 0).await.0, "COMPLETED");
    assert_eq!(
        ready_unstarted_nodes(&pool, parent).await,
        Vec::<i32>::new()
    );
    for index in 1..=BUDGET_FAN_OUT {
        assert_child_started(&pool, parent, index, 0).await;
    }
}

/// An ENQUEUED task node at `index` of `workflow_id`, with its start time
/// and the task `task_id`: a task node that is not a child start.
async fn seed_enqueued_task_node(pool: &TestPool, workflow_id: Uuid, index: i32, task_id: Uuid) {
    sql::query(
        "INSERT INTO horsies_graph_nodes (
             downstream_child_graph, id, run_id, node_index, node_id, task_name, input,
             queue_name, priority, dependencies, allow_failed_dependencies, join_type, status,
             node_kind, task_id, created_at, started_at, max_retries, execution,
             retention_class_key
         ) VALUES (
             'NONE', $1, $2, $3, $4, 'child_start_enqueued', '{}', 'default', 100, '{}',
             'NONE', 'all', 'ENQUEUED', 'TASK', $5, NOW(), NOW(), 0, 'ISOLATED', 'standard_30d'
         )",
    )
    .bind(Uuid::new_v4())
    .bind(workflow_id)
    .bind(index)
    .bind(format!("node_{index}"))
    .bind(task_id)
    .execute(pool)
    .await
    .expect("seed an ENQUEUED task node");
}

/// The deferral writes READY with no start time only for an ENQUEUED
/// sub-workflow node with no child; a linked node, a RUNNING task node and
/// an ENQUEUED task node of the given indexes stay as they are.
#[tokio::test]
async fn the_deferral_writes_ready_only_for_an_owed_child_start() {
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    let child = Uuid::new_v4();
    let task_id = Uuid::new_v4();
    let enqueued_task_id = Uuid::new_v4();
    seed_workflow(&pool, workflow_id, "ACTIVE", None, None).await;
    seed_workflow(&pool, child, "ACTIVE", Some(workflow_id), None).await;
    seed_running_task_node(&pool, workflow_id, task_id).await;
    seed_subworkflow_node(&pool, workflow_id, 1, "ENQUEUED", "{}", None, CHILD_KEY).await;
    seed_enqueued_task_node(&pool, workflow_id, 3, enqueued_task_id).await;
    seed_subworkflow_node(
        &pool,
        workflow_id,
        2,
        "RUNNING",
        "{}",
        Some(child),
        CHILD_KEY,
    )
    .await;
    sql::query(
        "UPDATE horsies_graph_nodes SET started_at = NOW()
         WHERE run_id = $1 AND node_index = 1",
    )
    .bind(workflow_id)
    .execute(&pool)
    .await
    .expect("give the owed node its start time");

    let written: Vec<i32> =
        sql::query_scalar("SELECT horsies_run_child_starts_defer($1, ARRAY[0, 1, 2, 3, 9])")
            .bind(workflow_id)
            .fetch_one(&pool)
            .await
            .expect("the deferral");

    assert_eq!(written, vec![1]);
    assert_eq!(ready_unstarted_nodes(&pool, workflow_id).await, vec![1]);
    assert_eq!(node(&pool, workflow_id, 0).await.0, "RUNNING");
    assert_eq!(
        node(&pool, workflow_id, 2).await,
        ("RUNNING".to_owned(), Some(child))
    );
    let (status, task, started): (String, Option<Uuid>, bool) = sql::query_as(
        "SELECT status, task_id, started_at IS NOT NULL FROM horsies_graph_nodes
         WHERE run_id = $1 AND node_index = 3",
    )
    .bind(workflow_id)
    .fetch_one(&pool)
    .await
    .expect("read the ENQUEUED task node");
    assert_eq!(
        (status.as_str(), task, started),
        ("ENQUEUED", Some(enqueued_task_id), true),
        "a task node is not a child start, also when it is ENQUEUED"
    );
    let again: Vec<i32> = sql::query_scalar("SELECT horsies_run_child_starts_defer($1, ARRAY[1])")
        .bind(workflow_id)
        .fetch_one(&pool)
        .await
        .expect("the deferral again");
    assert!(again.is_empty(), "a READY node is not owed: {again:?}");
}

/// The deferral refuses a NULL workflow id, no index, a NULL index and a
/// repeated index with 22023, and writes nothing.
#[tokio::test]
async fn the_deferral_refuses_bad_arguments() {
    let pool = crate::test_support::migrated_pool().await;
    for call in [
        "SELECT horsies_run_child_starts_defer(NULL, ARRAY[1])",
        "SELECT horsies_run_child_starts_defer(gen_random_uuid(), ARRAY[]::integer[])",
        "SELECT horsies_run_child_starts_defer(gen_random_uuid(), ARRAY[1, NULL])",
        "SELECT horsies_run_child_starts_defer(gen_random_uuid(), ARRAY[1, 1])",
    ] {
        let refused = sql::query(call)
            .execute(&pool)
            .await
            .expect_err("the deferral refuses the arguments");
        assert_eq!(refused.sqlstate(), Some("22023"), "{call}: {refused:?}");
    }
}

// ---------------------------------------------------------------------------
// The fence of a drive in a fenced pass
// ---------------------------------------------------------------------------

/// A fenced phase-2 recovery pass whose fence admits three units (the
/// discovery read, the count read and the main unit of the record) and
/// refuses the next one. The record's step owes two child starts more than
/// its main unit takes, so the drive after its commit asks the fence before
/// its first unit, and the refused unit does not run. The step and the
/// children of the main unit stay committed. The two deferred nodes stay
/// READY with no child, and the next workflow recovery pass starts them
/// (case 1.5).
#[tokio::test]
async fn a_fenced_pass_whose_fence_refuses_after_the_main_unit_leaves_the_deferred_nodes_ready() {
    let broker = test_broker().await;
    let pool = crate::test_support::migrated_pool().await;
    let count = unit_count() + 2;
    let (workflow_id, _task_id) = seed_fan_out(&pool, count).await;
    let fence = AdmitFirstUnits::new(3);

    let pass = drive_phase2_recovery_under(
        &broker,
        &children_with_child(),
        0,
        GLOBAL_SCAN_ROW_CAP,
        3,
        &fence,
    )
    .await
    .expect("the fenced phase-2 recovery pass");

    let summary = match pass {
        Fenced::Ran(summary) => summary,
        Fenced::Stopped(refusal) => panic!(
            "the pass has no unit after the drive of its only record; it stopped with {refusal:?}"
        ),
    };
    assert_eq!(
        (summary.considered, summary.applied, summary.failed),
        (1, 1, 0),
        "{summary:?}"
    );
    assert_eq!(
        fence.asked(),
        4,
        "the drive asks the fence before its first unit"
    );
    assert_eq!(node(&pool, workflow_id, 0).await.0, "COMPLETED");
    for index in 1..=unit_count() {
        assert_child_started(&pool, workflow_id, index, 0).await;
    }
    assert_eq!(
        ready_unstarted_nodes(&pool, workflow_id).await,
        vec![count - 1, count]
    );

    let report = recover_stuck_workflows_observed_with(&broker, &children_with_child(), 3)
        .await
        .expect("the workflow recovery pass");

    assert_eq!(report.case1_5_subworkflow_started, 2, "{report:?}");
    for index in 1..=count {
        assert_child_started(&pool, workflow_id, index, 0).await;
    }
}
