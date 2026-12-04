//! Layer 7: sub-workflows on every read surface (Python
//! `clients/python/tests/e2e/test_layer7_subworkflows.py`). The parent specs are built by
//! graph workflow builders that each test registers on its app in the test
//! process; their children are the builders of
//! `horsies_test_worker::tasks::subworkflow`, which every process of the
//! instance registers, so the worker builds each child from its registry.

use std::fmt::Debug;
use std::time::Duration;

use horsies::{
    CustomCode, CustomErrorCode, GraphWorkflowHandle, GraphWorkflowSpec, GraphWorkflowSpecBuilder,
    HorsiesError, NoGraphOutput, NodeKey, NodeResult, OnError, SubWorkflowFailure, SuccessCase,
    SuccessPolicy, TaskNode, TaskOutcome, TypedNodeRef, WorkflowNodeStatus, WorkflowStatus,
};
use horsies_test_support::rows::{self, NodeRow};
use horsies_test_support::tokio_postgres::Client;
use horsies_test_worker::harness::{within, Suite};
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::subworkflow::{self, Pet, SUB_OK_VALUE};
use horsies_test_worker::tasks::workflow::{self, WfCode};
use serde::de::DeserializeOwned;
use serde_json::json;
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");

/// The longest wait for a workflow to end, or to pause.
const WORKFLOW_WAIT: Duration = Duration::from_secs(30);

/// Add `node` to `spec`, a graph workflow spec builder of the suite's app.
/// The app registers every task of the test binary, so a refusal is a defect
/// of the test.
fn add<T: 'static, I: 'static>(
    spec: &mut GraphWorkflowSpecBuilder,
    node: TaskNode<T, I>,
) -> TypedNodeRef<T> {
    spec.task(node)
        .expect("the app of the suite registers the task of the node")
}

/// Register the graph workflow builder `e2e_layer7_<name>` on the suite's app,
/// with `build` as its build (Python `_workflow_spec(name, ...)`), and start
/// it. The builder has no input.
async fn start<T, F>(suite: &mut Suite, name: &str, build: F) -> GraphWorkflowHandle<T>
where
    T: DeserializeOwned + 'static,
    F: Fn(GraphWorkflowSpecBuilder) -> Result<GraphWorkflowSpec<T>, HorsiesError>
        + Send
        + Sync
        + 'static,
{
    let builder_name = format!("e2e_layer7_{name}");
    let builder = suite
        .app
        .register_graph_workflow_builder(
            builder_name.as_str(),
            move |spec: GraphWorkflowSpecBuilder, (): ()| build(spec),
        )
        .unwrap_or_else(|refused| panic!("register the builder {builder_name}: {refused}"));
    builder
        .start(())
        .await
        .unwrap_or_else(|refused| panic!("start the workflow: {refused}"))
}

/// The nodes of a workflow once it ended with `status`.
async fn ended_nodes<T>(
    suite: &Suite,
    handle: &GraphWorkflowHandle<T>,
    status: &str,
) -> Vec<NodeRow> {
    let client = suite.client().await;
    let ended = rows::wait_for_workflow_end(&client, handle.run_id(), WORKFLOW_WAIT).await;
    assert_eq!(ended, status, "the workflow status");
    rows::workflow_nodes(&client, handle.run_id()).await
}

/// The outcome of a workflow that ended.
async fn outcome<T: DeserializeOwned + 'static>(
    handle: &GraphWorkflowHandle<T>,
) -> TaskOutcome<T, CustomCode> {
    handle
        .get(within(WORKFLOW_WAIT))
        .await
        .expect("read the workflow")
}

/// The output of a workflow that completed.
async fn output<T: DeserializeOwned + Debug + 'static>(handle: &GraphWorkflowHandle<T>) -> T {
    match outcome(handle).await {
        TaskOutcome::Succeeded(value) => value,
        TaskOutcome::Failed(error) => panic!("the workflow failed: {error:?}"),
    }
}

/// The child workflow of a sub-workflow node that started it.
fn child_of(node: &NodeRow) -> Uuid {
    node.sub_workflow_id
        .unwrap_or_else(|| panic!("node {} has no child workflow", node.task_index))
}

/// The sub-workflow failure of `outcome` (Python `_assert_subworkflow_error`):
/// the code `CHILD_RUN_FAILED`, the child `child_id`, which FAILED with at
/// least one failed task.
fn subworkflow_failure<T: Debug, E: CustomErrorCode + Debug>(
    outcome: &TaskOutcome<T, E>,
    child_id: Uuid,
) -> &SubWorkflowFailure {
    let TaskOutcome::Failed(error) = outcome else {
        panic!("expected a sub-workflow failure, got {outcome:?}");
    };
    assert_eq!(error.code().as_str(), "CHILD_RUN_FAILED");
    let failure = error
        .sub_workflow()
        .unwrap_or_else(|| panic!("the error {error:?} is not a sub-workflow failure"));
    assert_eq!(failure.sub_workflow_id, child_id);
    assert_eq!(failure.sub_workflow_summary.status, WorkflowStatus::Failed);
    assert!(
        failure.sub_workflow_summary.failed_nodes >= 1,
        "the child has a failed task: {failure:?}"
    );
    failure
}

/// The place of one workflow in its tree.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TreeRow {
    id: Uuid,
    status: String,
    parent_workflow_id: Option<Uuid>,
    parent_task_index: Option<i32>,
    depth: i32,
    root_workflow_id: Option<Uuid>,
}

/// The workflow `root` and its descendants, by depth (Python
/// `_workflow_tree_rows`).
async fn tree(client: &Client, root: Uuid) -> Vec<TreeRow> {
    client
        .query(
            "SELECT id, status::text, parent_run_id, parent_node_index, depth, \
             root_run_id FROM horsies_runs \
             WHERE id = $1 OR root_run_id = $1 ORDER BY depth, id",
            &[&root],
        )
        .await
        .unwrap_or_else(|error| panic!("read the tree of workflow {root}: {error}"))
        .iter()
        .map(|row| TreeRow {
            id: row.get(0),
            status: row.get(1),
            parent_workflow_id: row.get(2),
            parent_task_index: row.get(3),
            depth: row.get(4),
            root_workflow_id: row.get(5),
        })
        .collect()
}

/// The row of `workflow_id` in `rows`.
fn row_of(rows: &[TreeRow], workflow_id: Uuid) -> &TreeRow {
    rows.iter()
        .find(|row| row.id == workflow_id)
        .unwrap_or_else(|| panic!("no row of workflow {workflow_id} in {rows:?}"))
}

// ---------------------------------------------------------------------------
// One child on every read surface
// ---------------------------------------------------------------------------

/// Python: `test_layer7_subworkflows.py::test_subworkflow_success_full_surface_matrix`.
/// A child that completed reads the same through `get`, the node, the node
/// info with its summary, `result_for` and the child's row.
#[tokio::test]
#[serial]
async fn test_subworkflow_success_full_surface_matrix() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let client = suite.client().await;
    let handle = start::<i64, _>(&mut suite, "success_full_surface", |mut spec| {
        let node =
            spec.graph_workflow(subworkflow::sub_ok::node().node_id("e2e_sub_success_child"));
        spec.finish(node)
    })
    .await;
    let nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(output(&handle).await, SUB_OK_VALUE);

    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].status, "COMPLETED");
    let child_id = child_of(&nodes[0]);

    let infos = handle.nodes().await.expect("the node infos");
    assert_eq!(infos.len(), 1);
    let info = &infos[0];
    assert_eq!(info.status, WorkflowNodeStatus::Completed);
    assert_eq!(info.child_run_id, Some(child_id));
    let Some(NodeResult::Outcome(TaskOutcome::Succeeded(value))) = &info.result else {
        panic!("the node info has no ok result: {:?}", info.result);
    };
    assert_eq!(
        value.decode::<i64>().expect("the node value reads as i64"),
        SUB_OK_VALUE
    );
    let summary = info
        .child_run_summary
        .as_ref()
        .expect("the summary of the ended child");
    assert_eq!(summary.status, WorkflowStatus::Completed);
    let output = summary
        .output
        .as_ref()
        .expect("the output of the ended child");
    assert_eq!(
        output.decode::<i64>().expect("the output decodes as i64"),
        SUB_OK_VALUE
    );
    assert_eq!((summary.total_nodes, summary.completed_nodes), (1, 1));

    let by_node = handle
        .result_for::<i64, WfCode>(&NodeKey::new("e2e_sub_success_child"))
        .await
        .expect("read the node");
    assert_eq!(by_node, TaskOutcome::Succeeded(SUB_OK_VALUE));

    let rows = tree(&client, handle.run_id()).await;
    let child_row = row_of(&rows, child_id);
    assert_eq!(child_row.status, "COMPLETED");
    assert_eq!(child_row.parent_workflow_id, Some(handle.run_id()));
    assert_eq!(child_row.parent_task_index, Some(nodes[0].task_index));
    assert_eq!(child_row.depth, 1);
    assert_eq!(child_row.root_workflow_id, Some(handle.run_id()));
}

/// Python: `test_layer7_subworkflows.py::test_subworkflow_failure_fail_policy_preserves_error_everywhere`.
#[tokio::test]
#[serial]
async fn test_subworkflow_failure_fail_policy_preserves_error_everywhere() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let client = suite.client().await;
    let handle = start::<i64, _>(&mut suite, "failure_fail_policy", |mut spec| {
        let _policy = spec.on_error(OnError::Fail);
        let node =
            spec.graph_workflow(subworkflow::sub_fail::node().node_id("e2e_sub_failure_child"));
        spec.finish(node)
    })
    .await;
    let nodes = ended_nodes(&suite, &handle, "FAILED").await;

    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].status, "FAILED");
    let child_id = child_of(&nodes[0]);

    let by_node = handle
        .result_for::<i64, WfCode>(&NodeKey::new("e2e_sub_failure_child"))
        .await
        .expect("read the node");
    let _failure = subworkflow_failure(&by_node, child_id);

    let stored = rows::workflow_error(&client, handle.run_id()).await;
    assert!(
        stored
            .as_deref()
            .is_some_and(|error| error.contains(&child_id.to_string())),
        "the workflow error names the child: {stored:?}"
    );
    let _failure = subworkflow_failure(&outcome(&handle).await, child_id);

    let infos = handle.nodes().await.expect("the node infos");
    assert_eq!(infos.len(), 1);
    let info = &infos[0];
    assert_eq!(info.status, WorkflowNodeStatus::Failed);
    assert_eq!(info.child_run_id, Some(child_id));
    let summary = info
        .child_run_summary
        .as_ref()
        .expect("the summary of the ended child");
    assert_eq!(summary.status, WorkflowStatus::Failed);
    match &info.result {
        Some(NodeResult::Outcome(stored)) => {
            let _failure = subworkflow_failure(stored, child_id);
        }
        other => panic!("the node info has no readable result: {other:?}"),
    }
}

/// Python: `test_layer7_subworkflows.py::test_subworkflow_failure_pause_policy_preserves_error_after_resume`.
#[tokio::test]
#[serial]
async fn test_subworkflow_failure_pause_policy_preserves_error_after_resume() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let client = suite.client().await;
    let handle = start::<i64, _>(&mut suite, "failure_pause_policy", |mut spec| {
        let _policy = spec.on_error(OnError::Pause);
        let node =
            spec.graph_workflow(subworkflow::sub_fail::node().node_id("e2e_sub_pause_child"));
        spec.finish(node)
    })
    .await;
    rows::wait_for_workflow_status(&client, handle.run_id(), "PAUSED", WORKFLOW_WAIT).await;

    match outcome(&handle).await {
        TaskOutcome::Failed(error) => assert_eq!(error.code().as_str(), "RUN_PAUSED"),
        TaskOutcome::Succeeded(value) => panic!("the paused workflow read {value}"),
    }
    let parent = rows::workflow_node(&client, handle.run_id(), 0).await;
    assert_eq!(parent.status, "FAILED");
    let child_id = child_of(&parent);
    let by_node = handle
        .result_for::<i64, WfCode>(&NodeKey::new("e2e_sub_pause_child"))
        .await
        .expect("read the node");
    let _failure = subworkflow_failure(&by_node, child_id);
    let paused_error = rows::workflow_error(&client, handle.run_id()).await;
    assert!(
        paused_error
            .as_deref()
            .is_some_and(|error| error.contains(&child_id.to_string())),
        "the paused workflow stores the child's failure: {paused_error:?}"
    );

    assert!(
        handle.resume().await.expect("resume"),
        "the workflow resumed"
    );
    let _nodes = ended_nodes(&suite, &handle, "FAILED").await;
    let _failure = subworkflow_failure(&outcome(&handle).await, child_id);
}

// ---------------------------------------------------------------------------
// A child's result in the nodes after it
// ---------------------------------------------------------------------------

/// Python: `test_layer7_subworkflows.py::test_successful_subworkflow_is_available_through_workflow_ctx`.
#[tokio::test]
#[serial]
async fn test_successful_subworkflow_is_available_through_workflow_ctx() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let handle = start::<serde_json::Value, _>(&mut suite, "success_ctx_probe", |mut spec| {
        let node = spec
            .graph_workflow(subworkflow::sub_ok::node().node_id(subworkflow::SUCCESS_CTX_CHILD));
        let probe = add(
            &mut spec,
            subworkflow::sub_probe_success_ctx::node()
                .node_id("e2e_sub_success_ctx_probe")
                .waits_for(node)
                .graph_context_from([node]),
        );
        spec.finish(probe)
    })
    .await;
    let _nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(
        output(&handle).await,
        json!({
            "result_ok": true,
            "result_value": SUB_OK_VALUE,
            "result_error_code": null,
            "summary_status": "COMPLETED",
            "summary_output": SUB_OK_VALUE,
            "summary_completed_tasks": 1,
        })
    );
}

/// Python: `test_layer7_subworkflows.py::test_failed_subworkflow_flows_through_args_from_and_workflow_ctx`.
/// The node after a failed child reads the same sub-workflow failure
/// through `args_from` and through its context.
#[tokio::test]
#[serial]
async fn test_failed_subworkflow_flows_through_args_from_and_workflow_ctx() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let handle = start::<serde_json::Value, _>(&mut suite, "failure_args_ctx_probe", |mut spec| {
        let node = spec.graph_workflow(
            subworkflow::sub_fail::node().node_id(subworkflow::FAILURE_PROBE_CHILD),
        );
        let probe = add(
            &mut spec,
            subworkflow::sub_probe_failed_child::node()
                .node_id("e2e_sub_failure_probe")
                .arg_from(
                    subworkflow::sub_probe_failed_child::fields::child_result(),
                    node,
                )
                .graph_context_from([node])
                .allow_failed_dependencies(true),
        );
        let _policy = spec
            .success_policy(SuccessPolicy::new(vec![SuccessCase::new([probe])]).optional([node]));
        spec.finish(probe)
    })
    .await;
    let _nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(
        output(&handle).await,
        json!({
            "args_is_subworkflow_error": true,
            "args_error_code": "CHILD_RUN_FAILED",
            "ctx_is_subworkflow_error": true,
            "ids_match": true,
            "summary_status": "FAILED",
            "summary_failed_tasks": 1,
        })
    );
}

/// Python: `test_layer7_subworkflows.py::test_outputless_success_policy_keeps_failed_subworkflow_result`.
/// The outputless result holds the failure of the optional child.
#[tokio::test]
#[serial]
async fn test_outputless_success_policy_keeps_failed_subworkflow_result() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let handle = start::<NoGraphOutput, _>(&mut suite, "outputless_success_policy", |mut spec| {
        let required = add(
            &mut spec,
            workflow::mark::node()
                .node_id("e2e_sub_outputless_ok")
                .set(workflow::mark::fields::value(), "required_ok".to_owned())
                .expect("a mark input"),
        );
        let optional = spec
            .graph_workflow(subworkflow::sub_fail::node().node_id("e2e_sub_outputless_fail_child"));
        let _policy = spec.success_policy(
            SuccessPolicy::new(vec![SuccessCase::new([required])]).optional([optional]),
        );
        spec.finish_without_output()
    })
    .await;
    let nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(output(&handle).await, NoGraphOutput);
    let results = handle.results().await.expect("the node results");
    let Some(NodeResult::Outcome(TaskOutcome::Succeeded(required))) =
        results.get("e2e_sub_outputless_ok")
    else {
        panic!("the required child reads as Succeeded");
    };
    assert_eq!(
        required
            .decode::<String>()
            .expect("the required child's value decodes"),
        "required_ok"
    );
    let Some(NodeResult::Outcome(failed)) = results.get("e2e_sub_outputless_fail_child") else {
        panic!("the failed child has a stored result");
    };
    let _failure = subworkflow_failure(failed, child_of(&nodes[1]));
}

/// Python: `test_layer7_subworkflows.py::test_parallel_subworkflows_preserve_independent_success_and_failure`.
#[tokio::test]
#[serial]
async fn test_parallel_subworkflows_preserve_independent_success_and_failure() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated4).await;
    let handle = start::<NoGraphOutput, _>(&mut suite, "parallel_success_failure", |mut spec| {
        let ok =
            spec.graph_workflow(subworkflow::sub_ok::node().node_id("e2e_sub_parallel_ok_child"));
        let failing = spec
            .graph_workflow(subworkflow::sub_fail::node().node_id("e2e_sub_parallel_fail_child"));
        let _policy = spec
            .success_policy(SuccessPolicy::new(vec![SuccessCase::new([ok])]).optional([failing]));
        spec.finish_without_output()
    })
    .await;
    let nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0].status, "COMPLETED");
    assert_eq!(nodes[1].status, "FAILED");
    let (ok_child, failed_child) = (child_of(&nodes[0]), child_of(&nodes[1]));
    assert_ne!(ok_child, failed_child);

    let ok_read = handle
        .result_for::<i64, WfCode>(&NodeKey::new("e2e_sub_parallel_ok_child"))
        .await
        .expect("read the completed child node");
    assert_eq!(ok_read, TaskOutcome::Succeeded(SUB_OK_VALUE));
    let failed_read = handle
        .result_for::<i64, WfCode>(&NodeKey::new("e2e_sub_parallel_fail_child"))
        .await
        .expect("read the failed child node");
    let _failure = subworkflow_failure(&failed_read, failed_child);

    let infos = handle.nodes().await.expect("the node infos");
    let summaries: Vec<Option<WorkflowStatus>> = infos
        .iter()
        .map(|info| {
            info.child_run_summary
                .as_ref()
                .map(|summary| summary.status)
        })
        .collect();
    assert_eq!(
        summaries,
        vec![
            Some(WorkflowStatus::Completed),
            Some(WorkflowStatus::Failed)
        ]
    );
}

// ---------------------------------------------------------------------------
// Nested children
// ---------------------------------------------------------------------------

/// Python: `test_layer7_subworkflows.py::test_nested_subworkflow_success_records_depth_root_and_result`.
#[tokio::test]
#[serial]
async fn test_nested_subworkflow_success_records_depth_root_and_result() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let client = suite.client().await;
    let handle = start::<i64, _>(&mut suite, "nested_success", |mut spec| {
        let node = spec.graph_workflow(
            subworkflow::sub_nested_ok_middle::node().node_id("e2e_sub_nested_success_child"),
        );
        spec.finish(node)
    })
    .await;
    let _nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(output(&handle).await, SUB_OK_VALUE);

    let root_id = handle.run_id();
    let rows = tree(&client, root_id).await;
    assert_eq!(rows.len(), 3, "the root, the middle and the leaf: {rows:?}");
    let depths: Vec<i32> = rows.iter().map(|row| row.depth).collect();
    assert_eq!(depths, vec![0, 1, 2]);
    let (root, middle, leaf) = (row_of(&rows, root_id), &rows[1], &rows[2]);
    assert_eq!(root.parent_workflow_id, None);
    assert_eq!(middle.parent_workflow_id, Some(root_id));
    assert_eq!(middle.root_workflow_id, Some(root_id));
    assert_eq!(leaf.parent_workflow_id, Some(middle.id));
    assert_eq!(leaf.root_workflow_id, Some(root_id));
    assert_eq!(
        (middle.status.as_str(), leaf.status.as_str()),
        ("COMPLETED", "COMPLETED")
    );
}

/// Python: `test_layer7_subworkflows.py::test_nested_subworkflow_failure_surfaces_each_child_error`.
/// The root reads the failure of the middle child, and the middle child the
/// failure of the leaf.
#[tokio::test]
#[serial]
async fn test_nested_subworkflow_failure_surfaces_each_child_error() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let client = suite.client().await;
    let handle = start::<i64, _>(&mut suite, "nested_failure", |mut spec| {
        let node = spec.graph_workflow(
            subworkflow::sub_nested_fail_middle::node().node_id("e2e_sub_nested_failure_child"),
        );
        spec.finish(node)
    })
    .await;
    let nodes = ended_nodes(&suite, &handle, "FAILED").await;
    let middle_id = child_of(&nodes[0]);

    let root_outcome = outcome(&handle).await;
    let root_failure = subworkflow_failure(&root_outcome, middle_id);
    assert_eq!(root_failure.sub_workflow_summary.failed_nodes, 1);

    let middle = subworkflow::sub_nested_fail_middle::handle(&suite.app, middle_id);
    let middle_outcome = outcome(&middle).await;
    let middle_nodes = rows::workflow_nodes(&client, middle_id).await;
    let leaf_id = child_of(&middle_nodes[0]);
    let middle_failure = subworkflow_failure(&middle_outcome, leaf_id);
    assert_eq!(middle_failure.sub_workflow_summary.failed_nodes, 1);
    let middle_node = middle
        .result_for::<i64, WfCode>(&NodeKey::new("child"))
        .await
        .expect("read the node of the middle child");
    let _failure = subworkflow_failure(&middle_node, leaf_id);
}

// ---------------------------------------------------------------------------
// The params of `build_with`
// ---------------------------------------------------------------------------

/// Python: `test_layer7_subworkflows.py::test_subworkflow_build_with_args_from_receives_typed_task_result`.
#[tokio::test]
#[serial]
async fn test_subworkflow_build_with_args_from_receives_typed_task_result() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let handle = start::<i64, _>(&mut suite, "build_with_args_from", |mut spec| {
        let source = add(
            &mut spec,
            workflow::produce_int::node()
                .node_id("e2e_sub_param_source")
                .set(workflow::produce_int::fields::value(), 37)
                .expect("a produce input"),
        );
        let node = spec.graph_workflow(
            subworkflow::sub_param::node()
                .node_id("e2e_sub_param_child")
                .arg_from(subworkflow::sub_param::fields::value(), source),
        );
        spec.finish(node)
    })
    .await;
    let _nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(output(&handle).await, 37);
}

/// Python: `test_layer7_subworkflows.py::test_subworkflow_allow_failed_dependencies_passes_failed_task_result_to_build_with`.
#[tokio::test]
#[serial]
async fn test_subworkflow_allow_failed_dependencies_passes_failed_task_result_to_build_with() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let handle = start::<serde_json::Value, _>(
        &mut suite,
        "allow_failed_dependencies_to_build_with",
        |mut spec| {
            let source = add(
                &mut spec,
                workflow::fail_with::node()
                    .node_id("e2e_sub_failed_input_source")
                    .set(
                        workflow::fail_with::fields::error_code(),
                        "E2E_UPSTREAM_FAIL".to_owned(),
                    )
                    .expect("a fail input"),
            );
            let node = spec.graph_workflow(
                subworkflow::sub_failed_input::node()
                    .node_id("e2e_sub_failed_input_child")
                    .arg_from(subworkflow::sub_failed_input::fields::value(), source)
                    .allow_failed_dependencies(true),
            );
            let _policy = spec.success_policy(
                SuccessPolicy::new(vec![SuccessCase::new([node])]).optional([source]),
            );
            spec.finish(node)
        },
    )
    .await;
    let _nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(
        output(&handle).await,
        json!({
            "input_is_err": true,
            "input_error_code": "E2E_UPSTREAM_FAIL",
            "input_value": null,
        })
    );
}

/// Python: `test_layer7_subworkflows.py::test_subworkflow_static_kwargs_preserve_build_with_types`.
/// The static param keeps its variant through the stored form.
#[tokio::test]
#[serial]
async fn test_subworkflow_static_kwargs_preserve_build_with_types() {
    let mut suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let handle =
        start::<serde_json::Value, _>(&mut suite, "static_kwargs_preserve_types", |mut spec| {
            let node = spec.graph_workflow(
                subworkflow::sub_typed_kwarg::node()
                    .set(
                        subworkflow::sub_typed_kwarg::fields::pet(),
                        Pet::Dog {
                            name: "Ada".to_owned(),
                            bark_volume: 7,
                        },
                    )
                    .expect("a typed child node")
                    .node_id("e2e_sub_typed_kwarg_child"),
            );
            spec.finish(node)
        })
        .await;
    let _nodes = ended_nodes(&suite, &handle, "COMPLETED").await;
    assert_eq!(
        output(&handle).await,
        json!({
            "saw_dog_at_build": true,
            "type_name_at_build": "Dog",
            "kind_at_build": "dog",
            "bark_volume_at_build": 7,
        })
    );
}
