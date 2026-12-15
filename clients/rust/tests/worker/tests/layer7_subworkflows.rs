//! Layer 7: sub-workflows (parent -> child graph, 3-level grandparent -> parent
//! -> child graph, failure propagation, and durable parent -> child graph) on a
//! live v0.9 worker.

use std::time::Duration;

use horsies::{DurableFunction, Graph, WorkflowWaitError};
use horsies_test_worker::harness::Suite;
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::subworkflow::{DurableParentWf, GrandparentGraph, ParentGraph};
use horsies_test_worker::tasks::workflow::{MaybeFailInput, WfCode};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn test_nested_graph_subworkflows_and_failure_propagation() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    // ParentGraph(5) -> LeafChild(5) -> double -> 10
    let parent = suite
        .app
        .start(ParentGraph::call(MaybeFailInput {
            value: 5,
            should_fail: false,
        }))
        .await
        .expect("start parent graph");
    assert_eq!(
        suite
            .app
            .wait(&parent.run, RESULT_WAIT)
            .await
            .expect("parent graph completes"),
        10
    );

    // GrandparentGraph(4) -> Parent(4 -> 8) -> double -> 16
    let grand = suite
        .app
        .start(GrandparentGraph::call(MaybeFailInput {
            value: 4,
            should_fail: false,
        }))
        .await
        .expect("start grandparent graph");
    assert_eq!(
        suite
            .app
            .wait(&grand.run, RESULT_WAIT)
            .await
            .expect("grandparent graph completes"),
        16
    );

    // Leaf child failure propagates up to ParentGraph
    let failing = suite
        .app
        .start(ParentGraph::call(MaybeFailInput {
            value: 5,
            should_fail: true,
        }))
        .await
        .expect("start failing parent graph");
    assert!(matches!(
        suite.app.wait(&failing.run, RESULT_WAIT).await,
        Err(WorkflowWaitError::EndJoinNotMet(_))
    ));
}

#[tokio::test]
#[serial]
async fn test_durable_parent_runs_child_graph_success_and_failure() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    let ok_run = suite
        .app
        .start(DurableParentWf::call(MaybeFailInput {
            value: 12,
            should_fail: false,
        }))
        .await
        .expect("start durable parent");
    assert_eq!(
        suite
            .app
            .wait(&ok_run.run, RESULT_WAIT)
            .await
            .expect("durable parent completes"),
        112
    );

    let fail_run = suite
        .app
        .start(DurableParentWf::call(MaybeFailInput {
            value: 12,
            should_fail: true,
        }))
        .await
        .expect("start failing durable parent");
    assert!(matches!(
        suite.app.wait(&fail_run.run, RESULT_WAIT).await,
        Err(WorkflowWaitError::Failed(WfCode::UpstreamNotOk { .. }))
    ));
}
