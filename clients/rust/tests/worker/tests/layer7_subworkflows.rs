//! Layer 7: sub-workflows (parent -> child graph, 3-level grandparent -> parent
//! -> child graph, failure propagation, and durable parent -> child graph) on a
//! live v0.9 worker.

use std::time::Duration;

use perennial::{DurableFunction, Graph, WaitError};
use perennial_test_worker::harness::{Must, Suite, end_join_not_met, failed, succeeded};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::subworkflow::{DurableParentWf, GrandparentGraph, ParentGraph};
use perennial_test_worker::tasks::workflow::{MaybeFailInput, WfCode};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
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
        .must("start parent graph");
    assert_eq!(succeeded(&suite.app, &parent.run, RESULT_WAIT).await, 10);

    // GrandparentGraph(4) -> Parent(4 -> 8) -> double -> 16
    let grand = suite
        .app
        .start(GrandparentGraph::call(MaybeFailInput {
            value: 4,
            should_fail: false,
        }))
        .await
        .must("start grandparent graph");
    assert_eq!(succeeded(&suite.app, &grand.run, RESULT_WAIT).await, 16);

    // Leaf child failure propagates up to ParentGraph
    let failing = suite
        .app
        .start(ParentGraph::call(MaybeFailInput {
            value: 5,
            should_fail: true,
        }))
        .await
        .must("start failing parent graph");
    end_join_not_met(&failed(&suite.app, &failing.run, RESULT_WAIT).await);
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
        .must("start durable parent");
    assert_eq!(succeeded(&suite.app, &ok_run.run, RESULT_WAIT).await, 112);

    let fail_run = suite
        .app
        .start(DurableParentWf::call(MaybeFailInput {
            value: 12,
            should_fail: true,
        }))
        .await
        .must("start failing durable parent");
    assert!(matches!(
        failed(&suite.app, &fail_run.run, RESULT_WAIT).await,
        WaitError::Failed(WfCode::UpstreamNotOk { .. })
    ));
}
