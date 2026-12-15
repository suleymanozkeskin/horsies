//! Layer 4: workflow graph structures (diamond, quorum fan-out, AnyOf join,
//! failure propagation) on a live v0.9 worker.

use std::time::Duration;

use horsies::{Graph, WorkflowWaitError};
use horsies_test_worker::harness::Suite;
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::workflow::{
    AnyOfGraph, DiamondGraph, FanOutInput, FanOutQuorumGraph, MaybeFailInput,
};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn test_diamond_graph_completes_and_propagates_root_failure() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    // root(5) -> left(10), right(10) -> sum(20)
    let ok_run = suite
        .app
        .start(DiamondGraph::call(MaybeFailInput {
            value: 5,
            should_fail: false,
        }))
        .await
        .expect("start diamond graph");
    let out = suite
        .app
        .wait(&ok_run.run, RESULT_WAIT)
        .await
        .expect("diamond should complete");
    assert_eq!(out, 20);

    // root fails -> downstream skipped -> EndJoinNotMet
    let fail_run = suite
        .app
        .start(DiamondGraph::call(MaybeFailInput {
            value: 5,
            should_fail: true,
        }))
        .await
        .expect("start failing diamond");
    assert!(matches!(
        suite.app.wait(&fail_run.run, RESULT_WAIT).await,
        Err(WorkflowWaitError::EndJoinNotMet(_))
    ));
}

#[tokio::test]
#[serial]
async fn test_quorum_and_anyof_joins() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    // Quorum 2 of 3 met (2 succeed, 1 fails)
    let met = suite
        .app
        .start(FanOutQuorumGraph::call(FanOutInput {
            items: vec![
                MaybeFailInput {
                    value: 10,
                    should_fail: false,
                },
                MaybeFailInput {
                    value: 20,
                    should_fail: true,
                },
                MaybeFailInput {
                    value: 30,
                    should_fail: false,
                },
            ],
            quorum: 2,
        }))
        .await
        .expect("start quorum met");
    let summary = suite
        .app
        .wait(&met.run, RESULT_WAIT)
        .await
        .expect("quorum met should complete");
    assert_eq!(summary.failed, 1);
    assert_eq!(summary.sum, 40);

    // Quorum 3 of 3 not met -> EndJoinNotMet
    let unmet = suite
        .app
        .start(FanOutQuorumGraph::call(FanOutInput {
            items: vec![
                MaybeFailInput {
                    value: 1,
                    should_fail: false,
                },
                MaybeFailInput {
                    value: 2,
                    should_fail: true,
                },
                MaybeFailInput {
                    value: 3,
                    should_fail: false,
                },
            ],
            quorum: 3,
        }))
        .await
        .expect("start quorum unmet");
    assert!(matches!(
        suite.app.wait(&unmet.run, RESULT_WAIT).await,
        Err(WorkflowWaitError::EndJoinNotMet(_))
    ));

    // AnyOf: 1 succeeds, 1 fails -> succeeds
    let any_ok = suite
        .app
        .start(AnyOfGraph::call((
            MaybeFailInput {
                value: 7,
                should_fail: true,
            },
            MaybeFailInput {
                value: 9,
                should_fail: false,
            },
        )))
        .await
        .expect("start anyof");
    let any_summary = suite
        .app
        .wait(&any_ok.run, RESULT_WAIT)
        .await
        .expect("anyof should succeed");
    assert_eq!(any_summary.sum, 9);
    assert_eq!(any_summary.failed, 1);
}
