//! Layer 4: workflow graph structures (diamond, quorum fan-out, AnyOf join,
//! failure propagation) on a live v0.9 worker.

use std::time::Duration;

use perennial::{Graph, StepStateCode};
use perennial_test_worker::harness::{
    Must, Suite, end_join_not_met, failed, node_states, succeeded,
};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::subworkflow::LeafChildGraph;
use perennial_test_worker::tasks::workflow::{
    AnyOfGraph, DiamondGraph, FanOutAllGraph, FanOutInput, FanOutQuorumGraph, LinearGraph,
    MaybeFailInput,
};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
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
        .must("start diamond graph");
    let out = succeeded(&suite.app, &ok_run.run, RESULT_WAIT).await;
    assert_eq!(out, 20);

    // root fails -> downstream skipped -> EndJoinNotMet
    let fail_run = suite
        .app
        .start(DiamondGraph::call(MaybeFailInput {
            value: 5,
            should_fail: true,
        }))
        .await
        .must("start failing diamond");
    end_join_not_met(&failed(&suite.app, &fail_run.run, RESULT_WAIT).await);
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
        .must("start quorum met");
    let summary = succeeded(&suite.app, &met.run, RESULT_WAIT).await;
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
        .must("start quorum unmet");
    end_join_not_met(&failed(&suite.app, &unmet.run, RESULT_WAIT).await);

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
        .must("start anyof");
    let any_summary = succeeded(&suite.app, &any_ok.run, RESULT_WAIT).await;
    assert_eq!(any_summary.sum, 9);
    assert_eq!(any_summary.failed, 1);
}

fn item(value: i64, should_fail: bool) -> MaybeFailInput {
    MaybeFailInput { value, should_fail }
}

fn states_of(
    states: &std::collections::BTreeMap<String, StepStateCode>,
    nodes: &[&str],
) -> Vec<StepStateCode> {
    nodes
        .iter()
        .map(|node| {
            *states
                .get(*node)
                .unwrap_or_else(|| panic!("no node {node} in {states:?}"))
        })
        .collect()
}

#[tokio::test]
#[serial]
async fn test_graph_node_states_and_skip_cascade() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;
    let wait = RESULT_WAIT;

    // (a) a linear graph completes with the output of its last node; every node succeeded.
    let linear = suite
        .app
        .start(LinearGraph::call(item(5, false)))
        .await
        .must("start linear");
    assert_eq!(succeeded(&suite.app, &linear.run, wait).await, 20);
    let states = node_states(&suite.app, &linear.run).await;
    assert_eq!(
        states_of(&states, &["a", "b", "c"]),
        vec![StepStateCode::Succeeded; 3]
    );

    // (d) the first node fails: it is failed, the nodes after it are skipped, and the end join is not met.
    let broken = suite
        .app
        .start(LinearGraph::call(item(5, true)))
        .await
        .must("start broken linear");
    let end = failed(&suite.app, &broken.run, wait).await;
    let not_met = end_join_not_met(&end);
    assert!(
        not_met.not_completed.iter().any(|node| node == "c"),
        "{not_met:?}"
    );
    let states = node_states(&suite.app, &broken.run).await;
    assert_eq!(
        states_of(&states, &["a", "b", "c"]),
        vec![
            StepStateCode::Failed,
            StepStateCode::Skipped,
            StepStateCode::Skipped
        ]
    );

    // (c) a graph of one node completes with the output of that node.
    let single = suite
        .app
        .start(LeafChildGraph::call(item(9, false)))
        .await
        .must("start single");
    assert_eq!(succeeded(&suite.app, &single.run, wait).await, 9);
    let states = node_states(&suite.app, &single.run).await;
    assert_eq!(
        states_of(&states, &["produce"]),
        vec![StepStateCode::Succeeded]
    );

    // (b) a diamond: every node succeeded, the sink after both branches.
    let diamond = suite
        .app
        .start(DiamondGraph::call(item(5, false)))
        .await
        .must("start diamond");
    assert_eq!(succeeded(&suite.app, &diamond.run, wait).await, 20);
    let states = node_states(&suite.app, &diamond.run).await;
    assert_eq!(
        states_of(&states, &["root", "left", "right", "sum"]),
        vec![StepStateCode::Succeeded; 4]
    );

    // (e) a fan-out with one failed branch: that branch failed, the others succeeded, and the aggregator that
    // needs every branch is skipped and never started.
    let fan = suite
        .app
        .start(FanOutAllGraph::call(FanOutInput {
            items: vec![item(1, false), item(2, true), item(3, false)],
            quorum: 3,
        }))
        .await
        .must("start fan-out");
    let end = failed(&suite.app, &fan.run, wait).await;
    end_join_not_met(&end);
    let states = node_states(&suite.app, &fan.run).await;
    // The graph ends when its end join can no longer be met, and it cancels the steps that still run: a branch
    // that was running at that moment reads as cancelled, one that was done reads as succeeded.
    assert_eq!(
        states_of(&states, &["item_1", "aggregate"]),
        vec![StepStateCode::Failed, StepStateCode::Skipped]
    );
    for branch in ["item_0", "item_2"] {
        let state = states_of(&states, &[branch])[0];
        assert!(
            matches!(state, StepStateCode::Succeeded | StepStateCode::Cancelled),
            "{branch}: {state:?}"
        );
    }

    // (f) an any-of join with both members failed: both failed, the node after the join is skipped.
    let any = suite
        .app
        .start(AnyOfGraph::call((item(1, true), item(2, true))))
        .await
        .must("start any-of");
    end_join_not_met(&failed(&suite.app, &any.run, wait).await);
    let states = node_states(&suite.app, &any.run).await;
    assert_eq!(
        states_of(&states, &["a", "b", "summary"]),
        vec![
            StepStateCode::Failed,
            StepStateCode::Failed,
            StepStateCode::Skipped
        ]
    );

    // (g) a quorum that can no longer be met: the node after the quorum is skipped.
    let quorum = suite
        .app
        .start(FanOutQuorumGraph::call(FanOutInput {
            items: vec![item(1, false), item(2, true), item(3, false)],
            quorum: 3,
        }))
        .await
        .must("start quorum");
    end_join_not_met(&failed(&suite.app, &quorum.run, wait).await);
    let states = node_states(&suite.app, &quorum.run).await;
    assert_eq!(
        states_of(&states, &["summary"]),
        vec![StepStateCode::Skipped]
    );
}
