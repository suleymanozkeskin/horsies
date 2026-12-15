//! Layer 5: workflow dataflow (dict/struct passing, `NodeOutcome`, `outcomes_of`)
//! on a live v0.9 worker.

use std::time::Duration;

use horsies::Graph;
use horsies_test_worker::harness::Suite;
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::workflow::{
    DictDataflowGraph, FanOutInput, FanOutQuorumGraph, MaybeFailInput,
};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn test_dict_and_mixed_fanout_dataflow() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated2).await;

    let dict_run = suite
        .app
        .start(DictDataflowGraph::call(()))
        .await
        .expect("start dict dataflow graph");
    assert_eq!(
        suite
            .app
            .wait(&dict_run.run, RESULT_WAIT)
            .await
            .expect("dict dataflow should complete"),
        35
    );

    let fanout = suite
        .app
        .start(FanOutQuorumGraph::call(FanOutInput {
            items: vec![
                MaybeFailInput {
                    value: 5,
                    should_fail: false,
                },
                MaybeFailInput {
                    value: 15,
                    should_fail: false,
                },
                MaybeFailInput {
                    value: 25,
                    should_fail: false,
                },
            ],
            quorum: 3,
        }))
        .await
        .expect("start fanout dataflow");
    let summary = suite
        .app
        .wait(&fanout.run, RESULT_WAIT)
        .await
        .expect("fanout dataflow should complete");
    assert_eq!(summary.failed, 0);
    assert_eq!(summary.succeeded, vec![5, 15, 25]);
    assert_eq!(summary.sum, 45);
}
