//! Layer 2: multi-worker distribution, custom queues + caps, cluster-wide cap,
//! soft-cap prefetch, and worker crash recovery on live v0.9 workers.

use std::collections::BTreeSet;
use std::time::Duration;

use horsies::{BlockingTask, QueueStateCode, Task};
use horsies_test_worker::harness::{succeeded, Suite};
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::basic::{DurationInput, Pid, PidInput, Slow, Stamp};
use horsies_test_worker::tasks::custom::{HighTask, LowTask, NormalTask, SlowHighTask};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
#[serial]
async fn test_multiple_workers_distribute_tasks_in_parallel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _w1 = suite.worker(Profile::Isolated2).await;
    let _w2 = suite.worker(Profile::Isolated2).await;

    let mut runs = Vec::new();
    for _ in 0..8 {
        runs.push(
            suite
                .app
                .send(Pid::call(PidInput { sleep_ms: 400 }))
                .await
                .expect("send pid")
                .run,
        );
    }
    let mut pids = BTreeSet::new();
    for run in &runs {
        pids.insert(succeeded(&suite.app, run, RESULT_WAIT).await);
    }
    assert!(
        pids.len() >= 2,
        "expected tasks distributed across multiple child processes, got {pids:?}"
    );
}

#[tokio::test]
#[serial]
async fn test_custom_queues_run_and_pause_resume_works() {
    let suite = Suite::start(BIN, Instance::CustomQueues).await;
    let _worker = suite.worker(Profile::Isolated4).await;

    let h = suite.app.send(HighTask::call(())).await.expect("send high");
    let n = suite
        .app
        .send(NormalTask::call(()))
        .await
        .expect("send normal");
    let l = suite.app.send(LowTask::call(())).await.expect("send low");
    assert_eq!(succeeded(&suite.app, &h.run, RESULT_WAIT).await, "high");
    assert_eq!(succeeded(&suite.app, &n.run, RESULT_WAIT).await, "normal");
    assert_eq!(succeeded(&suite.app, &l.run, RESULT_WAIT).await, "low");

    suite
        .app
        .queues()
        .pause("high", "layer2 pause test")
        .await
        .expect("pause high queue");
    let state = suite
        .app
        .queues()
        .state("high")
        .await
        .expect("read high queue state");
    assert_eq!(state.state, QueueStateCode::Paused);
    suite
        .app
        .queues()
        .resume("high", "layer2 resume test")
        .await
        .expect("resume high queue");

    let slow = suite
        .app
        .send(SlowHighTask::call(DurationInput { duration_ms: 200 }))
        .await
        .expect("send slow high");
    assert_eq!(
        succeeded(&suite.app, &slow.run, RESULT_WAIT).await,
        "slept_200"
    );
}

#[tokio::test]
#[serial]
async fn test_cluster_wide_cap_and_soft_cap_workers_complete_all_tasks() {
    let suite = Suite::start(BIN, Instance::ClusterCap).await;
    let _w1 = suite.worker(Profile::Isolated2).await;
    let _w2 = suite.worker(Profile::Isolated2).await;

    let mut runs = Vec::new();
    for _ in 0..6 {
        runs.push(
            suite
                .app
                .send(Stamp::call(DurationInput { duration_ms: 300 }))
                .await
                .expect("send stamp")
                .run,
        );
    }
    for run in &runs {
        let stamp = succeeded(&suite.app, run, RESULT_WAIT).await;
        assert!(stamp.contains(':'));
    }

    let soft_suite = Suite::start(BIN, Instance::SoftCap).await;
    let _sw = soft_suite.worker(Profile::Isolated2).await;
    let slow = soft_suite
        .app
        .send(Slow::call(DurationInput { duration_ms: 300 }))
        .await
        .expect("send slow");
    assert_eq!(
        succeeded(&soft_suite.app, &slow.run, RESULT_WAIT).await,
        "slept_300"
    );
}
