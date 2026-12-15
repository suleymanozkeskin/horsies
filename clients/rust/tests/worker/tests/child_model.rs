//! The child model of a live v0.9 Rust worker: shared async concurrent seats
//! with timeout isolation, shared thread seats, isolated child recycling, and
//! mid-body crash isolation.

use std::collections::BTreeSet;
use std::time::Duration;

use horsies::{BlockingTask, BuiltInCode, FailureCode, Task, TaskWaitError};
use horsies_test_worker::harness::{failed, succeeded, Suite};
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::basic::{CrashMidBody, Pid, PidInput, TokenInput};
use horsies_test_worker::tasks::classes::{
    MillisInput, SharedCooperative, SharedHang, SharedSleep, ThreadHang, ThreadSleep,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

async fn isolated_pid(suite: &Suite) -> u32 {
    let sent = suite
        .app
        .send(Pid::call(PidInput { sleep_ms: 0 }))
        .await
        .expect("send e2e_pid");
    succeeded(&suite.app, &sent.run, RESULT_WAIT).await
}

fn stamp_parts(stamp: &str) -> (String, u128, u128) {
    let parts: Vec<&str> = stamp.split(':').collect();
    let [pid, start, end] = parts.as_slice() else {
        panic!("expected pid:start:end, got {stamp}");
    };
    (
        (*pid).to_owned(),
        start.parse().expect("start ms"),
        end.parse().expect("end ms"),
    )
}

#[tokio::test]
#[serial]
async fn shared_tasks_run_at_once_and_a_timeout_leaves_neighbours_finished() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::SplitShared1x4).await;
    let isolated = isolated_pid(&suite).await.to_string();

    let hang = suite
        .app
        .send(SharedHang::call(()))
        .await
        .expect("send e2e_shared_hang");
    let mut sleepers = Vec::new();
    for _ in 0..3 {
        sleepers.push(
            suite
                .app
                .send(SharedSleep::call(MillisInput {
                    milliseconds: 1_500,
                }))
                .await
                .expect("send e2e_shared_sleep"),
        );
    }

    let mut stamps = Vec::new();
    for sleeper in &sleepers {
        stamps.push(stamp_parts(
            &succeeded(&suite.app, &sleeper.run, RESULT_WAIT).await,
        ));
    }
    match failed(&suite.app, &hang.run, RESULT_WAIT).await {
        TaskWaitError::SystemFailure(sf) => {
            assert_eq!(sf.code, FailureCode::BuiltIn(BuiltInCode::TaskTimeout));
        }
        other => panic!("expected TaskTimeout system failure, got {other:?}"),
    }

    let pids: BTreeSet<&str> = stamps.iter().map(|(pid, _, _)| pid.as_str()).collect();
    assert_eq!(pids.len(), 1, "sleepers share one shared-async child");
    assert!(!pids.contains(isolated.as_str()), "not the isolated child");
    let latest_start = stamps.iter().map(|(_, s, _)| *s).max();
    let earliest_end = stamps.iter().map(|(_, _, e)| *e).min();
    assert!(latest_start < earliest_end, "sleepers ran concurrently");
}

#[tokio::test]
#[serial]
async fn shared_cooperative_body_times_out_cleanly() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::SharedOnly1x4).await;
    let sent = suite
        .app
        .send(SharedCooperative::call(()))
        .await
        .expect("send e2e_shared_cooperative");
    match failed(&suite.app, &sent.run, RESULT_WAIT).await {
        TaskWaitError::SystemFailure(sf) => {
            assert_eq!(sf.code, FailureCode::BuiltIn(BuiltInCode::TaskTimeout));
        }
        other => panic!("expected TaskTimeout, got {other:?}"),
    }
}

#[tokio::test]
#[serial]
async fn shared_thread_tasks_run_concurrently_and_survive_timeout() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::SplitThread1x4).await;
    let isolated = isolated_pid(&suite).await.to_string();

    let mut sleepers = Vec::new();
    for _ in 0..3 {
        sleepers.push(
            suite
                .app
                .send(ThreadSleep::call(MillisInput {
                    milliseconds: 1_000,
                }))
                .await
                .expect("send e2e_thread_sleep"),
        );
    }
    let mut stamps = Vec::new();
    for sleeper in &sleepers {
        stamps.push(stamp_parts(
            &succeeded(&suite.app, &sleeper.run, RESULT_WAIT).await,
        ));
    }
    let pids: BTreeSet<&str> = stamps.iter().map(|(pid, _, _)| pid.as_str()).collect();
    assert_eq!(
        pids.len(),
        1,
        "thread sleepers share one shared-thread child"
    );
    assert!(!pids.contains(isolated.as_str()), "not the isolated child");
    let latest_start = stamps.iter().map(|(_, s, _)| *s).max();
    let earliest_end = stamps.iter().map(|(_, _, e)| *e).min();
    assert!(latest_start < earliest_end, "thread sleepers overlapped");

    let hang = suite
        .app
        .send(ThreadHang::call(()))
        .await
        .expect("send e2e_thread_hang");
    match failed(&suite.app, &hang.run, RESULT_WAIT).await {
        TaskWaitError::SystemFailure(sf) => {
            assert_eq!(sf.code, FailureCode::BuiltIn(BuiltInCode::TaskStuck));
        }
        other => panic!("expected TaskStuck on uncooperative thread hang, got {other:?}"),
    }
}

#[tokio::test]
#[serial]
async fn isolated_child_recycles_after_two_tasks() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::RecycleAfter2).await;
    let mut pids = BTreeSet::new();
    for _ in 0..6 {
        pids.insert(isolated_pid(&suite).await);
    }
    assert!(
        pids.len() >= 3,
        "expected recycling to spawn fresh child PIDs, got {pids:?}"
    );
}

#[tokio::test]
#[serial]
async fn crash_mid_body_fails_once_and_worker_stays_healthy() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let token = format!("crash-{}", Uuid::new_v4().simple());
    let sent = suite
        .app
        .send(CrashMidBody::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .expect("send crash_mid_body");
    match failed(&suite.app, &sent.run, RESULT_WAIT).await {
        TaskWaitError::SystemFailure(_) => {}
        other => panic!("expected SystemFailure on crash, got {other:?}"),
    }
    let body_starts = suite
        .markers
        .read(&format!("{token}-body"))
        .map_or(0, |t| t.lines().filter(|l| !l.is_empty()).count());
    assert_eq!(body_starts, 1, "crashed task must not auto-retry");

    // Worker still runs subsequent tasks cleanly on a replacement child.
    assert!(isolated_pid(&suite).await > 0);
}
