//! The child model of a live v0.9 Rust worker: shared async concurrent seats
//! with timeout isolation, shared thread seats, isolated child recycling, and
//! mid-body crash isolation.

use std::collections::BTreeSet;
use std::time::Duration;

use horsies::{BlockingTask, Task, TaskRunEndFailure};
use horsies_test_support::poll;
use horsies_test_worker::harness::{Must, Suite, failed, succeeded, system_failure, wait_running};
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::tasks::basic::{
    CRASH_EVERY_ATTEMPT_ATTEMPTS, CrashEveryAttempt, CrashMidBody, DurationInput, Pid, PidInput,
    Slow, TokenInput,
};
use horsies_test_worker::tasks::classes::{
    MillisInput, SharedCooperative, SharedHang, SharedSleep, ThreadHang, ThreadSleep,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

/// How long the children of a killed worker parent may take to exit: its children watch the parent and leave within one
/// beat; 10 s covers a loaded machine.
const CHILD_EXIT_BOUND: Duration = Duration::from_secs(10);

async fn isolated_pid(suite: &Suite) -> u32 {
    let sent = suite
        .app
        .send(Pid::call(PidInput { sleep_ms: 0 }))
        .await
        .must("send e2e_pid");
    succeeded(&suite.app, &sent.run, RESULT_WAIT).await
}

fn stamp_parts(stamp: &str) -> (String, u128, u128) {
    let parts: Vec<&str> = stamp.split(':').collect();
    let [pid, start, end] = parts.as_slice() else {
        panic!("expected pid:start:end, got {stamp}");
    };
    (
        (*pid).to_owned(),
        start.parse().must("start ms"),
        end.parse().must("end ms"),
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
        .must("send e2e_shared_hang");
    let mut sleepers = Vec::new();
    for _ in 0..3 {
        sleepers.push(
            suite
                .app
                .send(SharedSleep::call(MillisInput {
                    milliseconds: 1_500,
                }))
                .await
                .must("send e2e_shared_sleep"),
        );
    }

    let mut stamps = Vec::new();
    for sleeper in &sleepers {
        stamps.push(stamp_parts(
            &succeeded(&suite.app, &sleeper.run, RESULT_WAIT).await,
        ));
    }
    assert_eq!(
        system_failure(&failed(&suite.app, &hang.run, RESULT_WAIT).await),
        TaskRunEndFailure::TaskTimeout
    );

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
    let _worker = suite.worker(Profile::SplitShared1x4).await;
    let sent = suite
        .app
        .send(SharedCooperative::call(()))
        .await
        .must("send e2e_shared_cooperative");
    assert_eq!(
        system_failure(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndFailure::TaskTimeout
    );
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
                .must("send e2e_thread_sleep"),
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
        .must("send e2e_thread_hang");
    assert_eq!(
        system_failure(&failed(&suite.app, &hang.run, RESULT_WAIT).await),
        TaskRunEndFailure::TaskStuck
    );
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
        .must("send crash_mid_body");
    let crash = system_failure(&failed(&suite.app, &sent.run, RESULT_WAIT).await);
    assert!(
        matches!(
            crash,
            TaskRunEndFailure::AttemptCrashedItsChildProcess
                | TaskRunEndFailure::AttemptLostWhenReusedChildProcessDied
        ),
        "a crashed child ends the attempt with a process-crash code, got {crash:?}"
    );
    let body_starts = suite
        .markers
        .read(&format!("{token}-body"))
        .map_or(0, |t| t.lines().filter(|l| !l.is_empty()).count());
    assert_eq!(body_starts, 1, "crashed task must not auto-retry");

    // Worker still runs subsequent tasks cleanly on a replacement child.
    assert!(isolated_pid(&suite).await > 0);
}

#[tokio::test]
#[serial]
async fn a_task_that_crashes_in_every_attempt_under_a_retry_on_a_crash_ends_after_its_last_attempt()
{
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let token = format!("poison-{}", Uuid::new_v4().simple());
    let sent = suite
        .app
        .send(CrashEveryAttempt::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .must("send crash_every_attempt");

    let crash = system_failure(&failed(&suite.app, &sent.run, RESULT_WAIT).await);
    assert_eq!(
        crash,
        TaskRunEndFailure::AttemptCrashedItsChildProcess,
        "the last attempt ends the task with the crash code"
    );
    tokio::time::sleep(Duration::from_secs(u64::from(CRASH_EVERY_ATTEMPT_ATTEMPTS))).await;
    let attempts = suite.app.attempts(&sent.run).await.must("attempts");
    assert_eq!(
        attempts.len(),
        CRASH_EVERY_ATTEMPT_ATTEMPTS as usize,
        "a retry that its bound does not stop would show a longer history"
    );
    let starts: Vec<String> = suite
        .markers
        .read(&format!("{token}-body"))
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| line.split(' ').next().unwrap_or_default().to_owned())
        .collect();
    let expected: Vec<String> = (1..=CRASH_EVERY_ATTEMPT_ATTEMPTS)
        .map(|attempt| attempt.to_string())
        .collect();
    assert_eq!(starts, expected, "one body start per attempt");

    // The worker serves on a replacement child.
    assert!(isolated_pid(&suite).await > 0);
}

/// True while the process `pid` exists and is no zombie (a zombie has exited and awaits its parent).
fn process_runs(pid: u32) -> bool {
    let output = std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .must("run ps");
    let stat = String::from_utf8_lossy(&output.stdout);
    let stat = stat.trim();
    !stat.is_empty() && !stat.starts_with('Z')
}

#[tokio::test]
#[serial]
async fn the_children_of_a_worker_whose_parent_is_killed_while_a_task_runs_stop_within_the_bound() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let worker = suite.worker(Profile::Isolated1).await;
    let sent = suite
        .app
        .send(Slow::call(DurationInput {
            duration_ms: 45_000,
        }))
        .await
        .must("send e2e_slow");
    wait_running(&suite.app, &sent.run, RESULT_WAIT).await;
    let children = worker.child_pids();
    assert!(!children.is_empty(), "the worker has no child process");
    assert!(
        children.iter().all(|pid| process_runs(*pid)),
        "every child runs before the kill: {children:?}"
    );

    worker.kill_parent();

    let killed_at = std::time::Instant::now();
    poll::poll_until(
        CHILD_EXIT_BOUND,
        "every child of the killed worker is gone",
        async || children.iter().all(|pid| !process_runs(*pid)).then_some(()),
    )
    .await;
    assert!(
        killed_at.elapsed() <= CHILD_EXIT_BOUND,
        "the children lived {:?} after their parent died",
        killed_at.elapsed()
    );
}
