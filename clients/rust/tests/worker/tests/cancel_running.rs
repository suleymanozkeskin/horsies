//! Cancelling a RUNNING task on a live v0.9 worker across execution modes and
//! `OnStopRequest` policies (`KillAfterGrace` vs `LeaveToBody`).

use std::time::{Duration, Instant};

use horsies::{BlockingTask, CancelScope, Task, TaskRunStateCode, TaskWaitError};
use horsies_test_worker::harness::{succeeded, Suite};
use horsies_test_worker::instance::{Instance, Profile};
use horsies_test_worker::markers;
use horsies_test_worker::tasks::basic::{Pid, PidInput, TokenInput};
use horsies_test_worker::tasks::cancel::{
    CancelIgnoredLeaveToBody, CancelIgnoredWithGrace, CancelIsolatedAsync, CancelIsolatedBlocking,
    CancelSharedAsync, CancelSharedThread, SAW_SEPARATOR,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_horsies-test-worker");
const START_WAIT: Duration = Duration::from_secs(30);
const SEEN_BOUND_MS: u128 = 3_000;
const MARKER_WAIT: Duration = Duration::from_secs(15);
const MARKER_POLL: Duration = Duration::from_millis(20);
const RESULT_WAIT: Duration = Duration::from_secs(30);

fn new_token() -> String {
    format!("cancel-{}", Uuid::new_v4().simple())
}

async fn marker_within(suite: &Suite, name: &str, limit: Duration) -> Option<String> {
    let deadline = Instant::now() + limit;
    loop {
        match suite.markers.read(name) {
            Some(text) if !text.is_empty() => return Some(text),
            _ => {}
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(MARKER_POLL).await;
    }
}

async fn started_pid(suite: &Suite, token: &str) -> String {
    marker_within(suite, &format!("{token}-started"), START_WAIT)
        .await
        .unwrap_or_else(|| panic!("task {token} did not start"))
}

async fn assert_seen_in_time(suite: &Suite, token: &str, cancel_at: u128) {
    let saw = marker_within(suite, &format!("{token}-saw"), MARKER_WAIT)
        .await
        .unwrap_or_else(|| panic!("task {token} did not see stop request"));
    let Some((cause, at)) = saw.split_once(SAW_SEPARATOR) else {
        panic!("expected `<cause>|<ms>`, got {saw:?}");
    };
    assert_eq!(cause, "TaskRunCancel");
    let at: u128 = at.parse().expect("ms timestamp");
    assert!(
        at.saturating_sub(cancel_at) <= SEEN_BOUND_MS,
        "code saw cancel {} ms after request",
        at.saturating_sub(cancel_at)
    );
}

async fn isolated_pid(suite: &Suite) -> String {
    let sent = suite
        .app
        .send(Pid::call(PidInput { sleep_ms: 0 }))
        .await
        .expect("send e2e_pid");
    succeeded(&suite.app, &sent.run, RESULT_WAIT)
        .await
        .to_string()
}

#[tokio::test]
#[serial]
async fn an_isolated_async_body_sees_the_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelIsolatedAsync::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .expect("send cancel_isolated_async");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .expect("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert!(matches!(
        suite.app.wait(&sent.run, RESULT_WAIT).await,
        Err(TaskWaitError::Cancelled(_))
    ));
    assert_eq!(
        suite.app.state(&sent.run).await.expect("state").state,
        TaskRunStateCode::Ended
    );
}

#[tokio::test]
#[serial]
async fn an_isolated_blocking_body_sees_the_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelIsolatedBlocking::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .expect("send cancel_isolated_blocking");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .expect("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert!(matches!(
        suite.app.wait(&sent.run, RESULT_WAIT).await,
        Err(TaskWaitError::Cancelled(_))
    ));
}

#[tokio::test]
#[serial]
async fn a_shared_async_body_sees_the_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::SharedOnly1x4).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelSharedAsync::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .expect("send cancel_shared_async");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .expect("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert!(matches!(
        suite.app.wait(&sent.run, RESULT_WAIT).await,
        Err(TaskWaitError::Cancelled(_))
    ));
}

#[tokio::test]
#[serial]
async fn a_shared_thread_body_sees_the_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::ThreadOnly1x4).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelSharedThread::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .expect("send cancel_shared_thread");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .expect("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert!(matches!(
        suite.app.wait(&sent.run, RESULT_WAIT).await,
        Err(TaskWaitError::Cancelled(_))
    ));
}

#[tokio::test]
#[serial]
async fn an_isolated_body_with_kill_after_grace_is_killed_when_ignoring_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelIgnoredWithGrace::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .expect("send cancel_ignored_with_grace");
    let pid = started_pid(&suite, &token).await;
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .expect("cancel running task");
    assert!(matches!(
        suite.app.wait(&sent.run, RESULT_WAIT).await,
        Err(TaskWaitError::Cancelled(_))
    ));
    assert!(
        suite.markers.read(&format!("{token}-ended")).is_none(),
        "killed child must not finish writing ended marker"
    );
    let next_pid = isolated_pid(&suite).await;
    assert_ne!(next_pid, pid, "replacement isolated child has a new PID");
}

#[tokio::test]
#[serial]
async fn an_isolated_body_with_leave_to_body_runs_to_completion_in_same_child() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::Isolated1).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelIgnoredLeaveToBody::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .expect("send cancel_ignored_no_grace");
    let pid = started_pid(&suite, &token).await;
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .expect("cancel running task");
    assert!(matches!(
        suite.app.wait(&sent.run, RESULT_WAIT).await,
        Err(TaskWaitError::Cancelled(_))
    ));
    let ended_pid = marker_within(&suite, &format!("{token}-ended"), MARKER_WAIT)
        .await
        .expect("LeaveToBody task must run to its end");
    assert_eq!(ended_pid, pid);
}
