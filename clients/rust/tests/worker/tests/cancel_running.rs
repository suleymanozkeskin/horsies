//! Cancelling a RUNNING task on a live v0.9 worker across execution modes and
//! `OnStopRequest` policies (`KillAfterGrace` vs `LeaveToBody`).

use std::time::{Duration, Instant};

use perennial::{BlockingTask, CancelScope, Task, TaskRunState, sets::TaskRunEndCancel};
use perennial_test_worker::harness::{Must, Suite, cancelled, failed, succeeded};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::markers;
use perennial_test_worker::tasks::basic::{Pid, PidInput, TokenInput};
use perennial_test_worker::tasks::cancel::{
    CancelCode, CancelIgnoredLeaveToBody, CancelIgnoredWithGrace, CancelIsolatedAsync,
    CancelIsolatedBlocking, CancelSharedAsync, CancelSharedThread, CancelWaitedIsolated,
    CancelWaitedShared, SAW_SEPARATOR,
};
use serial_test::serial;
use uuid::Uuid;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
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
    let at: u128 = at.parse().must("ms timestamp");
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
        .must("send e2e_pid");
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
        .must("send cancel_isolated_async");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .must("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert_eq!(
        cancelled(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );
    let state = suite.app.state(&sent.run).await.must("state");
    assert!(
        matches!(state.state, TaskRunState::Ended(_)),
        "a cancelled run is ended: {state:?}"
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
        .must("send cancel_isolated_blocking");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .must("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert_eq!(
        cancelled(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );
}

#[tokio::test]
#[serial]
async fn a_shared_async_body_sees_the_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::SplitShared1x4).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelSharedAsync::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .must("send cancel_shared_async");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .must("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert_eq!(
        cancelled(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );
}

/// Sends `T`, cancels its running attempt, and checks that the body, which waits for its stop request, sees the cancel in
/// time and that the run ends cancelled.
async fn a_waiting_body_wakes_at_the_cancel<T>(profile: Profile)
where
    T: Task<Input = TokenInput, Output = String, Error = CancelCode>,
{
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(profile).await;
    let token = new_token();
    let sent = suite
        .app
        .send(T::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .must("send a task that waits for its stop request");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .must("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert_eq!(
        cancelled(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );
}

#[tokio::test]
#[serial]
async fn a_shared_async_body_that_waits_for_its_stop_request_wakes_at_the_cancel() {
    a_waiting_body_wakes_at_the_cancel::<CancelWaitedShared>(Profile::SplitShared1x4).await;
}

#[tokio::test]
#[serial]
async fn an_isolated_async_body_that_waits_for_its_stop_request_wakes_at_the_cancel() {
    a_waiting_body_wakes_at_the_cancel::<CancelWaitedIsolated>(Profile::Isolated1).await;
}

#[tokio::test]
#[serial]
async fn a_shared_thread_body_sees_the_cancel() {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::SplitThread1x4).await;
    let token = new_token();
    let sent = suite
        .app
        .send(CancelSharedThread::call(TokenInput {
            token: token.clone(),
        }))
        .await
        .must("send cancel_shared_thread");
    let _pid = started_pid(&suite, &token).await;
    let cancel_at = markers::unix_millis();
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .must("cancel running task");
    assert_seen_in_time(&suite, &token, cancel_at).await;
    assert_eq!(
        cancelled(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );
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
        .must("send cancel_ignored_with_grace");
    let pid = started_pid(&suite, &token).await;
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .must("cancel running task");
    assert_eq!(
        cancelled(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );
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
        .must("send cancel_ignored_no_grace");
    let pid = started_pid(&suite, &token).await;
    suite
        .app
        .cancel(&sent.run, CancelScope::StopIfRunning, "operator test")
        .await
        .must("cancel running task");
    assert_eq!(
        cancelled(&failed(&suite.app, &sent.run, RESULT_WAIT).await),
        TaskRunEndCancel::TaskRunCancelledByOperator
    );
    let ended_pid = marker_within(&suite, &format!("{token}-ended"), MARKER_WAIT)
        .await
        .must("LeaveToBody task must run to its end");
    assert_eq!(ended_pid, pid);
}
