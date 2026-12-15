//! Running-cancel task definitions per execution mode & body kind (v0.9.0).

use std::time::Duration;

use horsies::{
    blocking, Attempt, BlockingTask, Execution, HorsiesError, OnStopRequest, Retention, Retry,
    StopRequested, Task, TaskDefinitionSpec,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;
use crate::tasks::basic::TokenInput;

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum CancelCode {
    #[horsies(code = "MARKER_FAILED")]
    MarkerFailed { detail: String },
}

pub const CANCEL_WAIT: Duration = Duration::from_secs(120);
pub const STATE_POLL: Duration = Duration::from_millis(20);
const STATE_POLLS: u32 = 6_000;
pub const IGNORED_RUN: Duration = Duration::from_secs(3);
pub const KILL_GRACE: Duration = Duration::from_millis(500);
pub const SAW_SEPARATOR: char = '|';

fn marker_failed(cause: &markers::MarkerError) -> CancelCode {
    CancelCode::MarkerFailed {
        detail: cause.to_string(),
    }
}

fn note_pid(token: &str, suffix: &str) -> Result<(), CancelCode> {
    markers::create_once(
        &format!("{token}-{suffix}"),
        &std::process::id().to_string(),
    )
    .map(|_| ())
    .map_err(|cause| marker_failed(&cause))
}

fn note_stop(token: &str, stop: Option<StopRequested>) -> Result<(), CancelCode> {
    let label = match stop {
        Some(req) => format!("{:?}", req.cause),
        None => "None".to_owned(),
    };
    markers::create_once(
        &format!("{token}-saw"),
        &format!("{label}{SAW_SEPARATOR}{}", markers::unix_millis()),
    )
    .map(|_| ())
    .map_err(|cause| marker_failed(&cause))
}

async fn wait_for_stop_async(attempt: &Attempt, token: &str) -> Result<String, CancelCode> {
    note_pid(token, "started")?;
    let deadline = tokio::time::Instant::now() + CANCEL_WAIT;
    while tokio::time::Instant::now() < deadline {
        if let Some(stop) = attempt.stop_request() {
            note_stop(token, Some(stop))?;
            return Ok("returned after stop".to_owned());
        }
        tokio::time::sleep(STATE_POLL).await;
    }
    note_stop(token, attempt.stop_request())?;
    Ok("timed out waiting".to_owned())
}

fn wait_for_stop_blocking(attempt: &blocking::Attempt, token: &str) -> Result<String, CancelCode> {
    note_pid(token, "started")?;
    for _ in 0..STATE_POLLS {
        if let Some(stop) = attempt.stop_request() {
            note_stop(token, Some(stop))?;
            return Ok("returned after stop".to_owned());
        }
        std::thread::sleep(STATE_POLL);
    }
    note_stop(token, attempt.stop_request())?;
    Ok("timed out waiting".to_owned())
}

pub struct CancelIsolatedAsync;
impl Task for CancelIsolatedAsync {
    const NAME: &'static str = "e2e_cancel_isolated_async";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::isolated(
                DEFAULT_QUEUE,
                Duration::from_secs(2),
                OnStopRequest::KillAfterGrace,
            ),
            Duration::from_secs(300),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<String, CancelCode> {
        wait_for_stop_async(&attempt, &input.token).await
    }
}

pub struct CancelIsolatedBlocking;
impl BlockingTask for CancelIsolatedBlocking {
    const NAME: &'static str = "e2e_cancel_isolated_blocking";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            Execution::isolated(
                DEFAULT_QUEUE,
                Duration::from_secs(2),
                OnStopRequest::KillAfterGrace,
            ),
            Duration::from_secs(300),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(attempt: blocking::Attempt, input: TokenInput) -> Result<String, CancelCode> {
        wait_for_stop_blocking(&attempt, &input.token)
    }
}

pub struct CancelSharedAsync;
impl Task for CancelSharedAsync {
    const NAME: &'static str = "e2e_cancel_shared_async";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(DEFAULT_QUEUE, Duration::from_secs(2)),
            Duration::from_secs(300),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<String, CancelCode> {
        wait_for_stop_async(&attempt, &input.token).await
    }
}

pub struct CancelSharedThread;
impl BlockingTask for CancelSharedThread {
    const NAME: &'static str = "e2e_cancel_shared_thread";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            Execution::shared_thread(DEFAULT_QUEUE),
            Duration::from_secs(300),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(attempt: blocking::Attempt, input: TokenInput) -> Result<String, CancelCode> {
        wait_for_stop_blocking(&attempt, &input.token)
    }
}

pub struct CancelIgnoredWithGrace;
impl BlockingTask for CancelIgnoredWithGrace {
    const NAME: &'static str = "e2e_cancel_ignored_with_grace";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            Execution::isolated(DEFAULT_QUEUE, KILL_GRACE, OnStopRequest::KillAfterGrace),
            Duration::from_secs(300),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: TokenInput) -> Result<String, CancelCode> {
        note_pid(&input.token, "started")?;
        std::thread::sleep(CANCEL_WAIT);
        note_pid(&input.token, "ended")?;
        Ok("finished".to_owned())
    }
}

pub struct CancelIgnoredLeaveToBody;
impl BlockingTask for CancelIgnoredLeaveToBody {
    const NAME: &'static str = "e2e_cancel_ignored_no_grace";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            Execution::isolated(
                DEFAULT_QUEUE,
                Duration::from_secs(1),
                OnStopRequest::LeaveToBody,
            ),
            Duration::from_secs(300),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: TokenInput) -> Result<String, CancelCode> {
        note_pid(&input.token, "started")?;
        std::thread::sleep(IGNORED_RUN);
        note_pid(&input.token, "ended")?;
        Ok("finished".to_owned())
    }
}
