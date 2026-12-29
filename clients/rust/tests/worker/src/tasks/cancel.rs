//! Running-cancel task definitions per execution mode & body kind (v0.9.0).

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, OnStopRequest, PerennialError,
    Retention, StopRequestAnswer, Task, TaskSpec, blocking,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;
use crate::tasks::basic::TokenInput;

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum CancelCode {
    #[perennial(code = "MARKER_FAILED")]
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

fn note_stop(token: &str, stop: StopRequestAnswer) -> Result<(), CancelCode> {
    let label = match stop {
        StopRequestAnswer::StopRequested(req) => format!("{:?}", req.cause),
        StopRequestAnswer::NoStopRequest => "None".to_owned(),
    };
    markers::create_once(
        &format!("{token}-saw"),
        &format!("{label}{SAW_SEPARATOR}{}", markers::unix_millis()),
    )
    .map(|_| ())
    .map_err(|cause| marker_failed(&cause))
}

async fn wait_for_stop_async(
    attempt: &Attempt,
    token: &str,
) -> Result<String, AttemptStop<CancelCode>> {
    note_pid(token, "started")?;
    let deadline = tokio::time::Instant::now() + CANCEL_WAIT;
    while tokio::time::Instant::now() < deadline {
        if let stop @ StopRequestAnswer::StopRequested(_) = attempt.stop_request() {
            note_stop(token, stop)?;
            return Ok("returned after stop".to_owned());
        }
        tokio::time::sleep(STATE_POLL).await;
    }
    note_stop(token, attempt.stop_request())?;
    Ok("timed out waiting".to_owned())
}

fn wait_for_stop_blocking(
    attempt: &blocking::Attempt,
    token: &str,
) -> Result<String, AttemptStop<CancelCode>> {
    note_pid(token, "started")?;
    for _ in 0..STATE_POLLS {
        if let stop @ StopRequestAnswer::StopRequested(_) = attempt.stop_request() {
            note_stop(token, stop)?;
            return Ok("returned after stop".to_owned());
        }
        std::thread::sleep(STATE_POLL);
    }
    note_stop(token, attempt.stop_request())?;
    Ok("timed out waiting".to_owned())
}

pub struct CancelIsolatedAsync;
#[perennial::task]
impl Task for CancelIsolatedAsync {
    const NAME: &'static str = "e2e_cancel_isolated_async";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<String, AttemptStop<CancelCode>> {
        wait_for_stop_async(&attempt, &input.token).await
    }
}

pub struct CancelIsolatedBlocking;
#[perennial::task]
impl BlockingTask for CancelIsolatedBlocking {
    const NAME: &'static str = "e2e_cancel_isolated_blocking";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        attempt: blocking::Attempt,
        input: TokenInput,
    ) -> Result<String, AttemptStop<CancelCode>> {
        wait_for_stop_blocking(&attempt, &input.token)
    }
}

pub struct CancelSharedAsync;
#[perennial::task]
impl Task for CancelSharedAsync {
    const NAME: &'static str = "e2e_cancel_shared_async";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<String, AttemptStop<CancelCode>> {
        wait_for_stop_async(&attempt, &input.token).await
    }
}

/// Sleeps for [`CANCEL_WAIT`] in one piece beside a wait for the stop request, and returns the request that ends it.
async fn sleep_until_a_stop(
    attempt: &Attempt,
    token: &str,
) -> Result<String, AttemptStop<CancelCode>> {
    note_pid(token, "started")?;
    tokio::select! {
        stop = attempt.wait_stop_request() => {
            note_stop(token, StopRequestAnswer::StopRequested(stop.clone()))?;
            Err(stop.into())
        }
        () = tokio::time::sleep(CANCEL_WAIT) => Ok("no stop came".to_owned()),
    }
}

pub struct CancelWaitedShared;
#[perennial::task]
impl Task for CancelWaitedShared {
    const NAME: &'static str = "e2e_cancel_waited_shared";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<String, AttemptStop<CancelCode>> {
        sleep_until_a_stop(&attempt, &input.token).await
    }
}

pub struct CancelWaitedIsolated;
#[perennial::task]
impl Task for CancelWaitedIsolated {
    const NAME: &'static str = "e2e_cancel_waited_isolated";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, input: TokenInput) -> Result<String, AttemptStop<CancelCode>> {
        sleep_until_a_stop(&attempt, &input.token).await
    }
}

pub struct CancelSharedThread;
#[perennial::task]
impl BlockingTask for CancelSharedThread {
    const NAME: &'static str = "e2e_cancel_shared_thread";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn run(
        attempt: blocking::Attempt,
        input: TokenInput,
    ) -> Result<String, AttemptStop<CancelCode>> {
        wait_for_stop_blocking(&attempt, &input.token)
    }
}

pub struct CancelIgnoredWithGrace;
#[perennial::task]
impl BlockingTask for CancelIgnoredWithGrace {
    const NAME: &'static str = "e2e_cancel_ignored_with_grace";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(KILL_GRACE)
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: TokenInput,
    ) -> Result<String, AttemptStop<CancelCode>> {
        note_pid(&input.token, "started")?;
        std::thread::sleep(CANCEL_WAIT);
        note_pid(&input.token, "ended")?;
        Ok("finished".to_owned())
    }
}

pub struct CancelIgnoredLeaveToBody;
#[perennial::task]
impl BlockingTask for CancelIgnoredLeaveToBody {
    const NAME: &'static str = "e2e_cancel_ignored_no_grace";
    type Input = TokenInput;
    type Output = String;
    type Error = CancelCode;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(300))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .on_stop_request(OnStopRequest::LeaveToBody)
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: TokenInput,
    ) -> Result<String, AttemptStop<CancelCode>> {
        note_pid(&input.token, "started")?;
        std::thread::sleep(IGNORED_RUN);
        note_pid(&input.token, "ended")?;
        Ok("finished".to_owned())
    }
}
