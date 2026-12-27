//! Execution-class tasks (`shared_async` and `shared_thread`) for the child model
//! E2E suite (v0.9.0).

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, BuiltInCode, Execution, NoError,
    Retention, Retry, StopRequestAnswer, Task, TaskSpec, blocking,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MillisInput {
    pub milliseconds: u64,
}

pub struct SharedHealthcheck;
#[perennial::task]
impl Task for SharedHealthcheck {
    const NAME: &'static str = "e2e_shared_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("ready".to_owned())
    }
}

pub struct ThreadHealthcheck;
#[perennial::task]
impl BlockingTask for ThreadHealthcheck {
    const NAME: &'static str = "e2e_thread_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("ready".to_owned())
    }
}

pub struct SharedSleep;
#[perennial::task]
impl Task for SharedSleep {
    const NAME: &'static str = "e2e_shared_sleep";
    type Input = MillisInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: MillisInput) -> Result<String, AttemptStop<NoError>> {
        let start = markers::unix_millis();
        tokio::time::sleep(Duration::from_millis(input.milliseconds)).await;
        let end = markers::unix_millis();
        Ok(format!("{}:{start}:{end}", std::process::id()))
    }
}

pub struct SharedHang;
#[perennial::task]
impl Task for SharedHang {
    const NAME: &'static str = "e2e_shared_hang";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(2))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok("late".to_owned())
    }
}

pub struct SharedCooperative;
#[perennial::task]
impl Task for SharedCooperative {
    const NAME: &'static str = "e2e_shared_cooperative";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(2))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while tokio::time::Instant::now() < deadline {
            if matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_)) {
                return Ok("stopped".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok("late".to_owned())
    }
}

pub struct ThreadSleep;
#[perennial::task]
impl BlockingTask for ThreadSleep {
    const NAME: &'static str = "e2e_thread_sleep";
    type Input = MillisInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: MillisInput,
    ) -> Result<String, AttemptStop<NoError>> {
        let start = markers::unix_millis();
        std::thread::sleep(Duration::from_millis(input.milliseconds));
        let end = markers::unix_millis();
        Ok(format!("{}:{start}:{end}", std::process::id()))
    }
}

pub struct ThreadHang;
#[perennial::task]
impl BlockingTask for ThreadHang {
    const NAME: &'static str = "e2e_thread_hang";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(2))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(Duration::from_secs(60));
        Ok("late".to_owned())
    }
}

pub struct OutlivesDrain;
#[perennial::task]
impl BlockingTask for OutlivesDrain {
    const NAME: &'static str = "e2e_outlives_drain";
    type Input = MillisInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(1))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: MillisInput,
    ) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(Duration::from_millis(input.milliseconds));
        Ok("survived".to_owned())
    }
}

pub struct ThreadNeighbour;
#[perennial::task]
impl BlockingTask for ThreadNeighbour {
    const NAME: &'static str = "e2e_thread_neighbour";
    type Input = crate::tasks::basic::TokenInput;
    type Output = u32;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: crate::tasks::basic::TokenInput,
    ) -> Result<u32, AttemptStop<NoError>> {
        let _ = markers::append_line(
            &format!("{}-neighbour", input.token),
            &std::process::id().to_string(),
        );
        std::thread::sleep(Duration::from_secs(5));
        Ok(std::process::id())
    }
}

pub struct ThreadTimeoutRetry;
#[perennial::task]
impl BlockingTask for ThreadTimeoutRetry {
    const NAME: &'static str = "e2e_thread_timeout_retry";
    type Input = crate::tasks::basic::TokenInput;
    type Output = u32;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Shared, Duration::from_secs(1))
            .queue(DEFAULT_QUEUE)
            .retry(Retry::fixed(2, Duration::from_secs(1)).on_built_in(&[BuiltInCode::TaskTimeout]))
            .retention(Retention::days(7))
    }
    fn run(
        attempt: blocking::Attempt,
        input: crate::tasks::basic::TokenInput,
    ) -> Result<u32, AttemptStop<NoError>> {
        let pid = std::process::id();
        let number = attempt.number();
        let _ = markers::append_line(
            &format!("{}-retry", input.token),
            &format!("{number}:start:{}:{pid}", markers::unix_millis()),
        );
        if number == 1 {
            std::thread::sleep(Duration::from_millis(2_500));
        }
        let _ = markers::append_line(
            &format!("{}-retry", input.token),
            &format!("{number}:end:{}:{pid}", markers::unix_millis()),
        );
        Ok(pid)
    }
}
