//! Execution-class tasks (`shared_async` and `shared_thread`) for the child model
//! E2E suite (v0.9.0).

use std::time::Duration;

use horsies::{
    blocking, Attempt, BlockingTask, Execution, NoError, OnStopRequest, Retention, Retry, Task,
    TaskDefinitionSpec,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::markers;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MillisInput {
    pub milliseconds: u64,
}

fn shared_async_exec() -> Execution<horsies::AsyncBody> {
    Execution::shared_async(DEFAULT_QUEUE, Duration::from_secs(1))
}

fn shared_thread_exec() -> Execution<horsies::BlockingBody> {
    Execution::shared_thread(DEFAULT_QUEUE)
}

pub struct SharedHealthcheck;
impl Task for SharedHealthcheck {
    const NAME: &'static str = "e2e_shared_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            shared_async_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("ready".to_owned())
    }
}

pub struct ThreadHealthcheck;
impl BlockingTask for ThreadHealthcheck {
    const NAME: &'static str = "e2e_thread_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            shared_thread_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<String, NoError> {
        Ok("ready".to_owned())
    }
}

pub struct SharedSleep;
impl Task for SharedSleep {
    const NAME: &'static str = "e2e_shared_sleep";
    type Input = MillisInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            shared_async_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, input: MillisInput) -> Result<String, NoError> {
        let start = markers::unix_millis();
        tokio::time::sleep(Duration::from_millis(input.milliseconds)).await;
        let end = markers::unix_millis();
        Ok(format!("{}:{start}:{end}", std::process::id()))
    }
}

pub struct SharedHang;
impl Task for SharedHang {
    const NAME: &'static str = "e2e_shared_hang";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            shared_async_exec(),
            Duration::from_secs(2),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok("late".to_owned())
    }
}

pub struct SharedCooperative;
impl Task for SharedCooperative {
    const NAME: &'static str = "e2e_shared_cooperative";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            shared_async_exec(),
            Duration::from_secs(2),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(attempt: Attempt, _input: ()) -> Result<String, NoError> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while tokio::time::Instant::now() < deadline {
            if attempt.stop_request().is_some() {
                return Ok("stopped".to_owned());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok("late".to_owned())
    }
}

pub struct ThreadSleep;
impl BlockingTask for ThreadSleep {
    const NAME: &'static str = "e2e_thread_sleep";
    type Input = MillisInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            shared_thread_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: MillisInput) -> Result<String, NoError> {
        let start = markers::unix_millis();
        std::thread::sleep(Duration::from_millis(input.milliseconds));
        let end = markers::unix_millis();
        Ok(format!("{}:{start}:{end}", std::process::id()))
    }
}

pub struct ThreadHang;
impl BlockingTask for ThreadHang {
    const NAME: &'static str = "e2e_thread_hang";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            shared_thread_exec(),
            Duration::from_secs(2),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, _input: ()) -> Result<String, NoError> {
        std::thread::sleep(Duration::from_secs(60));
        Ok("late".to_owned())
    }
}

pub struct OutlivesDrain;
impl BlockingTask for OutlivesDrain {
    const NAME: &'static str = "e2e_outlives_drain";
    type Input = MillisInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            Execution::isolated(
                DEFAULT_QUEUE,
                Duration::from_secs(1),
                OnStopRequest::KillAfterGrace,
            ),
            Duration::from_secs(60),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: MillisInput) -> Result<String, NoError> {
        std::thread::sleep(Duration::from_millis(input.milliseconds));
        Ok("survived".to_owned())
    }
}
