//! Custom-queue tasks (`high`, `normal`, `low`) for `Instance::CustomQueues` (v0.9.0).

use std::time::Duration;

use horsies::{
    blocking, Attempt, BlockingTask, Execution, NoError, OnStopRequest, Queue, Retention, Retry,
    Task, TaskDefinitionSpec,
};

use crate::instance::{HIGH_QUEUE, LOW_QUEUE, NORMAL_QUEUE};
use crate::tasks::basic::DurationInput;

fn isolated_on(queue: Queue) -> Execution<horsies::AnyBody> {
    Execution::isolated(queue, Duration::from_secs(2), OnStopRequest::KillAfterGrace)
}

pub struct CustomHealthcheck;
impl Task for CustomHealthcheck {
    const NAME: &'static str = "e2e_custom_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_on(HIGH_QUEUE),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("ready".to_owned())
    }
}

pub struct HighTask;
impl Task for HighTask {
    const NAME: &'static str = "e2e_high";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_on(HIGH_QUEUE),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("high".to_owned())
    }
}

pub struct NormalTask;
impl Task for NormalTask {
    const NAME: &'static str = "e2e_normal";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_on(NORMAL_QUEUE),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("normal".to_owned())
    }
}

pub struct LowTask;
impl Task for LowTask {
    const NAME: &'static str = "e2e_low";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_on(LOW_QUEUE),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("low".to_owned())
    }
}

pub struct SlowHighTask;
impl BlockingTask for SlowHighTask {
    const NAME: &'static str = "e2e_slow_high";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            isolated_on(HIGH_QUEUE),
            Duration::from_secs(60),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: DurationInput) -> Result<String, NoError> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct SlowNormalTask;
impl BlockingTask for SlowNormalTask {
    const NAME: &'static str = "e2e_slow_normal";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            isolated_on(NORMAL_QUEUE),
            Duration::from_secs(60),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: DurationInput) -> Result<String, NoError> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct SlowLowTask;
impl BlockingTask for SlowLowTask {
    const NAME: &'static str = "e2e_slow_low";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self, horsies::BlockingBody> {
        TaskDefinitionSpec::new_blocking(
            isolated_on(LOW_QUEUE),
            Duration::from_secs(60),
            Retry::none(),
            Retention::days(7),
        )
    }
    fn run(_attempt: blocking::Attempt, input: DurationInput) -> Result<String, NoError> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}
