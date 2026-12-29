//! Custom-queue tasks (`high`, `normal`, `low`) for `Instance::CustomQueues` (v0.9.0).

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, NoError, Retention, Task,
    TaskSpec, blocking,
};

use crate::instance::{HIGH_QUEUE, LOW_QUEUE, NORMAL_QUEUE, PRIORITY_ZERO_QUEUE};
use crate::tasks::basic::DurationInput;

pub struct CustomHealthcheck;
#[perennial::task]
impl Task for CustomHealthcheck {
    const NAME: &'static str = "e2e_custom_healthcheck";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(HIGH_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("ready".to_owned())
    }
}

pub struct HighTask;
#[perennial::task]
impl Task for HighTask {
    const NAME: &'static str = "e2e_high";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(HIGH_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("high".to_owned())
    }
}

pub struct NormalTask;
#[perennial::task]
impl Task for NormalTask {
    const NAME: &'static str = "e2e_normal";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(NORMAL_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("normal".to_owned())
    }
}

pub struct LowTask;
#[perennial::task]
impl Task for LowTask {
    const NAME: &'static str = "e2e_low";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(LOW_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("low".to_owned())
    }
}

pub struct SlowHighTask;
#[perennial::task]
impl BlockingTask for SlowHighTask {
    const NAME: &'static str = "e2e_slow_high";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(HIGH_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: DurationInput,
    ) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct SlowNormalTask;
#[perennial::task]
impl BlockingTask for SlowNormalTask {
    const NAME: &'static str = "e2e_slow_normal";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(NORMAL_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: DurationInput,
    ) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}

pub struct SlowLowTask;
#[perennial::task]
impl BlockingTask for SlowLowTask {
    const NAME: &'static str = "e2e_slow_low";
    type Input = DurationInput;
    type Output = String;
    type Error = NoError;
    fn spec() -> BlockingTaskSpec<Self> {
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(60))
            .queue(LOW_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    fn run(
        _attempt: blocking::Attempt,
        input: DurationInput,
    ) -> Result<String, AttemptStop<NoError>> {
        std::thread::sleep(Duration::from_millis(input.duration_ms));
        Ok(format!("slept_{}", input.duration_ms))
    }
}

/// The task of [`crate::instance::Instance::QueuePriorityOutOfBound`]: its queue's priority is outside 1 to 100.
pub struct PriorityZeroTask;
#[perennial::task]
impl Task for PriorityZeroTask {
    const NAME: &'static str = "e2e_priority_zero";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(PRIORITY_ZERO_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("never runs".to_owned())
    }
}
