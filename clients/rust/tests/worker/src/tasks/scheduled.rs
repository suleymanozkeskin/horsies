//! Scheduled tasks for `Instance::Scheduler` (v0.9.0).

use std::time::Duration;

use perennial::{Attempt, AttemptStop, Execution, NoError, Retention, Task, TaskSpec};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduledArgsInput {
    pub value: i64,
}

pub struct ScheduledSimple;
#[perennial::task]
impl Task for ScheduledSimple {
    const NAME: &'static str = "e2e_scheduled_simple";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("scheduled".to_owned())
    }
}

pub struct ScheduledWithArgs;
#[perennial::task]
impl Task for ScheduledWithArgs {
    const NAME: &'static str = "e2e_scheduled_with_args";
    type Input = ScheduledArgsInput;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(
        _attempt: Attempt,
        input: ScheduledArgsInput,
    ) -> Result<i64, AttemptStop<NoError>> {
        Ok(input.value * 2)
    }
}

pub struct CatchUpTask;
#[perennial::task]
impl Task for CatchUpTask {
    const NAME: &'static str = "e2e_catch_up_task";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("caught_up".to_owned())
    }
}

pub struct CronTask;
#[perennial::task]
impl Task for CronTask {
    const NAME: &'static str = "e2e_cron_task";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, AttemptStop<NoError>> {
        Ok("cron".to_owned())
    }
}
