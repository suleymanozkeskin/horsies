//! Scheduled tasks for `Instance::Scheduler` (v0.9.0).

use std::time::Duration;

use horsies::{
    Attempt, Execution, NoError, OnStopRequest, Retention, Retry, Task, TaskDefinitionSpec,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;

fn isolated_exec() -> Execution<horsies::AnyBody> {
    Execution::isolated(
        DEFAULT_QUEUE,
        Duration::from_secs(2),
        OnStopRequest::KillAfterGrace,
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduledArgsInput {
    pub value: i64,
}

pub struct ScheduledSimple;
impl Task for ScheduledSimple {
    const NAME: &'static str = "e2e_scheduled_simple";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("scheduled".to_owned())
    }
}

pub struct ScheduledWithArgs;
impl Task for ScheduledWithArgs {
    const NAME: &'static str = "e2e_scheduled_with_args";
    type Input = ScheduledArgsInput;
    type Output = i64;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, input: ScheduledArgsInput) -> Result<i64, NoError> {
        Ok(input.value * 2)
    }
}

pub struct CatchUpTask;
impl Task for CatchUpTask {
    const NAME: &'static str = "e2e_catch_up_task";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("caught_up".to_owned())
    }
}

pub struct CronTask;
impl Task for CronTask {
    const NAME: &'static str = "e2e_cron_task";
    type Input = ();
    type Output = String;
    type Error = NoError;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, _input: ()) -> Result<String, NoError> {
        Ok("cron".to_owned())
    }
}
