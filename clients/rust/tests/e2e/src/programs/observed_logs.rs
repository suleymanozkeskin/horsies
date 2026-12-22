//! Scenario OBS-01 JSON logs: a durable run on a live worker whose logs are JSON lines.
//!
//! The durable function `e13p_duty` runs the shared task `e13p_slow`, whose body sleeps past its one-second timeout.
//! The timeout log line names the task run and its attempt in the API text form. The worker logs JSON lines.

use std::time::Duration;

use horsies::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, Execution, InvalidConfig, LogFormat, NoError,
    RunStop, StepError, Task, TaskSpec, Telemetry, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(10 * 60);
pub const STEP_TIMEOUT: Duration = Duration::from_secs(1);
pub const SLOW_SLEEP: Duration = Duration::from_secs(5);
pub const TASK_NAME: &str = "e13p_slow";
pub const WORKFLOW_NAME: &str = "e13p_duty";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogOut {
    pub label: String,
    pub timed_out: bool,
}

pub struct Slow;

#[horsies::task]
impl Task for Slow {
    const NAME: &'static str = TASK_NAME;
    type Input = LogIn;
    type Output = LogOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, STEP_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: LogIn) -> Result<LogOut, AttemptStop<NoError>> {
        tokio::time::sleep(SLOW_SLEEP).await;
        Ok(LogOut {
            label: value.label,
            timed_out: false,
        })
    }
}

pub struct Duty;

#[horsies::workflow]
impl DurableFunction for Duty {
    const NAME: &'static str = WORKFLOW_NAME;
    const VERSION: u16 = 1;
    type Input = LogIn;
    type Output = LogOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: LogIn) -> Result<LogOut, RunStop<NoError>> {
        match ctx.run_step(Slow::call(value.clone())).await {
            Ok(done) => Ok(done),
            Err(StepError::Failed(never)) => match never {},
            Err(StepError::NotCompleted(_)) => Ok(LogOut {
                label: value.label,
                timed_out: true,
            }),
        }
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<Slow>().durable_function::<Duty>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("e13p-worker", 1, 2)
}

pub fn client(url: &str) -> Result<Client, InvalidConfig> {
    Client::create(
        definitions(),
        Config::new(Database::new(url))
            .worker(worker())
            .telemetry(Telemetry::new().logs(LogFormat::Json)),
    )
}

pub fn duty_call(input: LogIn) -> DurableFunctionCall<LogIn, LogOut, NoError> {
    Duty::call(input)
}
