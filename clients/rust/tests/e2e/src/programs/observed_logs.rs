//! Scenario OBS-01 JSON logs: durable runs on a live worker whose logs are JSON lines.
//!
//! The durable function `e13p_duty` runs the shared task `e13p_slow`, whose body sleeps past its one-second timeout.
//! The timeout log line names the task run, its attempt and its step in the API text form.
//!
//! The durable function `e13p_held` blocks its isolated child past the wake-up time limit and the cancel grace, so the
//! worker kills the child. Its worker has a wake-up crash limit of 1: the run is quarantined after that one wake-up,
//! and the log line names the run and that wake-up.
//!
//! The workers log JSON lines.

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, Execution, InvalidConfig, IsolatedProcesses,
    LogFormat, NoError, RunStop, StepError, Task, TaskSpec, Telemetry, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, SELF_STOP_AFTER, SHUTDOWN_WAIT_LIMIT,
};
use crate::selection::Mode;

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(10 * 60);
pub const STEP_TIMEOUT: Duration = Duration::from_secs(1);
pub const SLOW_SLEEP: Duration = Duration::from_secs(5);
/// The wake-up time limit of the worker that serves `e13p_held`.
pub const HELD_TIME_LIMIT: Duration = Duration::from_secs(2);
const HELD_TIME_SLICE: Duration = Duration::from_secs(1);
const HELD_LINGER: Duration = Duration::from_millis(500);
/// The body of `e13p_held` blocks its child for longer than the limit and the cancel grace: the worker ends it.
const HELD_SLEEP: Duration = Duration::from_secs(120);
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

#[perennial::task]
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

#[perennial::workflow]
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
        match ctx.run_step(Slow::step_call(value.clone())).await {
            Ok(done) => Ok(done),
            Err(StepError::Failed(never)) => match never {},
            Err(StepError::NotCompleted(_)) => Ok(LogOut {
                label: value.label,
                timed_out: true,
            }),
        }
    }
}

pub struct Held;

#[perennial::workflow]
impl DurableFunction for Held {
    const NAME: &'static str = "e13p_held";
    const VERSION: u16 = 1;
    type Input = LogIn;
    type Output = LogOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: LogIn) -> Result<LogOut, RunStop<NoError>> {
        std::thread::sleep(HELD_SLEEP);
        Ok(LogOut {
            label: value.label,
            timed_out: false,
        })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new().task::<Slow>().durable_function::<Duty>()
}

/// The definitions of the isolated worker: the durable function that does not stop.
pub fn held_definitions() -> Definitions {
    Definitions::new().durable_function::<Held>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("e13p-worker", 1, 2)
}

fn held_worker() -> Worker {
    Worker::new("e13p-held-worker")
        .isolated(IsolatedProcesses::new(1))
        .workflows(
            WorkflowPolicy::new(1)
                .wake_up_time_limit(HELD_TIME_LIMIT)
                .wake_up_time_slice(HELD_TIME_SLICE)
                .linger(HELD_LINGER),
        )
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

/// The worker client of one mode: the isolated worker serves `e13p_held`, the shared one `e13p_duty`.
pub fn client(mode: Mode, url: &str) -> Result<Client, InvalidConfig> {
    let (definitions, worker) = match mode {
        Mode::Isolated => (held_definitions(), held_worker()),
        Mode::SharedAsync => (definitions(), worker()),
        Mode::SharedThread => panic!("OBS-01 logs run on isolated and shared async seats"),
    };
    Client::create(
        definitions,
        Config::new(Database::new(url))
            .worker(worker)
            .telemetry(Telemetry::new().logs(LogFormat::Json)),
    )
}

pub fn duty_call(input: LogIn) -> DurableFunctionCall<LogIn, LogOut, NoError> {
    Duty::call(input)
}

pub fn held_call(input: LogIn) -> DurableFunctionCall<LogIn, LogOut, NoError> {
    Held::call(input)
}
