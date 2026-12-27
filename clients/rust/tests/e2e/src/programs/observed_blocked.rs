//! Scenario OBS-01: a blocked run and a refused fire, on a worker with a metrics endpoint.
//!
//! The durable function `obs01_broken` panics in its body, so its first wake-up quarantines its run. The interval
//! schedule `obs01_held_tick` (every 2 s) starts the task `obs01_held`, which holds the one place of the run limit
//! `obs01_held_place` (`Refuse`) at a gate, so every later fire is refused while the gate is closed.

use std::time::Duration;

use chrono_tz::UTC;
use perennial::{
    Attempt, AttemptStop, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionSpec, Execution, InvalidConfig, MetricsEndpoint, NoError, RunLimit, RunStop,
    Schedule, SchedulePattern, ScheduleSet, Scheduler, Task, TaskSpec, Telemetry, WhenFull, Worker,
    WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::back_office::SCHEDULER_CHECK_INTERVAL;
use crate::programs::common::{GATED_BODY_TIMEOUT, start_only, wait_at_gate};

pub const SCHEDULE: &str = "obs01_held_tick";
pub const HELD_GATE: &str = "obs01_held";
pub const HELD_PLACE: RunLimit = RunLimit::new("obs01_held_place", 1, WhenFull::Refuse);
const WORKFLOW_DEADLINE: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

pub struct Held;
#[perennial::task]
impl Task for Held {
    const NAME: &'static str = "obs01_held";
    type Input = Label;
    type Output = Label;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).run_limit(HELD_PLACE)
    }

    async fn run(attempt: Attempt, input: Label) -> Result<Label, AttemptStop<NoError>> {
        start_only("obs01_held", &input.label, &attempt).await;
        wait_at_gate("obs01_held", &input.label, HELD_GATE).await;
        Ok(input)
    }
}

pub struct Broken;
#[perennial::workflow]
impl DurableFunction for Broken {
    const NAME: &'static str = "obs01_broken";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Label;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Label, RunStop<NoError>> {
        panic!("obs01_broken always panics ({})", value.label);
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<Held>()
        .durable_function::<Broken>()
        .schedules(ScheduleSet::new("test").schedule(Schedule::new(
            SCHEDULE,
            Held::call(Label {
                label: "tick".to_owned(),
            }),
            SchedulePattern::interval(Duration::from_secs(2)),
            UTC,
            1,
        )))
}

pub fn worker() -> Worker {
    mixed_worker_seats("obs01-blocked", 1, 4)
}

pub fn client(url: &str, port: Option<u16>) -> Result<Client, InvalidConfig> {
    let telemetry = match port {
        Some(port) => Telemetry::new().metrics(MetricsEndpoint::new(port)),
        None => Telemetry::new(),
    };
    Client::create(
        definitions(),
        Config::new(Database::new(url))
            .worker(worker())
            .scheduler(Scheduler::new().check_interval(SCHEDULER_CHECK_INTERVAL))
            .telemetry(telemetry),
    )
}
