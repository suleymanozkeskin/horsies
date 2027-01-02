//! A durable function with more waiting steps than the engine ends in one batch.
//!
//! - `HeldStep` is a task on the queue `HELD`. The scenario pauses that queue first, so no run of the task begins.
//! - The durable function `FanOut` starts as many steps of `HeldStep` as its input says, and waits for the signal
//!   `STOP_THEM`. Then it stops all of them with one `stop_steps_list` call and gives their number.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, Execution, NoError, Queue, RunStop, Signal, Task, TaskRunId, TaskRunRef,
    TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, mixed_worker, start_only};

pub const HELD: Queue = Queue::new("many_open_steps_held", 50);

/// One more than the engine ends in one batch (`END_BATCH_MAXIMUM` of `core/model/src/core/defaults.rs`, 64).
pub const STEPS: u32 = 65;

/// The until bound of the wait: far above the scenario, so only the signal or the end of the run ends the wait.
pub const WAIT_WINDOW: Duration = Duration::from_secs(5 * 60);
const ISOLATED_PROCESSES: u32 = 1;

pub const STOP_THEM: Signal<StopThem, Infallible> = Signal::new("many_open_steps_stop_them", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopThem {
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FanOutIn {
    pub steps: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepIn {
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDone {
    pub number: u32,
}

/// How many steps the function stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stopped {
    pub steps: u32,
}

pub struct HeldStep;

#[perennial::task]
impl Task for HeldStep {
    const NAME: &'static str = "many_open_steps_held_step";
    type Input = StepIn;
    type Output = StepDone;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).queue(HELD)
    }

    async fn run(attempt: Attempt, value: StepIn) -> Result<StepDone, AttemptStop<NoError>> {
        start_only("held_step", &value.number.to_string(), &attempt).await;
        Ok(StepDone {
            number: value.number,
        })
    }
}

pub struct FanOut;

#[perennial::workflow]
impl DurableFunction for FanOut {
    const NAME: &'static str = "many_open_steps_fan_out";
    const VERSION: u16 = 1;
    type Input = FanOutIn;
    type Output = Stopped;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(STOP_THEM)
    }

    async fn run(ctx: WorkflowContext, value: FanOutIn) -> Result<Stopped, RunStop<NoError>> {
        let mut steps = Vec::new();
        for number in 1..=value.steps {
            steps.push(ctx.start_step(HeldStep::step_call(StepIn { number })).await);
        }
        match ctx.wait(STOP_THEM.arrival(), WAIT_WINDOW).await {
            BoundedWaitAnswer::Member(_) => {}
            BoundedWaitAnswer::TimeReached(_) => panic!("no stop came within {WAIT_WINDOW:?}"),
        }
        ctx.stop_steps_list(steps).await;
        Ok(Stopped { steps: value.steps })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<HeldStep>()
        .durable_function::<FanOut>()
}

/// The worker of these definitions, with shared async seats.
pub fn worker() -> Worker {
    mixed_worker("many-open-steps", ISOLATED_PROCESSES)
}

pub fn fan_out_call() -> DurableFunctionCall<FanOutIn, Stopped, NoError> {
    FanOut::call(FanOutIn { steps: STEPS })
}

pub fn held_step_ref(id: TaskRunId) -> TaskRunRef<StepIn, StepDone, NoError> {
    HeldStep::ref_of(id)
}
