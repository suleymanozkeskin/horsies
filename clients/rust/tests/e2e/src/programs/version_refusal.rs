//! Scenario OBS-01, a refused version move: the durable function `obs01_refused_move` in two versions that record
//! different first steps, so a run that recorded the step of version 1 cannot move to version 2.
//!
//! Version 1 runs `obs01_first`, waits for the signal `obs01_move_go` and completes. Version 2 runs `obs01_other` first.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, Execution, MatchKeyRequired, NoError, RunStop, Signal, Task, TaskSpec,
    Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::GATED_BODY_TIMEOUT;

const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
/// Far above the scenario: only a missing signal reaches it.
const SIGNAL_WINDOW: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveGo {
    pub label: String,
}

pub const MOVE_GO: Signal<MoveGo, Infallible, MatchKeyRequired> =
    Signal::new("obs01_move_go", 2).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveIn {
    pub label: String,
}

pub struct FirstStep;
#[perennial::task]
impl Task for FirstStep {
    const NAME: &'static str = "obs01_first";
    type Input = MoveIn;
    type Output = MoveIn;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, input: MoveIn) -> Result<MoveIn, AttemptStop<NoError>> {
        Ok(input)
    }
}

pub struct OtherStep;
#[perennial::task]
impl Task for OtherStep {
    const NAME: &'static str = "obs01_other";
    type Input = MoveIn;
    type Output = MoveIn;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, input: MoveIn) -> Result<MoveIn, AttemptStop<NoError>> {
        Ok(input)
    }
}

/// The part of both versions after their first step: wait for the signal of the run, then return the input.
async fn after_first_step(
    ctx: &WorkflowContext,
    value: MoveIn,
) -> Result<MoveIn, RunStop<NoError>> {
    match ctx
        .wait(MOVE_GO.arrival_matching(&value.label), SIGNAL_WINDOW)
        .await
    {
        BoundedWaitAnswer::Member(_) => Ok(value),
        BoundedWaitAnswer::TimeReached(_) => {
            panic!("obs01_refused_move {}: no signal", value.label)
        }
    }
}

pub struct VersionOne;
#[perennial::workflow]
impl DurableFunction for VersionOne {
    const NAME: &'static str = "obs01_refused_move";
    const VERSION: u16 = 1;
    type Input = MoveIn;
    type Output = MoveIn;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(MOVE_GO)
            .other_target(FirstStep::definition())
    }

    async fn run(ctx: WorkflowContext, value: MoveIn) -> Result<MoveIn, RunStop<NoError>> {
        match ctx.run_step(FirstStep::step_call(value.clone())).await {
            Ok(_) => after_first_step(&ctx, value).await,
            Err(failure) => Err(failure.into()),
        }
    }
}

pub struct VersionTwo;
#[perennial::workflow]
impl DurableFunction for VersionTwo {
    const NAME: &'static str = "obs01_refused_move";
    const VERSION: u16 = 2;
    type Input = MoveIn;
    type Output = MoveIn;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(MOVE_GO)
            .other_target(OtherStep::definition())
    }

    async fn run(ctx: WorkflowContext, value: MoveIn) -> Result<MoveIn, RunStop<NoError>> {
        match ctx.run_step(OtherStep::step_call(value.clone())).await {
            Ok(_) => after_first_step(&ctx, value).await,
            Err(failure) => Err(failure.into()),
        }
    }
}

pub fn version_one_call(input: MoveIn) -> DurableFunctionCall<MoveIn, MoveIn, NoError> {
    VersionOne::call(input)
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<FirstStep>()
        .task::<OtherStep>()
        .durable_function::<VersionOne>()
        .durable_function::<VersionTwo>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("obs01-refused-move", 1, 4)
}
