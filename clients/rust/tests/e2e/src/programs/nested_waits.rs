//! Scenario CMP-02: a wait whose members are runs that wait themselves.
//!
//! The durable function `gather_crews` starts one child `gather_crew` for each crew and waits for all of them.
//! `gather_crew` starts one step `work` for each worker of its crew and waits for all of them. The body of `work` stands
//! at the gate of its crew, so the test decides when the members of each inner wait end.

use perennial::{
    Attempt, AttemptStop, ChildAtParentEnd, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, NoError, RunStop, Task, TaskSpec, Worker,
    WorkflowContext, WorkflowRunId,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, effect_core};

/// The members of the wait of a crew: the fewest with a first and a last end.
pub const WORKERS_PER_CREW: u32 = 2;
/// The smallest count of the worker profile: no work of the program is isolated.
pub const ISOLATED_PROCESSES: u32 = 1;
/// Room for the four `work` bodies at their gates and for the wake-ups of the parent and of its two child runs.
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Crews {
    pub names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Crew {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shift {
    pub crew: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Worked {
    pub crew: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrewDone {
    pub name: String,
    pub workers: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrewsDone {
    pub crews: Vec<CrewDone>,
}

pub fn crew_gate(crew: &str) -> String {
    format!("crew:{crew}")
}

pub fn shift_key(crew: &str, number: u32) -> String {
    format!("{crew}:{number}")
}

pub struct Work;
#[perennial::task]
impl Task for Work {
    const NAME: &'static str = "cmp02_work";
    type Input = Shift;
    type Output = Worked;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: Shift) -> Result<Worked, AttemptStop<NoError>> {
        let key = shift_key(&input.crew, input.number);
        effect_core("work", &key, &attempt, Some(&crew_gate(&input.crew))).await;
        Ok(Worked {
            crew: input.crew,
            number: input.number,
        })
    }
}

pub struct GatherCrew;
#[perennial::workflow]
impl DurableFunction for GatherCrew {
    const NAME: &'static str = "cmp02_gather_crew";
    const VERSION: u16 = 1;
    type Input = Crew;
    type Output = CrewDone;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, input: Crew) -> Result<CrewDone, RunStop<NoError>> {
        let mut shifts = Vec::new();
        for number in 0..WORKERS_PER_CREW {
            let shift = Shift {
                crew: input.name.clone(),
                number,
            };
            shifts.push(ctx.start_step(Work::step_call(shift)).await);
        }
        let mut workers = Vec::new();
        for outcome in ctx.wait_all_list(shifts).await {
            workers.push(outcome?.number);
        }
        Ok(CrewDone {
            name: input.name,
            workers,
        })
    }
}

pub struct GatherCrews;
#[perennial::workflow]
impl DurableFunction for GatherCrews {
    const NAME: &'static str = "cmp02_gather_crews";
    const VERSION: u16 = 1;
    type Input = Crews;
    type Output = CrewsDone;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, input: Crews) -> Result<CrewsDone, RunStop<NoError>> {
        let mut children = Vec::new();
        for name in input.names {
            children.push(
                ctx.start_child(
                    GatherCrew::child_call(Crew { name }),
                    ChildAtParentEnd::Cancel,
                )
                .await,
            );
        }
        let mut crews = Vec::new();
        for outcome in ctx.wait_all_list(children).await {
            crews.push(outcome?);
        }
        Ok(CrewsDone { crews })
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<Work>()
        .durable_function::<GatherCrew>()
        .durable_function::<GatherCrews>()
}

pub fn worker() -> Worker {
    mixed_worker_seats(
        "cmp02-nested-waits",
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}

pub fn gather_crews_call(names: &[&str]) -> DurableFunctionCall<Crews, CrewsDone, NoError> {
    GatherCrews::call(Crews {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
    })
}

pub fn gather_crew_ref(id: WorkflowRunId) -> DurableRunRef<Crew, CrewDone, NoError> {
    GatherCrew::ref_of(id)
}
