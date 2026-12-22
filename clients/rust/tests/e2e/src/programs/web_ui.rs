//! Scenario OBS-04: a small graph and durable program read through the web UI JSON routes.
//!
//! Graph `obs04_graph(label)` waits for the signal `obs04_go` at node `approval` (until 30 s), sleeps 1 s at node
//! `nap`, runs the child durable function `obs04_child` at node `child`, and runs the task `obs04_step` at node
//! `finish`. `obs04_child` runs one step of the same task. `obs04_bad` raises at once and quarantines with
//! `WORKFLOW_CODE_RAISED`.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, RunStop, Signal, StepError, Task, TaskSpec, Worker,
    WorkflowContext, WorkflowRunId,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(30);
pub const NAP: Duration = Duration::from_secs(1);
pub const SIGNAL_NAME: &str = "obs04_go";

pub const GO: Signal<Go, Infallible> = Signal::new(SIGNAL_NAME, 4);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Go {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkOut {
    pub label: String,
}

pub struct Step;

#[horsies::task]
impl Task for Step {
    const NAME: &'static str = "obs04_step";
    type Input = WorkIn;
    type Output = WorkOut;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(_attempt: Attempt, value: WorkIn) -> Result<WorkOut, AttemptStop<NoError>> {
        Ok(WorkOut { label: value.label })
    }
}

pub struct Child;

#[horsies::workflow]
impl DurableFunction for Child {
    const NAME: &'static str = "obs04_child";
    const VERSION: u16 = 1;
    type Input = WorkIn;
    type Output = WorkOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: WorkIn) -> Result<WorkOut, RunStop<NoError>> {
        match ctx.run_step(Step::call(value)).await {
            Ok(done) => Ok(done),
            Err(StepError::Failed(never)) => match never {},
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}

pub struct Bad;

#[horsies::workflow]
impl DurableFunction for Bad {
    const NAME: &'static str = "obs04_bad";
    const VERSION: u16 = 1;
    type Input = WorkIn;
    type Output = WorkOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: WorkIn) -> Result<WorkOut, RunStop<NoError>> {
        panic!("obs04 failure for {}", value.label)
    }
}

pub struct ObsGraph;

#[horsies::workflow]
impl Graph for ObsGraph {
    const NAME: &'static str = "obs04_graph";
    const VERSION: u16 = 1;
    type Input = WorkIn;
    type Output = WorkOut;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            WorkIn {
                label: "check".to_owned(),
            },
        )
        .signal(GO)
    }

    fn build(g: &mut GraphBuilder, value: WorkIn) -> GraphEnd<WorkOut> {
        let approval = g.signal_wait(
            "approval",
            GO.arrival_matching(&value.label),
            APPROVAL_WINDOW,
        );
        let nap = g.sleep_after("nap", NAP, AllOf::new().completed(&approval));
        let child_node = g.child_after(
            "child",
            Child::call(WorkIn {
                label: value.label.clone(),
            }),
            AllOf::new().completed(&nap),
        );
        let finish = g.task_after(
            "finish",
            Step::call(WorkIn {
                label: value.label.clone(),
            }),
            AllOf::new().completed(&child_node),
        );
        g.end(&finish, AllOf::new().completed(&finish))
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<Step>()
        .durable_function::<Child>()
        .durable_function::<Bad>()
        .graph::<ObsGraph>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("obs04-worker", 1, 4)
}

pub fn graph_call(label: impl Into<String>) -> GraphCall<WorkIn, WorkOut> {
    ObsGraph::call(WorkIn {
        label: label.into(),
    })
}

pub fn bad_call(label: impl Into<String>) -> DurableFunctionCall<WorkIn, WorkOut, NoError> {
    Bad::call(WorkIn {
        label: label.into(),
    })
}

pub type ChildRef = DurableRunRef<WorkIn, WorkOut, NoError>;

pub fn child_ref(id: WorkflowRunId) -> ChildRef {
    Child::ref_of(id)
}

pub type GraphRef = GraphRunRef<WorkIn, WorkOut>;
