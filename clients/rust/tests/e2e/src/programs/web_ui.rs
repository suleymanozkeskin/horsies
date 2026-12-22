//! Scenario OBS-04: a small graph and durable programs read through the web UI JSON routes.
//!
//! Graph `obs04_graph(label)` waits for the signal `obs04_go` at node `approval` (until 30 s), sleeps 1 s at node
//! `nap`, runs the child durable function `obs04_child` at node `child`, and runs the task `obs04_step` at node
//! `finish`. `obs04_child` runs one step of the same task. `obs04_bad` raises at once, holds the one place of
//! `obs04_limit`, and quarantines with `WORKFLOW_CODE_RAISED`. `obs04_segment` fills its four-step segment and
//! completes. Graph `obs04_wait_bad` runs `obs04_bad` as its child at node `bad` and `obs04_step` at node
//! `finish`, so the parent waits while the quarantined child holds its place.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, RunLimit, RunStop, Signal, Task, TaskCall, TaskRunRef,
    TaskSpec, WhenFull, Worker, WorkflowContext, WorkflowRunId,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE};

pub const APPROVAL_WINDOW: Duration = Duration::from_secs(30);
pub const NAP: Duration = Duration::from_secs(1);
pub const SEGMENT_STEPS: u32 = 4;
pub const SIGNAL_NAME: &str = "obs04_go";
pub const LIMIT_NAME: &str = "obs04_limit";
pub const BAD_LIMIT: RunLimit = RunLimit::new(LIMIT_NAME, 1, WhenFull::Wait);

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

pub struct ObsStep;

#[horsies::task]
impl Task for ObsStep {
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

pub struct ObsChild;

#[horsies::workflow]
impl DurableFunction for ObsChild {
    const NAME: &'static str = "obs04_child";
    const VERSION: u16 = 1;
    type Input = WorkIn;
    type Output = WorkOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: WorkIn) -> Result<WorkOut, RunStop<NoError>> {
        Ok(ctx.run_step(ObsStep::call(value)).await?)
    }
}

pub struct ObsBad;

#[horsies::workflow]
impl DurableFunction for ObsBad {
    const NAME: &'static str = "obs04_bad";
    const VERSION: u16 = 1;
    type Input = WorkIn;
    type Output = WorkOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).run_limit(BAD_LIMIT)
    }

    async fn run(_ctx: WorkflowContext, value: WorkIn) -> Result<WorkOut, RunStop<NoError>> {
        panic!("obs04 failure for {}", value.label)
    }
}

pub struct ObsSegment;

#[horsies::workflow]
impl DurableFunction for ObsSegment {
    const NAME: &'static str = "obs04_segment";
    const VERSION: u16 = 1;
    type Input = WorkIn;
    type Output = WorkOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .max_steps_per_segment(SEGMENT_STEPS)
    }

    async fn run(ctx: WorkflowContext, value: WorkIn) -> Result<WorkOut, RunStop<NoError>> {
        for _ in 0..SEGMENT_STEPS {
            let _now = ctx.now().await;
        }
        Ok(WorkOut { label: value.label })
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
        let child = g.child_after(
            "child",
            ObsChild::call(WorkIn {
                label: value.label.clone(),
            }),
            AllOf::new().completed(&nap),
        );
        let finish = g.task_after(
            "finish",
            ObsStep::call(WorkIn { label: value.label }),
            AllOf::new().completed(&child),
        );
        g.end(&finish, AllOf::new().completed(&finish))
    }
}

pub struct ObsWaitBad;

#[horsies::workflow]
impl Graph for ObsWaitBad {
    const NAME: &'static str = "obs04_wait_bad";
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
    }

    fn build(g: &mut GraphBuilder, value: WorkIn) -> GraphEnd<WorkOut> {
        let bad = g.child(
            "bad",
            ObsBad::call(WorkIn {
                label: value.label.clone(),
            }),
        );
        let finish = g.task_after(
            "finish",
            ObsStep::call(WorkIn { label: value.label }),
            AllOf::new().completed(&bad),
        );
        g.end(&finish, AllOf::new().completed(&finish))
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<ObsStep>()
        .durable_function::<ObsChild>()
        .durable_function::<ObsBad>()
        .durable_function::<ObsSegment>()
        .graph::<ObsGraph>()
        .graph::<ObsWaitBad>()
}

pub fn worker() -> Worker {
    mixed_worker_seats("obs04-worker", 1, 4)
}

pub type GraphRef = GraphRunRef<WorkIn, WorkOut>;
pub type ChildRef = DurableRunRef<WorkIn, WorkOut, NoError>;
pub type TaskRef = TaskRunRef<WorkIn, WorkOut, NoError>;

pub fn graph_call(label: impl Into<String>) -> GraphCall<WorkIn, WorkOut> {
    ObsGraph::call(WorkIn {
        label: label.into(),
    })
}

pub fn wait_bad_call(value: WorkIn) -> GraphCall<WorkIn, WorkOut> {
    ObsWaitBad::call(value)
}

pub fn child_call(value: WorkIn) -> DurableFunctionCall<WorkIn, WorkOut, NoError> {
    ObsChild::call(value)
}

pub fn bad_call(label: impl Into<String>) -> DurableFunctionCall<WorkIn, WorkOut, NoError> {
    ObsBad::call(WorkIn {
        label: label.into(),
    })
}

pub fn child_ref(id: WorkflowRunId) -> ChildRef {
    ObsChild::ref_of(id)
}

pub fn segment_call(value: WorkIn) -> DurableFunctionCall<WorkIn, WorkOut, NoError> {
    ObsSegment::call(value)
}

pub fn step_call(value: WorkIn) -> TaskCall<WorkIn, WorkOut, NoError> {
    ObsStep::call(value)
}
