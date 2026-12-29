//! Scenario FLT-08: lost replies of write calls, on the test runtime.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunRef, GraphSpec, NoError, RunStop, Signal, Task, TaskCall,
    TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, effect_core};
use crate::selection::Mode;

pub const NUDGE_WINDOW: Duration = Duration::from_secs(60 * 60);

pub const NUDGE: Signal<Nudge, Infallible> = Signal::new("flt08_nudge", 4);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nudge {
    pub note: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub label: String,
}

pub struct Echo;
#[perennial::task]
impl Task for Echo {
    const NAME: &'static str = "flt08_echo";
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
        effect_core("echo", &value.label, &attempt, None).await;
        Ok(Done { label: value.label })
    }
}

pub struct Quick;
#[perennial::workflow]
impl DurableFunction for Quick {
    const NAME: &'static str = "flt08_quick";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, WORKFLOW_DEADLINE)
    }

    async fn run(_ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        Ok(Done { label: value.label })
    }
}

pub struct Collector;
#[perennial::workflow]
impl DurableFunction for Collector {
    const NAME: &'static str = "flt08_collector";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, WORKFLOW_DEADLINE).signal(NUDGE)
    }

    async fn run(ctx: WorkflowContext, value: Label) -> Result<Done, RunStop<NoError>> {
        for _ in 0..2 {
            match ctx.wait(NUDGE.arrival(), NUDGE_WINDOW).await {
                BoundedWaitAnswer::Member(_) => {}
                BoundedWaitAnswer::TimeReached(_) => {
                    return Ok(Done {
                        label: format!("{} expired", value.label),
                    });
                }
            }
        }
        Ok(Done { label: value.label })
    }
}

pub struct OneNode;
#[perennial::workflow]
impl Graph for OneNode {
    const NAME: &'static str = "flt08_one_node";
    const VERSION: u16 = 1;
    type Input = Label;
    type Output = Done;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            WORKFLOW_DEADLINE,
            Label {
                label: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
        let node = g.task("echo", Echo::node_call(value));
        g.end(&node, AllOf::new().completed(&node))
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<Echo>()
        .durable_function::<Quick>()
        .durable_function::<Collector>()
        .graph::<OneNode>()
}

pub fn definitions_for(_mode: Mode) -> Definitions {
    definitions()
}
pub fn worker(_mode: Mode) -> Worker {
    mixed_worker_seats("flt08", 2, 2)
}

pub fn echo_call(value: Label) -> TaskCall<Label, Done, NoError> {
    Echo::call(value)
}
pub fn quick_call(value: Label) -> DurableFunctionCall<Label, Done, NoError> {
    Quick::call(value)
}
pub fn collector_call(value: Label) -> DurableFunctionCall<Label, Done, NoError> {
    Collector::call(value)
}
pub fn one_node_call(value: Label) -> GraphCall<Label, Done> {
    OneNode::call(value)
}

pub type EchoRef = TaskRunRef<Label, Done, NoError>;
pub type QuickRef = DurableRunRef<Label, Done, NoError>;
pub type CollectorRef = DurableRunRef<Label, Done, NoError>;
pub type OneNodeRef = GraphRunRef<Label, Done>;
