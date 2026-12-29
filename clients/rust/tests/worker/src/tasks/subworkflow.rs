//! Sub-workflow definitions (parent -> child -> grandchild graphs and durable
//! child workflows) for Layer 7 (v0.9.0).

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, DurableFunction, DurableFunctionSpec, Execution, Graph,
    GraphBuilder, GraphEnd, GraphSpec, NoError, NodeOutcome, NodeOutcomeValue, Retention,
    RunDeadline, RunStop, Task, TaskSpec, WorkflowContext, sets::GraphNodeEndReason,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::tasks::workflow::{MaybeFailInput, ProduceIntTask, WfCode};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChildDoubleInput {
    pub upstream: NodeOutcomeValue<i64, NoError, GraphNodeEndReason>,
}

pub struct ChildDoubleTask;
#[perennial::task]
impl Task for ChildDoubleTask {
    const NAME: &'static str = "e2e_subwf_child_double";
    type Input = ChildDoubleInput;
    type Output = i64;
    type Error = WfCode;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Isolated, Duration::from_secs(30))
            .queue(DEFAULT_QUEUE)
            .cancel_grace(Duration::from_secs(2))
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: ChildDoubleInput) -> Result<i64, AttemptStop<WfCode>> {
        let outcome = input.upstream.into_inner();
        match &outcome {
            NodeOutcome::Completed(v) => Ok(v * 2),
            NodeOutcome::Failed(_)
            | NodeOutcome::NotCompleted(_)
            | NodeOutcome::NodeNotEnded(_) => Err(WfCode::UpstreamNotOk {
                detail: format!("{outcome:?}"),
            }
            .into()),
        }
    }
}

/// Leaf child graph: produces `input.value` (or fails when `should_fail`).
pub struct LeafChildGraph;
#[perennial::workflow]
impl Graph for LeafChildGraph {
    const NAME: &'static str = "e2e_leaf_child_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::NoDeadline,
            MaybeFailInput {
                value: 3,
                should_fail: false,
            },
        )
        .queue(DEFAULT_QUEUE)
        .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let p = g.task("produce", ProduceIntTask::node_call(input));
        g.end(&p, AllOf::new().completed(&p))
    }
}

/// Parent graph: invokes `LeafChildGraph`, then doubles its output.
pub struct ParentGraph;
#[perennial::workflow]
impl Graph for ParentGraph {
    const NAME: &'static str = "e2e_parent_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::NoDeadline,
            MaybeFailInput {
                value: 3,
                should_fail: false,
            },
        )
        .queue(DEFAULT_QUEUE)
        .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let child = g.child("child", LeafChildGraph::child_call(input));
        let doubled = g.task_after(
            "double",
            ChildDoubleTask::node_call(ChildDoubleInput {
                upstream: child.outcome(),
            }),
            AllOf::new().completed(&child),
        );
        g.end(&doubled, AllOf::new().completed(&doubled))
    }
}

/// Grandparent graph: invokes `ParentGraph` (3 levels deep!).
pub struct GrandparentGraph;
#[perennial::workflow]
impl Graph for GrandparentGraph {
    const NAME: &'static str = "e2e_grandparent_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Isolated,
            RunDeadline::NoDeadline,
            MaybeFailInput {
                value: 3,
                should_fail: false,
            },
        )
        .queue(DEFAULT_QUEUE)
        .retention(Retention::days(7))
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let parent = g.child("parent", ParentGraph::child_call(input));
        let doubled = g.task_after(
            "grand_double",
            ChildDoubleTask::node_call(ChildDoubleInput {
                upstream: parent.outcome(),
            }),
            AllOf::new().completed(&parent),
        );
        g.end(&doubled, AllOf::new().completed(&doubled))
    }
}

/// Durable parent invoking `LeafChildGraph` as a durable child step!
pub struct DurableParentWf;
#[perennial::workflow]
impl DurableFunction for DurableParentWf {
    const NAME: &'static str = "e2e_durable_parent_wf";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    type Error = WfCode;
    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Isolated, Duration::from_secs(120))
            .queue(DEFAULT_QUEUE)
            .retention(Retention::days(7))
    }
    async fn run(ctx: WorkflowContext, input: MaybeFailInput) -> Result<i64, RunStop<WfCode>> {
        match ctx.run_child(LeafChildGraph::child_call(input)).await {
            Ok(v) => Ok(v + 100),
            Err(other) => Err(WfCode::UpstreamNotOk {
                detail: format!("{other:?}"),
            }
            .into()),
        }
    }
}
