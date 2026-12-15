//! Sub-workflow definitions (parent -> child -> grandchild graphs and durable
//! child workflows) for Layer 7 (v0.9.0).

use std::time::Duration;

use horsies::{
    AllOf, Attempt, ChildError, DurableFunction, DurableFunctionDefinitionSpec, Execution, Graph,
    GraphBuilder, GraphDefinitionSpec, GraphEnd, NoError, NodeOutcome, OnStopRequest, Retention,
    Retry, RunEnd, Task, TaskDefinitionSpec, WorkflowContext, WorkflowExecution, WorkflowResult,
};
use serde::{Deserialize, Serialize};

use crate::instance::DEFAULT_QUEUE;
use crate::tasks::workflow::{MaybeFailInput, ProduceIntTask, WfCode};

fn isolated_exec() -> Execution<horsies::AnyBody> {
    Execution::isolated(
        DEFAULT_QUEUE,
        Duration::from_secs(2),
        OnStopRequest::KillAfterGrace,
    )
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChildDoubleInput {
    pub upstream: NodeOutcome<i64, ChildError<NoError>>,
}

pub struct ChildDoubleTask;
impl Task for ChildDoubleTask {
    const NAME: &'static str = "e2e_subwf_child_double";
    type Input = ChildDoubleInput;
    type Output = i64;
    type Error = WfCode;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            isolated_exec(),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, input: ChildDoubleInput) -> Result<i64, WfCode> {
        match input.upstream {
            NodeOutcome::Completed(v) => Ok(v * 2),
            other => Err(WfCode::UpstreamNotOk {
                detail: format!("{other:?}"),
            }),
        }
    }
}

/// Leaf child graph: produces `input.value` (or fails when `should_fail`).
pub struct LeafChildGraph;
impl Graph for LeafChildGraph {
    const NAME: &'static str = "e2e_leaf_child_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphDefinitionSpec<Self> {
        GraphDefinitionSpec::new(
            WorkflowExecution::isolated(DEFAULT_QUEUE),
            None,
            Retention::days(7),
            (
                MaybeFailInput {
                    value: 3,
                    should_fail: false,
                },
                Vec::new(),
            ),
        )
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let p = g.task("produce", ProduceIntTask::call(input));
        g.end(&p, AllOf::new().completed(&p))
    }
}

/// Parent graph: invokes `LeafChildGraph`, then doubles its output.
pub struct ParentGraph;
impl Graph for ParentGraph {
    const NAME: &'static str = "e2e_parent_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphDefinitionSpec<Self> {
        GraphDefinitionSpec::new(
            WorkflowExecution::isolated(DEFAULT_QUEUE),
            None,
            Retention::days(7),
            (
                MaybeFailInput {
                    value: 3,
                    should_fail: false,
                },
                Vec::new(),
            ),
        )
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let child = g.child("child", LeafChildGraph::call(input));
        let doubled = g.task_after(
            "double",
            ChildDoubleTask::call(ChildDoubleInput {
                upstream: child.outcome(),
            }),
            AllOf::new().completed(&child),
        );
        g.end(&doubled, AllOf::new().completed(&doubled))
    }
}

/// Grandparent graph: invokes `ParentGraph` (3 levels deep!).
pub struct GrandparentGraph;
impl Graph for GrandparentGraph {
    const NAME: &'static str = "e2e_grandparent_graph";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    fn spec() -> GraphDefinitionSpec<Self> {
        GraphDefinitionSpec::new(
            WorkflowExecution::isolated(DEFAULT_QUEUE),
            None,
            Retention::days(7),
            (
                MaybeFailInput {
                    value: 3,
                    should_fail: false,
                },
                Vec::new(),
            ),
        )
    }
    fn build(g: &mut GraphBuilder, input: MaybeFailInput) -> GraphEnd<i64> {
        let parent = g.child("parent", ParentGraph::call(input));
        let doubled = g.task_after(
            "grand_double",
            ChildDoubleTask::call(ChildDoubleInput {
                upstream: parent.outcome(),
            }),
            AllOf::new().completed(&parent),
        );
        g.end(&doubled, AllOf::new().completed(&doubled))
    }
}

/// Durable parent invoking `LeafChildGraph` as a durable child step!
pub struct DurableParentWf;
impl DurableFunction for DurableParentWf {
    const NAME: &'static str = "e2e_durable_parent_wf";
    const VERSION: u16 = 1;
    type Input = MaybeFailInput;
    type Output = i64;
    type Error = WfCode;
    fn spec() -> DurableFunctionDefinitionSpec<Self> {
        DurableFunctionDefinitionSpec::new(
            WorkflowExecution::isolated(DEFAULT_QUEUE),
            Some(Duration::from_secs(120)),
            Retention::days(7),
        )
    }
    async fn run(ctx: WorkflowContext, input: MaybeFailInput) -> WorkflowResult<i64, WfCode> {
        match ctx.run_child(LeafChildGraph::call(input)).await {
            RunEnd::Completed(v) => WorkflowResult::Completed(v + 100),
            other => WorkflowResult::Failed(WfCode::UpstreamNotOk {
                detail: format!("{other:?}"),
            }),
        }
    }
}
