//! Scenario GRF-01 publish_as: a graph node publishes its output value with its node completion.

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, PublishedValue, Retry, Task, TaskRunRef, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, effect_core, mixed_worker,
};
use crate::selection::Mode;

pub const PUBLISHED_VALUE: i64 = 42;
pub const PUBLISH_GATE: &str = "grf01_publish";
pub const AFTER_GATE: &str = "grf01_after";
pub const NODE_VALUE: PublishedValue<i64> = PublishedValue::new("grf01_published_node_value");
pub const ISOLATED_PROCESSES: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIn {
    pub label: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Produce;

            #[perennial::task]
            impl Task for Produce {
                const NAME: &'static str = "grf01_publish_produce";
                type Input = NodeIn;
                type Output = i64;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, input: NodeIn) -> Result<i64, AttemptStop<NoError>> {
                    effect_core(
                        "publish_produce",
                        &input.label,
                        &attempt,
                        Some(PUBLISH_GATE),
                    )
                    .await;
                    Ok(PUBLISHED_VALUE)
                }
            }

            pub struct AfterTask;

            #[perennial::task]
            impl Task for AfterTask {
                const NAME: &'static str = "grf01_publish_after";
                type Input = NodeIn;
                type Output = i64;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                        .retry(Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES))
                }

                async fn run(attempt: Attempt, input: NodeIn) -> Result<i64, AttemptStop<NoError>> {
                    effect_core("publish_after", &input.label, &attempt, Some(AFTER_GATE)).await;
                    Ok(0)
                }
            }

            pub struct PublishGraph;

            #[perennial::workflow]
            impl Graph for PublishGraph {
                const NAME: &'static str = "grf01_publish_graph";
                const VERSION: u16 = 1;
                type Input = NodeIn;
                type Output = i64;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        NodeIn {
                            label: "check".to_owned(),
                        },
                    )
                    .publish(NODE_VALUE)
                }

                fn build(g: &mut GraphBuilder, value: NodeIn) -> GraphEnd<i64> {
                    let publish = g.task("publish", Produce::node_call(value.clone()));
                    g.publish_as(&publish, NODE_VALUE);
                    let after = g.task_after(
                        "after",
                        AfterTask::node_call(value),
                        AllOf::new().completed(&publish),
                    );
                    g.end(&after, AllOf::new().completed(&after))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Produce>()
                    .task::<AfterTask>()
                    .graph::<PublishGraph>()
            }

            pub fn publish_graph_call(input: NodeIn) -> GraphCall<NodeIn, i64> {
                PublishGraph::call(input)
            }

            pub fn produce_definition() -> perennial::DefinitionRef<TaskRunRef<NodeIn, i64, NoError>>
            {
                Produce::definition()
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker(
            &format!("grf01-publish-{}", mode.name()),
            ISOLATED_PROCESSES,
        ),
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub fn publish_graph_call(mode: Mode, input: NodeIn) -> GraphCall<NodeIn, i64> {
    match mode {
        Mode::Isolated => isolated::publish_graph_call(input),
        Mode::SharedAsync => shared_async::publish_graph_call(input),
        Mode::SharedThread => panic!("GRF-01 runs on isolated and shared_async seats"),
    }
}

pub type PublishGraphRef = GraphRunRef<NodeIn, i64>;

pub fn publish_graph_ref(id: perennial::WorkflowRunId) -> PublishGraphRef {
    isolated::PublishGraph::ref_of(id)
}

pub fn produce_ref(id: perennial::TaskRunId) -> TaskRunRef<NodeIn, i64, NoError> {
    isolated::Produce::ref_of(id)
}

pub fn produce_definition() -> perennial::DefinitionRef<TaskRunRef<NodeIn, i64, NoError>> {
    isolated::produce_definition()
}
