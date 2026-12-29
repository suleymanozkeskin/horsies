//! Scenario FLT-02: draining nodes.
//!
//! Two graphs of one node each; the node's body stands at the gate `drain:<label>` and does not look at stop requests.
//! - `drain_retried`: the node retries on the process-loss codes (two attempts).
//! - `drain_default`: the node has no retry policy.
//!
//! Each graph's end join is its node. The label of the graph run (`R` or `D`) names the gate and the effect key.

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, Retry, Task, TaskRunRef, TaskSpec, Worker,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, effect_core,
};
use crate::selection::Mode;

pub const ISOLATED_PROCESSES: u32 = 3;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const DRAIN_STAGE: &str = "drain";
pub const RETRIED_LABEL: &str = "R";
pub const DEFAULT_LABEL: &str = "D";
pub const RETRIED_ATTEMPTS: u32 = 2;

pub fn drain_gate(label: &str) -> String {
    format!("{DRAIN_STAGE}:{label}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

fn retry() -> Retry<NoError> {
    Retry::fixed(RETRIED_ATTEMPTS, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct RetriedNode;
            #[perennial::task]
            impl Task for RetriedNode {
                const NAME: &'static str = "flt02_retried_node";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(retry())
                }

                async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
                    let gate = drain_gate(&input.label);
                    effect_core(DRAIN_STAGE, &input.label, &attempt, Some(&gate)).await;
                    Ok(Done {
                        stage: DRAIN_STAGE.to_owned(),
                        label: input.label,
                    })
                }
            }

            pub struct DefaultNode;
            #[perennial::task]
            impl Task for DefaultNode {
                const NAME: &'static str = "flt02_default_node";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
                    let gate = drain_gate(&input.label);
                    effect_core(DRAIN_STAGE, &input.label, &attempt, Some(&gate)).await;
                    Ok(Done {
                        stage: DRAIN_STAGE.to_owned(),
                        label: input.label,
                    })
                }
            }

            pub struct DrainRetried;

            #[perennial::workflow]
            impl Graph for DrainRetried {
                const NAME: &'static str = "flt02_drain_retried";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Label {
                            label: RETRIED_LABEL.to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: Label) -> GraphEnd<Done> {
                    let node = g.task("node", RetriedNode::node_call(input));
                    g.end(&node, AllOf::new().completed(&node))
                }
            }

            pub struct DrainDefault;

            #[perennial::workflow]
            impl Graph for DrainDefault {
                const NAME: &'static str = "flt02_drain_default";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Label {
                            label: DEFAULT_LABEL.to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: Label) -> GraphEnd<Done> {
                    let node = g.task("node", DefaultNode::node_call(input));
                    g.end(&node, AllOf::new().completed(&node))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<RetriedNode>()
                    .task::<DefaultNode>()
                    .graph::<DrainRetried>()
                    .graph::<DrainDefault>()
            }

            pub fn retried_call(input: Label) -> GraphCall<Label, Done> {
                DrainRetried::call(input)
            }
            pub fn default_call(input: Label) -> GraphCall<Label, Done> {
                DrainDefault::call(input)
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
        Mode::SharedThread => panic!("FLT-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker_seats(
        &format!("flt02-{}", mode.name()),
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}

pub fn retried_call(mode: Mode, input: Label) -> GraphCall<Label, Done> {
    match mode {
        Mode::Isolated => isolated::retried_call(input),
        Mode::SharedAsync => shared_async::retried_call(input),
        Mode::SharedThread => panic!("FLT-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn default_call(mode: Mode, input: Label) -> GraphCall<Label, Done> {
    match mode {
        Mode::Isolated => isolated::default_call(input),
        Mode::SharedAsync => shared_async::default_call(input),
        Mode::SharedThread => panic!("FLT-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub type DrainRef = GraphRunRef<Label, Done>;
pub type RetriedRef = TaskRunRef<Label, Done, NoError>;
pub type DefaultRef = TaskRunRef<Label, Done, NoError>;

pub fn retried_ref(id: perennial::WorkflowRunId) -> DrainRef {
    isolated::DrainRetried::ref_of(id)
}
pub fn default_ref(id: perennial::WorkflowRunId) -> DrainRef {
    isolated::DrainDefault::ref_of(id)
}
pub fn retried_definition() -> perennial::DefinitionRef<RetriedRef> {
    isolated::RetriedNode::definition()
}
pub fn default_definition() -> perennial::DefinitionRef<DefaultRef> {
    isolated::DefaultNode::definition()
}
pub fn retried_task_ref(id: perennial::TaskRunId) -> RetriedRef {
    isolated::RetriedNode::ref_of(id)
}
pub fn default_task_ref(id: perennial::TaskRunId) -> DefaultRef {
    isolated::DefaultNode::ref_of(id)
}
