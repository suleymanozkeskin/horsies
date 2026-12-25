//! Scenario LIM-04: one run limit key for every path that makes a run.
//!
//! One run limit `lim04_tenant` (`WhenFull::Wait`, one open run per key, key = the field `tenant`) names the task `work`.
//! `work` stands at the gate `work:<ref>` before its effect, so the harness frees one place at a time.
//!
//! - `step_flow` (a durable function, no limit) runs `work` as a step.
//! - `send_flow` (a durable function, no limit) records a send of `work` and ends.
//! - `keyed_graph` (a graph, no limit) runs the unlimited task `prepare`, then `work` as its second node: the keyed
//!   node starts in a slice after the build.

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, RunLimit, RunStop, StepError, Task, TaskCall, TaskRunRef,
    TaskSpec, WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const TENANT_NAME: &str = "lim04_tenant";
/// Isolated seats: the gated runs of one key run one at a time; the flows and the graph wake up beside them.
pub const ISOLATED_PROCESSES: u32 = 6;
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const TENANT: RunLimit = RunLimit::new(TENANT_NAME, 1, WhenFull::Wait);

/// The gate that the run `reference` of `work` waits at.
pub fn work_gate(reference: &str) -> String {
    format!("work:{reference}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkIn {
    pub tenant: String,
    pub reference: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Worked {
    pub reference: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prepared {
    pub reference: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowOut {
    pub reference: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Work;
            #[horsies::task]
            impl Task for Work {
                const NAME: &'static str = "lim04_work";
                type Input = WorkIn;
                type Output = Worked;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                        .run_limit(TENANT.per_key::<WorkIn>("tenant", |value| value.tenant.clone()))
                }

                async fn run(
                    attempt: Attempt,
                    input: WorkIn,
                ) -> Result<Worked, AttemptStop<NoError>> {
                    start_only("work", &input.reference, &attempt).await;
                    wait_at_gate("work", &input.reference, &work_gate(&input.reference)).await;
                    apply("work", &input.reference, &attempt).await;
                    Ok(Worked {
                        reference: input.reference,
                    })
                }
            }

            pub struct Prepare;
            #[horsies::task]
            impl Task for Prepare {
                const NAME: &'static str = "lim04_prepare";
                type Input = WorkIn;
                type Output = Prepared;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: WorkIn,
                ) -> Result<Prepared, AttemptStop<NoError>> {
                    start_only("prepare", &input.reference, &attempt).await;
                    apply("prepare", &input.reference, &attempt).await;
                    Ok(Prepared {
                        reference: input.reference,
                    })
                }
            }

            pub struct StepFlow;
            #[horsies::workflow]
            impl DurableFunction for StepFlow {
                const NAME: &'static str = "lim04_step_flow";
                const VERSION: u16 = 1;
                type Input = WorkIn;
                type Output = FlowOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: WorkIn,
                ) -> Result<FlowOut, RunStop<NoError>> {
                    match ctx.run_step(Work::step_call(input)).await {
                        Ok(done) => Ok(FlowOut {
                            reference: done.reference,
                        }),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub struct SendFlow;
            #[horsies::workflow]
            impl DurableFunction for SendFlow {
                const NAME: &'static str = "lim04_send_flow";
                const VERSION: u16 = 1;
                type Input = WorkIn;
                type Output = FlowOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: WorkIn,
                ) -> Result<FlowOut, RunStop<NoError>> {
                    let reference = input.reference.clone();
                    match ctx.send(Work::call(input)).await {
                        Ok(_sent) => Ok(FlowOut { reference }),
                        Err(reason) => {
                            panic!("the recorded send of {reference} was not sent: {reason:?}")
                        }
                    }
                }
            }

            pub struct KeyedGraph;
            #[horsies::workflow]
            impl Graph for KeyedGraph {
                const NAME: &'static str = "lim04_keyed_graph";
                const VERSION: u16 = 1;
                type Input = WorkIn;
                type Output = Worked;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        WorkIn {
                            tenant: "check".to_owned(),
                            reference: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: WorkIn) -> GraphEnd<Worked> {
                    let first = g.task("prepare", Prepare::node_call(value.clone()));
                    let keyed = g.task_after(
                        "work",
                        Work::node_call(value),
                        AllOf::new().completed(&first),
                    );
                    g.end(&keyed, AllOf::new().completed(&keyed))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Work>()
                    .task::<Prepare>()
                    .durable_function::<StepFlow>()
                    .durable_function::<SendFlow>()
                    .graph::<KeyedGraph>()
            }

            pub fn work_call(input: WorkIn) -> TaskCall<WorkIn, Worked, NoError> {
                Work::call(input)
            }

            pub fn step_flow_call(input: WorkIn) -> DurableFunctionCall<WorkIn, FlowOut, NoError> {
                StepFlow::call(input)
            }

            pub fn send_flow_call(input: WorkIn) -> DurableFunctionCall<WorkIn, FlowOut, NoError> {
                SendFlow::call(input)
            }

            pub fn keyed_graph_call(input: WorkIn) -> GraphCall<WorkIn, Worked> {
                KeyedGraph::call(input)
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
        Mode::SharedThread => panic!("LIM-04 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("lim04-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("LIM-04 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn work_call(mode: Mode, input: WorkIn) -> TaskCall<WorkIn, Worked, NoError> {
    match mode {
        Mode::Isolated => isolated::work_call(input),
        Mode::SharedAsync => shared_async::work_call(input),
        Mode::SharedThread => panic!("LIM-04 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn step_flow_call(mode: Mode, input: WorkIn) -> DurableFunctionCall<WorkIn, FlowOut, NoError> {
    match mode {
        Mode::Isolated => isolated::step_flow_call(input),
        Mode::SharedAsync => shared_async::step_flow_call(input),
        Mode::SharedThread => panic!("LIM-04 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn send_flow_call(mode: Mode, input: WorkIn) -> DurableFunctionCall<WorkIn, FlowOut, NoError> {
    match mode {
        Mode::Isolated => isolated::send_flow_call(input),
        Mode::SharedAsync => shared_async::send_flow_call(input),
        Mode::SharedThread => panic!("LIM-04 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn keyed_graph_call(mode: Mode, input: WorkIn) -> GraphCall<WorkIn, Worked> {
    match mode {
        Mode::Isolated => isolated::keyed_graph_call(input),
        Mode::SharedAsync => shared_async::keyed_graph_call(input),
        Mode::SharedThread => panic!("LIM-04 runs on async seats only (isolated and shared_async)"),
    }
}

pub type WorkRef = TaskRunRef<WorkIn, Worked, NoError>;
pub type StepFlowRef = DurableRunRef<WorkIn, FlowOut, NoError>;
pub type SendFlowRef = DurableRunRef<WorkIn, FlowOut, NoError>;
pub type KeyedGraphRef = GraphRunRef<WorkIn, Worked>;
