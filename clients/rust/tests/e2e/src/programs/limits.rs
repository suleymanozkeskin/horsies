//! Scenario LIM-01: vendor API quotas.
//!
//! One run limit `lim01_vendor` (one open run, `WhenFull::Refuse`) names the task `call_vendor` and the durable
//! function `vendor_session`. A call_vendor run holds the only place at the gate `vendor`. While it holds the place,
//! every way of making a run meets the full limit: a caller send, a caller start, a durable that steps and runs a
//! child, a graph with a child node, and a send delayed past its arrival. A refused call of a durable is recorded;
//! the replay after a worker kill, with the place free again, reads the same refusal.

use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunRef, GraphSpec, NoError, Reason, RunLimit, RunStop, Signal,
    StepError, Task, TaskCall, TaskRunRef, TaskSpec, WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only, wait_at_gate,
};
use crate::selection::Mode;

pub const LIMIT_NAME: &str = "lim01_vendor";
pub const LIMIT_MAX_OPEN: u32 = 1;
pub const VENDOR_GATE: &str = "vendor";
pub const RESUME_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const ISOLATED_PROCESSES: u32 = 2;
pub const SEATS_PER_SHARED_PROCESS: u32 = 4;
pub const LIMIT: RunLimit = RunLimit::new(LIMIT_NAME, LIMIT_MAX_OPEN, WhenFull::Refuse);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallIn {
    pub r#ref: String,
    pub hold: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionIn {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionOut {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrchestrateIn {
    pub r#ref: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refusals {
    pub step_code: String,
    pub child_code: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resume {
    pub note: String,
}

pub const RESUME: Signal<Resume, std::convert::Infallible> = Signal::new("lim01_resume", 1);

fn code_of<T, N: Reason>(outcome: Result<T, StepError<NoError, N>>) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(never)) => match never {},
        Err(StepError::NotCompleted(failure)) => Reason::code(&failure.reason).text().to_owned(),
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct CallVendor;
            #[perennial::task]
            impl Task for CallVendor {
                const NAME: &'static str = "lim01_call_vendor";
                type Input = CallIn;
                type Output = String;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).run_limit(LIMIT)
                }

                async fn run(
                    attempt: Attempt,
                    input: CallIn,
                ) -> Result<String, AttemptStop<NoError>> {
                    start_only("vendor", &input.r#ref, &attempt).await;
                    if input.hold {
                        wait_at_gate("vendor", &input.r#ref, VENDOR_GATE).await;
                    }
                    apply("vendor", &input.r#ref, &attempt).await;
                    Ok(input.r#ref)
                }
            }

            pub struct VendorSession;
            #[perennial::workflow]
            impl DurableFunction for VendorSession {
                const NAME: &'static str = "lim01_vendor_session";
                const VERSION: u16 = 1;
                type Input = SessionIn;
                type Output = SessionOut;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).run_limit(LIMIT)
                }

                async fn run(
                    _ctx: WorkflowContext,
                    input: SessionIn,
                ) -> Result<SessionOut, RunStop<NoError>> {
                    Ok(SessionOut { r#ref: input.r#ref })
                }
            }

            pub struct Orchestrate;
            #[perennial::workflow]
            impl DurableFunction for Orchestrate {
                const NAME: &'static str = "lim01_orchestrate";
                const VERSION: u16 = 1;
                type Input = OrchestrateIn;
                type Output = Refusals;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(RESUME)
                        .other_target(CallVendor::definition())
                        .other_target(VendorSession::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: OrchestrateIn,
                ) -> Result<Refusals, RunStop<NoError>> {
                    let step = ctx
                        .run_step(CallVendor::step_call(CallIn {
                            r#ref: format!("{}-step", input.r#ref),
                            hold: false,
                        }))
                        .await;
                    let child = ctx
                        .run_child(VendorSession::child_call(SessionIn {
                            r#ref: format!("{}-child", input.r#ref),
                        }))
                        .await;
                    let refusals = Refusals {
                        step_code: code_of(step),
                        child_code: code_of(child),
                    };
                    match ctx.wait(RESUME.arrival(), RESUME_WINDOW).await {
                        BoundedWaitAnswer::Member(_received) => Ok(refusals),
                        BoundedWaitAnswer::TimeReached(_reached) => Ok(Refusals {
                            step_code: "RESUME_NEVER_CAME".to_owned(),
                            child_code: "RESUME_NEVER_CAME".to_owned(),
                        }),
                    }
                }
            }

            pub struct TwoSteps;
            #[perennial::workflow]
            impl DurableFunction for TwoSteps {
                const NAME: &'static str = "lim01_two_steps";
                const VERSION: u16 = 1;
                type Input = SessionIn;
                type Output = String;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .other_target(CallVendor::definition())
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: SessionIn,
                ) -> Result<String, RunStop<NoError>> {
                    // The first step takes the only place and keeps it at the gate, so the full limit refuses the
                    // second step.
                    let first = ctx
                        .start_step(CallVendor::step_call(CallIn {
                            r#ref: format!("{}-first", input.r#ref),
                            hold: true,
                        }))
                        .await;
                    let second = ctx
                        .run_step(CallVendor::step_call(CallIn {
                            r#ref: format!("{}-second", input.r#ref),
                            hold: false,
                        }))
                        .await;
                    let _first_ended = ctx.wait_all_list(vec![first]).await;
                    Ok(code_of(second))
                }
            }

            pub struct VendorGraph;
            #[perennial::workflow]
            impl Graph for VendorGraph {
                const NAME: &'static str = "lim01_vendor_graph";
                const VERSION: u16 = 1;
                type Input = SessionIn;
                type Output = SessionOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        SessionIn {
                            r#ref: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: SessionIn) -> GraphEnd<SessionOut> {
                    let session = g.child("session", VendorSession::child_call(value));
                    g.end(&session, AllOf::new().completed(&session))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<CallVendor>()
                    .durable_function::<VendorSession>()
                    .durable_function::<Orchestrate>()
                    .graph::<VendorGraph>()
                    .durable_function::<TwoSteps>()
            }

            pub fn call_vendor_call(input: CallIn) -> TaskCall<CallIn, String, NoError> {
                CallVendor::call(input)
            }

            pub fn vendor_session_call(
                input: SessionIn,
            ) -> DurableFunctionCall<SessionIn, SessionOut, NoError> {
                VendorSession::call(input)
            }

            pub fn orchestrate_call(
                input: OrchestrateIn,
            ) -> DurableFunctionCall<OrchestrateIn, Refusals, NoError> {
                Orchestrate::call(input)
            }

            pub fn vendor_graph_call(input: SessionIn) -> GraphCall<SessionIn, SessionOut> {
                VendorGraph::call(input)
            }

            pub fn two_steps_call(
                input: SessionIn,
            ) -> DurableFunctionCall<SessionIn, String, NoError> {
                TwoSteps::call(input)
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
        Mode::SharedThread => panic!("LIM-01 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("lim01-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("LIM-01 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn call_vendor_call(mode: Mode, input: CallIn) -> TaskCall<CallIn, String, NoError> {
    match mode {
        Mode::Isolated => isolated::call_vendor_call(input),
        Mode::SharedAsync => shared_async::call_vendor_call(input),
        Mode::SharedThread => panic!("LIM-01 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn vendor_session_call(
    mode: Mode,
    input: SessionIn,
) -> DurableFunctionCall<SessionIn, SessionOut, NoError> {
    match mode {
        Mode::Isolated => isolated::vendor_session_call(input),
        Mode::SharedAsync => shared_async::vendor_session_call(input),
        Mode::SharedThread => panic!("LIM-01 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn orchestrate_call(
    mode: Mode,
    input: OrchestrateIn,
) -> DurableFunctionCall<OrchestrateIn, Refusals, NoError> {
    match mode {
        Mode::Isolated => isolated::orchestrate_call(input),
        Mode::SharedAsync => shared_async::orchestrate_call(input),
        Mode::SharedThread => panic!("LIM-01 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn vendor_graph_call(mode: Mode, input: SessionIn) -> GraphCall<SessionIn, SessionOut> {
    match mode {
        Mode::Isolated => isolated::vendor_graph_call(input),
        Mode::SharedAsync => shared_async::vendor_graph_call(input),
        Mode::SharedThread => panic!("LIM-01 runs on async seats only (isolated and shared_async)"),
    }
}

pub fn two_steps_call(
    mode: Mode,
    input: SessionIn,
) -> DurableFunctionCall<SessionIn, String, NoError> {
    match mode {
        Mode::Isolated => isolated::two_steps_call(input),
        Mode::SharedAsync => shared_async::two_steps_call(input),
        Mode::SharedThread => panic!("LIM-01 runs on async seats only (isolated and shared_async)"),
    }
}

pub type CallRef = TaskRunRef<CallIn, String, NoError>;
pub type SessionRef = DurableRunRef<SessionIn, SessionOut, NoError>;
pub type OrchestrateRef = DurableRunRef<OrchestrateIn, Refusals, NoError>;
pub type VendorGraphRef = GraphRunRef<SessionIn, SessionOut>;

pub fn call_ref(id: perennial::TaskRunId) -> CallRef {
    isolated::CallVendor::ref_of(id)
}

pub fn session_ref(id: perennial::WorkflowRunId) -> SessionRef {
    isolated::VendorSession::ref_of(id)
}

pub fn orchestrate_ref(id: perennial::WorkflowRunId) -> OrchestrateRef {
    isolated::Orchestrate::ref_of(id)
}

pub fn vendor_graph_ref(id: perennial::WorkflowRunId) -> VendorGraphRef {
    isolated::VendorGraph::ref_of(id)
}

pub fn call_definition() -> perennial::DefinitionRef<CallRef> {
    isolated::CallVendor::definition()
}

pub fn session_definition() -> perennial::DefinitionRef<SessionRef> {
    isolated::VendorSession::definition()
}

pub fn orchestrate_definition() -> perennial::DefinitionRef<OrchestrateRef> {
    isolated::Orchestrate::definition()
}

pub fn vendor_graph_definition() -> perennial::DefinitionRef<VendorGraphRef> {
    isolated::VendorGraph::definition()
}
