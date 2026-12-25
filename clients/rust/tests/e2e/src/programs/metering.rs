//! Scenario SIG-02: usage metering.
//!
//! Durable `meter_session(MeterIn)` takes `Usage` signals and adds their units until a `Close` signal, then runs the step
//! `bill` and returns the total. Graph `session_graph(MeterIn)` takes one `Usage` at a signal-wait node and records it
//! in the task `record`. Both are started by `signal_or_start` with the key `cust-<customer>`.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, DefinitionRef, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, FirstOf2, Graph, GraphBuilder, GraphCall,
    GraphEnd, GraphRunRef, GraphSpec, HorsiesError, NoError, NodeValue, RunStop, Signal, Task,
    TaskRunId, TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowRunId,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only};
use crate::selection::Mode;

pub const SIGNAL_WINDOW: Duration = Duration::from_secs(5 * 60);

/// The buffer of the signal `Usage`: above the eight concurrent callers of the scenario.
pub const USAGE_BUFFER: u32 = 16;

/// The most signals that a session takes before it gives up: above the eight of the scenario.
pub const EVENTS_PER_SESSION: usize = 32;

/// How long the key of a customer outlives the end of its run.
pub const KEEP: Duration = Duration::from_secs(30);

pub const ISOLATED_PROCESSES: u32 = 6;

pub const USAGE: Signal<Usage, Infallible> = Signal::new("sig02_usage", USAGE_BUFFER);
pub const CLOSE: Signal<Close, Infallible> = Signal::new("sig02_close", 2);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub units: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Close {
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MeterIn {
    pub customer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metered {
    pub customer: String,
    pub total: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BillIn {
    pub customer: String,
    pub total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordIn {
    pub usage: NodeValue<Usage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Billed {
    pub customer: String,
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum MeterError {
    #[horsies(code = "SESSION_ABANDONED")]
    SessionAbandoned { customer: String },
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Bill;

            #[horsies::task]
            impl Task for Bill {
                const NAME: &'static str = "sig02_bill";
                type Input = BillIn;
                type Output = Billed;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: BillIn,
                ) -> Result<Billed, AttemptStop<NoError>> {
                    start_only("bill", &input.customer, &attempt).await;
                    apply("bill", &input.customer, &attempt).await;
                    Ok(Billed {
                        customer: input.customer,
                    })
                }
            }

            pub struct Record;

            #[horsies::task]
            impl Task for Record {
                const NAME: &'static str = "sig02_record";
                type Input = RecordIn;
                type Output = Billed;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: RecordIn,
                ) -> Result<Billed, AttemptStop<NoError>> {
                    start_only("record", "g1", &attempt).await;
                    apply("record", "g1", &attempt).await;
                    let usage = input.usage.into_inner();
                    Ok(Billed {
                        customer: format!("units-{}", usage.units),
                    })
                }
            }

            pub struct MeterSession;

            #[horsies::workflow]
            impl DurableFunction for MeterSession {
                const NAME: &'static str = "sig02_meter_session";
                const VERSION: u16 = 1;
                type Input = MeterIn;
                type Output = Metered;
                type Error = MeterError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(USAGE)
                        .signal(CLOSE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: MeterIn,
                ) -> Result<Metered, RunStop<MeterError>> {
                    let mut total: i64 = 0;
                    for _ in 0..EVENTS_PER_SESSION {
                        match ctx
                            .wait_first((USAGE.arrival(), CLOSE.arrival()), SIGNAL_WINDOW)
                            .await
                        {
                            FirstOf2::First(received) => {
                                total += received.payload.units;
                            }
                            FirstOf2::Second(_closed) => {
                                let _billed = ctx
                                    .run_step(Bill::step_call(BillIn {
                                        customer: input.customer.clone(),
                                        total,
                                    }))
                                    .await?;
                                return Ok(Metered {
                                    customer: input.customer,
                                    total,
                                });
                            }
                            FirstOf2::TimeReached(_reached) => {
                                return Err(MeterError::SessionAbandoned {
                                    customer: input.customer,
                                }
                                .into());
                            }
                        }
                    }
                    Err(MeterError::SessionAbandoned {
                        customer: input.customer,
                    }
                    .into())
                }
            }

            pub struct SessionGraph;

            #[horsies::workflow]
            impl Graph for SessionGraph {
                const NAME: &'static str = "sig02_session_graph";
                const VERSION: u16 = 1;
                type Input = MeterIn;
                type Output = Billed;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        MeterIn {
                            customer: "check".to_owned(),
                        },
                    )
                    .signal(USAGE)
                }

                fn build(g: &mut GraphBuilder, _input: MeterIn) -> GraphEnd<Billed> {
                    let take = g.signal_wait("take", USAGE.arrival(), SIGNAL_WINDOW);
                    let recorded = g.task_after(
                        "record",
                        Record::node_call(RecordIn {
                            usage: take.value(),
                        }),
                        AllOf::new().completed(&take),
                    );
                    g.end(&recorded, AllOf::new().completed(&recorded))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Bill>()
                    .task::<Record>()
                    .durable_function::<MeterSession>()
                    .graph::<SessionGraph>()
            }

            pub fn meter_call(input: MeterIn) -> DurableFunctionCall<MeterIn, Metered, MeterError> {
                MeterSession::call(input)
            }

            pub fn session_graph_call(input: MeterIn) -> GraphCall<MeterIn, Billed> {
                SessionGraph::call(input)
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
        Mode::SharedThread => panic!("SIG-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("sig02-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn meter_call(mode: Mode, input: MeterIn) -> DurableFunctionCall<MeterIn, Metered, MeterError> {
    match mode {
        Mode::Isolated => isolated::meter_call(input),
        Mode::SharedAsync => shared_async::meter_call(input),
        Mode::SharedThread => panic!("SIG-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn session_graph_call(mode: Mode, input: MeterIn) -> GraphCall<MeterIn, Billed> {
    match mode {
        Mode::Isolated => isolated::session_graph_call(input),
        Mode::SharedAsync => shared_async::session_graph_call(input),
        Mode::SharedThread => panic!("SIG-02 runs on async bodies (isolated and shared_async)"),
    }
}

pub type MeterRunRef = DurableRunRef<MeterIn, Metered, MeterError>;
pub type SessionGraphRunRef = GraphRunRef<MeterIn, Billed>;
pub type BillTaskRef = TaskRunRef<BillIn, Billed, NoError>;
pub type RecordTaskRef = TaskRunRef<RecordIn, Billed, NoError>;

pub fn meter_ref(id: WorkflowRunId) -> MeterRunRef {
    isolated::MeterSession::ref_of(id)
}

pub fn session_graph_ref(id: WorkflowRunId) -> SessionGraphRunRef {
    isolated::SessionGraph::ref_of(id)
}

pub fn bill_ref(id: TaskRunId) -> BillTaskRef {
    isolated::Bill::ref_of(id)
}

pub fn record_ref(id: TaskRunId) -> RecordTaskRef {
    isolated::Record::ref_of(id)
}

pub fn bill_definition() -> DefinitionRef<BillTaskRef> {
    isolated::Bill::definition()
}

pub fn record_definition() -> DefinitionRef<RecordTaskRef> {
    isolated::Record::definition()
}
