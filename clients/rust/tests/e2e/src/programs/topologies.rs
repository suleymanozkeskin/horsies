//! Scenario MOD-05: worker topologies.
//!
//! One program with a family per seat mode: a task, a durable function that runs the task as a step, and a graph with the
//! task as its only node. Three workers serve the program: `isolated_only`, `shared_only` and `mixed`. A fourth,
//! `shared_only_every_mode`, has the seats of `shared_only` and the definitions of every mode. The topology of a
//! worker process is selected by the environment variable [`TOPOLOGY_VARIABLE`] (the worker selection carries only the
//! program and the mode).

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, IsolatedProcesses, NoError, RunStop, SharedAsyncProcesses,
    SharedThreadProcesses, StepError, Task, TaskCall, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::MAX_DRAIN_TIME;
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{
    GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, apply_blocking, start_only, start_only_blocking,
    wait_at_gate, wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const HOLD_GATE: &str = "topology-hold";
pub const WAKE_UP_CRASH_LIMIT: u32 = 3;
pub const ISOLATED_ONLY_CHILDREN: u32 = 4;
pub const SHARED_ONLY_SEATS: u32 = 4;
pub const MIXED_SEATS_OF_EACH_MODE: u32 = 1;
pub const TOPOLOGY_VARIABLE: &str = "PERENNIAL_E2E_TOPOLOGY";

/// The topology of a worker process (and of the definitions that it serves).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Topology {
    IsolatedOnly,
    SharedOnly,
    SharedOnlyEveryMode,
    Mixed,
}

impl Topology {
    pub fn parse(text: &str) -> Topology {
        match text {
            "isolated_only" => Topology::IsolatedOnly,
            "shared_only" => Topology::SharedOnly,
            "shared_only_every_mode" => Topology::SharedOnlyEveryMode,
            "mixed" => Topology::Mixed,
            other => panic!("{}={other:?} names no topology", TOPOLOGY_VARIABLE),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Topology::IsolatedOnly => "isolated-only",
            Topology::SharedOnly => "shared-only",
            Topology::SharedOnlyEveryMode => "shared-only-every-mode",
            Topology::Mixed => "mixed",
        }
    }
}

fn current_topology() -> Topology {
    match std::env::var(TOPOLOGY_VARIABLE) {
        Ok(text) if !text.is_empty() => Topology::parse(&text),
        Ok(_) | Err(_) => Topology::Mixed,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub key: String,
    pub hold: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub key: String,
}

/// The ledger name of the bodies of one family.
pub fn body_name(mode: Mode) -> String {
    format!("top_{}", mode.name())
}

pub fn task_name(mode: Mode) -> &'static str {
    match mode {
        Mode::Isolated => "mod05_task_isolated",
        Mode::SharedAsync => "mod05_task_shared_async",
        Mode::SharedThread => "mod05_task_shared_thread",
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr, $mode_name:literal) => {
        pub mod $module {
            use super::*;

            pub const LEDGER_NAME: &str = concat!("top_", $mode_name);

            pub struct TopTask;

            #[perennial::task]
            impl Task for TopTask {
                const NAME: &'static str = concat!("mod05_task_", $mode_name);
                type Input = Job;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Job) -> Result<Done, AttemptStop<NoError>> {
                    start_only(LEDGER_NAME, &value.key, &attempt).await;
                    if value.hold {
                        wait_at_gate(LEDGER_NAME, &value.key, HOLD_GATE).await;
                    }
                    apply(LEDGER_NAME, &value.key, &attempt).await;
                    Ok(Done { key: value.key })
                }
            }

            pub struct TopDurable;

            #[perennial::workflow]
            impl DurableFunction for TopDurable {
                const NAME: &'static str = concat!("mod05_durable_", $mode_name);
                const VERSION: u16 = 1;
                type Input = Job;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Job) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_step(TopTask::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub struct TopGraph;

            #[perennial::workflow]
            impl Graph for TopGraph {
                const NAME: &'static str = concat!("mod05_graph_", $mode_name);
                const VERSION: u16 = 1;
                type Input = Job;
                type Output = Done;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Job {
                            key: "check".to_owned(),
                            hold: false,
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Job) -> GraphEnd<Done> {
                    let node = g.task("only", TopTask::node_call(value));
                    g.end(&node, AllOf::new().completed(&node))
                }
            }

            pub fn task_call(input: Job) -> TaskCall<Job, Done, NoError> {
                TopTask::call(input)
            }

            pub fn durable_call(input: Job) -> DurableFunctionCall<Job, Done, NoError> {
                TopDurable::call(input)
            }

            pub fn graph_call(input: Job) -> GraphCall<Job, Done> {
                TopGraph::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated, "isolated");
async_program!(shared_async, Execution::Shared, "shared_async");

/// The blocking program: the same family on the thread seats.
pub mod shared_thread {
    use super::*;

    pub const LEDGER_NAME: &str = "top_shared_thread";

    pub struct TopTask;

    #[perennial::task]
    impl BlockingTask for TopTask {
        const NAME: &'static str = "mod05_task_shared_thread";
        type Input = Job;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, value: Job) -> Result<Done, AttemptStop<NoError>> {
            start_only_blocking(LEDGER_NAME, &value.key, &attempt);
            if value.hold {
                wait_at_gate_blocking(LEDGER_NAME, &value.key, HOLD_GATE);
            }
            apply_blocking(LEDGER_NAME, &value.key, &attempt);
            Ok(Done { key: value.key })
        }
    }

    pub struct TopDurable;

    #[perennial::workflow]
    impl BlockingDurableFunction for TopDurable {
        const NAME: &'static str = "mod05_durable_shared_thread";
        const VERSION: u16 = 1;
        type Input = Job;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(ctx: blocking::WorkflowContext, value: Job) -> Result<Done, RunStop<NoError>> {
            match ctx.run_step(TopTask::step_call(value)) {
                Ok(done) => Ok(done),
                Err(StepError::Failed(never)) => match never {},
                Err(StepError::NotCompleted(failure)) => Err(failure.into()),
            }
        }
    }

    pub struct TopGraph;

    #[perennial::workflow]
    impl Graph for TopGraph {
        const NAME: &'static str = "mod05_graph_shared_thread";
        const VERSION: u16 = 1;
        type Input = Job;
        type Output = Done;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                Job {
                    key: "check".to_owned(),
                    hold: false,
                },
            )
        }

        fn build(g: &mut GraphBuilder, value: Job) -> GraphEnd<Done> {
            let node = g.task("only", TopTask::node_call(value));
            g.end(&node, AllOf::new().completed(&node))
        }
    }

    pub fn task_call(input: Job) -> TaskCall<Job, Done, NoError> {
        TopTask::call(input)
    }

    pub fn durable_call(input: Job) -> DurableFunctionCall<Job, Done, NoError> {
        TopDurable::call(input)
    }

    pub fn graph_call(input: Job) -> GraphCall<Job, Done> {
        TopGraph::call(input)
    }
}

fn all_definitions() -> Definitions {
    Definitions::new()
        .task::<isolated::TopTask>()
        .durable_function::<isolated::TopDurable>()
        .graph::<isolated::TopGraph>()
        .task::<shared_async::TopTask>()
        .durable_function::<shared_async::TopDurable>()
        .graph::<shared_async::TopGraph>()
        .blocking_task::<shared_thread::TopTask>()
        .blocking_durable_function::<shared_thread::TopDurable>()
        .graph::<shared_thread::TopGraph>()
}

fn shared_definitions() -> Definitions {
    Definitions::new()
        .task::<shared_async::TopTask>()
        .durable_function::<shared_async::TopDurable>()
        .graph::<shared_async::TopGraph>()
        .blocking_task::<shared_thread::TopTask>()
        .blocking_durable_function::<shared_thread::TopDurable>()
        .graph::<shared_thread::TopGraph>()
}

/// The definitions of a worker process and of the producer. A shared-only worker process serves the definitions of the
/// two shared families only (a profile without a seat for a mode refuses definitions that need it).
pub fn definitions(_mode: Mode) -> Definitions {
    match current_topology() {
        Topology::SharedOnly => shared_definitions(),
        Topology::IsolatedOnly | Topology::SharedOnlyEveryMode | Topology::Mixed => {
            all_definitions()
        }
    }
}

fn policy() -> WorkflowPolicy {
    WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)
}

pub fn worker(_mode: Mode) -> Worker {
    let worker = match current_topology() {
        Topology::IsolatedOnly => Worker::new("mod05-isolated-only")
            .isolated(IsolatedProcesses::new(ISOLATED_ONLY_CHILDREN))
            .workflows(policy()),
        Topology::SharedOnly | Topology::SharedOnlyEveryMode => {
            Worker::new(format!("mod05-{}", current_topology().name()))
                .shared_async(SharedAsyncProcesses::new(shared_spec(
                    1,
                    SHARED_ONLY_SEATS,
                    MAX_DRAIN_TIME,
                )))
                .shared_thread(SharedThreadProcesses::new(shared_spec(
                    1,
                    SHARED_ONLY_SEATS,
                    MAX_DRAIN_TIME,
                )))
                .workflows(policy())
        }
        Topology::Mixed => Worker::new("mod05-mixed")
            .isolated(IsolatedProcesses::new(MIXED_SEATS_OF_EACH_MODE))
            .shared_async(SharedAsyncProcesses::new(shared_spec(
                1,
                MIXED_SEATS_OF_EACH_MODE,
                MAX_DRAIN_TIME,
            )))
            .shared_thread(SharedThreadProcesses::new(shared_spec(
                1,
                MIXED_SEATS_OF_EACH_MODE,
                MAX_DRAIN_TIME,
            )))
            .workflows(policy()),
    };
    scenario_liveness(worker)
}

pub fn task_call(mode: Mode, input: Job) -> TaskCall<Job, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::task_call(input),
        Mode::SharedAsync => shared_async::task_call(input),
        Mode::SharedThread => shared_thread::task_call(input),
    }
}

pub fn durable_call(mode: Mode, input: Job) -> DurableFunctionCall<Job, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::durable_call(input),
        Mode::SharedAsync => shared_async::durable_call(input),
        Mode::SharedThread => shared_thread::durable_call(input),
    }
}

pub fn graph_call(mode: Mode, input: Job) -> GraphCall<Job, Done> {
    match mode {
        Mode::Isolated => isolated::graph_call(input),
        Mode::SharedAsync => shared_async::graph_call(input),
        Mode::SharedThread => shared_thread::graph_call(input),
    }
}

pub type JobTaskRef = TaskRunRef<Job, Done, NoError>;
pub type JobDurableRef = DurableRunRef<Job, Done, NoError>;
pub type JobGraphRef = GraphRunRef<Job, Done>;
