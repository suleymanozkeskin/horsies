//! Scenario GRF-02: sibling nodes of every kind that one wake-up makes ready.
//!
//! Every node of the graph `siblings` after the task node `gate` waits for that node, so the wake-up that takes the end
//! of `gate` makes them all ready. Tasks, child runs, a join, a timer and a signal wait are declared in turn: no order by
//! kind is the order of their declaration (`DECLARED`).
//!
//! Each task and each child run asks for the one place of the run limit `grf02_turns` when it is dispatched, so the line
//! of the limit is the order of the dispatch. The first holder stands at the gate `turns` in a step: nothing moves while
//! the test reads the line.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, DurableFunction, DurableFunctionSpec, Execution,
    Graph, GraphBuilder, GraphCall, GraphEnd, GraphSpec, NoError, RunLimit, RunStop, Signal, Task,
    TaskSpec, WhenFull, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, effect_core, start_only, wait_at_gate,
};

/// The gate of the node that every sibling waits for.
pub const READY_GATE: &str = "ready";
/// The gate of the step or node that a child run of `siblings` holds its place with.
pub const TURNS_GATE: &str = "turns";
/// The length of the timer node. Nothing depends on it: the run waits longer for its signal.
pub const TIMER: Duration = Duration::from_secs(1);
/// The bound of the signal wait: far above the scenario, so only the signal ends it.
pub const SIGNAL_WINDOW: Duration = Duration::from_secs(5 * 60);
/// The smallest count of the worker profile: no work of the program is isolated.
pub const ISOLATED_PROCESSES: u32 = 1;
/// Room for the step that holds the turn at its gate and for the wake-ups of the graph and of its three child runs.
pub const SEATS_PER_SHARED_PROCESS: u32 = 8;
pub const TURNS_LIMIT_NAME: &str = "grf02_turns";
pub const TURNS: RunLimit = RunLimit::new(TURNS_LIMIT_NAME, 1, WhenFull::Wait);
pub const GO: Signal<GoPayload, Infallible> = Signal::new("grf02_go", 1);

/// The siblings in the order of their declaration.
pub const DECLARED: [&str; 8] = [
    "flow_first",
    "task_first",
    "joined",
    "timer",
    "graph_middle",
    "signal",
    "task_last",
    "flow_last",
];
/// The siblings that make a run, in the order of their declaration: each asks for the place of `grf02_turns`.
pub const LIMITED: [&str; 5] = [
    "flow_first",
    "task_first",
    "graph_middle",
    "task_last",
    "flow_last",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GoPayload {
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SiblingsIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Turn {
    pub node: String,
}

pub fn turn(node: &str) -> Turn {
    Turn {
        node: node.to_owned(),
    }
}

pub struct OpenGate;
#[perennial::task]
impl Task for OpenGate {
    const NAME: &'static str = "grf02_open_gate";
    type Input = SiblingsIn;
    type Output = SiblingsIn;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: SiblingsIn) -> Result<SiblingsIn, AttemptStop<NoError>> {
        start_only("gate", &input.label, &attempt).await;
        wait_at_gate("gate", &input.label, READY_GATE).await;
        Ok(input)
    }
}

pub struct TakeTurn;
#[perennial::task]
impl Task for TakeTurn {
    const NAME: &'static str = "grf02_take_turn";
    type Input = Turn;
    type Output = Turn;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT).run_limit(TURNS)
    }

    async fn run(attempt: Attempt, input: Turn) -> Result<Turn, AttemptStop<NoError>> {
        effect_core("turn", &input.node, &attempt, None).await;
        Ok(input)
    }
}

pub struct HoldTurn;
#[perennial::task]
impl Task for HoldTurn {
    const NAME: &'static str = "grf02_hold_turn";
    type Input = Turn;
    type Output = Turn;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, input: Turn) -> Result<Turn, AttemptStop<NoError>> {
        effect_core("turn", &input.node, &attempt, Some(TURNS_GATE)).await;
        Ok(input)
    }
}

pub struct TurnFlow;
#[perennial::workflow]
impl DurableFunction for TurnFlow {
    const NAME: &'static str = "grf02_turn_flow";
    const VERSION: u16 = 1;
    type Input = Turn;
    type Output = Turn;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).run_limit(TURNS)
    }

    async fn run(ctx: WorkflowContext, input: Turn) -> Result<Turn, RunStop<NoError>> {
        let done = ctx.run_step(HoldTurn::step_call(input)).await?;
        Ok(done)
    }
}

pub struct TurnGraph;
#[perennial::workflow]
impl Graph for TurnGraph {
    const NAME: &'static str = "grf02_turn_graph";
    const VERSION: u16 = 1;
    type Input = Turn;
    type Output = Turn;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, WORKFLOW_DEADLINE, turn("check")).run_limit(TURNS)
    }

    fn build(g: &mut GraphBuilder, input: Turn) -> GraphEnd<Turn> {
        let held = g.task("held", HoldTurn::node_call(input));
        g.end(&held, AllOf::new().completed(&held))
    }
}

pub struct Siblings;
#[perennial::workflow]
impl Graph for Siblings {
    const NAME: &'static str = "grf02_siblings";
    const VERSION: u16 = 1;
    type Input = SiblingsIn;
    type Output = Turn;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            SiblingsIn {
                label: "check".to_owned(),
            },
        )
        .signal(GO)
    }

    fn build(g: &mut GraphBuilder, input: SiblingsIn) -> GraphEnd<Turn> {
        let gate = g.task("gate", OpenGate::node_call(input));
        let ready = || AllOf::new().completed(&gate);
        let flow_first = g.child_after(
            "flow_first",
            TurnFlow::child_call(turn("flow_first")),
            ready(),
        );
        let task_first = g.task_after(
            "task_first",
            TakeTurn::node_call(turn("task_first")),
            ready(),
        );
        let joined = g.join("joined", ready());
        let timer = g.sleep_after("timer", TIMER, ready());
        let graph_middle = g.child_after(
            "graph_middle",
            TurnGraph::child_call(turn("graph_middle")),
            ready(),
        );
        let signal = g.signal_wait_after("signal", GO.arrival(), SIGNAL_WINDOW, ready());
        let task_last = g.task_after("task_last", TakeTurn::node_call(turn("task_last")), ready());
        let flow_last = g.child_after(
            "flow_last",
            TurnFlow::child_call(turn("flow_last")),
            ready(),
        );
        g.end(
            &flow_last,
            AllOf::new()
                .completed(&flow_first)
                .completed(&task_first)
                .completed(&joined)
                .completed(&timer)
                .completed(&graph_middle)
                .completed(&signal)
                .completed(&task_last)
                .completed(&flow_last),
        )
    }
}

pub fn definitions() -> Definitions {
    Definitions::new()
        .task::<OpenGate>()
        .task::<TakeTurn>()
        .task::<HoldTurn>()
        .durable_function::<TurnFlow>()
        .graph::<TurnGraph>()
        .graph::<Siblings>()
}

pub fn worker() -> Worker {
    mixed_worker_seats(
        "grf02-siblings",
        ISOLATED_PROCESSES,
        SEATS_PER_SHARED_PROCESS,
    )
}

pub fn siblings_call(label: &str) -> GraphCall<SiblingsIn, Turn> {
    Siblings::call(SiblingsIn {
        label: label.to_owned(),
    })
}
