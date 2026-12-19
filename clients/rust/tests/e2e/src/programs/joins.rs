//! Scenario GRF-02: join edge cases on live workers: quorum, any, end joins, node deadlines, retry deadlines and a
//! fifty-parent fan-in.

use std::time::Duration;

use horsies::{
    AllOf, AnyOf, Attempt, AttemptStop, Deadline, Definitions, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphSpec, HorsiesError, IsolatedProcesses, NoError, QuorumOf, Retry,
    SharedAsyncProcesses, SharedProcessSpec, SharedThreadProcesses, StopRequestAnswer, Task,
    TaskSpec, Worker, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only};
use crate::selection::Mode;

pub const FAN_WIDTH: usize = 50;
pub const BLOCKER_HOLD: Duration = Duration::from_secs(3);
pub const LATE_START_BY: Duration = Duration::from_secs(1);
pub const RETRY_AFTER: Duration = Duration::from_secs(4);
pub const RETRY_START_BY: Duration = Duration::from_secs(2);
pub const ISOLATED_PROCESSES: u32 = 4;
pub const SEATS_PER_SHARED_PROCESS: u32 = 6;
pub const FIRST_QUEUE: horsies::Queue = horsies::Queue::new("grf02_first", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphIn {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeIn {
    pub label: String,
    pub node: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeOut {
    pub node: String,
}

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
pub enum Late {
    #[horsies(code = "GRF02_LATE")]
    Late { node: String },
}

pub fn slow_gate(label: &str) -> String {
    format!("slow:{label}")
}

pub fn key_of(value: &NodeIn) -> String {
    format!("{}:{}", value.label, value.node)
}

pub fn node_in(value: &GraphIn, node: &str) -> NodeIn {
    NodeIn {
        label: value.label.clone(),
        node: node.to_owned(),
    }
}

pub fn flaky_retry() -> Retry<Late> {
    Retry::fixed(2, RETRY_AFTER).on(Late::GRF02_LATE)
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                OkNode,
                name = "grf02_ok",
                input = NodeIn,
                output = NodeOut,
                body = "ok",
                key = |input: &NodeIn| key_of(input),
                result = |input: NodeIn| NodeOut { node: input.node },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct BoomNode;

            impl Task for BoomNode {
                const NAME: &'static str = "grf02_boom";
                type Input = NodeIn;
                type Output = NodeOut;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: NodeIn,
                ) -> Result<NodeOut, AttemptStop<NoError>> {
                    let key = key_of(&value);
                    start_only("boom", &key, &attempt).await;
                    panic!("{key} raised");
                }
            }

            pub struct SlowNode;

            impl Task for SlowNode {
                const NAME: &'static str = "grf02_slow";
                type Input = NodeIn;
                type Output = NodeOut;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: NodeIn,
                ) -> Result<NodeOut, AttemptStop<NoError>> {
                    let key = key_of(&value);
                    start_only("slow", &key, &attempt).await;
                    let gate = slow_gate(&value.label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(NodeOut {
                                node: value.node,
                            })
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!("{key}: the gate {} was never opened", closed.gate)
                        }
                        Err(error) => panic!("{key}: the gate: {error}"),
                    }
                    apply("slow", &key, &attempt).await;
                    Ok(NodeOut {
                        node: value.node,
                    })
                }
            }

            pub struct BlockerNode;

            impl Task for BlockerNode {
                const NAME: &'static str = "grf02_blocker";
                type Input = NodeIn;
                type Output = NodeOut;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).queue(FIRST_QUEUE)
                }

                async fn run(
                    attempt: Attempt,
                    value: NodeIn,
                ) -> Result<NodeOut, AttemptStop<NoError>> {
                    let key = key_of(&value);
                    start_only("blocker", &key, &attempt).await;
                    tokio::time::sleep(BLOCKER_HOLD).await;
                    apply("blocker", &key, &attempt).await;
                    Ok(NodeOut {
                        node: value.node,
                    })
                }
            }

            pub struct LateNode;

            impl Task for LateNode {
                const NAME: &'static str = "grf02_late";
                type Input = NodeIn;
                type Output = NodeOut;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: NodeIn,
                ) -> Result<NodeOut, AttemptStop<NoError>> {
                    let key = key_of(&value);
                    start_only("late", &key, &attempt).await;
                    apply("late", &key, &attempt).await;
                    Ok(NodeOut {
                        node: value.node,
                    })
                }
            }

            pub struct FlakyNode;

            impl Task for FlakyNode {
                const NAME: &'static str = "grf02_flaky";
                type Input = NodeIn;
                type Output = NodeOut;
                type Error = Late;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(flaky_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: NodeIn,
                ) -> Result<NodeOut, AttemptStop<Late>> {
                    let key = key_of(&value);
                    start_only("flaky", &key, &attempt).await;
                    Err(Late::Late { node: value.node }.into())
                }
            }

            pub struct QuorumGraph;

            #[horsies::workflow]
            impl Graph for QuorumGraph {
                const NAME: &'static str = "grf02_quorum_graph";
                const VERSION: u16 = 1;
                type Input = GraphIn;
                type Output = NodeOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        GraphIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: GraphIn) -> GraphEnd<NodeOut> {
                    let p1 = g.task("p1", BoomNode::call(node_in(&value, "p1")));
                    let p2 = g.task("p2", BoomNode::call(node_in(&value, "p2")));
                    let p3 = g.task("p3", SlowNode::call(node_in(&value, "p3")));
                    let after = g.task_after(
                        "after",
                        OkNode::call(node_in(&value, "after")),
                        QuorumOf::new(3)
                            .completed(&p1)
                            .completed(&p2)
                            .completed(&p3),
                    );
                    g.end(&after, AllOf::new().completed(&after))
                }
            }

            pub struct AnyGraph;

            #[horsies::workflow]
            impl Graph for AnyGraph {
                const NAME: &'static str = "grf02_any_graph";
                const VERSION: u16 = 1;
                type Input = GraphIn;
                type Output = NodeOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        GraphIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: GraphIn) -> GraphEnd<NodeOut> {
                    let a1 = g.task("a1", BoomNode::call(node_in(&value, "a1")));
                    let a2 = g.task("a2", BoomNode::call(node_in(&value, "a2")));
                    let a3 = g.task("a3", BoomNode::call(node_in(&value, "a3")));
                    let after = g.task_after(
                        "after",
                        OkNode::call(node_in(&value, "after")),
                        AnyOf::new().completed(&a1).completed(&a2).completed(&a3),
                    );
                    g.end(&after, AllOf::new().completed(&after))
                }
            }

            pub struct EndAnyGraph;

            #[horsies::workflow]
            impl Graph for EndAnyGraph {
                const NAME: &'static str = "grf02_end_any_graph";
                const VERSION: u16 = 1;
                type Input = GraphIn;
                type Output = NodeOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        GraphIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: GraphIn) -> GraphEnd<NodeOut> {
                    let a = g.task("a", BoomNode::call(node_in(&value, "a")));
                    let b = g.task("b", OkNode::call(node_in(&value, "b")));
                    let out = g.task("out", OkNode::call(node_in(&value, "out")));
                    g.end(
                        &out,
                        AllOf::new()
                            .completed(&out)
                            .join(AnyOf::new().completed(&a).completed(&b)),
                    )
                }
            }

            pub struct EndQuorumGraph;

            #[horsies::workflow]
            impl Graph for EndQuorumGraph {
                const NAME: &'static str = "grf02_end_quorum_graph";
                const VERSION: u16 = 1;
                type Input = GraphIn;
                type Output = NodeOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        GraphIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: GraphIn) -> GraphEnd<NodeOut> {
                    let a = g.task("a", BoomNode::call(node_in(&value, "a")));
                    let b = g.task("b", OkNode::call(node_in(&value, "b")));
                    let c = g.task("c", OkNode::call(node_in(&value, "c")));
                    let out = g.task("out", OkNode::call(node_in(&value, "out")));
                    g.end(
                        &out,
                        AllOf::new()
                            .completed(&out)
                            .join(
                                QuorumOf::new(2)
                                    .completed(&a)
                                    .completed(&b)
                                    .completed(&c),
                            ),
                    )
                }
            }

            pub struct LateGraph;

            #[horsies::workflow]
            impl Graph for LateGraph {
                const NAME: &'static str = "grf02_late_graph";
                const VERSION: u16 = 1;
                type Input = GraphIn;
                type Output = NodeOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        GraphIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: GraphIn) -> GraphEnd<NodeOut> {
                    let blocker = g.task("blocker", BlockerNode::call(node_in(&value, "blocker")));
                    let late = g.task(
                        "late",
                        LateNode::call(node_in(&value, "late"))
                            .deadline(Deadline::first_attempt_start_by(LATE_START_BY)),
                    );
                    g.end(
                        &blocker,
                        AllOf::new().completed(&blocker).completed(&late),
                    )
                }
            }

            pub struct RetryGraph;

            #[horsies::workflow]
            impl Graph for RetryGraph {
                const NAME: &'static str = "grf02_retry_graph";
                const VERSION: u16 = 1;
                type Input = GraphIn;
                type Output = NodeOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        GraphIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: GraphIn) -> GraphEnd<NodeOut> {
                    let flaky = g.task(
                        "flaky",
                        FlakyNode::call(node_in(&value, "flaky"))
                            .deadline(Deadline::every_attempt_start_by(RETRY_START_BY)),
                    );
                    let after = g.task_after(
                        "after",
                        OkNode::call(node_in(&value, "after")),
                        AllOf::new().completed(&flaky),
                    );
                    g.end(&after, AllOf::new().completed(&after))
                }
            }

            pub struct FanGraph;

            #[horsies::workflow]
            impl Graph for FanGraph {
                const NAME: &'static str = "grf02_fan_graph";
                const VERSION: u16 = 1;
                type Input = GraphIn;
                type Output = NodeOut;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        GraphIn {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: GraphIn) -> GraphEnd<NodeOut> {
                    let parents: Vec<_> = (0..FAN_WIDTH)
                        .map(|n| {
                            g.task(
                                format!("p{n}"),
                                OkNode::call(node_in(&value, &format!("p{n}"))),
                            )
                        })
                        .collect();
                    let fan = g.join("fan", AllOf::new().all_completed(&parents));
                    let final_node = g.task_after(
                        "final",
                        OkNode::call(node_in(&value, "final")),
                        AllOf::new().completed(&fan),
                    );
                    g.end(&final_node, AllOf::new().completed(&final_node))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<OkNode>()
                    .task::<BoomNode>()
                    .task::<SlowNode>()
                    .task::<BlockerNode>()
                    .task::<LateNode>()
                    .task::<FlakyNode>()
                    .graph::<QuorumGraph>()
                    .graph::<AnyGraph>()
                    .graph::<EndAnyGraph>()
                    .graph::<EndQuorumGraph>()
                    .graph::<LateGraph>()
                    .graph::<RetryGraph>()
                    .graph::<FanGraph>()
            }

            pub fn graph_call(graph: GraphChoice, input: GraphIn) -> GraphCall<GraphIn, NodeOut> {
                match graph {
                    GraphChoice::Quorum => QuorumGraph::call(input),
                    GraphChoice::Any => AnyGraph::call(input),
                    GraphChoice::EndAny => EndAnyGraph::call(input),
                    GraphChoice::EndQuorum => EndQuorumGraph::call(input),
                    GraphChoice::Late => LateGraph::call(input),
                    GraphChoice::Retry => RetryGraph::call(input),
                    GraphChoice::Fan => FanGraph::call(input),
                }
            }

            pub fn ok_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
                OkNode::definition()
            }

            pub fn boom_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
                BoomNode::definition()
            }

            pub fn slow_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
                SlowNode::definition()
            }

            pub fn blocker_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
                BlockerNode::definition()
            }

            pub fn late_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
                LateNode::definition()
            }

            pub fn flaky_ref(id: horsies::TaskRunId) -> horsies::TaskRunRef<NodeIn, NodeOut, Late> {
                FlakyNode::ref_of(id)
            }

            pub fn flaky_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, Late>> {
                FlakyNode::definition()
            }
        }
    };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphChoice {
    Quorum,
    Any,
    EndAny,
    EndQuorum,
    Late,
    Retry,
    Fan,
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("GRF-02 runs on isolated and shared_async seats"),
    }
}

fn worker_named(name: &str, mode: Mode, one_seat: bool) -> Worker {
    let isolated = if one_seat { 1 } else { ISOLATED_PROCESSES };
    let seats = if one_seat { 1 } else { SEATS_PER_SHARED_PROCESS };
    let spec = || SharedProcessSpec {
        count: 1,
        seats_per_process: seats,
        max_drain_time: MAX_DRAIN_TIME,
    };
    let _ = mode;
    Worker::new(name)
        .isolated(IsolatedProcesses::new(isolated))
        .shared_async(SharedAsyncProcesses::new(spec()))
        .shared_thread(SharedThreadProcesses::new(spec()))
        .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
        .claim_lease(CLAIM_LEASE)
        .beat_interval(BEAT_INTERVAL)
        .self_stop_after(SELF_STOP_AFTER)
        .liveness_margin(LIVENESS_MARGIN)
        .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT)
}

pub fn worker(mode: Mode) -> Worker {
    worker_named(&format!("grf02-{}", mode.name()), mode, false)
}

pub fn worker_one_seat(mode: Mode) -> Worker {
    worker_named(&format!("grf02-one-seat-{}", mode.name()), mode, true)
}

pub fn graph_call(mode: Mode, graph: GraphChoice, input: GraphIn) -> GraphCall<GraphIn, NodeOut> {
    match mode {
        Mode::Isolated => isolated::graph_call(graph, input),
        Mode::SharedAsync => shared_async::graph_call(graph, input),
        Mode::SharedThread => panic!("GRF-02 runs on isolated and shared_async seats"),
    }
}

pub type GraphRunRef = horsies::GraphRunRef<GraphIn, NodeOut>;

pub fn ok_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
    isolated::ok_definition()
}

pub fn boom_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
    isolated::boom_definition()
}

pub fn slow_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
    isolated::slow_definition()
}

pub fn blocker_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
    isolated::blocker_definition()
}

pub fn late_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, NoError>> {
    isolated::late_definition()
}

pub fn flaky_ref(id: horsies::TaskRunId) -> horsies::TaskRunRef<NodeIn, NodeOut, Late> {
    isolated::flaky_ref(id)
}

pub fn flaky_definition() -> horsies::DefinitionRef<horsies::TaskRunRef<NodeIn, NodeOut, Late>> {
    isolated::flaky_definition()
}
