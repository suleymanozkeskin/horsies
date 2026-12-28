//! Scenario CMP-03: supplier audit.
//!
//! Graph `audit_suppliers` runs eight child workflow runs, five child graphs and three child durable functions, each
//! built to end one way, then a node `tally` that waits for every child to end and reports how each one ended:
//! - `g_ok` (graph): completes.
//! - `g_join` (graph): a node fails with a declared error, so the end join cannot hold: `EndJoinNotMet`.
//! - `g_failed` (graph): waits for a signal; the operator fails it: `FAILED_BY_OPERATOR`.
//! - `g_cancel` (graph): waits for a signal; the operator cancels it: `CANCELLED_BY_OPERATOR`.
//! - `g_late` (graph): a sleep node of 30 s under a child deadline of 3 s: `WORKFLOW_RUN_DEADLINE_PASSED`.
//! - `d_failed` (durable): returns the failed outcome of a step that panicked: `FAILED_OUTCOME_RETURNED`.
//! - `d_cancel` (durable): waits for a signal; the operator cancels it: `CANCELLED_BY_OPERATOR`.
//! - `d_late` (durable): waits for a signal under a child deadline of 3 s: `WORKFLOW_RUN_DEADLINE_PASSED`.
//!
//! The bodies are async: the program runs on the isolated and the shared async seats.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, BoundedWaitAnswer, DefinitionRef, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunRef, GraphSpec, NoError, NodeOutcome, NodeOutcomeValue,
    PerennialError, RunDeadline, RunStop, Signal, Task, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, outcomes_of,
    sets::{GraphNodeEndReason, NodeEndReason},
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, mixed_worker, start_only};
use crate::selection::Mode;

/// The wait of a child that holds for an operator: far above the run time of the scenario.
pub const HOLD_WINDOW: Duration = Duration::from_secs(5 * 60);

/// The deadline of the late children.
pub const CHILD_DEADLINE: Duration = Duration::from_secs(3);

/// The sleep node of `g_late`: far above `CHILD_DEADLINE`, so only the deadline ends the child.
pub const NAP: Duration = Duration::from_secs(30);

pub const ISOLATED_PROCESSES: u32 = 2;

/// The business key of the tally effect.
pub const AUDIT_ID: &str = "audit";

pub const GRAPH_CHILDREN: [&str; 5] = ["g_ok", "g_join", "g_failed", "g_cancel", "g_late"];
pub const DURABLE_CHILDREN: [&str; 3] = ["d_failed", "d_cancel", "d_late"];

pub const HOLD: Signal<Hold, Infallible> = Signal::new("cmp03_hold", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hold {
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditIn {
    pub audit_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildIn {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkDone {
    pub name: String,
}

/// What `tally` is given: the outcome of each child node, the graph children first, then the durable children.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TallyIn {
    pub audit_id: String,
    pub graph_names: Vec<String>,
    pub graph_outcomes: Vec<NodeOutcomeValue<WorkDone, NoError, GraphNodeEndReason>>,
    pub durable_names: Vec<String>,
    pub durable_outcomes: Vec<NodeOutcomeValue<WorkDone, NoError, NodeEndReason>>,
}

/// How each child ended: `(child, end text)` in the order of the nodes (graph children, then durable children).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tally {
    pub audit_id: String,
    pub ends: Vec<(String, String)>,
}

/// The declared error of the node `bad` of `g_join`.
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum WorkError {
    #[perennial(code = "BAD_WORK")]
    BadWork { name: String },
}

fn describe_failure(code: &str) -> String {
    format!("FAILED {code}")
}

/// The end text that `Tally` carries for a graph child: the end kind and its exact code (`COMPLETED` has none).
pub fn describe_graph_child(outcome: NodeOutcome<WorkDone, NoError, GraphNodeEndReason>) -> String {
    match outcome {
        NodeOutcome::Completed(_) => "COMPLETED".to_owned(),
        NodeOutcome::Failed(never) => match never {},
        NodeOutcome::NotCompleted(not_completed) => match not_completed.reason {
            GraphNodeEndReason::EndJoinNotMet(_) => describe_failure("EndJoinNotMet"),
            GraphNodeEndReason::BuiltInFailure(failure) => describe_failure(failure.code.text()),
            GraphNodeEndReason::FailedOutcomeReturned(returned) => {
                describe_failure(perennial::Reason::code(&returned).text())
            }
            GraphNodeEndReason::Cancelled(cancelled) => {
                format!("CANCELLED {}", cancelled.code.text())
            }
            GraphNodeEndReason::DeadlinePassed(passed) => {
                format!("DEADLINE_PASSED {}", passed.code.text())
            }
            GraphNodeEndReason::NodeSkipped(skipped) => {
                format!("OTHER NodeSkipped {}", skipped.node)
            }
        },
        NodeOutcome::NodeNotEnded(not_ended) => format!("OTHER NodeNotEnded {}", not_ended.node),
    }
}

/// The end text for a durable child.
pub fn describe_durable_child(outcome: NodeOutcome<WorkDone, NoError, NodeEndReason>) -> String {
    match outcome {
        NodeOutcome::Completed(_) => "COMPLETED".to_owned(),
        NodeOutcome::Failed(never) => match never {},
        NodeOutcome::NotCompleted(not_completed) => match not_completed.reason {
            NodeEndReason::BuiltInFailure(failure) => describe_failure(failure.code.text()),
            NodeEndReason::FailedOutcomeReturned(returned) => {
                describe_failure(perennial::Reason::code(&returned).text())
            }
            NodeEndReason::Cancelled(cancelled) => format!("CANCELLED {}", cancelled.code.text()),
            NodeEndReason::DeadlinePassed(passed) => {
                format!("DEADLINE_PASSED {}", passed.code.text())
            }
            NodeEndReason::NodeSkipped(skipped) => format!("OTHER NodeSkipped {}", skipped.node),
        },
        NodeOutcome::NodeNotEnded(not_ended) => format!("OTHER NodeNotEnded {}", not_ended.node),
    }
}

/// The tally that `tally` writes for its input.
pub fn tally_of(value: TallyIn) -> Tally {
    let mut ends: Vec<(String, String)> = value
        .graph_names
        .into_iter()
        .zip(value.graph_outcomes)
        .map(|(name, outcome)| (name, describe_graph_child(outcome.into_inner())))
        .collect();
    ends.extend(
        value
            .durable_names
            .into_iter()
            .zip(value.durable_outcomes)
            .map(|(name, outcome)| (name, describe_durable_child(outcome.into_inner()))),
    );
    Tally {
        audit_id: value.audit_id,
        ends,
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct OkWork;

            #[perennial::task]
            impl Task for OkWork {
                const NAME: &'static str = "cmp03_ok_work";
                type Input = ChildIn;
                type Output = WorkDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    _attempt: Attempt,
                    input: ChildIn,
                ) -> Result<WorkDone, AttemptStop<NoError>> {
                    Ok(WorkDone { name: input.name })
                }
            }

            pub struct BadWorkTask;

            #[perennial::task]
            impl Task for BadWorkTask {
                const NAME: &'static str = "cmp03_bad_work";
                type Input = ChildIn;
                type Output = WorkDone;
                type Error = WorkError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    _attempt: Attempt,
                    input: ChildIn,
                ) -> Result<WorkDone, AttemptStop<WorkError>> {
                    Err(WorkError::BadWork { name: input.name }.into())
                }
            }

            pub struct Explode;

            #[perennial::task]
            impl Task for Explode {
                const NAME: &'static str = "cmp03_explode";
                type Input = ChildIn;
                type Output = WorkDone;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    _attempt: Attempt,
                    input: ChildIn,
                ) -> Result<WorkDone, AttemptStop<NoError>> {
                    panic!("explode {} on purpose", input.name)
                }
            }

            pub struct TallyTask;

            #[perennial::task]
            impl Task for TallyTask {
                const NAME: &'static str = "cmp03_tally";
                type Input = TallyIn;
                type Output = Tally;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: TallyIn,
                ) -> Result<Tally, AttemptStop<NoError>> {
                    start_only("tally", &input.audit_id, &attempt).await;
                    apply("tally", &input.audit_id, &attempt).await;
                    Ok(tally_of(input))
                }
            }

            fn check_input() -> ChildIn {
                ChildIn {
                    name: "check".to_owned(),
                }
            }

            pub struct OkGraph;

            #[perennial::workflow]
            impl Graph for OkGraph {
                const NAME: &'static str = "cmp03_ok_graph";
                const VERSION: u16 = 1;
                type Input = ChildIn;
                type Output = WorkDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, check_input())
                }

                fn build(g: &mut GraphBuilder, input: ChildIn) -> GraphEnd<WorkDone> {
                    let work = g.task("work", OkWork::node_call(input));
                    g.end(&work, AllOf::new().completed(&work))
                }
            }

            pub struct JoinGraph;

            #[perennial::workflow]
            impl Graph for JoinGraph {
                const NAME: &'static str = "cmp03_join_graph";
                const VERSION: u16 = 1;
                type Input = ChildIn;
                type Output = WorkDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, check_input())
                }

                fn build(g: &mut GraphBuilder, input: ChildIn) -> GraphEnd<WorkDone> {
                    let bad = g.task("bad", BadWorkTask::node_call(input.clone()));
                    let seal = g.task_after(
                        "seal",
                        OkWork::node_call(input),
                        AllOf::new().completed(&bad),
                    );
                    g.end(&seal, AllOf::new().completed(&seal))
                }
            }

            pub struct HoldGraph;

            #[perennial::workflow]
            impl Graph for HoldGraph {
                const NAME: &'static str = "cmp03_hold_graph";
                const VERSION: u16 = 1;
                type Input = ChildIn;
                type Output = WorkDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, check_input()).signal(HOLD)
                }

                fn build(g: &mut GraphBuilder, input: ChildIn) -> GraphEnd<WorkDone> {
                    let hold = g.signal_wait("hold", HOLD.arrival(), HOLD_WINDOW);
                    let finish = g.task_after(
                        "finish",
                        OkWork::node_call(input),
                        AllOf::new().completed(&hold),
                    );
                    g.end(&finish, AllOf::new().completed(&finish))
                }
            }

            pub struct NapGraph;

            #[perennial::workflow]
            impl Graph for NapGraph {
                const NAME: &'static str = "cmp03_nap_graph";
                const VERSION: u16 = 1;
                type Input = ChildIn;
                type Output = WorkDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, check_input())
                }

                fn build(g: &mut GraphBuilder, input: ChildIn) -> GraphEnd<WorkDone> {
                    let nap = g.sleep("nap", NAP);
                    let finish = g.task_after(
                        "finish",
                        OkWork::node_call(input),
                        AllOf::new().completed(&nap),
                    );
                    g.end(&finish, AllOf::new().completed(&finish))
                }
            }

            pub struct FailDurable;

            #[perennial::workflow]
            impl DurableFunction for FailDurable {
                const NAME: &'static str = "cmp03_fail_durable";
                const VERSION: u16 = 1;
                type Input = ChildIn;
                type Output = WorkDone;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: ChildIn,
                ) -> Result<WorkDone, RunStop<NoError>> {
                    let done = ctx.run_step(Explode::step_call(input)).await?;
                    Ok(done)
                }
            }

            pub struct HoldDurable;

            #[perennial::workflow]
            impl DurableFunction for HoldDurable {
                const NAME: &'static str = "cmp03_hold_durable";
                const VERSION: u16 = 1;
                type Input = ChildIn;
                type Output = WorkDone;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(HOLD)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: ChildIn,
                ) -> Result<WorkDone, RunStop<NoError>> {
                    match ctx.wait(HOLD.arrival(), HOLD_WINDOW).await {
                        BoundedWaitAnswer::Member(_received) => Ok(WorkDone { name: input.name }),
                        BoundedWaitAnswer::TimeReached(_reached) => Ok(WorkDone {
                            name: format!("{} expired", input.name),
                        }),
                    }
                }
            }

            pub struct AuditSuppliers;

            #[perennial::workflow]
            impl Graph for AuditSuppliers {
                const NAME: &'static str = "cmp03_audit_suppliers";
                const VERSION: u16 = 1;
                type Input = AuditIn;
                type Output = Tally;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        AuditIn {
                            audit_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, input: AuditIn) -> GraphEnd<Tally> {
                    let child = |name: &str| ChildIn {
                        name: name.to_owned(),
                    };
                    let g_ok = g.child("g_ok", OkGraph::child_call(child("g_ok")));
                    let g_join = g.child("g_join", JoinGraph::child_call(child("g_join")));
                    let g_failed = g.child("g_failed", HoldGraph::child_call(child("g_failed")));
                    let g_cancel = g.child("g_cancel", HoldGraph::child_call(child("g_cancel")));
                    let g_late = g.child(
                        "g_late",
                        NapGraph::child_call(child("g_late"))
                            .deadline(RunDeadline::After(CHILD_DEADLINE)),
                    );
                    let d_failed = g.child("d_failed", FailDurable::child_call(child("d_failed")));
                    let d_cancel = g.child("d_cancel", HoldDurable::child_call(child("d_cancel")));
                    let d_late = g.child(
                        "d_late",
                        HoldDurable::child_call(child("d_late"))
                            .deadline(RunDeadline::After(CHILD_DEADLINE)),
                    );
                    let graph_nodes = [g_ok, g_join, g_failed, g_cancel, g_late];
                    let durable_nodes = [d_failed, d_cancel, d_late];
                    let tally_input = TallyIn {
                        audit_id: input.audit_id,
                        graph_names: GRAPH_CHILDREN
                            .iter()
                            .map(|name| (*name).to_owned())
                            .collect(),
                        graph_outcomes: outcomes_of(&graph_nodes),
                        durable_names: DURABLE_CHILDREN
                            .iter()
                            .map(|name| (*name).to_owned())
                            .collect(),
                        durable_outcomes: outcomes_of(&durable_nodes),
                    };
                    let every_child_ended = AllOf::new()
                        .all_ended(&graph_nodes)
                        .all_ended(&durable_nodes);
                    let tally = g.task_after(
                        "tally",
                        TallyTask::node_call(tally_input),
                        every_child_ended,
                    );
                    g.end(&tally, AllOf::new().completed(&tally))
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<OkWork>()
                    .task::<BadWorkTask>()
                    .task::<Explode>()
                    .task::<TallyTask>()
                    .graph::<AuditSuppliers>()
                    .graph::<OkGraph>()
                    .graph::<JoinGraph>()
                    .graph::<HoldGraph>()
                    .graph::<NapGraph>()
                    .durable_function::<FailDurable>()
                    .durable_function::<HoldDurable>()
            }

            pub fn audit_call(input: AuditIn) -> GraphCall<AuditIn, Tally> {
                AuditSuppliers::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

/// The definitions of a worker and of the producer of the scenario. The program has async bodies only: a thread seat
/// has no program of this scenario, and asking for one is a defect of the scenario.
pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("CMP-03 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("cmp03-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn audit_call(mode: Mode, input: AuditIn) -> GraphCall<AuditIn, Tally> {
    match mode {
        Mode::Isolated => isolated::audit_call(input),
        Mode::SharedAsync => shared_async::audit_call(input),
        Mode::SharedThread => panic!("CMP-03 runs on async bodies (isolated and shared_async)"),
    }
}

// The refs of the runs of the scenario (a ref names a definition by name and version, so it reads the runs of every mode).

pub type AuditRef = GraphRunRef<AuditIn, Tally>;
pub type ChildGraphRef = GraphRunRef<ChildIn, WorkDone>;
pub type ChildDurableRef = DurableRunRef<ChildIn, WorkDone, NoError>;
pub type DurableCall = DurableFunctionCall<ChildIn, WorkDone, NoError>;
pub type TallyTaskRef = TaskRunRef<TallyIn, Tally, NoError>;

/// The definition of the child graph that the node `node` of the audit runs (for the read of the node).
pub fn graph_definition(node: &str) -> DefinitionRef<ChildGraphRef> {
    match node {
        "g_ok" => isolated::OkGraph::definition(),
        "g_join" => isolated::JoinGraph::definition(),
        "g_failed" | "g_cancel" => isolated::HoldGraph::definition(),
        "g_late" => isolated::NapGraph::definition(),
        other => panic!("the node {other} of the audit runs no child graph"),
    }
}

/// The definition of the child durable function that the node `node` of the audit runs.
pub fn durable_definition(node: &str) -> DefinitionRef<ChildDurableRef> {
    match node {
        "d_failed" => isolated::FailDurable::definition(),
        "d_cancel" | "d_late" => isolated::HoldDurable::definition(),
        other => panic!("the node {other} of the audit runs no child durable function"),
    }
}

pub fn tally_task_ref(id: perennial::TaskRunId) -> TallyTaskRef {
    isolated::TallyTask::ref_of(id)
}

pub fn audit_ref(id: perennial::WorkflowRunId) -> AuditRef {
    isolated::AuditSuppliers::ref_of(id)
}

pub fn ok_graph_ref(id: perennial::WorkflowRunId) -> ChildGraphRef {
    isolated::OkGraph::ref_of(id)
}

pub fn join_graph_ref(id: perennial::WorkflowRunId) -> ChildGraphRef {
    isolated::JoinGraph::ref_of(id)
}

pub fn hold_graph_ref(id: perennial::WorkflowRunId) -> ChildGraphRef {
    isolated::HoldGraph::ref_of(id)
}

pub fn nap_graph_ref(id: perennial::WorkflowRunId) -> ChildGraphRef {
    isolated::NapGraph::ref_of(id)
}

pub fn fail_durable_ref(id: perennial::WorkflowRunId) -> ChildDurableRef {
    isolated::FailDurable::ref_of(id)
}

pub fn hold_durable_ref(id: perennial::WorkflowRunId) -> ChildDurableRef {
    isolated::HoldDurable::ref_of(id)
}
