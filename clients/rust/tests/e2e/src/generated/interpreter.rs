//! The durable and graph interpreters of the palette.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::time::Duration;

use horsies::blocking;
use horsies::{
    AllOf, AnyOf, ChildAtParentEnd, ChildOutcome, DurableFunctionCall, DurableRunRef, EndHook,
    FirstOf1, FirstOf2, FirstOf3, FirstOf4, GraphBuilder, GraphCall, GraphRunRef, Join, JoinNode,
    NewSegment, Node, NodeOutcomeValue, Pending, QuorumOf, RunStop, SignalReceived, SleepNode,
    StartCall, StepEndHookInput, StepError, StepNotCompleted, WaitError, WaitMember,
    WorkflowContext,
};
use serde_json::{json, Value};

use crate::generated::case_model::{
    canonical_run, Behaviour, Bound, Join as CaseJoin, Node as CaseNode, OnFail, Run, Work,
};
use crate::generated::case_model::canonical_json;
use crate::generated::logs::{with_logs, ReadRecord, SendRecord, StartRecord};
use crate::generated::palette::{PaletteOps, KEY_KEEP_LONG_UNITS};
use crate::generated::palette_types::{
    BoundSpec, GenError, GenPublished, PaletteNodeValue, RunIn, RunSummary, ScriptStep, TaskOutput,
    WorkIn, WorkOut, GEN_PATCH, GEN_PUBLISHED,
};
use crate::generated::views::{
    digest_of_bound, unmodelled, value_json_raw, view_of_durable_child_outcome,
    view_of_graph_child_outcome, view_of_step_outcome, view_of_wait_error,
};
use crate::generated::wait_dispatch::{
    arrival_member, wait_all_async, wait_all_blocking, wait_first_async, wait_first_blocking,
};

pub type StepResult = Result<TaskOutput, StepError<GenError>>;
pub type DurableChildResult = Result<PaletteNodeValue, StepError<GenError, horsies::DurableChildEndReason>>;
pub type GraphChildResult = Result<PaletteNodeValue, StepError<horsies::NoError, horsies::GraphChildEndReason>>;
pub type DurablePending = Pending<DurableChildResult>;
pub type GraphPending = Pending<GraphChildResult>;
pub type StepPending = Pending<StepResult>;

#[derive(Clone)]
pub enum Handle {
    Step(StepPending),
    Durable(DurablePending),
    Graph(GraphPending),
    List(Vec<StepPending>),
}

#[derive(Clone)]
pub enum Slot {
    Step(StepPending),
    Durable(DurablePending),
    Graph(GraphPending),
    Arrival {
        signal: String,
        match_key: Option<String>,
    },
}

pub enum MemberAnswer {
    Step(StepResult),
    Durable(DurableChildResult),
    Graph(GraphChildResult),
    Signal(SignalReceived<PaletteNodeValue, Infallible>),
}

impl MemberAnswer {
    pub fn view(&self) -> Value {
        match self {
            MemberAnswer::Step(outcome) => view_of_step_outcome(outcome),
            MemberAnswer::Durable(outcome) => view_of_durable_child_outcome(outcome),
            MemberAnswer::Graph(outcome) => view_of_graph_child_outcome(outcome),
            MemberAnswer::Signal(received) => json!({
                "class": "completed",
                "unexpected_signal": received.payload.payload_text()
            }),
        }
    }
}

impl From<StepResult> for MemberAnswer {
    fn from(value: StepResult) -> MemberAnswer {
        MemberAnswer::Step(value)
    }
}
impl From<DurableChildResult> for MemberAnswer {
    fn from(value: DurableChildResult) -> MemberAnswer {
        MemberAnswer::Durable(value)
    }
}
impl From<GraphChildResult> for MemberAnswer {
    fn from(value: GraphChildResult) -> MemberAnswer {
        MemberAnswer::Graph(value)
    }
}
impl From<SignalReceived<PaletteNodeValue, Infallible>> for MemberAnswer {
    fn from(value: SignalReceived<PaletteNodeValue, Infallible>) -> MemberAnswer {
        MemberAnswer::Signal(value)
    }
}

pub struct WaitResult {
    pub winner: Option<usize>,
    pub answer: Option<MemberAnswer>,
}

fn time_reached() -> WaitResult {
    WaitResult {
        winner: None,
        answer: None,
    }
}

pub fn first_of_1<A: Into<MemberAnswer>>(answer: FirstOf1<A>) -> WaitResult {
    match answer {
        FirstOf1::First(a) => WaitResult {
            winner: Some(0),
            answer: Some(a.into()),
        },
        FirstOf1::TimeReached(_) => time_reached(),
    }
}

pub fn first_of_2<A: Into<MemberAnswer>, B: Into<MemberAnswer>>(answer: FirstOf2<A, B>) -> WaitResult {
    match answer {
        FirstOf2::First(a) => WaitResult {
            winner: Some(0),
            answer: Some(a.into()),
        },
        FirstOf2::Second(b) => WaitResult {
            winner: Some(1),
            answer: Some(b.into()),
        },
        FirstOf2::TimeReached(_) => time_reached(),
    }
}

pub fn first_of_3<A: Into<MemberAnswer>, B: Into<MemberAnswer>, C: Into<MemberAnswer>>(
    answer: FirstOf3<A, B, C>,
) -> WaitResult {
    match answer {
        FirstOf3::First(a) => WaitResult {
            winner: Some(0),
            answer: Some(a.into()),
        },
        FirstOf3::Second(b) => WaitResult {
            winner: Some(1),
            answer: Some(b.into()),
        },
        FirstOf3::Third(c) => WaitResult {
            winner: Some(2),
            answer: Some(c.into()),
        },
        FirstOf3::TimeReached(_) => time_reached(),
    }
}

pub fn first_of_4<
    A: Into<MemberAnswer>,
    B: Into<MemberAnswer>,
    C: Into<MemberAnswer>,
    D: Into<MemberAnswer>,
>(
    answer: FirstOf4<A, B, C, D>,
) -> WaitResult {
    match answer {
        FirstOf4::First(a) => WaitResult {
            winner: Some(0),
            answer: Some(a.into()),
        },
        FirstOf4::Second(b) => WaitResult {
            winner: Some(1),
            answer: Some(b.into()),
        },
        FirstOf4::Third(c) => WaitResult {
            winner: Some(2),
            answer: Some(c.into()),
        },
        FirstOf4::Fourth(d) => WaitResult {
            winner: Some(3),
            answer: Some(d.into()),
        },
        FirstOf4::TimeReached(_) => time_reached(),
    }
}

enum Flow {
    Continue,
    Stop(RunStop<GenError>),
}

fn script_step(behaviour: &Behaviour) -> ScriptStep {
    match behaviour {
        Behaviour::ScriptOk {} => ScriptStep {
            behaviour: "ok".to_owned(),
            error_code: None,
        },
        Behaviour::ScriptDeclaredError { code } => ScriptStep {
            behaviour: "declared".to_owned(),
            error_code: Some(code.clone()),
        },
        Behaviour::ScriptRaises {} => ScriptStep {
            behaviour: "raises".to_owned(),
            error_code: None,
        },
    }
}

pub fn work_input(work: &Work, kind: &str) -> WorkIn {
    WorkIn {
        path: work.path.clone(),
        script: work.script.iter().map(script_step).collect(),
        step_kind: kind.to_owned(),
        bind: Vec::new(),
        values: Vec::new(),
        outcomes: Vec::new(),
    }
}

fn trail_of(entries: &[Value]) -> Vec<String> {
    entries.iter().map(canonical_json).collect()
}

fn once_of(key: &crate::generated::case_model::SendKey) -> horsies::Once {
    match key.keep.as_str() {
        "forever" => horsies::Once::forever(key.text.clone()),
        _ => horsies::Once::keep(
            key.text.clone(),
            Duration::from_secs(3600 * KEY_KEEP_LONG_UNITS),
        ),
    }
}

fn hooks_of(
    ops: &PaletteOps,
    work: &Work,
) -> Vec<EndHook<StepEndHookInput<WorkIn, TaskOutput, GenError>>> {
    if work.hook {
        vec![EndHook::task((ops.hook_definition)(), None)]
    } else {
        Vec::new()
    }
}

fn after_failure_step(
    on_fail: &OnFail,
    outcome: &StepResult,
    path: &str,
    entries: &[Value],
) -> Flow {
    let Err(error) = outcome else {
        return Flow::Continue;
    };
    match on_fail {
        OnFail::OnFailContinue {} => Flow::Continue,
        OnFail::OnFailReturnErr { code } => Flow::Stop(RunStop::Failed(GenError::new(
            code.clone(),
            path.to_owned(),
            trail_of(entries),
        ))),
        OnFail::OnFailReturnOutcome {} => match error {
            StepError::Failed(declared) => {
                Flow::Stop(RunStop::ReturnedDeclaredError(declared.clone()))
            }
            StepError::NotCompleted(not_completed) => {
                Flow::Stop(RunStop::StepNotCompleted(StepNotCompleted::Step(
                    not_completed.clone(),
                )))
            }
        },
    }
}

fn after_failure_durable(
    on_fail: &OnFail,
    outcome: &DurableChildResult,
    path: &str,
    entries: &[Value],
) -> Flow {
    let Err(error) = outcome else {
        return Flow::Continue;
    };
    match on_fail {
        OnFail::OnFailContinue {} => Flow::Continue,
        OnFail::OnFailReturnErr { code } => Flow::Stop(RunStop::Failed(GenError::new(
            code.clone(),
            path.to_owned(),
            trail_of(entries),
        ))),
        OnFail::OnFailReturnOutcome {} => match error {
            StepError::Failed(declared) => {
                Flow::Stop(RunStop::ReturnedDeclaredError(declared.clone()))
            }
            StepError::NotCompleted(not_completed) => Flow::Stop(
                RunStop::StepNotCompleted(StepNotCompleted::DurableChild(not_completed.clone())),
            ),
        },
    }
}

fn after_failure_graph(
    on_fail: &OnFail,
    outcome: &GraphChildResult,
    path: &str,
    entries: &[Value],
) -> Flow {
    let Err(error) = outcome else {
        return Flow::Continue;
    };
    match on_fail {
        OnFail::OnFailContinue {} => Flow::Continue,
        OnFail::OnFailReturnErr { code } => Flow::Stop(RunStop::Failed(GenError::new(
            code.clone(),
            path.to_owned(),
            trail_of(entries),
        ))),
        OnFail::OnFailReturnOutcome {} => match error {
            StepError::Failed(never) => match *never {},
            StepError::NotCompleted(not_completed) => Flow::Stop(RunStop::StepNotCompleted(
                StepNotCompleted::GraphChild(not_completed.clone()),
            )),
        },
    }
}

fn slot_of_handle(handle: &Handle, label: &str) -> Slot {
    match handle {
        Handle::Step(pending) => Slot::Step(pending.clone()),
        Handle::Durable(pending) => Slot::Durable(pending.clone()),
        Handle::Graph(pending) => Slot::Graph(pending.clone()),
        Handle::List(_) => panic!("label {label} is a list, not a wait member"),
    }
}

fn stop_step_tuple_async(ctx: &WorkflowContext, mut items: Vec<StepPending>) -> impl std::future::Future<Output = ()> + '_ {
    async move {
        match items.len() {
            1 => ctx.stop_steps((items.remove(0),)).await,
            2 => {
                let b = items.remove(1);
                let a = items.remove(0);
                ctx.stop_steps((a, b)).await
            }
            3 => {
                let c = items.remove(2);
                let b = items.remove(1);
                let a = items.remove(0);
                ctx.stop_steps((a, b, c)).await
            }
            4 => {
                let d = items.remove(3);
                let c = items.remove(2);
                let b = items.remove(1);
                let a = items.remove(0);
                ctx.stop_steps((a, b, c, d)).await
            }
            other => panic!("stop_steps with {other} labels"),
        }
    }
}

fn stop_step_tuple_blocking(ctx: &blocking::WorkflowContext, mut items: Vec<StepPending>) {
    match items.len() {
        1 => ctx.stop_steps((items.remove(0),)),
        2 => {
            let b = items.remove(1);
            let a = items.remove(0);
            ctx.stop_steps((a, b))
        }
        3 => {
            let c = items.remove(2);
            let b = items.remove(1);
            let a = items.remove(0);
            ctx.stop_steps((a, b, c))
        }
        4 => {
            let d = items.remove(3);
            let c = items.remove(2);
            let b = items.remove(1);
            let a = items.remove(0);
            ctx.stop_steps((a, b, c, d))
        }
        other => panic!("stop_steps with {other} labels"),
    }
}

fn read_record(path: &str, position: usize, kind: &str, answer: String) {
    with_logs(|logs| {
        logs.reads.push(ReadRecord {
            path: path.to_owned(),
            position: i64::try_from(position).unwrap_or(0),
            kind: kind.to_owned(),
            answer,
        })
    });
}

pub fn text_of_rs(value: &str) -> String {
    value.to_owned()
}

// ----------------------------------------------------------------------------------------------------------------------------
// Graph building
// ----------------------------------------------------------------------------------------------------------------------------

enum NodeRef {
    Task(horsies::WorkNode<PaletteNodeValue, GenError, horsies::NodeEndReason>),
    GraphChild(horsies::WorkNode<PaletteNodeValue, horsies::NoError, horsies::GraphNodeEndReason>),
    SignalWait(horsies::SignalWaitNode<PaletteNodeValue>),
    Sleep(SleepNode),
    Join(JoinNode),
}

macro_rules! add_join_ref {
    ($builder:expr, $node:expr, $ended:expr) => {
        match $node {
            NodeRef::Task(node) => {
                if $ended {
                    $builder.ended(node)
                } else {
                    $builder.completed(node)
                }
            }
            NodeRef::GraphChild(node) => {
                if $ended {
                    $builder.ended(node)
                } else {
                    $builder.completed(node)
                }
            }
            NodeRef::SignalWait(node) => {
                if $ended {
                    $builder.ended(node)
                } else {
                    $builder.completed(node)
                }
            }
            NodeRef::Sleep(node) => {
                if $ended {
                    $builder.ended(node)
                } else {
                    $builder.completed(node)
                }
            }
            NodeRef::Join(node) => {
                if $ended {
                    $builder.ended(node)
                } else {
                    $builder.completed(node)
                }
            }
        }
    };
}

fn join_of(join: &CaseJoin, nodes: &BTreeMap<String, NodeRef>) -> Join {
    match join {
        CaseJoin::AllOf { refs } => {
            let mut builder = AllOf::new();
            for reference in refs {
                let node = nodes
                    .get(&reference.node)
                    .unwrap_or_else(|| panic!("join names unknown node {}", reference.node));
                builder = add_join_ref!(builder, node, reference.ended);
            }
            builder.into()
        }
        CaseJoin::AnyOf { refs } => {
            let mut builder = AnyOf::new();
            for reference in refs {
                let node = nodes
                    .get(&reference.node)
                    .unwrap_or_else(|| panic!("join names unknown node {}", reference.node));
                builder = add_join_ref!(builder, node, reference.ended);
            }
            builder.into()
        }
        CaseJoin::QuorumOf { k, refs } => {
            let mut builder = QuorumOf::new(usize::try_from(*k).unwrap_or(1));
            for reference in refs {
                let node = nodes
                    .get(&reference.node)
                    .unwrap_or_else(|| panic!("join names unknown node {}", reference.node));
                builder = add_join_ref!(builder, node, reference.ended);
            }
            builder.into()
        }
    }
}

fn value_marker(node: &NodeRef) -> Value {
    match node {
        NodeRef::Task(node) => serde_json::to_value(node.value()).expect("a value marker"),
        NodeRef::GraphChild(node) => serde_json::to_value(node.value()).expect("a value marker"),
        NodeRef::SignalWait(node) => serde_json::to_value(node.value()).expect("a value marker"),
        NodeRef::Sleep(_) | NodeRef::Join(_) => {
            panic!("a graph binds the value of a node that has no value")
        }
    }
}

fn outcome_marker(node: &NodeRef) -> Value {
    match node {
        NodeRef::Task(node) => serde_json::to_value(node.outcome()).expect("an outcome marker"),
        NodeRef::GraphChild(node) => serde_json::to_value(node.outcome()).expect("an outcome marker"),
        NodeRef::SignalWait(node) => serde_json::to_value(node.outcome()).expect("an outcome marker"),
        NodeRef::Sleep(node) => serde_json::to_value(node.outcome()).expect("an outcome marker"),
        NodeRef::Join(node) => serde_json::to_value(node.outcome()).expect("an outcome marker"),
    }
}

fn bound_input(base: &WorkIn, bind: &[Bound], nodes: &BTreeMap<String, NodeRef>) -> WorkIn {
    let mut specs = Vec::with_capacity(bind.len());
    let mut values = Vec::new();
    let mut outcomes = Vec::new();
    for bound in bind {
        match bound {
            Bound::ValueOf { node } => {
                let target = nodes
                    .get(node)
                    .unwrap_or_else(|| panic!("bind names unknown node {node}"));
                specs.push(BoundSpec {
                    bound: "value".to_owned(),
                    node: node.clone(),
                });
                values.push(value_marker(target));
            }
            Bound::OutcomeOf { node } => {
                let target = nodes
                    .get(node)
                    .unwrap_or_else(|| panic!("bind names unknown node {node}"));
                specs.push(BoundSpec {
                    bound: "outcome".to_owned(),
                    node: node.clone(),
                });
                outcomes.push(outcome_marker(target));
            }
        }
    }
    WorkIn {
        path: base.path.clone(),
        script: base.script.clone(),
        step_kind: "queued".to_owned(),
        bind: specs,
        values,
        outcomes,
    }
}

pub fn build_graph(
    ops: &PaletteOps,
    g: &mut GraphBuilder,
    input: RunIn,
) -> horsies::GraphEnd<PaletteNodeValue> {
    let run = crate::generated::case_model::parse_run(&input.text)
        .unwrap_or_else(|cause| panic!("graph input is not a run: {cause}"));
    let Run::Graph { nodes: case_nodes, end, .. } = run else {
        panic!("graph input is not a graph");
    };
    let mut nodes: BTreeMap<String, NodeRef> = BTreeMap::new();
    for node in case_nodes {
        match node {
            CaseNode::TaskNode {
                id,
                work,
                waits_for,
                bind,
            } => {
                let base = work_input(&work, "queued");
                let step_in = bound_input(&base, &bind, &nodes);
                let call = (ops.task_call)(&work.palette_task, step_in)
                    .unwrap_or_else(|| panic!("{} is no queued task", work.path));
                let hooks = hooks_of(ops, &work);
                let wait_join = waits_for.as_ref().map(|join| join_of(join, &nodes));
                let created = match (wait_join, hooks.is_empty()) {
                    (None, true) => g.task(id.clone(), call),
                    (None, false) => g.task_with_end_hooks(id.clone(), call, hooks),
                    (Some(join), true) => g.task_after(id.clone(), call, join),
                    (Some(join), false) => g.task_after_with_end_hooks(id.clone(), call, join, hooks),
                };
                nodes.insert(id, NodeRef::Task(created));
            }
            CaseNode::ChildNode {
                id,
                child,
                waits_for,
            } => {
                let wait_join = waits_for.as_ref().map(|join| join_of(join, &nodes));
                let child_path = child.path().to_owned();
                match child.as_ref() {
                    Run::Durable { version, .. } => {
                        let call = (ops.durable_call)(*version, RunIn { text: canonical_run(&child) });
                        let created = match wait_join {
                            None => g.child(id.clone(), call),
                            Some(join) => g.child_after(id.clone(), call, join),
                        };
                        let _ = child_path;
                        nodes.insert(id, NodeRef::Task(created));
                    }
                    Run::Graph { .. } => {
                        let call = (ops.graph_call)(RunIn { text: canonical_run(&child) });
                        let created = match wait_join {
                            None => g.child(id.clone(), call),
                            Some(join) => g.child_after(id.clone(), call, join),
                        };
                        nodes.insert(id, NodeRef::GraphChild(created));
                    }
                }
            }
            CaseNode::SignalWaitNode {
                id,
                signal,
                match_key,
                until,
                waits_for,
            } => {
                let arrival = arrival_member(&signal, &match_key);
                let wait_join = waits_for.as_ref().map(|join| join_of(join, &nodes));
                let until_bound = Duration::from_secs(3600 * u64::try_from(until).unwrap_or(0));
                let created = match wait_join {
                    None => g.signal_wait(id.clone(), arrival, until_bound),
                    Some(join) => g.signal_wait_after(id.clone(), arrival, until_bound, join),
                };
                nodes.insert(id, NodeRef::SignalWait(created));
            }
            CaseNode::SleepNode {
                id,
                units,
                waits_for,
            } => {
                let wait_join = waits_for.as_ref().map(|join| join_of(join, &nodes));
                let bound = Duration::from_secs(3600 * u64::try_from(units).unwrap_or(0));
                let created = match wait_join {
                    None => g.sleep(id.clone(), bound),
                    Some(join) => g.sleep_after(id.clone(), bound, join),
                };
                nodes.insert(id, NodeRef::Sleep(created));
            }
            CaseNode::JoinNode { id, join } => {
                let value = join_of(&join, &nodes);
                let created = g.join(id.clone(), value);
                nodes.insert(id, NodeRef::Join(created));
            }
        }
    }
    let end_join = join_of(&end.completes_when, &nodes);
    let output = nodes
        .get(&end.output)
        .unwrap_or_else(|| panic!("graph end names unknown node {}", end.output));
    match output {
        NodeRef::Task(node) => g.end(node, end_join),
        NodeRef::GraphChild(node) => g.end(node, end_join),
        NodeRef::SignalWait(node) => g.end(node, end_join),
        NodeRef::Sleep(_) | NodeRef::Join(_) => {
            panic!("graph end output is a node without a value")
        }
    }
}

#[path = "interpreter_durable.rs"]
mod interpreter_durable;
#[path = "interpreter_durable_blocking.rs"]
mod interpreter_durable_blocking;
pub use interpreter_durable::interpret_durable_async;
pub use interpreter_durable_blocking::interpret_durable_blocking;
