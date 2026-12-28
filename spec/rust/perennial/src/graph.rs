//! The graph builder: nodes, joins, the end rule, and the stand-in values that one node gives to a later node.

use std::convert::Infallible;
use std::marker::PhantomData;

use crate::code_sets::*;
use crate::context::{ChildStepEndHookInput, SignalArrival, SignalReceived, StepEndHookInput};
use crate::definitions::{
    ChildCall, EndHook, NodeCall, PerennialError, PublishedValue, TimeBound, Value,
};
use crate::outcomes::NodeOutcome;
use crate::runs::{Origin, RunRef};
use crate::sealed::Sealed;

/// A value of an earlier node in the input of a later node. The builder puts a stand-in here, and Perennial puts the
/// real value here before the later node runs. A stand-in is only for a field of a node input; any other use is a
/// defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
// The Rust form of a node value is `NodeValue<T>`.
#[derive(Debug, Clone)]
pub struct NodeValue<T> {
    node: String,
    value: PhantomData<fn() -> T>,
}

impl<T> NodeValue<T> {
    /// A node value that holds the real value `value`: for the check input of a graph whose input has a node value, and
    /// for a test that calls a body with such an input. In a builder, [`WorkNode::value`] stands for the output of a node.
    pub fn of(value: T) -> NodeValue<T> {
        let _ = value;
        unimplemented!("API design crate")
    }

    /// The real value, in the body of the later node. A stand-in has no value: using it outside a node input is a
    /// defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
    pub fn into_inner(self) -> T {
        unimplemented!("API design crate")
    }
}

impl<T: serde::Serialize> serde::Serialize for NodeValue<T> {}
impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for NodeValue<T> {}

/// The outcome of an earlier node in the input of a later node (`WorkNode::outcome`, `outcomes_of`). The builder puts a
/// stand-in here, and Perennial puts the core's outcome JSON here before the later node runs
/// (`{"kind": "ok" | "err" | "not_ended" | "cancelled" | "skipped" | "kept_running", ...}`). It is a type of its own,
/// not `NodeValue<NodeOutcome<..>>`: a decoder that tries one form and then the other guesses.
// `WorkNode::outcome` and `outcomes_of` answer `NodeOutcomeValue<T, E, N>` in place of
// `NodeValue<NodeOutcome<T, E, N>>`.
#[derive(Debug, Clone)]
pub struct NodeOutcomeValue<T, E, N = NodeEndReason> {
    node: String,
    types: PhantomData<fn() -> (T, E, N)>,
}

impl<T, E, N> NodeOutcomeValue<T, E, N> {
    /// The real outcome, in the body of the later node. A stand-in has no outcome: using it outside a node input is a
    /// defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
    pub fn into_inner(self) -> NodeOutcome<T, E, N> {
        unimplemented!("API design crate")
    }
}

impl<T: serde::Serialize, E, N> serde::Serialize for NodeOutcomeValue<T, E, N> {}
impl<'de, T: serde::Deserialize<'de>, E, N> serde::Deserialize<'de> for NodeOutcomeValue<T, E, N> {}

/// A node of a graph that is being built. `Output` is the value of the node: the value of the task or the child, the
/// payload of the signal, or `()` for a sleep and a join, which have no value.
pub trait Node: Sealed {
    type Output;
    fn id(&self) -> &str;
}

/// A node that runs a task or a child workflow. `T`: its value; `E`: its declared errors; `N`: the reasons of
/// `NotCompleted` of its kind (`GraphNodeEndReason` for a child graph, which can end `EndJoinNotMet`).
#[derive(Debug)]
pub struct WorkNode<T, E, N = NodeEndReason> {
    id: String,
    types: PhantomData<fn() -> (T, E, N)>,
}

impl<T, E, N> WorkNode<T, E, N> {
    /// A stand-in for the node's value, only for a field of another node's input. The later node must wait for
    /// this node to complete.
    pub fn value(&self) -> NodeValue<T> {
        unimplemented!("API design crate")
    }
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<T, E, N> {
        unimplemented!("API design crate")
    }
}

/// A node that waits for one signal with no reply, or for `until`. If `until` passes first, the node fails
/// (`BuiltInCode::SignalWaitTimedOut`): a node that uses its `value()` ends `NodeSkipped`, and an `ended()` join goes
/// on.
#[derive(Debug)]
pub struct SignalWaitNode<P> {
    id: String,
    payload: PhantomData<fn() -> P>,
}

impl<P> SignalWaitNode<P> {
    /// A stand-in for the signal's payload, only for a field of another node's input.
    pub fn value(&self) -> NodeValue<P> {
        unimplemented!("API design crate")
    }
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<P, crate::definitions::NoError, NodeEndReason> {
        unimplemented!("API design crate")
    }
}

/// A node that waits until a time.
#[derive(Debug)]
pub struct SleepNode {
    id: String,
}

impl SleepNode {
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason> {
        unimplemented!("API design crate")
    }
}

/// A node that holds a join and runs no work. It completes when its join holds.
#[derive(Debug)]
pub struct JoinNode {
    id: String,
}

impl JoinNode {
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason> {
        unimplemented!("API design crate")
    }
}

impl<T, E, N> Sealed for WorkNode<T, E, N> {}
impl<T, E, N> Node for WorkNode<T, E, N> {
    type Output = T;
    fn id(&self) -> &str {
        &self.id
    }
}
impl<P> Sealed for SignalWaitNode<P> {}
impl<P> Node for SignalWaitNode<P> {
    type Output = P;
    fn id(&self) -> &str {
        &self.id
    }
}
impl Sealed for SleepNode {}
impl Node for SleepNode {
    type Output = ();
    fn id(&self) -> &str {
        &self.id
    }
}
impl Sealed for JoinNode {}
impl Node for JoinNode {
    type Output = ();
    fn id(&self) -> &str {
        &self.id
    }
}

/// A node with a value: a task, a child workflow or a signal wait. It can be the output of a graph
/// (`GraphBuilder::end`). A sleep and a join have no value.
pub trait ValueNode: Node {}

impl<T, E, N> ValueNode for WorkNode<T, E, N> {}
impl<P> ValueNode for SignalWaitNode<P> {}

/// A node whose outcome a later node can bind as a field of its input (`outcomes_of`).
pub trait OutcomeNode: Node {
    type Outcome;
    fn outcome(&self) -> Self::Outcome;
}

impl<T, E, N> OutcomeNode for WorkNode<T, E, N> {
    type Outcome = NodeOutcomeValue<T, E, N>;
    fn outcome(&self) -> Self::Outcome {
        unimplemented!("API design crate")
    }
}
impl<P> OutcomeNode for SignalWaitNode<P> {
    type Outcome = NodeOutcomeValue<P, crate::definitions::NoError, NodeEndReason>;
    fn outcome(&self) -> Self::Outcome {
        unimplemented!("API design crate")
    }
}
impl OutcomeNode for SleepNode {
    type Outcome = NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason>;
    fn outcome(&self) -> Self::Outcome {
        unimplemented!("API design crate")
    }
}
impl OutcomeNode for JoinNode {
    type Outcome = NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason>;
    fn outcome(&self) -> Self::Outcome {
        unimplemented!("API design crate")
    }
}

/// A join: the rule of `waits_for` and `completes_when`. Made from [`AllOf`], [`AnyOf`] or [`QuorumOf`]; a join can
/// hold a nested join (at most 16 levels, 16,384 items).
#[derive(Debug)]
pub struct Join {
    members: Vec<String>,
}

/// Holds when every member holds. A member is a node that completed (`completed`) or that ended in any way (`ended`),
/// or a nested join.
#[derive(Debug)]
pub struct AllOf {
    members: Vec<String>,
}

/// Holds when one member holds.
#[derive(Debug)]
pub struct AnyOf {
    members: Vec<String>,
}

/// Holds when at least `min_completed` members hold (1 or more, at most the member count).
#[derive(Debug)]
pub struct QuorumOf {
    min_completed: usize,
    members: Vec<String>,
}

macro_rules! join_member_builders {
    ($name:ident) => {
        impl $name {
            pub fn completed(self, node: &impl Node) -> $name {
                unimplemented!("API design crate")
            }
            pub fn ended(self, node: &impl Node) -> $name {
                unimplemented!("API design crate")
            }
            pub fn all_completed<T, E, N>(self, nodes: &[WorkNode<T, E, N>]) -> $name {
                unimplemented!("API design crate")
            }
            pub fn all_ended<T, E, N>(self, nodes: &[WorkNode<T, E, N>]) -> $name {
                unimplemented!("API design crate")
            }
            /// A nested join as one member.
            pub fn join(self, join: impl Into<Join>) -> $name {
                unimplemented!("API design crate")
            }
        }
        impl From<$name> for Join {
            fn from(join: $name) -> Join {
                unimplemented!("API design crate")
            }
        }
    };
}

join_member_builders!(AllOf);
join_member_builders!(AnyOf);
join_member_builders!(QuorumOf);

impl AllOf {
    pub fn new() -> AllOf {
        unimplemented!("API design crate")
    }
}

impl AnyOf {
    pub fn new() -> AnyOf {
        unimplemented!("API design crate")
    }
}

impl QuorumOf {
    pub fn new(min_completed: usize) -> QuorumOf {
        unimplemented!("API design crate")
    }
}

/// Stand-ins for the outcomes of `nodes`, in order, only for a field of another node's input.
pub fn outcomes_of<N: OutcomeNode>(nodes: &[N]) -> Vec<N::Outcome> {
    unimplemented!("API design crate")
}

/// Stand-ins for the values of `nodes`, in order (the later node waits for every node to complete), only for a field
/// of another node's input.
pub fn values_of<T, E, N>(nodes: &[WorkNode<T, E, N>]) -> Vec<NodeValue<T>> {
    unimplemented!("API design crate")
}

/// The end rule of a graph: its output node and its end join.
#[derive(Debug)]
pub struct GraphEnd<T> {
    output: String,
    value: PhantomData<fn() -> T>,
}

/// The node of a child workflow of the call `S`.
pub type ChildNode<S> = WorkNode<
    <<S as ChildCall>::Run as RunRef>::Output,
    <<S as ChildCall>::Run as RunRef>::Error,
    <<S as ChildCall>::Run as RunRef>::NodeEndReason,
>;

/// Builds the nodes of one graph run from its input (at most 10,000 nodes; node ids unique, 1 to 255 bytes).
#[derive(Debug)]
pub struct GraphBuilder {
    nodes: Vec<String>,
}

impl GraphBuilder {
    pub fn task<In: Value, T: Value, E: PerennialError>(
        &mut self,
        node_id: impl Into<String>,
        call: NodeCall<In, T, E>,
    ) -> WorkNode<T, E> {
        unimplemented!("API design crate")
    }
    /// As `task`, with 1 to 8 end hooks that start when the node ends.
    pub fn task_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &mut self,
        node_id: impl Into<String>,
        call: NodeCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        unimplemented!("API design crate")
    }
    /// A node that runs when `waits_for` holds; a node whose join can no longer hold ends `NodeSkipped`.
    pub fn task_after<In: Value, T: Value, E: PerennialError>(
        &mut self,
        node_id: impl Into<String>,
        call: NodeCall<In, T, E>,
        waits_for: impl Into<Join>,
    ) -> WorkNode<T, E> {
        unimplemented!("API design crate")
    }
    /// As `task_after`, with 1 to 8 end hooks.
    pub fn task_after_with_end_hooks<In: Value, T: Value, E: PerennialError>(
        &mut self,
        node_id: impl Into<String>,
        call: NodeCall<In, T, E>,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        unimplemented!("API design crate")
    }
    /// A node that runs a child workflow (a durable function or a graph).
    pub fn child<S: ChildCall>(&mut self, node_id: impl Into<String>, call: S) -> ChildNode<S> {
        unimplemented!("API design crate")
    }
    /// As `child`, with 1 to 8 end hooks.
    pub fn child_with_end_hooks<S: ChildCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildNode<S> {
        unimplemented!("API design crate")
    }
    pub fn child_after<S: ChildCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        waits_for: impl Into<Join>,
    ) -> ChildNode<S> {
        unimplemented!("API design crate")
    }
    /// As `child_after`, with 1 to 8 end hooks.
    pub fn child_after_with_end_hooks<S: ChildCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildNode<S> {
        unimplemented!("API design crate")
    }
    /// Waits for a signal with no reply (`Signal<P, Infallible>`), or fails `SignalWaitTimedOut` when `until` passes.
    pub fn signal_wait<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: SignalArrival<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
    ) -> SignalWaitNode<P> {
        unimplemented!("API design crate")
    }
    pub fn signal_wait_after<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: SignalArrival<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SignalWaitNode<P> {
        unimplemented!("API design crate")
    }
    /// Waits until `until` (a `Duration` counts from when this node becomes ready; an instant is absolute).
    pub fn sleep(&mut self, node_id: impl Into<String>, until: impl TimeBound) -> SleepNode {
        unimplemented!("API design crate")
    }
    /// As `sleep`, from when `waits_for` holds.
    pub fn sleep_after(
        &mut self,
        node_id: impl Into<String>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SleepNode {
        unimplemented!("API design crate")
    }
    /// Names a reusable join as a node (it runs no work; it completes when `join` holds).
    pub fn join(&mut self, node_id: impl Into<String>, join: impl Into<Join>) -> JoinNode {
        unimplemented!("API design crate")
    }
    /// The node's value is published under `value` when the node completes.
    pub fn publish_as<T, E, N>(&mut self, node: &WorkNode<T, E, N>, value: PublishedValue<T>) {
        unimplemented!("API design crate")
    }
    /// The run completes with `output`'s value when `completes_when` holds; else it ends `EndJoinNotMet`. `output`
    /// is a node with a value: a task, a child workflow or a signal wait.
    pub fn end<N: ValueNode>(
        &mut self,
        output: &N,
        completes_when: impl Into<Join>,
    ) -> GraphEnd<N::Output> {
        unimplemented!("API design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API design crate")
    }
}
