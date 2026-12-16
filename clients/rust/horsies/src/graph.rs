//! The graph builder: nodes, joins, the end rule, and the stand-in values that one node gives to a later node.

use std::convert::Infallible;
use std::marker::PhantomData;

use crate::context::{ChildStepEndHookInput, SignalReceived, StepEndHookInput, WaitMember};
use crate::definitions::{EndHook, HorsiesError, PublishedValue, StartCall, TaskCall, TimeBound, Value};
use crate::outcomes::NodeOutcome;
use crate::reasons::NodeEndReason;
use crate::runs::{Origin, RunRef};
use crate::sealed::Sealed;

/// A value of an earlier node in the input of a later node. The builder puts a stand-in here, and horsies puts the
/// real value here before the later node runs. A stand-in is only for a field of a node input; any other use is a
/// defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
// v10 decision (lead 2026-12-16, (1)): the Rust form of a node value is `NodeValue<T>`.
#[derive(Debug, Clone)]
pub struct NodeValue<T> {
    node: String,
    value: PhantomData<fn() -> T>,
}

impl<T> NodeValue<T> {
    /// The real value, in the body of the later node.
    pub fn into_inner(self) -> T {
        unimplemented!("API v10 design crate")
    }
}

impl<T: serde::Serialize> serde::Serialize for NodeValue<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for NodeValue<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}

/// A node of a graph that is being built.
pub trait Node: Sealed {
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
        unimplemented!("API v10 design crate")
    }
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeValue<NodeOutcome<T, E, N>> {
        unimplemented!("API v10 design crate")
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
        unimplemented!("API v10 design crate")
    }
}

/// A node that waits until a time.
#[derive(Debug)]
pub struct SleepNode {
    id: String,
}

/// A node that holds a join and runs no work. It completes when its join holds.
#[derive(Debug)]
pub struct JoinNode {
    id: String,
}

impl<T, E, N> Sealed for WorkNode<T, E, N> {}
impl<T, E, N> Node for WorkNode<T, E, N> {
    fn id(&self) -> &str {
        &self.id
    }
}
impl<P> Sealed for SignalWaitNode<P> {}
impl<P> Node for SignalWaitNode<P> {
    fn id(&self) -> &str {
        &self.id
    }
}
impl Sealed for SleepNode {}
impl Node for SleepNode {
    fn id(&self) -> &str {
        &self.id
    }
}
impl Sealed for JoinNode {}
impl Node for JoinNode {
    fn id(&self) -> &str {
        &self.id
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
                unimplemented!("API v10 design crate")
            }
            pub fn ended(self, node: &impl Node) -> $name {
                unimplemented!("API v10 design crate")
            }
            pub fn all_completed<T, E, N>(self, nodes: &[WorkNode<T, E, N>]) -> $name {
                unimplemented!("API v10 design crate")
            }
            pub fn all_ended<T, E, N>(self, nodes: &[WorkNode<T, E, N>]) -> $name {
                unimplemented!("API v10 design crate")
            }
            /// A nested join as one member.
            pub fn join(self, join: impl Into<Join>) -> $name {
                unimplemented!("API v10 design crate")
            }
        }
        impl From<$name> for Join {
            fn from(join: $name) -> Join {
                unimplemented!("API v10 design crate")
            }
        }
    };
}

join_member_builders!(AllOf);
join_member_builders!(AnyOf);
join_member_builders!(QuorumOf);

impl AllOf {
    pub fn new() -> AllOf {
        unimplemented!("API v10 design crate")
    }
}

impl AnyOf {
    pub fn new() -> AnyOf {
        unimplemented!("API v10 design crate")
    }
}

impl QuorumOf {
    pub fn new(min_completed: usize) -> QuorumOf {
        unimplemented!("API v10 design crate")
    }
}

/// Stand-ins for the outcomes of `nodes`, in order, only for a field of another node's input.
pub fn outcomes_of<T, E, N>(nodes: &[WorkNode<T, E, N>]) -> Vec<NodeValue<NodeOutcome<T, E, N>>> {
    unimplemented!("API v10 design crate")
}

/// Stand-ins for the values of `nodes`, in order (the later node waits for every node to complete), only for a field
/// of another node's input.
pub fn values_of<T, E, N>(nodes: &[WorkNode<T, E, N>]) -> Vec<NodeValue<T>> {
    unimplemented!("API v10 design crate")
}

/// The end rule of a graph: its output node and its end join.
#[derive(Debug)]
pub struct GraphEnd<T> {
    output: String,
    value: PhantomData<fn() -> T>,
}

/// The node of a child workflow of the call `S`.
pub type ChildNode<S> = WorkNode<
    <<S as StartCall>::Run as RunRef>::Output,
    <<S as StartCall>::Run as RunRef>::Error,
    <<S as StartCall>::Run as RunRef>::NodeEndReason,
>;

/// Builds the nodes of one graph run from its input (at most 10,000 nodes; node ids unique, 1 to 255 bytes).
#[derive(Debug)]
pub struct GraphBuilder {
    nodes: Vec<String>,
}

impl GraphBuilder {
    pub fn task<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
    ) -> WorkNode<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// As `task`, with 1 to 8 end hooks that start when the node ends.
    pub fn task_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// A node that runs when `waits_for` holds; a node whose join can no longer hold ends `NodeSkipped`.
    pub fn task_after<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
    ) -> WorkNode<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// As `task_after`, with 1 to 8 end hooks.
    pub fn task_after_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        unimplemented!("API v10 design crate")
    }
    /// A node that runs a child workflow (a durable function or a graph).
    pub fn child<S: StartCall>(&mut self, node_id: impl Into<String>, call: S) -> ChildNode<S> {
        unimplemented!("API v10 design crate")
    }
    /// As `child`, with 1 to 8 end hooks.
    pub fn child_with_end_hooks<S: StartCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildNode<S> {
        unimplemented!("API v10 design crate")
    }
    pub fn child_after<S: StartCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        waits_for: impl Into<Join>,
    ) -> ChildNode<S> {
        unimplemented!("API v10 design crate")
    }
    /// As `child_after`, with 1 to 8 end hooks.
    pub fn child_after_with_end_hooks<S: StartCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildNode<S> {
        unimplemented!("API v10 design crate")
    }
    /// Waits for a signal with no reply (`Signal<P, Infallible>`), or fails `SignalWaitTimedOut` when `until` passes.
    pub fn signal_wait<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: WaitMember<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
    ) -> SignalWaitNode<P> {
        unimplemented!("API v10 design crate")
    }
    pub fn signal_wait_after<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: WaitMember<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SignalWaitNode<P> {
        unimplemented!("API v10 design crate")
    }
    /// Waits until `until` (a `Duration` counts from when this node becomes ready; an instant is absolute).
    pub fn sleep(&mut self, node_id: impl Into<String>, until: impl TimeBound) -> SleepNode {
        unimplemented!("API v10 design crate")
    }
    /// As `sleep`, from when `waits_for` holds.
    pub fn sleep_after(
        &mut self,
        node_id: impl Into<String>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SleepNode {
        unimplemented!("API v10 design crate")
    }
    /// Names a reusable join as a node (it runs no work; it completes when `join` holds).
    pub fn join(&mut self, node_id: impl Into<String>, join: impl Into<Join>) -> JoinNode {
        unimplemented!("API v10 design crate")
    }
    /// The node's value is published under `value` when the node completes.
    pub fn publish_as<T, E, N>(&mut self, node: &WorkNode<T, E, N>, value: PublishedValue<T>) {
        unimplemented!("API v10 design crate")
    }
    /// The run completes with `output`'s value when `completes_when` holds; else it ends `EndJoinNotMet`.
    pub fn end<T, E, N>(&mut self, output: &WorkNode<T, E, N>, completes_when: impl Into<Join>) -> GraphEnd<T> {
        unimplemented!("API v10 design crate")
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        unimplemented!("API v10 design crate")
    }
    /// The top-level origin of this run's lineage.
    pub fn root_origin(&self) -> &Origin {
        unimplemented!("API v10 design crate")
    }
}
