//! The graph builder: nodes, joins, the end rule, and the stand-in values that one node gives to a later node.

use std::convert::Infallible;
use std::marker::PhantomData;

use crate::code_sets::*;
use crate::context::{ChildStepEndHookInput, SignalArrival, SignalReceived, StepEndHookInput};
use crate::definitions::{
    EndHook, HorsiesError, PublishedValue, StartCall, TaskCall, TimeBound, Value,
};
use crate::error_codec::{OUTCOME_PLACEHOLDER_KEY, OutcomePlaceholderMarker, PlaceholderOf};
use crate::graph_build::{GraphBuilderInner, JoinData, JoinRuleData};
use crate::outcomes::{NodeNotEnded, NodeOutcome, StepError};
use crate::runs::{Origin, RunRef};
use crate::sealed::Sealed;

/// The subject of the defect of [`NodeValue::into_inner`] on a stand-in.
const NODE_VALUE_READ: &str = "NodeValue::into_inner";

/// The subject of the defect of [`NodeOutcomeValue::into_inner`] on a stand-in.
const NODE_OUTCOME_READ: &str = "NodeOutcomeValue::into_inner";

/// The subjects of the defects of a read of a stand-in. `check` gives such a builder the code
/// `NODE_VALUE_USED_OUTSIDE_INPUT`.
pub(crate) const STAND_IN_READS: [&str; 2] = [NODE_VALUE_READ, NODE_OUTCOME_READ];

/// A value of an earlier node in the input of a later node. The builder puts a stand-in here, and horsies puts the
/// real value here before the later node runs. A stand-in is only for a field of a node input; any other use is a
/// defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
// The Rust form of a node value is `NodeValue<T>`.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeValue<T> {
    form: NodeValueForm<T>,
}

/// A node value is a stand-in while the graph is built, and the real value in the body of the later node.
#[derive(Debug, Clone, PartialEq)]
enum NodeValueForm<T> {
    StandIn {
        builder_id: u64,
        step_seq: i32,
        of: PlaceholderOf,
    },
    Real(T),
}

impl<T> NodeValue<T> {
    fn stand_in(builder_id: u64, step_seq: i32, of: PlaceholderOf) -> NodeValue<T> {
        NodeValue {
            form: NodeValueForm::StandIn {
                builder_id,
                step_seq,
                of,
            },
        }
    }

    /// A node value that holds the real value `value`: for the check input of a graph whose input has a node value, and
    /// for a test that calls a body with such an input. In a builder, [`WorkNode::value`] stands for the output of a node.
    pub fn of(value: T) -> NodeValue<T> {
        NodeValue {
            form: NodeValueForm::Real(value),
        }
    }

    /// The real value, in the body of the later node. A stand-in has no value: using it outside a node input is a
    /// defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
    pub fn into_inner(self) -> T {
        match self.form {
            NodeValueForm::Real(value) => value,
            NodeValueForm::StandIn { .. } => crate::link::defect(
                NODE_VALUE_READ.to_owned(),
                "NODE_VALUE_USED_OUTSIDE_INPUT: a stand-in of a node value has no value; it is only for a field of a node input"
                    .to_owned(),
            ),
        }
    }
}

/// A stand-in writes the marker that the graph build reads back; a real value writes as its own type.
impl<T: serde::Serialize> serde::Serialize for NodeValue<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.form {
            NodeValueForm::Real(value) => value.serialize(serializer),
            NodeValueForm::StandIn {
                builder_id,
                step_seq,
                of,
            } => {
                let marker = OutcomePlaceholderMarker {
                    builder_id: *builder_id,
                    step_seq: *step_seq,
                    of: *of,
                };
                serde_json::json!({ OUTCOME_PLACEHOLDER_KEY: marker }).serialize(serializer)
            }
        }
    }
}

/// The value that horsies put in the input before the node ran: the value itself, read as `T`. A node value never
/// reads an outcome: the outcome of a node has its own type, [`NodeOutcomeValue`], so the form comes from the type and
/// no decoder guesses it.
impl<'de, T: serde::de::DeserializeOwned> serde::Deserialize<'de> for NodeValue<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = T::deserialize(deserializer)?;
        Ok(NodeValue {
            form: NodeValueForm::Real(value),
        })
    }
}

/// The outcome of an earlier node in the input of a later node (`WorkNode::outcome`, `outcomes_of`). The builder puts a
/// stand-in here, and horsies puts the core's outcome JSON here before the later node runs
/// (`{"kind": "ok" | "err" | "not_ended" | "cancelled" | "skipped" | "released", ...}`). It is a type of its own,
/// not `NodeValue<NodeOutcome<..>>`: a decoder that tries one form and then the other guesses.
// The form of a node value comes from the type. Stub change: `WorkNode::outcome`
// and `outcomes_of` answer `NodeOutcomeValue<T, E, N>` in place of `NodeValue<NodeOutcome<T, E, N>>`.
#[derive(Debug, Clone, PartialEq)]
pub struct NodeOutcomeValue<T, E, N = NodeEndReason> {
    form: NodeOutcomeValueForm<T, E, N>,
}

#[derive(Debug, Clone, PartialEq)]
enum NodeOutcomeValueForm<T, E, N> {
    StandIn {
        builder_id: u64,
        step_seq: i32,
        of: PlaceholderOf,
    },
    Real(NodeOutcome<T, E, N>),
}

impl<T, E, N> NodeOutcomeValue<T, E, N> {
    fn stand_in(builder_id: u64, step_seq: i32) -> NodeOutcomeValue<T, E, N> {
        NodeOutcomeValue {
            form: NodeOutcomeValueForm::StandIn {
                builder_id,
                step_seq,
                of: PlaceholderOf::Outcome,
            },
        }
    }

    /// The real outcome, in the body of the later node. A stand-in has no outcome: using it outside a node input is a
    /// defect (`NODE_VALUE_USED_OUTSIDE_INPUT`).
    pub fn into_inner(self) -> NodeOutcome<T, E, N> {
        match self.form {
            NodeOutcomeValueForm::Real(outcome) => outcome,
            NodeOutcomeValueForm::StandIn { .. } => crate::link::defect(
                NODE_OUTCOME_READ.to_owned(),
                "NODE_VALUE_USED_OUTSIDE_INPUT: a stand-in of a node outcome has no outcome; it is only for a field of a node input"
                    .to_owned(),
            ),
        }
    }
}

/// A stand-in writes the marker that the graph build reads back; a real outcome writes as the core's outcome JSON.
impl<T: serde::Serialize, E: Send + Sync + 'static, N: crate::error_codec::EndReasonWire>
    serde::Serialize for NodeOutcomeValue<T, E, N>
{
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.form {
            NodeOutcomeValueForm::Real(NodeOutcome::Completed(value)) => {
                #[derive(serde::Serialize)]
                struct OkWire<'a, V: serde::Serialize> {
                    kind: &'static str,
                    value: &'a V,
                }
                OkWire { kind: "ok", value }.serialize(serializer)
            }
            NodeOutcomeValueForm::Real(NodeOutcome::Failed(error)) => {
                crate::error_codec::serialize_failed_error(error, serializer)
            }
            NodeOutcomeValueForm::Real(NodeOutcome::NotCompleted(not_completed)) => {
                crate::error_codec::serialize_end(&not_completed.reason, serializer)
            }
            NodeOutcomeValueForm::Real(NodeOutcome::NodeNotEnded(not_ended)) => {
                #[derive(serde::Serialize)]
                struct NotEndedWire<'a> {
                    kind: &'static str,
                    node_id: &'a str,
                }
                NotEndedWire {
                    kind: "not_ended",
                    node_id: &not_ended.node,
                }
                .serialize(serializer)
            }
            NodeOutcomeValueForm::StandIn {
                builder_id,
                step_seq,
                of,
            } => {
                let marker = OutcomePlaceholderMarker {
                    builder_id: *builder_id,
                    step_seq: *step_seq,
                    of: *of,
                };
                serde_json::json!({ OUTCOME_PLACEHOLDER_KEY: marker }).serialize(serializer)
            }
        }
    }
}

/// Reads the core's outcome JSON from the raw text, so wide integers keep their digits. A `kind` that the core does
/// not write is refused.
impl<
    'de,
    T: serde::de::DeserializeOwned,
    E: Send + Sync + 'static,
    N: crate::error_codec::EndReasonWire,
> serde::Deserialize<'de> for NodeOutcomeValue<T, E, N>
{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        #[derive(serde::Deserialize)]
        struct OutcomeHeader {
            #[serde(default)]
            kind: Option<String>,
            #[serde(default, deserialize_with = "crate::json_values::present")]
            value: Option<Box<serde_json::value::RawValue>>,
            #[serde(default)]
            node_id: Option<String>,
        }
        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        let header: OutcomeHeader = serde_json::from_str(raw.get()).map_err(D::Error::custom)?;
        let outcome = match header.kind.as_deref() {
            Some("ok") => {
                let value = header
                    .value
                    .ok_or_else(|| D::Error::custom("an `ok` outcome has no `value`"))?;
                NodeOutcome::Completed(
                    crate::json_values::value_of_json::<T>(value.get().as_bytes())
                        .map_err(D::Error::custom)?,
                )
            }
            Some("not_ended") => {
                let node = header
                    .node_id
                    .ok_or_else(|| D::Error::custom("a `not_ended` outcome has no `node_id`"))?;
                NodeOutcome::NodeNotEnded(NodeNotEnded { node })
            }
            Some("err" | "cancelled" | "skipped" | "released") => {
                match serde_json::from_str::<StepError<E, N>>(raw.get())
                    .map_err(D::Error::custom)?
                {
                    StepError::Failed(error) => NodeOutcome::Failed(error),
                    StepError::NotCompleted(not_completed) => {
                        NodeOutcome::NotCompleted(not_completed)
                    }
                }
            }
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "the node outcome has the unknown kind `{other}`"
                )));
            }
            None => return Err(D::Error::custom("the node outcome has no `kind`")),
        };
        Ok(NodeOutcomeValue {
            form: NodeOutcomeValueForm::Real(outcome),
        })
    }
}

/// A node of a graph that is being built. `Output` is the value of the node: the value of the task or the child, the
/// payload of the signal, or `()` for a sleep and a join, which have no value.
pub trait Node: Sealed + crate::sealed::NodeRef {
    type Output;
    fn id(&self) -> &str;
}

/// A node that runs a task or a child workflow. `T`: its value; `E`: its declared errors; `N`: the reasons of
/// `NotCompleted` of its kind (`GraphNodeEndReason` for a child graph, which can end `EndJoinNotMet`).
#[derive(Debug)]
pub struct WorkNode<T, E, N = NodeEndReason> {
    builder_id: u64,
    step_seq: i32,
    id: String,
    types: PhantomData<fn() -> (T, E, N)>,
}

impl<T, E, N> WorkNode<T, E, N> {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> WorkNode<T, E, N> {
        WorkNode {
            builder_id,
            step_seq,
            id,
            types: PhantomData,
        }
    }

    /// A stand-in for the node's value, only for a field of another node's input. The later node must wait for
    /// this node to complete.
    pub fn value(&self) -> NodeValue<T> {
        NodeValue::stand_in(self.builder_id, self.step_seq, PlaceholderOf::Value)
    }
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<T, E, N> {
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
    }
}

/// A node that waits for one signal with no reply, or for `until`. If `until` passes first, the node fails
/// (`BuiltInCode::SignalWaitTimedOut`): a node that uses its `value()` ends `NodeSkipped`, and an `ended()` join goes
/// on.
#[derive(Debug)]
pub struct SignalWaitNode<P> {
    builder_id: u64,
    step_seq: i32,
    id: String,
    payload: PhantomData<fn() -> P>,
}

impl<P> SignalWaitNode<P> {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> SignalWaitNode<P> {
        SignalWaitNode {
            builder_id,
            step_seq,
            id,
            payload: PhantomData,
        }
    }

    /// A stand-in for the signal's payload, only for a field of another node's input.
    pub fn value(&self) -> NodeValue<P> {
        NodeValue::stand_in(self.builder_id, self.step_seq, PlaceholderOf::Value)
    }
    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<P, crate::definitions::NoError, NodeEndReason> {
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
    }
}

/// A node that waits until a time.
#[derive(Debug)]
pub struct SleepNode {
    builder_id: u64,
    step_seq: i32,
    id: String,
}

impl SleepNode {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> SleepNode {
        SleepNode {
            builder_id,
            step_seq,
            id,
        }
    }

    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason> {
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
    }
}

/// A node that holds a join and runs no work. It completes when its join holds.
#[derive(Debug)]
pub struct JoinNode {
    builder_id: u64,
    step_seq: i32,
    id: String,
}

impl JoinNode {
    pub(crate) fn new(builder_id: u64, step_seq: i32, id: String) -> JoinNode {
        JoinNode {
            builder_id,
            step_seq,
            id,
        }
    }

    /// A stand-in for the node's outcome, only for a field of another node's input.
    pub fn outcome(&self) -> NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason> {
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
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
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
    }
}
impl<P> OutcomeNode for SignalWaitNode<P> {
    type Outcome = NodeOutcomeValue<P, crate::definitions::NoError, NodeEndReason>;
    fn outcome(&self) -> Self::Outcome {
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
    }
}
impl OutcomeNode for SleepNode {
    type Outcome = NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason>;
    fn outcome(&self) -> Self::Outcome {
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
    }
}
impl OutcomeNode for JoinNode {
    type Outcome = NodeOutcomeValue<(), crate::definitions::NoError, NodeEndReason>;
    fn outcome(&self) -> Self::Outcome {
        NodeOutcomeValue::stand_in(self.builder_id, self.step_seq)
    }
}

macro_rules! node_ref {
    ($name:ident < $($param:ident),* >) => {
        impl<$($param),*> crate::sealed::NodeRef for $name<$($param),*> {
            fn node_ref(&self) -> (u64, i32) {
                (self.builder_id, self.step_seq)
            }
        }
    };
    ($name:ident) => {
        impl crate::sealed::NodeRef for $name {
            fn node_ref(&self) -> (u64, i32) {
                (self.builder_id, self.step_seq)
            }
        }
    };
}

node_ref!(WorkNode<T, E, N>);
node_ref!(SignalWaitNode<P>);
node_ref!(SleepNode);
node_ref!(JoinNode);

/// A join: the rule of `waits_for` and `completes_when`. Made from [`AllOf`], [`AnyOf`] or [`QuorumOf`]; a join can
/// hold a nested join (at most 16 levels, 16,384 items).
#[derive(Debug)]
pub struct Join {
    data: JoinData,
}

impl Join {
    pub(crate) fn into_data(self) -> JoinData {
        self.data
    }
}

/// Holds when every member holds. A member is a node that completed (`completed`) or that ended in any way (`ended`),
/// or a nested join.
#[derive(Debug)]
pub struct AllOf {
    data: JoinData,
}

/// Holds when one member holds.
#[derive(Debug)]
pub struct AnyOf {
    data: JoinData,
}

/// Holds when at least `min_completed` members hold (1 or more, at most the member count).
#[derive(Debug)]
pub struct QuorumOf {
    data: JoinData,
}

macro_rules! join_member_builders {
    ($name:ident) => {
        impl $name {
            pub fn completed(mut self, node: &impl Node) -> $name {
                self.data
                    .push_node(crate::sealed::NodeRef::node_ref(node), false);
                self
            }
            pub fn ended(mut self, node: &impl Node) -> $name {
                self.data
                    .push_node(crate::sealed::NodeRef::node_ref(node), true);
                self
            }
            pub fn all_completed<T, E, N>(mut self, nodes: &[WorkNode<T, E, N>]) -> $name {
                for node in nodes {
                    self.data.push_node((node.builder_id, node.step_seq), false);
                }
                self
            }
            pub fn all_ended<T, E, N>(mut self, nodes: &[WorkNode<T, E, N>]) -> $name {
                for node in nodes {
                    self.data.push_node((node.builder_id, node.step_seq), true);
                }
                self
            }
            /// A nested join as one member.
            pub fn join(mut self, join: impl Into<Join>) -> $name {
                self.data.push_nested(join.into().into_data());
                self
            }
        }
        impl From<$name> for Join {
            fn from(join: $name) -> Join {
                Join { data: join.data }
            }
        }
    };
}

join_member_builders!(AllOf);
join_member_builders!(AnyOf);
join_member_builders!(QuorumOf);

impl AllOf {
    pub fn new() -> AllOf {
        AllOf {
            data: JoinData::new(JoinRuleData::AllOf),
        }
    }
}

impl AnyOf {
    pub fn new() -> AnyOf {
        AnyOf {
            data: JoinData::new(JoinRuleData::AnyOf),
        }
    }
}

impl QuorumOf {
    pub fn new(min_completed: usize) -> QuorumOf {
        QuorumOf {
            data: JoinData::new(JoinRuleData::QuorumOf(min_completed)),
        }
    }
}

/// Stand-ins for the outcomes of `nodes`, in order, only for a field of another node's input.
pub fn outcomes_of<N: OutcomeNode>(nodes: &[N]) -> Vec<N::Outcome> {
    nodes.iter().map(OutcomeNode::outcome).collect()
}

/// Stand-ins for the values of `nodes`, in order (the later node waits for every node to complete), only for a field
/// of another node's input.
pub fn values_of<T, E, N>(nodes: &[WorkNode<T, E, N>]) -> Vec<NodeValue<T>> {
    nodes.iter().map(WorkNode::value).collect()
}

/// The end rule of a graph: its output node and its end join.
#[derive(Debug)]
pub struct GraphEnd<T> {
    builder_id: u64,
    output_step_seq: i32,
    value: PhantomData<fn() -> T>,
}

impl<T> GraphEnd<T> {
    pub(crate) fn new(builder_id: u64, output_step_seq: i32) -> GraphEnd<T> {
        GraphEnd {
            builder_id,
            output_step_seq,
            value: PhantomData,
        }
    }

    pub(crate) fn builder_id(&self) -> u64 {
        self.builder_id
    }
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
    pub(crate) inner: GraphBuilderInner,
}

impl GraphBuilder {
    pub(crate) fn new(
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        origin: Origin,
        root_origin: Origin,
    ) -> GraphBuilder {
        GraphBuilder {
            inner: GraphBuilderInner::new(specs, origin, root_origin),
        }
    }

    /// The graph of the nodes and the end rule that the build made, or why the build is refused.
    pub(crate) fn finish<T>(
        &mut self,
        end: &GraphEnd<T>,
    ) -> Result<crate::graph_build::BuiltGraph, crate::graph_build::BuildStopped> {
        self.inner.finish(end)
    }
}

impl GraphBuilder {
    #[track_caller]
    pub fn task<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
    ) -> WorkNode<T, E> {
        self.inner
            .add_task(node_id.into(), &call, None, Vec::<EndHook<()>>::new())
    }
    /// As `task`, with 1 to 8 end hooks that start when the node ends.
    #[track_caller]
    pub fn task_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        self.inner.add_task(node_id.into(), &call, None, hooks)
    }
    /// A node that runs when `waits_for` holds; a node whose join can no longer hold ends `NodeSkipped`.
    #[track_caller]
    pub fn task_after<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
    ) -> WorkNode<T, E> {
        self.inner.add_task(
            node_id.into(),
            &call,
            Some(waits_for.into()),
            Vec::<EndHook<()>>::new(),
        )
    }
    /// As `task_after`, with 1 to 8 end hooks.
    #[track_caller]
    pub fn task_after_with_end_hooks<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: impl Into<String>,
        call: TaskCall<In, T, E>,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        self.inner
            .add_task(node_id.into(), &call, Some(waits_for.into()), hooks)
    }
    /// A node that runs a child workflow (a durable function or a graph).
    #[track_caller]
    pub fn child<S: StartCall>(&mut self, node_id: impl Into<String>, call: S) -> ChildNode<S> {
        self.inner
            .add_child(node_id.into(), &call, None, Vec::<EndHook<()>>::new())
    }
    /// As `child`, with 1 to 8 end hooks.
    #[track_caller]
    pub fn child_with_end_hooks<S: StartCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildNode<S> {
        self.inner.add_child(node_id.into(), &call, None, hooks)
    }
    #[track_caller]
    pub fn child_after<S: StartCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        waits_for: impl Into<Join>,
    ) -> ChildNode<S> {
        self.inner.add_child(
            node_id.into(),
            &call,
            Some(waits_for.into()),
            Vec::<EndHook<()>>::new(),
        )
    }
    /// As `child_after`, with 1 to 8 end hooks.
    #[track_caller]
    pub fn child_after_with_end_hooks<S: StartCall>(
        &mut self,
        node_id: impl Into<String>,
        call: S,
        waits_for: impl Into<Join>,
        hooks: impl IntoIterator<Item = EndHook<ChildStepEndHookInput<S>>>,
    ) -> ChildNode<S> {
        self.inner
            .add_child(node_id.into(), &call, Some(waits_for.into()), hooks)
    }
    /// Waits for a signal with no reply (`Signal<P, Infallible>`), or fails `SignalWaitTimedOut` when `until` passes.
    #[track_caller]
    pub fn signal_wait<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: SignalArrival<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
    ) -> SignalWaitNode<P> {
        self.inner
            .add_signal_wait(node_id.into(), arrival, &until, None)
    }
    #[track_caller]
    pub fn signal_wait_after<P>(
        &mut self,
        node_id: impl Into<String>,
        arrival: SignalArrival<SignalReceived<P, Infallible>>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SignalWaitNode<P> {
        self.inner
            .add_signal_wait(node_id.into(), arrival, &until, Some(waits_for.into()))
    }
    /// Waits until `until` (a `Duration` counts from when this node becomes ready; an instant is absolute).
    #[track_caller]
    pub fn sleep(&mut self, node_id: impl Into<String>, until: impl TimeBound) -> SleepNode {
        self.inner.add_sleep(node_id.into(), &until, None)
    }
    /// As `sleep`, from when `waits_for` holds.
    #[track_caller]
    pub fn sleep_after(
        &mut self,
        node_id: impl Into<String>,
        until: impl TimeBound,
        waits_for: impl Into<Join>,
    ) -> SleepNode {
        self.inner
            .add_sleep(node_id.into(), &until, Some(waits_for.into()))
    }
    /// Names a reusable join as a node (it runs no work; it completes when `join` holds).
    #[track_caller]
    pub fn join(&mut self, node_id: impl Into<String>, join: impl Into<Join>) -> JoinNode {
        self.inner.add_join(node_id.into(), join.into())
    }
    /// The node's value is published under `value` when the node completes.
    #[track_caller]
    pub fn publish_as<T, E, N>(&mut self, node: &WorkNode<T, E, N>, value: PublishedValue<T>) {
        self.inner.set_publish_as(
            node.builder_id,
            node.step_seq,
            node.id.as_str(),
            value.name(),
        );
    }
    /// The run completes with `output`'s value when `completes_when` holds; else it ends `EndJoinNotMet`. `output`
    /// is a node with a value: a task, a child workflow or a signal wait.
    #[track_caller]
    pub fn end<N: ValueNode>(
        &mut self,
        output: &N,
        completes_when: impl Into<Join>,
    ) -> GraphEnd<N::Output> {
        let (builder_id, step_seq) = crate::sealed::NodeRef::node_ref(output);
        self.inner
            .set_end(builder_id, step_seq, completes_when.into())
    }
    /// What made this run.
    pub fn origin(&self) -> &Origin {
        &self.inner.origin
    }
    /// The origin of the root run of this run's tree (a rerun starts a new tree).
    pub fn root_origin(&self) -> &Origin {
        &self.inner.root_origin
    }
}

#[cfg(test)]
mod node_value_tests {
    use super::*;
    use crate::code_sets::NodeEndReason;
    use crate::error_codec::register_error;

    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[serde(tag = "code", content = "data")]
    enum Declined {
        #[serde(rename = "CARD_DECLINED")]
        CardDeclined { reason: String },
    }

    impl HorsiesError for Declined {
        const CODES: &'static [&'static str] = &["CARD_DECLINED"];
        fn code(&self) -> &'static str {
            "CARD_DECLINED"
        }
    }

    type Outcome = NodeOutcomeValue<u32, Declined>;

    fn read(text: &str) -> Result<Outcome, serde_json::Error> {
        serde_json::from_str::<Outcome>(text)
    }

    #[test]
    fn a_node_value_of_an_outcome_reads_a_completed_outcome_of_the_core() {
        register_error::<Declined>();
        let outcome = read(r#"{"kind":"ok","value":7}"#)
            .expect("reads")
            .into_inner();
        match outcome {
            NodeOutcome::Completed(value) => assert_eq!(value, 7),
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_completed_outcome_keeps_the_value_null() {
        let sleep =
            serde_json::from_str::<NodeOutcomeValue<(), Declined>>(r#"{"kind":"ok","value":null}"#)
                .expect("the outcome of a node with no value reads")
                .into_inner();
        assert!(matches!(sleep, NodeOutcome::Completed(())), "{sleep:?}");
        let nothing = serde_json::from_str::<NodeOutcomeValue<Option<u32>, Declined>>(
            r#"{"kind":"ok","value":null}"#,
        )
        .expect("the outcome of an optional value reads")
        .into_inner();
        assert!(
            matches!(nothing, NodeOutcome::Completed(None)),
            "{nothing:?}"
        );
        let absent = read(r#"{"kind":"ok"}"#).expect_err("the value is required");
        assert!(absent.to_string().contains("no `value`"), "{absent}");
    }

    #[test]
    fn a_node_value_of_an_outcome_reads_wide_integers_from_raw_bytes() {
        register_error::<Declined>();
        let max = r#"{"kind":"ok","value":340282366920938463463374607431768211455}"#;
        let outcome = serde_json::from_str::<NodeOutcomeValue<u128, Declined>>(max)
            .expect("reads")
            .into_inner();
        match outcome {
            NodeOutcome::Completed(value) => assert_eq!(value, u128::MAX),
            other => panic!("another outcome: {other:?}"),
        }
        let wide = NodeOutcomeValue::<u128, Declined> {
            form: NodeOutcomeValueForm::Real(NodeOutcome::Completed(u128::MAX)),
        };
        assert_eq!(serde_json::to_string(&wide).expect("writes"), max);
        let below = r#"{"kind":"ok","value":-9223372036854775809}"#;
        let outcome = serde_json::from_str::<NodeOutcomeValue<i128, Declined>>(below)
            .expect("reads")
            .into_inner();
        match outcome {
            NodeOutcome::Completed(value) => assert_eq!(value, -9223372036854775809i128),
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_node_value_of_an_outcome_reads_a_declared_error_of_the_core() {
        register_error::<Declined>();
        let error = Declined::CardDeclined {
            reason: "no funds".into(),
        };
        let text = serde_json::json!({
            "kind": "err", "code": "CARD_DECLINED", "message": "no", "data": serde_json::to_value(&error).expect("writes"),
        })
        .to_string();
        match read(&text).expect("reads").into_inner() {
            NodeOutcome::Failed(found) => assert_eq!(found, error),
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_node_value_of_an_outcome_reads_a_skipped_node_of_the_core() {
        register_error::<Declined>();
        match read(r#"{"kind":"skipped","node_id":"fetch"}"#)
            .expect("reads")
            .into_inner()
        {
            NodeOutcome::NotCompleted(not_completed) => {
                assert!(
                    matches!(not_completed.reason, NodeEndReason::NodeSkipped(_)),
                    "{not_completed:?}"
                );
            }
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_node_value_of_an_outcome_reads_a_node_that_has_not_ended_and_names_it() {
        register_error::<Declined>();
        let outcome = read(r#"{"kind":"not_ended","node_id":"held"}"#)
            .expect("reads")
            .into_inner();
        match outcome {
            NodeOutcome::NodeNotEnded(not_ended) => assert_eq!(not_ended.node, "held"),
            other => panic!("another outcome: {other:?}"),
        }
        let refused = read(r#"{"kind":"not_ended"}"#).expect_err("the node id is required");
        assert!(refused.to_string().contains("node_id"), "{refused}");
    }

    #[test]
    fn a_not_ended_outcome_writes_with_the_node_id() {
        register_error::<Declined>();
        let outcome = NodeOutcomeValue::<u32, Declined> {
            form: NodeOutcomeValueForm::Real(NodeOutcome::NodeNotEnded(NodeNotEnded {
                node: "held".to_owned(),
            })),
        };
        let written = serde_json::to_string(&outcome).expect("writes");
        assert_eq!(written, r#"{"kind":"not_ended","node_id":"held"}"#);
        match read(&written).expect("reads").into_inner() {
            NodeOutcome::NodeNotEnded(not_ended) => assert_eq!(not_ended.node, "held"),
            other => panic!("another outcome: {other:?}"),
        }
    }

    #[test]
    fn a_node_value_of_a_value_keeps_a_value_that_looks_like_an_outcome() {
        #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
        struct Event {
            kind: String,
            value: u32,
        }
        let read = serde_json::from_str::<NodeValue<Event>>(r#"{"kind":"ok","value":3}"#)
            .expect("reads")
            .into_inner();
        assert_eq!(
            read,
            Event {
                kind: "ok".to_owned(),
                value: 3
            }
        );
    }

    #[test]
    fn a_node_value_of_an_outcome_refuses_an_object_that_is_no_outcome() {
        register_error::<Declined>();
        let refused = read(r#"{"kind":"unknown"}"#).expect_err("refused");
        assert!(refused.to_string().contains("unknown kind"), "{refused}");
        let refused = read(r#"{"Ok":7}"#).expect_err("the serde form of Result is no outcome");
        assert!(refused.to_string().contains("no `kind`"), "{refused}");
    }

    #[test]
    fn a_node_value_made_of_a_value_holds_it_and_writes_and_reads_as_the_type_of_the_value() {
        let made = NodeValue::of(7_u32);
        assert_eq!(made.clone().into_inner(), 7);
        let written = serde_json::to_string(&made).expect("writes");
        assert_eq!(
            written, "7",
            "the value writes as its own type, not as a stand-in"
        );
        let read = serde_json::from_str::<NodeValue<u32>>(&written).expect("reads");
        assert_eq!(read, made);
    }

    #[test]
    fn a_node_value_of_a_value_never_reads_an_outcome_form() {
        // A value that does not read as `T` is refused; it is not read again in another form.
        let refused = serde_json::from_str::<NodeValue<u32>>(r#"{"kind":"ok","value":7}"#)
            .expect_err("refused");
        assert!(!refused.to_string().is_empty());
    }

    #[test]
    fn a_real_outcome_writes_and_reads_back_as_the_same_outcome() {
        register_error::<Declined>();
        let error = Declined::CardDeclined {
            reason: "no funds".into(),
        };
        let written = serde_json::to_string(&Outcome {
            form: NodeOutcomeValueForm::Real(NodeOutcome::Failed(error.clone())),
        })
        .expect("writes");
        match read(&written).expect("reads").into_inner() {
            NodeOutcome::Failed(found) => assert_eq!(found, error),
            other => panic!("another outcome: {other:?}"),
        }
    }
}
