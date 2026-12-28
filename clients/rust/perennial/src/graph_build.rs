//! Graph workflow builder over `perennial_core::host::GraphBlueprint`.
//!
//! Translates `GraphBuilder` calls into dense 1-based `GraphNodeSpec` entries,
//! extracts `NodeOutcome` / `outcomes_of` placeholders from serialized node
//! inputs into `NodeInputBinding`s (with `CODEC_HEADER_PLAIN` static inputs),
//! and produces `GraphBlueprint` for both worker wake-ups and offline
//! `check_inputs` validation.

use std::any::Any;
use std::collections::BTreeMap;
use std::panic::Location;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use perennial_core::check::{ClientCheckCode, DefinitionSite};
use perennial_core::definitions::{EndHookDeadline, HookTargetSpec};
use perennial_core::host::{
    ChildAtParentEnd, GRAPH_JOIN_TREE_MAX_DEPTH, GraphBlueprint, GraphBuildContext,
    GraphBuildFailure, GraphBuildUserError, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphInputUnreadable, GraphJoinMember, GraphJoinRule, GraphJoinTree, GraphNodeKind,
    GraphNodeSpec, GraphSignalWaitNodeSpec, GraphSleepNodeSpec, GraphTaskNodeSpec,
    GraphTimerTarget, MatchKeyRule, NodeInputBinding, WaitMatchKey,
};
use perennial_core::operations::wire::context::request_members::ChildRunDeadline;
use perennial_core::operations::wire::families::sends::values::TaskSendDeadline;
use perennial_core::values::{
    CodecContext as CoreCodecContext, CodecRole as CoreCodecRole, CodecRoot as CoreCodecRoot,
    decode_stored_bytes, encode_stored_bytes,
};
use serde_json::value::RawValue;
use uuid::Uuid;

use crate::context::{SignalArrival, SignalKind, SignalReceived};
use crate::definitions::{ChildCall, EndHook, Graph, NodeCall, PerennialError, TimeBound, Value};
use crate::error_codec::{OUTCOME_PLACEHOLDER_KEY, OutcomePlaceholderMarker, PlaceholderOf};
use crate::graph::{GraphBuilder, GraphEnd, Join, JoinNode, SignalWaitNode, SleepNode, WorkNode};
use crate::json_values::{EncodedInput, value_of_json};
use crate::reasons::CallName;
use crate::refusal_map::run_id_of;
use crate::registry::{
    Bound, CallSpecs, EndHookTargetData, RunLimitData, ScopeData, StoredValueLimit,
};
use crate::runs::{Origin, RunRef, WorkflowRunId};

static NEXT_BUILDER_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(
    clippy::enum_variant_names,
    reason = "names mirror AllOf/AnyOf/QuorumOf joins"
)]
pub(crate) enum JoinRuleData {
    AllOf,
    AnyOf,
    QuorumOf(usize),
}

#[derive(Debug, Clone)]
pub(crate) enum JoinMemberData {
    Node {
        builder_id: u64,
        step_seq: i32,
        allow_failure: bool,
    },
    Nested(JoinData),
}

#[derive(Debug, Clone)]
pub(crate) struct JoinData {
    pub(crate) rule: JoinRuleData,
    pub(crate) members: Vec<JoinMemberData>,
}

impl JoinData {
    pub(crate) fn new(rule: JoinRuleData) -> Self {
        Self {
            rule,
            members: Vec::new(),
        }
    }

    pub(crate) fn push_node(&mut self, node_ref: (u64, i32), allow_failure: bool) {
        self.members.push(JoinMemberData::Node {
            builder_id: node_ref.0,
            step_seq: node_ref.1,
            allow_failure,
        });
    }

    pub(crate) fn push_nested(&mut self, nested: JoinData) {
        self.members.push(JoinMemberData::Nested(nested));
    }
}

/// The graph that a builder made.
#[derive(Debug)]
pub(crate) struct BuiltGraph {
    pub(crate) blueprint: GraphBlueprint,
    /// The builder call that made each node, in the order of the step numbers (from 1).
    node_calls: Vec<&'static Location<'static>>,
}

impl BuiltGraph {
    /// The place of the builder call that made each node, by its step number. Pure.
    pub(crate) fn node_sites(&self) -> BTreeMap<i32, DefinitionSite> {
        (1..)
            .zip(self.node_calls.iter().copied().map(site_of_call))
            .collect()
    }
}

/// Why a builder made no graph.
#[derive(Debug)]
pub(crate) struct BuildStopped {
    /// The problem code that `check` gives when the builder stops so on a check input.
    pub(crate) code: ClientCheckCode,
    /// The place of the builder call with the mistake. Not captured: the stop has no such call.
    pub(crate) site: DefinitionSite,
    /// The failure that the worker gives to the core.
    pub(crate) failure: GraphBuildFailure,
}

impl BuildStopped {
    /// A stop that has no code of its own and no builder call. Pure.
    fn of(failure: GraphBuildFailure) -> BuildStopped {
        BuildStopped {
            code: ClientCheckCode::GraphBuilderRaisedOnCheckInput,
            site: DefinitionSite::NotCaptured,
            failure,
        }
    }

    /// The stop of a builder that raised with the text `message`. Pure.
    fn raised(message: impl Into<String>) -> BuildStopped {
        BuildStopped::of(GraphBuildFailure::Raised(GraphBuildUserError::new(message)))
    }

    /// The stop of a builder that panicked with `payload`. A read of a stand-in has a code of its own. Pure.
    fn panicked(payload: &(dyn Any + Send)) -> BuildStopped {
        let stopped = BuildStopped::raised(crate::panics::payload_text(payload));
        let read_a_stand_in = payload
            .downcast_ref::<crate::PerennialDefect>()
            .is_some_and(|defect| crate::graph::STAND_IN_READS.contains(&defect.subject.as_str()));
        match read_a_stand_in {
            true => BuildStopped {
                code: ClientCheckCode::NodeValueUsedOutsideInput,
                ..stopped
            },
            false => stopped,
        }
    }
}

/// The place of a builder call of the program. Pure.
fn site_of_call(call: &'static Location<'static>) -> DefinitionSite {
    crate::definitions::site_of(call.file(), call.line(), call.column())
}

/// Internal state of `perennial::GraphBuilder`.
#[derive(Debug)]
pub(crate) struct GraphBuilderInner {
    pub(crate) builder_id: u64,
    specs: Arc<CallSpecs>,
    pub(crate) origin: Origin,
    pub(crate) root_origin: Origin,
    nodes: Vec<GraphNodeSpec>,
    /// The builder call that made each node of `nodes`, in the same order.
    node_calls: Vec<&'static Location<'static>>,
    end_rule: Option<GraphEndRule>,
    /// The builder call that runs now. The `#[track_caller]` functions of the builder hand the place of the call of the
    /// program on to the one that writes it.
    call: Option<&'static Location<'static>>,
    /// The first mistake of the builder.
    stopped: Option<BuildStopped>,
}

impl GraphBuilderInner {
    pub(crate) fn new(
        specs: Arc<CallSpecs>,
        origin: Origin,
        root_origin: Origin,
    ) -> GraphBuilderInner {
        GraphBuilderInner {
            builder_id: NEXT_BUILDER_ID.fetch_add(1, Ordering::Relaxed),
            specs,
            origin,
            root_origin,
            nodes: Vec::new(),
            node_calls: Vec::new(),
            end_rule: None,
            call: None,
            stopped: None,
        }
    }

    /// Keeps the first mistake of the builder, at the call that runs now. `code`: what `check` gives it.
    fn record_mistake(&mut self, code: ClientCheckCode, message: impl Into<String>) {
        if self.stopped.is_none() {
            self.stopped = Some(BuildStopped {
                code,
                site: self.call.map_or(DefinitionSite::NotCaptured, site_of_call),
                ..BuildStopped::raised(message)
            });
        }
    }

    /// Keeps a mistake that has no code of its own.
    fn record_error(&mut self, message: impl Into<String>) {
        self.record_mistake(ClientCheckCode::GraphBuilderRaisedOnCheckInput, message);
    }

    /// The step number of the node that the builder call makes. The caller adds this one node to `nodes`.
    #[track_caller]
    fn next_step_seq(&mut self) -> i32 {
        let call = Location::caller();
        self.call = Some(call);
        self.node_calls.push(call);
        match i32::try_from(self.nodes.len() + 1) {
            Ok(seq) => seq,
            Err(_) => {
                self.record_error("graph node count overflowed i32");
                i32::MAX
            }
        }
    }

    /// The core join tree of `join`. A tree is cut one level past the core's bound, and a quorum at the largest number of
    /// the blueprint: the core refuses both with its own code, as it does for every client.
    fn lower_join(&mut self, join: JoinData) -> GraphJoinTree {
        self.lower_join_at(join, 1)
    }

    fn lower_join_at(&mut self, join: JoinData, depth: usize) -> GraphJoinTree {
        let rule = match join.rule {
            JoinRuleData::AllOf => GraphJoinRule::AllOf,
            JoinRuleData::AnyOf => GraphJoinRule::AnyOf,
            // A join holds fewer members than the largest number, so a quorum above it is above the members too.
            JoinRuleData::QuorumOf(min) => GraphJoinRule::QuorumOf {
                min_met: u16::try_from(min).unwrap_or(u16::MAX),
            },
        };
        let mut members = Vec::with_capacity(join.members.len());
        for member in join.members {
            match member {
                JoinMemberData::Node {
                    builder_id,
                    step_seq,
                    allow_failure,
                } => {
                    if builder_id != self.builder_id {
                        self.record_mistake(
                            ClientCheckCode::NodeOfAnotherBuilder,
                            "join member references a node from another GraphBuilder",
                        );
                        continue;
                    }
                    members.push(GraphJoinMember::Step(GraphEdge {
                        from_step_seq: step_seq,
                        allow_failure,
                    }));
                }
                JoinMemberData::Nested(nested) => {
                    if depth > GRAPH_JOIN_TREE_MAX_DEPTH {
                        continue;
                    }
                    let tree = self.lower_join_at(nested, depth + 1);
                    members.push(GraphJoinMember::Join(Box::new(tree)));
                }
            }
        }
        GraphJoinTree { rule, members }
    }

    /// The static part, as plain JSON text, and the bindings of an encoded node input. A stand-in of a node becomes a
    /// binding; every other part keeps the text that the input was written with.
    fn extract_inputs(
        &mut self,
        encoded: &EncodedInput,
    ) -> (Option<Vec<u8>>, Vec<NodeInputBinding>) {
        let bytes = match encoded {
            Ok(text) => text.get().as_bytes(),
            Err(cause) => {
                self.record_error(format!("node input does not encode as JSON: {cause}"));
                return (None, Vec::new());
            }
        };
        match EncodedNodeInput::read(bytes) {
            Ok(EncodedNodeInput::StandIn(marker)) => (None, self.whole_input_binding(marker)),
            Ok(EncodedNodeInput::Object(members)) => self.object_input(members),
            Ok(EncodedNodeInput::Static(text)) => (Some(text.into_bytes()), Vec::new()),
            Ok(EncodedNodeInput::StandInInside) => {
                self.record_mistake(
                    ClientCheckCode::NodeValueUsedOutsideInput,
                    "node outcome stand-in may only be used in a top-level input struct field",
                );
                (None, Vec::new())
            }
            Err(cause) => {
                self.record_error(format!("node input JSON is malformed: {cause}"));
                (None, Vec::new())
            }
        }
    }

    /// The binding of a node whose whole input is one stand-in.
    fn whole_input_binding(&mut self, marker: OutcomePlaceholderMarker) -> Vec<NodeInputBinding> {
        if marker.builder_id != self.builder_id {
            self.record_mistake(
                ClientCheckCode::NodeOfAnotherBuilder,
                "the whole input references a node from another GraphBuilder",
            );
            return Vec::new();
        }
        match marker.of {
            PlaceholderOf::Value => vec![NodeInputBinding::NodeValue {
                field: String::new(),
                source_step_seq: marker.step_seq,
            }],
            PlaceholderOf::Outcome => {
                self.record_mistake(
                    ClientCheckCode::NodeValueUsedOutsideInput,
                    "a node outcome stand-in may only be used in a field of a node input",
                );
                Vec::new()
            }
        }
    }

    /// The static part, as plain JSON text, and the bindings of an object input. An input of bindings only has no static
    /// part.
    fn object_input(
        &mut self,
        members: Vec<(String, NodeInputMember)>,
    ) -> (Option<Vec<u8>>, Vec<NodeInputBinding>) {
        let mut bindings = Vec::new();
        let mut remaining = Vec::new();
        for (field, member) in members {
            match member {
                NodeInputMember::Static(text) => remaining.push((field, text)),
                NodeInputMember::StandIn(marker) => bindings.extend(self.binding_of(field, marker)),
                NodeInputMember::StandInList(markers) => {
                    bindings.extend(self.list_binding_of(field, &markers));
                }
                NodeInputMember::StandInInside => self.record_mistake(
                    ClientCheckCode::NodeValueUsedOutsideInput,
                    format!("field `{field}` nests a node outcome stand-in inside another value"),
                ),
            }
        }
        if !bindings.is_empty() && remaining.is_empty() {
            return (None, bindings);
        }
        match serde_json::to_vec(&InputMembers(remaining)) {
            Ok(text) => (Some(text), bindings),
            Err(cause) => {
                self.record_error(format!("static node input did not encode as JSON: {cause}"));
                (None, bindings)
            }
        }
    }

    /// The binding of the field `field` that holds one stand-in.
    fn binding_of(
        &mut self,
        field: String,
        marker: OutcomePlaceholderMarker,
    ) -> Option<NodeInputBinding> {
        if marker.builder_id != self.builder_id {
            self.record_mistake(
                ClientCheckCode::NodeOfAnotherBuilder,
                format!("field `{field}` references a node from another GraphBuilder"),
            );
            return None;
        }
        Some(match marker.of {
            PlaceholderOf::Value => NodeInputBinding::NodeValue {
                field,
                source_step_seq: marker.step_seq,
            },
            PlaceholderOf::Outcome => NodeInputBinding::NodeOutcome {
                field,
                source_step_seq: marker.step_seq,
            },
        })
    }

    /// The binding of the field `field` that holds a list of stand-ins only.
    fn list_binding_of(
        &mut self,
        field: String,
        markers: &[OutcomePlaceholderMarker],
    ) -> Option<NodeInputBinding> {
        if markers
            .iter()
            .any(|marker| marker.builder_id != self.builder_id)
        {
            self.record_mistake(
                ClientCheckCode::NodeOfAnotherBuilder,
                format!("field `{field}` references a node from another GraphBuilder"),
            );
            return None;
        }
        let source_step_seqs: Vec<i32> = markers.iter().map(|marker| marker.step_seq).collect();
        let all = |of: PlaceholderOf| markers.iter().all(|marker| marker.of == of);
        match (all(PlaceholderOf::Value), all(PlaceholderOf::Outcome)) {
            (true, _) => Some(NodeInputBinding::ValuesOf {
                field,
                source_step_seqs,
            }),
            (false, true) => Some(NodeInputBinding::OutcomesOf {
                field,
                source_step_seqs,
            }),
            (false, false) => {
                self.record_error(format!(
                    "field `{field}` mixes node values and node outcomes in one list"
                ));
                None
            }
        }
    }

    /// The stored form of the static part `plain` of a node input.
    /// The stored form of the plain JSON text `plain` of a static node input. A text that is refused is a build mistake.
    fn static_input_of(&mut self, plain: &[u8]) -> Option<Vec<u8>> {
        match plain_stored_json(plain, self.specs.stored_value_limit) {
            Ok(stored) => Some(stored),
            Err(cause) => {
                self.record_error(cause);
                None
            }
        }
    }

    fn hook_targets_of<I>(
        &mut self,
        hooks: impl IntoIterator<Item = EndHook<I>>,
    ) -> Vec<HookTargetSpec> {
        hooks
            .into_iter()
            .map(|hook| match hook.into_data() {
                EndHookTargetData::Task { name, deadline } => HookTargetSpec::Task {
                    task_name: name.to_owned(),
                    deadline: match deadline {
                        Some(duration) => EndHookDeadline::AfterEnd(duration),
                        None => EndHookDeadline::NoDeadline,
                    },
                },
                EndHookTargetData::Workflow { name, version } => {
                    let version_i16 = match i16::try_from(version) {
                        Ok(v) if v >= 1 => v,
                        _ => {
                            self.record_error(format!(
                                "end hook workflow version {version} is outside 1..=32,767"
                            ));
                            i16::MAX
                        }
                    };
                    HookTargetSpec::WorkflowVersion {
                        workflow_name: name.to_owned(),
                        version: version_i16,
                    }
                }
            })
            .collect()
    }

    /// The one whole-value rule shared by Python, TypeScript and Rust graph
    /// builders: no static input, and exactly one binding which is a
    /// `NODE_VALUE` binding with an empty field.
    pub(crate) fn is_whole_value_input(
        static_input: Option<&[u8]>,
        bindings: &[NodeInputBinding],
    ) -> bool {
        static_input.is_none()
            && bindings.len() == 1
            && matches!(
                &bindings[0],
                NodeInputBinding::NodeValue { field, .. } if field.is_empty()
            )
    }

    /// The key field of the node's run limit when the limit is keyed by an input field, and the plain canonical JSON
    /// of that field of the node's input. A key field that a node binds has no key at
    /// the build: the core refuses such a graph (`RUN_LIMIT_FIELD_IS_NODE_REFERENCE`). A whole-value node has no key
    /// at the build: the core keys it from the real upstream value. An input that gives no key is a build mistake.
    /// `plain_input` is the static part of the input as plain JSON text, not in its stored form.
    fn limit_fields_of(
        &mut self,
        limit: Option<&RunLimitData>,
        plain_input: Option<&[u8]>,
        bindings: &[NodeInputBinding],
    ) -> (Option<String>, Option<Vec<u8>>) {
        let Some(limit) = limit else {
            return (None, None);
        };
        let ScopeData::InputField { field } = &limit.scope else {
            return (None, None);
        };
        let field_name = (*field).to_owned();
        if Self::is_whole_value_input(plain_input, bindings)
            || bindings.iter().any(|b| b.field() == *field)
        {
            return (Some(field_name), None);
        }
        match crate::wire::limit_key_text_of(CallName::Check, field, plain_input.unwrap_or(b"{}")) {
            Ok(key) => (Some(field_name), Some(key.into_bytes())),
            Err(refused) => {
                self.record_error(format!(
                    "the run limit key of a graph node: {}",
                    refused.detail
                ));
                (Some(field_name), None)
            }
        }
    }

    #[track_caller]
    pub(crate) fn add_task<In: Value, T: Value, E: PerennialError, I>(
        &mut self,
        node_id: String,
        call: &NodeCall<In, T, E>,
        waits_for: Option<Join>,
        hooks: impl IntoIterator<Item = EndHook<I>>,
    ) -> WorkNode<T, E> {
        crate::error_codec::register_error::<E>();
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let (plain_input, input_bindings) = self.extract_inputs(call.encoded_input());
        let static_input = plain_input
            .as_deref()
            .and_then(|plain| self.static_input_of(plain));
        let end_hooks = self.hook_targets_of(hooks);

        let task_spec = self.specs.task(call.task_name());
        let run_limit = task_spec.and_then(|spec| spec.run_limit.clone());
        let (run_limit_key_field, limit_key_json) =
            self.limit_fields_of(run_limit.as_ref(), plain_input.as_deref(), &input_bindings);

        let deadline: Option<TaskSendDeadline> = match call.node_start_by() {
            None => None,
            Some(start_by) => match crate::wire::task_send_deadline_of(CallName::Check, start_by) {
                Ok(wire) => Some(wire),
                Err(refused) => {
                    self.record_error(format!("graph task node start_by: {}", refused.detail));
                    None
                }
            },
        };

        let spec = GraphTaskNodeSpec {
            task_name: call.task_name().to_owned(),
            queue_override: call.node_queue().map(|queue| queue.name().to_owned()),
            priority_override: call.node_priority().map(i16::from),
            static_input,
            input_bindings,
            publish_as: None,
            end_hooks,
            run_limit_key_field,
            limit_key_json,
            deadline,
            candidates: crate::durable_calls::candidates_of(call.candidates()),
        };
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::Task(spec),
            waits_for,
        });
        WorkNode::new(self.builder_id, step_seq, node_id)
    }

    #[track_caller]
    pub(crate) fn add_child<S: ChildCall, I>(
        &mut self,
        node_id: String,
        call: &S,
        waits_for: Option<Join>,
        hooks: impl IntoIterator<Item = EndHook<I>>,
    ) -> WorkNode<
        <S::Run as RunRef>::Output,
        <S::Run as RunRef>::Error,
        <S::Run as RunRef>::NodeEndReason,
    > {
        let parts = call.child_parts();
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let (plain_input, input_bindings) = self.extract_inputs(parts.encoded_input);
        let static_input = plain_input
            .as_deref()
            .and_then(|plain| self.static_input_of(plain));
        let end_hooks = self.hook_targets_of(hooks);

        let version_i16 = match i16::try_from(parts.version) {
            Ok(v) if v >= 1 => Some(v),
            _ => {
                self.record_error(format!(
                    "child workflow version {} is outside 1..=32,767",
                    parts.version
                ));
                None
            }
        };
        let wf_spec = self.specs.workflow(parts.name, parts.version);
        let run_limit = wf_spec.and_then(|spec| spec.run_limit.clone());
        let (run_limit_key_field, limit_key_json) =
            self.limit_fields_of(run_limit.as_ref(), plain_input.as_deref(), &input_bindings);

        let deadline = match crate::wire::child_run_deadline_of(CallName::Check, parts.deadline) {
            Ok(deadline) => deadline,
            Err(refused) => {
                self.record_error(format!("graph child node deadline: {}", refused.detail));
                ChildRunDeadline::OfVersion
            }
        };

        let spec = GraphChildNodeSpec {
            workflow_name: parts.name.to_owned(),
            version: version_i16,
            priority_override: parts.priority.map(i16::from),
            static_input,
            input_bindings,
            publish_as: None,
            end_hooks,
            when_parent_ends: ChildAtParentEnd::Cancel,
            run_limit_key_field,
            limit_key_json,
            deadline,
            candidates: crate::durable_calls::candidates_of(parts.candidates),
        };
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::ChildWorkflow(spec),
            waits_for,
        });
        WorkNode::new(self.builder_id, step_seq, node_id)
    }

    #[track_caller]
    pub(crate) fn add_signal_wait<P>(
        &mut self,
        node_id: String,
        arrival: SignalArrival<SignalReceived<P, std::convert::Infallible>>,
        until: &impl TimeBound,
        waits_for: Option<Join>,
    ) -> SignalWaitNode<P> {
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let (signal_name, match_key_rule, match_key) = match arrival.kind {
            // The type of the signal gives a key exactly when its declaration requires one.
            SignalKind::Signal {
                name,
                match_key: Some(key),
            } => (
                name.to_owned(),
                MatchKeyRule::Required,
                WaitMatchKey::of_text(&key),
            ),
            SignalKind::Signal {
                name,
                match_key: None,
            } => (
                name.to_owned(),
                MatchKeyRule::NotTaken,
                WaitMatchKey::NotGiven,
            ),
            SignalKind::EndRequest => {
                self.record_error("graph signal_wait cannot wait for the end request of a run");
                (
                    String::new(),
                    MatchKeyRule::NotTaken,
                    WaitMatchKey::NotGiven,
                )
            }
        };
        let spec = GraphSignalWaitNodeSpec {
            signal_name,
            match_key_rule,
            match_key,
            until: timer_target_of(crate::sealed::BoundSource::to_bound(until)),
            publish_as: None,
        };
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::SignalWait(spec),
            waits_for,
        });
        SignalWaitNode::new(self.builder_id, step_seq, node_id)
    }

    #[track_caller]
    pub(crate) fn add_sleep(
        &mut self,
        node_id: String,
        until: &impl TimeBound,
        waits_for: Option<Join>,
    ) -> SleepNode {
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let target = timer_target_of(crate::sealed::BoundSource::to_bound(until));
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::Sleep(GraphSleepNodeSpec { target }),
            waits_for,
        });
        SleepNode::new(self.builder_id, step_seq, node_id)
    }

    #[track_caller]
    pub(crate) fn add_join(&mut self, node_id: String, join: Join) -> JoinNode {
        let step_seq = self.next_step_seq();
        let waits_for = Some(self.lower_join(join.into_data()));
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::Join,
            waits_for,
        });
        JoinNode::new(self.builder_id, step_seq, node_id)
    }

    #[track_caller]
    pub(crate) fn set_publish_as(
        &mut self,
        node_builder_id: u64,
        node_step_seq: i32,
        node_id: &str,
        value_name: &'static str,
    ) {
        self.call = Some(Location::caller());
        if node_builder_id != self.builder_id {
            self.record_mistake(
                ClientCheckCode::NodeOfAnotherBuilder,
                "publish_as references a node from another GraphBuilder",
            );
            return;
        }
        let Some(spec) = self.nodes.iter_mut().find(|n| n.step_seq == node_step_seq) else {
            self.record_error(format!("publish_as could not find node `{node_id}`"));
            return;
        };
        let name = Some(value_name.to_owned());
        match &mut spec.kind {
            GraphNodeKind::Task(task) => task.publish_as = name,
            GraphNodeKind::ChildWorkflow(child) => child.publish_as = name,
            GraphNodeKind::SignalWait(wait) => wait.publish_as = name,
            GraphNodeKind::Sleep(_) | GraphNodeKind::Join => {
                self.record_error("publish_as is only valid on a work node");
            }
        }
    }

    #[track_caller]
    pub(crate) fn set_end<T>(
        &mut self,
        output_builder_id: u64,
        output_step_seq: i32,
        completes_when: Join,
    ) -> GraphEnd<T> {
        self.call = Some(Location::caller());
        if output_builder_id != self.builder_id {
            self.record_mistake(
                ClientCheckCode::NodeOfAnotherBuilder,
                "end references an output node from another GraphBuilder",
            );
        }
        let completes_when = self.lower_join(completes_when.into_data());
        self.end_rule = Some(GraphEndRule::new(Some(output_step_seq), completes_when));
        GraphEnd::new(self.builder_id, output_step_seq)
    }

    pub(crate) fn finish<T>(&mut self, end: &GraphEnd<T>) -> Result<BuiltGraph, BuildStopped> {
        if let Some(stopped) = self.stopped.take() {
            return Err(stopped);
        }
        if end.builder_id() != self.builder_id {
            return Err(BuildStopped::raised(
                "GraphEnd was created by a different GraphBuilder",
            ));
        }
        let Some(end_rule) = self.end_rule.take() else {
            return Err(BuildStopped::raised(
                "graph builder did not call g.end(...)",
            ));
        };
        Ok(BuiltGraph {
            blueprint: GraphBlueprint {
                nodes: std::mem::take(&mut self.nodes),
                end: end_rule,
            },
            node_calls: std::mem::take(&mut self.node_calls),
        })
    }
}

fn timer_target_of(bound: Bound) -> GraphTimerTarget {
    match bound {
        Bound::After(duration) => GraphTimerTarget::after_duration(duration),
        Bound::At(instant) => GraphTimerTarget::until(instant),
    }
}

/// The place of a static node input for the codec: the input of a run that does not exist yet. Pure.
fn static_input_place() -> CoreCodecContext {
    CoreCodecContext::new(
        CoreCodecRole::Input,
        CoreCodecRoot::WorkflowRun(perennial_core::refusal::WorkflowRunId::new(Uuid::nil())),
    )
}

/// The plain JSON text of a static node input in its stored form (what `plain_stored_json` was given); none when `stored`
/// is not the stored form of plain JSON. Pure.
pub(crate) fn plain_json_of_static_input(stored: &[u8]) -> Option<Vec<u8>> {
    decode_stored_bytes(None, stored, &static_input_place()).ok()
}

/// The stored form of the plain JSON text `plain` of a static node input.
///
/// Errors: the text of why it is refused: it is over the stored value limit of a run, or over the core's stored value
/// ceiling (`None`) where the check judges the limit. Pure.
fn plain_stored_json(plain: &[u8], limit: StoredValueLimit) -> Result<Vec<u8>, String> {
    let max_stored_bytes = match limit {
        StoredValueLimit::Bytes(bytes) => Some(bytes),
        StoredValueLimit::AboveUsize { .. } | StoredValueLimit::JudgedByTheCheck => None,
    };
    encode_stored_bytes(None, plain, &static_input_place(), max_stored_bytes)
        .map_err(|cause| format!("static node input exceeds stored value limits: {cause}"))
}

/// The members of an object input in their order, each as the text that the input was written with. So an integer
/// wider than 64 bits keeps every digit; a `serde_json::Value` holds it as a float.
struct InputMembers(Vec<(String, Box<RawValue>)>);

impl serde::Serialize for InputMembers {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(field, text)| (field, text)))
    }
}

impl<'de> serde::Deserialize<'de> for InputMembers {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MembersVisitor;
        impl<'de> serde::de::Visitor<'de> for MembersVisitor {
            type Value = InputMembers;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<InputMembers, A::Error> {
                let mut members = Vec::new();
                while let Some(member) = map.next_entry::<String, Box<RawValue>>()? {
                    members.push(member);
                }
                Ok(InputMembers(members))
            }
        }
        deserializer.deserialize_map(MembersVisitor)
    }
}

/// What the stand-ins of nodes make of one member of an object input.
enum NodeInputMember {
    /// No stand-in: a part of the static input.
    Static(Box<RawValue>),
    /// The member is one stand-in.
    StandIn(OutcomePlaceholderMarker),
    /// The member is a list of stand-ins only.
    StandInList(Vec<OutcomePlaceholderMarker>),
    /// A stand-in is inside another value.
    StandInInside,
}

impl NodeInputMember {
    /// The form of the member `text`.
    ///
    /// Errors: the text of why `text` does not read. Pure.
    fn read(text: Box<RawValue>) -> Result<NodeInputMember, String> {
        // Only a text that holds the key of a stand-in can hold a stand-in. The parse decides: a text value can hold
        // the same characters. The parsed value is never stored.
        if !text.get().contains(OUTCOME_PLACEHOLDER_KEY) {
            return Ok(NodeInputMember::Static(text));
        }
        let value = value_of_json::<serde_json::Value>(text.get().as_bytes())?;
        if let Some(marker) = parse_placeholder_marker(&value) {
            return Ok(NodeInputMember::StandIn(marker));
        }
        if let serde_json::Value::Array(items) = &value {
            let markers: Vec<OutcomePlaceholderMarker> =
                items.iter().filter_map(parse_placeholder_marker).collect();
            if !items.is_empty() && markers.len() == items.len() {
                return Ok(NodeInputMember::StandInList(markers));
            }
        }
        Ok(match contains_placeholder(&value) {
            true => NodeInputMember::StandInInside,
            false => NodeInputMember::Static(text),
        })
    }
}

/// What the stand-ins of nodes make of an encoded node input.
enum EncodedNodeInput {
    /// The whole input is one stand-in.
    StandIn(OutcomePlaceholderMarker),
    /// An object: a stand-in may be a member of it.
    Object(Vec<(String, NodeInputMember)>),
    /// Another value with no stand-in: the text of the input.
    Static(String),
    /// Another value with a stand-in inside.
    StandInInside,
}

impl EncodedNodeInput {
    /// The form of the JSON text `bytes` of a node input.
    ///
    /// Errors: the text of why `bytes` do not read. Pure.
    fn read(bytes: &[u8]) -> Result<EncodedNodeInput, String> {
        let text = value_of_json::<Box<RawValue>>(bytes)?;
        if !text.get().starts_with('{') {
            let written = text.get().to_owned();
            return Ok(match NodeInputMember::read(text)? {
                NodeInputMember::Static(_) => EncodedNodeInput::Static(written),
                NodeInputMember::StandIn(_)
                | NodeInputMember::StandInList(_)
                | NodeInputMember::StandInInside => EncodedNodeInput::StandInInside,
            });
        }
        let InputMembers(members) = value_of_json(bytes)?;
        if let [(field, _)] = members.as_slice()
            && field == OUTCOME_PLACEHOLDER_KEY
            && let NodeInputMember::StandIn(marker) = NodeInputMember::read(text)?
        {
            return Ok(EncodedNodeInput::StandIn(marker));
        }
        let members: Result<Vec<_>, String> = members
            .into_iter()
            .map(|(field, member)| Ok((field, NodeInputMember::read(member)?)))
            .collect();
        members.map(EncodedNodeInput::Object)
    }
}

fn parse_placeholder_marker(val: &serde_json::Value) -> Option<OutcomePlaceholderMarker> {
    let map = val.as_object()?;
    if map.len() != 1 {
        return None;
    }
    let inner = map.get(OUTCOME_PLACEHOLDER_KEY)?;
    serde_json::from_value::<OutcomePlaceholderMarker>(inner.clone()).ok()
}

fn contains_placeholder(val: &serde_json::Value) -> bool {
    match val {
        serde_json::Value::Object(map) => {
            if map.contains_key(OUTCOME_PLACEHOLDER_KEY) {
                return true;
            }
            map.values().any(contains_placeholder)
        }
        serde_json::Value::Array(items) => items.iter().any(contains_placeholder),
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => false,
    }
}

/// Runs `D::build` synchronously with `catch_unwind`, used by both the worker
/// `GraphBuilder` implementation and offline `check_inputs` compilation.
pub(crate) fn run_graph_build<D: Graph>(
    specs: &Arc<CallSpecs>,
    ctx: &GraphBuildContext,
) -> Result<BuiltGraph, BuildStopped> {
    let plain_bytes = ctx.plain_input.as_deref().ok_or_else(|| {
        BuildStopped::raised("graph input is opaque (missing decoded plain_input)")
    })?;
    let input: D::Input = value_of_json(plain_bytes).map_err(|cause| {
        BuildStopped::of(GraphBuildFailure::InputUnreadable(GraphInputUnreadable {
            declared_type: std::any::type_name::<D::Input>().to_owned(),
            cause: cause.to_string(),
        }))
    })?;
    let origin = workflow_run_origin_of(&ctx.origin);
    let root_origin = workflow_run_origin_of(&ctx.root_origin);
    let mut builder = GraphBuilder::new(Arc::clone(specs), origin, root_origin);
    let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let end = D::build(&mut builder, input);
        builder.finish(&end)
    }));
    match built {
        Ok(ended) => ended,
        Err(payload) => Err(BuildStopped::panicked(payload.as_ref())),
    }
}

/// The origin of a workflow run as the client names it.
pub(crate) fn workflow_run_origin_of(origin: &perennial_core::host::WorkflowRunOrigin) -> Origin {
    use perennial_core::host::{HookSubject, WorkflowRunOrigin as Core};
    match origin {
        Core::SentByCaller => Origin::SentByCaller,
        Core::ScheduledFire {
            schedule,
            fire_time,
        } => Origin::ScheduledFire {
            schedule: schedule.clone(),
            fire_time: *fire_time,
        },
        Core::SentByRun { run, step } => Origin::SentByRun {
            run_id: run_id_of(*run),
            step: *step,
        },
        Core::RerunOf { source } => Origin::RerunOf {
            source: crate::reasons::RunId::Workflow(WorkflowRunId::of_core(
                perennial_core::refusal::WorkflowRunId::new(*source),
            )),
        },
        Core::EndHookOf { run, subject } => Origin::EndHookOf {
            run_id: WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(*run)),
            step: match subject {
                HookSubject::RunEnd => None,
                HookSubject::StepEnd { step } => u32::try_from(*step).ok(),
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use perennial_core::host::GraphBuildFailure;
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::definitions::{BodyFacts, Execution, GraphSpec, NoError};
    use crate::graph::{AllOf, AnyOf, NodeValue, QuorumOf, outcomes_of, values_of};
    use crate::json_values::input_text_of;
    use crate::registry::CallSpecs;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct Fetch {
        url: String,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Parse {
        page: NodeValue<String>,
        label: String,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Merge {
        pages: Vec<NodeValue<String>>,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Report {
        outcomes: Vec<crate::graph::NodeOutcomeValue<String, NoError>>,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct Judge {
        verdict: crate::graph::NodeOutcomeValue<String, NoError>,
    }

    fn specs() -> CallSpecs {
        CallSpecs {
            tasks: Vec::new(),
            database_steps: Vec::new(),
            workflows: Vec::new(),
            stored_value_limit: StoredValueLimit::Bytes(1 << 20),
        }
    }

    fn builder() -> GraphBuilder {
        builder_of(specs())
    }

    fn builder_of(call_specs: CallSpecs) -> GraphBuilder {
        GraphBuilder::new(
            Arc::new(call_specs),
            Origin::SentByCaller,
            Origin::SentByCaller,
        )
    }

    fn fetch_call(url: &str) -> NodeCall<Fetch, String, NoError> {
        NodeCall::new(
            "fetch",
            Fetch {
                url: url.to_owned(),
            },
        )
    }

    fn task_spec(blueprint: &GraphBlueprint, index: usize) -> &GraphTaskNodeSpec {
        match &blueprint.nodes[index].kind {
            GraphNodeKind::Task(spec) => spec,
            other => panic!("node {index} is not a task node: {other:?}"),
        }
    }

    /// The code and the text of a refused build.
    fn refused_build(g: &mut GraphBuilder, end: &GraphEnd<String>) -> (ClientCheckCode, String) {
        let stopped = g.finish(end).expect_err("the build is refused");
        (stopped.code, failure_message(stopped.failure))
    }

    fn finish_message(g: &mut GraphBuilder, end: &GraphEnd<String>) -> String {
        refused_build(g, end).1
    }

    #[test]
    fn a_node_value_in_an_input_field_is_a_value_binding_and_the_rest_is_static() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let parse = g.task_after(
            "parse",
            NodeCall::<Parse, String, NoError>::new(
                "parse",
                Parse {
                    page: fetch.value(),
                    label: "x".to_owned(),
                },
            ),
            AllOf::new().completed(&fetch),
        );
        let end = g.end(&parse, AllOf::new().completed(&parse));
        let blueprint = g.finish(&end).expect("the build is accepted").blueprint;
        assert_eq!(blueprint.nodes.len(), 2);
        let spec = task_spec(&blueprint, 1);
        assert!(matches!(
            spec.input_bindings.as_slice(),
            [NodeInputBinding::NodeValue { field, source_step_seq: 1 }] if field == "page"
        ));
        assert!(
            spec.static_input.is_some(),
            "the label stays a static input"
        );
    }

    /// A limit keyed by the input field `tenant`.
    fn limit_by_tenant() -> crate::registry::RunLimitData {
        crate::registry::RunLimitData {
            name: "by_tenant",
            initial_max_open: 5,
            when_full: crate::definitions::WhenFull::Wait,
            place_reuse_delay: None,
            scope: crate::registry::ScopeData::InputField { field: "tenant" },
        }
    }

    #[test]
    fn a_whole_value_node_with_a_keyed_limit_stores_no_key() {
        let mut g = builder();
        let bindings = [NodeInputBinding::NodeValue {
            field: String::new(),
            source_step_seq: 1,
        }];
        let (field, key) = g
            .inner
            .limit_fields_of(Some(&limit_by_tenant()), None, &bindings);
        assert_eq!(field.as_deref(), Some("tenant"));
        assert!(key.is_none());
    }

    #[test]
    fn a_mixed_binding_list_with_an_empty_field_is_not_whole_value() {
        let mut g = builder();
        let bindings = [
            NodeInputBinding::NodeValue {
                field: String::new(),
                source_step_seq: 1,
            },
            NodeInputBinding::NodeValue {
                field: "other".to_owned(),
                source_step_seq: 2,
            },
        ];
        let (field, key) = g.inner.limit_fields_of(
            Some(&limit_by_tenant()),
            Some(br#"{"tenant":"acme"}"#),
            &bindings,
        );
        assert_eq!(field.as_deref(), Some("tenant"));
        assert_eq!(key.as_deref(), Some(&br#""acme""#[..]));
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct TenantWork {
        tenant: String,
    }

    fn work_of_acme() -> TenantWork {
        TenantWork {
            tenant: "acme".to_owned(),
        }
    }

    #[test]
    fn a_task_node_with_a_static_input_gets_its_keyed_limit_from_that_input() {
        let mut call_specs = specs();
        call_specs.tasks.push(crate::registry::TaskCallSpec {
            name: "work",
            run_limit: Some(limit_by_tenant()),
            timeout: std::time::Duration::from_secs(1),
            stored_options: None,
            queue_name: "default",
        });
        let mut g = builder_of(call_specs);
        let work = g.task(
            "work",
            NodeCall::<TenantWork, String, NoError>::new("work", work_of_acme()),
        );
        let end = g.end(&work, AllOf::new().completed(&work));
        let blueprint = g.finish(&end).expect("the build is accepted").blueprint;
        let spec = task_spec(&blueprint, 0);
        assert_eq!(spec.run_limit_key_field.as_deref(), Some("tenant"));
        assert_eq!(spec.limit_key_json.as_deref(), Some(&br#""acme""#[..]));
    }

    #[test]
    fn a_child_node_with_a_static_input_gets_its_keyed_limit_from_that_input() {
        let mut call_specs = specs();
        call_specs
            .workflows
            .push(crate::registry::WorkflowCallSpec {
                name: "work_flow",
                version: 1,
                deadline: None,
                run_limit: Some(limit_by_tenant()),
            });
        let mut g = builder_of(call_specs);
        let work = g.child(
            "work",
            crate::definitions::DurableChildCall::<TenantWork, String, NoError>::new(
                "work_flow",
                1,
                work_of_acme(),
            ),
        );
        let end = g.end(&work, AllOf::new().completed(&work));
        let blueprint = g.finish(&end).expect("the build is accepted").blueprint;
        let GraphNodeKind::ChildWorkflow(spec) = &blueprint.nodes[0].kind else {
            panic!(
                "the node is no child workflow: {:?}",
                blueprint.nodes[0].kind
            );
        };
        assert_eq!(spec.run_limit_key_field.as_deref(), Some("tenant"));
        assert_eq!(spec.limit_key_json.as_deref(), Some(&br#""acme""#[..]));
    }

    #[test]
    fn whole_value_rule_matches_shared_vectors() {
        let text = include_str!("../../../../core/tests/fixtures/whole_value/vectors.json");
        let parsed: serde_json::Value = serde_json::from_str(text).expect("vectors json");
        let vectors = parsed["vectors"].as_array().expect("vectors array");
        for vector in vectors {
            let name = vector["name"].as_str().expect("name");
            let static_input = vector["static_input"].as_str().map(str::as_bytes);
            let bindings: Vec<NodeInputBinding> = vector["bindings"]
                .as_array()
                .expect("bindings")
                .iter()
                .enumerate()
                .map(|(idx, item)| {
                    let kind = item["kind"].as_str().expect("kind");
                    let field = item["field"].as_str().expect("field").to_owned();
                    let seq = (idx as i32) + 1;
                    match kind {
                        "NODE_VALUE" => NodeInputBinding::NodeValue {
                            field,
                            source_step_seq: seq,
                        },
                        "NODE_OUTCOME" => NodeInputBinding::NodeOutcome {
                            field,
                            source_step_seq: seq,
                        },
                        "VALUES_OF" => NodeInputBinding::ValuesOf {
                            field,
                            source_step_seqs: vec![seq],
                        },
                        other => panic!("unexpected vector binding kind: {other}"),
                    }
                })
                .collect();
            let expected = vector["whole_value"].as_bool().expect("whole_value");
            assert_eq!(
                GraphBuilderInner::is_whole_value_input(static_input, &bindings),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn a_node_value_as_the_whole_input_is_a_binding_with_an_empty_field() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let encoded = input_text_of(&fetch.value());
        let (static_input, bindings) = g.inner.extract_inputs(&encoded);
        assert!(static_input.is_none(), "the whole input has no static part");
        assert!(matches!(
            bindings.as_slice(),
            [NodeInputBinding::NodeValue {
                field,
                source_step_seq: 1
            }] if field.is_empty()
        ));
    }

    #[test]
    fn a_static_part_of_a_node_input_keeps_the_text_that_the_input_was_written_with() {
        #[derive(Debug, Serialize, Deserialize)]
        struct Transfer {
            page: NodeValue<String>,
            total: u128,
            floor: i128,
            rate: f64,
        }
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let call = NodeCall::<Transfer, String, NoError>::new(
            "transfer",
            Transfer {
                page: fetch.value(),
                total: u128::MAX,
                floor: i128::from(i64::MIN) - 1,
                rate: 1e-5,
            },
        );
        let (plain_input, bindings) = g.inner.extract_inputs(call.encoded_input());
        assert_eq!(bindings.len(), 1, "{bindings:?}");
        let plain = plain_input.expect("three members are static");
        let written = std::str::from_utf8(&plain).expect("a JSON text");
        assert_eq!(
            written,
            format!(
                r#"{{"total":{},"floor":-9223372036854775809,"rate":1e-05}}"#,
                u128::MAX
            )
        );
    }

    #[test]
    fn a_text_that_holds_the_key_of_a_stand_in_is_a_static_value() {
        let mut g = builder();
        let input = serde_json::json!({ "note": format!("the key {OUTCOME_PLACEHOLDER_KEY}") });
        let (static_input, bindings) = g.inner.extract_inputs(&input_text_of(&input));
        assert!(bindings.is_empty());
        assert!(static_input.is_some(), "a text is no stand-in");
    }

    #[test]
    fn a_node_outcome_in_an_input_field_is_an_outcome_binding() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let judge = g.task_after(
            "judge",
            NodeCall::<Judge, String, NoError>::new(
                "judge",
                Judge {
                    verdict: fetch.outcome(),
                },
            ),
            AllOf::new().ended(&fetch),
        );
        let end = g.end(&judge, AllOf::new().completed(&judge));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        let spec = task_spec(&blueprint, 1);
        assert!(matches!(
            spec.input_bindings.as_slice(),
            [NodeInputBinding::NodeOutcome { field, source_step_seq: 1 }] if field == "verdict"
        ));
        assert!(
            spec.static_input.is_none(),
            "an input of bindings only has no static part"
        );
    }

    #[test]
    fn a_list_of_node_values_is_values_of_and_a_list_of_outcomes_is_outcomes_of() {
        let mut g = builder();
        let first = g.task("first", fetch_call("a"));
        let second = g.task("second", fetch_call("b"));
        let nodes = [first, second];
        let merge = g.task_after(
            "merge",
            NodeCall::<Merge, String, NoError>::new(
                "merge",
                Merge {
                    pages: values_of(&nodes),
                },
            ),
            AllOf::new().all_completed(&nodes),
        );
        let report = g.task_after(
            "report",
            NodeCall::<Report, String, NoError>::new(
                "report",
                Report {
                    outcomes: outcomes_of(&nodes),
                },
            ),
            AllOf::new().all_ended(&nodes),
        );
        let end = g.end(&merge, AllOf::new().completed(&merge).completed(&report));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        assert!(matches!(
            task_spec(&blueprint, 2).input_bindings.as_slice(),
            [NodeInputBinding::ValuesOf { source_step_seqs, .. }] if source_step_seqs == &[1, 2]
        ));
        assert!(matches!(
            task_spec(&blueprint, 3).input_bindings.as_slice(),
            [NodeInputBinding::OutcomesOf { source_step_seqs, .. }] if source_step_seqs == &[1, 2]
        ));
    }

    #[test]
    fn a_signal_wait_is_an_outcome_stand_in_and_the_output_of_end() {
        let signal =
            crate::definitions::Signal::<String, std::convert::Infallible>::new("approved", 4);
        let mut g = builder();
        let wait = g.signal_wait("wait", signal.arrival(), Duration::from_secs(60));
        let stand_ins = outcomes_of(std::slice::from_ref(&wait));
        let marker = serde_json::to_value(&stand_ins[0]).expect("a stand-in writes");
        assert_eq!(marker[OUTCOME_PLACEHOLDER_KEY]["of"], "outcome");
        let end = g.end(&wait, AllOf::new().completed(&wait));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        assert_eq!(blueprint.end.output_step_seq, Some(1));
    }

    #[test]
    fn sleep_and_join_nodes_are_outcome_stand_ins_and_outputs_of_end() {
        #[derive(Debug, Serialize, Deserialize)]
        struct Watch {
            sleep: crate::graph::NodeOutcomeValue<(), NoError>,
            join: crate::graph::NodeOutcomeValue<(), NoError>,
        }
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let sleep = g.sleep("pause", Duration::from_secs(5));
        let joined = g.join("joined", AllOf::new().completed(&fetch));
        let sleep_marker =
            serde_json::to_value(outcomes_of(std::slice::from_ref(&sleep))[0].clone())
                .expect("a sleep stand-in writes");
        assert_eq!(sleep_marker[OUTCOME_PLACEHOLDER_KEY]["of"], "outcome");
        let join_marker =
            serde_json::to_value(outcomes_of(std::slice::from_ref(&joined))[0].clone())
                .expect("a join stand-in writes");
        assert_eq!(join_marker[OUTCOME_PLACEHOLDER_KEY]["of"], "outcome");
        let watch = g.task_after(
            "watch",
            NodeCall::<Watch, String, NoError>::new(
                "watch",
                Watch {
                    sleep: sleep.outcome(),
                    join: joined.outcome(),
                },
            ),
            AllOf::new().ended(&sleep).ended(&joined),
        );
        let end = g.end(&watch, AllOf::new().completed(&watch));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        assert!(matches!(
            task_spec(&blueprint, 3).input_bindings.as_slice(),
            [
                NodeInputBinding::NodeOutcome { field: sleep_field, source_step_seq: 2 },
                NodeInputBinding::NodeOutcome { field: join_field, source_step_seq: 3 },
            ] if sleep_field == "sleep" && join_field == "join"
        ));

        let mut g = builder();
        let signal: crate::Signal<i64, std::convert::Infallible> = crate::Signal::new("paid", 4);
        let paid = g.signal_wait("paid", signal.arrival(), Duration::from_secs(60));
        let end = g.end(&paid, AllOf::new().completed(&paid));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        assert_eq!(blueprint.end.output_step_seq, Some(1));
    }

    #[test]
    fn a_list_that_mixes_values_and_outcomes_is_refused() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let input = serde_json::json!({
            "pages": [
                serde_json::to_value(fetch.value()).expect("writes"),
                serde_json::to_value(fetch.outcome()).expect("writes"),
            ]
        });
        let (_, bindings) = g.inner.extract_inputs(&input_text_of(&input));
        assert!(bindings.is_empty(), "a mixed list binds nothing");
        let end = g.end(&fetch, AllOf::new().completed(&fetch));
        assert!(finish_message(&mut g, &end).contains("mixes node values and node outcomes"));
    }

    #[test]
    fn a_stand_in_inside_another_value_is_refused() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let nested = serde_json::json!({ "inner": { "page": serde_json::to_value(fetch.value()).expect("writes") } });
        let _ = g.inner.extract_inputs(&input_text_of(&nested));
        let end = g.end(&fetch, AllOf::new().completed(&fetch));
        let (code, message) = refused_build(&mut g, &end);
        assert_eq!(code, ClientCheckCode::NodeValueUsedOutsideInput);
        assert!(message.contains("nests a node outcome stand-in"));
    }

    #[test]
    fn a_stand_in_of_another_builder_is_refused() {
        let mut other = builder();
        let foreign = other.task("fetch", fetch_call("a"));
        let mut g = builder();
        let local = g.task("local", fetch_call("b"));
        let _ = g.task(
            "parse",
            NodeCall::<Parse, String, NoError>::new(
                "parse",
                Parse {
                    page: foreign.value(),
                    label: "x".to_owned(),
                },
            ),
        );
        let end = g.end(&local, AllOf::new().completed(&local));
        let (code, message) = refused_build(&mut g, &end);
        assert_eq!(code, ClientCheckCode::NodeOfAnotherBuilder);
        assert!(message.contains("another GraphBuilder"));
    }

    #[test]
    fn a_join_member_a_published_node_and_an_output_of_another_builder_are_refused_with_its_code() {
        let mut other = builder();
        let foreign = other.task("foreign", fetch_call("a"));
        let uses: [fn(&mut GraphBuilder, &crate::graph::WorkNode<String, NoError>); 3] = [
            |g, foreign| {
                let _node = g.join("both", AllOf::new().completed(foreign));
            },
            |g, foreign| {
                g.publish_as(foreign, crate::definitions::PublishedValue::new("page"));
            },
            |g, foreign| {
                let _end = g.end(foreign, AllOf::new());
            },
        ];
        for use_foreign in uses {
            let mut g = builder();
            let local = g.task("local", fetch_call("b"));
            use_foreign(&mut g, &foreign);
            let end = g.end(&local, AllOf::new().completed(&local));
            let (code, message) = refused_build(&mut g, &end);
            assert_eq!(code, ClientCheckCode::NodeOfAnotherBuilder, "{message}");
        }
    }

    #[test]
    fn a_node_and_a_mistake_have_the_place_of_the_call_of_the_builder() {
        let line_of = |site: &DefinitionSite| match site {
            DefinitionSite::Captured(source) => source.line(),
            DefinitionSite::NotCaptured => panic!("the place is not captured"),
        };
        let mut g = builder();
        let first_line = line!() + 1;
        let first = g.task("first", fetch_call("a"));
        let second_line = line!() + 1;
        let second = g.join("second", AllOf::new().completed(&first));
        let end = g.end(&first, AllOf::new().completed(&second));
        let built = g.finish(&end).expect("the build is accepted");
        let lines: Vec<(i32, u32)> = built
            .node_sites()
            .iter()
            .map(|(step_seq, site)| (*step_seq, line_of(site)))
            .collect();
        assert_eq!(lines, [(1, first_line), (2, second_line)]);

        let mut g = builder();
        let local = g.task("local", fetch_call("b"));
        let mistake_line = line!() + 1;
        let _node = g.join("both", AllOf::new().completed(&first));
        let end = g.end(&local, AllOf::new().completed(&local));
        let stopped = g.finish(&end).expect_err("the build is refused");
        assert_eq!(line_of(&stopped.site), mistake_line);
    }

    #[test]
    fn a_join_lowers_to_its_rule_and_marks_an_ended_member_as_allowed_to_fail() {
        let mut g = builder();
        let first = g.task("first", fetch_call("a"));
        let second = g.task("second", fetch_call("b"));
        let join = g.join("both", AnyOf::new().completed(&first).ended(&second));
        let end = g.end(&first, AllOf::new().completed(&first).completed(&join));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        let tree = blueprint.nodes[2]
            .waits_for
            .as_ref()
            .expect("a join node waits for its join");
        assert!(matches!(tree.rule, GraphJoinRule::AnyOf));
        assert!(matches!(
            tree.members.as_slice(),
            [
                GraphJoinMember::Step(GraphEdge {
                    from_step_seq: 1,
                    allow_failure: false
                }),
                GraphJoinMember::Step(GraphEdge {
                    from_step_seq: 2,
                    allow_failure: true
                }),
            ]
        ));
    }

    #[test]
    fn a_quorum_above_the_wire_range_goes_to_the_core_as_the_largest_number() {
        let mut g = builder();
        let first = g.task("first", fetch_call("a"));
        let _ = g.join("q", QuorumOf::new(70_000).completed(&first));
        let end = g.end(&first, AllOf::new().completed(&first));
        let blueprint = g.finish(&end).expect("the core judges a quorum").blueprint;
        let tree = blueprint.nodes[1].waits_for.as_ref().expect("a join");
        assert_eq!(tree.rule, GraphJoinRule::QuorumOf { min_met: u16::MAX });
    }

    #[test]
    fn a_join_nested_deeper_than_the_core_allows_is_cut_one_level_past_its_bound() {
        let mut g = builder();
        let first = g.task("first", fetch_call("a"));
        let mut join: crate::graph::Join = AllOf::new().completed(&first).into();
        for _ in 0..2 * GRAPH_JOIN_TREE_MAX_DEPTH {
            join = AllOf::new().join(join).into();
        }
        let _ = g.join("deep", join);
        let end = g.end(&first, AllOf::new().completed(&first));
        let blueprint = g.finish(&end).expect("the core judges a depth").blueprint;
        let mut tree = blueprint.nodes[1].waits_for.as_ref().expect("a join");
        let mut depth = 1;
        while let [GraphJoinMember::Join(nested)] = tree.members.as_slice() {
            tree = nested;
            depth += 1;
        }
        assert_eq!(depth, GRAPH_JOIN_TREE_MAX_DEPTH + 1);
    }

    #[test]
    fn a_build_that_never_ends_is_refused_with_its_reason() {
        let mut g = builder();
        let first = g.task("first", fetch_call("a"));
        let other = {
            let mut other = builder();
            let node = other.task("n", fetch_call("a"));
            other.end(&node, AllOf::new().completed(&node))
        };
        assert!(finish_message(&mut g, &other).contains("different GraphBuilder"));
        let _ = first;
        let mut empty = builder();
        let node = empty.task("n", fetch_call("a"));
        let end = GraphEnd::<String>::new(empty.inner.builder_id, 1);
        let _ = node;
        assert!(finish_message(&mut empty, &end).contains("did not call g.end"));
    }

    #[test]
    fn publish_as_names_a_work_node_and_refuses_a_sleep_node() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        g.publish_as(&fetch, crate::definitions::PublishedValue::new("page"));
        let end = g.end(&fetch, AllOf::new().completed(&fetch));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        assert_eq!(task_spec(&blueprint, 0).publish_as.as_deref(), Some("page"));

        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let sleep = g.sleep("pause", Duration::from_secs(5));
        g.inner
            .set_publish_as(sleep_builder(&g), 2, "pause", "page");
        let end = g.end(&fetch, AllOf::new().completed(&fetch));
        assert!(finish_message(&mut g, &end).contains("only valid on a work node"));
        let _ = sleep;
    }

    fn sleep_builder(g: &GraphBuilder) -> u64 {
        g.inner.builder_id
    }

    #[test]
    fn a_signal_wait_takes_a_signal_arrival_and_refuses_the_end_request() {
        let signal =
            crate::definitions::Signal::<String, std::convert::Infallible>::new("approved", 4)
                .match_key_required();
        let mut g = builder();
        let output = wait_as_work(&mut g);
        let wait = g.signal_wait(
            "wait",
            signal.arrival_matching("order-1"),
            Duration::from_secs(60),
        );
        let end = g.end(&output, AllOf::new().completed(&wait));
        let blueprint = g.finish(&end).expect("accepted").blueprint;
        match &blueprint.nodes[1].kind {
            GraphNodeKind::SignalWait(spec) => {
                assert_eq!(spec.signal_name, "approved");
                assert_eq!(spec.match_key_rule, MatchKeyRule::Required);
                assert!(matches!(spec.match_key, WaitMatchKey::Given { .. }));
            }
            other => panic!("expected a signal wait node: {other:?}"),
        }

        let mut g = builder();
        let mut arrival = signal.arrival_matching("order-1");
        arrival.kind = crate::context::SignalKind::EndRequest;
        let wait = g.inner.add_signal_wait::<String>(
            "wait".to_owned(),
            arrival,
            &Duration::from_secs(1),
            None,
        );
        let _ = wait;
        let work = wait_as_work(&mut g);
        let end = g.end(&work, AllOf::new().completed(&work));
        assert!(finish_message(&mut g, &end).contains("cannot wait for the end request"));
    }

    fn wait_as_work(g: &mut GraphBuilder) -> crate::graph::WorkNode<String, NoError> {
        g.task("output", fetch_call("a"))
    }

    #[test]
    fn a_node_value_writes_its_marker_and_reads_back_a_real_value() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let written = serde_json::to_value(fetch.value()).expect("a stand-in writes");
        let marker = written
            .get(OUTCOME_PLACEHOLDER_KEY)
            .expect("the marker key");
        assert_eq!(marker["step_seq"], 1);
        assert_eq!(marker["of"], "value");
        assert_eq!(marker["builder_id"], g.inner.builder_id);
        let outcome = serde_json::to_value(fetch.outcome()).expect("writes");
        assert_eq!(outcome[OUTCOME_PLACEHOLDER_KEY]["of"], "outcome");

        let real: NodeValue<String> = serde_json::from_str("\"page body\"").expect("reads");
        assert_eq!(real.into_inner(), "page body");
        assert_eq!(
            serde_json::to_string(
                &serde_json::from_str::<NodeValue<String>>("\"x\"").expect("reads")
            )
            .expect("writes"),
            "\"x\""
        );
    }

    #[test]
    fn a_stand_in_is_a_defect_outside_a_node_input() {
        let mut g = builder();
        let fetch = g.task("fetch", fetch_call("a"));
        let caught =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| fetch.value().into_inner()));
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert!(defect.cause.contains("NODE_VALUE_USED_OUTSIDE_INPUT"));
    }

    struct Pipeline;

    impl Graph for Pipeline {
        const NAME: &'static str = "pipeline";
        const VERSION: u16 = 1;
        type Input = Fetch;
        type Output = String;
        const BODY_FACTS: BodyFacts = BodyFacts::written_by_workflow_attribute();
        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                Duration::from_secs(60),
                Fetch {
                    url: "check".to_owned(),
                },
            )
        }
        fn build(g: &mut GraphBuilder, input: Fetch) -> GraphEnd<String> {
            if input.url == "panic" {
                panic!("the builder panicked on this input");
            }
            let url = input.url.clone();
            let node = g.task(
                "fetch",
                NodeCall::<Fetch, String, NoError>::new("fetch", input),
            );
            match url.as_str() {
                "read a value" => drop(node.value().into_inner()),
                "read an outcome" => drop(node.outcome().into_inner()),
                _ => {}
            }
            g.end(&node, AllOf::new().completed(&node))
        }
    }

    fn context_with(plain_input: Option<&str>) -> GraphBuildContext {
        GraphBuildContext {
            workflow_run_id: Uuid::nil(),
            root_workflow_run_id: Uuid::nil(),
            parent_workflow_run_id: None,
            workflow_name: "pipeline".to_owned(),
            version: 1,
            origin: perennial_core::host::WorkflowRunOrigin::SentByCaller,
            root_origin: perennial_core::host::WorkflowRunOrigin::SentByCaller,
            depth: 0,
            plain_input: plain_input.map(|text| text.as_bytes().to_vec()),
            stored_input: Vec::new(),
        }
    }

    fn failure_message(failure: GraphBuildFailure) -> String {
        match failure {
            GraphBuildFailure::Raised(raised) => raised.message,
            other => panic!("expected a raised failure: {other:?}"),
        }
    }

    #[test]
    fn a_static_input_above_the_limit_stops_the_builder_of_a_run_and_goes_on_to_the_check() {
        let plain = serde_json::to_vec(&"x".repeat(2_000)).expect("JSON");
        let refused = plain_stored_json(&plain, StoredValueLimit::Bytes(1_024));
        assert!(refused.is_err(), "{refused:?}");
        let handed_on = plain_stored_json(&plain, StoredValueLimit::JudgedByTheCheck);
        assert_eq!(handed_on.map(|stored| stored.len()), Ok(plain.len() + 1));
    }

    #[test]
    fn run_graph_build_builds_from_a_decoded_input() {
        let specs = Arc::new(specs());
        let built = run_graph_build::<Pipeline>(&specs, &context_with(Some("{\"url\":\"a\"}")))
            .expect("built");
        assert_eq!(built.blueprint.nodes.len(), 1);
    }

    #[test]
    fn run_graph_build_refuses_an_opaque_input_an_unreadable_input_and_a_panic() {
        let specs = Arc::new(specs());
        let opaque = run_graph_build::<Pipeline>(&specs, &context_with(None)).expect_err("opaque");
        assert!(failure_message(opaque.failure).contains("opaque"));
        let unreadable = run_graph_build::<Pipeline>(&specs, &context_with(Some("{\"url\":1}")))
            .expect_err("unreadable");
        match unreadable.failure {
            GraphBuildFailure::InputUnreadable(unreadable) => {
                assert!(unreadable.cause.contains("invalid type"), "{unreadable:?}");
            }
            other => panic!("an input of another type is an unreadable record: {other:?}"),
        }
        let panicked =
            run_graph_build::<Pipeline>(&specs, &context_with(Some("{\"url\":\"panic\"}")))
                .expect_err("panic");
        assert_eq!(
            panicked.code,
            ClientCheckCode::GraphBuilderRaisedOnCheckInput
        );
        assert!(failure_message(panicked.failure).contains("the builder panicked"));
    }

    #[test]
    fn run_graph_build_gives_a_read_of_a_stand_in_its_own_code() {
        let specs = Arc::new(specs());
        for url in ["read a value", "read an outcome"] {
            let input = format!("{{\"url\":\"{url}\"}}");
            let stopped = run_graph_build::<Pipeline>(&specs, &context_with(Some(&input)))
                .expect_err("a stand-in has no value");
            assert_eq!(stopped.code, ClientCheckCode::NodeValueUsedOutsideInput);
            assert!(failure_message(stopped.failure).contains("into_inner"));
        }
    }

    #[test]
    fn the_origin_of_a_core_run_is_the_origin_of_the_client() {
        use perennial_core::host::{HookSubject, WorkflowRunOrigin as Core};
        assert!(matches!(
            workflow_run_origin_of(&Core::SentByCaller),
            Origin::SentByCaller
        ));
        let hook = Core::EndHookOf {
            run: Uuid::from_u128(5),
            subject: HookSubject::StepEnd { step: 3 },
        };
        assert!(matches!(
            workflow_run_origin_of(&hook),
            Origin::EndHookOf { step: Some(3), .. }
        ));
        let hook = Core::EndHookOf {
            run: Uuid::from_u128(5),
            subject: HookSubject::RunEnd,
        };
        assert!(matches!(
            workflow_run_origin_of(&hook),
            Origin::EndHookOf { step: None, .. }
        ));
    }
}
