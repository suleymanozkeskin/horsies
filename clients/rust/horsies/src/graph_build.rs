//! Graph workflow builder over `horsies_core::host::GraphBlueprint`.
//!
//! Translates `GraphBuilder` calls into dense 1-based `GraphNodeSpec` entries,
//! extracts `NodeOutcome` / `outcomes_of` placeholders from serialized node
//! inputs into `NodeInputBinding`s (with `CODEC_HEADER_PLAIN` static inputs),
//! and produces `GraphBlueprint` for both worker wake-ups and offline
//! `check_inputs` validation.

use std::any::Any;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use horsies_core::definitions::{EndHookDeadline, HookTargetSpec};
use horsies_core::host::{
    signal_match_key_digest, ChildAtParentEnd, GraphBlueprint, GraphBuildContext,
    GraphBuildFailure, GraphBuildUserError, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphJoinMember, GraphJoinRule, GraphJoinTree, GraphNodeKind, GraphNodeSpec,
    GraphSignalWaitNodeSpec, GraphSleepNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
    NodeInputBinding, GRAPH_JOIN_TREE_MAX_DEPTH,
};
use horsies_core::operations::wire::families::sends::values::{
    TaskSendDeadline, WorkflowStartDeadline,
};
use horsies_core::values::{
    encode_stored_bytes, CodecContext as CoreCodecContext, CodecRole as CoreCodecRole,
    CodecRoot as CoreCodecRoot,
};
use uuid::Uuid;

use crate::context::{
    ChildError, GraphBuilder, GraphEnd, Join, JoinNode, SignalReceived, SignalWaitNode, SleepNode,
    StepEndHookInput, WaitMember, WaitMemberKind, WorkNode,
};
use crate::definitions::{
    EndHook, Graph, HorsiesError, PublishedValue, TaskCall, TimeBound, Value, WorkflowCall,
};
use crate::error_codec::{OutcomePlaceholderMarker, OUTCOME_PLACEHOLDER_KEY};
use crate::registry::{Bound, CallSpecs, EndHookTargetData, KeyFn, RunLimitData, ScopeData};
use crate::runs::Origin;

static NEXT_BUILDER_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(
    clippy::enum_variant_names,
    reason = "names mirror v9 AllOf/AnyOf/QuorumOf joins"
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

/// Internal state of `horsies::GraphBuilder`.
#[derive(Debug)]
pub(crate) struct GraphBuilderInner {
    pub(crate) builder_id: u64,
    specs: Arc<CallSpecs>,
    pub(crate) origin: Origin,
    pub(crate) root_origin: Origin,
    nodes: Vec<GraphNodeSpec>,
    end_rule: Option<GraphEndRule>,
    error: Option<GraphBuildUserError>,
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
            end_rule: None,
            error: None,
        }
    }

    fn record_error(&mut self, message: impl Into<String>) {
        if self.error.is_none() {
            self.error = Some(GraphBuildUserError::new(message));
        }
    }

    fn next_step_seq(&mut self) -> i32 {
        match i32::try_from(self.nodes.len() + 1) {
            Ok(seq) => seq,
            Err(_) => {
                self.record_error("graph node count overflowed i32");
                i32::MAX
            }
        }
    }

    /// The core join tree of `join`. A tree deeper than one level past the core's bound is refused here (the core
    /// refuses a tree one level past its bound by its own check, so the user sees the core's check code).
    fn lower_join(&mut self, join: JoinData) -> GraphJoinTree {
        self.lower_join_at(join, 1)
    }

    fn lower_join_at(&mut self, join: JoinData, depth: usize) -> GraphJoinTree {
        let rule = match join.rule {
            JoinRuleData::AllOf => GraphJoinRule::AllOf,
            JoinRuleData::AnyOf => GraphJoinRule::AnyOf,
            JoinRuleData::QuorumOf(min) => match u16::try_from(min) {
                Ok(min_met) => GraphJoinRule::QuorumOf { min_met },
                Err(_) => {
                    self.record_error(format!(
                        "quorum min_completed {min} exceeds maximum {}",
                        u16::MAX
                    ));
                    GraphJoinRule::QuorumOf { min_met: u16::MAX }
                }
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
                        self.record_error(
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
                        self.record_error(format!(
                            "a join is nested deeper than {GRAPH_JOIN_TREE_MAX_DEPTH} levels"
                        ));
                        continue;
                    }
                    let tree = self.lower_join_at(nested, depth + 1);
                    members.push(GraphJoinMember::Join(Box::new(tree)));
                }
            }
        }
        GraphJoinTree { rule, members }
    }

    fn extract_inputs(
        &mut self,
        encoded: &Result<Vec<u8>, String>,
    ) -> (Option<Vec<u8>>, Vec<NodeInputBinding>) {
        let bytes = match encoded {
            Ok(bytes) => bytes,
            Err(cause) => {
                self.record_error(format!("node input does not encode as JSON: {cause}"));
                return (None, Vec::new());
            }
        };
        let value: serde_json::Value = match serde_json::from_slice(bytes) {
            Ok(value) => value,
            Err(cause) => {
                self.record_error(format!("node input JSON is malformed: {cause}"));
                return (None, Vec::new());
            }
        };

        let mut bindings = Vec::new();
        let static_val = match value {
            serde_json::Value::Object(map) => {
                let mut remaining = serde_json::Map::new();
                for (field, val) in map {
                    if let Some(marker) = parse_placeholder_marker(&val) {
                        if marker.builder_id != self.builder_id {
                            self.record_error(format!(
                                "field `{field}` references a node from another GraphBuilder"
                            ));
                        } else {
                            bindings.push(NodeInputBinding::NodeOutcome {
                                field,
                                source_step_seq: marker.step_seq,
                            });
                        }
                        continue;
                    }
                    if let serde_json::Value::Array(ref items) = val {
                        if !items.is_empty()
                            && items
                                .iter()
                                .all(|item| parse_placeholder_marker(item).is_some())
                        {
                            let mut seqs = Vec::with_capacity(items.len());
                            for item in items {
                                if let Some(marker) = parse_placeholder_marker(item) {
                                    if marker.builder_id != self.builder_id {
                                        self.record_error(format!(
                                            "field `{field}` references a node from another GraphBuilder"
                                        ));
                                    } else {
                                        seqs.push(marker.step_seq);
                                    }
                                }
                            }
                            bindings.push(NodeInputBinding::OutcomesOf {
                                field,
                                source_step_seqs: seqs,
                            });
                            continue;
                        }
                    }
                    if contains_placeholder(&val) {
                        self.record_error(format!(
                            "field `{field}` nests a node outcome stand-in inside another value"
                        ));
                        continue;
                    }
                    remaining.insert(field, val);
                }
                if !bindings.is_empty() && remaining.is_empty() {
                    None
                } else {
                    Some(serde_json::Value::Object(remaining))
                }
            }
            other => {
                if contains_placeholder(&other) {
                    self.record_error(
                        "node outcome stand-in may only be used in a top-level input struct field",
                    );
                    None
                } else {
                    Some(other)
                }
            }
        };

        let limit = self.specs.stored_value_limit;
        let static_input = match static_val {
            None => None,
            Some(val) => match plain_stored_json(&val, limit) {
                Ok(stored) => Some(stored),
                Err(cause) => {
                    self.record_error(cause);
                    None
                }
            },
        };
        (static_input, bindings)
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

    fn limit_fields_of(
        &mut self,
        limit: Option<&RunLimitData>,
        input: &dyn Any,
        bindings: &[NodeInputBinding],
    ) -> (Option<String>, Option<String>) {
        let Some(limit) = limit else {
            return (None, None);
        };
        let ScopeData::InputField { field, key } = &limit.scope else {
            return (None, None);
        };
        let field_name = (*field).to_owned();
        if bindings.iter().any(|b| b.field() == *field) {
            return (Some(field_name), None);
        }
        let key_text = match key {
            KeyFn::Text(extract) => extract(input),
            KeyFn::Int(extract) => extract(input).map(|v| v.to_string()),
        };
        (Some(field_name), key_text)
    }

    pub(crate) fn add_task<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: String,
        call: &TaskCall<In, T, E>,
        waits_for: Option<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, E>>>,
    ) -> WorkNode<T, E> {
        crate::error_codec::register_error::<E>();
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let (static_input, input_bindings) = self.extract_inputs(call.encoded_input());
        let end_hooks = self.hook_targets_of(hooks);

        let task_spec = self.specs.task(call.task_name());
        let max_attempts = task_spec
            .map(|spec| crate::link::narrowed::<_, i16>("graph_build.rs", spec.max_attempts))
            .unwrap_or(1);
        let run_limit = task_spec.and_then(|spec| spec.run_limit.clone());
        let (run_limit_key_field, static_limit_key_text) =
            self.limit_fields_of(run_limit.as_ref(), call.input(), &input_bindings);

        let opts = call.options();
        if opts.delay.is_some() {
            self.record_error("graph task nodes do not accept a delay option (use a sleep node)");
        }
        if opts.retention.is_some() {
            self.record_error("graph task nodes inherit the workflow's retention");
        }
        let deadline: Option<TaskSendDeadline> = opts
            .deadline
            .as_ref()
            .map(crate::calls_durable::task_deadline_of);

        let spec = GraphTaskNodeSpec {
            task_name: call.task_name().to_owned(),
            queue_override: opts.queue.map(|q| q.name().to_owned()),
            priority_override: opts.priority.map(i16::from),
            max_attempts,
            static_input,
            input_bindings,
            publish_as: None,
            end_hooks,
            run_limit_key_field,
            static_limit_key_text,
            deadline,
        };
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::Task(spec),
            waits_for,
        });
        WorkNode::new(self.builder_id, step_seq, node_id)
    }

    pub(crate) fn add_child<In: Value, T: Value, E: HorsiesError>(
        &mut self,
        node_id: String,
        call: &WorkflowCall<In, T, E>,
        waits_for: Option<Join>,
        hooks: impl IntoIterator<Item = EndHook<StepEndHookInput<In, T, ChildError<E>>>>,
    ) -> WorkNode<T, ChildError<E>> {
        crate::error_codec::register_error::<E>();
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let (static_input, input_bindings) = self.extract_inputs(call.encoded_input());
        let end_hooks = self.hook_targets_of(hooks);

        let version_i16 = match i16::try_from(call.workflow_version()) {
            Ok(v) if v >= 1 => Some(v),
            _ => {
                self.record_error(format!(
                    "child workflow version {} is outside 1..=32,767",
                    call.workflow_version()
                ));
                None
            }
        };
        let wf_spec = self
            .specs
            .workflow(call.workflow_name(), call.workflow_version());
        let run_limit = wf_spec.and_then(|spec| spec.run_limit.clone());
        let (run_limit_key_field, static_limit_key_text) =
            self.limit_fields_of(run_limit.as_ref(), call.input(), &input_bindings);

        let opts = call.options();
        if opts.delay.is_some() {
            self.record_error("graph child nodes do not accept a delay option (use a sleep node)");
        }
        if opts.retention.is_some() {
            self.record_error("graph child nodes inherit the workflow's retention");
        }
        let deadline = match opts.deadline {
            Some(duration) => WorkflowStartDeadline::AfterDue(duration),
            None => WorkflowStartDeadline::OfVersion,
        };

        let spec = GraphChildNodeSpec {
            workflow_name: call.workflow_name().to_owned(),
            version: version_i16,
            priority_override: opts.priority.map(i16::from),
            static_input,
            input_bindings,
            publish_as: None,
            end_hooks,
            when_parent_ends: ChildAtParentEnd::Cancel,
            run_limit_key_field,
            static_limit_key_text,
            deadline,
        };
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::ChildWorkflow(spec),
            waits_for,
        });
        WorkNode::new(self.builder_id, step_seq, node_id)
    }

    pub(crate) fn add_signal_wait<P>(
        &mut self,
        node_id: String,
        arrival: WaitMember<SignalReceived<P, std::convert::Infallible>>,
        until: &impl TimeBound,
        waits_for: Option<Join>,
    ) -> SignalWaitNode<P> {
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let (signal_name, match_key_digest) = match arrival.kind {
            WaitMemberKind::Signal { name, match_key } => (
                name.to_owned(),
                match_key.as_deref().map(signal_match_key_digest),
            ),
            other => {
                self.record_error(format!(
                    "graph signal_wait requires a signal arrival, got {other:?}"
                ));
                (String::new(), None)
            }
        };
        let spec = GraphSignalWaitNodeSpec {
            signal_name,
            match_key_digest,
            until: timer_target_of(crate::definitions::bound_of(until)),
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

    pub(crate) fn add_sleep(
        &mut self,
        node_id: String,
        until: &impl TimeBound,
        waits_for: Option<Join>,
    ) -> SleepNode {
        let step_seq = self.next_step_seq();
        let waits_for = waits_for.map(|join| self.lower_join(join.into_data()));
        let target = timer_target_of(crate::definitions::bound_of(until));
        self.nodes.push(GraphNodeSpec {
            step_seq,
            node_id: node_id.clone(),
            kind: GraphNodeKind::Sleep(GraphSleepNodeSpec { target }),
            waits_for,
        });
        SleepNode::new(self.builder_id, step_seq, node_id)
    }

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

    pub(crate) fn set_publish_as<T, E>(&mut self, node: &WorkNode<T, E>, value: PublishedValue<T>) {
        if node.builder_id() != self.builder_id {
            self.record_error("publish_as references a node from another GraphBuilder");
            return;
        }
        let Some(spec) = self
            .nodes
            .iter_mut()
            .find(|n| n.step_seq == node.step_seq())
        else {
            self.record_error(format!(
                "publish_as could not find node `{}`",
                node.node_id()
            ));
            return;
        };
        let name = Some(value.name().to_owned());
        match &mut spec.kind {
            GraphNodeKind::Task(task) => task.publish_as = name,
            GraphNodeKind::ChildWorkflow(child) => child.publish_as = name,
            GraphNodeKind::SignalWait(wait) => wait.publish_as = name,
            GraphNodeKind::Sleep(_) | GraphNodeKind::Join => {
                self.record_error("publish_as is only valid on a work node");
            }
        }
    }

    pub(crate) fn set_end<T, E>(
        &mut self,
        output: &WorkNode<T, E>,
        completes_when: Join,
    ) -> GraphEnd<T> {
        if output.builder_id() != self.builder_id {
            self.record_error("end references an output node from another GraphBuilder");
        }
        let completes_when = self.lower_join(completes_when.into_data());
        self.end_rule = Some(GraphEndRule::new(Some(output.step_seq()), completes_when));
        GraphEnd::new(self.builder_id, output.step_seq())
    }

    pub(crate) fn finish<T>(
        &mut self,
        end: &GraphEnd<T>,
    ) -> Result<GraphBlueprint, GraphBuildUserError> {
        if let Some(err) = self.error.take() {
            return Err(err);
        }
        if end.builder_id() != self.builder_id {
            return Err(GraphBuildUserError::new(
                "GraphEnd was created by a different GraphBuilder",
            ));
        }
        let Some(end_rule) = self.end_rule.take() else {
            return Err(GraphBuildUserError::new(
                "graph builder did not call g.end(...)",
            ));
        };
        Ok(GraphBlueprint {
            nodes: std::mem::take(&mut self.nodes),
            end: end_rule,
        })
    }
}

fn timer_target_of(bound: Bound) -> GraphTimerTarget {
    match bound {
        Bound::After(duration) => GraphTimerTarget::after_duration(duration),
        Bound::At(instant) => GraphTimerTarget::until(instant),
    }
}

fn plain_stored_json(val: &serde_json::Value, max_stored_bytes: usize) -> Result<Vec<u8>, String> {
    let plain = serde_json::to_vec(val)
        .map_err(|cause| format!("static node input did not encode as JSON: {cause}"))?;
    let ctx = CoreCodecContext::new(
        CoreCodecRole::Input,
        CoreCodecRoot::WorkflowRun(horsies_core::refusal::WorkflowRunId::new(Uuid::nil())),
    );
    encode_stored_bytes(None, &plain, &ctx, Some(max_stored_bytes))
        .map_err(|cause| format!("static node input exceeds stored value limits: {cause}"))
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
        _ => false,
    }
}

/// Runs `D::build` synchronously with `catch_unwind`, used by both the worker
/// `GraphBuilder` implementation and offline `check_inputs` compilation.
pub(crate) fn run_graph_build<D: Graph>(
    specs: &Arc<CallSpecs>,
    ctx: &GraphBuildContext,
) -> Result<GraphBlueprint, GraphBuildFailure> {
    let plain_bytes = ctx.plain_input.as_deref().ok_or_else(|| {
        GraphBuildFailure::Raised(GraphBuildUserError::new(
            "graph input is opaque (missing decoded plain_input)",
        ))
    })?;
    let input: D::Input = serde_json::from_slice(plain_bytes).map_err(|cause| {
        GraphBuildFailure::Raised(GraphBuildUserError::new(format!(
            "graph input did not decode: {cause}"
        )))
    })?;
    let origin = crate::convert::workflow_run_origin_of(&ctx.origin);
    let root_origin = crate::convert::workflow_run_origin_of(&ctx.root_origin);
    let mut builder = GraphBuilder::new(Arc::clone(specs), origin, root_origin);
    let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let end = D::build(&mut builder, input);
        builder.finish(&end)
    }));
    match built {
        Ok(Ok(blueprint)) => Ok(blueprint),
        Ok(Err(user_err)) => Err(GraphBuildFailure::Raised(user_err)),
        Err(panic_payload) => {
            let msg = if let Some(s) = panic_payload.downcast_ref::<&str>() {
                (*s).to_owned()
            } else if let Some(s) = panic_payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "graph builder panicked".to_owned()
            };
            Err(GraphBuildFailure::Raised(GraphBuildUserError::new(msg)))
        }
    }
}
