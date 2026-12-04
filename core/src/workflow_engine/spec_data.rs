//! A built workflow spec as data: the form in which a client that keeps its
//! workflow DSL in its own language (the Python client) sends a spec to the
//! core.
//!
//! The client builds and checks the spec with its DSL, then sends the facts
//! that the workflow row and the node rows store, as JSON text. The core
//! parses the text into a [`ClientSpec`] and builds the rows from it, as it
//! does for a spec of the Rust client. `horsies-codegen` renders the types as
//! frozen dataclasses in `_catalog/workflow_spec.py`
//! ([`crate::manifest_schema::WORKFLOW_SPEC_DATA`]).
//!
//! Rules:
//! - No field has a default, and an unknown field is refused.
//! - Each node is at its index: `nodes[i].index == i`. Every index that the
//!   spec names (dependencies, `args_from`, the output, the success policy)
//!   names a node of the spec.
//! - The `dependencies` of a node name each node at most once, in any order.
//! - The tolerance of a node (`allow_failed_dependencies`) is `NONE`, `ALL`,
//!   or `ONLY` with a list of node indexes: not empty, strictly ascending,
//!   each a node of the spec and a dependency of the node. `ONLY` needs join
//!   `ALL`.
//! - The task options of a task node are the client's text, with the node's
//!   deadline already merged into them (`good_until`), as the node row stores
//!   them.
//! - The retention class of each task queue is the class that the client's
//!   queue mapping gives it, as for a send: `queue_classes` holds every queue
//!   of the task nodes and of their actions, and no other queue.
//! - A task node declares its action in `if_run_does_not_complete`: `NONE`,
//!   or `ACTION` with the facts that [`ActionDeclaration::check`] accepts.
//!   A sub-workflow node has no such member.
//!
//! A text that the parse refuses is a defect of the client, not a user
//! error: the client refuses user errors when it builds the spec. The
//! refusal names the field path and never a value.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::Deserialize;

use crate::core::config::bounded::BoundedU32;
use crate::core::workflow::context::ACTION_META_KWARG;
use crate::core::workflow::node::{
    ActionDeclaration, ActionDeclarationRefused, ActionFacts, AnyNode, FailedDependencyTolerance,
    JoinType, NodeAction, SubWorkflowParameters, ToleratedDependencies,
};
use crate::core::workflow::policy::{SuccessCase, SuccessPolicy};
use crate::core::workflow::spec::MAX_WORKFLOW_NODES;
use crate::core::{OnError, WorkflowSpec};
use crate::manifest::parse_manifest;
use crate::manifest_schema::{IntBound, ManifestValue, ValueType};
use crate::scheduler_manifest::RetentionClassKey;
use crate::worker_manifest::QueuePriority;
use crate::workflow_engine::child_spec::ClientSpec;

/// The one spec data version this core reads. Version 1 held the tolerance
/// of a node as a boolean, the body kind `SUB_WORKFLOW` and the member
/// `workflow_context_from`; version 2 holds [`SpecAllowFailed`], the body
/// kind `CHILD_GRAPH` and the member `graph_context_from`.
pub const WORKFLOW_SPEC_DATA_VERSION: u32 = 2;

/// The largest node index of a spec.
const MAX_NODE_INDEX: u32 = MAX_WORKFLOW_NODES as u32 - 1;

/// A spec that the parse refused. Nothing was written.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("workflow spec data refused at {field_path}: {cause}")]
pub struct SpecDataRefused {
    /// The path of the field, for example `nodes[2].dependencies[0]`, or
    /// `.` for the document itself.
    pub field_path: String,
    /// What is wrong; never the value.
    pub cause: String,
}

impl SpecDataRefused {
    fn at(field_path: String, cause: impl Into<String>) -> Self {
        Self {
            field_path,
            cause: cause.into(),
        }
    }
}

/// The spec data version. Only the parser constructs it, and it accepts
/// only [`WORKFLOW_SPEC_DATA_VERSION`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct SpecDataVersion(BoundedU32<WORKFLOW_SPEC_DATA_VERSION, WORKFLOW_SPEC_DATA_VERSION>);

impl ManifestValue for SpecDataVersion {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "SPEC_DATA_VERSION",
        min: WORKFLOW_SPEC_DATA_VERSION as u64,
        max: WORKFLOW_SPEC_DATA_VERSION as u64,
    });
}

/// The index of a node in its spec: 0 to `MAX_WORKFLOW_NODES - 1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct NodeIndex(BoundedU32<0, MAX_NODE_INDEX>);

impl NodeIndex {
    /// The index as a position in the node list.
    fn position(self) -> usize {
        // At most `MAX_NODE_INDEX`, which fits every `usize` of a target the
        // core builds for.
        self.0.get() as usize
    }
}

impl ManifestValue for NodeIndex {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "NODE_INDEX",
        min: 0,
        max: MAX_NODE_INDEX as u64,
    });
}

/// The successes that a quorum join needs: 1 to `MAX_WORKFLOW_NODES - 1`
/// (at most the dependencies of the node).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct MinSuccess(BoundedU32<1, MAX_NODE_INDEX>);

impl ManifestValue for MinSuccess {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "MIN_SUCCESS",
        min: 1,
        max: MAX_NODE_INDEX as u64,
    });
}

/// A built workflow spec: the facts that its workflow row and its node rows
/// store.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkflowSpecData {
    /// Always `SPEC_DATA_VERSION`, the one version this core reads.
    pub data_version: SpecDataVersion,
    /// The workflow name.
    pub name: String,
    pub definition_key: SpecDefinitionKey,
    pub on_error: SpecOnError,
    pub output: SpecOutput,
    pub success_policy: SpecSuccessPolicy,
    /// The retention class key of each queue of the task nodes, as the
    /// client's queue mapping resolves it: `forever`, or
    /// `standard_<days>d`.
    pub queue_classes: BTreeMap<String, RetentionClassKey>,
    /// The nodes, each at its index.
    pub nodes: Vec<SpecNode>,
}

/// The stable definition key of the workflow.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecDefinitionKey {
    /// The spec has a definition key.
    Keyed { key: String },
    /// The spec has none. A start refuses such a spec; a child built by its
    /// definition may have none.
    Unkeyed,
}

/// What a failed node does to its workflow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SpecOnError {
    /// The workflow fails.
    Fail,
    /// The workflow pauses.
    Pause,
}

/// The node whose result is the workflow's result.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecOutput {
    /// The result of the node at `index`.
    Node { index: NodeIndex },
    /// The workflow has no output node.
    NoOutput,
}

/// When the workflow succeeds.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecSuccessPolicy {
    /// The workflow succeeds when one case has every required node
    /// COMPLETED; the `optional` nodes may fail.
    Cases {
        cases: Vec<SpecSuccessCase>,
        optional: Vec<NodeIndex>,
    },
    /// The default rule: every node succeeds.
    NoPolicy,
}

/// One case of a success policy.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(deny_unknown_fields)]
pub struct SpecSuccessCase {
    /// The nodes that must be COMPLETED.
    pub required: Vec<NodeIndex>,
}

/// One node of the spec.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(deny_unknown_fields)]
pub struct SpecNode {
    /// The position of the node in the spec.
    pub index: NodeIndex,
    /// The node id, unique in the spec.
    pub node_id: String,
    /// The task name of a task node; the child workflow's name of a
    /// sub-workflow node.
    pub task_name: String,
    /// The node input as one JSON value; the row stores the text as
    /// written.
    pub input_json: String,
    /// The nodes that this node waits for.
    pub dependencies: Vec<NodeIndex>,
    /// The input members that take the result of a dependency, by member
    /// name.
    pub args_from: BTreeMap<String, NodeIndex>,
    /// The node ids of the dependencies whose results the node's graph
    /// context takes; empty when the node takes no context.
    pub graph_context_from: Vec<String>,
    /// Which dependencies that ended FAILED or SKIPPED the node runs after.
    pub allow_failed_dependencies: SpecAllowFailed,
    pub join: SpecJoin,
    pub body: SpecNodeBody,
}

/// Which dependencies that ended FAILED or SKIPPED a node runs after. Only
/// join `ALL` reads it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecAllowFailed {
    /// A failed or skipped dependency skips the node.
    None,
    /// The node runs after every dependency ended, failed or skipped ones
    /// included.
    All,
    /// The listed dependencies are tolerated; every other dependency is
    /// strict. The list is not empty, strictly ascending, and names
    /// dependencies of the node; `ONLY` needs join `ALL`.
    Only { dependencies: Vec<NodeIndex> },
}

/// When a node with dependencies becomes ready.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecJoin {
    /// Every dependency is terminal.
    All,
    /// One dependency is COMPLETED.
    Any,
    /// `min_success` dependencies are COMPLETED.
    Quorum { min_success: MinSuccess },
}

/// What a node runs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecNodeBody {
    /// A task.
    Task {
        /// The queue of the task, resolved from the client's queue config.
        queue: String,
        /// The priority on that queue: 1 is claimed first, 100 last.
        priority: QueuePriority,
        task_options: SpecTaskOptions,
        /// The action that runs if the run does not complete.
        if_run_does_not_complete: SpecNodeAction,
    },
    /// A child graph: the kind equals the stored `node_kind` `CHILD_GRAPH`.
    ChildGraph {
        /// The definition key that resolves the child.
        definition_key: String,
        params: SpecSubWorkflowParams,
    },
}

/// The task options of a task node.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecTaskOptions {
    /// The options text as the node row stores it: the text that the client
    /// encoded when the task was defined, with the node's deadline merged.
    Encoded { json: String },
    /// The task has no options and the node no deadline.
    NoOptions,
}

/// The action of a task node: a task that runs if the run does not
/// complete.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SpecNodeAction {
    /// The node declares no action.
    None,
    /// The node declares an action.
    Action {
        /// The task name of the action.
        task_name: String,
        /// The parameter of the action task that takes the node's output.
        output_parameter: String,
        /// The fixed arguments of the action as one JSON object; the row
        /// stores the text as written.
        bound_arguments_json: String,
        /// The queue of the action task, resolved from the client's queue
        /// config.
        queue: String,
        /// The priority on that queue: 1 is claimed first, 100 last.
        priority: QueuePriority,
        /// The task options of the action task; they hold no deadline.
        task_options: SpecTaskOptions,
    },
}

/// Whether a sub-workflow node gives its child params for the child's
/// build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, horsies_core_derive::ManifestSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SpecSubWorkflowParams {
    /// The node gives params.
    Given,
    /// The node gives none.
    NotGiven,
}

/// Parse the JSON text of a [`WorkflowSpecData`] into the spec the core
/// builds rows from.
///
/// Pure: no I/O. Errors: [`SpecDataRefused`] with the field path for a text
/// that does not parse, an unknown or missing field, a value outside its
/// bounds, a node away from its index, an index that names no node, a
/// dependency that names the node of an earlier dependency of its node, a
/// tolerance that its rules refuse ([`ToleranceRefused`]), an action that
/// [`ActionDeclaration::check`] refuses, and a task queue without a class or
/// a class of no task queue. The queue of an action is a task queue.
pub fn parse_workflow_spec_data(text: &str) -> Result<ClientSpec, SpecDataRefused> {
    let data: WorkflowSpecData = parse_manifest(text).map_err(|refused| SpecDataRefused {
        field_path: refused.field_path,
        cause: refused.cause,
    })?;
    data.into_client_spec()
}

impl WorkflowSpecData {
    /// The spec and its queue classes, after the checks that the field types
    /// cannot hold. Errors: as [`parse_workflow_spec_data`].
    fn into_client_spec(self) -> Result<ClientSpec, SpecDataRefused> {
        let node_count = self.nodes.len();
        let output_index = match self.output {
            SpecOutput::Node { index } => {
                Some(named_node(index, node_count, "output.index".to_owned())?)
            }
            SpecOutput::NoOutput => None,
        };
        let success_policy = success_policy(self.success_policy, node_count)?;
        let mut task_queues: BTreeMap<String, ()> = BTreeMap::new();
        let mut tasks = Vec::with_capacity(node_count);
        for (position, node) in self.nodes.into_iter().enumerate() {
            let any_node = any_node(position, node, node_count)?;
            if let Some(queue) = &any_node.queue {
                task_queues.insert(queue.clone(), ());
            }
            match &any_node.action {
                NodeAction::Declared(declaration) => {
                    task_queues.insert(declaration.queue().to_owned(), ());
                }
                NodeAction::None => {}
            }
            tasks.push(any_node);
        }
        let queue_classes = queue_classes(self.queue_classes, &task_queues)?;
        let spec = WorkflowSpec {
            name: self.name,
            definition_key: match self.definition_key {
                SpecDefinitionKey::Keyed { key } => Some(key),
                SpecDefinitionKey::Unkeyed => None,
            },
            tasks,
            on_error: match self.on_error {
                SpecOnError::Fail => OnError::Fail,
                SpecOnError::Pause => OnError::Pause,
            },
            output_index,
            success_policy,
        };
        Ok(ClientSpec::new(spec, queue_classes))
    }
}

/// The position of `index` when it names one of the `node_count` nodes.
fn named_node(
    index: NodeIndex,
    node_count: usize,
    field_path: String,
) -> Result<usize, SpecDataRefused> {
    let position = index.position();
    match position < node_count {
        true => Ok(position),
        false => Err(SpecDataRefused::at(
            field_path,
            format!("names no node of the spec, which has {node_count} nodes"),
        )),
    }
}

/// The positions of `indexes`, each naming a node.
fn named_nodes(
    indexes: Vec<NodeIndex>,
    node_count: usize,
    field_path: &str,
) -> Result<Vec<usize>, SpecDataRefused> {
    indexes
        .into_iter()
        .enumerate()
        .map(|(item, index)| named_node(index, node_count, format!("{field_path}[{item}]")))
        .collect()
}

/// The positions of a node's `dependencies`, in the given order.
///
/// Pure. Outcomes: `Ok` with one position per item; `Err(SpecDataRefused)` at
/// `{field_path}[k]` for the first item `k` that names no node, or that names
/// the node of an earlier item. Readiness counts the items of the list
/// against the node rows of the dependencies, so a repeat would leave the
/// node waiting for ever. It does not sort the list: the start fingerprint
/// holds the given order.
fn dependency_positions(
    indexes: Vec<NodeIndex>,
    node_count: usize,
    field_path: &str,
) -> Result<Vec<usize>, SpecDataRefused> {
    let mut named: HashSet<usize> = HashSet::with_capacity(indexes.len());
    let mut positions = Vec::with_capacity(indexes.len());
    for (item, index) in indexes.into_iter().enumerate() {
        let item_path = format!("{field_path}[{item}]");
        let position = named_node(index, node_count, item_path.clone())?;
        if !named.insert(position) {
            return Err(SpecDataRefused::at(
                item_path,
                "names the node of an earlier dependency",
            ));
        }
        positions.push(position);
    }
    Ok(positions)
}

/// The core's success policy of the data. An empty `optional` list is no
/// optional list, as the client's stored form has none.
fn success_policy(
    policy: SpecSuccessPolicy,
    node_count: usize,
) -> Result<Option<SuccessPolicy>, SpecDataRefused> {
    match policy {
        SpecSuccessPolicy::NoPolicy => Ok(None),
        SpecSuccessPolicy::Cases { cases, optional } => {
            let cases = cases
                .into_iter()
                .enumerate()
                .map(|(item, case)| {
                    Ok(SuccessCase {
                        required_indices: named_nodes(
                            case.required,
                            node_count,
                            &format!("success_policy.cases[{item}].required"),
                        )?,
                    })
                })
                .collect::<Result<Vec<SuccessCase>, SpecDataRefused>>()?;
            let optional = named_nodes(optional, node_count, "success_policy.optional")?;
            Ok(Some(SuccessPolicy {
                cases,
                optional_indices: match optional.is_empty() {
                    true => None,
                    false => Some(optional),
                },
            }))
        }
    }
}

/// The core node of the data node at `position`.
fn any_node(
    position: usize,
    node: SpecNode,
    node_count: usize,
) -> Result<AnyNode, SpecDataRefused> {
    let path = format!("nodes[{position}]");
    if node.index.position() != position {
        return Err(SpecDataRefused::at(
            format!("{path}.index"),
            "a node is not at its index",
        ));
    }
    let dependencies = dependency_positions(
        node.dependencies,
        node_count,
        &format!("{path}.dependencies"),
    )?;
    let tolerance_path = format!("{path}.allow_failed_dependencies");
    let allow_failed_dependencies = failed_dependency_tolerance(
        node.allow_failed_dependencies,
        &node.join,
        &dependencies,
        node_count,
    )
    .map_err(|refused| refused.at(&tolerance_path))?;
    let args_from = node
        .args_from
        .into_iter()
        .map(|(member, index)| {
            let field_path = format!("{path}.args_from.{member}");
            named_node(index, node_count, field_path).map(|source| (member, source))
        })
        .collect::<Result<HashMap<String, usize>, SpecDataRefused>>()?;
    let (join, min_success) = match node.join {
        SpecJoin::All => (JoinType::All, None),
        SpecJoin::Any => (JoinType::Any, None),
        // At most `MAX_NODE_INDEX`, which fits an `i32`.
        SpecJoin::Quorum { min_success } => (JoinType::Quorum, Some(min_success.0.get() as i32)),
    };
    let body = NodeBody::of(node.body, &format!("{path}.body.if_run_does_not_complete"))?;
    Ok(AnyNode {
        task_name: node.task_name,
        input_json: node.input_json,
        dependencies,
        args_from,
        workflow_context_from: match node.graph_context_from.is_empty() {
            true => None,
            false => Some(node.graph_context_from),
        },
        queue: body.queue,
        priority: body.priority,
        allow_failed_dependencies,
        join,
        min_success,
        // The deadline is merged into the task options already.
        good_until: None,
        index: position,
        node_id: Some(node.node_id),
        task_options_json: body.task_options_json,
        is_subworkflow: body.is_subworkflow,
        sub_definition_key: body.sub_definition_key,
        sub_workflow_params: body.sub_workflow_params,
        action: body.action,
    })
}

/// A tolerance that the parse refuses. [`ToleranceRefused::at`] gives the
/// refusal at the field path of the node's tolerance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ToleranceRefused {
    /// `ONLY` lists no dependency.
    EmptyList,
    /// The item is not above the item before it (a repeat or a descent).
    NotAscending { item: usize },
    /// The item names no node of the spec.
    NamesNoNode { item: usize, node_count: usize },
    /// The item names a node that is not a dependency of the node.
    NotADependency { item: usize },
    /// `ONLY` on a join other than `ALL`.
    OnlyWithoutJoinAll { join: OtherJoin },
}

/// A join on which `ONLY` is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OtherJoin {
    Any,
    Quorum,
}

impl ToleranceRefused {
    /// The refusal at `tolerance_path`, the path of the node's
    /// `allow_failed_dependencies`. Pure.
    fn at(self, tolerance_path: &str) -> SpecDataRefused {
        let list_path = format!("{tolerance_path}.dependencies");
        match self {
            Self::EmptyList => {
                SpecDataRefused::at(list_path, "is empty: ONLY lists at least one dependency")
            }
            Self::NotAscending { item } => SpecDataRefused::at(
                format!("{list_path}[{item}]"),
                "is not above the index before it",
            ),
            Self::NamesNoNode { item, node_count } => SpecDataRefused::at(
                format!("{list_path}[{item}]"),
                format!("names no node of the spec, which has {node_count} nodes"),
            ),
            Self::NotADependency { item } => SpecDataRefused::at(
                format!("{list_path}[{item}]"),
                "is not a dependency of the node",
            ),
            Self::OnlyWithoutJoinAll { join } => SpecDataRefused::at(
                tolerance_path.to_owned(),
                match join {
                    OtherJoin::Any => "ONLY is valid only with join ALL, not ANY",
                    OtherJoin::Quorum => "ONLY is valid only with join ALL, not QUORUM",
                },
            ),
        }
    }
}

/// The core tolerance of a data node with `join`, whose dependencies are at
/// `node_dependencies` in a spec of `node_count` nodes.
///
/// Pure. Outcomes: `Ok` for `NONE` and `ALL` on any join and for `ONLY` on
/// join `ALL` with a list that [`tolerated_dependencies`] reads;
/// [`ToleranceRefused::OnlyWithoutJoinAll`] for `ONLY` on join `ANY` or
/// `QUORUM`; the refusals of the list. It does not sort or dedupe the list.
fn failed_dependency_tolerance(
    allow_failed: SpecAllowFailed,
    join: &SpecJoin,
    node_dependencies: &[usize],
    node_count: usize,
) -> Result<FailedDependencyTolerance, ToleranceRefused> {
    match (allow_failed, join) {
        (SpecAllowFailed::None, _) => Ok(FailedDependencyTolerance::None),
        (SpecAllowFailed::All, _) => Ok(FailedDependencyTolerance::All),
        (SpecAllowFailed::Only { dependencies }, SpecJoin::All) => {
            tolerated_dependencies(dependencies, node_dependencies, node_count)
                .map(FailedDependencyTolerance::Only)
        }
        (SpecAllowFailed::Only { .. }, SpecJoin::Any) => {
            Err(ToleranceRefused::OnlyWithoutJoinAll {
                join: OtherJoin::Any,
            })
        }
        (SpecAllowFailed::Only { .. }, SpecJoin::Quorum { .. }) => {
            Err(ToleranceRefused::OnlyWithoutJoinAll {
                join: OtherJoin::Quorum,
            })
        }
    }
}

/// The tolerated list of an `ONLY` tolerance: `listed`, each item checked in
/// list order against the item before it, the `node_count` nodes of the spec
/// and `node_dependencies`.
///
/// Pure. Outcomes: `Ok`; [`ToleranceRefused::EmptyList`]; the first refusal
/// of [`tolerated_item`]. The walk reads each item once and stops at the
/// first refusal: a list that is strictly ascending over the node indexes
/// 0 to 9,999 holds at most 10,000 items. Serde reads the whole list before
/// the walk; only the size of the text bounds that read, as for the
/// node-level `dependencies`.
fn tolerated_dependencies(
    listed: Vec<NodeIndex>,
    node_dependencies: &[usize],
    node_count: usize,
) -> Result<ToleratedDependencies, ToleranceRefused> {
    if listed.is_empty() {
        return Err(ToleranceRefused::EmptyList);
    }
    let dependencies: HashSet<usize> = node_dependencies.iter().copied().collect();
    let mut positions: Vec<usize> = Vec::with_capacity(listed.len());
    for (item, index) in listed.into_iter().enumerate() {
        let position = index.position();
        tolerated_item(
            item,
            position,
            positions.last().copied(),
            &dependencies,
            node_count,
        )?;
        positions.push(position);
    }
    Ok(ToleratedDependencies::of_parsed(positions))
}

/// Rules of one item of an `ONLY` list, in this order: above the item
/// before it (`previous`), a node of the spec, a dependency of the node.
///
/// Pure. Outcomes: `Ok(())`; [`ToleranceRefused::NotAscending`];
/// [`ToleranceRefused::NamesNoNode`]; [`ToleranceRefused::NotADependency`].
fn tolerated_item(
    item: usize,
    position: usize,
    previous: Option<usize>,
    node_dependencies: &HashSet<usize>,
    node_count: usize,
) -> Result<(), ToleranceRefused> {
    if previous.is_some_and(|previous| position <= previous) {
        return Err(ToleranceRefused::NotAscending { item });
    }
    if position >= node_count {
        return Err(ToleranceRefused::NamesNoNode { item, node_count });
    }
    if !node_dependencies.contains(&position) {
        return Err(ToleranceRefused::NotADependency { item });
    }
    Ok(())
}

/// The fields of a core node that the body of a data node sets.
struct NodeBody {
    queue: Option<String>,
    priority: Option<i32>,
    task_options_json: Option<String>,
    is_subworkflow: bool,
    sub_definition_key: Option<String>,
    sub_workflow_params: SubWorkflowParameters,
    action: NodeAction,
}

impl NodeBody {
    /// The core fields of `body`. `action_path` is the field path of the
    /// action member of a task body.
    ///
    /// Pure. Errors: [`SpecDataRefused`] for an action that
    /// [`ActionDeclaration::check`] refuses ([`node_action`]).
    fn of(body: SpecNodeBody, action_path: &str) -> Result<Self, SpecDataRefused> {
        match body {
            SpecNodeBody::Task {
                queue,
                priority,
                task_options,
                if_run_does_not_complete,
            } => Ok(Self {
                queue: Some(queue),
                // At most `MAX_QUEUE_PRIORITY` (100), which fits an `i32`.
                priority: Some(priority.0.get() as i32),
                task_options_json: options_text(task_options),
                is_subworkflow: false,
                sub_definition_key: None,
                sub_workflow_params: SubWorkflowParameters::NotGiven,
                action: node_action(if_run_does_not_complete, action_path)?,
            }),
            SpecNodeBody::ChildGraph {
                definition_key,
                params,
            } => Ok(Self {
                queue: None,
                priority: None,
                task_options_json: None,
                is_subworkflow: true,
                sub_definition_key: Some(definition_key),
                sub_workflow_params: match params {
                    SpecSubWorkflowParams::Given => SubWorkflowParameters::Given,
                    SpecSubWorkflowParams::NotGiven => SubWorkflowParameters::NotGiven,
                },
                action: NodeAction::None,
            }),
        }
    }
}

/// The options text of `options`, or `None` for no options. Pure.
fn options_text(options: SpecTaskOptions) -> Option<String> {
    match options {
        SpecTaskOptions::Encoded { json } => Some(json),
        SpecTaskOptions::NoOptions => None,
    }
}

/// The core action of the data action at `path`
/// (`nodes[i].body.if_run_does_not_complete`).
///
/// Pure. Outcomes: `Ok(NodeAction::None)` for `NONE`;
/// `Ok(NodeAction::Declared)` for an `ACTION` that
/// [`ActionDeclaration::check`] accepts; `Err(SpecDataRefused)` at the field
/// path of the first refused fact ([`action_refusal_path`]).
fn node_action(action: SpecNodeAction, path: &str) -> Result<NodeAction, SpecDataRefused> {
    match action {
        SpecNodeAction::None => Ok(NodeAction::None),
        SpecNodeAction::Action {
            task_name,
            output_parameter,
            bound_arguments_json,
            queue,
            priority,
            task_options,
        } => ActionDeclaration::check(ActionFacts {
            task_name,
            output_parameter,
            bound_arguments_json,
            queue,
            // At most `MAX_QUEUE_PRIORITY` (100), which fits an `i32`.
            priority: priority.0.get() as i32,
            task_options_json: options_text(task_options),
        })
        .map(NodeAction::Declared)
        .map_err(|refused| {
            SpecDataRefused::at(action_refusal_path(&refused, path), refused.to_string())
        }),
    }
}

/// The field path of an action refusal under the action at `path`. Pure.
fn action_refusal_path(refused: &ActionDeclarationRefused, path: &str) -> String {
    match refused {
        ActionDeclarationRefused::TaskNameEmpty
        | ActionDeclarationRefused::TaskNameOverBound { .. } => format!("{path}.task_name"),
        ActionDeclarationRefused::OutputParameter(_) => format!("{path}.output_parameter"),
        ActionDeclarationRefused::BoundArgumentsRefused { .. }
        | ActionDeclarationRefused::BoundArgumentsNotObject => {
            format!("{path}.bound_arguments_json")
        }
        ActionDeclarationRefused::MemberIsOutputParameter { member } => {
            format!("{path}.bound_arguments_json.{member}")
        }
        ActionDeclarationRefused::MemberIsMetaKey => {
            format!("{path}.bound_arguments_json.{ACTION_META_KWARG}")
        }
        ActionDeclarationRefused::BoundArgumentsEngineKey { member, .. } => {
            format!("{path}.bound_arguments_json.{member}")
        }
        ActionDeclarationRefused::QueueOverBound { .. } => format!("{path}.queue"),
        ActionDeclarationRefused::PriorityOutOfRange => format!("{path}.priority"),
        ActionDeclarationRefused::TaskOptions(_) => format!("{path}.task_options"),
        ActionDeclarationRefused::Deadline => format!("{path}.task_options.good_until"),
    }
}

/// The stored class key of each task queue. `classes` must hold exactly the
/// queues of the task nodes and of their actions.
fn queue_classes(
    classes: BTreeMap<String, RetentionClassKey>,
    task_queues: &BTreeMap<String, ()>,
) -> Result<BTreeMap<String, String>, SpecDataRefused> {
    if let Some(queue) = task_queues
        .keys()
        .find(|queue| !classes.contains_key(*queue))
    {
        return Err(SpecDataRefused::at(
            "queue_classes".to_owned(),
            format!("has no class for the task queue {queue:?}"),
        ));
    }
    if let Some(queue) = classes
        .keys()
        .find(|queue| !task_queues.contains_key(*queue))
    {
        return Err(SpecDataRefused::at(
            format!("queue_classes.{queue}"),
            "names a queue of no task node",
        ));
    }
    Ok(classes
        .into_iter()
        .map(|(queue, key)| (queue, key.retention().class_key()))
        .collect())
}

#[cfg(test)]
mod tests;
