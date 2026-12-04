use std::collections::{BTreeMap, HashMap, HashSet};
use std::marker::PhantomData;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::core::codec::user_value::{check_input_members, is_engine_key, InputRefused};
use crate::core::codec::{from_json_str, JsonReadError, StrictJsonError};
use crate::core::config::queue::MAX_QUEUE_NAME_BYTES;
use crate::core::history::enqueue::{
    parse_optional_object, prepare_workflow_task_facts, EnqueuePreparationError,
};
use crate::core::workflow::context::ACTION_META_KWARG;
use crate::core::workflow::spec::MAX_WORKFLOW_NODES;
use crate::worker_manifest::MAX_QUEUE_PRIORITY;

/// Dependency join semantics for workflow tasks.
///
/// Controls when a dependent task becomes ready based on its
/// upstream dependencies' statuses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinType {
    /// Wait for all dependencies to reach a terminal state.
    #[default]
    All,
    /// Run as soon as any single dependency completes successfully.
    Any,
    /// Run when at least `min_success` dependencies complete successfully.
    Quorum,
}

impl std::fmt::Display for JoinType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::All => write!(f, "all"),
            Self::Any => write!(f, "any"),
            Self::Quorum => write!(f, "quorum"),
        }
    }
}

/// Typed key for accessing a workflow task's result.
///
/// The phantom type `T` encodes the expected result type at compile time.
#[derive(Debug)]
pub struct NodeKey<T> {
    node_id: String,
    _phantom: PhantomData<T>,
}

impl<T> NodeKey<T> {
    /// Create a new typed node key.
    pub fn new(node_id: String) -> Self {
        Self {
            node_id,
            _phantom: PhantomData,
        }
    }

    /// The stable node identifier.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }
}

impl<T> Clone for NodeKey<T> {
    fn clone(&self) -> Self {
        Self {
            node_id: self.node_id.clone(),
            _phantom: PhantomData,
        }
    }
}

impl<T> PartialEq for NodeKey<T> {
    fn eq(&self, other: &Self) -> bool {
        self.node_id == other.node_id
    }
}

impl<T> Eq for NodeKey<T> {}

impl<T> std::hash::Hash for NodeKey<T> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.node_id.hash(state);
    }
}

/// Whether a sub-workflow node gives its child workflow params. The client
/// sets it when it defines the node; the core branches on it and never reads
/// the choice from the input text.
///
/// The node's input text (`AnyNode::input_json`) is required in both cases:
/// the node row stores it, and a child definition with params receives it. For
/// `NotGiven` it is `{}` from every client, Python's stored form of no
/// params.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubWorkflowParameters {
    /// The node gives no params. A child definition without params takes
    /// such a node.
    NotGiven,
    /// The node gives params: a static input, `args_from` members, or both.
    /// A child definition without params refuses such a node.
    Given,
}

impl SubWorkflowParameters {
    /// The value that a sub-workflow node row stores in
    /// `horsies_graph_nodes.child_input_given`: `NOT_GIVEN` or `GIVEN`.
    /// A task node row stores `NULL`.
    pub fn as_stored(self) -> &'static str {
        match self {
            Self::NotGiven => "NOT_GIVEN",
            Self::Given => "GIVEN",
        }
    }

    /// The choice of a stored value; `None` for any other text.
    pub fn from_stored(value: &str) -> Option<Self> {
        match value {
            "NOT_GIVEN" => Some(Self::NotGiven),
            "GIVEN" => Some(Self::Given),
            _ => None,
        }
    }
}

/// Which dependencies that ended `FAILED` or `SKIPPED` a node runs after.
/// Only join `all` reads it; joins `any` and `quorum` do not. The stored form
/// is `horsies_graph_nodes.allow_failed_dependencies` (`NONE`, `ALL` or
/// `ONLY`) with `allow_failed_dependency_indices`, the list, set exactly on
/// `ONLY`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailedDependencyTolerance {
    /// Stored `NONE`. A dependency that ended `FAILED` or `SKIPPED` skips the
    /// node.
    None,
    /// Stored `ALL`. The node runs after every dependency ended, `FAILED`
    /// and `SKIPPED` ones included.
    All,
    /// Stored `ONLY` with the list. A listed dependency is handled as under
    /// `All`; every other one as under `None`.
    Only(ToleratedDependencies),
}

impl FailedDependencyTolerance {
    /// The stored kind: `NONE`, `ALL` or `ONLY`. Pure.
    pub fn stored_kind(&self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::All => "ALL",
            Self::Only(_) => "ONLY",
        }
    }

    /// The stored list as the start binds it: the JSON array text of the
    /// tolerated indexes (`[0,2]`) on `Only`, `None` on `None` and `All`.
    /// Pure; cannot fail.
    pub fn stored_list(&self) -> Option<String> {
        match self {
            Self::None | Self::All => None,
            Self::Only(tolerated) => Some(tolerated.stored_text()),
        }
    }

    /// The tolerance of a stored pair: the kind text and the list.
    ///
    /// Pure. Outcomes: `Ok` for `NONE` and `ALL` with no list and for `ONLY`
    /// with a list that [`ToleratedDependencies::from_stored`] reads;
    /// [`StoredToleranceRefused::UnknownKind`] for any other kind;
    /// [`StoredToleranceRefused::ListOnNoneOrAll`];
    /// [`StoredToleranceRefused::NoListOnOnly`]; the refusals of the list.
    /// It does not check that each index is a dependency of the node: the
    /// table CHECK holds that.
    pub fn from_stored(
        kind: &str,
        indices: Option<Vec<i32>>,
    ) -> Result<Self, StoredToleranceRefused> {
        match (kind, indices) {
            ("NONE", None) => Ok(Self::None),
            ("ALL", None) => Ok(Self::All),
            ("ONLY", Some(indices)) => ToleratedDependencies::from_stored(indices).map(Self::Only),
            ("NONE" | "ALL", Some(_)) => Err(StoredToleranceRefused::ListOnNoneOrAll),
            ("ONLY", None) => Err(StoredToleranceRefused::NoListOnOnly),
            (other, _) => Err(StoredToleranceRefused::UnknownKind {
                kind: other.to_owned(),
            }),
        }
    }
}

/// The tolerated dependencies of one node: node indexes, strictly ascending,
/// at least one, each below [`MAX_WORKFLOW_NODES`]. Strict ascent over that
/// range holds at most `MAX_WORKFLOW_NODES` entries. Only the spec-data parse
/// (which also requires that each index is a dependency of the node) and the
/// stored-form decode ([`Self::from_stored`], which the serde form of
/// [`AnyNode`] reads through) construct it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<i32>")]
pub struct ToleratedDependencies(Vec<usize>);

impl ToleratedDependencies {
    /// The tolerated node indexes, strictly ascending. Pure.
    pub fn indices(&self) -> &[usize] {
        &self.0
    }

    /// The list of the spec-data parse, after its checks: not empty,
    /// strictly ascending, each index a node of the spec and a dependency of
    /// the node.
    ///
    /// # Panics
    ///
    /// When `positions` is empty, not strictly ascending, or holds an index
    /// at or above [`MAX_WORKFLOW_NODES`]: the parse refuses each (a defect
    /// otherwise).
    pub(crate) fn of_parsed(positions: Vec<usize>) -> Self {
        assert!(
            !positions.is_empty()
                && positions.windows(2).all(|pair| pair[0] < pair[1])
                && positions
                    .iter()
                    .all(|position| *position < MAX_WORKFLOW_NODES),
            "the spec-data parse passed a tolerated list that is empty, not strictly ascending \
             or out of range: {positions:?}",
        );
        Self(positions)
    }

    /// The list of a stored `allow_failed_dependency_indices` value.
    ///
    /// Pure. Outcomes: `Ok`; [`StoredToleranceRefused::EmptyList`];
    /// [`StoredToleranceRefused::IndexOutOfRange`] at the first item below 0
    /// or at or above [`MAX_WORKFLOW_NODES`];
    /// [`StoredToleranceRefused::NotAscending`] at the first item that is not
    /// above the item before it. The walk stops at the first refusal, so it
    /// reads at most `MAX_WORKFLOW_NODES + 1` items.
    pub fn from_stored(indices: Vec<i32>) -> Result<Self, StoredToleranceRefused> {
        if indices.is_empty() {
            return Err(StoredToleranceRefused::EmptyList);
        }
        let mut positions: Vec<usize> = Vec::with_capacity(indices.len());
        for (item, index) in indices.into_iter().enumerate() {
            let position = match usize::try_from(index) {
                Ok(position) if position < MAX_WORKFLOW_NODES => position,
                Ok(_) | Err(_) => return Err(StoredToleranceRefused::IndexOutOfRange { item }),
            };
            if positions
                .last()
                .is_some_and(|previous| position <= *previous)
            {
                return Err(StoredToleranceRefused::NotAscending { item });
            }
            positions.push(position);
        }
        Ok(Self(positions))
    }

    /// The JSON array text of the indexes, with no space (`[0,2]`). Pure.
    fn stored_text(&self) -> String {
        let items: Vec<String> = self.0.iter().map(usize::to_string).collect();
        format!("[{}]", items.join(","))
    }
}

impl TryFrom<Vec<i32>> for ToleratedDependencies {
    type Error = StoredToleranceRefused;

    /// [`ToleratedDependencies::from_stored`].
    fn try_from(indices: Vec<i32>) -> Result<Self, Self::Error> {
        Self::from_stored(indices)
    }
}

/// A stored tolerance that no writer writes. The read that meets it names
/// its statement; the text holds an unknown kind, never the list.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoredToleranceRefused {
    /// The kind is not `NONE`, `ALL` or `ONLY`.
    #[error("the tolerance kind {kind:?} is not NONE, ALL or ONLY")]
    UnknownKind { kind: String },
    /// A `NONE` or `ALL` tolerance holds a list.
    #[error("a NONE or ALL tolerance holds a list of tolerated dependencies")]
    ListOnNoneOrAll,
    /// An `ONLY` tolerance holds no list.
    #[error("an ONLY tolerance holds no list of tolerated dependencies")]
    NoListOnOnly,
    /// The list is empty.
    #[error("the list of tolerated dependencies is empty")]
    EmptyList,
    /// The item is not above the item before it.
    #[error("item {item} of the tolerated dependencies is not above the item before it")]
    NotAscending { item: usize },
    /// The item is not a node index.
    #[error("item {item} of the tolerated dependencies is not a node index")]
    IndexOutOfRange { item: usize },
}

/// The largest name of the output parameter of an action, in bytes: the
/// CHECK `horsies_graph_node_actions_output_parameter_length`.
pub const ACTION_OUTPUT_PARAMETER_MAX_BYTES: usize = 255;

/// The largest task name of an action, in characters: the column
/// `horsies_graph_node_actions.task_name`, `character varying(255)`.
pub const ACTION_TASK_NAME_MAX_CHARS: usize = 255;

/// The deadline key of a task options text: `merge_good_until_into_options`
/// writes it, and `node_good_until` reads it (`workflow_engine`).
const DEADLINE_KEY: &str = "good_until";

/// The action that a task node declares: a task that runs if its run does
/// not complete. The stored form is one `horsies_graph_node_actions` row per
/// declaring node, and no row for `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeAction {
    /// The node declares no action.
    None,
    /// The node declares an action.
    Declared(ActionDeclaration),
}

/// The facts of an action that the client gives, after the checks of
/// [`ActionDeclaration::check`]. The core derives the stored execution, the
/// retry count and the retention class from them at the start. Only
/// [`ActionDeclaration::check`] constructs it; the serde form is read through
/// the same checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ActionFacts")]
pub struct ActionDeclaration {
    task_name: String,
    output_parameter: OutputParameter,
    bound_arguments_json: String,
    queue: String,
    priority: i32,
    task_options_json: Option<String>,
}

/// The facts of an action as the client gives them, before the checks of
/// [`ActionDeclaration::check`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ActionFacts {
    pub(crate) task_name: String,
    pub(crate) output_parameter: String,
    pub(crate) bound_arguments_json: String,
    pub(crate) queue: String,
    pub(crate) priority: i32,
    pub(crate) task_options_json: Option<String>,
}

impl ActionDeclaration {
    /// The declaration of `facts`, after the checks that its stored form and
    /// the input of the action task need.
    ///
    /// Pure. Outcomes, in check order: `Ok`;
    /// [`ActionDeclarationRefused::TaskNameEmpty`];
    /// [`ActionDeclarationRefused::TaskNameOverBound`];
    /// [`ActionDeclarationRefused::OutputParameter`];
    /// [`ActionDeclarationRefused::BoundArgumentsRefused`];
    /// [`ActionDeclarationRefused::BoundArgumentsNotObject`];
    /// [`ActionDeclarationRefused::MemberIsOutputParameter`];
    /// [`ActionDeclarationRefused::MemberIsMetaKey`];
    /// [`ActionDeclarationRefused::BoundArgumentsEngineKey`];
    /// [`ActionDeclarationRefused::QueueOverBound`];
    /// [`ActionDeclarationRefused::PriorityOutOfRange`];
    /// [`ActionDeclarationRefused::TaskOptions`] (the refusals of
    /// [`prepare_workflow_task_facts`]); [`ActionDeclarationRefused::Deadline`].
    /// It does not check that a retention class exists for the queue: the
    /// spec data parse and the start do.
    pub(crate) fn check(facts: ActionFacts) -> Result<Self, ActionDeclarationRefused> {
        match facts.task_name.chars().count() {
            0 => return Err(ActionDeclarationRefused::TaskNameEmpty),
            chars if chars > ACTION_TASK_NAME_MAX_CHARS => {
                return Err(ActionDeclarationRefused::TaskNameOverBound { chars });
            }
            _ => {}
        }
        let output_parameter = OutputParameter::parse(facts.output_parameter)
            .map_err(ActionDeclarationRefused::OutputParameter)?;
        check_bound_arguments(&facts.bound_arguments_json, &output_parameter)?;
        if facts.queue.len() > MAX_QUEUE_NAME_BYTES {
            return Err(ActionDeclarationRefused::QueueOverBound {
                bytes: facts.queue.len(),
            });
        }
        if !(1..=MAX_QUEUE_PRIORITY as i32).contains(&facts.priority) {
            return Err(ActionDeclarationRefused::PriorityOutOfRange);
        }
        let _checked_facts = prepare_workflow_task_facts(
            &facts.bound_arguments_json,
            facts.task_options_json.as_deref(),
            None,
        )
        .map_err(ActionDeclarationRefused::TaskOptions)?;
        check_no_deadline(facts.task_options_json.as_deref())?;
        Ok(Self {
            task_name: facts.task_name,
            output_parameter,
            bound_arguments_json: facts.bound_arguments_json,
            queue: facts.queue,
            priority: facts.priority,
            task_options_json: facts.task_options_json,
        })
    }

    /// The task name of the action. Pure.
    pub fn task_name(&self) -> &str {
        &self.task_name
    }

    /// The parameter of the action task that takes the node's output. Pure.
    pub fn output_parameter(&self) -> &OutputParameter {
        &self.output_parameter
    }

    /// The fixed arguments of the action: one JSON object, as the client
    /// wrote it. Pure.
    pub fn bound_arguments_json(&self) -> &str {
        &self.bound_arguments_json
    }

    /// The queue of the action task. Pure.
    pub fn queue(&self) -> &str {
        &self.queue
    }

    /// The priority of the action task on its queue: 1 to
    /// [`MAX_QUEUE_PRIORITY`]. Pure.
    pub fn priority(&self) -> i32 {
        self.priority
    }

    /// The task options text of the action, or `None` for no options. Pure.
    pub fn task_options_json(&self) -> Option<&str> {
        self.task_options_json.as_deref()
    }
}

#[cfg(test)]
impl ActionDeclaration {
    /// The checked declaration of the action `task_name` with the bound
    /// arguments `bound_arguments_json` and the task options
    /// `task_options_json`, its output parameter `output`, on the queue
    /// `default` at priority 50. For tests.
    ///
    /// # Panics
    ///
    /// When [`Self::check`] refuses the facts (a defect of the test).
    pub(crate) fn for_test(
        task_name: &str,
        bound_arguments_json: &str,
        task_options_json: Option<&str>,
    ) -> Self {
        Self::check(ActionFacts {
            task_name: task_name.to_owned(),
            output_parameter: "output".to_owned(),
            bound_arguments_json: bound_arguments_json.to_owned(),
            queue: "default".to_owned(),
            priority: 50,
            task_options_json: task_options_json.map(str::to_owned),
        })
        .expect("the facts of a test action are valid")
    }
}

impl TryFrom<ActionFacts> for ActionDeclaration {
    type Error = ActionDeclarationRefused;

    fn try_from(facts: ActionFacts) -> Result<Self, Self::Error> {
        Self::check(facts)
    }
}

/// Refuses bound arguments that are not one strict JSON object, that name a
/// member as the output parameter or as [`ACTION_META_KWARG`] (the input of
/// the action task puts its own values under those keys), or that break the
/// rule of a user value: no engine key as a member name or at any depth in a
/// member value, as the child host reads the input. Pure.
fn check_bound_arguments(
    text: &str,
    output_parameter: &OutputParameter,
) -> Result<(), ActionDeclarationRefused> {
    let members: BTreeMap<String, Box<RawValue>> =
        from_json_str(text).map_err(|error| match error {
            JsonReadError::Refused(source) => {
                ActionDeclarationRefused::BoundArgumentsRefused { source }
            }
            JsonReadError::Decode(_) => ActionDeclarationRefused::BoundArgumentsNotObject,
        })?;
    match members.contains_key(output_parameter.as_str()) {
        true => Err(ActionDeclarationRefused::MemberIsOutputParameter {
            member: output_parameter.as_str().to_owned(),
        }),
        false => match members.contains_key(ACTION_META_KWARG) {
            true => Err(ActionDeclarationRefused::MemberIsMetaKey),
            false => check_user_members(&members),
        },
    }
}

/// The user-value rule on the members of the bound arguments, which passed
/// the strict read rule. Pure.
fn check_user_members(
    members: &BTreeMap<String, Box<RawValue>>,
) -> Result<(), ActionDeclarationRefused> {
    let parts: Vec<(String, &RawValue)> = members
        .iter()
        .map(|(name, value)| (name.clone(), value.as_ref()))
        .collect();
    check_input_members(&parts, &HashSet::new()).map_err(|source| {
        let member = match &source {
            InputRefused::KwargName { name } | InputRefused::Kwarg { name, .. } => name.clone(),
            InputRefused::Arg { .. } => {
                unreachable!("object members have names, never positions: {source}")
            }
        };
        ActionDeclarationRefused::BoundArgumentsEngineKey { member, source }
    })
}

/// Refuses task options whose deadline key holds a value other than JSON
/// `null`: the end time of a run is not known at its start, so an action has
/// no deadline. Absent and `null` are one state, as `node_good_until` reads
/// them. Pure.
fn check_no_deadline(task_options_json: Option<&str>) -> Result<(), ActionDeclarationRefused> {
    let options =
        parse_optional_object(task_options_json).map_err(ActionDeclarationRefused::TaskOptions)?;
    match options.as_ref().and_then(|object| object.get(DEADLINE_KEY)) {
        None | Some(serde_json::Value::Null) => Ok(()),
        Some(_) => Err(ActionDeclarationRefused::Deadline),
    }
}

/// An action that [`ActionDeclaration::check`] refuses. The refusal names
/// no value but a member name of the bound arguments.
#[derive(Debug, thiserror::Error)]
pub enum ActionDeclarationRefused {
    /// The task name is empty.
    #[error("the task name is empty")]
    TaskNameEmpty,
    /// The task name is longer than [`ACTION_TASK_NAME_MAX_CHARS`].
    #[error("the task name has {chars} characters, more than {ACTION_TASK_NAME_MAX_CHARS}")]
    TaskNameOverBound { chars: usize },
    /// The output parameter is refused.
    #[error(transparent)]
    OutputParameter(OutputParameterRefused),
    /// The bound arguments break the strict read rule.
    #[error("the bound arguments are refused: {source}")]
    BoundArgumentsRefused { source: StrictJsonError },
    /// The bound arguments are not a JSON object.
    #[error("the bound arguments are not a JSON object")]
    BoundArgumentsNotObject,
    /// A member of the bound arguments has the name of the output parameter.
    #[error("the bound arguments name a member as the output parameter")]
    MemberIsOutputParameter { member: String },
    /// A member of the bound arguments has the name [`ACTION_META_KWARG`].
    #[error("the bound arguments name a member as the reserved key {ACTION_META_KWARG}")]
    MemberIsMetaKey,
    /// A member of the bound arguments breaks the rule of a user value: its
    /// name is an engine key, or an engine key is inside its value.
    #[error("the bound argument {member:?} is refused: {source}")]
    BoundArgumentsEngineKey {
        member: String,
        source: InputRefused,
    },
    /// The queue name is longer than its stored bound.
    #[error("the queue name has {bytes} bytes, more than {MAX_QUEUE_NAME_BYTES}")]
    QueueOverBound { bytes: usize },
    /// The priority is outside 1 to [`MAX_QUEUE_PRIORITY`].
    #[error("the priority is outside 1 to {MAX_QUEUE_PRIORITY}")]
    PriorityOutOfRange,
    /// The task options are refused as for a task node.
    #[error("the task options are refused: {0}")]
    TaskOptions(EnqueuePreparationError),
    /// The task options hold a deadline.
    #[error("the task options hold a deadline; an action has none")]
    Deadline,
}

/// The name of the parameter of an action task that takes the output of
/// its node: 1 to [`ACTION_OUTPUT_PARAMETER_MAX_BYTES`] bytes, and no engine
/// key (the reserved key [`ACTION_META_KWARG`] is one). Only [`OutputParameter::parse`]
/// constructs it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct OutputParameter(String);

impl OutputParameter {
    /// The name, after the checks of its type.
    ///
    /// Pure. Outcomes: `Ok`; [`OutputParameterRefused::Empty`];
    /// [`OutputParameterRefused::OverBound`];
    /// [`OutputParameterRefused::ReservedKey`].
    pub fn parse(name: String) -> Result<Self, OutputParameterRefused> {
        match (
            name.is_empty(),
            name.len() > ACTION_OUTPUT_PARAMETER_MAX_BYTES,
        ) {
            (true, _) => Err(OutputParameterRefused::Empty),
            (false, true) => Err(OutputParameterRefused::OverBound { bytes: name.len() }),
            (false, false) if is_engine_key(&name) => Err(OutputParameterRefused::ReservedKey),
            (false, false) => Ok(Self(name)),
        }
    }

    /// The name. Pure.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for OutputParameter {
    type Error = OutputParameterRefused;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::parse(name)
    }
}

impl From<OutputParameter> for String {
    fn from(parameter: OutputParameter) -> Self {
        parameter.0
    }
}

/// An output parameter name that [`OutputParameter::parse`] refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OutputParameterRefused {
    /// The name is empty.
    #[error("the output parameter is empty")]
    Empty,
    /// The name is longer than [`ACTION_OUTPUT_PARAMETER_MAX_BYTES`].
    #[error(
        "the output parameter has {bytes} bytes, more than {ACTION_OUTPUT_PARAMETER_MAX_BYTES}"
    )]
    OverBound { bytes: usize },
    /// The name is an engine key, such as the reserved key
    /// [`ACTION_META_KWARG`].
    #[error("the output parameter is an engine key")]
    ReservedKey,
}

/// Type-erased node stored in `WorkflowSpec.tasks`.
///
/// Contains all fields needed for validation, DB insertion, and engine
/// execution. Built from a client's spec data
/// ([`crate::parse_workflow_spec_data`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnyNode {
    /// Registered task function name.
    pub task_name: String,

    /// The encoded input of the node's task as one JSON value, as the client
    /// encoded it. Every node has one; the core never supplies a default.
    ///
    /// A node that sets no fields carries the client's encoding of an empty
    /// input: `{}` from Python (no keyword arguments), `null` from a Rust
    /// `()` input. The node row stores the text as written, and the task
    /// decodes it as stored. `args_from` and workflow context members merge
    /// into it at enqueue, so a node with members has an object input.
    pub input_json: String,

    /// Indices of upstream dependencies in the spec's task list.
    pub dependencies: Vec<usize>,

    /// Map of kwarg_name -> dependency index for result injection.
    pub args_from: HashMap<String, usize>,

    /// Node IDs of dependencies whose results should populate WorkflowContext.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_context_from: Option<Vec<String>>,

    /// Queue override (None = use default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,

    /// Priority override (None = use default).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,

    /// Which dependencies that ended `FAILED` or `SKIPPED` the node runs
    /// after.
    pub allow_failed_dependencies: FailedDependencyTolerance,

    /// Join semantics for dependency resolution.
    pub join: JoinType,

    /// Minimum successful dependencies required for `JoinType::Quorum`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_success: Option<i32>,

    /// Task expiry deadline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub good_until: Option<DateTime<Utc>>,

    /// Zero-based position in the spec's task list.
    pub index: usize,

    /// Stable node identifier, as the client gave it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,

    /// Serialized TaskOptions JSON.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_options_json: Option<String>,

    /// Whether this node represents a sub-workflow. Always false in core scope.
    pub is_subworkflow: bool,

    /// Stable definition key for sub-workflow runtime resolution.
    /// Set when the sub-workflow's spec has a `definition_key`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub_definition_key: Option<String>,

    /// Whether a sub-workflow node gives its child params, as the client set
    /// it. A task node has no child, so it gives none: `NotGiven`.
    pub sub_workflow_params: SubWorkflowParameters,

    /// The action that the node declares. A sub-workflow node declares
    /// none: `NodeAction::None`.
    pub action: NodeAction,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sub_workflow_params_round_trip_through_the_stored_value() {
        for params in [
            SubWorkflowParameters::NotGiven,
            SubWorkflowParameters::Given,
        ] {
            assert_eq!(
                SubWorkflowParameters::from_stored(params.as_stored()),
                Some(params)
            );
        }
        assert_eq!(
            SubWorkflowParameters::as_stored(SubWorkflowParameters::NotGiven),
            "NOT_GIVEN"
        );
        assert_eq!(
            SubWorkflowParameters::as_stored(SubWorkflowParameters::Given),
            "GIVEN"
        );
        for refused in ["", "not_given", "NotGiven", "GIVEN "] {
            assert_eq!(
                SubWorkflowParameters::from_stored(refused),
                None,
                "{refused:?}"
            );
        }
    }

    #[test]
    fn join_type_serde() {
        let jt = JoinType::Quorum;
        let json = serde_json::to_string(&jt).unwrap();
        assert_eq!(json, "\"quorum\"");
        let back: JoinType = serde_json::from_str(&json).unwrap();
        assert_eq!(back, jt);
    }

    #[test]
    fn join_type_default_is_all() {
        assert_eq!(JoinType::default(), JoinType::All);
    }

    #[test]
    fn join_type_display() {
        assert_eq!(JoinType::All.to_string(), "all");
        assert_eq!(JoinType::Any.to_string(), "any");
        assert_eq!(JoinType::Quorum.to_string(), "quorum");
    }

    #[test]
    fn node_key_typed() {
        let key_i32: NodeKey<i32> = NodeKey::new("step_a".to_owned());
        let key_str: NodeKey<String> = NodeKey::new("step_b".to_owned());
        assert_eq!(key_i32.node_id(), "step_a");
        assert_eq!(key_str.node_id(), "step_b");
    }

    #[test]
    fn any_node_serde_round_trip() {
        let any = AnyNode {
            task_name: "fetch".to_owned(),
            input_json: r#"{"url": "https://example.com"}"#.to_owned(),
            dependencies: vec![],
            args_from: HashMap::new(),
            workflow_context_from: None,
            queue: None,
            priority: None,
            allow_failed_dependencies: FailedDependencyTolerance::Only(
                ToleratedDependencies::from_stored(vec![0, 2]).expect("a stored list"),
            ),
            join: JoinType::All,
            min_success: None,
            good_until: None,
            index: 0,
            node_id: Some("fetch:0".to_owned()),
            task_options_json: None,
            is_subworkflow: false,
            sub_definition_key: None,
            sub_workflow_params: SubWorkflowParameters::NotGiven,
            action: NodeAction::None,
        };

        let json = serde_json::to_string(&any).unwrap();
        let back: AnyNode = serde_json::from_str(&json).unwrap();
        assert_eq!(back.task_name, "fetch");
        assert_eq!(back.input_json, r#"{"url": "https://example.com"}"#);
        assert_eq!(back.sub_workflow_params, SubWorkflowParameters::NotGiven);
        assert_eq!(back.node_id.as_deref(), Some("fetch:0"));
        assert_eq!(back.join, JoinType::All);
        assert_eq!(
            back.allow_failed_dependencies,
            any.allow_failed_dependencies
        );
        assert!(!back.is_subworkflow);
        assert_eq!(back.action, NodeAction::None);
    }

    /// A declared action reads back through its checks; a text that the
    /// checks refuse does not read.
    #[test]
    fn a_declared_action_reads_back_through_its_checks() {
        let action = NodeAction::Declared(ActionDeclaration::for_test(
            "refund_charge",
            r#"{"reason":"run did not complete"}"#,
            Some(r#"{"max_retries":3,"good_until":null}"#),
        ));
        let text = serde_json::to_string(&action).expect("an action serializes");
        let back: NodeAction = serde_json::from_str(&text).expect("an action reads back");
        assert_eq!(back, action);

        let refused = text.replace(
            r#""output_parameter":"output""#,
            r#""output_parameter":"__h_action_meta__""#,
        );
        assert_ne!(refused, text);
        assert!(serde_json::from_str::<NodeAction>(&refused).is_err());
    }

    /// The output parameter refuses every engine key, not only the meta key:
    /// the child host refuses or removes each of them in the action input.
    #[test]
    fn an_output_parameter_that_is_an_engine_key_is_refused() {
        for name in [
            ACTION_META_KWARG,
            "__h_graph_meta__",
            "__h_graph_context__",
            "__h_x",
            "__horsies_x",
        ] {
            assert_eq!(
                OutputParameter::parse(name.to_owned()),
                Err(OutputParameterRefused::ReservedKey),
                "{name}"
            );
        }
        assert!(OutputParameter::parse("rows".to_owned()).is_ok());
    }

    /// A bound argument with an engine key at any depth is refused at its
    /// member.
    #[test]
    fn a_bound_argument_with_an_engine_key_is_refused_at_its_member() {
        for (text, member) in [
            (r#"{"__h_x":1}"#, "__h_x"),
            (r#"{"a":{"__h_x":1}}"#, "a"),
            (r#"{"ok":1,"a":[{"b":{"__horsies_x":1}}]}"#, "a"),
        ] {
            let facts = ActionFacts {
                task_name: "refund".to_owned(),
                output_parameter: "output".to_owned(),
                bound_arguments_json: text.to_owned(),
                queue: "default".to_owned(),
                priority: 50,
                task_options_json: None,
            };
            match ActionDeclaration::check(facts) {
                Err(ActionDeclarationRefused::BoundArgumentsEngineKey {
                    member: found, ..
                }) => {
                    assert_eq!(found, member, "{text}");
                }
                other => panic!("{text}: {other:?}"),
            }
        }
    }

    fn only(indices: Vec<i32>) -> FailedDependencyTolerance {
        FailedDependencyTolerance::Only(
            ToleratedDependencies::from_stored(indices).expect("a stored list"),
        )
    }

    #[test]
    fn each_stored_tolerance_reads_into_its_value() {
        assert_eq!(
            FailedDependencyTolerance::from_stored("NONE", None),
            Ok(FailedDependencyTolerance::None)
        );
        assert_eq!(
            FailedDependencyTolerance::from_stored("ALL", None),
            Ok(FailedDependencyTolerance::All)
        );
        let read = FailedDependencyTolerance::from_stored("ONLY", Some(vec![0, 2, 9_999]))
            .expect("a stored ONLY pair");
        match &read {
            FailedDependencyTolerance::Only(tolerated) => {
                assert_eq!(tolerated.indices(), [0, 2, 9_999]);
            }
            FailedDependencyTolerance::None | FailedDependencyTolerance::All => {
                panic!("{read:?} is not ONLY")
            }
        }
    }

    #[test]
    fn a_stored_pair_that_no_writer_writes_is_refused() {
        assert_eq!(
            FailedDependencyTolerance::from_stored("only", Some(vec![0])),
            Err(StoredToleranceRefused::UnknownKind {
                kind: "only".to_owned()
            })
        );
        for kind in ["NONE", "ALL"] {
            assert_eq!(
                FailedDependencyTolerance::from_stored(kind, Some(vec![0])),
                Err(StoredToleranceRefused::ListOnNoneOrAll),
                "{kind}"
            );
        }
        assert_eq!(
            FailedDependencyTolerance::from_stored("ONLY", None),
            Err(StoredToleranceRefused::NoListOnOnly)
        );
        assert_eq!(
            FailedDependencyTolerance::from_stored("ONLY", Some(Vec::new())),
            Err(StoredToleranceRefused::EmptyList)
        );
        for (list, item) in [(vec![2, 0], 1), (vec![0, 3, 3], 2)] {
            assert_eq!(
                FailedDependencyTolerance::from_stored("ONLY", Some(list.clone())),
                Err(StoredToleranceRefused::NotAscending { item }),
                "{list:?}"
            );
        }
        for (list, item) in [(vec![-1], 0), (vec![0, 10_000], 1)] {
            assert_eq!(
                FailedDependencyTolerance::from_stored("ONLY", Some(list.clone())),
                Err(StoredToleranceRefused::IndexOutOfRange { item }),
                "{list:?}"
            );
        }
    }

    #[test]
    fn each_tolerance_gives_its_stored_kind_and_list() {
        assert_eq!(FailedDependencyTolerance::None.stored_kind(), "NONE");
        assert_eq!(FailedDependencyTolerance::None.stored_list(), None);
        assert_eq!(FailedDependencyTolerance::All.stored_kind(), "ALL");
        assert_eq!(FailedDependencyTolerance::All.stored_list(), None);
        assert_eq!(only(vec![1, 4]).stored_kind(), "ONLY");
        assert_eq!(only(vec![1, 4]).stored_list().as_deref(), Some("[1,4]"));
        assert_eq!(only(vec![7]).stored_list().as_deref(), Some("[7]"));
    }

    #[test]
    fn the_serde_form_of_a_tolerated_list_is_read_through_the_stored_decode() {
        let refused = serde_json::from_str::<FailedDependencyTolerance>(r#"{"only":[3,1]}"#)
            .expect_err("a list out of order");
        assert!(
            refused
                .to_string()
                .contains("item 1 of the tolerated dependencies is not above the item before it"),
            "{refused}"
        );
        assert_eq!(
            serde_json::from_str::<FailedDependencyTolerance>(r#"{"only":[1,3]}"#)
                .expect("an ascending list"),
            only(vec![1, 3])
        );
    }
}
