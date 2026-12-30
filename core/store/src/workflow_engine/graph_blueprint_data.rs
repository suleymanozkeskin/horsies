//! A built graph as data: the form in which a client that keeps its graph
//! builder in its own language (Python, TypeScript) answers the core.
//!
//! The builder answers a JSON text. The core parses it once
//! ([`parse_graph_blueprint_data`]) into a [`GraphBlueprint`]; the build then
//! validates the blueprint as it validates the blueprint of a Rust builder.
//!
//! Rules:
//! - The text holds `data_version`, the one version this core reads
//!   ([`GRAPH_BLUEPRINT_DATA_VERSION`]).
//! - No field has a default. A missing field and an unknown field are
//!   refused, and so is a field that holds no value where the form allows
//!   `null` (the field is there, with `null`).
//! - Each node kind, join rule, binding, hook target, hook deadline and timer
//!   target is one variant name in `SCREAMING_SNAKE_CASE`: a text for a
//!   variant with no fields (`"ALL_OF"`), and a record with one member named
//!   by the variant for a variant with fields (`{"QUORUM_OF": {"min_met": 2}}`).
//!   The path of a refused field is exact in this form.
//! - A static input is the plain JSON text of the node. The core frames it
//!   with the plain codec header; the build encodes it with the value codec
//!   before it stores it.
//! - The key value of a node whose target's run limit is keyed by an input
//!   field (`limit_key_json`) is the plain canonical JSON text of the value
//!   that the limit's key function gives for the node's input: the bytes that
//!   a send of that input carries. The core makes the key digest from it.
//! - `among` of a task or child node holds the names of the definitions that
//!   the call of the node can start; `null` for a call that declares none.
//! - The parse checks the form and the bounds that a field type holds.
//!   The rules of the graph itself (dense step numbers, dependencies, joins,
//!   bindings, the end rule) are the rules of [`validate_graph_blueprint`].
//!
//! A text that the parse refuses is a defect of the client, not a user
//! error: the client refuses user errors when it builds the graph. The
//! refusal names the field path and never a value.
//!
//! [`validate_graph_blueprint`]: crate::workflow_engine::graph_runtime::validate_graph_blueprint

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer};

use crate::history::enqueue::TaskSendDeadline;
use crate::workflow_engine::args_merge::{encode_plain_json_bytes, NodeInputBinding};
use crate::workflow_engine::call_candidates::CallCandidates;
use crate::workflow_engine::graph_runtime::{
    ChildAtParentEnd, GraphBlueprint, GraphBuildContext, GraphBuildFailure, GraphBuildFuture,
    GraphBuildUserError, GraphBuilder, GraphChildNodeSpec, GraphEdge, GraphEndRule,
    GraphInputUnreadable, GraphJoinRule, GraphNodeKind, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphSleepNodeSpec, GraphTaskNodeSpec, GraphTimerTarget,
};
use crate::workflow_engine::join_tree::{GraphJoinMember, GraphJoinTree};
use crate::workflow_engine::signals::WaitMatchKey;
use crate::workflow_engine::start::ChildRunDeadline;
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_model::core::keys::MatchKeyRule;
use perennial_core_model::core::task::DeadlineScope;
use perennial_core_model::wire::scalars::UserJson;

/// The one graph blueprint data version this core reads.
pub const GRAPH_BLUEPRINT_DATA_VERSION: u32 = 6;

/// The longest text of graph blueprint data that the parse reads: 64 MiB.
/// Reason: the parse buffers the text, and a host answer is the one input of
/// the build that the core does not bound otherwise. A graph of the most
/// nodes (10,000) with a node text of 6 KiB is below it.
pub const GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM: usize = 64 * 1024 * 1024;

/// A graph blueprint text that the parse refused. Nothing was built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphBlueprintDataRefused {
    /// The text is longer than [`GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM`].
    #[error("graph blueprint data refused at .: the text has {length} bytes, above {maximum}")]
    TextTooLong { length: usize, maximum: usize },
    /// A field of the text does not fit the form.
    #[error("graph blueprint data refused at {field_path}: {cause}")]
    FieldRefused {
        /// The path of the field, for example `nodes[2].body.TASK.task_name`,
        /// or `.` for the document itself.
        field_path: String,
        /// What is wrong; never the value.
        cause: String,
    },
}

impl GraphBlueprintDataRefused {
    /// The path of the field that was refused.
    pub fn field_path(&self) -> &str {
        match self {
            Self::TextTooLong { .. } => ".",
            Self::FieldRefused { field_path, .. } => field_path,
        }
    }
}

/// The data version. Only the parser constructs it, and it accepts only
/// [`GRAPH_BLUEPRINT_DATA_VERSION`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
struct DataVersion(BoundedU32<GRAPH_BLUEPRINT_DATA_VERSION, GRAPH_BLUEPRINT_DATA_VERSION>);

/// A field that may hold `null` and must be present. (A plain `Option` field
/// reads a missing member as no value.)
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

/// The key value of a node's run limit keyed by an input field: the plain
/// canonical JSON text of the key, or `null`; present as [`present`] is. The
/// text is checked as the `value` of a send's run limit is (strict JSON of a
/// user value, at most `STORED_VALUE_MAXIMUM` bytes); the refusal names the
/// field, never the text.
fn present_key_json<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer)?
        .map(|text| {
            UserJson::new(text)
                .map(UserJson::into_bytes)
                .map_err(serde::de::Error::custom)
        })
        .transpose()
}

/// A built graph: its nodes and its end rule.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GraphBlueprintData {
    #[expect(
        dead_code,
        reason = "the parse checks the version; nothing reads it after"
    )]
    data_version: DataVersion,
    nodes: Vec<NodeData>,
    end: EndData,
}

/// One node.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeData {
    step_seq: i32,
    node_id: String,
    #[serde(deserialize_with = "present")]
    waits_for: Option<JoinTreeData>,
    body: BodyData,
}

/// One dependency edge.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EdgeData {
    from_step_seq: i32,
    allow_failure: bool,
}

/// A join tree: a combinator rule over leaf step edges or nested join trees.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinTreeData {
    rule: JoinData,
    members: Vec<JoinMemberData>,
}

/// One member of a join tree.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum JoinMemberData {
    Step(EdgeData),
    Join(Box<JoinTreeData>),
}

/// A join rule.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
#[expect(
    clippy::enum_variant_names,
    reason = "the variant names are the names of the join rules in the data form"
)]
enum JoinData {
    AllOf,
    AnyOf,
    QuorumOf { min_met: u16 },
}

/// What a node runs.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum BodyData {
    Task(TaskData),
    ChildWorkflow(ChildData),
    Sleep { target: TimerData },
    SignalWait(SignalWaitData),
    Join,
}

/// The fields of a task node.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskData {
    task_name: String,
    #[serde(deserialize_with = "present")]
    queue_override: Option<String>,
    #[serde(deserialize_with = "present")]
    priority_override: Option<i16>,
    #[serde(deserialize_with = "present")]
    static_input_json: Option<String>,
    input_bindings: Vec<BindingData>,
    #[serde(deserialize_with = "present")]
    publish_as: Option<String>,
    end_hooks: Vec<HookData>,
    #[serde(deserialize_with = "present")]
    run_limit_key_field: Option<String>,
    #[serde(deserialize_with = "present_key_json")]
    limit_key_json: Option<Vec<u8>>,
    #[serde(deserialize_with = "present")]
    deadline: Option<TaskDeadlineData>,
    /// The names that `among` of the call gave; `null` for a call with none.
    #[serde(deserialize_with = "present")]
    among: Option<Vec<String>>,
}

/// The fields of a child workflow node.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildData {
    workflow_name: String,
    #[serde(deserialize_with = "present")]
    version: Option<i16>,
    #[serde(deserialize_with = "present")]
    priority_override: Option<i16>,
    #[serde(deserialize_with = "present")]
    static_input_json: Option<String>,
    input_bindings: Vec<BindingData>,
    #[serde(deserialize_with = "present")]
    publish_as: Option<String>,
    end_hooks: Vec<HookData>,
    when_parent_ends: ParentEndData,
    #[serde(deserialize_with = "present")]
    run_limit_key_field: Option<String>,
    #[serde(deserialize_with = "present_key_json")]
    limit_key_json: Option<Vec<u8>>,
    deadline: ChildDeadlineData,
    /// The names that `among` of the call gave; `null` for a call with none.
    #[serde(deserialize_with = "present")]
    among: Option<Vec<String>>,
}

/// When a task node's deadline applies.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum DeadlineScopeData {
    BeforeFirstAttempt,
    BeforeEveryAttempt,
}

/// The deadline of a task node.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum TaskDeadlineData {
    At {
        instant: DateTime<Utc>,
        scope: DeadlineScopeData,
    },
    AfterDue {
        micros: u64,
        scope: DeadlineScopeData,
    },
}

/// The run deadline of a child workflow node.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum ChildDeadlineData {
    OfVersion,
    NoDeadline,
    AfterDue { micros: u64 },
}

/// What an open child does when its parent ends.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ParentEndData {
    Cancel,
    KeepRunning,
}

/// The fields of a signal wait node.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignalWaitData {
    signal_name: String,
    match_key: MatchKeyData,
    until: TimerData,
    #[serde(deserialize_with = "present")]
    publish_as: Option<String>,
}

/// The match key of a signal wait, beside what the declaration of its signal
/// says of a match key. The validation of the graph compares the two.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MatchKeyData {
    declared: MatchKeyRuleData,
    /// The text of the key, or `null` for a wait with none. The core digests
    /// the text.
    #[serde(deserialize_with = "present")]
    key: Option<String>,
}

/// Whether the sends and the waits of a signal give a match key.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum MatchKeyRuleData {
    NotTaken,
    Required,
}

impl MatchKeyRuleData {
    fn into_rule(self) -> MatchKeyRule {
        match self {
            Self::NotTaken => MatchKeyRule::NotTaken,
            Self::Required => MatchKeyRule::Required,
        }
    }
}

/// When a sleep or a signal wait ends.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum TimerData {
    AfterDuration { duration_micros: i64 },
    Until { instant: DateTime<Utc> },
}

/// One dataflow binding of a task or child node.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum BindingData {
    NodeValue {
        field: String,
        source_step_seq: i32,
    },
    ValuesOf {
        field: String,
        source_step_seqs: Vec<i32>,
    },
    NodeOutcome {
        field: String,
        source_step_seq: i32,
    },
    OutcomesOf {
        field: String,
        source_step_seqs: Vec<i32>,
    },
    JoinOutcomesOf {
        field: String,
        source_step_seqs: Vec<i32>,
    },
}

/// One end hook target of a task or child node.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum HookData {
    Task {
        task_name: String,
        deadline: HookDeadlineData,
    },
    WorkflowVersion {
        workflow_name: String,
        version: i16,
    },
}

/// The written deadline of a hook task run.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
enum HookDeadlineData {
    AfterEnd { micros: u64 },
    NoDeadline,
}

/// The end rule of the graph.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EndData {
    #[serde(deserialize_with = "present")]
    output_step_seq: Option<i32>,
    completes_when: JoinTreeData,
}

/// Parses the JSON text of a graph blueprint (the graph blueprint data that
/// a builder in another language answers) into the [`GraphBlueprint`] that
/// the build validates. A bridge registers such a builder with
/// [`TextGraphBuilder`], and gives the check the answer to each check input
/// with [`BuilderAnswer::of_data`](perennial_core::check::BuilderAnswer::of_data).
///
/// Input: at most [`GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM`] bytes of JSON, one
/// object `{"data_version", "nodes", "end"}`:
/// - `data_version` is [`GRAPH_BLUEPRINT_DATA_VERSION`];
/// - no field has a default: a missing field, an unknown field, and a field
///   that the form names with a value but the text leaves out are refused;
///   a field that may hold no value is present with `null`;
/// - each node kind, join rule, binding, hook target, hook deadline and timer
///   target is its variant name in `SCREAMING_SNAKE_CASE`: a text for a
///   variant with no fields (`"ALL_OF"`), a record with one member named by
///   the variant for a variant with fields (`{"QUORUM_OF": {"min_met": 2}}`);
/// - a static input is the plain JSON text of the node's input.
///
/// The parse checks the form and the bounds that each field type holds. The
/// rules of the graph itself (dense step numbers, dependencies, joins,
/// bindings, the end rule) are the rules of the build's validation, which
/// runs after it.
///
/// Pure: no I/O.
///
/// Errors: [`GraphBlueprintDataRefused::TextTooLong`] for a text above the
/// bound; [`GraphBlueprintDataRefused::FieldRefused`] with the field path for
/// a text that is not JSON, an unknown or missing field, a value that its
/// field cannot hold, and a kind that the form does not name. A refusal
/// names the path and never a value. A builder's text that the parse refuses
/// is a defect of the client: the run is quarantined with
/// `GRAPH_BUILD_REFUSED`, and the check reports `GRAPH_TOO_LARGE` for a text
/// above the bound.
pub fn parse_graph_blueprint_data(text: &str) -> Result<GraphBlueprint, GraphBlueprintDataRefused> {
    if text.len() > GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM {
        return Err(GraphBlueprintDataRefused::TextTooLong {
            length: text.len(),
            maximum: GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
        });
    }
    let data = read_data(text)?;
    Ok(data.into_blueprint())
}

/// Reads the text as the data form, with the path of a refused field.
fn read_data(text: &str) -> Result<GraphBlueprintData, GraphBlueprintDataRefused> {
    let mut deserializer = serde_json::Deserializer::from_str(text);
    let parsed: Result<GraphBlueprintData, _> = serde_path_to_error::deserialize(&mut deserializer);
    let data = parsed.map_err(|error| {
        let path = error.path().to_string();
        refusal_of(&path, &error.into_inner())
    })?;
    deserializer
        .end()
        .map_err(|error| refusal_of(".", &error))?;
    Ok(data)
}

/// The refusal of a JSON error at the path `path`: the name of a missing or
/// unknown field or kind joins the path; the cause never holds a value.
fn refusal_of(path: &str, error: &serde_json::Error) -> GraphBlueprintDataRefused {
    let message = error.to_string();
    let path = match path {
        "?" => ".",
        known => known,
    };
    let (field_path, cause) = match name_in(&message) {
        Some((fault, name)) => (joined(path, name), fault.cause().to_owned()),
        None => (path.to_owned(), cause_class(error)),
    };
    GraphBlueprintDataRefused::FieldRefused { field_path, cause }
}

/// Why serde names a field or a kind.
#[derive(Debug, Clone, Copy)]
enum NameFault {
    MissingField,
    UnknownField,
    UnknownKind,
}

impl NameFault {
    fn cause(self) -> &'static str {
        match self {
            Self::MissingField => "the field is missing",
            Self::UnknownField => "the field is not part of the form",
            Self::UnknownKind => "the kind is not part of the form",
        }
    }
}

/// The fault and the name that a serde message names, when it names one.
fn name_in(message: &str) -> Option<(NameFault, &str)> {
    let (fault, rest) = [
        ("missing field `", NameFault::MissingField),
        ("unknown field `", NameFault::UnknownField),
        ("unknown variant `", NameFault::UnknownKind),
    ]
    .into_iter()
    .find_map(|(prefix, fault)| message.strip_prefix(prefix).map(|rest| (fault, rest)))?;
    rest.split('`').next().map(|name| (fault, name))
}

/// The path `path` with `name` below it, unless the path ends at `name`
/// already (serde stops at the parent for a missing field and names the key
/// for an unknown field of a struct).
fn joined(path: &str, name: &str) -> String {
    match path {
        "." => name.to_owned(),
        _ if path == name || path.ends_with(&format!(".{name}")) => path.to_owned(),
        _ => format!("{path}.{name}"),
    }
}

/// The class and position of a JSON error, without the text of the value.
fn cause_class(error: &serde_json::Error) -> String {
    let class = match error.classify() {
        serde_json::error::Category::Io => "read error",
        serde_json::error::Category::Syntax => "JSON syntax error",
        serde_json::error::Category::Data => "value does not fit the field",
        serde_json::error::Category::Eof => "text ends early",
    };
    format!("{class} at line {} column {}", error.line(), error.column())
}

impl GraphBlueprintData {
    /// Pure.
    fn into_blueprint(self) -> GraphBlueprint {
        GraphBlueprint {
            nodes: self.nodes.into_iter().map(NodeData::into_spec).collect(),
            end: self.end.into_rule(),
        }
    }
}

impl NodeData {
    /// Pure.
    fn into_spec(self) -> GraphNodeSpec {
        GraphNodeSpec {
            step_seq: self.step_seq,
            node_id: self.node_id,
            kind: self.body.into_kind(),
            waits_for: self.waits_for.map(JoinTreeData::into_tree),
        }
    }
}

impl JoinTreeData {
    fn into_tree(self) -> GraphJoinTree {
        GraphJoinTree {
            rule: self.rule.into_rule(),
            members: self
                .members
                .into_iter()
                .map(|member| match member {
                    JoinMemberData::Step(edge) => GraphJoinMember::Step(GraphEdge {
                        from_step_seq: edge.from_step_seq,
                        allow_failure: edge.allow_failure,
                    }),
                    JoinMemberData::Join(sub) => GraphJoinMember::Join(Box::new(sub.into_tree())),
                })
                .collect(),
        }
    }
}

impl JoinData {
    fn into_rule(self) -> GraphJoinRule {
        match self {
            Self::AllOf => GraphJoinRule::AllOf,
            Self::AnyOf => GraphJoinRule::AnyOf,
            Self::QuorumOf { min_met } => GraphJoinRule::QuorumOf { min_met },
        }
    }
}

impl BodyData {
    fn into_kind(self) -> GraphNodeKind {
        match self {
            Self::Task(task) => GraphNodeKind::Task(task.into_spec()),
            Self::ChildWorkflow(child) => GraphNodeKind::ChildWorkflow(child.into_spec()),
            Self::Sleep { target } => GraphNodeKind::Sleep(GraphSleepNodeSpec {
                target: target.into_target(),
            }),
            Self::SignalWait(wait) => GraphNodeKind::SignalWait(GraphSignalWaitNodeSpec {
                signal_name: wait.signal_name,
                match_key_rule: wait.match_key.declared.into_rule(),
                match_key: wait
                    .match_key
                    .key
                    .as_deref()
                    .map_or(WaitMatchKey::NotGiven, WaitMatchKey::of_text),
                until: wait.until.into_target(),
                publish_as: wait.publish_as,
            }),
            Self::Join => GraphNodeKind::Join,
        }
    }
}

fn candidates_of(among: Option<Vec<String>>) -> CallCandidates {
    among.map_or(CallCandidates::NotDeclared, CallCandidates::Among)
}

impl TaskData {
    fn into_spec(self) -> GraphTaskNodeSpec {
        GraphTaskNodeSpec {
            task_name: self.task_name,
            queue_override: self.queue_override,
            priority_override: self.priority_override,
            static_input: self
                .static_input_json
                .as_deref()
                .map(encode_plain_json_bytes),
            input_bindings: bindings_of(self.input_bindings),
            publish_as: self.publish_as,
            end_hooks: hooks_of(self.end_hooks),
            run_limit_key_field: self.run_limit_key_field,
            limit_key_json: self.limit_key_json,
            deadline: self.deadline.map(TaskDeadlineData::into_deadline),
            candidates: candidates_of(self.among),
        }
    }
}

impl ChildData {
    fn into_spec(self) -> GraphChildNodeSpec {
        GraphChildNodeSpec {
            workflow_name: self.workflow_name,
            version: self.version,
            priority_override: self.priority_override,
            static_input: self
                .static_input_json
                .as_deref()
                .map(encode_plain_json_bytes),
            input_bindings: bindings_of(self.input_bindings),
            publish_as: self.publish_as,
            end_hooks: hooks_of(self.end_hooks),
            when_parent_ends: match self.when_parent_ends {
                ParentEndData::Cancel => ChildAtParentEnd::Cancel,
                ParentEndData::KeepRunning => ChildAtParentEnd::KeepRunning,
            },
            run_limit_key_field: self.run_limit_key_field,
            limit_key_json: self.limit_key_json,
            deadline: self.deadline.into_deadline(),
            candidates: candidates_of(self.among),
        }
    }
}

impl DeadlineScopeData {
    fn into_scope(self) -> DeadlineScope {
        match self {
            Self::BeforeFirstAttempt => DeadlineScope::BeforeFirstAttempt,
            Self::BeforeEveryAttempt => DeadlineScope::BeforeEveryAttempt,
        }
    }
}

impl TaskDeadlineData {
    fn into_deadline(self) -> TaskSendDeadline {
        match self {
            Self::At { instant, scope } => TaskSendDeadline::At {
                instant,
                scope: scope.into_scope(),
            },
            Self::AfterDue { micros, scope } => TaskSendDeadline::AfterDue {
                duration: Duration::from_micros(micros),
                scope: scope.into_scope(),
            },
        }
    }
}

impl ChildDeadlineData {
    fn into_deadline(self) -> ChildRunDeadline {
        match self {
            Self::OfVersion => ChildRunDeadline::OfVersion,
            Self::NoDeadline => ChildRunDeadline::NoDeadline,
            Self::AfterDue { micros } => ChildRunDeadline::AfterDue(Duration::from_micros(micros)),
        }
    }
}

impl TimerData {
    fn into_target(self) -> GraphTimerTarget {
        match self {
            Self::AfterDuration { duration_micros } => {
                GraphTimerTarget::AfterDuration { duration_micros }
            }
            Self::Until { instant } => GraphTimerTarget::Until(instant),
        }
    }
}

fn bindings_of(bindings: Vec<BindingData>) -> Vec<NodeInputBinding> {
    bindings
        .into_iter()
        .map(|binding| match binding {
            BindingData::NodeValue {
                field,
                source_step_seq,
            } => NodeInputBinding::NodeValue {
                field,
                source_step_seq,
            },
            BindingData::ValuesOf {
                field,
                source_step_seqs,
            } => NodeInputBinding::ValuesOf {
                field,
                source_step_seqs,
            },
            BindingData::NodeOutcome {
                field,
                source_step_seq,
            } => NodeInputBinding::NodeOutcome {
                field,
                source_step_seq,
            },
            BindingData::OutcomesOf {
                field,
                source_step_seqs,
            } => NodeInputBinding::OutcomesOf {
                field,
                source_step_seqs,
            },
            BindingData::JoinOutcomesOf {
                field,
                source_step_seqs,
            } => NodeInputBinding::JoinOutcomesOf {
                field,
                source_step_seqs,
            },
        })
        .collect()
}

fn hooks_of(hooks: Vec<HookData>) -> Vec<HookTargetSpec> {
    hooks
        .into_iter()
        .map(|hook| match hook {
            HookData::Task {
                task_name,
                deadline,
            } => HookTargetSpec::Task {
                task_name,
                deadline: match deadline {
                    HookDeadlineData::AfterEnd { micros } => {
                        EndHookDeadline::AfterEnd(Duration::from_micros(micros))
                    }
                    HookDeadlineData::NoDeadline => EndHookDeadline::NoDeadline,
                },
            },
            HookData::WorkflowVersion {
                workflow_name,
                version,
            } => HookTargetSpec::WorkflowVersion {
                workflow_name,
                version,
            },
        })
        .collect()
}

impl EndData {
    fn into_rule(self) -> GraphEndRule {
        GraphEndRule {
            output_step_seq: self.output_step_seq,
            completes_when: self.completes_when.into_tree(),
        }
    }
}

/// Why a text graph builder gave no text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphTextFailure {
    /// The builder code raised.
    #[error("{0}")]
    Raised(GraphBuildUserError),
    /// The stored input does not read as the declared input; the builder code
    /// did not run.
    #[error("{0}")]
    InputUnreadable(GraphInputUnreadable),
}

impl From<GraphBuildUserError> for GraphTextFailure {
    fn from(error: GraphBuildUserError) -> Self {
        Self::Raised(error)
    }
}

impl From<GraphTextFailure> for GraphBuildFailure {
    fn from(failure: GraphTextFailure) -> Self {
        match failure {
            GraphTextFailure::Raised(error) => Self::Raised(error),
            GraphTextFailure::InputUnreadable(unreadable) => Self::InputUnreadable(unreadable),
        }
    }
}

/// The future of one run of a text graph builder.
pub type GraphTextFuture<'a> =
    Pin<Box<dyn Future<Output = Result<String, GraphTextFailure>> + Send + 'a>>;

/// The builder of a client in another language: it answers the JSON text of
/// graph blueprint data. [`TextGraphBuilder`] makes it a [`GraphBuilder`].
pub trait GraphTextBuilder: Send + Sync {
    /// Builds the graph of `ctx` and answers its text.
    ///
    /// Errors: [`GraphTextFailure::Raised`] when the builder code raised;
    /// [`GraphTextFailure::InputUnreadable`] when the stored input does not
    /// decode into the declared input type.
    fn build_text<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphTextFuture<'a>;
}

/// A [`GraphBuilder`] over a [`GraphTextBuilder`]: the core parses the text
/// once ([`parse_graph_blueprint_data`]) and gives the blueprint to the
/// build. A text that the parse refuses is [`GraphBuildFailure::DataRefused`].
pub struct TextGraphBuilder<B: GraphTextBuilder>(pub B);

impl<B: GraphTextBuilder> GraphBuilder for TextGraphBuilder<B> {
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        Box::pin(async move {
            let text = self.0.build_text(ctx).await?;
            parse_graph_blueprint_data(&text).map_err(GraphBuildFailure::DataRefused)
        })
    }
}

#[cfg(test)]
mod tests;
