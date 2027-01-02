//! Graph workflow blueprints, `check_inputs` static validation, canonical
//! `perennial_graph_shapes` persistence, deterministic step/child ID minting,
//! and worker-side graph builder registration for Perennial.
//!
//! Design invariants:
//! - Every graph workflow run starts in `build_stage = 2` with no shape and no
//!   step rows; its first active wake-up runs the registered [`GraphBuilder`],
//!   validates the built [`GraphBlueprint`], persists/locks its canonical
//!   `perennial_graph_shapes` row under `LOCK_NS_SHAPE` (`1213354824`), writes
//!   the initial `perennial_workflow_run_steps` rows, and freezes
//!   `build_stage = 1` forever.
//! - Graphs have no `on_error` / pause-on-failure mode: completion and failure
//!   are determined exclusively by `g.end(output, completes_when)`.
//! - Sleep durations must be strictly positive (`> 0`) with no 365-day upper
//!   cap.
//! - Graph size is capped at [`GRAPH_NODE_COUNT_MAXIMUM`] (`10,000`) nodes
//!   (`GRAPH_TOO_MANY_NODES`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, first_row, query_in, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_model::catalog::{DeployCode, WorkflowOrigin};
use perennial_core_model::core::declarations::{HookTargetSpec, RESERVED_END_REQUEST_SIGNAL};

use crate::history::enqueue::TaskSendDeadline;
use crate::history::identity::uuid7::{try_mint_engine_v8_id, uuid_time_birth_at};
use crate::workflow_engine::args_merge::{
    encode_static_input, static_json_object_keys, ArgsMergeError, NodeInputBinding,
    StepInputEncoding,
};
use crate::workflow_engine::call_candidates::CallCandidates;
use crate::workflow_engine::graph_blueprint_data::GraphBlueprintDataRefused;
use crate::workflow_engine::graph_step_definitions::nodes_outside_their_candidates;
use crate::workflow_engine::hooks::model::DeclaredEndHooks;
use crate::workflow_engine::hooks::target_ids::{
    check_end_hook_declaration, EndHookDeclarationRefusal,
};
use crate::workflow_engine::join_tree::GraphJoinTree;
use crate::workflow_engine::join_tree::{
    validate_end_join_tree, validate_node_join_tree, StepGuarantee, StepGuarantees,
};
use crate::workflow_engine::quarantine::{QuarantineDetail, UnreadableRecord};
use crate::workflow_engine::run_origin::WorkflowRunOrigin;
use crate::workflow_engine::signals::WaitMatchKey;
use crate::workflow_engine::start::ChildRunDeadline;
use crate::workflow_engine::value_refusal::ValueRefusal;
use perennial_core_db::db::{ParameterType, Transaction, TypedStatement, WorkDeadline};
use perennial_core_model::core::defaults::{
    GRAPH_NODE_COUNT_MAXIMUM, LOCK_NS_SHAPE, STORED_VALUE_MAXIMUM,
};
use perennial_core_model::core::keys::{MatchKeyRefused, MatchKeyRule};
use perennial_core_model::core::workflow::definition::{
    MAX_WAKE_UP_PRIORITY, MIN_WAKE_UP_PRIORITY,
};

/// Maximum UTF-8 byte length of a graph node ID.
pub const GRAPH_NODE_ID_MAX_BYTES: usize = 255;

/// Default retry count for shape lookup + shared lock races against shape sweep.
pub const DEFAULT_SHAPE_TRIES: usize = 8;

/// Engine-minted UUIDv8 domain tag for workflow step task runs (`origin = 4`).
const STEP_TASK_ID_DOMAIN: &[u8] = b"perennial:0.9:step_task";

/// Engine-minted UUIDv8 domain tag for child workflow runs (`origin = 3`).
const CHILD_WORKFLOW_ID_DOMAIN: &[u8] = b"perennial:0.9:child_workflow";

/// Domain prefix for canonical `perennial_graph_shapes.shape_digest`.
const GRAPH_SHAPE_DIGEST_DOMAIN: &[u8] = b"perennial:0.9:graph_shape:v2";

// ---------------------------------------------------------------------------
// Prepared SQL statements for `perennial_graph_shapes`
// ---------------------------------------------------------------------------

static FIND_GRAPH_SHAPE_BY_DIGEST: TypedStatement = TypedStatement::new(
    "graph_shapes_find_by_digest",
    "SELECT shape_id FROM perennial.perennial_graph_shapes WHERE shape_digest = $1",
    &[ParameterType::Uuid],
);

static LOCK_SHAPE_SHARED: TypedStatement = TypedStatement::new(
    "graph_shapes_lock_shared",
    "SELECT pg_advisory_xact_lock_shared($1, $2)",
    &[ParameterType::Int4, ParameterType::Int4],
);

static LOCK_SHAPE_ALLOC_EXCL: TypedStatement = TypedStatement::new(
    "graph_shapes_lock_alloc_excl",
    "SELECT pg_advisory_xact_lock($1, 0)",
    &[ParameterType::Int4],
);

// The digest too: the shape sweep deletes a shape that no run names, and the id of
// the newest shape is free again then, for another graph.
static VERIFY_GRAPH_SHAPE_EXISTS: TypedStatement = TypedStatement::new(
    "graph_shapes_verify_exists",
    "SELECT shape_id FROM perennial.perennial_graph_shapes \
     WHERE shape_id = $1 AND shape_digest = $2",
    &[ParameterType::Int4, ParameterType::Uuid],
);

static INSERT_GRAPH_SHAPE_NEXT_ID: TypedStatement = TypedStatement::new(
    "graph_shapes_insert_next_id",
    "INSERT INTO perennial.perennial_graph_shapes ( \
         shape_id, shape_digest, created_at, node_count, nodes, edges, policy \
     ) \
     SELECT \
         (coalesce(max(shape_id), 0) + 1)::integer, \
         $1, \
         perennial.perennial_now(), \
         $2, \
         $3, \
         $4, \
         $5 \
     FROM perennial.perennial_graph_shapes \
     ON CONFLICT (shape_digest) DO NOTHING \
     RETURNING shape_id",
    &[
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Bytea,
        ParameterType::Bytea,
        ParameterType::Bytea,
    ],
);

static LOAD_GRAPH_SHAPE_BY_ID: TypedStatement = TypedStatement::new(
    "graph_shapes_load_by_id",
    "SELECT shape_id, shape_digest, created_at, node_count, nodes, edges, policy \
     FROM perennial.perennial_graph_shapes \
     WHERE shape_id = $1",
    &[ParameterType::Int4],
);

// ---------------------------------------------------------------------------
// Deterministic engine-minted step task & child workflow IDs
// ---------------------------------------------------------------------------

/// The birth time of the root workflow run, in milliseconds since 1970: each id
/// that the engine makes for its tree carries it. Pure.
///
/// Errors: the id of the root carries no time, or one before 1970.
fn birth_millis_of_root(root_workflow_run_id: Uuid) -> Result<i64, ContractBreach> {
    uuid_time_birth_at(root_workflow_run_id)
        .map(|birth| birth.timestamp_millis())
        .filter(|birth_ms| *birth_ms >= 0)
        .ok_or_else(|| {
            ContractBreach::does_not_decode(
                format!("the id of the root workflow run {root_workflow_run_id}"),
                "it carries no birth time",
            )
        })
}

/// Mints the deterministic UUIDv8 for a workflow step task run (`origin = 4`)
/// anchored to the root workflow run's birth timestamp so it lands in the exact
/// same retention leaf partition as the root tree. Pure.
///
/// Errors: the id of the root carries no birth time.
pub fn mint_step_task_run_id(
    root_workflow_run_id: Uuid,
    owner_workflow_run_id: Uuid,
    step_seq: i32,
) -> Result<Uuid, ContractBreach> {
    let birth_ms = birth_millis_of_root(root_workflow_run_id)?;
    let seq_bytes = step_seq.to_be_bytes();
    try_mint_engine_v8_id(
        birth_ms,
        STEP_TASK_ID_DOMAIN,
        &[owner_workflow_run_id.as_bytes(), &seq_bytes],
    )
    .map_err(|cause| {
        let id =
            format!("the task run id of step {step_seq} of workflow run {owner_workflow_run_id}");
        ContractBreach::does_not_encode(id, cause)
    })
}

/// Mints the deterministic UUIDv8 for a child workflow run (`origin = 3`)
/// anchored to the root workflow run's birth timestamp. Pure.
///
/// Errors: the id of the root carries no birth time.
pub fn mint_child_workflow_run_id(
    root_workflow_run_id: Uuid,
    parent_workflow_run_id: Uuid,
    step_seq: i32,
) -> Result<Uuid, ContractBreach> {
    let birth_ms = birth_millis_of_root(root_workflow_run_id)?;
    let seq_bytes = step_seq.to_be_bytes();
    try_mint_engine_v8_id(
        birth_ms,
        CHILD_WORKFLOW_ID_DOMAIN,
        &[parent_workflow_run_id.as_bytes(), &seq_bytes],
    )
    .map_err(|cause| {
        let id =
            format!("the child run id of step {step_seq} of workflow run {parent_workflow_run_id}");
        ContractBreach::does_not_encode(id, cause)
    })
}

// ---------------------------------------------------------------------------
// Graph Blueprint Domain Types
// ---------------------------------------------------------------------------

/// Directed dependency edge into a graph node or end join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GraphEdge {
    /// Upstream step sequence (`0..node_count`).
    pub from_step_seq: i32,
    /// `false`: plain `node` (requires upstream step to succeed).
    /// `true`: `node.ended()` (satisfied by any terminal upstream state:
    /// succeeded, failed, skipped, or cancelled).
    pub allow_failure: bool,
}

impl GraphEdge {
    /// Plain dependency edge requiring the upstream step to succeed.
    pub const fn succeeded(from_step_seq: i32) -> Self {
        Self {
            from_step_seq,
            allow_failure: false,
        }
    }

    /// Failure-tolerating `node.ended()` dependency edge.
    pub const fn ended(from_step_seq: i32) -> Self {
        Self {
            from_step_seq,
            allow_failure: true,
        }
    }
}

/// Join combinator evaluated over a node's incoming edges or `g.end(completes_when=...)`.
#[allow(clippy::enum_variant_names)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum GraphJoinRule {
    /// Every listed member edge must be satisfied.
    AllOf,
    /// At least one listed member edge must be satisfied.
    AnyOf,
    /// At least `min_met` (`1..=members.len()`) listed member edges must be satisfied.
    QuorumOf { min_met: u16 },
}

impl GraphJoinRule {
    /// Minimum satisfied edges required for this rule over `member_count` edges.
    pub const fn needed(self, member_count: usize) -> usize {
        match self {
            Self::AllOf => member_count,
            Self::AnyOf => 1,
            Self::QuorumOf { min_met } => min_met as usize,
        }
    }
}

/// Child lifecycle policy when a parent workflow run enters `ENDING`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum ChildAtParentEnd {
    /// Cancel the open child workflow when the parent ends (default for graphs).
    #[default]
    Cancel,
    /// The child workflow keeps running and ends by itself.
    KeepRunning,
}

/// Timer specification for a graph `Sleep` or `SignalWait` deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GraphTimerTarget {
    /// Relative duration strictly `> 0` (no 365-day upper cap) evaluated on `perennial_now()`.
    AfterDuration { duration_micros: i64 },
    /// Absolute UTC instant evaluated on `perennial_now()`.
    Until(DateTime<Utc>),
}

impl GraphTimerTarget {
    /// Creates a relative duration target from a [`Duration`].
    /// Saturates at `i64::MAX` microseconds (~292,000 years); `Duration::ZERO`
    /// is preserved so validation can report `SleepDurationNotPositive`.
    pub fn after_duration(duration: Duration) -> Self {
        let micros = i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
        Self::AfterDuration {
            duration_micros: micros,
        }
    }

    /// Creates an absolute timestamp target.
    pub const fn until(instant: DateTime<Utc>) -> Self {
        Self::Until(instant)
    }

    /// Resolves this target to a concrete UTC timestamp against `now`.
    ///
    /// A duration has no upper cap. One whose end is past the last time of
    /// `DateTime<Utc>` (the year 262142, inside the range of a `timestamptz`)
    /// ends at that last time.
    pub fn resolve_due_at(self, now: DateTime<Utc>) -> DateTime<Utc> {
        match self {
            Self::AfterDuration { duration_micros } => now
                .checked_add_signed(chrono::TimeDelta::microseconds(duration_micros.max(0)))
                .unwrap_or(DateTime::<Utc>::MAX_UTC),
            Self::Until(ts) => ts,
        }
    }
}

/// Specification of a queued task step node (`step.kind = 1`, `origin = 4`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphTaskNodeSpec {
    pub task_name: String,
    pub queue_override: Option<String>,
    pub priority_override: Option<i16>,
    /// Optional per-run static input bytes (1-byte codec header + payload).
    /// Stored on `perennial_workflow_run_steps.static_input` (NOT inside the shared shape),
    /// encoded with the value codec by the build.
    #[serde(default, skip_serializing)]
    pub static_input: Option<Vec<u8>>,
    /// Dataflow bindings resolved from upstream steps at dispatch time.
    pub input_bindings: Vec<NodeInputBinding>,
    /// Optional published value name updated atomically when this step succeeds.
    pub publish_as: Option<String>,
    /// The node's end hooks (0 to `HOOKS_PER_SUBJECT_MAXIMUM` targets). The
    /// build writes their target ids into the shape ([`ShapeNodeMeta`]); the
    /// stored node kind does not hold them.
    #[serde(skip)]
    pub end_hooks: Vec<HookTargetSpec>,
    /// Optional run-limit input field name (forbidden to reference another node).
    pub run_limit_key_field: Option<String>,
    /// The plain canonical JSON of the key value of the task's run limit when
    /// the limit is keyed by an input field: the bytes that a send of the
    /// node's input carries. Per run, like the static input: not in the shape;
    /// the build stores the key digest on the step row.
    #[serde(default, skip_serializing)]
    pub limit_key_json: Option<Vec<u8>>,
    /// Optional deadline before which an attempt of the task step may begin.
    #[serde(default)]
    pub deadline: Option<TaskSendDeadline>,
    /// The definitions that the call of the node can start. The stored node kind
    /// does not hold them.
    #[serde(skip)]
    pub candidates: CallCandidates,
}

impl GraphTaskNodeSpec {
    /// Minimal task node with no overrides or bindings.
    pub fn new(task_name: impl Into<String>) -> Self {
        Self {
            task_name: task_name.into(),
            queue_override: None,
            priority_override: None,
            static_input: None,
            input_bindings: Vec::new(),
            publish_as: None,
            end_hooks: Vec::new(),
            run_limit_key_field: None,
            limit_key_json: None,
            deadline: None,
            candidates: CallCandidates::NotDeclared,
        }
    }
}

/// Specification of a child workflow node (`step.kind = 4`, `origin = 3`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphChildNodeSpec {
    pub workflow_name: String,
    /// Explicit version, or `None` to start the newest registered version.
    pub version: Option<i16>,
    pub priority_override: Option<i16>,
    /// Optional per-run static input bytes (stored per-run on the step row).
    #[serde(default, skip_serializing)]
    pub static_input: Option<Vec<u8>>,
    /// Dataflow bindings resolved from upstream steps at child dispatch time.
    pub input_bindings: Vec<NodeInputBinding>,
    /// Optional published value name updated atomically when this child succeeds.
    pub publish_as: Option<String>,
    /// The node's end hooks (0 to `HOOKS_PER_SUBJECT_MAXIMUM` targets). The
    /// build writes their target ids into the shape ([`ShapeNodeMeta`]); the
    /// stored node kind does not hold them.
    #[serde(skip)]
    pub end_hooks: Vec<HookTargetSpec>,
    pub when_parent_ends: ChildAtParentEnd,
    /// Optional run-limit input field name (forbidden to reference another node).
    pub run_limit_key_field: Option<String>,
    /// The plain canonical JSON of the key value of the child version's run
    /// limit when the limit is keyed by an input field, as for a task node.
    #[serde(default, skip_serializing)]
    pub limit_key_json: Option<Vec<u8>>,
    /// Run deadline override of the child workflow (`OfVersion` uses the
    /// child version's run deadline).
    #[serde(default)]
    pub deadline: ChildRunDeadline,
    /// The definitions that the call of the node can start. The stored node kind
    /// does not hold them.
    #[serde(skip)]
    pub candidates: CallCandidates,
}

impl GraphChildNodeSpec {
    /// Minimal child workflow node cancelling when the parent ends.
    pub fn new(workflow_name: impl Into<String>) -> Self {
        Self {
            workflow_name: workflow_name.into(),
            version: None,
            priority_override: None,
            static_input: None,
            input_bindings: Vec::new(),
            publish_as: None,
            end_hooks: Vec::new(),
            when_parent_ends: ChildAtParentEnd::Cancel,
            run_limit_key_field: None,
            limit_key_json: None,
            deadline: ChildRunDeadline::OfVersion,
            candidates: CallCandidates::NotDeclared,
        }
    }
}

/// Specification of a durable graph sleep node (`step.kind = 5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphSleepNodeSpec {
    pub target: GraphTimerTarget,
}

/// Specification of a graph signal-wait node (`step.kind = 6`, no reply, no `END_REQUEST`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphSignalWaitNodeSpec {
    pub signal_name: String,
    /// What the declaration of the signal says of a match key.
    pub match_key_rule: MatchKeyRule,
    pub match_key: WaitMatchKey,
    pub until: GraphTimerTarget,
    pub publish_as: Option<String>,
}

/// Variant of one node inside a [`GraphBlueprint`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GraphNodeKind {
    Task(GraphTaskNodeSpec),
    ChildWorkflow(GraphChildNodeSpec),
    Sleep(GraphSleepNodeSpec),
    SignalWait(GraphSignalWaitNodeSpec),
    /// Task-free join node (`step.kind = 17`): no work, no input, no value.
    Join,
}

impl GraphNodeKind {
    /// Returns the `perennial_workflow_run_steps.kind` smallint code.
    pub const fn step_kind_code(&self) -> i16 {
        match self {
            Self::Task(_) => 1,
            Self::ChildWorkflow(_) => 4,
            Self::Sleep(_) => 5,
            Self::SignalWait(_) => 6,
            Self::Join => 17,
        }
    }

    /// Whether this node produces a user value readable by `node.value()` or `g.end(output=...)`.
    pub const fn produces_value(&self) -> bool {
        match self {
            Self::Task(_) | Self::ChildWorkflow(_) | Self::SignalWait(_) => true,
            Self::Sleep(_) | Self::Join => false,
        }
    }

    /// Dataflow input bindings declared on this node (empty for Sleep/SignalWait/Join).
    pub fn input_bindings(&self) -> &[NodeInputBinding] {
        match self {
            Self::Task(spec) => &spec.input_bindings,
            Self::ChildWorkflow(spec) => &spec.input_bindings,
            Self::Sleep(_) | Self::SignalWait(_) | Self::Join => &[],
        }
    }

    /// Per-run static input bytes stored on `perennial_workflow_run_steps.static_input`.
    pub fn static_input(&self) -> Option<&[u8]> {
        match self {
            Self::Task(spec) => spec.static_input.as_deref(),
            Self::ChildWorkflow(spec) => spec.static_input.as_deref(),
            Self::Sleep(_) | Self::SignalWait(_) | Self::Join => None,
        }
    }

    /// Optional published value name set when this step succeeds.
    pub fn publish_as(&self) -> Option<&str> {
        match self {
            Self::Task(spec) => spec.publish_as.as_deref(),
            Self::ChildWorkflow(spec) => spec.publish_as.as_deref(),
            Self::SignalWait(spec) => spec.publish_as.as_deref(),
            Self::Sleep(_) | Self::Join => None,
        }
    }

    /// The end hooks that the node declares (none for a node with no work).
    pub fn end_hooks(&self) -> &[HookTargetSpec] {
        match self {
            Self::Task(spec) => &spec.end_hooks,
            Self::ChildWorkflow(spec) => &spec.end_hooks,
            Self::Sleep(_) | Self::SignalWait(_) | Self::Join => &[],
        }
    }

    /// Optional run-limit input field name declared on this node.
    pub fn run_limit_key_field(&self) -> Option<&str> {
        match self {
            Self::Task(spec) => spec.run_limit_key_field.as_deref(),
            Self::ChildWorkflow(spec) => spec.run_limit_key_field.as_deref(),
            Self::Sleep(_) | Self::SignalWait(_) | Self::Join => None,
        }
    }
}

/// One node in a [`GraphBlueprint`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphNodeSpec {
    /// Dense 1-based step number matching `perennial_workflow_run_steps.step_seq`.
    pub step_seq: i32,
    /// Stable human-readable node identifier (`1..=255` UTF-8 bytes, unique per graph).
    pub node_id: String,
    pub kind: GraphNodeKind,
    /// Join tree evaluated for this node's `waits_for` (`None`: root node,
    /// runs immediately; `Some`: must be non-empty and within join-tree bounds).
    pub waits_for: Option<GraphJoinTree>,
}

impl GraphNodeSpec {
    fn flat_waits_for(dependencies: Vec<GraphEdge>) -> Option<GraphJoinTree> {
        if dependencies.is_empty() {
            None
        } else {
            Some(GraphJoinTree::all_of(dependencies))
        }
    }

    /// Creates a task node with `AllOf` join over `dependencies` (root node if empty).
    pub fn task(
        step_seq: i32,
        node_id: impl Into<String>,
        spec: GraphTaskNodeSpec,
        dependencies: Vec<GraphEdge>,
    ) -> Self {
        Self {
            step_seq,
            node_id: node_id.into(),
            kind: GraphNodeKind::Task(spec),
            waits_for: Self::flat_waits_for(dependencies),
        }
    }

    /// Creates a child workflow node with `AllOf` join over `dependencies` (root node if empty).
    pub fn child(
        step_seq: i32,
        node_id: impl Into<String>,
        spec: GraphChildNodeSpec,
        dependencies: Vec<GraphEdge>,
    ) -> Self {
        Self {
            step_seq,
            node_id: node_id.into(),
            kind: GraphNodeKind::ChildWorkflow(spec),
            waits_for: Self::flat_waits_for(dependencies),
        }
    }

    /// Creates a durable sleep node (`step.kind = 5`).
    pub fn sleep(
        step_seq: i32,
        node_id: impl Into<String>,
        target: GraphTimerTarget,
        dependencies: Vec<GraphEdge>,
    ) -> Self {
        Self {
            step_seq,
            node_id: node_id.into(),
            kind: GraphNodeKind::Sleep(GraphSleepNodeSpec { target }),
            waits_for: Self::flat_waits_for(dependencies),
        }
    }

    /// Creates a graph signal-wait node (`step.kind = 6`).
    pub fn signal_wait(
        step_seq: i32,
        node_id: impl Into<String>,
        spec: GraphSignalWaitNodeSpec,
        dependencies: Vec<GraphEdge>,
    ) -> Self {
        Self {
            step_seq,
            node_id: node_id.into(),
            kind: GraphNodeKind::SignalWait(spec),
            waits_for: Self::flat_waits_for(dependencies),
        }
    }

    /// Creates a task-free join node (`step.kind = 17`) with a flat rule over `dependencies`.
    pub fn join(
        step_seq: i32,
        node_id: impl Into<String>,
        join_rule: GraphJoinRule,
        dependencies: Vec<GraphEdge>,
    ) -> Self {
        Self {
            step_seq,
            node_id: node_id.into(),
            kind: GraphNodeKind::Join,
            waits_for: Some(GraphJoinTree::from_edges(join_rule, dependencies)),
        }
    }

    /// Creates a task-free join node (`step.kind = 17`) from a nested [`GraphJoinTree`].
    pub fn join_tree(step_seq: i32, node_id: impl Into<String>, waits_for: GraphJoinTree) -> Self {
        Self {
            step_seq,
            node_id: node_id.into(),
            kind: GraphNodeKind::Join,
            waits_for: Some(waits_for),
        }
    }

    /// Overrides the top-level join rule of this node's `waits_for`.
    pub fn with_join_rule(mut self, join_rule: GraphJoinRule) -> Self {
        match &mut self.waits_for {
            Some(tree) => tree.rule = join_rule,
            None => {
                self.waits_for = Some(GraphJoinTree {
                    rule: join_rule,
                    members: Vec::new(),
                });
            }
        }
        self
    }

    /// Sets a nested [`GraphJoinTree`] as this node's `waits_for`.
    pub fn with_waits_for(mut self, waits_for: GraphJoinTree) -> Self {
        self.waits_for = Some(waits_for);
        self
    }
}

/// Required completion rule declared by `g.end(output=..., completes_when=...)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphEndRule {
    /// Optional output node whose succeeded stored bytes become the workflow's output.
    pub output_step_seq: Option<i32>,
    /// Join tree determining whether the workflow completes or fails (`EndJoinNotMet`).
    pub completes_when: GraphJoinTree,
}

impl GraphEndRule {
    /// Builds `g.end(output, completes_when)` from a nested [`GraphJoinTree`].
    pub fn new(output_step_seq: Option<i32>, completes_when: GraphJoinTree) -> Self {
        Self {
            output_step_seq,
            completes_when,
        }
    }

    /// Builds `g.end(output, AllOf(members))`.
    pub fn all_of(output_step_seq: Option<i32>, members: Vec<GraphEdge>) -> Self {
        Self {
            output_step_seq,
            completes_when: GraphJoinTree::all_of(members),
        }
    }

    /// Builds `g.end(output, AnyOf(members))`.
    pub fn any_of(output_step_seq: Option<i32>, members: Vec<GraphEdge>) -> Self {
        Self {
            output_step_seq,
            completes_when: GraphJoinTree::any_of(members),
        }
    }

    /// Builds `g.end(output, QuorumOf(min_met, members))`.
    pub fn quorum_of(output_step_seq: Option<i32>, min_met: u16, members: Vec<GraphEdge>) -> Self {
        Self {
            output_step_seq,
            completes_when: GraphJoinTree::quorum_of(min_met, members),
        }
    }
}

/// Complete graph workflow blueprint returned by a [`GraphBuilder`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphBlueprint {
    pub nodes: Vec<GraphNodeSpec>,
    pub end: GraphEndRule,
}

// ---------------------------------------------------------------------------
// Graph Builder Trait & Registry
// ---------------------------------------------------------------------------

/// Context supplied to a [`GraphBuilder`] during first-wake-up build or
/// `check_inputs` validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphBuildContext {
    pub workflow_run_id: Uuid,
    pub root_workflow_run_id: Uuid,
    pub parent_workflow_run_id: Option<Uuid>,
    pub workflow_name: String,
    pub version: i16,
    pub origin: WorkflowRunOrigin,
    pub root_origin: WorkflowRunOrigin,
    pub depth: i16,
    /// Decoded plain canonical input bytes when readable, or `None` if opaque.
    pub plain_input: Option<Vec<u8>>,
    /// Raw stored input bytes (1-byte codec header + payload).
    pub stored_input: Vec<u8>,
}

/// Error returned by user graph builder code (quarantines the workflow run with
/// `QuarantineReason::WorkflowCodeRaised`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphBuildUserError {
    pub message: String,
    pub detail: Option<String>,
}

impl GraphBuildUserError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            detail: None,
        }
    }

    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }
}

impl fmt::Display for GraphBuildUserError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for GraphBuildUserError {}

/// The stored input of a graph run does not decode into the input type that
/// the builder declares. The builder code did not run.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the stored input does not decode into its declared type {declared_type}: {cause}")]
pub struct GraphInputUnreadable {
    pub declared_type: String,
    pub cause: String,
}

/// Why a graph builder gave no blueprint.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphBuildFailure {
    /// The builder code raised: a user error. The run is quarantined
    /// `WORKFLOW_CODE_RAISED`.
    #[error("{0}")]
    Raised(GraphBuildUserError),
    /// The builder of a client in another language answered a text that the
    /// parse refused: a defect of the client. The run is quarantined
    /// `GRAPH_BUILD_REFUSED`, with the field path.
    #[error("{0}")]
    DataRefused(GraphBlueprintDataRefused),
    /// The stored input does not read as the declared input. The run is
    /// quarantined `RECORD_UNREADABLE`, with the record `RUN_INPUT`.
    #[error("{0}")]
    InputUnreadable(GraphInputUnreadable),
}

impl From<GraphBuildUserError> for GraphBuildFailure {
    fn from(error: GraphBuildUserError) -> Self {
        Self::Raised(error)
    }
}

/// The future of one run of a graph builder.
pub type GraphBuildFuture<'a> =
    Pin<Box<dyn Future<Output = Result<GraphBlueprint, GraphBuildFailure>> + Send + 'a>>;

/// Worker-side builder producing a [`GraphBlueprint`] for a graph workflow
/// version. The build is asynchronous: a client in another language posts it
/// to its host thread. A synchronous closure is a builder too (the blanket
/// implementation below).
pub trait GraphBuilder: Send + Sync {
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a>;
}

impl<F> GraphBuilder for F
where
    F: Fn(&GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError> + Send + Sync,
{
    fn build<'a>(&'a self, ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
        Box::pin(std::future::ready(
            self(ctx).map_err(GraphBuildFailure::from),
        ))
    }
}

/// Registry of graph builders hosted by a worker, keyed by `(workflow_name, version)`.
#[derive(Default, Clone)]
pub struct GraphBuilderRegistry {
    builders: HashMap<(String, i16), Arc<dyn GraphBuilder>>,
}

impl fmt::Debug for GraphBuilderRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<(&str, i16)> = self
            .builders
            .keys()
            .map(|(name, ver)| (name.as_str(), *ver))
            .collect();
        keys.sort();
        f.debug_struct("GraphBuilderRegistry")
            .field("versions", &keys)
            .finish()
    }
}

impl GraphBuilderRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a builder for `(workflow_name, version)`.
    pub fn register(
        &mut self,
        workflow_name: impl Into<String>,
        version: i16,
        builder: Arc<dyn GraphBuilder>,
    ) -> &mut Self {
        self.builders
            .insert((workflow_name.into(), version), builder);
        self
    }

    /// Registers a closure builder for `(workflow_name, version)`.
    pub fn register_fn<F>(
        &mut self,
        workflow_name: impl Into<String>,
        version: i16,
        builder: F,
    ) -> &mut Self
    where
        F: Fn(&GraphBuildContext) -> Result<GraphBlueprint, GraphBuildUserError>
            + Send
            + Sync
            + 'static,
    {
        self.register(workflow_name, version, Arc::new(builder))
    }

    /// The `(workflow_name, version)` of every registered builder, in order.
    pub fn versions(&self) -> Vec<(&str, i16)> {
        let mut keys: Vec<(&str, i16)> = self
            .builders
            .keys()
            .map(|(name, version)| (name.as_str(), *version))
            .collect();
        keys.sort_unstable();
        keys
    }

    /// Looks up the builder for `(workflow_name, version)`.
    pub fn get(&self, workflow_name: &str, version: i16) -> Option<Arc<dyn GraphBuilder>> {
        self.builders
            .get(&(workflow_name.to_owned(), version))
            .cloned()
    }
}

// ---------------------------------------------------------------------------
// Graph Validation & Caller-Side `check_inputs`
// ---------------------------------------------------------------------------

/// The join of a graph that a problem is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinPlace {
    /// The join that the node waits for: `waits_for`, or the members of a join
    /// node.
    Node { step_seq: i32, node_id: String },
    /// The join that completes the graph: `g.end(completes_when=...)`.
    End,
}

/// Descriptive validation problem returned by [`validate_graph_blueprint`] and
/// [`check_graph_inputs`]. Its sentence for a user is in `graph_problem_text`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GraphValidationProblem {
    /// `check_inputs` was empty (at least one sample input is required).
    CheckInputsEmpty,
    /// Graph contains zero nodes.
    GraphEmpty,
    /// Graph exceeds [`GRAPH_NODE_COUNT_MAXIMUM`] (`10,000`) nodes.
    GraphTooManyNodes { count: usize, maximum: usize },
    /// Node `step_seq` values are not dense `1..=node_count`.
    InvalidStepSeq { expected: i32, actual: i32 },
    /// Node ID is empty or exceeds 255 UTF-8 bytes.
    InvalidNodeId { step_seq: i32, node_id: String },
    /// Two nodes share the same `node_id`.
    DuplicateNodeId {
        node_id: String,
        first_step_seq: i32,
        second_step_seq: i32,
    },
    /// Dependency references a non-existent `step_seq` or self.
    DependencyNotFound { step_seq: i32, dep_step_seq: i32 },
    /// A node lists the same dependency more than once.
    DuplicateDependency { step_seq: i32, dep_step_seq: i32 },
    /// Graph dependency edges contain a cycle.
    GraphCycleDetected,
    /// A node's end hook list is refused: more than `HOOKS_PER_SUBJECT_MAXIMUM`
    /// hooks, or a hook deadline that cannot be stored.
    InvalidEndHooks {
        step_seq: i32,
        refusal: EndHookDeclarationRefusal,
    },
    /// Join node or end join has zero members.
    EmptyJoin { place: JoinPlace },
    /// `QuorumOf(k)` has `k = 0`: a quorum needs at least one member.
    QuorumNotAboveZero {
        place: JoinPlace,
        member_count: usize,
    },
    /// `QuorumOf(k)` has `k` above the member count.
    QuorumAboveMemberCount {
        place: JoinPlace,
        min_met: u16,
        member_count: usize,
    },
    /// `node.value()` or `values_of(...)` references a node that this node
    /// does not wait for: it is not a dependency.
    ValueBindingNotDependency {
        step_seq: i32,
        field: String,
        source_step_seq: i32,
    },
    /// `node.value()` or `values_of(...)` references a dependency that the
    /// `waits_for` of this node does not require to have succeeded.
    ValueBindingNotGuaranteedSucceeded {
        step_seq: i32,
        field: String,
        source_step_seq: i32,
    },
    /// An input binding names a step number that is no node of this graph.
    /// Only a node of another builder run gives one.
    BindingSourceNotFound {
        step_seq: i32,
        field: String,
        source_step_seq: i32,
    },
    /// `node.value()` or `values_of(...)` references a node that produces no
    /// value (a sleep or a join).
    ValueBindingOfNodeWithoutValue {
        step_seq: i32,
        field: String,
        source_step_seq: i32,
    },
    /// `node.outcome()` / `outcomes_of(...)` / `join_outcomes_of(...)`
    /// references a node outside this node's dependency set.
    OutcomeBindingNotDependency {
        step_seq: i32,
        field: String,
        source_step_seq: i32,
    },
    /// Duplicate input binding field name or collision with a static JSON key.
    DuplicateInputField { step_seq: i32, field: String },
    /// Priority override out of `1..=100`.
    InvalidPriority { step_seq: i32, priority: i16 },
    /// Sleep or signal-wait relative duration is `<= 0` (no upper cap!).
    TimerDurationNotPositive { step_seq: i32, duration_micros: i64 },
    /// Task or child node relative deadline duration is zero or past the time range.
    InvalidDeadline { step_seq: i32, duration: Duration },
    /// Graph signal wait names reserved `perennial.end_request` (forbidden on graphs).
    SignalWaitEndRequestForbidden { step_seq: i32 },
    /// Signal wait has empty signal name.
    SignalWaitNameEmpty { step_seq: i32 },
    /// Signal wait does not have the match key form that the declaration of its signal says.
    SignalWaitMatchKeyRefused {
        step_seq: i32,
        refused: MatchKeyRefused,
    },
    /// The match key of a signal wait is empty or too long, so no send can have it.
    SignalWaitMatchKeySizeOutOfRange { step_seq: i32, bytes: usize },
    /// Run-limit key field names a field bound from another node.
    RunLimitFieldIsNodeReference { step_seq: i32, field: String },
    /// `g.end(output=...)` names a step number that is no node of this
    /// graph. Only a node of another builder run gives one.
    OutputNodeNotFound { output_step_seq: i32 },
    /// `g.end(output=...)` names a node that gives no value (a sleep or a
    /// join).
    OutputNodeHasNoValue { output_step_seq: i32 },
    /// `g.end(output=...)` is not guaranteed to succeed when `completes_when` is met.
    OutputNodeNotRequiredByEndJoin { output_step_seq: i32 },
    /// `g.end(completes_when=...)` names a step number that is no node of
    /// this graph. Only a node of another builder run gives one.
    EndJoinMemberNotFound { member_step_seq: i32 },
    /// One level of `g.end(completes_when=...)` names the same node twice.
    EndJoinMemberRepeated { member_step_seq: i32 },
    /// Sink node (out-degree 0) is not covered by `g.end(completes_when=...)`.
    SinkNodeNotInEndJoin { step_seq: i32, node_id: String },
    /// Static input bytes had an invalid codec header or malformed plain JSON.
    InvalidStaticInput { step_seq: i32, reason: String },
    /// Builder raised a user error while running one of `check_inputs`.
    BuilderRaised { input_index: usize, message: String },
    /// The builder of a client answered a text that the parse refused while
    /// the builder ran for one of `check_inputs`.
    BuilderDataRefused {
        input_index: usize,
        refused: GraphBlueprintDataRefused,
    },
    /// A node's definition (its task or its child workflow) is outside the
    /// `step_definitions` of the graph's version, or is not registered.
    NodeDefinitionNotInDefinitions { step_seq: i32, definition: String },
    /// A node's definition is outside the list that the call of the node itself
    /// declares (`among`).
    NodeDefinitionNotInCandidates { step_seq: i32, definition: String },
    /// A join tree exceeds [`GRAPH_JOIN_TREE_MAX_DEPTH`].
    JoinTreeTooDeep {
        place: JoinPlace,
        depth: usize,
        max_depth: usize,
    },
    /// A join tree exceeds [`GRAPH_JOIN_TREE_MAX_NODES`].
    JoinTreeTooLarge {
        place: JoinPlace,
        items: usize,
        max_items: usize,
    },
}

impl GraphValidationProblem {
    /// Stable descriptive problem code matching the catalog.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::CheckInputsEmpty => "GRAPH_CHECK_INPUTS_EMPTY",
            Self::GraphEmpty => "GRAPH_EMPTY",
            Self::GraphTooManyNodes { .. } => "GRAPH_TOO_MANY_NODES",
            Self::InvalidStepSeq { .. } => "GRAPH_INVALID_STEP_SEQ",
            Self::InvalidNodeId { .. } => "GRAPH_INVALID_NODE_ID",
            Self::DuplicateNodeId { .. } => "GRAPH_DUPLICATE_NODE_ID",
            Self::DependencyNotFound { .. } => "GRAPH_DEPENDENCY_NOT_FOUND",
            Self::DuplicateDependency { .. } => "GRAPH_DUPLICATE_DEPENDENCY",
            Self::GraphCycleDetected => "GRAPH_CYCLE_DETECTED",
            Self::InvalidEndHooks { .. } => "GRAPH_INVALID_END_HOOKS",
            Self::EmptyJoin { .. } => "GRAPH_EMPTY_JOIN",
            Self::QuorumNotAboveZero { .. } => "GRAPH_QUORUM_NOT_ABOVE_ZERO",
            Self::QuorumAboveMemberCount { .. } => "GRAPH_QUORUM_ABOVE_MEMBER_COUNT",
            Self::ValueBindingNotDependency { .. } => "GRAPH_VALUE_BINDING_NOT_DEPENDENCY",
            Self::ValueBindingNotGuaranteedSucceeded { .. } => {
                "GRAPH_VALUE_BINDING_NOT_GUARANTEED_SUCCEEDED"
            }
            Self::BindingSourceNotFound { .. } => "GRAPH_BINDING_SOURCE_NOT_FOUND",
            Self::ValueBindingOfNodeWithoutValue { .. } => {
                "GRAPH_VALUE_BINDING_OF_NODE_WITHOUT_VALUE"
            }
            Self::OutcomeBindingNotDependency { .. } => "GRAPH_OUTCOME_BINDING_NOT_DEPENDENCY",
            Self::DuplicateInputField { .. } => "GRAPH_DUPLICATE_INPUT_FIELD",
            Self::InvalidPriority { .. } => "GRAPH_INVALID_PRIORITY",
            Self::TimerDurationNotPositive { .. } => "GRAPH_TIMER_DURATION_NOT_POSITIVE",
            Self::InvalidDeadline { .. } => "GRAPH_INVALID_DEADLINE",
            Self::SignalWaitEndRequestForbidden { .. } => "GRAPH_SIGNAL_WAIT_END_REQUEST_FORBIDDEN",
            Self::SignalWaitNameEmpty { .. } => "GRAPH_SIGNAL_WAIT_NAME_EMPTY",
            Self::SignalWaitMatchKeyRefused { refused, .. } => refused.invalid_call().as_str(),
            Self::SignalWaitMatchKeySizeOutOfRange { .. } => "SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE",
            Self::RunLimitFieldIsNodeReference { .. } => "RUN_LIMIT_FIELD_IS_NODE_REFERENCE",
            Self::OutputNodeNotFound { .. } => "GRAPH_OUTPUT_NODE_NOT_FOUND",
            Self::OutputNodeHasNoValue { .. } => "GRAPH_OUTPUT_NODE_HAS_NO_VALUE",
            Self::OutputNodeNotRequiredByEndJoin { .. } => "OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN",
            Self::EndJoinMemberNotFound { .. } => "GRAPH_END_JOIN_MEMBER_NOT_FOUND",
            Self::EndJoinMemberRepeated { .. } => "GRAPH_END_JOIN_MEMBER_REPEATED",
            Self::SinkNodeNotInEndJoin { .. } => "SINK_NODE_NOT_IN_END_JOIN",
            Self::InvalidStaticInput { .. } => "GRAPH_INVALID_STATIC_INPUT",
            Self::BuilderRaised { .. } => "GRAPH_BUILDER_RAISED",
            Self::BuilderDataRefused { .. } => "GRAPH_BUILDER_DATA_REFUSED",
            Self::NodeDefinitionNotInDefinitions { .. } => "NODE_DEFINITION_NOT_IN_DEFINITIONS",
            Self::NodeDefinitionNotInCandidates { .. } => "NODE_DEFINITION_NOT_IN_CANDIDATES",
            Self::JoinTreeTooDeep { .. } => "GRAPH_JOIN_TREE_TOO_DEEP",
            Self::JoinTreeTooLarge { .. } => "GRAPH_JOIN_TREE_TOO_LARGE",
        }
    }
}

/// A node's end hook list: 0 to `HOOKS_PER_SUBJECT_MAXIMUM` hooks, each task
/// target with a deadline that can be stored.
fn validate_node_end_hooks(declared: &[HookTargetSpec]) -> Result<(), EndHookDeclarationRefusal> {
    check_end_hook_declaration(declared)
}

/// The problem of the match key of one signal wait: its form against the
/// declaration of the signal, then the size of its text. Pure.
fn match_key_problem(
    step_seq: i32,
    spec: &GraphSignalWaitNodeSpec,
) -> Option<GraphValidationProblem> {
    let given = match spec.match_key {
        WaitMatchKey::NotGiven => None,
        WaitMatchKey::Given { .. } | WaitMatchKey::SizeOutOfRange { .. } => Some(spec.match_key),
    };
    match spec.match_key_rule.take(given) {
        Err(refused) => {
            Some(GraphValidationProblem::SignalWaitMatchKeyRefused { step_seq, refused })
        }
        Ok(Some(WaitMatchKey::SizeOutOfRange { bytes })) => {
            Some(GraphValidationProblem::SignalWaitMatchKeySizeOutOfRange { step_seq, bytes })
        }
        Ok(Some(WaitMatchKey::Given { .. } | WaitMatchKey::NotGiven) | None) => None,
    }
}

/// Validates a built [`GraphBlueprint`] against all structural, typing,
/// join, dataflow, timer, and end-rule invariants.
pub fn validate_graph_blueprint(bp: &GraphBlueprint) -> Result<(), Vec<GraphValidationProblem>> {
    let mut problems = Vec::new();

    if bp.nodes.is_empty() {
        problems.push(GraphValidationProblem::GraphEmpty);
        return Err(problems);
    }

    if bp.nodes.len() > GRAPH_NODE_COUNT_MAXIMUM {
        problems.push(GraphValidationProblem::GraphTooManyNodes {
            count: bp.nodes.len(),
            maximum: GRAPH_NODE_COUNT_MAXIMUM,
        });
        return Err(problems);
    }

    problems.extend(nodes_outside_their_candidates(bp));

    let node_count = bp.nodes.len();
    let mut node_by_seq: HashMap<i32, &GraphNodeSpec> = HashMap::with_capacity(node_count);
    let mut seen_ids: HashMap<&str, i32> = HashMap::with_capacity(node_count);

    for (idx, node) in bp.nodes.iter().enumerate() {
        let expected_seq = i32::try_from(idx + 1).unwrap_or(i32::MAX);
        if node.step_seq != expected_seq {
            problems.push(GraphValidationProblem::InvalidStepSeq {
                expected: expected_seq,
                actual: node.step_seq,
            });
        }
        if node.node_id.is_empty() || node.node_id.len() > GRAPH_NODE_ID_MAX_BYTES {
            problems.push(GraphValidationProblem::InvalidNodeId {
                step_seq: node.step_seq,
                node_id: node.node_id.clone(),
            });
        } else if let Some(&first_step_seq) = seen_ids.get(node.node_id.as_str()) {
            problems.push(GraphValidationProblem::DuplicateNodeId {
                node_id: node.node_id.clone(),
                first_step_seq,
                second_step_seq: node.step_seq,
            });
        } else {
            seen_ids.insert(node.node_id.as_str(), node.step_seq);
        }
        node_by_seq.insert(node.step_seq, node);
    }

    // Track in-degree and outgoing edges for Kahn cycle detection and sink check.
    let mut in_degree: HashMap<i32, usize> = HashMap::with_capacity(node_count);
    let mut outgoing: HashMap<i32, Vec<i32>> = HashMap::with_capacity(node_count);
    for node in &bp.nodes {
        in_degree.insert(node.step_seq, 0);
        outgoing.insert(node.step_seq, Vec::new());
    }

    for node in &bp.nodes {
        if let Err(refusal) = validate_node_end_hooks(node.kind.end_hooks()) {
            problems.push(GraphValidationProblem::InvalidEndHooks {
                step_seq: node.step_seq,
                refusal,
            });
        }
        // Validate per-kind settings.
        match &node.kind {
            GraphNodeKind::Task(spec) => {
                if let Some(prio) = spec.priority_override {
                    if !(MIN_WAKE_UP_PRIORITY..=MAX_WAKE_UP_PRIORITY).contains(&prio) {
                        problems.push(GraphValidationProblem::InvalidPriority {
                            step_seq: node.step_seq,
                            priority: prio,
                        });
                    }
                }
                if let Some(TaskSendDeadline::AfterDue { duration, .. }) = spec.deadline {
                    if duration.is_zero() || chrono::Duration::from_std(duration).is_err() {
                        problems.push(GraphValidationProblem::InvalidDeadline {
                            step_seq: node.step_seq,
                            duration,
                        });
                    }
                }
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                if let Some(prio) = spec.priority_override {
                    if !(MIN_WAKE_UP_PRIORITY..=MAX_WAKE_UP_PRIORITY).contains(&prio) {
                        problems.push(GraphValidationProblem::InvalidPriority {
                            step_seq: node.step_seq,
                            priority: prio,
                        });
                    }
                }
                if let ChildRunDeadline::AfterDue(duration) = spec.deadline {
                    if duration.is_zero() || chrono::Duration::from_std(duration).is_err() {
                        problems.push(GraphValidationProblem::InvalidDeadline {
                            step_seq: node.step_seq,
                            duration,
                        });
                    }
                }
            }
            GraphNodeKind::Sleep(spec) => {
                if let GraphTimerTarget::AfterDuration { duration_micros } = spec.target {
                    if duration_micros <= 0 {
                        problems.push(GraphValidationProblem::TimerDurationNotPositive {
                            step_seq: node.step_seq,
                            duration_micros,
                        });
                    }
                }
            }
            GraphNodeKind::SignalWait(spec) => {
                if spec.signal_name.is_empty() {
                    problems.push(GraphValidationProblem::SignalWaitNameEmpty {
                        step_seq: node.step_seq,
                    });
                } else if spec.signal_name == RESERVED_END_REQUEST_SIGNAL {
                    problems.push(GraphValidationProblem::SignalWaitEndRequestForbidden {
                        step_seq: node.step_seq,
                    });
                }
                problems.extend(match_key_problem(node.step_seq, spec));
                if let GraphTimerTarget::AfterDuration { duration_micros } = spec.until {
                    if duration_micros <= 0 {
                        problems.push(GraphValidationProblem::TimerDurationNotPositive {
                            step_seq: node.step_seq,
                            duration_micros,
                        });
                    }
                }
            }
            GraphNodeKind::Join => {
                if node.waits_for.is_none() {
                    problems.push(GraphValidationProblem::EmptyJoin {
                        place: JoinPlace::Node {
                            step_seq: node.step_seq,
                            node_id: node.node_id.clone(),
                        },
                    });
                }
            }
        }

        // Validate dependencies & nested join-tree bounds.
        if let Some(ref waits_for) = node.waits_for {
            let valid_deps = validate_node_join_tree(node, waits_for, &node_by_seq, &mut problems);
            for dep_seq in valid_deps {
                if let Some(deg) = in_degree.get_mut(&node.step_seq) {
                    *deg += 1;
                }
                if let Some(outs) = outgoing.get_mut(&dep_seq) {
                    outs.push(node.step_seq);
                }
            }
        }
    }

    // Kahn topological sort to detect cycles before recursive join reachability checks.
    let mut queue: VecDeque<i32> = in_degree
        .iter()
        .filter_map(|(&seq, &deg)| (deg == 0).then_some(seq))
        .collect();
    let mut visited = 0usize;
    while let Some(seq) = queue.pop_front() {
        visited += 1;
        if let Some(children) = outgoing.get(&seq) {
            for &child in children {
                if let Some(deg) = in_degree.get_mut(&child) {
                    *deg = deg.saturating_sub(1);
                    if *deg == 0 {
                        queue.push_back(child);
                    }
                }
            }
        }
    }
    let is_acyclic = visited == node_count;
    if !is_acyclic {
        problems.push(GraphValidationProblem::GraphCycleDetected);
    }

    // Validate per-node dataflow bindings, static input collisions, and run-limit fields.
    let mut guarantees = StepGuarantees::new(&node_by_seq);
    if is_acyclic {
        for node in &bp.nodes {
            let bindings = node.kind.input_bindings();
            let mut static_keys: HashSet<String> = HashSet::new();
            if let Some(static_bytes) = node.kind.static_input() {
                match static_json_object_keys(static_bytes) {
                    Ok(Some(keys)) => {
                        for k in keys {
                            static_keys.insert(k);
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        problems.push(GraphValidationProblem::InvalidStaticInput {
                            step_seq: node.step_seq,
                            reason: err.to_string(),
                        });
                    }
                }
            }

            let direct_deps: HashSet<i32> = node
                .waits_for
                .as_ref()
                .map_or_else(HashSet::new, GraphJoinTree::leaf_step_seqs);
            // One walk of the join tree answers every binding of the node; only a node with
            // bindings needs it.
            let tree_facts = match (&node.waits_for, bindings.is_empty()) {
                (Some(tree), false) => Some(guarantees.facts_of(tree)),
                (Some(_), true) | (None, _) => None,
            };
            // A dependency, itself or through the Join nodes that the node waits for.
            let is_reached = |src: i32| {
                tree_facts
                    .as_ref()
                    .is_some_and(|facts| guarantees.reaches(facts, src))
            };

            let mut seen_fields: HashSet<&str> = HashSet::with_capacity(bindings.len());
            for binding in bindings {
                let field = binding.field();
                if !seen_fields.insert(field) || static_keys.contains(field) {
                    problems.push(GraphValidationProblem::DuplicateInputField {
                        step_seq: node.step_seq,
                        field: field.to_owned(),
                    });
                }
                if node.kind.run_limit_key_field() == Some(field) {
                    problems.push(GraphValidationProblem::RunLimitFieldIsNodeReference {
                        step_seq: node.step_seq,
                        field: field.to_owned(),
                    });
                }

                for src in binding.source_step_seqs() {
                    let Some(source) = node_by_seq.get(&src) else {
                        problems.push(GraphValidationProblem::BindingSourceNotFound {
                            step_seq: node.step_seq,
                            field: field.to_owned(),
                            source_step_seq: src,
                        });
                        continue;
                    };
                    if binding.requires_succeeded() {
                        let produces = source.kind.produces_value();
                        let is_dependency = is_reached(src);
                        let guarantee = match (produces, is_dependency) {
                            (true, true) => tree_facts
                                .as_ref()
                                .map(|facts| guarantees.guarantee(facts, src)),
                            (false, _) | (true, false) => None,
                        };
                        let problem = match (produces, is_dependency) {
                            (false, _) => {
                                Some(GraphValidationProblem::ValueBindingOfNodeWithoutValue {
                                    step_seq: node.step_seq,
                                    field: field.to_owned(),
                                    source_step_seq: src,
                                })
                            }
                            (true, false) => {
                                Some(GraphValidationProblem::ValueBindingNotDependency {
                                    step_seq: node.step_seq,
                                    field: field.to_owned(),
                                    source_step_seq: src,
                                })
                            }
                            (true, true) if guarantee == Some(StepGuarantee::NotGuaranteed) => {
                                Some(GraphValidationProblem::ValueBindingNotGuaranteedSucceeded {
                                    step_seq: node.step_seq,
                                    field: field.to_owned(),
                                    source_step_seq: src,
                                })
                            }
                            (true, true) => None,
                        };
                        problems.extend(problem);
                    } else {
                        let allowed = match binding {
                            NodeInputBinding::JoinOutcomesOf { .. } => is_reached(src),
                            NodeInputBinding::NodeValue { .. }
                            | NodeInputBinding::ValuesOf { .. }
                            | NodeInputBinding::NodeOutcome { .. }
                            | NodeInputBinding::OutcomesOf { .. } => direct_deps.contains(&src),
                        };
                        if !allowed {
                            problems.push(GraphValidationProblem::OutcomeBindingNotDependency {
                                step_seq: node.step_seq,
                                field: field.to_owned(),
                                source_step_seq: src,
                            });
                        }
                    }
                }
            }
        }
    }

    // Validate `g.end(output, completes_when)`.
    let end_problems_before = problems.len();
    let seen_end_members =
        validate_end_join_tree(&bp.end.completes_when, &node_by_seq, &mut problems);
    let end_tree_bounded = !problems[end_problems_before..].iter().any(|p| {
        matches!(
            p,
            GraphValidationProblem::JoinTreeTooDeep { .. }
                | GraphValidationProblem::JoinTreeTooLarge { .. }
        )
    });
    if end_tree_bounded && !bp.end.completes_when.members.is_empty() {
        // Every sink node (out-degree 0) must be named in `completes_when`.
        for node in &bp.nodes {
            let out_deg = outgoing.get(&node.step_seq).map_or(0, Vec::len);
            if out_deg == 0 && !seen_end_members.contains(&node.step_seq) {
                problems.push(GraphValidationProblem::SinkNodeNotInEndJoin {
                    step_seq: node.step_seq,
                    node_id: node.node_id.clone(),
                });
            }
        }

        // Validate `output_step_seq` is a node of this graph, is value-producing AND is
        // guaranteed to succeed by `completes_when`.
        if let Some(out_seq) = bp.end.output_step_seq {
            match node_by_seq.get(&out_seq) {
                None => problems.push(GraphValidationProblem::OutputNodeNotFound {
                    output_step_seq: out_seq,
                }),
                Some(out_node) if !out_node.kind.produces_value() => {
                    problems.push(GraphValidationProblem::OutputNodeHasNoValue {
                        output_step_seq: out_seq,
                    });
                }
                Some(_) => {
                    if is_acyclic {
                        let end_facts = guarantees.facts_of(&bp.end.completes_when);
                        let required = guarantees.guarantee(&end_facts, out_seq);
                        if required == StepGuarantee::NotGuaranteed {
                            problems.push(GraphValidationProblem::OutputNodeNotRequiredByEndJoin {
                                output_step_seq: out_seq,
                            });
                        }
                    }
                }
            }
        }
    }

    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems)
    }
}

/// Offline caller-side `check_inputs` validation: executes `builder`
/// on every provided input without touching any database and validates every
/// produced [`GraphBlueprint`].
pub async fn check_graph_inputs(
    workflow_name: &str,
    version: i16,
    builder: &dyn GraphBuilder,
    check_inputs: &[Vec<u8>],
) -> Result<Vec<GraphBlueprint>, Vec<GraphValidationProblem>> {
    if check_inputs.is_empty() {
        return Err(vec![GraphValidationProblem::CheckInputsEmpty]);
    }

    let mut built = Vec::with_capacity(check_inputs.len());
    let mut all_problems = Vec::new();
    for (idx, plain) in check_inputs.iter().enumerate() {
        let mut stored = Vec::with_capacity(1 + plain.len());
        stored.push(perennial_core_model::core::value_codec::CODEC_HEADER_PLAIN);
        stored.extend_from_slice(plain);
        let ctx = GraphBuildContext {
            workflow_run_id: Uuid::nil(),
            root_workflow_run_id: Uuid::nil(),
            parent_workflow_run_id: None,
            workflow_name: workflow_name.to_owned(),
            version,
            origin: WorkflowRunOrigin::SentByCaller,
            root_origin: WorkflowRunOrigin::SentByCaller,
            depth: 0,
            plain_input: Some(plain.clone()),
            stored_input: stored,
        };
        match builder.build(&ctx).await {
            Ok(bp) => match validate_graph_blueprint(&bp) {
                Ok(()) => built.push(bp),
                Err(probs) => all_problems.extend(probs),
            },
            Err(GraphBuildFailure::Raised(err)) => {
                all_problems.push(GraphValidationProblem::BuilderRaised {
                    input_index: idx,
                    message: err.message,
                });
            }
            Err(GraphBuildFailure::DataRefused(refused)) => {
                all_problems.push(GraphValidationProblem::BuilderDataRefused {
                    input_index: idx,
                    refused,
                });
            }
            Err(GraphBuildFailure::InputUnreadable(unreadable)) => {
                all_problems.push(GraphValidationProblem::BuilderRaised {
                    input_index: idx,
                    message: unreadable.to_string(),
                });
            }
        }
    }

    if all_problems.is_empty() {
        Ok(built)
    } else {
        Err(all_problems)
    }
}

/// The static input of a node that has no stored form.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the static input of step {step_seq} ({node_id}) does not encode for storage: {cause}")]
pub struct StaticInputNotEncoded {
    pub step_seq: i32,
    pub node_id: String,
    pub cause: ArgsMergeError,
}

impl StaticInputNotEncoded {
    /// The refusal of the input: a failure of the codec, or the quarantine of a value
    /// that does not store (a stored form above the bound of its column). Pure.
    pub fn refusal(self) -> ValueRefusal {
        let detail =
            QuarantineDetail::record_unreadable(UnreadableRecord::ValueToStore, &self.to_string());
        match self.cause {
            ArgsMergeError::Codec(cause) => {
                let what = format!(
                    "the static input of step {} ({})",
                    self.step_seq, self.node_id
                );
                ValueRefusal::of_codec(cause, what, |_| detail)
            }
            ArgsMergeError::InvalidCodecHeader { .. }
            | ArgsMergeError::InvalidPlainJson { .. }
            | ArgsMergeError::DuplicateField { .. }
            | ArgsMergeError::ValueBindingNotSucceeded { .. }
            | ArgsMergeError::MissingOutcome { .. }
            | ArgsMergeError::InputTooLarge { .. }
            | ArgsMergeError::PlainInputTooLarge { .. }
            | ArgsMergeError::MalformedEnvelope { .. } => ValueRefusal::Quarantine(detail),
        }
    }
}

/// `blueprint` with the static input of every node in the form that its step
/// row stores: encoded with the codec of `encoding` for the `Input` role of the
/// run's tree. Pure but for the codec.
///
/// The stored value limit of the cluster is not applied: a node whose input is
/// above it fails when it starts.
///
/// Errors: [`StaticInputNotEncoded`] for the first static input that the codec
/// does not encode, or whose stored form is above [`STORED_VALUE_MAXIMUM`], the
/// bound of the column.
pub fn encode_static_inputs(
    mut blueprint: GraphBlueprint,
    encoding: StepInputEncoding<'_>,
) -> Result<GraphBlueprint, StaticInputNotEncoded> {
    for node in &mut blueprint.nodes {
        let static_input = match &mut node.kind {
            GraphNodeKind::Task(spec) => &mut spec.static_input,
            GraphNodeKind::ChildWorkflow(spec) => &mut spec.static_input,
            GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => {
                continue;
            }
        };
        let Some(framed) = static_input.as_deref() else {
            continue;
        };
        let stored =
            encode_static_input(framed, STORED_VALUE_MAXIMUM, encoding).map_err(|cause| {
                StaticInputNotEncoded {
                    step_seq: node.step_seq,
                    node_id: node.node_id.clone(),
                    cause,
                }
            })?;
        *static_input = Some(stored);
    }
    Ok(blueprint)
}

// ---------------------------------------------------------------------------
// Canonical `perennial_graph_shapes` Serialization & Persistence
// ---------------------------------------------------------------------------

/// Decoded canonical graph shape persisted in `perennial_graph_shapes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedGraphShape {
    pub shape_id: i32,
    pub shape_digest: Uuid,
    pub created_at: DateTime<Utc>,
    pub nodes: Vec<ShapeNodeMeta>,
    /// Outgoing adjacency list keyed by `from_step_seq`: `(to_step_seq, allow_failure)`.
    pub outgoing_edges: BTreeMap<i32, Vec<(i32, bool)>>,
    pub policy: GraphEndRule,
}

impl DecodedGraphShape {
    /// Looks up a node metadata entry by 1-based `step_seq`.
    pub fn node(&self, step_seq: i32) -> Option<&ShapeNodeMeta> {
        let idx = step_seq
            .checked_sub(1)
            .and_then(|zero_based| usize::try_from(zero_based).ok())?;
        let found = self.nodes.get(idx)?;
        (found.step_seq == step_seq).then_some(found)
    }

    /// Looks up a node metadata entry by human-readable `node_id`.
    pub fn node_by_id(&self, node_id: &str) -> Option<&ShapeNodeMeta> {
        self.nodes.iter().find(|n| n.node_id == node_id)
    }
}

/// Immutable per-node metadata stored inside `perennial_graph_shapes.nodes`
/// (contains NO per-run static input bytes so identical graph shapes deduplicate).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShapeNodeMeta {
    pub step_seq: i32,
    pub node_id: String,
    pub kind: GraphNodeKind,
    /// Join tree evaluated for this node's `waits_for` (`None`: root node).
    pub waits_for: Option<GraphJoinTree>,
    /// The node's end hooks as registered target ids, in hook index order
    /// (empty: no hook).
    pub hook_target_ids: Vec<i32>,
}

/// Outgoing adjacency edge persisted in `perennial_graph_shapes.edges`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct ShapeEdgeTuple {
    from_step_seq: i32,
    to_step_seq: i32,
    allow_failure: bool,
}

/// Encoded `(shape_digest, node_count, nodes, edges, policy)` ready for
/// `perennial_graph_shapes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedGraphShape {
    pub shape_digest: Uuid,
    pub node_count: i16,
    pub nodes: Vec<u8>,
    pub edges: Vec<u8>,
    pub policy: Vec<u8>,
}

/// Encodes a validated [`GraphBlueprint`] into canonical `perennial_graph_shapes`
/// byte columns and computes its deterministic 128-bit `shape_digest`.
/// `node_hooks` holds the registered hook list of each node that declares end
/// hooks, by step number. Pure.
///
/// Errors: the nodes are more than their count column holds, or a part does
/// not encode as JSON.
pub fn encode_graph_shape(
    bp: &GraphBlueprint,
    node_hooks: &BTreeMap<i32, DeclaredEndHooks>,
) -> Result<EncodedGraphShape, ContractBreach> {
    let node_count = i16::try_from(bp.nodes.len()).map_err(|_| {
        ContractBreach::does_not_encode(
            "the node count of a graph shape",
            format!("{} nodes do not fit a smallint", bp.nodes.len()),
        )
    })?;

    let mut shape_nodes = Vec::with_capacity(bp.nodes.len());
    let mut edge_tuples = Vec::new();
    for node in &bp.nodes {
        let sanitized_kind = match &node.kind {
            GraphNodeKind::Task(spec) => {
                let mut cloned = spec.clone();
                cloned.static_input = None;
                cloned.limit_key_json = None;
                GraphNodeKind::Task(cloned)
            }
            GraphNodeKind::ChildWorkflow(spec) => {
                let mut cloned = spec.clone();
                cloned.static_input = None;
                cloned.limit_key_json = None;
                GraphNodeKind::ChildWorkflow(cloned)
            }
            GraphNodeKind::Sleep(spec) => GraphNodeKind::Sleep(*spec),
            GraphNodeKind::SignalWait(spec) => GraphNodeKind::SignalWait(spec.clone()),
            GraphNodeKind::Join => GraphNodeKind::Join,
        };
        let hook_target_ids = node_hooks
            .get(&node.step_seq)
            .and_then(DeclaredEndHooks::stored_ids)
            .unwrap_or_default();
        shape_nodes.push(ShapeNodeMeta {
            step_seq: node.step_seq,
            node_id: node.node_id.clone(),
            kind: sanitized_kind,
            waits_for: node.waits_for.clone(),
            hook_target_ids,
        });
        if let Some(ref waits_for) = node.waits_for {
            for (from_step_seq, allow_failure) in waits_for.distinct_edges() {
                edge_tuples.push(ShapeEdgeTuple {
                    from_step_seq,
                    to_step_seq: node.step_seq,
                    allow_failure,
                });
            }
        }
    }
    edge_tuples.sort_by_key(|e| (e.from_step_seq, e.to_step_seq, e.allow_failure));

    let nodes = serde_json::to_vec(&shape_nodes).map_err(|cause| {
        ContractBreach::does_not_encode("the node list of a graph shape", cause)
    })?;
    let edges = serde_json::to_vec(&edge_tuples).map_err(|cause| {
        ContractBreach::does_not_encode("the edge list of a graph shape", cause)
    })?;
    let policy = serde_json::to_vec(&bp.end)
        .map_err(|cause| ContractBreach::does_not_encode("the policy of a graph shape", cause))?;

    let mut hasher = Sha256::new();
    hasher.update(GRAPH_SHAPE_DIGEST_DOMAIN);
    hasher.update((nodes.len() as u64).to_be_bytes());
    hasher.update(&nodes);
    hasher.update((edges.len() as u64).to_be_bytes());
    hasher.update(&edges);
    hasher.update((policy.len() as u64).to_be_bytes());
    hasher.update(&policy);
    let digest_bytes = hasher.finalize();
    let mut uuid_bytes = [0u8; 16];
    uuid_bytes.copy_from_slice(&digest_bytes[..16]);
    // Set RFC 9562 version 8 + variant bits for clean canonical UUID representation.
    uuid_bytes[6] = (uuid_bytes[6] & 0x0f) | 0x80;
    uuid_bytes[8] = (uuid_bytes[8] & 0x3f) | 0x80;
    let shape_digest = Uuid::from_bytes(uuid_bytes);

    Ok(EncodedGraphShape {
        shape_digest,
        node_count,
        nodes,
        edges,
        policy,
    })
}

/// Decodes a `perennial_graph_shapes` row into [`DecodedGraphShape`]. Pure.
///
/// Errors: the nodes, the edges or the policy do not decode.
pub fn decode_graph_shape(
    shape_id: i32,
    shape_digest: Uuid,
    created_at: DateTime<Utc>,
    nodes_bytes: &[u8],
    edges_bytes: &[u8],
    policy_bytes: &[u8],
) -> Result<DecodedGraphShape, ContractBreach> {
    let broken = |column: &str, cause: serde_json::Error| {
        let part = format!("the column {column} of graph shape {shape_id}");
        ContractBreach::does_not_decode(part, cause)
    };
    let nodes: Vec<ShapeNodeMeta> =
        serde_json::from_slice(nodes_bytes).map_err(|cause| broken("nodes", cause))?;
    let edge_tuples: Vec<ShapeEdgeTuple> =
        serde_json::from_slice(edges_bytes).map_err(|cause| broken("edges", cause))?;
    let policy: GraphEndRule =
        serde_json::from_slice(policy_bytes).map_err(|cause| broken("policy", cause))?;

    let mut outgoing_edges: BTreeMap<i32, Vec<(i32, bool)>> = BTreeMap::new();
    for edge in edge_tuples {
        outgoing_edges
            .entry(edge.from_step_seq)
            .or_default()
            .push((edge.to_step_seq, edge.allow_failure));
    }

    Ok(DecodedGraphShape {
        shape_id,
        shape_digest,
        created_at,
        nodes,
        outgoing_edges,
        policy,
    })
}

/// Outcome of persisting or finding and locking a canonical graph shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShapePersistOutcome {
    /// Canonical `shape_id` exists and is locked in shared mode under `LOCK_NS_SHAPE`.
    Locked { shape_id: i32 },
    /// Shape sweeper concurrently deleted the shape across all retry attempts
    /// (`GRAPH_SHAPE_RACE_REPEATED`); caller should roll back and yield.
    ShapeRaceRepeated,
}

/// Finds or inserts `encoded` in `perennial_graph_shapes`, acquires
/// `pg_advisory_xact_lock_shared(LOCK_NS_SHAPE, shape_id)`, and verifies that the
/// row still holds this shape, retrying up to `max_tries` times
/// (`DEFAULT_SHAPE_TRIES`): the shape sweep of the recovery pass can delete it
/// before the lock.
///
/// Lock order: caller has already locked the workflow run row + `1213354823`
/// and has NOT yet acquired `1213354828` or locked any in-flight rows.
/// Cold inserts serialize under sentinel key `(LOCK_NS_SHAPE, 0)` (which is
/// strictly `<` any positive `shape_id >= 1`, preserving ascending second-key
/// order within `LOCK_NS_SHAPE`).
pub async fn persist_and_lock_graph_shape_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    encoded: &EncodedGraphShape,
    max_tries: usize,
    deadline: WorkDeadline,
) -> Result<ShapePersistOutcome, BrokerError> {
    let tries = max_tries.max(1);
    for _ in 0..tries {
        // Fast path: look up existing shape by digest without taking sentinel lock 0.
        let found_rows = query_in(
            tx,
            log,
            &FIND_GRAPH_SHAPE_BY_DIGEST
                .bind()
                .value(&encoded.shape_digest)
                .finish(),
            deadline,
        )
        .await?;

        let shape_id = if let Some(row) = first_row(found_rows) {
            column(&row, &FIND_GRAPH_SHAPE_BY_DIGEST, "shape_id")?
        } else {
            // Cold path: serialize new shape_id allocation under sentinel (LOCK_NS_SHAPE, 0).
            let _ = query_in(
                tx,
                log,
                &LOCK_SHAPE_ALLOC_EXCL.bind().value(&LOCK_NS_SHAPE).finish(),
                deadline,
            )
            .await?;

            let ins_rows = query_in(
                tx,
                log,
                &INSERT_GRAPH_SHAPE_NEXT_ID
                    .bind()
                    .value(&encoded.shape_digest)
                    .value(&encoded.node_count)
                    .value(&encoded.nodes)
                    .value(&encoded.edges)
                    .value(&encoded.policy)
                    .finish(),
                deadline,
            )
            .await?;
            if let Some(row) = first_row(ins_rows) {
                column(&row, &INSERT_GRAPH_SHAPE_NEXT_ID, "shape_id")?
            } else {
                let recheck = query_in(
                    tx,
                    log,
                    &FIND_GRAPH_SHAPE_BY_DIGEST
                        .bind()
                        .value(&encoded.shape_digest)
                        .finish(),
                    deadline,
                )
                .await?;
                let Some(row) = first_row(recheck) else {
                    continue;
                };
                column(&row, &FIND_GRAPH_SHAPE_BY_DIGEST, "shape_id")?
            }
        };

        let _ = query_in(
            tx,
            log,
            &LOCK_SHAPE_SHARED
                .bind()
                .value(&LOCK_NS_SHAPE)
                .value(&shape_id)
                .finish(),
            deadline,
        )
        .await?;

        let verified = query_in(
            tx,
            log,
            &VERIFY_GRAPH_SHAPE_EXISTS
                .bind()
                .value(&shape_id)
                .value(&encoded.shape_digest)
                .finish(),
            deadline,
        )
        .await?;
        if !verified.is_empty() {
            return Ok(ShapePersistOutcome::Locked { shape_id });
        }
    }

    Ok(ShapePersistOutcome::ShapeRaceRepeated)
}

/// Loads and decodes one `perennial_graph_shapes` row inside an open transaction.
pub async fn load_graph_shape_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    shape_id: i32,
    deadline: WorkDeadline,
) -> Result<Option<DecodedGraphShape>, BrokerError> {
    let rows = query_in(
        tx,
        log,
        &LOAD_GRAPH_SHAPE_BY_ID.bind().value(&shape_id).finish(),
        deadline,
    )
    .await?;
    decode_graph_shape_row(first_row(rows))
}

fn decode_graph_shape_row(
    row: Option<perennial_core_db::db::Row>,
) -> Result<Option<DecodedGraphShape>, BrokerError> {
    let Some(row) = row else {
        return Ok(None);
    };
    let shape_id: i32 = column(&row, &LOAD_GRAPH_SHAPE_BY_ID, "shape_id")?;
    let shape_digest: Uuid = column(&row, &LOAD_GRAPH_SHAPE_BY_ID, "shape_digest")?;
    let created_at: DateTime<Utc> = column(&row, &LOAD_GRAPH_SHAPE_BY_ID, "created_at")?;
    let _node_count: i16 = column(&row, &LOAD_GRAPH_SHAPE_BY_ID, "node_count")?;
    let nodes: Vec<u8> = column(&row, &LOAD_GRAPH_SHAPE_BY_ID, "nodes")?;
    let edges: Vec<u8> = column(&row, &LOAD_GRAPH_SHAPE_BY_ID, "edges")?;
    let policy: Vec<u8> = column(&row, &LOAD_GRAPH_SHAPE_BY_ID, "policy")?;

    let decoded = decode_graph_shape(shape_id, shape_digest, created_at, &nodes, &edges, &policy)
        .map_err(|err| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement: LOAD_GRAPH_SHAPE_BY_ID.name(),
            reason: err.to_string(),
        })
    })?;
    Ok(Some(decoded))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::identity::uuid7::mint_workflow_id;
    use crate::workflow_engine::args_merge::encode_plain_json_bytes;
    use crate::workflow_engine::value_refusal::CodecFailure;

    fn sample_linear_blueprint() -> GraphBlueprint {
        let mut t1 = GraphTaskNodeSpec::new("step_b");
        t1.input_bindings.push(NodeInputBinding::NodeValue {
            field: "a_out".to_owned(),
            source_step_seq: 1,
        });
        GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("step_a"), vec![]),
                GraphNodeSpec::task(2, "b", t1, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        }
    }

    /// A tree that began under 0.10.0 must find its steps again under a later
    /// release: the engine computes these ids again at each execution. The values
    /// are computed outside this crate (SHA-256 with Python's `hashlib`, over the
    /// framing of `try_mint_engine_v8_id`) for a root id of the form that 0.10.0
    /// minted: counter 0 and 62 random bits, with no placement group.
    #[test]
    fn the_derived_ids_of_a_root_of_the_0_10_0_form_are_the_ids_that_0_10_0_made() {
        let root = Uuid::parse_str("01a252f5-1640-7000-b3c1-9e2d47a5f0c8").unwrap();
        assert_eq!(
            mint_step_task_run_id(root, root, 1).unwrap().to_string(),
            "01a252f5-1640-8792-8afb-e2e46c54eeb6"
        );
        assert_eq!(
            mint_step_task_run_id(root, root, 2).unwrap().to_string(),
            "01a252f5-1640-86b5-a173-2a31695228af"
        );
        assert_eq!(
            mint_child_workflow_run_id(root, root, 3)
                .unwrap()
                .to_string(),
            "01a252f5-1640-851f-aa0e-78772665c867"
        );
    }

    #[test]
    fn deterministic_step_and_child_ids_anchor_to_root_birth_time() {
        let root = mint_workflow_id().unwrap();
        let parent = mint_child_workflow_run_id(root, root, 1).unwrap();
        let parent_again = mint_child_workflow_run_id(root, root, 1).unwrap();
        assert_eq!(parent, parent_again);
        assert_eq!(
            uuid_time_birth_at(root).unwrap(),
            uuid_time_birth_at(parent).unwrap()
        );

        let task_a = mint_step_task_run_id(root, parent, 1).unwrap();
        let task_a_again = mint_step_task_run_id(root, parent, 1).unwrap();
        let task_b = mint_step_task_run_id(root, parent, 2).unwrap();
        assert_eq!(task_a, task_a_again);
        assert_ne!(task_a, task_b);
        assert_ne!(task_a, parent);
        assert_eq!(
            uuid_time_birth_at(root).unwrap(),
            uuid_time_birth_at(task_a).unwrap()
        );
    }

    #[test]
    fn validate_accepts_valid_dag_and_unbounded_long_sleep_duration() {
        // 1,000-day sleep (> 365 days) is accepted: durable sleep durations have no upper cap.
        let sleep_1000d = Duration::from_secs(1_000 * 86_400);
        let bp = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::sleep(
                    1,
                    "long_sleep",
                    GraphTimerTarget::after_duration(sleep_1000d),
                    vec![],
                ),
                GraphNodeSpec::task(
                    2,
                    "after_sleep",
                    GraphTaskNodeSpec::new("wake_task"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        };
        validate_graph_blueprint(&bp).unwrap();
    }

    #[test]
    fn validate_enforces_max_10000_nodes_and_zero_sleep_rejection() {
        let mut too_many = Vec::with_capacity(GRAPH_NODE_COUNT_MAXIMUM + 1);
        for i in 0..=GRAPH_NODE_COUNT_MAXIMUM {
            too_many.push(GraphNodeSpec::task(
                (i + 1) as i32,
                format!("n_{i}"),
                GraphTaskNodeSpec::new("t"),
                vec![],
            ));
        }
        let bp_huge = GraphBlueprint {
            nodes: too_many,
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        };
        let errs = validate_graph_blueprint(&bp_huge).unwrap_err();
        assert!(errs.iter().any(|p| p.code() == "GRAPH_TOO_MANY_NODES"));

        let bp_zero_sleep = GraphBlueprint {
            nodes: vec![GraphNodeSpec::sleep(
                1,
                "bad_sleep",
                GraphTimerTarget::after_duration(Duration::ZERO),
                vec![],
            )],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        };
        let errs2 = validate_graph_blueprint(&bp_zero_sleep).unwrap_err();
        assert!(errs2
            .iter()
            .any(|p| p.code() == "GRAPH_TIMER_DURATION_NOT_POSITIVE"));
    }

    #[test]
    fn validate_enforces_output_required_by_end_join_and_value_vs_ended_rules() {
        // Output node marked `.ended()` in end join -> refused OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN.
        let bp_bad_out = GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "a",
                GraphTaskNodeSpec::new("t"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::ended(1)]),
        };
        let errs = validate_graph_blueprint(&bp_bad_out).unwrap_err();
        assert!(errs
            .iter()
            .any(|p| p.code() == "OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN"));

        // Output node in AnyOf([a, b]) -> refused OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN.
        let bp_any_out = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t"), vec![]),
                GraphNodeSpec::task(2, "b", GraphTaskNodeSpec::new("t"), vec![]),
            ],
            end: GraphEndRule::any_of(
                Some(1),
                vec![GraphEdge::succeeded(1), GraphEdge::succeeded(2)],
            ),
        };
        let errs2 = validate_graph_blueprint(&bp_any_out).unwrap_err();
        assert!(errs2
            .iter()
            .any(|p| p.code() == "OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN"));

        // `node.value()` on an `.ended()` edge -> refused.
        let mut t1 = GraphTaskNodeSpec::new("consumer");
        t1.input_bindings.push(NodeInputBinding::NodeValue {
            field: "v".to_owned(),
            source_step_seq: 1,
        });
        let bp_val_on_ended = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t"), vec![]),
                GraphNodeSpec::task(2, "b", t1, vec![GraphEdge::ended(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        };
        let errs3 = validate_graph_blueprint(&bp_val_on_ended).unwrap_err();
        assert!(errs3
            .iter()
            .any(|p| p.code() == "GRAPH_VALUE_BINDING_NOT_GUARANTEED_SUCCEEDED"));

        // `node.outcome()` on an `.ended()` edge -> valid!
        let mut t1_ok = GraphTaskNodeSpec::new("consumer");
        t1_ok.input_bindings.push(NodeInputBinding::NodeOutcome {
            field: "o".to_owned(),
            source_step_seq: 1,
        });
        let bp_outcome_ok = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t"), vec![]),
                GraphNodeSpec::task(2, "b", t1_ok, vec![GraphEdge::ended(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        };
        validate_graph_blueprint(&bp_outcome_ok).unwrap();
    }

    #[test]
    fn validate_catches_cycles_sinks_end_request_and_run_limit_node_refs() {
        let bp_cycle = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(
                    1,
                    "a",
                    GraphTaskNodeSpec::new("t"),
                    vec![GraphEdge::succeeded(2)],
                ),
                GraphNodeSpec::task(
                    2,
                    "b",
                    GraphTaskNodeSpec::new("t"),
                    vec![GraphEdge::succeeded(1)],
                ),
            ],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(2)]),
        };
        let errs = validate_graph_blueprint(&bp_cycle).unwrap_err();
        assert!(errs.iter().any(|p| p.code() == "GRAPH_CYCLE_DETECTED"));

        let bp_missing_sink = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t"), vec![]),
                GraphNodeSpec::task(2, "orphan_sink", GraphTaskNodeSpec::new("t"), vec![]),
            ],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        };
        let errs2 = validate_graph_blueprint(&bp_missing_sink).unwrap_err();
        assert!(errs2
            .iter()
            .any(|p| p.code() == "SINK_NODE_NOT_IN_END_JOIN"));

        let bp_end_req = GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "bad_sig",
                GraphSignalWaitNodeSpec {
                    signal_name: RESERVED_END_REQUEST_SIGNAL.to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(10)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        };
        let errs3 = validate_graph_blueprint(&bp_end_req).unwrap_err();
        assert!(errs3
            .iter()
            .any(|p| p.code() == "GRAPH_SIGNAL_WAIT_END_REQUEST_FORBIDDEN"));

        let mut lim_task = GraphTaskNodeSpec::new("limited");
        lim_task.run_limit_key_field = Some("tenant".to_owned());
        lim_task.input_bindings.push(NodeInputBinding::NodeValue {
            field: "tenant".to_owned(),
            source_step_seq: 1,
        });
        let bp_lim_ref = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "src", GraphTaskNodeSpec::new("t"), vec![]),
                GraphNodeSpec::task(2, "dst", lim_task, vec![GraphEdge::succeeded(1)]),
            ],
            end: GraphEndRule::all_of(Some(2), vec![GraphEdge::succeeded(2)]),
        };
        let errs4 = validate_graph_blueprint(&bp_lim_ref).unwrap_err();
        assert!(errs4
            .iter()
            .any(|p| p.code() == "RUN_LIMIT_FIELD_IS_NODE_REFERENCE"));
    }

    #[tokio::test]
    async fn check_graph_inputs_requires_non_empty_and_deduplicates_shape_digests() {
        let builder = |_ctx: &GraphBuildContext| Ok(sample_linear_blueprint());
        let empty_err = check_graph_inputs("wf", 1, &builder, &[])
            .await
            .unwrap_err();
        assert_eq!(empty_err, vec![GraphValidationProblem::CheckInputsEmpty]);

        let built = check_graph_inputs("wf", 1, &builder, &[b"{}".to_vec()])
            .await
            .unwrap();
        assert_eq!(built.len(), 1);

        let mut bp_other_static = sample_linear_blueprint();
        if let GraphNodeKind::Task(ref mut t) = bp_other_static.nodes[0].kind {
            t.static_input = Some(encode_plain_json_bytes(r#"{"x":999}"#));
        }
        // Per-run static inputs do NOT affect shared shape digest!
        let enc_a = encode_graph_shape(&built[0], &BTreeMap::new()).unwrap();
        let enc_b = encode_graph_shape(&bp_other_static, &BTreeMap::new()).unwrap();
        assert_eq!(enc_a.shape_digest, enc_b.shape_digest);
    }

    struct RefusingBuilder(GraphBlueprintDataRefused);

    impl GraphBuilder for RefusingBuilder {
        fn build<'a>(&'a self, _ctx: &'a GraphBuildContext) -> GraphBuildFuture<'a> {
            Box::pin(std::future::ready(Err(GraphBuildFailure::DataRefused(
                self.0.clone(),
            ))))
        }
    }

    #[tokio::test]
    async fn a_refused_blueprint_text_is_its_own_problem_and_not_a_raised_builder() {
        let refused = GraphBlueprintDataRefused::TextTooLong {
            length: 2,
            maximum: 1,
        };
        let problems = check_graph_inputs(
            "wf",
            1,
            &RefusingBuilder(refused.clone()),
            &[b"{}".to_vec()],
        )
        .await
        .unwrap_err();
        assert_eq!(
            problems,
            vec![GraphValidationProblem::BuilderDataRefused {
                input_index: 0,
                refused,
            }]
        );
        assert_eq!(problems[0].code(), "GRAPH_BUILDER_DATA_REFUSED");
    }

    /// A graph of no node is refused as empty.
    #[test]
    fn validate_refuses_a_graph_with_no_node() {
        let empty = GraphBlueprint {
            nodes: vec![],
            end: GraphEndRule::all_of(None, vec![]),
        };

        let problems = validate_graph_blueprint(&empty).unwrap_err();

        assert!(
            problems.iter().any(|p| p.code() == "GRAPH_EMPTY"),
            "{problems:?}"
        );
    }

    /// A join node and an any-of node with no dependency can never be met:
    /// both are refused as an empty join, each naming its node.
    #[test]
    fn validate_refuses_a_join_with_no_member() {
        let blueprint = GraphBlueprint {
            nodes: vec![
                GraphNodeSpec::task(1, "a", GraphTaskNodeSpec::new("t"), vec![]),
                GraphNodeSpec::join(2, "empty_join", GraphJoinRule::AllOf, vec![]),
                GraphNodeSpec::task(3, "empty_any", GraphTaskNodeSpec::new("t"), vec![])
                    .with_join_rule(GraphJoinRule::AnyOf),
            ],
            end: GraphEndRule::all_of(
                None,
                vec![
                    GraphEdge::succeeded(1),
                    GraphEdge::succeeded(2),
                    GraphEdge::succeeded(3),
                ],
            ),
        };

        let problems = validate_graph_blueprint(&blueprint).unwrap_err();

        let empty_joins: Vec<(i32, &str)> = problems
            .iter()
            .filter_map(|problem| match problem {
                GraphValidationProblem::EmptyJoin {
                    place: JoinPlace::Node { step_seq, node_id },
                } => Some((*step_seq, node_id.as_str())),
                _ => None,
            })
            .collect();
        assert!(empty_joins.contains(&(2, "empty_join")), "{problems:?}");
        assert!(empty_joins.contains(&(3, "empty_any")), "{problems:?}");
    }

    /// A static input that is no JSON, or that repeats a key, is refused at
    /// the blueprint with the node that holds it.
    #[test]
    fn validate_refuses_a_static_input_that_is_no_valid_json_object() {
        for text in [r#"{"existing": true"#, r#"{"a":1,"a":2}"#] {
            let mut task = GraphTaskNodeSpec::new("t");
            task.static_input = Some(encode_plain_json_bytes(text));
            let blueprint = GraphBlueprint {
                nodes: vec![GraphNodeSpec::task(1, "a", task, vec![])],
                end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            };

            let problems = validate_graph_blueprint(&blueprint).unwrap_err();

            assert!(
                problems.iter().any(|problem| matches!(
                    problem,
                    GraphValidationProblem::InvalidStaticInput { step_seq: 1, .. }
                )),
                "{text}: {problems:?}"
            );
        }
    }

    /// A timer has no longest duration: one whose end is past the last time of
    /// the time type ends at that time, and every shorter one keeps its length.
    #[test]
    fn a_duration_past_the_last_time_ends_at_the_last_time() {
        let now = DateTime::from_timestamp(1_800_000_000, 0).expect("a time");
        let end_of = |days: u64| {
            let duration = Duration::from_secs(days * 86_400);
            GraphTimerTarget::after_duration(duration).resolve_due_at(now)
        };
        for days in [96_000_000, 1_000_000_000] {
            assert_eq!(end_of(days), DateTime::<Utc>::MAX_UTC, "{days} days");
        }
        assert_eq!(
            end_of(90_000_000) - now,
            chrono::TimeDelta::days(90_000_000),
            "an end inside the range"
        );
    }

    /// The codec of [`encode_static_inputs`] in its test: it raises for `no`.
    struct TaggingCodec;

    impl perennial_core_model::core::value_codec::ValueCodec for TaggingCodec {
        fn encode(
            &self,
            data: &[u8],
            context: &perennial_core_model::core::value_codec::CodecContext,
        ) -> Vec<u8> {
            assert!(data != b"\"no\"", "the codec refuses the value");
            let mut framed = format!("{}:", context.role.as_str()).into_bytes();
            framed.extend_from_slice(data);
            framed
        }

        fn decode(
            &self,
            _data: &[u8],
            _context: &perennial_core_model::core::value_codec::CodecContext,
        ) -> Option<Vec<u8>> {
            None
        }
    }

    /// The build stores the static input of a task and of a child through the
    /// codec; an input that the codec refuses names its step.
    #[test]
    fn the_static_inputs_of_a_build_are_encoded_and_a_refused_one_names_its_step() {
        let blueprint = |second: &str| {
            let mut task = GraphTaskNodeSpec::new("t");
            task.static_input = Some(encode_plain_json_bytes("1"));
            let mut child = GraphChildNodeSpec::new("wf");
            child.static_input = Some(encode_plain_json_bytes(second));
            GraphBlueprint {
                nodes: vec![
                    GraphNodeSpec::task(1, "task", task, vec![]),
                    GraphNodeSpec::child(2, "child", child, vec![]),
                    GraphNodeSpec::task(3, "no_input", GraphTaskNodeSpec::new("t"), vec![]),
                ],
                end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
            }
        };
        let encoding = StepInputEncoding {
            codec: Some(&TaggingCodec),
            tree_root: perennial_core_model::core::value_codec::CodecRoot::workflow_run(
                Uuid::from_u128(7),
            ),
        };
        let encoded = encode_static_inputs(blueprint("2"), encoding).expect("both encode");
        let stored: Vec<Option<&[u8]>> = encoded
            .nodes
            .iter()
            .map(|node| node.kind.static_input())
            .collect();
        assert_eq!(
            stored,
            [
                Some(b"\x01INPUT:1".as_slice()),
                Some(b"\x01INPUT:2".as_slice()),
                None
            ]
        );
        let refused = encode_static_inputs(blueprint("\"no\""), encoding).expect_err("a refusal");
        assert_eq!((refused.step_seq, refused.node_id.as_str()), (2, "child"));
        assert!(matches!(refused.cause, ArgsMergeError::Codec(_)));
        assert!(matches!(
            refused.clone().refusal(),
            ValueRefusal::CodecFailed(CodecFailure { what, .. })
                if what == "the static input of step 2 (child)"
        ));
        let above = StaticInputNotEncoded {
            cause: ArgsMergeError::InputTooLarge {
                actual: 2,
                limit: 1,
            },
            ..refused
        };
        assert!(matches!(
            above.refusal(),
            ValueRefusal::Quarantine(QuarantineDetail::RecordUnreadable {
                record: UnreadableRecord::ValueToStore,
                ..
            })
        ));
    }

    #[test]
    fn the_digest_of_a_graph_shape_is_its_stored_value() {
        let shape = encode_graph_shape(&sample_linear_blueprint(), &BTreeMap::new()).unwrap();
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).expect("JSON text");
        assert_eq!(
            [text(&shape.nodes), text(&shape.edges), text(&shape.policy)],
            [
                r#"[{"step_seq":1,"node_id":"a","kind":{"Task":{"task_name":"step_a","queue_override":null,"priority_override":null,"input_bindings":[],"publish_as":null,"run_limit_key_field":null,"deadline":null}},"waits_for":null,"hook_target_ids":[]},{"step_seq":2,"node_id":"b","kind":{"Task":{"task_name":"step_b","queue_override":null,"priority_override":null,"input_bindings":[{"NodeValue":{"field":"a_out","source_step_seq":1}}],"publish_as":null,"run_limit_key_field":null,"deadline":null}},"waits_for":{"rule":"AllOf","members":[{"Step":{"from_step_seq":1,"allow_failure":false}}]},"hook_target_ids":[]}]"#,
                r#"[{"from_step_seq":1,"to_step_seq":2,"allow_failure":false}]"#,
                r#"{"output_step_seq":2,"completes_when":{"rule":"AllOf","members":[{"Step":{"from_step_seq":2,"allow_failure":false}}]}}"#
            ]
        );
        // The value is computed outside this crate, from the form that the function documents. A stored digest must not change.
        assert_eq!(
            shape.shape_digest.to_string(),
            "a390f295-8adf-826b-bb6e-0f883b499d21"
        );
    }

    #[test]
    fn step_seq_is_one_based_in_validation_and_decoded_shape_lookup() {
        let zero_based = GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                0,
                "a",
                GraphTaskNodeSpec::new("t"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(0), vec![GraphEdge::succeeded(0)]),
        };
        let problems = validate_graph_blueprint(&zero_based).unwrap_err();
        assert!(
            problems.contains(&GraphValidationProblem::InvalidStepSeq {
                expected: 1,
                actual: 0,
            }),
            "{problems:?}"
        );

        let bp = sample_linear_blueprint();
        let enc = encode_graph_shape(&bp, &BTreeMap::new()).unwrap();
        let shape = decode_graph_shape(
            1,
            enc.shape_digest,
            Utc::now(),
            &enc.nodes,
            &enc.edges,
            &enc.policy,
        )
        .unwrap();
        assert_eq!(shape.node(0), None);
        assert_eq!(shape.node(1).map(|n| n.node_id.as_str()), Some("a"));
        assert_eq!(shape.node(2).map(|n| n.node_id.as_str()), Some("b"));
        assert_eq!(shape.node(3), None);
    }
}
