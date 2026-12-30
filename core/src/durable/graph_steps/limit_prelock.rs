//! The run limit key locks of one slice of a graph run.
//!
//! A slice takes these locks in one statement, in ascending order, before it writes
//! an in-flight row. It locks the keys of the runs that it can start or end:
//! - the hook runs of the steps that it can end: one key for each run limit that a
//!   hook target names;
//! - the task runs and child runs of the nodes that it can start, and the task runs
//!   that its drain can end: at most [`LIMIT_KEYS_OF_STEPS_MAXIMUM`] keys together.
//!
//! A run limit keyed by an input field has a key for each value, so a graph can name
//! as many keys as it has nodes. The keys that a slice does not lock are for the next
//! slices: a node whose key is not locked stays ready, and a task run whose key is not
//! locked stays open. A slice locks the keys of the ready nodes first, and a run in
//! its ending has no node to start, so each slice goes on with at least one of them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use uuid::Uuid;

use super::drain::read_open_task_runs_in;
use super::limit_keys::{step_limit_key, StepLimitKey};
use super::root_dispatch::derive_whole_value_limit_keys_in;
use super::run_steps::{SIGNAL_WAIT_STEP, STEP_PENDING, STEP_READY};
use super::slice::{SliceContext, SliceState, RUN_ENDING};
use super::{InboxRow, RegistryLookup};
use perennial_core_db::db::Transaction;
use perennial_core_model::core::defaults::FRONTIER_TARGETS_MAXIMUM;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::graph_runtime::{GraphNodeKind, ShapeNodeMeta};
use perennial_core_store::workflow_engine::hooks::steps::lock_limit_key_pairs_in;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::limit_keying::TargetRunLimit;

/// The most limit keys that a slice locks for its nodes and its task runs: the target
/// runs that one frontier transaction locks. The lock budget of a seat
/// (`perennial check --live`) counts this many.
pub(super) const LIMIT_KEYS_OF_STEPS_MAXIMUM: usize = FRONTIER_TARGETS_MAXIMUM;

/// The key of a run limit: the limit and the digest of the key.
pub(super) type LimitKey = (i32, Uuid);

/// The limit keys whose locks the slice holds.
#[derive(Debug, Default)]
pub(super) struct LockedLimitKeys {
    keys: BTreeSet<LimitKey>,
}

impl LockedLimitKeys {
    /// Whether the slice holds the lock of `key`. A run with no limit has no key, and
    /// needs no lock.
    pub(super) fn holds(&self, key: Option<LimitKey>) -> bool {
        key.is_none_or(|key| self.keys.contains(&key))
    }
}

/// Takes the limit key locks of the slice, and notes in `state` which keys it holds.
/// `inbox` holds the items that the slice takes next.
///
/// A whole-value node gets its key from the value of its source. The slice reads that
/// value for the nodes that it can start soonest, at most
/// [`LIMIT_KEYS_OF_STEPS_MAXIMUM`] of them, and keeps the key in the step row in
/// memory. A later node costs no read. [`LeafAnswer::LeafGone`]: such a value is in
/// the leaf of the outcomes or of the signals, which is gone.
///
/// Errors: the registry contract errors of a target's limit; a statement failed.
pub(super) async fn lock_limit_keys_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    inbox: &[InboxRow],
) -> Result<LeafAnswer<()>, BrokerError> {
    let mut keys: BTreeSet<LimitKey> = BTreeSet::new();
    if state.steps.run.state != RUN_ENDING {
        let nodes = limited_nodes_nearest_first(ctx, state, inbox)?;
        let soonest: Vec<&ShapeNodeMeta> = nodes
            .iter()
            .filter(|(nearness, _)| *nearness != Nearness::Later)
            .map(|(_, node)| *node)
            .take(LIMIT_KEYS_OF_STEPS_MAXIMUM)
            .collect();
        let (rows, outcomes) = (&mut state.steps.rows, &mut state.outcomes);
        let derive =
            derive_whole_value_limit_keys_in(tx, &ctx.start, &soonest, rows, outcomes, inbox);
        let LeafAnswer::Answered(()) = Box::pin(derive).await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        for (_, node) in nodes {
            if keys.len() >= LIMIT_KEYS_OF_STEPS_MAXIMUM {
                break;
            }
            keys.extend(limit_key_of_node(ctx, state, node)?);
        }
    }
    if keys.len() < LIMIT_KEYS_OF_STEPS_MAXIMUM && slice_may_drain(state, inbox, ctx.start.db_now) {
        let open = Box::pin(read_open_task_runs_in(tx, ctx, state)).await?;
        for task_run in &open.not_begun {
            if keys.len() >= LIMIT_KEYS_OF_STEPS_MAXIMUM {
                break;
            }
            keys.extend(task_run.limit_key);
        }
        if state.steps.run.state == RUN_ENDING {
            state.prelocked_open_task_runs = Some(open);
        }
    }
    keys.extend(state.hooks.limit_keys());
    let pairs: Vec<LimitKey> = keys.iter().copied().collect();
    lock_limit_key_pairs_in(tx, ctx.start.log, &pairs, ctx.start.deadline).await?;
    state.locked_keys = LockedLimitKeys { keys };
    Ok(LeafAnswer::Answered(()))
}

/// Whether this slice can reach `drain_in` from its current state, inbox items,
/// or due waits. Active slices whose inbox carries only succeeded step ends
/// cannot drain from those inputs and skip `PEEK_OPEN_TASK_ATTEMPTS`; if an
/// immediate root failure later transitions the run to ending, any limited
/// open task run waits for the next ending slice to prelock its key.
fn slice_may_drain(
    state: &SliceState,
    inbox: &[InboxRow],
    db_now: chrono::DateTime<chrono::Utc>,
) -> bool {
    if state.steps.run.state == RUN_ENDING {
        return true;
    }
    if inbox
        .iter()
        .any(|item| item.kind == 4 || (item.kind == 1 && item.outcome_kind != Some(1)))
    {
        return true;
    }
    state
        .open_waits
        .values()
        .any(|(_, due_at)| due_at.is_some_and(|due| due <= db_now))
}

/// The limit key under which the run of `node` takes a place. `None` for a node whose
/// target names no limit, and for one whose key the slice does not know: the start of
/// such a node answers what becomes of it, before it arrives at its limit. Pure.
///
/// Errors: the registry contract errors of the limit.
pub(super) fn limit_key_of_node(
    ctx: &SliceContext<'_>,
    state: &SliceState,
    node: &ShapeNodeMeta,
) -> Result<Option<LimitKey>, BrokerError> {
    let Some(limit) = limit_of_node(node, ctx.start.reg)? else {
        return Ok(None);
    };
    let step = state.steps.row(node.step_seq);
    let stored_key = step.and_then(|step| step.limit_key_digest);
    let key = step_limit_key(limit, stored_key, ctx.start.begun.workflow_run_id);
    Ok(match key {
        StepLimitKey::Known(digest) => Some((limit.run_limit_id, digest)),
        StepLimitKey::InputFieldKeyNotStored { .. } => None,
    })
}

/// The run limit that the target of `node` names in `reg`; `None` for a node with no
/// target, with an unknown target or with a target that names no limit. Pure.
///
/// Errors: as [`TargetRunLimit::of_columns`].
fn limit_of_node<'a>(
    node: &ShapeNodeMeta,
    reg: &'a RegistryLookup,
) -> Result<Option<TargetRunLimit<'a>>, ContractBreach> {
    match &node.kind {
        GraphNodeKind::Task(spec) => match reg.tasks.get(&spec.task_name) {
            Some(meta) => meta.run_limit(&spec.task_name),
            None => Ok(None),
        },
        GraphNodeKind::ChildWorkflow(spec) => {
            match reg.resolve_child_version(&spec.workflow_name, spec.version) {
                Some(meta) => meta.run_limit(&spec.workflow_name),
                None => Ok(None),
            }
        }
        GraphNodeKind::Sleep(_) | GraphNodeKind::SignalWait(_) | GraphNodeKind::Join => Ok(None),
    }
}

/// How soon the slice can start a node, the soonest first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Nearness {
    Ready,
    /// The node waits for a step that can end in this slice, itself or through `Join`
    /// nodes.
    AfterAnEndOfTheSlice,
    /// Every other pending node.
    Later,
}

/// The nodes under a run limit that have not started, each with how soon the slice can
/// start it: the soonest first, and in the order of the steps among equal ones. Pure.
///
/// Errors: the registry contract errors of a target's limit.
fn limited_nodes_nearest_first<'a>(
    ctx: &SliceContext<'a>,
    state: &SliceState,
    inbox: &[InboxRow],
) -> Result<Vec<(Nearness, &'a ShapeNodeMeta)>, BrokerError> {
    let mut limited: Vec<&'a ShapeNodeMeta> = Vec::new();
    for node in &ctx.start.shape.nodes {
        let step = state.steps.row(node.step_seq);
        let not_started = step.is_some_and(|step| matches!(step.state, STEP_PENDING | STEP_READY));
        if not_started && limit_of_node(node, ctx.start.reg)?.is_some() {
            limited.push(node);
        }
    }
    if limited.is_empty() {
        return Ok(Vec::new());
    }
    let after_ends = nodes_after_ends_of_the_slice(ctx, state, inbox);
    let nearness_of = |step_seq: i32| {
        let is_ready = state.steps.ready.contains(&step_seq);
        match (is_ready, after_ends.contains(&step_seq)) {
            (true, _) => Nearness::Ready,
            (false, true) => Nearness::AfterAnEndOfTheSlice,
            (false, false) => Nearness::Later,
        }
    };
    let mut nodes: Vec<(Nearness, &'a ShapeNodeMeta)> = limited
        .into_iter()
        .map(|node| (nearness_of(node.step_seq), node))
        .collect();
    nodes.sort_by_key(|(nearness, node)| (*nearness, node.step_seq));
    Ok(nodes)
}

/// The nodes after the steps that can end in this slice, and after the `Join` nodes that
/// wait for them. A step can end when an item of `inbox` names it, when its due time has
/// passed, or when it waits for a signal and `inbox` holds one. Each node is visited
/// once. Pure.
fn nodes_after_ends_of_the_slice(
    ctx: &SliceContext<'_>,
    state: &SliceState,
    inbox: &[InboxRow],
) -> BTreeSet<i32> {
    let a_signal_arrived = inbox.iter().any(|item| item.signal_seq.is_some());
    let mut ends: BTreeSet<i32> = inbox.iter().filter_map(|item| item.step_seq).collect();
    for (step_seq, (kind, due_at)) in &state.open_waits {
        let is_due = due_at.is_some_and(|due_at| due_at <= ctx.start.db_now);
        if is_due || (a_signal_arrived && *kind == SIGNAL_WAIT_STEP) {
            let _was_new = ends.insert(*step_seq);
        }
    }
    let shape = ctx.start.shape;
    let mut nodes_after: BTreeSet<i32> = BTreeSet::new();
    let mut to_visit: Vec<i32> = ends.into_iter().collect();
    while let Some(ended) = to_visit.pop() {
        for (node, _) in shape.outgoing_edges.get(&ended).into_iter().flatten() {
            let is_new = nodes_after.insert(*node);
            let meta = shape.node(*node);
            if is_new && meta.is_some_and(|meta| matches!(meta.kind, GraphNodeKind::Join)) {
                to_visit.push(*node);
            }
        }
    }
    nodes_after
}
