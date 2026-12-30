//! One slice of a graph run: one transaction of one wake-up.
//!
//! # The phases, in their order
//!
//! 1. The facts: the row and the lock of the run, the shape, the inbox, the open
//!    waits, the ready steps and the step rows. A later phase reads the stored
//!    values that it uses ([`super::step_outcomes`]).
//! 2. The limit key locks of the runs that the slice can start or end, before the
//!    first write of an in-flight row.
//! 3. The inbox, in the order of its items ([`super::inbox`]).
//! 4. The due times of the open waits ([`super::due_waits`]).
//! 5. The ends, counted in the nodes after them ([`super::run_steps`]), and the
//!    starts of the ready nodes ([`super::starts`]), until no start ends at once.
//! 6. The decision ([`super::slice_end`]), after the drain of a run in its ending
//!    ([`super::drain`]).
//! 7. The writes of what the slice holds in memory, the hook runs of the steps
//!    that ended, and the quarantine of a run with a node that cannot start.
//!
//! The build of a graph, its first wake-up, has no phase 3 and no phase 4: a run
//! that is not built has no step that an item or a time can end.
//!
//! # The bound of a slice
//!
//! The phases that do work for each item stop at the first piece with no room
//! ([`perennial_core_store::workflow_engine::slice_work::PhaseRoom`]). The other phases send a
//! fixed number of statements. Every state that a slice commits is one that an
//! earlier wake-up with less work could have committed:
//!
//! - A slice that leaves inbox items took the first ones. It counts the ends that
//!   it took in the nodes after them, and does nothing more: no due time, no start,
//!   no drain and no end, because an item that it left can change each of them.
//! - A slice that leaves ready nodes keeps their ready step rows. It leaves them for
//!   want of room, or because it did not lock the limit key of the node
//!   ([`super::limit_prelock`]).
//! - A slice that leaves open work of a run in its ending keeps the state of the
//!   run: no node starts and no attempt begins.
//!
//! In each case the wake-up yields: the run is due at once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};

use super::drain::{drain_in, OpenTaskRuns};
use super::due_waits::end_due_waits_in;
use super::inbox::{take_inbox_in, InboxRest};
use super::limit_prelock::{lock_limit_keys_in, LockedLimitKeys};
use super::root_dispatch::{PendingRootStarts, RootStartContext};
use super::run_steps::RunSteps;
use super::slice_end::{decide_open_run_in, fail_by_end_rule_in, SliceDecision, UnmetEndRule};
use super::starts::{start_ready_nodes_in, StartPhase};
use super::step_flush::{flush_dirty_steps_and_run_in, FlushedRun, StepRowsInLeaf};
use super::step_outcomes::StepOutcomes;
use super::{
    evaluate_end_join, graph_step_hook_lists, initial_steps, limit_keys, load_all_steps_in,
    load_inbox_in, load_open_waits_in, load_ready_steps_in, load_registry_lookup_in,
    load_run_row_in, owe_run_change_in, steps_ended_since, steps_that_can_end,
    validate_registry_targets, GraphWakeUpOptions, PostSliceAction, RegistryLookup, RunRowProbe,
    StepRow, WorkflowRunLeafRow, WorkflowVersionMeta, DELETE_INBOX_ITEMS,
    EMIT_PUBLISH_CHANGE_NOTICES, LOCK_WORKFLOW_RUN_EXCL,
};
use crate::durable::child_cascade::ChildCascades;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::defaults::LOCK_NS_WORKFLOW_RUN;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::core::wake_up_fence::WakeUpFence;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{execute_in, query_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::engine_clock::read_clock_and_stored_value_limit_in;
use perennial_core_store::workflow_engine::graph_runtime::{
    load_graph_shape_in, persist_and_lock_graph_shape_in, DecodedGraphShape, EncodedGraphShape,
    GraphBlueprint, ShapePersistOutcome,
};
use perennial_core_store::workflow_engine::hooks::model::HookOwnerRun;
use perennial_core_store::workflow_engine::hooks::steps::{EndedSteps, StepHookPlan};
use perennial_core_store::workflow_engine::join_tree::JoinEval;
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::quarantine::{
    quarantine_run_in, QuarantineDetail, QuarantineRequest, QuarantineWrite,
};
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    BegunWakeUp, OwedWork, StepsRecorded,
};

/// The stored states of a graph run that a slice tells apart.
pub(super) const RUN_ACTIVE: i16 = WorkflowRunState::Active.to_db_code();
pub(super) const RUN_PAUSED: i16 = WorkflowRunState::Paused.to_db_code();
pub(super) const RUN_ENDING: i16 = WorkflowRunState::Ending.to_db_code();

/// What a slice leaves to its wake-up: the action after its commit, the commands
/// to the child runs, and whether it owes notices.
pub(super) type SliceAnswer = (PostSliceAction, ChildCascades, bool);

/// The leaves that hold the rows of one graph run.
#[derive(Debug, Clone, Copy)]
pub struct GraphRunLeaves<'a> {
    pub runs: &'a str,
    pub steps: &'a str,
    /// The ends of the task runs of the tree: the values of its task steps.
    pub task_ends: &'a str,
    pub outcomes: &'a str,
    pub signals: &'a str,
    pub published_values: &'a str,
}

/// The wake-up that runs a slice.
#[derive(Clone, Copy)]
pub(super) struct SliceInput<'a> {
    pub log: StatementLog,
    pub deadline: WorkDeadline,
    pub codec: Option<&'a dyn ValueCodec>,
    pub begun: &'a BegunWakeUp,
    pub leaves: GraphRunLeaves<'a>,
    pub version: &'a WorkflowVersionMeta,
    pub options: &'a GraphWakeUpOptions,
}

/// What every phase of a slice reads and none changes.
pub(super) struct SliceContext<'a> {
    /// The facts that the start of a node takes too.
    pub start: RootStartContext<'a>,
    pub leaves: GraphRunLeaves<'a>,
    /// The most nodes that the slice starts.
    pub(super) max_starts: usize,
}

impl SliceContext<'_> {
    /// The run of the slice.
    pub const fn run(&self) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: self.start.begun.workflow_run_id,
            retention_class_id: self.start.begun.retention_class_id,
        }
    }
}

/// The run while the slice changes it, in memory and in the rows that the phases
/// write at once.
pub(super) struct SliceState {
    pub steps: RunSteps,
    pub outcomes: StepOutcomes,
    /// The open waits by step: the kind and the due time of each.
    pub open_waits: BTreeMap<i32, (i16, Option<DateTime<Utc>>)>,
    /// The names of the values that the ended steps published.
    pub(super) published_value_ids: Vec<i32>,
    /// The commands to the child runs, which go out after the commit.
    pub(super) cascades: ChildCascades,
    /// The roots that the pass of starts prepared and has not written.
    pub starts: PendingRootStarts,
    /// The end hooks of the steps that had not ended before the slice. The limit
    /// keys of their targets join the locks of the slice.
    pub hooks: StepHookPlan,
    /// The limit keys whose locks the slice holds.
    pub(super) locked_keys: LockedLimitKeys,
    /// Open task runs already read during limit prelocking on an ending run,
    /// reused by `drain_in` so `PEEK_OPEN_TASK_ATTEMPTS` runs once instead of twice.
    pub(super) prelocked_open_task_runs: Option<OpenTaskRuns>,
    /// Whether the slice wrote an owed notice: its caller pokes the notice pump.
    pub emitted_notices: bool,
}

impl SliceState {
    fn new(
        steps: RunSteps,
        open_waits: BTreeMap<i32, (i16, Option<DateTime<Utc>>)>,
        hooks: StepHookPlan,
    ) -> Self {
        Self {
            steps,
            outcomes: StepOutcomes::default(),
            open_waits,
            published_value_ids: Vec::new(),
            cascades: ChildCascades::default(),
            starts: PendingRootStarts::default(),
            hooks,
            locked_keys: LockedLimitKeys::default(),
            prelocked_open_task_runs: None,
            emitted_notices: false,
        }
    }
}

/// The run row of a wake-up under its lock.
enum LockedRun {
    /// The wake-up holds its claim, and the run has not ended.
    Held(Box<WorkflowRunLeafRow>),
    /// The wake-up has nothing to do for the run.
    NotHeld(PostSliceAction),
    /// The leaf of the run is gone, and the transaction is aborted.
    LeafGone,
}

/// The answer of a slice that wrote nothing in the steps of the run: its wake-up
/// does `action`. Pure.
fn only_the_action(action: PostSliceAction) -> LeafAnswer<SliceAnswer> {
    LeafAnswer::Answered((action, ChildCascades::default(), false))
}

/// Locks the row of the run and takes lock X of the run, and checks that the
/// wake-up still holds its claim.
///
/// Errors: a statement failed.
async fn lock_run_of_wake_up_in(
    tx: &mut Transaction<'_>,
    input: &SliceInput<'_>,
) -> Result<LockedRun, BrokerError> {
    let begun = input.begun;
    let read = Box::pin(load_run_row_in(
        tx,
        input.log,
        input.leaves.runs,
        begun.workflow_run_id,
        begun.retention_class_id,
        true,
        input.deadline,
    ))
    .await?;
    let run = match read {
        LeafAnswer::Answered(RunRowProbe::Found(run)) => run,
        LeafAnswer::Answered(RunRowProbe::Absent) => {
            return Ok(LockedRun::NotHeld(PostSliceAction::RunAbsent))
        }
        LeafAnswer::LeafGone => return Ok(LockedRun::LeafGone),
    };
    let lock = LOCK_WORKFLOW_RUN_EXCL
        .bind()
        .value(&LOCK_NS_WORKFLOW_RUN)
        .value(&begun.workflow_run_id)
        .finish();
    let _locked = query_in(tx, input.log, &lock, input.deadline).await?;
    if let Some(ended) =
        WorkflowRunState::from_db_code(run.state).filter(|state| state.is_terminal())
    {
        return Ok(LockedRun::NotHeld(PostSliceAction::AlreadyEnded(ended)));
    }
    let holds_its_claim = run.wake_up_state == 2
        && run.wake_up_generation == Some(begun.claim_generation)
        && run.wake_up_worker_id == Some(begun.worker_id);
    Ok(match holds_its_claim {
        true => LockedRun::Held(run),
        false => LockedRun::NotHeld(PostSliceAction::LostClaim),
    })
}

/// The registered facts and the time that a slice works with.
struct SliceFacts {
    shape: DecodedGraphShape,
    reg: RegistryLookup,
    db_now: DateTime<Utc>,
    stored_value_limit: usize,
}

impl SliceFacts {
    /// Reads the shape `shape_id` of the run, the database time, and the registry
    /// rows that the nodes name.
    ///
    /// Errors: a statement failed, or the shape has no row.
    async fn read_in(
        tx: &mut Transaction<'_>,
        input: &SliceInput<'_>,
        shape_id: i32,
    ) -> Result<Self, BrokerError> {
        let read = load_graph_shape_in(tx, input.log, shape_id, input.deadline);
        let Some(shape) = Box::pin(read).await? else {
            let shape = format!(
                "graph shape {shape_id} of workflow run {}",
                input.begun.workflow_run_id
            );
            return Err(ContractBreach::row_missing(shape, "perennial_graph_shapes").into());
        };
        let read = read_clock_and_stored_value_limit_in(tx, input.log, input.deadline);
        let (db_now, stored_value_limit) = Box::pin(read).await?;
        let workflow_id = input.version.workflow_id;
        let read = load_registry_lookup_in(tx, input.log, workflow_id, &shape, input.deadline);
        let reg = Box::pin(read).await?;
        Ok(Self {
            shape,
            reg,
            db_now,
            stored_value_limit,
        })
    }

    /// The context of a slice of `run`.
    fn context<'c>(&'c self, input: &SliceInput<'c>, run: &WorkflowRunLeafRow) -> SliceContext<'c> {
        SliceContext {
            start: RootStartContext {
                log: input.log,
                steps_leaf: input.leaves.steps,
                task_ends_leaf: input.leaves.task_ends,
                outcomes_leaf: input.leaves.outcomes,
                signals_leaf: input.leaves.signals,
                begun: input.begun,
                shape: &self.shape,
                reg: &self.reg,
                db_now: self.db_now,
                stored_value_limit: self.stored_value_limit,
                deadline: input.deadline,
                codec: input.codec,
                root_workflow_run_id: run.root_workflow_run_id,
                trace_id: run.trace_id,
                trace_carrier: run.trace_carrier.clone(),
            },
            leaves: input.leaves,
            max_starts: input.options.max_starts_per_slice,
        }
    }
}

/// Runs one slice of a built graph run in `tx`. It does not commit.
///
/// [`LeafAnswer::LeafGone`]: a leaf that the slice needs is gone (of the run, of its
/// steps, of their outcomes, of its signals or of its published values), so the run is
/// absent. `tx` can hold writes then, so the caller rolls it back.
///
/// Errors: a statement failed, or a stored fact of the run broke its contract.
/// The caller rolls back.
pub(super) async fn execute_slice_in(
    tx: &mut Transaction<'_>,
    input: &SliceInput<'_>,
) -> Result<LeafAnswer<SliceAnswer>, BrokerError> {
    let run = match Box::pin(lock_run_of_wake_up_in(tx, input)).await? {
        LockedRun::Held(run) => run,
        LockedRun::NotHeld(action) => return Ok(only_the_action(action)),
        LockedRun::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    let Some(shape_id) = run.shape_id else {
        let built = format!("the built graph run {}", run.id);
        return Err(ContractBreach::fact_missing(built, "graph shape").into());
    };
    let facts = Box::pin(SliceFacts::read_in(tx, input, shape_id)).await?;
    let ctx = facts.context(input, &run);
    let (log, deadline) = (input.log, input.deadline);
    let run_id = input.begun.workflow_run_id;
    let inbox = Box::pin(load_inbox_in(tx, log, run_id, deadline)).await?;
    let open_waits = Box::pin(load_open_waits_in(tx, log, run_id, deadline)).await?;
    let ready = Box::pin(load_ready_steps_in(tx, log, run_id, deadline)).await?;
    let class = input.begun.retention_class_id;
    let read = load_all_steps_in(tx, log, input.leaves.steps, run_id, class, deadline);
    let LeafAnswer::Answered(rows) = Box::pin(read).await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let steps = RunSteps::new(run, rows, ready.into_iter().collect());
    let not_ended = steps_that_can_end(&steps.rows);
    let read_hooks = read_step_hooks_in(tx, &ctx, input.version, &steps, &not_ended);
    let hooks = Box::pin(read_hooks).await?;
    let mut state = SliceState::new(steps, open_waits, hooks);
    let lock = Box::pin(lock_limit_keys_in(tx, &ctx, &mut state, &inbox));
    let LeafAnswer::Answered(()) = lock.await? else {
        return Ok(LeafAnswer::LeafGone);
    };

    let decided = match Box::pin(take_inbox_in(tx, &ctx, &mut state, &inbox)).await? {
        LeafAnswer::Answered(InboxRest::Items) => {
            state.steps.propagate(ctx.start.shape, ctx.start.db_now);
            LeafAnswer::Answered(SliceDecision::GoOn)
        }
        LeafAnswer::Answered(InboxRest::Nothing) => {
            match Box::pin(end_due_waits_in(tx, &ctx, &mut state)).await? {
                LeafAnswer::Answered(()) => Box::pin(advance_in(tx, &ctx, &mut state)).await?,
                LeafAnswer::LeafGone => LeafAnswer::LeafGone,
            }
        }
        LeafAnswer::LeafGone => LeafAnswer::LeafGone,
    };
    let LeafAnswer::Answered(decision) = decided else {
        return Ok(LeafAnswer::LeafGone);
    };
    let every_step = StepRowsInLeaf::EveryStep;
    let write = write_slice_in(tx, &ctx, &mut state, every_step, &not_ended, decision);
    let LeafAnswer::Answered(action) = Box::pin(write).await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let answer = (action, state.cascades, state.emitted_notices);
    Ok(LeafAnswer::Answered(answer))
}

/// The end hooks of the steps `not_ended`, which the slice may end: a step can start
/// and end in one slice.
async fn read_step_hooks_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    version: &WorkflowVersionMeta,
    steps: &RunSteps,
    not_ended: &BTreeSet<i32>,
) -> Result<StepHookPlan, BrokerError> {
    let owner = HookOwnerRun {
        run: ctx.run(),
        root_workflow_run_id: steps.run.root_workflow_run_id,
        depth: steps.run.depth,
        wake_up_priority: version.wake_up_priority,
        run_trace_id: ctx.start.begun.run_trace_id,
        run_span_id: ctx.start.begun.run_span_id,
    };
    let lists = graph_step_hook_lists(ctx.start.shape, not_ended)?;
    StepHookPlan::read_in(tx, ctx.start.log, owner, lists, ctx.start.deadline).await
}

/// The graph that a build writes.
#[derive(Clone, Copy)]
pub(super) struct BuiltGraph<'a> {
    pub blueprint: &'a GraphBlueprint,
    pub shape: &'a EncodedGraphShape,
    /// The inbox items (`seq`) of the signals that came before the build. Each only
    /// woke the run: its signal is in the buffer, where a wait node finds it when it
    /// starts. The build deletes them, so that none makes one more wake-up due.
    pub(super) signal_items: &'a [i64],
}

/// Deletes the inbox items `signal_items` of the signals that came before the build;
/// sends nothing when there is none.
///
/// Errors: the statement failed.
async fn delete_signal_items_in(
    tx: &mut Transaction<'_>,
    input: &SliceInput<'_>,
    signal_items: &[i64],
) -> Result<(), BrokerError> {
    if signal_items.is_empty() {
        return Ok(());
    }
    let delete = DELETE_INBOX_ITEMS
        .bind()
        .value(&input.begun.workflow_run_id)
        .value(&signal_items)
        .finish();
    let _deleted: u64 = execute_in(tx, input.log, &delete, input.deadline).await?;
    Ok(())
}

/// Builds the graph of a run in `tx` and runs its first slice: the shape, a step
/// row for each node, and the start of the root nodes. The build is one unit, so
/// a run is built once. It does not commit.
///
/// A run that another wake-up built, or that a command moved out of `ACTIVE`
/// since the caller read it, is not built: the wake-up yields, and the next one
/// goes on with the state of the run.
///
/// [`LeafAnswer::LeafGone`]: as [`execute_slice_in`]. `tx` can hold writes then, so the
/// caller rolls it back.
///
/// Errors: a statement failed, or a stored fact of the run broke its contract.
/// The caller rolls back.
pub(super) async fn build_in(
    tx: &mut Transaction<'_>,
    input: &SliceInput<'_>,
    graph: BuiltGraph<'_>,
) -> Result<LeafAnswer<SliceAnswer>, BrokerError> {
    let not_built = |action: PostSliceAction| Ok(only_the_action(action));
    let mut run = match Box::pin(lock_run_of_wake_up_in(tx, input)).await? {
        LockedRun::Held(run) => run,
        LockedRun::NotHeld(action) => return not_built(action),
        LockedRun::LeafGone => return Ok(LeafAnswer::LeafGone),
    };
    if run.build_stage != Some(2) || run.state != RUN_ACTIVE {
        return not_built(PostSliceAction::Yield { steps_recorded: 0 });
    }
    // The shape lock comes before every limit key lock and in-flight row.
    let tries = input.options.shape_tries;
    let persist =
        persist_and_lock_graph_shape_in(tx, input.log, graph.shape, tries, input.deadline);
    let shape_id = match Box::pin(persist).await? {
        ShapePersistOutcome::Locked { shape_id } => shape_id,
        ShapePersistOutcome::ShapeRaceRepeated => {
            return not_built(PostSliceAction::Yield { steps_recorded: 0 });
        }
    };
    let facts = Box::pin(SliceFacts::read_in(tx, input, shape_id)).await?;
    let rows = match built_step_rows(graph.blueprint, &facts.shape, &facts.reg)? {
        Ok(rows) => rows,
        Err(detail) => {
            let unit = (input.log, input.deadline);
            let quarantine = quarantine_in_slice(tx, unit, input.begun, &detail, 0);
            return not_built(Box::pin(quarantine).await?);
        }
    };
    run.build_stage = Some(1);
    run.shape_id = Some(shape_id);
    let ctx = facts.context(input, &run);
    let mut steps = RunSteps::new(run, rows, BTreeSet::new());
    steps.make_roots_ready();
    let not_ended = steps_that_can_end(&steps.rows);
    let read_hooks = read_step_hooks_in(tx, &ctx, input.version, &steps, &not_ended);
    let hooks = Box::pin(read_hooks).await?;
    let mut state = SliceState::new(steps, BTreeMap::new(), hooks);
    let lock = Box::pin(lock_limit_keys_in(tx, &ctx, &mut state, &[]));
    let LeafAnswer::Answered(()) = lock.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    delete_signal_items_in(tx, input, graph.signal_items).await?;
    let advance = Box::pin(advance_in(tx, &ctx, &mut state));
    let LeafAnswer::Answered(decision) = advance.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let none_yet = StepRowsInLeaf::NoneYet { shape_id };
    let write = write_slice_in(tx, &ctx, &mut state, none_yet, &not_ended, decision);
    let LeafAnswer::Answered(action) = Box::pin(write).await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let answer = (action, state.cascades, state.emitted_notices);
    Ok(LeafAnswer::Answered(answer))
}

/// The steps that a build writes, from the graph and the registry, or the
/// quarantine of a graph whose target is not registered, or whose run limit key
/// does not fit its limit. Pure.
///
/// Errors: the registry contract errors of a target's limit.
fn built_step_rows(
    blueprint: &GraphBlueprint,
    shape: &DecodedGraphShape,
    reg: &RegistryLookup,
) -> Result<Result<BTreeMap<i32, StepRow>, QuarantineDetail>, BrokerError> {
    if let Some(detail) = validate_registry_targets(shape, reg) {
        return Ok(Err(detail));
    }
    // The key of every node under a run limit keyed by an input field comes from the
    // key value that the graph gives: the step rows store it for every slice that
    // starts the step.
    let input_field_keys = match limit_keys::input_field_keys_of(blueprint, reg)? {
        Ok(keys) => keys,
        Err(detail) => return Ok(Err(detail)),
    };
    let static_inputs: HashMap<i32, Vec<u8>> = blueprint
        .nodes
        .iter()
        .filter_map(|node| {
            node.kind
                .static_input()
                .map(|input| (node.step_seq, input.to_vec()))
        })
        .collect();
    initial_steps(shape, reg, &static_inputs, &input_field_keys).map(Ok)
}

/// Counts the ends of the slice in the nodes after them, starts the nodes that
/// are ready, and decides what comes next. Each turn of the loop after the first
/// one follows the end of at least one step, and a step ends once.
/// [`LeafAnswer::LeafGone`]: a start or the end of the run needs a leaf of the run that
/// is gone. `state` is used no more then.
///
/// Errors: a statement failed, or a stored fact of the run broke its contract.
async fn advance_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<LeafAnswer<SliceDecision>, BrokerError> {
    let mut starts = StartPhase::of(ctx.start.deadline);
    loop {
        state.steps.propagate(ctx.start.shape, ctx.start.db_now);
        let end_rule_fails = state.steps.run.state == RUN_ACTIVE
            && evaluate_end_join(ctx.start.shape, &state.steps.rows) == JoinEval::Impossible;
        if end_rule_fails {
            match Box::pin(fail_by_end_rule_in(tx, ctx, state)).await? {
                LeafAnswer::Answered(UnmetEndRule::EndsNow(end)) => {
                    return Ok(LeafAnswer::Answered(SliceDecision::End(end)))
                }
                LeafAnswer::Answered(UnmetEndRule::EndsAfterItsOpenSteps) => {}
                LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
            }
        }
        let start = Box::pin(start_ready_nodes_in(tx, ctx, state, &mut starts));
        let LeafAnswer::Answered(()) = start.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        if state.steps.every_end_is_propagated() {
            break;
        }
    }
    if state.steps.run.state == RUN_ENDING {
        return Box::pin(drain_in(tx, ctx, state)).await;
    }
    match starts.into_refusal() {
        Some(refusal) => Ok(LeafAnswer::Answered(SliceDecision::of_refusal(refusal))),
        None => Box::pin(decide_open_run_in(tx, ctx, state)).await,
    }
}

/// Writes what the slice holds in memory: the change notices of the published
/// values, the changed steps and the counters of the run. Then it starts the
/// hooks of the steps of `not_ended` that ended, and last it quarantines the
/// run when `decision` says so: a quarantine gives the permits of the wake-up
/// back, and a permit row comes after every other lock. [`LeafAnswer::LeafGone`]: the
/// leaf of the steps is gone at a build, which writes the first step rows of the run.
///
/// Errors: a statement failed; the transaction is aborted then.
async fn write_slice_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_rows: StepRowsInLeaf,
    not_ended: &BTreeSet<i32>,
    decision: SliceDecision,
) -> Result<LeafAnswer<PostSliceAction>, BrokerError> {
    let (log, deadline) = (ctx.start.log, ctx.start.deadline);
    let (begun, db_now) = (ctx.start.begun, ctx.start.db_now);
    Box::pin(emit_publish_notices_in(tx, ctx, state)).await?;
    let flushed = FlushedRun::of(ctx.leaves.runs, ctx.leaves.steps, begun, step_rows, db_now);
    let steps = &mut state.steps;
    let flush = Box::pin(flush_dirty_steps_and_run_in(
        tx,
        log,
        flushed,
        &steps.run,
        &mut steps.rows,
        &steps.ready,
        deadline,
    ));
    let LeafAnswer::Answered(()) = flush.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let ended = steps_ended_since(not_ended, &state.steps.rows);
    let refused = state.outcomes.refused_starts();
    let ends = EndedSteps {
        ended: &ended,
        refused: &refused,
    };
    let start_hooks = state
        .hooks
        .start_for_ended_and_refused_in(tx, log, ends, db_now, deadline);
    let _hook_reports = Box::pin(start_hooks).await?;
    let steps_recorded = state.steps.recorded;
    Ok(LeafAnswer::Answered(match decision {
        SliceDecision::End(end) => PostSliceAction::EndRun(end),
        SliceDecision::GoOn => PostSliceAction::Yield { steps_recorded },
        SliceDecision::GoOnAt(next_due_at) => PostSliceAction::ReArm {
            next_due_at,
            owed_work: OwedWork::MakesTheRunDueNow,
            steps_recorded,
        },
        SliceDecision::WaitForInbox => PostSliceAction::Suspend { steps_recorded },
        SliceDecision::WaitForCodec(failure) => PostSliceAction::ReArm {
            next_due_at: failure.due_again(begun, db_now),
            owed_work: OwedWork::WaitsForTheDueTime,
            steps_recorded,
        },
        SliceDecision::Quarantine(detail) => {
            let quarantine =
                quarantine_in_slice(tx, (log, deadline), begun, &detail, steps_recorded);
            Box::pin(quarantine).await?
        }
    }))
}

/// Writes the change notices of the values that the slice published; none when
/// it published none.
///
/// Errors: a statement failed.
async fn emit_publish_notices_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
) -> Result<(), BrokerError> {
    if state.published_value_ids.is_empty() {
        return Ok(());
    }
    let run_id = ctx.start.begun.workflow_run_id;
    let emit = EMIT_PUBLISH_CHANGE_NOTICES
        .bind()
        .value(&run_id)
        .value(&ctx.start.db_now)
        .value(&state.published_value_ids)
        .finish();
    let _emitted: u64 = execute_in(tx, ctx.start.log, &emit, ctx.start.deadline).await?;
    owe_run_change_in(tx, ctx.start.log, run_id, ctx.start.deadline).await?;
    state.emitted_notices = true;
    Ok(())
}

/// Quarantines the run of `begun` with `detail`. The slice holds the run locked
/// and read it active and claimed by this wake-up, so the quarantine applies.
///
/// Errors: the statement failed, or it answered that the run is not as the slice
/// read it.
async fn quarantine_in_slice(
    tx: &mut Transaction<'_>,
    (log, deadline): (StatementLog, WorkDeadline),
    begun: &BegunWakeUp,
    detail: &QuarantineDetail,
    steps_recorded: i32,
) -> Result<PostSliceAction, BrokerError> {
    let request = QuarantineRequest {
        run: WorkflowRunLocation {
            workflow_run_id: begun.workflow_run_id,
            retention_class_id: begun.retention_class_id,
        },
        detail,
        fence: WakeUpFence {
            worker_id: begun.worker_id,
            claim_generation: begun.claim_generation,
        },
        steps_recorded: StepsRecorded::Known(steps_recorded),
    };
    match Box::pin(quarantine_run_in(tx, log, &request, deadline)).await? {
        QuarantineWrite::Quarantined(current) => Ok(PostSliceAction::Quarantined {
            reason: detail.reason(),
            current,
            steps_recorded,
        }),
        other @ (QuarantineWrite::AlreadyQuarantined(_)
        | QuarantineWrite::AlreadyEnded(_)
        | QuarantineWrite::StateKept(_)
        | QuarantineWrite::LostClaim
        | QuarantineWrite::RunAbsent) => Err(ContractBreach::impossible(
            format!("the quarantine of graph run {}", begun.workflow_run_id),
            format!(
                "it answered {other:?}; the slice holds the row of the run locked, active and \
                 claimed by its wake-up"
            ),
        )
        .into()),
    }
}
