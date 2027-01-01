//! The start of the ready nodes of an active graph run.
//!
//! A slice starts its nodes in passes. A pass reads the stored values that its nodes
//! need in set statements, prepares the nodes one by one, and writes the new task runs
//! and child runs with set statements. A node that ends at its start can make other
//! nodes ready: the next pass starts them.
//!
//! A slice starts at most `max_starts` nodes, and a start also needs room
//! ([`PhaseRoom`]). The nodes that a slice leaves are ready in the database, and
//! the next slice starts them.
//!
//! A node that cannot start until somebody repairs the cause stays ready, and the
//! slice starts nothing after it. The nodes that started before it, and the ends
//! of the pass, stay: the slice writes them, and quarantines the run in the same
//! transaction. After the unblock the next wake-up starts the node.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};

use super::due_waits::{start_signal_wait_in, start_sleep_in};
use super::limit_prelock::limit_key_of_node;
use super::root_dispatch::{
    arrive_pending_roots_in, prepare_child_root_in, prepare_task_root_in, write_root_starts_in,
    PendingRootStarts,
};
use super::run_steps::{CHILD_STEP, STEP_SUCCEEDED, TASK_STEP};
use super::slice::{SliceContext, SliceState, RUN_ACTIVE};
use super::{DispatchStepResult, StaticInput, StepRow};
use crate::durable::value_batches::{bytes_parameter, STATEMENT_VALUES_BYTES_MAXIMUM};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Transaction, WorkDeadline};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::query_unnamed_in;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::graph_runtime::{DecodedGraphShape, GraphNodeKind};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::slice_work::{PhaseRoom, SlicePiece};
use perennial_core_store::workflow_engine::value_refusal::ValueRefusal;

/// The statement that reads the static inputs of the nodes of a pass.
const READ_STATIC_INPUTS: &str = "graph_steps_read_static_inputs";

/// What the start of a ready node did.
#[derive(Debug)]
pub(super) enum NodeStart {
    /// The task run or the child run of the node starts with the pass.
    Started,
    /// A limited root is validated and waits for the pass's batched arrival.
    PendingArrival,
    /// The sleep or the signal wait of the node is open.
    Waits,
    /// The step ended at its start.
    EndedAtOnce,
    /// The step stays ready: its start needs the lock of a limit key that this
    /// slice did not take. The next slice takes the lock first.
    StaysReady,
    /// The step stays ready: a value of its start is refused.
    Refused(ValueRefusal),
}

/// Whether the slice starts more nodes.
#[derive(Debug)]
enum MoreStarts {
    Possible,
    /// The slice has no room for one more start.
    NoRoom,
    /// A node was refused.
    Refused(ValueRefusal),
}

/// The starts of one slice.
#[derive(Debug)]
pub(super) struct StartPhase {
    room: PhaseRoom,
    started: usize,
    /// The nodes that wait for the next slice to lock their limit key.
    for_next_slice: BTreeSet<i32>,
    more: MoreStarts,
}

impl StartPhase {
    /// The starts of the slice that ends at `deadline`.
    pub const fn of(deadline: WorkDeadline) -> Self {
        Self {
            room: PhaseRoom::of(deadline),
            started: 0,
            for_next_slice: BTreeSet::new(),
            more: MoreStarts::Possible,
        }
    }

    /// The refusal of the node that was refused, when one was.
    pub fn into_refusal(self) -> Option<ValueRefusal> {
        match self.more {
            MoreStarts::Refused(refusal) => Some(refusal),
            MoreStarts::Possible | MoreStarts::NoRoom => None,
        }
    }

    /// The nodes of `ready` that the next pass starts, in the order of the steps.
    /// Pure.
    fn nodes_of_next_pass(&self, ready: &BTreeSet<i32>, max_starts: usize) -> Vec<i32> {
        match self.more {
            MoreStarts::Possible => ready
                .iter()
                .copied()
                .filter(|step_seq| !self.for_next_slice.contains(step_seq))
                .take(max_starts.saturating_sub(self.started))
                .collect(),
            MoreStarts::NoRoom | MoreStarts::Refused(_) => Vec::new(),
        }
    }

    /// Whether the slice starts one more node, beside the `pending` starts of the pass. A
    /// slice that refused a node, or that has no room, starts none until it ends; the next
    /// wake-up, due at once, goes on. Reads the monotonic clock.
    fn starts_one_more(&mut self, pending: &PendingRootStarts) -> bool {
        match self.more {
            MoreStarts::Possible => {
                let has_room = pending.takes_one_more_input()
                    && self.room.admits(SlicePiece::with_statements(0));
                if !has_room {
                    self.more = MoreStarts::NoRoom;
                }
                has_room
            }
            MoreStarts::NoRoom | MoreStarts::Refused(_) => false,
        }
    }

    /// Counts what the start of the node `step_seq` did.
    fn note(&mut self, step_seq: i32, start: NodeStart) {
        match start {
            // The set statements of the pass write the runs of the started nodes:
            // `max_starts` bounds them.
            NodeStart::Started => {
                self.started += 1;
                self.room.count(SlicePiece::in_set_statements(0));
            }
            NodeStart::PendingArrival => {}
            NodeStart::Waits => {
                self.started += 1;
                self.room.count(SlicePiece::with_statements(0));
            }
            NodeStart::EndedAtOnce => self.room.count(SlicePiece::with_statements(0)),
            NodeStart::StaysReady => {
                self.room.count(SlicePiece::with_statements(0));
                let _was_new = self.for_next_slice.insert(step_seq);
            }
            NodeStart::Refused(refusal) => self.more = MoreStarts::Refused(refusal),
        }
    }
}

/// Runs one pass of starts for an active run; starts nothing for a run in
/// another state. The ends that the pass made are not propagated yet.
/// [`LeafAnswer::LeafGone`]: a node needs a leaf of the run that is gone. The pass ends
/// there, and `state` is used no more.
///
/// Errors: a statement failed, or a stored fact of a node broke its contract.
pub(super) async fn start_ready_nodes_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    phase: &mut StartPhase,
) -> Result<LeafAnswer<()>, BrokerError> {
    if state.steps.run.state != RUN_ACTIVE {
        return Ok(LeafAnswer::Answered(()));
    }
    let nodes = phase.nodes_of_next_pass(&state.steps.ready, ctx.max_starts);
    if nodes.is_empty() {
        return Ok(LeafAnswer::Answered(()));
    }
    let sources = ended_sources_of(ctx.start.shape, &state.steps.rows, &nodes);
    let read = Box::pin(state.outcomes.read_what_fits_in(tx, &ctx.start, &sources));
    let LeafAnswer::Answered(()) = read.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    for (place, step_seq) in nodes.iter().copied().enumerate() {
        if !phase.starts_one_more(&state.starts) {
            break;
        }
        Box::pin(read_static_input_in(tx, ctx, state, &nodes[place..])).await?;
        match Box::pin(start_node_in(tx, ctx, state, step_seq)).await? {
            LeafAnswer::Answered(start) => phase.note(step_seq, start),
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        }
        if let Some(step) = state.steps.rows.get_mut(&step_seq) {
            step.static_input.let_copy_go();
        }
    }
    let arrived = Box::pin(arrive_pending_roots_in(
        tx,
        &ctx.start,
        &mut state.steps.run,
        &mut state.steps.rows,
        &mut state.outcomes,
        &mut state.starts,
    ))
    .await?;
    let LeafAnswer::Answered(outcomes) = arrived else {
        return Ok(LeafAnswer::LeafGone);
    };
    for (step_seq, prepared) in outcomes {
        match note_prepared_root(state, step_seq, prepared) {
            LeafAnswer::Answered(start) => phase.note(step_seq, start),
            LeafAnswer::LeafGone => return Ok(LeafAnswer::LeafGone),
        }
    }
    let run = &state.steps.run;
    let (tree, child_depth) = (run.root_workflow_run_id, run.depth.saturating_add(1));
    let write = write_root_starts_in(tx, &ctx.start, tree, child_depth, &mut state.starts);
    Box::pin(write).await.map(LeafAnswer::Answered)
}

/// The ended steps of `steps` whose outcomes the inputs of `nodes` bind. Pure.
fn ended_sources_of(
    shape: &DecodedGraphShape,
    steps: &BTreeMap<i32, StepRow>,
    nodes: &[i32],
) -> BTreeSet<i32> {
    nodes
        .iter()
        .filter_map(|step_seq| shape.node(*step_seq))
        .flat_map(|node| node.kind.input_bindings())
        .flat_map(|binding| binding.source_step_seqs())
        .filter(|source| {
            let step = steps.get(source);
            step.is_some_and(|step| step.state >= STEP_SUCCEEDED)
        })
        .collect()
}

/// Reads the static input of the first of `nodes` into its step row, when it is a task or a
/// child node and the input is not in memory. The same statement reads those of the nodes
/// after it, as long as all have at most [`STATEMENT_VALUES_BYTES_MAXIMUM`] together.
/// `nodes` are in the order of the steps. A build holds them already and reads nothing.
///
/// Errors: the statement failed, or a row does not decode.
async fn read_static_input_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    nodes: &[i32],
) -> Result<(), BrokerError> {
    let not_read = |step_seq: &i32| {
        state.steps.row(*step_seq).is_some_and(|step| {
            matches!(step.kind, TASK_STEP | CHILD_STEP) && step.static_input == StaticInput::NotRead
        })
    };
    if !nodes.first().is_some_and(not_read) {
        return Ok(());
    }
    let missing: Vec<i32> = nodes.iter().copied().filter(not_read).collect();
    let sql = format!(
        "SELECT i.step_seq, i.is_here, CASE WHEN i.is_here THEN i.static_input END AS static_input \
         FROM (SELECT step_seq, static_input, \
                      row_number() OVER by_step = 1 \
                      OR coalesce(sum(octet_length(static_input)) OVER by_step, 0) <= $4 AS is_here \
               FROM perennial.{} \
               WHERE workflow_run_id = $1 AND retention_class_id = $2 \
                 AND step_seq = ANY($3::int4[]) \
               WINDOW by_step AS (ORDER BY step_seq)) i",
        ctx.leaves.steps
    );
    let types = [
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int4Array,
        ParameterType::Int8,
    ];
    let (run, most_bytes) = (ctx.run(), bytes_parameter(STATEMENT_VALUES_BYTES_MAXIMUM));
    let rows = query_unnamed_in(
        tx,
        ctx.start.log,
        READ_STATIC_INPUTS,
        &sql,
        &types,
        &[
            &run.workflow_run_id,
            &run.retention_class_id,
            &missing,
            &most_bytes,
        ],
        ctx.start.deadline,
    )
    .await?;
    for row in &rows {
        let column_error = |column: &'static str| {
            move |cause| RowDecodeError::Column {
                statement: READ_STATIC_INPUTS,
                column,
                cause,
            }
        };
        let is_here: bool = row.try_get("is_here").map_err(column_error("is_here"))?;
        if !is_here {
            continue;
        }
        let step_seq: i32 = row.try_get("step_seq").map_err(column_error("step_seq"))?;
        let input: Option<Vec<u8>> = row
            .try_get("static_input")
            .map_err(column_error("static_input"))?;
        if let Some(step) = state.steps.rows.get_mut(&step_seq) {
            step.static_input = StaticInput::Read(input);
        }
    }
    Ok(())
}

/// Starts the ready node `step_seq`. A node that needs the lock of a limit key that
/// the slice did not take stays ready. [`LeafAnswer::LeafGone`]: the node needs a leaf
/// of the run that is gone.
///
/// Errors: a statement failed; a ready step that has no node in the shape, or
/// that is a `Join` node, which ends when its join holds and is never ready.
async fn start_node_in(
    tx: &mut Transaction<'_>,
    ctx: &SliceContext<'_>,
    state: &mut SliceState,
    step_seq: i32,
) -> Result<LeafAnswer<NodeStart>, BrokerError> {
    let node = ctx.start.shape.node(step_seq);
    if let Some(node) = node {
        let limit_key = limit_key_of_node(ctx, state, node)?;
        if !state.locked_keys.holds(limit_key) {
            return Ok(LeafAnswer::Answered(NodeStart::StaysReady));
        }
    }
    let prepared = match node.map(|node| &node.kind) {
        Some(GraphNodeKind::Task(spec)) => {
            let prepare = prepare_task_root_in(
                tx,
                &ctx.start,
                &mut state.steps.run,
                &mut state.steps.rows,
                &mut state.outcomes,
                &mut state.starts,
                step_seq,
                spec,
            );
            Box::pin(prepare).await?
        }
        Some(GraphNodeKind::ChildWorkflow(spec)) => {
            let prepare = prepare_child_root_in(
                tx,
                &ctx.start,
                &mut state.steps.run,
                &mut state.steps.rows,
                &mut state.outcomes,
                &mut state.starts,
                step_seq,
                spec,
            );
            Box::pin(prepare).await?
        }
        Some(GraphNodeKind::Sleep(spec)) => {
            let start = Box::pin(start_sleep_in(tx, ctx, state, step_seq, spec));
            return start.await.map(LeafAnswer::Answered);
        }
        Some(GraphNodeKind::SignalWait(spec)) => {
            return Box::pin(start_signal_wait_in(tx, ctx, state, step_seq, spec)).await;
        }
        Some(GraphNodeKind::Join) | None => {
            let step = format!(
                "the ready step {step_seq} of graph run {}",
                ctx.start.begun.workflow_run_id
            );
            return Err(ContractBreach::fact_missing(step, "node with something to start").into());
        }
    };
    Ok(note_prepared_root(state, step_seq, prepared))
}

/// Notes in `state` what the preparation of the task or child root `step_seq` did
/// to its step row, and answers it.
fn note_prepared_root(
    state: &mut SliceState,
    step_seq: i32,
    prepared: DispatchStepResult,
) -> LeafAnswer<NodeStart> {
    let steps = &mut state.steps;
    LeafAnswer::Answered(match prepared {
        DispatchStepResult::Started => {
            let _was_ready = steps.ready.remove(&step_seq);
            steps.recorded += 1;
            state.emitted_notices = true;
            NodeStart::Started
        }
        DispatchStepResult::PendingArrival => NodeStart::PendingArrival,
        DispatchStepResult::FailedImmediately => {
            let _was_ready = steps.ready.remove(&step_seq);
            steps.recorded += 1;
            steps.propagate_later(step_seq);
            NodeStart::EndedAtOnce
        }
        DispatchStepResult::StaysReady => NodeStart::StaysReady,
        DispatchStepResult::Refused(refusal) => NodeStart::Refused(refusal),
        DispatchStepResult::LeafGone => return LeafAnswer::LeafGone,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durable::graph_steps::run_steps::StepEnd;
    use crate::durable::graph_steps::test_graphs::{built_run_of, run_step, shape_of, task};
    use perennial_core_store::workflow_engine::args_merge::NodeInputBinding;
    use perennial_core_store::workflow_engine::graph_runtime::{
        GraphEdge, GraphNodeSpec, GraphTaskNodeSpec,
    };
    use perennial_core_store::workflow_engine::join_tree::GraphJoinTree;

    /// Steps 1 and 3 have ended. The consumer takes the outcomes of the steps 1 and 2.
    #[test]
    fn a_pass_reads_the_ended_steps_that_its_nodes_bind_and_no_other_one() {
        let mut consumer = GraphTaskNodeSpec::new("t.b");
        consumer
            .input_bindings
            .push(NodeInputBinding::JoinOutcomesOf {
                field: "ends".to_owned(),
                source_step_seqs: vec![1, 2],
            });
        let after = vec![GraphEdge::ended(1)];
        let nodes = vec![
            task(1, vec![]),
            task(2, vec![]),
            task(3, vec![]),
            GraphNodeSpec::task(4, "consumer", consumer, after),
        ];
        let shape = shape_of(nodes, GraphJoinTree::all_of(vec![GraphEdge::succeeded(4)]));
        let mut steps = built_run_of(&shape);
        run_step(&mut steps, 1, StepEnd::Succeeded);
        run_step(&mut steps, 3, StepEnd::Succeeded);
        let sources = ended_sources_of(&shape, &steps.rows, &[4]);
        assert_eq!(sources, BTreeSet::from([1]));
    }
}
