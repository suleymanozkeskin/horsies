//! The steps of one graph run while a slice changes them, in memory. The flush
//! at the end of the slice writes the changed rows.
//!
//! An end counts once in each node after it ([`RunSteps::propagate`]). Only the
//! wake-up that ends a step does this, so a slice propagates each end that it
//! wrote before it commits. A node that an end reached keeps how far its join
//! is ([`JoinProgress`]) until the slice ends: the ends of a slice cost their
//! edges, not a walk of each join for each end.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use chrono::{DateTime, Utc};

use super::{skip_all_unstarted_steps, StepRow, StepRowValue, WorkflowRunLeafRow};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::workflow_reads::{WorkflowStepKind, WorkflowStepState};
use perennial_core_store::workflow_engine::graph_runtime::{DecodedGraphShape, GraphNodeKind};
use perennial_core_store::workflow_engine::join_tree::{JoinEval, JoinProgress};

/// The stored states of a step that the engine tells apart
/// (`perennial_workflow_run_steps.state`). A step has ended from
/// [`STEP_SUCCEEDED`] on.
pub(super) const STEP_PENDING: i16 = WorkflowStepState::Pending as i16;
pub(super) const STEP_READY: i16 = WorkflowStepState::Ready as i16;
pub(super) const STEP_STARTED: i16 = WorkflowStepState::Started as i16;
pub(super) const STEP_SUCCEEDED: i16 = WorkflowStepState::Succeeded as i16;
pub(super) const STEP_FAILED: i16 = WorkflowStepState::Failed as i16;
pub(super) const STEP_KEPT_RUNNING: i16 = WorkflowStepState::KeptRunning as i16;

/// The stored kinds of a graph step that the phases of a slice tell apart
/// (`perennial_workflow_run_steps.kind`).
pub(super) const TASK_STEP: i16 = WorkflowStepKind::QueuedTask as i16;
pub(super) const CHILD_STEP: i16 = WorkflowStepKind::ChildWorkflow as i16;
pub(super) const SLEEP_STEP: i16 = WorkflowStepKind::Sleep as i16;
pub(super) const SIGNAL_WAIT_STEP: i16 = WorkflowStepKind::SignalWait as i16;

/// How a step ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepEnd {
    Succeeded,
    Failed,
    Skipped,
    Cancelled,
    /// The run ended and left the child of the step running.
    KeptRunning,
}

impl StepEnd {
    /// The state that the step row stores.
    const fn state(self) -> i16 {
        match self {
            Self::Succeeded => STEP_SUCCEEDED,
            Self::Failed => WorkflowStepState::Failed as i16,
            Self::Skipped => WorkflowStepState::Skipped as i16,
            Self::Cancelled => WorkflowStepState::Cancelled as i16,
            Self::KeptRunning => STEP_KEPT_RUNNING,
        }
    }
}

/// The steps of one graph run, with the row of the run that counts them.
#[derive(Debug)]
pub struct RunSteps {
    pub run: Box<WorkflowRunLeafRow>,
    pub rows: BTreeMap<i32, StepRow>,
    /// The steps that are ready to start.
    pub ready: BTreeSet<i32>,
    /// The ended steps that the nodes after them have not counted, in the order
    /// of their ends.
    to_propagate: VecDeque<i32>,
    /// How far the join of each pending node is that an end of this slice
    /// reached.
    joins: HashMap<i32, JoinProgress>,
    /// How many starts and ends of steps the slice recorded.
    pub recorded: i32,
}

impl RunSteps {
    pub fn new(
        run: Box<WorkflowRunLeafRow>,
        rows: BTreeMap<i32, StepRow>,
        ready: BTreeSet<i32>,
    ) -> Self {
        Self {
            run,
            rows,
            ready,
            to_propagate: VecDeque::new(),
            joins: HashMap::new(),
            recorded: 0,
        }
    }

    /// The row of step `step_seq`.
    pub fn row(&self, step_seq: i32) -> Option<&StepRow> {
        self.rows.get(&step_seq)
    }

    /// Gives the row of the step `step_seq`, which this slice ends, its value: the flush
    /// writes it with the row.
    pub(super) fn hold_value(&mut self, step_seq: i32, value: StepRowValue) {
        if let Some(step) = self.rows.get_mut(&step_seq) {
            step.value = value;
        }
    }

    /// Makes every step that waits for no other step ready.
    pub(super) fn make_roots_ready(&mut self) {
        for step in self.rows.values_mut() {
            if step.state == STEP_PENDING && step.remaining_dependencies == 0 {
                step.state = STEP_READY;
                step.dirty = true;
                let _was_new = self.ready.insert(step.step_seq);
            }
        }
    }

    /// Starts the step `step_seq` at `at`. `set` writes the other facts of the
    /// start into the row.
    pub fn start(&mut self, step_seq: i32, at: DateTime<Utc>, set: impl FnOnce(&mut StepRow)) {
        let _was_ready = self.ready.remove(&step_seq);
        let Some(step) = self.rows.get_mut(&step_seq) else {
            return;
        };
        step.state = STEP_STARTED;
        step.started_at = Some(at);
        step.dirty = true;
        set(step);
        self.run.open_steps += 1;
        self.recorded += 1;
    }

    /// Ends the step `step_seq` at `at` with the next rank. No node after it
    /// counts the end: this is for a run that ends, where no node starts. For
    /// every other end see [`Self::end`].
    pub(super) fn end_unpropagated(&mut self, step_seq: i32, end: StepEnd, at: DateTime<Utc>) {
        let _was_ready = self.ready.remove(&step_seq);
        let Some(step) = self.rows.get_mut(&step_seq) else {
            return;
        };
        if step.state == STEP_STARTED {
            self.run.open_steps = (self.run.open_steps - 1).max(0);
        }
        if end == StepEnd::Failed {
            self.run.failed_steps += 1;
        }
        step.state = end.state();
        step.ended_at = Some(at);
        step.ended_rank = Some(self.run.next_ended_rank);
        step.dirty = true;
        self.run.next_ended_rank += 1;
        self.recorded += 1;
    }

    /// Ends the step `step_seq` at `at` with the next rank. The next
    /// [`Self::propagate`] counts the end in the nodes after it.
    pub fn end(&mut self, step_seq: i32, end: StepEnd, at: DateTime<Utc>) {
        self.end_unpropagated(step_seq, end, at);
        self.propagate_later(step_seq);
    }

    /// Ends a timer step that starts and ends at `at`: its due time `due_at` has
    /// passed, or a signal waited for it.
    pub(super) fn end_at_its_start(
        &mut self,
        step_seq: i32,
        end: StepEnd,
        (at, due_at): (DateTime<Utc>, DateTime<Utc>),
    ) {
        if let Some(step) = self.rows.get_mut(&step_seq) {
            step.started_at = Some(at);
            step.due_at = Some(due_at);
        }
        self.end(step_seq, end, at);
    }

    /// Has the next [`Self::propagate`] count the end of the step `step_seq`, whose
    /// row holds the end already.
    pub(super) fn propagate_later(&mut self, step_seq: i32) {
        self.to_propagate.push_back(step_seq);
    }

    /// Skips every step that has not started. The run ends: no node counts these
    /// ends.
    pub(super) fn skip_unstarted(&mut self, at: DateTime<Utc>) {
        skip_all_unstarted_steps(
            &mut self.run,
            &mut self.rows,
            &mut self.ready,
            at,
            &mut self.recorded,
        );
    }

    /// Whether the nodes after each ended step counted its end.
    pub(super) fn every_end_is_propagated(&self) -> bool {
        self.to_propagate.is_empty()
    }

    /// Counts every end that is not propagated in the nodes after it. A node
    /// whose join holds is ready, and a `Join` node ends at once. A node whose
    /// join can hold no more is skipped. The ends that this makes are propagated
    /// too.
    ///
    /// Errors: an end reaches a node that has no row in the steps of the run, or a node that
    /// counted each of its ends already.
    pub fn propagate(
        &mut self,
        shape: &DecodedGraphShape,
        at: DateTime<Utc>,
    ) -> Result<(), ContractBreach> {
        while let Some(ended) = self.to_propagate.pop_front() {
            let Some(end_state) = self.rows.get(&ended).map(|step| step.state) else {
                continue;
            };
            let Some(nodes_after) = shape.outgoing_edges.get(&ended) else {
                continue;
            };
            for (node, allow_failure) in nodes_after {
                let holds = *allow_failure || end_state == STEP_SUCCEEDED;
                let counted = self.count_end_in(*node, ended, holds)?;
                if counted == EndCounted::InADecidedNode {
                    continue;
                }
                match self.join_after_end(shape, *node, (ended, end_state)) {
                    JoinEval::Pending => {}
                    JoinEval::Met => self.let_node_go(shape, *node, at),
                    JoinEval::Impossible => self.end(*node, StepEnd::Skipped, at),
                }
            }
        }
        Ok(())
    }

    /// Counts one end in the dependency counters of `node`; `holds` says whether
    /// its edge holds with that end.
    ///
    /// Errors: the run has no row for `node` in its steps, or `node` waits for no other end.
    fn count_end_in(
        &mut self,
        node: i32,
        ended: i32,
        holds: bool,
    ) -> Result<EndCounted, ContractBreach> {
        let Some(step) = self.rows.get_mut(&node) else {
            let step = format!(
                "step {node} of graph run {}, which the end of step {ended} reaches,",
                self.run.id
            );
            return Err(ContractBreach::row_missing(step, "the steps of the run"));
        };
        // The counter starts at the number of distinct dependencies, and each of them ends once.
        if step.remaining_dependencies <= 0 {
            return Err(ContractBreach::impossible(
                format!("step {node} of graph run {}", self.run.id),
                format!("it waits for no other end, and the end of step {ended} reaches it"),
            ));
        }
        step.remaining_dependencies -= 1;
        match holds {
            true => step.succeeded_dependencies += 1,
            false => step.failed_dependencies += 1,
        }
        step.dirty = true;
        match step.state == STEP_PENDING {
            true => Ok(EndCounted::InAPendingNode),
            false => Ok(EndCounted::InADecidedNode),
        }
    }

    /// The join of the pending node `node` after the end of the step `ended` in
    /// `end_state`.
    fn join_after_end(
        &mut self,
        shape: &DecodedGraphShape,
        node: i32,
        (ended, end_state): (i32, i16),
    ) -> JoinEval {
        let Some(waits_for) = shape.node(node).and_then(|meta| meta.waits_for.as_ref()) else {
            return JoinEval::Pending;
        };
        let rows = &self.rows;
        self.joins
            .entry(node)
            .or_insert_with(|| {
                JoinProgress::of(waits_for, &|step_seq: i32| {
                    rows.get(&step_seq).map(|step| step.state)
                })
            })
            .record_end(ended, end_state)
    }

    /// Makes `node` ready, whose join holds; a `Join` node has nothing to start
    /// and succeeds at once.
    fn let_node_go(&mut self, shape: &DecodedGraphShape, node: i32, at: DateTime<Utc>) {
        let has_nothing_to_start = shape
            .node(node)
            .is_some_and(|meta| matches!(meta.kind, GraphNodeKind::Join));
        if has_nothing_to_start {
            self.end(node, StepEnd::Succeeded, at);
            return;
        }
        if let Some(step) = self.rows.get_mut(&node) {
            step.state = STEP_READY;
            let _was_new = self.ready.insert(node);
        }
    }
}

/// Which node counted an end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndCounted {
    /// The node waits for its join: the end can decide it.
    InAPendingNode,
    /// The node is ready, started or ended.
    InADecidedNode,
}

#[cfg(test)]
#[path = "run_steps_tests.rs"]
mod tests;
