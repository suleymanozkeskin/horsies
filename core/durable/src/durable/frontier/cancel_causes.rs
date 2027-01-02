//! The cancel causes of the cancelled steps of one run, read as a set: one
//! statement for all the steps with a task run, and one for all the steps with a
//! child run. The replay of a durable function reads the causes of its journal, and
//! the start of a graph node reads those of the steps that it binds.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, HashMap};

use uuid::Uuid;

use crate::durable::replay::RecordedStepRow;
use perennial_core_db::db::retention_class_cache::RetentionClassMeta;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{ParameterType, Row, Transaction, WorkDeadline};
use perennial_core_model::catalog::{AttemptEndedBy, CancelCause, DeadlineCause, RunEndKind};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_store::broker::claims::{
    is_undefined_table, load_retention_classes_in, registered_class,
};
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::core_rows::{query_unnamed_in, StatementLog};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::change_waiters::leaves::{groups_by_leaf, LeafGroup};
use perennial_core_store::workflow_engine::hooks::end_cause::{
    cancel_cause_of_stopper, read_run_ending_events_in, run_end_cause, ResolvedEndCause,
    RunEndingEvent,
};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;
use perennial_core_store::workflow_engine::stored_run::{DurableStepKind, DurableStepState};

/// The statement that reads which path ended the task runs of cancelled steps.
const READ_TASK_RUN_STOPPERS: &str = "cancel_causes_read_task_run_stoppers";

/// One cancelled step of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CancelledStep {
    pub step_seq: i32,
    pub kind: DurableStepKind,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
}

/// Where the cancel cause of a step is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CauseRecord {
    /// In the end row of its task run.
    TaskRunEnd(Uuid),
    /// In the ending event of its child run.
    ChildRunEnding(Uuid),
    /// No record is necessary: only this cause cancels a step of its kind.
    Always(CancelCause),
    /// A step of its kind has no cancel cause.
    NoCause,
}

impl CancelledStep {
    /// Where the cause of this step of run `run_id` is. Pure.
    ///
    /// Errors: a task step with no task run, or a child step with no child run.
    fn cause_record(&self, run_id: Uuid) -> Result<CauseRecord, ContractBreach> {
        let without = |work_column: &str| {
            let step = format!(
                "the cancelled {} step {} of workflow run {run_id}",
                self.kind.label(),
                self.step_seq
            );
            ContractBreach::fact_missing(step, work_column)
        };
        match self.kind {
            DurableStepKind::QueuedTask
            | DurableStepKind::InlineTask
            | DurableStepKind::DatabaseTask => self
                .task_run_id
                .map(CauseRecord::TaskRunEnd)
                .ok_or_else(|| without("task_run_id")),
            DurableStepKind::ChildWorkflow => self
                .child_workflow_run_id
                .map(CauseRecord::ChildRunEnding)
                .ok_or_else(|| without("child_workflow_run_id")),
            DurableStepKind::Sleep => Ok(CauseRecord::Always(CancelCause::StoppedByWorkflowCode)),
            DurableStepKind::SignalWait
            | DurableStepKind::RecordedCommand
            | DurableStepKind::PublishedValue
            | DurableStepKind::RecordedValue
            | DurableStepKind::SignalReply
            | DurableStepKind::RecordedRead
            | DurableStepKind::SignalOrStart
            | DurableStepKind::WaitFirst
            | DurableStepKind::WaitAll
            | DurableStepKind::StopSteps
            | DurableStepKind::Signal
            | DurableStepKind::JoinNode
            | DurableStepKind::Send
            | DurableStepKind::Start => Ok(CauseRecord::NoCause),
        }
    }
}

/// The causes of the cancelled steps of a segment, by step, as the replay takes them.
type CausesOfSteps = HashMap<i32, (Option<CancelCause>, Option<DeadlineCause>)>;

/// The causes of the cancelled steps of `steps`, as the replay takes them. It runs
/// no statement when no step is cancelled. [`LeafAnswer::LeafGone`]: as
/// [`cancel_causes_of_steps_in`].
///
/// Errors: as [`cancel_causes_of_steps_in`].
pub(super) async fn causes_of_cancelled_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    steps: &[RecordedStepRow],
    deadline: WorkDeadline,
) -> Result<LeafAnswer<CausesOfSteps>, BrokerError> {
    let cancelled: Vec<CancelledStep> = steps
        .iter()
        .filter(|step| step.state == DurableStepState::Cancelled)
        .map(|step| CancelledStep {
            step_seq: step.step_seq,
            kind: step.kind,
            task_run_id: step.task_run_id,
            child_workflow_run_id: step.child_workflow_run_id,
        })
        .collect();
    let read = cancel_causes_of_steps_in(tx, log, run, &cancelled, deadline);
    let LeafAnswer::Answered(causes) = read.await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let of_steps = causes
        .into_iter()
        .map(|(step_seq, cause)| (step_seq, (Some(cause), None)))
        .collect();
    Ok(LeafAnswer::Answered(of_steps))
}

/// Reads the cancel cause of each step of `steps`, by its number. A step of a kind
/// that has no cancel cause is not in the answer. Each step is cancelled and
/// belongs to `run`. Reads only; no statement when no step has work.
/// [`LeafAnswer::LeafGone`]: the leaf of the task run ends or of the events, which holds
/// the ending facts, is gone.
///
/// Errors: a statement failed; [`BrokerError::ReadContract`] for a task step or a
/// child step whose ending fact has no row in its leaf or names no cancel cause: never
/// a step with no cause.
#[compiled_once]
pub(crate) async fn cancel_causes_of_steps_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    run: WorkflowRunLocation,
    steps: &[CancelledStep],
    deadline: WorkDeadline,
) -> Result<LeafAnswer<BTreeMap<i32, CancelCause>>, BrokerError> {
    let mut causes: BTreeMap<i32, CancelCause> = BTreeMap::new();
    let mut step_of_task_run: BTreeMap<Uuid, i32> = BTreeMap::new();
    let mut step_of_child: BTreeMap<Uuid, i32> = BTreeMap::new();
    for step in steps {
        match step.cause_record(run.workflow_run_id)? {
            CauseRecord::TaskRunEnd(task_run) => {
                let _one_step_each = step_of_task_run.insert(task_run, step.step_seq);
            }
            CauseRecord::ChildRunEnding(child) => {
                let _one_step_each = step_of_child.insert(child, step.step_seq);
            }
            CauseRecord::Always(cause) => {
                let _one_cause_each = causes.insert(step.step_seq, cause);
            }
            CauseRecord::NoCause => {}
        }
    }
    if step_of_task_run.is_empty() && step_of_child.is_empty() {
        return Ok(LeafAnswer::Answered(causes));
    }
    let class_id = run.retention_class_id;
    let classes = load_retention_classes_in(tx, log, &[class_id], deadline).await?;
    let _geometry = registered_class(
        &classes,
        class_id,
        format_args!("workflow run {}", run.workflow_run_id),
    )?;
    let read = CauseRead {
        log,
        run,
        classes: &classes,
        deadline,
    };
    let LeafAnswer::Answered(of_tasks) = read.of_task_runs_in(tx, &step_of_task_run).await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    let LeafAnswer::Answered(of_children) = read.of_children_in(tx, &step_of_child).await? else {
        return Ok(LeafAnswer::LeafGone);
    };
    causes.extend(of_tasks);
    causes.extend(of_children);
    Ok(LeafAnswer::Answered(causes))
}

/// One read of the causes of the steps of `run`.
struct CauseRead<'a> {
    log: StatementLog,
    run: WorkflowRunLocation,
    classes: &'a HashMap<i16, RetentionClassMeta>,
    deadline: WorkDeadline,
}

impl CauseRead<'_> {
    /// The leaves of `table` that hold the runs `ids`. The ids of one tree are in
    /// one id range, so there is one leaf. Pure.
    fn leaves_of(
        &self,
        table: &str,
        ids: &BTreeMap<Uuid, i32>,
    ) -> Result<Vec<LeafGroup>, BrokerError> {
        let class_id = self.run.retention_class_id;
        groups_by_leaf(table, ids.keys().map(|id| (*id, class_id)), self.classes)
    }

    /// The breach `what` of the step `step_seq`, whose cause is not known. Pure.
    fn defect(&self, step_seq: i32, what: &str) -> ContractBreach {
        let step = format!(
            "the cancelled step {step_seq} of workflow run {}",
            self.run.workflow_run_id
        );
        ContractBreach::impossible(step, what)
    }

    /// The causes of the steps that `step_of` gives by their task run.
    /// [`LeafAnswer::LeafGone`]: the leaf of the task run ends is gone.
    ///
    /// Errors: a statement failed; a task run has no end row, or its end row names
    /// no path that cancels.
    async fn of_task_runs_in(
        &self,
        tx: &mut Transaction<'_>,
        step_of: &BTreeMap<Uuid, i32>,
    ) -> Result<LeafAnswer<BTreeMap<i32, CancelCause>>, BrokerError> {
        let mut stoppers: BTreeMap<Uuid, i16> = BTreeMap::new();
        for group in self.leaves_of("perennial_task_run_ends", step_of)? {
            let sql = format!(
                "SELECT task_run_id, ended_by FROM perennial.{} \
                 WHERE task_run_id = ANY($1) AND retention_class_id = $2",
                group.leaf
            );
            let rows = match query_unnamed_in(
                tx,
                self.log,
                READ_TASK_RUN_STOPPERS,
                &sql,
                &[ParameterType::UuidArray, ParameterType::Int2],
                &[&group.ids, &group.retention_class_id],
                self.deadline,
            )
            .await
            {
                Ok(rows) => rows,
                // The leaf of the task run ends is gone.
                Err(err) if is_undefined_table(&err) => return Ok(LeafAnswer::LeafGone),
                Err(err) => return Err(BrokerError::from(err)),
            };
            for row in &rows {
                let task_run: Uuid = stopper_column(row, "task_run_id")?;
                let _one_end_each = stoppers.insert(task_run, stopper_column(row, "ended_by")?);
            }
        }
        let mut causes = BTreeMap::new();
        for (task_run, step_seq) in step_of {
            let Some(code) = stoppers.get(task_run) else {
                let what = format!("it names task run {task_run}, which has no end row");
                return Err(self.defect(*step_seq, &what).into());
            };
            let _one_cause_each = causes.insert(*step_seq, self.cause_of(*step_seq, *code)?);
        }
        Ok(LeafAnswer::Answered(causes))
    }

    /// The cancel cause of the step `step_seq`, whose task run ended by the path
    /// `ended_by`. Pure.
    ///
    /// Errors: a code outside its CHECK, or a path that writes no cancelled end.
    fn cause_of(&self, step_seq: i32, ended_by: i16) -> Result<CancelCause, BrokerError> {
        let Some(stopper) = AttemptEndedBy::from_db_code(ended_by) else {
            return Err(RowDecodeError::Shape {
                statement: READ_TASK_RUN_STOPPERS,
                reason: format!(
                    "the task run of cancelled step {step_seq} of workflow run {} has ended_by \
                     {ended_by} (CHECK perennial_task_run_ends_ended_by_known)",
                    self.run.workflow_run_id
                ),
            }
            .into());
        };
        cancel_cause_of_stopper(stopper).ok_or_else(|| {
            let what = format!(
                "its task run ended by {}, which writes no cancel cause",
                stopper.as_str()
            );
            self.defect(step_seq, &what).into()
        })
    }

    /// The causes of the steps that `step_of` gives by their child run.
    /// [`LeafAnswer::LeafGone`]: the leaf of the events is gone.
    ///
    /// Errors: a statement failed; the end of a child gives no cancel cause.
    async fn of_children_in(
        &self,
        tx: &mut Transaction<'_>,
        step_of: &BTreeMap<Uuid, i32>,
    ) -> Result<LeafAnswer<BTreeMap<i32, CancelCause>>, BrokerError> {
        let mut events: BTreeMap<Uuid, RunEndingEvent> = BTreeMap::new();
        for group in self.leaves_of("perennial_workflow_run_events", step_of)? {
            let class_id = group.retention_class_id;
            let read = read_run_ending_events_in(
                tx,
                self.log,
                &group.leaf,
                class_id,
                &group.ids,
                self.deadline,
            );
            match read.await {
                Ok(of_group) => events.extend(of_group),
                // The leaf of the events is gone.
                Err(BrokerError::Statement(failure)) if is_undefined_table(&failure) => {
                    return Ok(LeafAnswer::LeafGone)
                }
                Err(error) => return Err(error),
            }
        }
        let mut causes = BTreeMap::new();
        for (child, step_seq) in step_of {
            let event = events.remove(child).unwrap_or(RunEndingEvent::DirectEnd);
            let cause = match run_end_cause(*child, RunEndKind::Cancelled, event)? {
                ResolvedEndCause::Cancel(cause) => cause,
                ResolvedEndCause::NoCause
                | ResolvedEndCause::StoredError
                | ResolvedEndCause::FailedByCommand { .. }
                | ResolvedEndCause::Deadline(_) => {
                    let what =
                        format!("it names child run {child}, whose cancelled end gives no cause");
                    return Err(self.defect(*step_seq, &what).into());
                }
            };
            let _one_cause_each = causes.insert(*step_seq, cause);
        }
        Ok(LeafAnswer::Answered(causes))
    }
}

/// One column of a row of [`READ_TASK_RUN_STOPPERS`].
fn stopper_column<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    column: &'static str,
) -> Result<T, RowDecodeError> {
    row.try_get(column).map_err(|cause| RowDecodeError::Column {
        statement: READ_TASK_RUN_STOPPERS,
        column,
        cause,
    })
}
