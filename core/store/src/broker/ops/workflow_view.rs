//! What a view of one workflow run shows beside the run row: its steps, its
//! newest wake-ups and signals, its open waits, its published values and what
//! its run hooks did.
//!
//! One snapshot, and a fixed number of statements for every run: a run with a
//! thousand steps costs the round trips of a run with one. The read loads no
//! stored value of the run (no step outcome, no signal payload), except a
//! published value of at most the size that the caller asks for. It decodes
//! none: the caller has the codec. Reads only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{checkout_batch, query_unnamed_in, roll_back, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::published_values::{list_workflow_published_values_in, NamedPublishedValue};
use crate::broker::run_counters::counters_now_join;
use crate::broker::step_value_home::step_value_is_on_the_end_row;
use crate::broker::workflow_history::{wake_up_row, WakeUpRow};
use crate::broker::workflow_reads::{
    absence_without_leaf_on, WorkflowReadError, WorkflowReadOutcome, WorkflowRunLocation,
    WorkflowStepKind, WorkflowStepState,
};
use crate::history::partitions::drop_order::leaves_in_drop_order;
use crate::workflow_engine::hooks::outcomes::{read_run_hook_outcomes_in, RunHook};
use crate::workflow_engine::signals::{workflow_run_leaves_in, SignalDelivery, WorkflowRunLeaves};
use crate::workflow_engine::stored_run::{DurableStepKind, DurableStepMetadata};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::value_codec::CodecRoot;

static VIEW_CHECKOUT: TypedStatement =
    TypedStatement::new("workflow_view_checkout", "SELECT 1", &[]);

const VIEW_STEPS: &str = "workflow_view_steps";
const VIEW_WAKE_UPS: &str = "workflow_view_wake_ups";
const VIEW_SIGNALS: &str = "workflow_view_signals";
const VIEW_OPEN_WAITS: &str = "workflow_view_open_waits";

/// How much of a run the view holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowViewBounds {
    /// The view holds the steps after this position. The steps of an ended
    /// segment stay in the record, and a durable function can have any number
    /// of segments, so its view starts after the last step of the ended ones.
    pub steps_after: i32,
    /// The most wake-ups, and the most signals: the newest of each.
    pub newest_rows: usize,
    /// The most stored bytes of a published value that the view loads.
    pub published_value_bytes: usize,
}

/// The newest rows of a list, in the order of their time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewestRows<T> {
    pub rows: Vec<T>,
    /// Whether the run has older rows that the view does not hold.
    pub older_left_out: bool,
}

/// The child workflow run of a step, from the counters of its run row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildRunFacts {
    pub state: WorkflowRunState,
    pub open_steps: i32,
    pub ended_steps: i32,
    /// The ended steps that failed.
    pub failed_steps: i32,
}

/// One step of a run, with no value of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepFacts {
    pub step_seq: i32,
    pub kind: WorkflowStepKind,
    pub state: WorkflowStepState,
    /// The task of its task run, or the workflow of the run that it started
    /// or signalled. `None`: the step has no run of its own.
    pub name: Option<String>,
    /// The name of the value that a publish step published. `None`: another
    /// kind of step.
    pub published_name: Option<String>,
    /// The segment of a durable function that recorded it. `None`: a graph.
    pub segment: Option<i32>,
    /// The span of the wake-up that recorded it.
    pub wake_up_span_id: i64,
    /// The steps that a wait waits for, in the order of the code.
    pub wait_members: Vec<i32>,
    /// `None`: the step has no child run, or retention dropped it.
    pub child: Option<ChildRunFacts>,
    pub task_run_id: Option<Uuid>,
    pub child_workflow_run_id: Option<Uuid>,
    pub due_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    /// When the step row was first written.
    pub recorded_at: DateTime<Utc>,
    /// The dependencies of a graph step that have not ended.
    pub remaining_dependencies: Option<i16>,
    /// The code of the error of a failed step.
    pub error_code: Option<String>,
}

/// One accepted signal, with no payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalFacts {
    pub name: String,
    pub arrived_at: DateTime<Utc>,
    pub delivery: SignalDelivery,
    /// The step whose wait took the signal. `None`: no wait took it, or the
    /// next turn of the run records which one did (`Delivered`).
    pub consumed_by_step_seq: Option<i32>,
}

/// One open wait of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenWaitFacts {
    pub step_seq: i32,
    pub kind: WorkflowStepKind,
    /// The signals that end the wait, in the order that the code gives them.
    /// Empty: no signal ends it.
    pub signal_names: Vec<String>,
    /// When the sleep ends or the wait gives up. `None`: it has no time.
    pub due_at: Option<DateTime<Utc>>,
}

/// The parts of the view that the run row does not hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowView {
    /// The recorded steps after the asked position, in step order.
    pub steps: Vec<StepFacts>,
    pub wake_ups: NewestRows<WakeUpRow>,
    /// The signals in the order of their arrival.
    pub signals: NewestRows<SignalFacts>,
    pub open_waits: Vec<OpenWaitFacts>,
    /// The published values in the order of their names.
    pub published_values: Vec<NamedPublishedValue>,
    pub run_hooks: Vec<RunHook>,
}

/// Reads the view of the run at `location`, whose tree has the codec root
/// `root`.
///
/// `Absent`: the leaves of the run are gone; the id range says why. Errors:
/// a failed checkout or statement, or a stored row that does not decode.
pub async fn read_workflow_view(
    pool: &CorePool,
    log: StatementLog,
    location: WorkflowRunLocation,
    root: CodecRoot,
    bounds: WorkflowViewBounds,
) -> Result<WorkflowReadOutcome<WorkflowView>, WorkflowReadError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &VIEW_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let Some(leaves) = workflow_run_leaves_in(&mut tx, log, location, deadline).await? else {
        roll_back(tx, deadline).await?;
        let run = (location.workflow_run_id, location.retention_class_id);
        let reason = absence_without_leaf_on(&mut conn, log, run, deadline).await?;
        return Ok(WorkflowReadOutcome::Absent(reason.into()));
    };
    let run = ViewedRun {
        leaves: &leaves,
        location,
        log,
        deadline,
    };
    let read = run.view_in(&mut tx, root, bounds).await;
    roll_back(tx, deadline).await?;
    read.map(WorkflowReadOutcome::Found)
}

/// The run of one view read, as each of its statements names it.
struct ViewedRun<'a> {
    leaves: &'a WorkflowRunLeaves,
    location: WorkflowRunLocation,
    log: StatementLog,
    deadline: WorkDeadline,
}

impl ViewedRun<'_> {
    async fn view_in(
        &self,
        tx: &mut Transaction<'_>,
        root: CodecRoot,
        bounds: WorkflowViewBounds,
    ) -> Result<WorkflowView, WorkflowReadError> {
        Ok(WorkflowView {
            steps: self.steps_in(tx, bounds.steps_after).await?,
            wake_ups: self.newest_wake_ups_in(tx, bounds.newest_rows).await?,
            signals: self.newest_signals_in(tx, bounds.newest_rows).await?,
            open_waits: self.open_waits_in(tx).await?,
            published_values: list_workflow_published_values_in(
                tx,
                self.log,
                self.leaves,
                self.location,
                root,
                bounds.published_value_bytes,
                self.deadline,
            )
            .await?,
            run_hooks: read_run_hook_outcomes_in(
                tx,
                self.log,
                self.leaves,
                self.location,
                self.deadline,
            )
            .await?,
        })
    }

    /// Runs `sql` for the rows of the run: `$1` is the run and `$2` its class.
    async fn rows_in(
        &self,
        tx: &mut Transaction<'_>,
        name: &'static str,
        sql: &str,
    ) -> Result<Vec<Row>, WorkflowReadError> {
        query_unnamed_in(
            tx,
            self.log,
            name,
            sql,
            &[ParameterType::Uuid, ParameterType::Int2],
            &[
                &self.location.workflow_run_id,
                &self.location.retention_class_id,
            ],
            self.deadline,
        )
        .await
        .map_err(|failure| BrokerError::from(failure).into())
    }

    /// Runs `sql`, which gives the newest rows first and at most `$3` of them,
    /// for one row more than `maximum`: the extra row says that older rows
    /// exist.
    async fn newest_rows_in<T>(
        &self,
        tx: &mut Transaction<'_>,
        name: &'static str,
        sql: &str,
        maximum: usize,
        row_of: impl Fn(&Row) -> Result<T, WorkflowReadError>,
    ) -> Result<NewestRows<T>, WorkflowReadError> {
        let limit = i64::try_from(maximum.saturating_add(1)).unwrap_or(i64::MAX);
        let rows = query_unnamed_in(
            tx,
            self.log,
            name,
            sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int8,
            ],
            &[
                &self.location.workflow_run_id,
                &self.location.retention_class_id,
                &limit,
            ],
            self.deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        let older_left_out = rows.len() > maximum;
        let mut newest = rows
            .iter()
            .take(maximum)
            .map(row_of)
            .collect::<Result<Vec<_>, _>>()?;
        newest.reverse();
        Ok(NewestRows {
            rows: newest,
            older_left_out,
        })
    }

    /// The statement of the steps of the run after a step, with the error code of each
    /// failed one: from its row, or from the end row of its task run. Pure.
    fn steps_sql(&self) -> String {
        format!(
            "{in_drop_order}\
             SELECT s.step_seq, s.kind, s.state, s.task_run_id, s.child_workflow_run_id, \
                    s.due_at, s.started_at, s.ended_at, s.recorded_at, \
                    s.remaining_dependencies, ec.code AS error_code, \
                    s.segment, s.wake_up_span_id, \
                    coalesce(s.wait_member_step_seqs, '{{}}'::integer[]) AS wait_members, \
                    coalesce(task.name, other.name) AS name, \
                    CASE WHEN s.kind = {publish} AND s.segment IS NOT NULL \
                         THEN s.static_input END AS publish_metadata, \
                    child.state AS child_state, child.open_steps AS child_open_steps, \
                    child.next_ended_rank - 1 AS child_ended_steps, \
                    child.failed_steps AS child_failed_steps \
             FROM perennial.{steps} s \
             LEFT JOIN LATERAL ( \
                 SELECT w.error_code_id FROM perennial.{ends} w \
                  WHERE s.state = 5 AND {on_the_end_row} AND w.task_run_id = s.task_run_id \
                    AND w.retention_class_id = s.retention_class_id \
                 OFFSET 0) e ON true \
             LEFT JOIN perennial.perennial_error_codes ec \
               ON ec.error_code_id = coalesce(s.outcome_error_code_id, e.error_code_id) \
             LEFT JOIN LATERAL ( \
                 SELECT tn.name FROM perennial.perennial_task_runs t \
                   JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
                  WHERE t.id = s.task_run_id LIMIT 1) task ON true \
             LEFT JOIN LATERAL ( \
                 SELECT wf.name FROM perennial.perennial_workflow_runs r \
                   JOIN perennial.perennial_workflow_versions wv \
                     ON wv.workflow_version_id = r.workflow_version_id \
                   JOIN perennial.perennial_workflows wf ON wf.workflow_id = wv.workflow_id \
                  WHERE r.id = coalesce(s.child_workflow_run_id, s.target_workflow_run_id) \
                  LIMIT 1) other ON true \
             LEFT JOIN LATERAL ( \
                 SELECT r.state, counters_now.open_steps, counters_now.next_ended_rank, \
                        r.failed_steps \
                   FROM perennial.perennial_workflow_runs r {child_counters} \
                  WHERE r.id = s.child_workflow_run_id LIMIT 1) child ON true \
             WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 AND s.step_seq > $3 \
             ORDER BY s.step_seq",
            steps = self.leaves.steps,
            in_drop_order = leaves_in_drop_order(&[
                ("perennial_task_run_ends", &self.leaves.task_ends),
                ("perennial_workflow_run_steps", &self.leaves.steps),
            ]),
            ends = self.leaves.task_ends,
            on_the_end_row = step_value_is_on_the_end_row!("s"),
            publish = DurableStepKind::PublishedValue.to_db_code(),
            child_counters = counters_now_join("r", "perennial_workflow_run_steps"),
        )
    }

    async fn steps_in(
        &self,
        tx: &mut Transaction<'_>,
        after: i32,
    ) -> Result<Vec<StepFacts>, WorkflowReadError> {
        let sql = self.steps_sql();
        let rows = query_unnamed_in(
            tx,
            self.log,
            VIEW_STEPS,
            &sql,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int4,
            ],
            &[
                &self.location.workflow_run_id,
                &self.location.retention_class_id,
                &after,
            ],
            self.deadline,
        )
        .await
        .map_err(BrokerError::from)?;
        rows.iter().map(step_of_row).collect()
    }

    async fn newest_wake_ups_in(
        &self,
        tx: &mut Transaction<'_>,
        maximum: usize,
    ) -> Result<NewestRows<WakeUpRow>, WorkflowReadError> {
        let sql = format!(
            "SELECT w.wake_up_generation, w.span_id, w.began_at, w.ended_at, w.worker_id, w.steps_recorded, \
                    w.ended_how, w.exit_kind, w.exit_value \
             FROM perennial.{} w \
             WHERE w.workflow_run_id = $1 AND w.retention_class_id = $2 \
             ORDER BY w.wake_up_generation DESC LIMIT $3",
            self.leaves.wake_ups
        );
        self.newest_rows_in(tx, VIEW_WAKE_UPS, &sql, maximum, |row| {
            wake_up_row(row, VIEW_WAKE_UPS)
        })
        .await
    }

    async fn newest_signals_in(
        &self,
        tx: &mut Transaction<'_>,
        maximum: usize,
    ) -> Result<NewestRows<SignalFacts>, WorkflowReadError> {
        let sql = format!(
            "SELECT n.name, s.arrived_at, s.accept_answer, s.consumed_by_step_seq \
             FROM perennial.{} s \
             JOIN perennial.perennial_signal_names n ON n.signal_name_id = s.signal_name_id \
             WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 \
             ORDER BY s.signal_seq DESC LIMIT $3",
            self.leaves.signals
        );
        self.newest_rows_in(tx, VIEW_SIGNALS, &sql, maximum, signal_of_row)
            .await
    }

    async fn open_waits_in(
        &self,
        tx: &mut Transaction<'_>,
    ) -> Result<Vec<OpenWaitFacts>, WorkflowReadError> {
        let sql = format!(
            "SELECT ow.step_seq, ow.kind, ow.due_at, \
                    ARRAY(SELECT n.name \
                          FROM pg_catalog.unnest(s.signal_name_ids) WITH ORDINALITY AS member(name_id, place) \
                          JOIN perennial.perennial_signal_names n ON n.signal_name_id = member.name_id \
                          ORDER BY member.place) AS signal_names \
             FROM perennial.perennial_workflow_run_open_waits ow \
             JOIN perennial.{} s \
               ON s.workflow_run_id = ow.workflow_run_id AND s.step_seq = ow.step_seq \
              AND s.retention_class_id = $2 \
             WHERE ow.workflow_run_id = $1 \
             ORDER BY ow.step_seq",
            self.leaves.steps
        );
        let rows = self.rows_in(tx, VIEW_OPEN_WAITS, &sql).await?;
        rows.iter().map(open_wait_of_row).collect()
    }
}

fn step_of_row(row: &Row) -> Result<StepFacts, WorkflowReadError> {
    let state: i16 = value(row, VIEW_STEPS, "state")?;
    Ok(StepFacts {
        step_seq: value(row, VIEW_STEPS, "step_seq")?,
        kind: step_kind(row, VIEW_STEPS)?,
        state: WorkflowStepState::from_db_code(state)
            .ok_or_else(|| shape(VIEW_STEPS, format!("unknown step state {state}")))?,
        name: value(row, VIEW_STEPS, "name")?,
        published_name: published_name_of_row(row)?,
        segment: value(row, VIEW_STEPS, "segment")?,
        wake_up_span_id: value(row, VIEW_STEPS, "wake_up_span_id")?,
        wait_members: value(row, VIEW_STEPS, "wait_members")?,
        child: child_of_row(row)?,
        task_run_id: value(row, VIEW_STEPS, "task_run_id")?,
        child_workflow_run_id: value(row, VIEW_STEPS, "child_workflow_run_id")?,
        due_at: value(row, VIEW_STEPS, "due_at")?,
        started_at: value(row, VIEW_STEPS, "started_at")?,
        ended_at: value(row, VIEW_STEPS, "ended_at")?,
        recorded_at: value(row, VIEW_STEPS, "recorded_at")?,
        remaining_dependencies: value(row, VIEW_STEPS, "remaining_dependencies")?,
        error_code: value(row, VIEW_STEPS, "error_code")?,
    })
}

/// The name of the value that a publish step published, from the metadata that
/// the step stores with its call. Any other step has none.
fn published_name_of_row(row: &Row) -> Result<Option<String>, WorkflowReadError> {
    let Some(stored) = value::<Option<Vec<u8>>>(row, VIEW_STEPS, "publish_metadata")? else {
        return Ok(None);
    };
    DurableStepMetadata::decode(&stored)
        .map(|metadata| Some(metadata.target_name))
        .ok_or_else(|| {
            shape(
                VIEW_STEPS,
                "a publish step has unreadable metadata".to_owned(),
            )
        })
}

/// The child run of a step row: its columns are all null when the step has no
/// child run in the record.
fn child_of_row(row: &Row) -> Result<Option<ChildRunFacts>, WorkflowReadError> {
    let Some(code) = value::<Option<i16>>(row, VIEW_STEPS, "child_state")? else {
        return Ok(None);
    };
    Ok(Some(ChildRunFacts {
        state: WorkflowRunState::from_db_code(code)
            .ok_or_else(|| shape(VIEW_STEPS, format!("unknown child run state {code}")))?,
        open_steps: value(row, VIEW_STEPS, "child_open_steps")?,
        ended_steps: value(row, VIEW_STEPS, "child_ended_steps")?,
        failed_steps: value(row, VIEW_STEPS, "child_failed_steps")?,
    }))
}

fn signal_of_row(row: &Row) -> Result<SignalFacts, WorkflowReadError> {
    let answer: i16 = value(row, VIEW_SIGNALS, "accept_answer")?;
    Ok(SignalFacts {
        name: value(row, VIEW_SIGNALS, "name")?,
        arrived_at: value(row, VIEW_SIGNALS, "arrived_at")?,
        delivery: SignalDelivery::from_db_code(answer)
            .ok_or_else(|| shape(VIEW_SIGNALS, format!("unknown accept answer {answer}")))?,
        consumed_by_step_seq: value(row, VIEW_SIGNALS, "consumed_by_step_seq")?,
    })
}

fn open_wait_of_row(row: &Row) -> Result<OpenWaitFacts, WorkflowReadError> {
    Ok(OpenWaitFacts {
        step_seq: value(row, VIEW_OPEN_WAITS, "step_seq")?,
        kind: step_kind(row, VIEW_OPEN_WAITS)?,
        signal_names: value(row, VIEW_OPEN_WAITS, "signal_names")?,
        due_at: value(row, VIEW_OPEN_WAITS, "due_at")?,
    })
}

fn step_kind(row: &Row, statement: &'static str) -> Result<WorkflowStepKind, WorkflowReadError> {
    let code: i16 = value(row, statement, "kind")?;
    WorkflowStepKind::from_db_code(code)
        .ok_or_else(|| shape(statement, format!("unknown step kind {code}")))
}

fn value<'row, T: tokio_postgres::types::FromSql<'row>>(
    row: &'row Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, WorkflowReadError> {
    row.try_get(column).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column,
            cause,
        })
        .into()
    })
}

fn shape(statement: &'static str, reason: String) -> WorkflowReadError {
    BrokerError::RowDecode(RowDecodeError::Shape { statement, reason }).into()
}
