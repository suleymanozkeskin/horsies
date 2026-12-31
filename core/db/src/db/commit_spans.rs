//! Span records built by the transaction that wrote the end facts.
//!
//! A transaction that can write a run, wake-up, step or wait end fact marks
//! the workflow run it watches. Before `COMMIT` this module reads the rows
//! that this transaction wrote (`written_by!`) and returns them unchanged.
//! After `COMMIT` succeeds, [`submit_commit_spans`] decodes those rows, builds
//! one span record for each end fact the transaction wrote, and hands the
//! records to the process sink. A row that does not decode is logged and
//! dropped; it never changes the end outcome.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use opentelemetry::trace::{SpanKind, Status};
use opentelemetry::KeyValue;
use uuid::Uuid;

use crate::db::row_decode::RowDecodeError;
use crate::db::{ParameterType, Row, SqlScript, StatementFailure, Transaction, WorkDeadline};
use perennial_core_model::catalog::{WakeUpEndCode, WorkflowRunState};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::workflow::{WorkflowStepKind, WorkflowStepState};
use perennial_core_telemetry::telemetry::hierarchy::id_attribute;
use perennial_core_telemetry::telemetry::hierarchy::{SpanEvent, SpanRecord, SPAN_EVENT_MAXIMUM};
use perennial_core_telemetry::telemetry::logs::{FieldForm, IdField};

/// The predicate "the transaction with the 64-bit id `$id` wrote the row `$row`".
/// `xmin` holds the lower 32 bits of an id, so the predicate compares those: the
/// upper half is above zero after the first 2^32 transactions of a server.
macro_rules! written_by {
    ($row:literal, $id:literal) => {
        concat!($row, ".xmin = (", $id, ")::xid")
    };
}

const READ_ENDED_RUN: &str = concat!(
    "SELECT r.id, r.root_workflow_run_id, r.trace_carrier, \
     r.run_trace_id, r.run_span_id, r.started_at, r.ended_at, r.state, r.form, r.depth, \
     r.origin, r.workflow_version_id, wf.name AS workflow_name \
     FROM perennial.perennial_workflow_runs r \
     JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
     WHERE r.id = $1 AND r.retention_class_id = $2 \
       AND r.ended_at IS NOT NULL AND r.state BETWEEN 7 AND 10 \
       AND ",
    written_by!("r", "pg_current_xact_id()"),
);

const READ_RUN_SIGNALS: &str = "SELECT s.signal_seq, s.signal_name_id, n.name, \
     s.accept_answer, s.consumed_by_step_seq, s.arrived_at, st.ended_at AS consumed_step_ended_at \
     FROM perennial.perennial_workflow_run_signals s \
     JOIN perennial.perennial_signal_names n ON n.signal_name_id = s.signal_name_id \
     LEFT JOIN perennial.perennial_workflow_run_steps st \
       ON st.workflow_run_id = s.workflow_run_id \
      AND st.retention_class_id = s.retention_class_id \
      AND st.step_seq = s.consumed_by_step_seq \
     WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 \
     ORDER BY s.signal_seq LIMIT $3";

const READ_ENDED_WAKE_UPS: &str = concat!(
    "SELECT wu.workflow_run_id, wu.span_id, wu.wake_up_generation, \
     wu.began_at, wu.ended_at, wu.worker_id, wu.steps_recorded, wu.ended_how, \
     r.run_trace_id, r.run_span_id, r.root_workflow_run_id, wf.name AS workflow_name \
     FROM perennial.perennial_workflow_run_wake_ups wu \
     JOIN perennial.perennial_workflow_runs r \
       ON r.id = wu.workflow_run_id AND r.retention_class_id = wu.retention_class_id \
     JOIN perennial.perennial_workflow_versions v ON v.workflow_version_id = r.workflow_version_id \
     JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
     WHERE wu.workflow_run_id = $1 AND wu.retention_class_id = $2 \
       AND wu.ended_at IS NOT NULL \
       AND ",
    written_by!("wu", "pg_current_xact_id()"),
    " ORDER BY wu.wake_up_generation",
);

const READ_ENDED_STEPS: &str = concat!(
    "SELECT s.workflow_run_id, s.span_id, s.wake_up_span_id, \
     s.step_seq, s.kind, s.state, s.started_at, s.ended_at, r.run_trace_id, \
     r.root_workflow_run_id \
     FROM perennial.perennial_workflow_run_steps s \
     JOIN perennial.perennial_workflow_runs r \
       ON r.id = s.workflow_run_id AND r.retention_class_id = s.retention_class_id \
     WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 \
       AND s.ended_at IS NOT NULL AND s.state BETWEEN 4 AND 8 \
       AND ",
    written_by!("s", "pg_current_xact_id()"),
    " ORDER BY s.step_seq",
);

const READ_ENDED_STEP_SIGNALS: &str = concat!(
    "WITH ended AS ( \
         SELECT s.workflow_run_id, s.step_seq FROM perennial.perennial_workflow_run_steps s \
         WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2 \
           AND s.ended_at IS NOT NULL AND s.state BETWEEN 4 AND 8 \
           AND ",
    written_by!("s", "pg_current_xact_id()"),
    " ), numbered AS ( \
         SELECT sig.consumed_by_step_seq AS step_seq, sig.signal_seq, n.name, sig.arrived_at, \
                row_number() OVER ( \
                    PARTITION BY sig.consumed_by_step_seq ORDER BY sig.signal_seq \
                ) AS rn \
         FROM perennial.perennial_workflow_run_signals sig \
         JOIN ended e \
           ON e.workflow_run_id = sig.workflow_run_id \
          AND e.step_seq = sig.consumed_by_step_seq \
         JOIN perennial.perennial_signal_names n ON n.signal_name_id = sig.signal_name_id \
         WHERE sig.workflow_run_id = $1 AND sig.retention_class_id = $2 \
           AND sig.consumed_by_step_seq IS NOT NULL \
     ) \
     SELECT step_seq, signal_seq, name, arrived_at FROM numbered \
     WHERE rn <= $3 ORDER BY step_seq, signal_seq",
);

static SAVEPOINT_SPANS: SqlScript = SqlScript::new(
    "hierarchy_commit_spans_savepoint",
    "SAVEPOINT perennial_span_read",
);
static RELEASE_SPANS: SqlScript = SqlScript::new(
    "hierarchy_commit_spans_release",
    "RELEASE SAVEPOINT perennial_span_read",
);
static ROLLBACK_SPANS: SqlScript = SqlScript::new(
    "hierarchy_commit_spans_rollback",
    "ROLLBACK TO SAVEPOINT perennial_span_read",
);

/// Why the end facts of a commit gave no spans. The commit goes on: only the export loses them.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CommitSpanFailure {
    /// A statement of the read failed.
    #[error("database error: {0}")]
    Statement(#[source] StatementFailure),
    /// A row that the read gave does not decode.
    #[error("{0}")]
    RowDecode(#[from] RowDecodeError),
}

/// The rows that one transaction wrote for a watched workflow run. The rows
/// are read before `COMMIT` and decoded only after it succeeds.
pub(crate) struct CommitSpanRows {
    run: Option<Row>,
    run_signals: Vec<Row>,
    wake_ups: Vec<Row>,
    steps: Vec<Row>,
    wait_signals: Vec<Row>,
}

#[compiled_once]
async fn query_rows(
    tx: &mut Transaction<'_>,
    name: &'static str,
    sql: &str,
    types: &[ParameterType],
    values: &[&dyn crate::db::SizedValue],
    deadline: WorkDeadline,
) -> Result<Vec<Row>, CommitSpanFailure> {
    tx.query_unnamed(name, sql, types, values, deadline)
        .await
        .map(|answer| answer.rows)
        .map_err(|cause| {
            let _ = name;
            CommitSpanFailure::Statement(cause)
        })
}

async fn read_rows(
    tx: &mut Transaction<'_>,
    run_id: Uuid,
    class: i16,
    deadline: WorkDeadline,
) -> Result<CommitSpanRows, CommitSpanFailure> {
    let mut rows = CommitSpanRows {
        run: None,
        run_signals: Vec::new(),
        wake_ups: Vec::new(),
        steps: Vec::new(),
        wait_signals: Vec::new(),
    };
    let run_rows = query_rows(
        tx,
        "hierarchy_commit_run",
        READ_ENDED_RUN,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run_id, &class],
        deadline,
    )
    .await?;
    if let Some(run_row) = run_rows.into_iter().next() {
        rows.run = Some(run_row);
        let limit: i64 = i64::try_from(SPAN_EVENT_MAXIMUM + 1).unwrap_or(129);
        rows.run_signals = query_rows(
            tx,
            "hierarchy_commit_run_signals",
            READ_RUN_SIGNALS,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int8,
            ],
            &[&run_id, &class, &limit],
            deadline,
        )
        .await?;
    }
    rows.wake_ups = query_rows(
        tx,
        "hierarchy_commit_wake_ups",
        READ_ENDED_WAKE_UPS,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run_id, &class],
        deadline,
    )
    .await?;
    rows.steps = query_rows(
        tx,
        "hierarchy_commit_steps",
        READ_ENDED_STEPS,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&run_id, &class],
        deadline,
    )
    .await?;
    if !rows.steps.is_empty() {
        let limit: i64 = i64::try_from(SPAN_EVENT_MAXIMUM + 1).unwrap_or(129);
        rows.wait_signals = query_rows(
            tx,
            "hierarchy_commit_step_signals",
            READ_ENDED_STEP_SIGNALS,
            &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int8,
            ],
            &[&run_id, &class, &limit],
            deadline,
        )
        .await?;
    }
    Ok(rows)
}

/// Reads the end-fact rows that `tx` wrote for `run_id` and `class`, inside a
/// savepoint so that a failure of this read never aborts the end transaction.
/// Returns no rows when this process has no span sink.
pub(crate) async fn read_commit_span_rows_in(
    tx: &mut Transaction<'_>,
    run_id: Uuid,
    class: i16,
    deadline: WorkDeadline,
) -> Result<CommitSpanRows, CommitSpanFailure> {
    tx.run_script(&SAVEPOINT_SPANS, deadline)
        .await
        .map_err(CommitSpanFailure::Statement)?;
    match read_rows(tx, run_id, class, deadline).await {
        Ok(rows) => {
            tx.run_script(&RELEASE_SPANS, deadline)
                .await
                .map_err(CommitSpanFailure::Statement)?;
            Ok(rows)
        }
        Err(error) => {
            let _rolled_back = tx.rollback_to_savepoint(&ROLLBACK_SPANS, deadline).await;
            Err(error)
        }
    }
}

/// The id column `name` of `row` for a log record: no value when the row
/// does not hold a readable id.
fn logged_id(row: &Row, name: &'static str) -> Option<tracing::field::DisplayValue<Uuid>> {
    get::<Uuid>(row, name).ok().map(tracing::field::display)
}

/// The column `name` of a row that [`read_commit_span_rows_in`] read. Pure.
///
/// Errors: the column does not decode.
fn get<T>(row: &Row, name: &'static str) -> Result<T, RowDecodeError>
where
    T: for<'a> crate::db::FromSql<'a>,
{
    row.try_get(name).map_err(|cause| RowDecodeError::Column {
        statement: "hierarchy_commit_spans",
        column: name,
        cause,
    })
}

/// The attribute `key` of the workflow run `run_id`.
fn run_attribute(key: &'static str, run_id: Uuid) -> KeyValue {
    id_attribute(
        key,
        IdField::WorkflowRun,
        &FieldForm::Text(run_id.to_string()),
    )
}

fn unknown_stored_code(field: &'static str, raw: i16) -> CommitSpanFailure {
    CommitSpanFailure::RowDecode(RowDecodeError::Shape {
        statement: "hierarchy_commit_spans",
        reason: format!("unknown {field} code {raw}"),
    })
}

fn decode_run_state(raw: i16) -> Result<WorkflowRunState, CommitSpanFailure> {
    WorkflowRunState::from_db_code(raw)
        .ok_or_else(|| unknown_stored_code("workflow run state", raw))
}

fn decode_workflow_form(raw: i16) -> Result<WorkflowForm, CommitSpanFailure> {
    WorkflowForm::from_i16(raw).map_err(|_| unknown_stored_code("workflow form", raw))
}

fn decode_step_state(raw: i16) -> Result<WorkflowStepState, CommitSpanFailure> {
    WorkflowStepState::from_db_code(raw)
        .ok_or_else(|| unknown_stored_code("workflow step state", raw))
}

fn decode_step_kind(raw: i16) -> Result<WorkflowStepKind, CommitSpanFailure> {
    WorkflowStepKind::from_db_code(raw)
        .ok_or_else(|| unknown_stored_code("workflow step kind", raw))
}

fn decode_wake_up_end(raw: i16) -> Result<WakeUpEndCode, CommitSpanFailure> {
    WakeUpEndCode::from_db_code(raw).ok_or_else(|| unknown_stored_code("wake-up end", raw))
}

fn signal_delivery_text(raw: i16) -> Result<&'static str, CommitSpanFailure> {
    match raw {
        1 => Ok("delivered"),
        2 => Ok("buffered"),
        other => Err(unknown_stored_code("signal accept_answer", other)),
    }
}

fn run_text(state: WorkflowRunState) -> &'static str {
    match state {
        WorkflowRunState::Completed => "completed",
        WorkflowRunState::Failed => "failed",
        WorkflowRunState::Cancelled => "cancelled",
        WorkflowRunState::Expired => "expired",
        WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => "open",
    }
}

fn run_is_error(state: WorkflowRunState) -> bool {
    match state {
        WorkflowRunState::Completed => false,
        WorkflowRunState::Failed
        | WorkflowRunState::Cancelled
        | WorkflowRunState::Expired
        | WorkflowRunState::Active
        | WorkflowRunState::Paused
        | WorkflowRunState::Quarantined
        | WorkflowRunState::Ending
        | WorkflowRunState::QuarantinedWhileEnding
        | WorkflowRunState::QuarantinedWhilePaused => true,
    }
}

fn workflow_form_text(form: WorkflowForm) -> &'static str {
    match form {
        WorkflowForm::Graph => "graph",
        WorkflowForm::DurableFunction => "durable",
    }
}

fn step_text(state: WorkflowStepState) -> &'static str {
    match state {
        WorkflowStepState::Pending => "pending",
        WorkflowStepState::Ready => "ready",
        WorkflowStepState::Started => "started",
        WorkflowStepState::Succeeded => "succeeded",
        WorkflowStepState::Failed => "failed",
        WorkflowStepState::Skipped => "skipped",
        WorkflowStepState::Cancelled => "cancelled",
        WorkflowStepState::KeptRunning => "kept_running",
    }
}

fn step_is_error(state: WorkflowStepState) -> bool {
    match state {
        WorkflowStepState::Failed | WorkflowStepState::Cancelled => true,
        WorkflowStepState::Pending
        | WorkflowStepState::Ready
        | WorkflowStepState::Started
        | WorkflowStepState::Succeeded
        | WorkflowStepState::Skipped
        | WorkflowStepState::KeptRunning => false,
    }
}

fn step_kind_text(kind: WorkflowStepKind) -> &'static str {
    match kind {
        WorkflowStepKind::QueuedTask => "queued_task",
        WorkflowStepKind::InlineTask => "inline_task",
        WorkflowStepKind::DatabaseTask => "database_task",
        WorkflowStepKind::ChildWorkflow => "child_workflow",
        WorkflowStepKind::Sleep => "sleep",
        WorkflowStepKind::SignalWait => "signal_wait",
        WorkflowStepKind::RecordedCommand => "command",
        WorkflowStepKind::PublishedValue => "publish",
        WorkflowStepKind::RecordedValue => "record",
        WorkflowStepKind::SignalReply => "reply",
        WorkflowStepKind::RecordedRead => "read",
        WorkflowStepKind::SignalOrStart => "signal_or_start",
        WorkflowStepKind::WaitForFirst => "wait_first",
        WorkflowStepKind::WaitForAll => "wait_all",
        WorkflowStepKind::StopSteps => "stop_steps",
        WorkflowStepKind::Signal => "signal",
        WorkflowStepKind::Join => "join_node",
        WorkflowStepKind::Send => "send",
        WorkflowStepKind::Start => "start",
    }
}

fn is_wait_kind(kind: WorkflowStepKind) -> bool {
    match kind {
        WorkflowStepKind::Sleep
        | WorkflowStepKind::SignalWait
        | WorkflowStepKind::WaitForFirst
        | WorkflowStepKind::WaitForAll
        | WorkflowStepKind::StopSteps => true,
        WorkflowStepKind::QueuedTask
        | WorkflowStepKind::InlineTask
        | WorkflowStepKind::DatabaseTask
        | WorkflowStepKind::ChildWorkflow
        | WorkflowStepKind::RecordedCommand
        | WorkflowStepKind::PublishedValue
        | WorkflowStepKind::RecordedValue
        | WorkflowStepKind::SignalReply
        | WorkflowStepKind::RecordedRead
        | WorkflowStepKind::SignalOrStart
        | WorkflowStepKind::Signal
        | WorkflowStepKind::Join
        | WorkflowStepKind::Send
        | WorkflowStepKind::Start => false,
    }
}

fn wake_up_end_text(ended_how: WakeUpEndCode) -> &'static str {
    match ended_how {
        WakeUpEndCode::Suspended => "suspended",
        WakeUpEndCode::ReArmed => "re_armed",
        WakeUpEndCode::Yielded => "yielded",
        WakeUpEndCode::WorkflowRunEnded => "run_ended",
        WakeUpEndCode::QuarantinedWorkflowRun => "quarantined",
        WakeUpEndCode::NewSegment => "new_segment",
        WakeUpEndCode::WorkerShutdownDrainBound => "stopped_at_drain",
        WakeUpEndCode::CrashedAloneInFreshChildProcess => "crashed_alone",
        WakeUpEndCode::TimeLimitAloneInOwnCode => "time_limit_alone",
        WakeUpEndCode::WorkerLost => "worker_lost",
        WakeUpEndCode::LostWithSharedChildProcess => "lost_with_shared_child",
        WakeUpEndCode::KilledAsNeighbourOfBlockedLoop => "neighbour_blocked_loop",
        WakeUpEndCode::BlockedSharedEventLoop => "held_event_loop",
        WakeUpEndCode::StuckChildKilled => "stuck",
        WakeUpEndCode::EndNotRecorded => "end_not_recorded",
        WakeUpEndCode::LostInReusedChildProcess => "lost_in_reused_child",
        WakeUpEndCode::TimeLimitOnSharedSeat => "time_limit_shared",
        WakeUpEndCode::TimeLimitInDatabaseCall => "time_limit_database_call",
        WakeUpEndCode::KilledAsNeighbourOfStuckOccupant => "neighbour_stuck",
        WakeUpEndCode::SeatOccupantLeaseExpired => "seat_lease_expired",
        WakeUpEndCode::SeatDefect => "seat_defect",
        WakeUpEndCode::DatabaseCallFailed => "database_call_failed",
        WakeUpEndCode::DatabaseStatementRefused => "database_statement_refused",
        WakeUpEndCode::RecordUnreadable => "record_unreadable",
        WakeUpEndCode::ResultRefusedByValueCodec => "result_refused_by_value_codec",
        WakeUpEndCode::NotHeldByWorker => "not_held_by_worker",
    }
}

fn wake_up_is_error(ended_how: WakeUpEndCode) -> bool {
    match ended_how {
        WakeUpEndCode::Suspended
        | WakeUpEndCode::ReArmed
        | WakeUpEndCode::Yielded
        | WakeUpEndCode::WorkflowRunEnded
        | WakeUpEndCode::NewSegment => false,
        WakeUpEndCode::QuarantinedWorkflowRun
        | WakeUpEndCode::WorkerShutdownDrainBound
        | WakeUpEndCode::CrashedAloneInFreshChildProcess
        | WakeUpEndCode::TimeLimitAloneInOwnCode
        | WakeUpEndCode::WorkerLost
        | WakeUpEndCode::LostWithSharedChildProcess
        | WakeUpEndCode::KilledAsNeighbourOfBlockedLoop
        | WakeUpEndCode::BlockedSharedEventLoop
        | WakeUpEndCode::StuckChildKilled
        | WakeUpEndCode::EndNotRecorded
        | WakeUpEndCode::LostInReusedChildProcess
        | WakeUpEndCode::TimeLimitOnSharedSeat
        | WakeUpEndCode::TimeLimitInDatabaseCall
        | WakeUpEndCode::KilledAsNeighbourOfStuckOccupant
        | WakeUpEndCode::SeatOccupantLeaseExpired
        | WakeUpEndCode::SeatDefect
        | WakeUpEndCode::DatabaseCallFailed
        | WakeUpEndCode::DatabaseStatementRefused
        | WakeUpEndCode::RecordUnreadable
        | WakeUpEndCode::ResultRefusedByValueCodec
        | WakeUpEndCode::NotHeldByWorker => true,
    }
}

fn build_run_span(run_row: &Row, signal_rows: &[Row]) -> Result<SpanRecord, CommitSpanFailure> {
    let run_id: Uuid = get(run_row, "id")?;
    let root_id: Uuid = get(run_row, "root_workflow_run_id")?;
    let trace_carrier: Option<String> = get(run_row, "trace_carrier")?;
    let trace_id: Uuid = get(run_row, "run_trace_id")?;
    let run_span_id: i64 = get(run_row, "run_span_id")?;
    let started_at: DateTime<Utc> = get(run_row, "started_at")?;
    let ended_at: DateTime<Utc> = get(run_row, "ended_at")?;
    let state = decode_run_state(get(run_row, "state")?)?;
    let form = decode_workflow_form(get(run_row, "form")?)?;
    let depth: i16 = get(run_row, "depth")?;
    let origin: i16 = get(run_row, "origin")?;
    let version_id: i32 = get(run_row, "workflow_version_id")?;
    let workflow_name: String = get(run_row, "workflow_name")?;

    let mut run_events = Vec::new();
    let signals_truncated = signal_rows.len() > SPAN_EVENT_MAXIMUM;
    let mut events_dropped = false;
    for row in signal_rows.iter().take(SPAN_EVENT_MAXIMUM) {
        let signal_seq: i64 = get(row, "signal_seq")?;
        let signal_name: String = get(row, "name")?;
        let delivery = signal_delivery_text(get(row, "accept_answer")?)?;
        let consumed_by: Option<i32> = get(row, "consumed_by_step_seq")?;
        let arrived_at: DateTime<Utc> = get(row, "arrived_at")?;
        let consumed_step_ended_at: Option<DateTime<Utc>> = get(row, "consumed_step_ended_at")?;
        let mut add = |event: SpanEvent| -> bool {
            if run_events.len() >= SPAN_EVENT_MAXIMUM {
                events_dropped = true;
                false
            } else {
                run_events.push(event);
                true
            }
        };
        let _accepted = add(SpanEvent {
            name: "perennial.signal.accepted".to_owned(),
            time: arrived_at,
            attributes: vec![
                KeyValue::new("perennial.signal.name", signal_name.clone()),
                KeyValue::new("perennial.signal.seq", signal_seq),
                KeyValue::new("perennial.signal.delivery", delivery.to_owned()),
            ],
        });
        if let Some(step_seq) = consumed_by {
            let end_time = consumed_step_ended_at.unwrap_or(ended_at);
            let _consumed = add(SpanEvent {
                name: "perennial.signal.consumed".to_owned(),
                time: end_time,
                attributes: vec![
                    KeyValue::new("perennial.signal.name", signal_name.clone()),
                    KeyValue::new("perennial.signal.seq", signal_seq),
                    KeyValue::new("perennial.step.seq", i64::from(step_seq)),
                ],
            });
        } else {
            let _not_consumed = add(SpanEvent {
                name: "perennial.signal.not_consumed".to_owned(),
                time: ended_at,
                attributes: vec![
                    KeyValue::new("perennial.signal.name", signal_name),
                    KeyValue::new("perennial.signal.seq", signal_seq),
                ],
            });
        }
    }
    if signals_truncated || events_dropped {
        tracing::warn!(
            workflow_run_id = %run_id,
            "the run has more signal events than the span event limit {SPAN_EVENT_MAXIMUM}; later events are left out of the span"
        );
    }

    let run_parent = perennial_core_telemetry::telemetry::hierarchy::parent_span_of_carrier(
        trace_carrier.as_deref(),
        trace_id,
    );
    let run_end = run_text(state);
    let mut run_attrs = vec![
        run_attribute("perennial.workflow.id", run_id),
        KeyValue::new("perennial.workflow.name", workflow_name.clone()),
        KeyValue::new(
            "perennial.workflow.form",
            workflow_form_text(form).to_owned(),
        ),
        KeyValue::new("perennial.workflow.version", i64::from(version_id)),
        run_attribute("perennial.workflow.root_id", root_id),
        KeyValue::new("perennial.workflow.depth", i64::from(depth)),
        KeyValue::new("perennial.workflow.origin", i64::from(origin)),
        KeyValue::new("perennial.workflow.end", run_end.to_owned()),
    ];
    let run_status = if run_is_error(state) {
        run_attrs.push(KeyValue::new("error.type", run_end.to_owned()));
        Status::error(run_end.to_owned())
    } else {
        Status::Unset
    };
    Ok(SpanRecord {
        trace_id,
        span_id: run_span_id,
        parent_span_id: run_parent,
        name: format!("perennial.workflow.{workflow_name}"),
        kind: SpanKind::Internal,
        start: started_at,
        end: ended_at,
        status: run_status,
        attributes: run_attrs,
        events: run_events,
    })
}

fn build_wake_up_span(row: &Row) -> Result<SpanRecord, CommitSpanFailure> {
    let trace_id: Uuid = get(row, "run_trace_id")?;
    let run_span_id: i64 = get(row, "run_span_id")?;
    let root_id: Uuid = get(row, "root_workflow_run_id")?;
    let workflow_name: String = get(row, "workflow_name")?;
    let run_id: Uuid = get(row, "workflow_run_id")?;
    let span_id: i64 = get(row, "span_id")?;
    let generation: i64 = get(row, "wake_up_generation")?;
    let began: DateTime<Utc> = get(row, "began_at")?;
    let ended: DateTime<Utc> = get(row, "ended_at")?;
    let worker_id: i32 = get(row, "worker_id")?;
    let steps_recorded: i32 = get(row, "steps_recorded")?;
    let ended_how = decode_wake_up_end(get(row, "ended_how")?)?;
    let end_text = wake_up_end_text(ended_how);
    let mut attributes = vec![
        run_attribute("perennial.workflow.id", run_id),
        run_attribute("perennial.workflow.root_id", root_id),
        KeyValue::new("perennial.wake_up.generation", generation),
        id_attribute(
            "perennial.worker.id",
            IdField::Worker,
            &FieldForm::Signed(i64::from(worker_id)),
        ),
        KeyValue::new("perennial.wake_up.end", end_text.to_owned()),
        KeyValue::new(
            "perennial.wake_up.steps_recorded",
            i64::from(steps_recorded),
        ),
    ];
    let status = if wake_up_is_error(ended_how) {
        attributes.push(KeyValue::new("error.type", end_text.to_owned()));
        Status::error(end_text.to_owned())
    } else {
        Status::Unset
    };
    Ok(SpanRecord {
        trace_id,
        span_id,
        parent_span_id: run_span_id,
        name: format!("perennial.wake_up.{workflow_name}"),
        kind: SpanKind::Internal,
        start: began,
        end: ended,
        status,
        attributes,
        events: Vec::new(),
    })
}

fn build_step_span(row: &Row, signal_rows: &[&Row]) -> Result<SpanRecord, CommitSpanFailure> {
    let run_id: Uuid = get(row, "workflow_run_id")?;
    let trace_id: Uuid = get(row, "run_trace_id")?;
    let root_id: Uuid = get(row, "root_workflow_run_id")?;
    let span_id: i64 = get(row, "span_id")?;
    let wake_up_span_id: i64 = get(row, "wake_up_span_id")?;
    let step_seq: i32 = get(row, "step_seq")?;
    let kind = decode_step_kind(get(row, "kind")?)?;
    let state = decode_step_state(get(row, "state")?)?;
    let started: Option<DateTime<Utc>> = get(row, "started_at")?;
    let end: DateTime<Utc> = get(row, "ended_at")?;
    let start = started.unwrap_or(end);
    let kind_text = step_kind_text(kind);
    let end_text = step_text(state);
    let is_wait = is_wait_kind(kind);
    let name = if is_wait {
        format!("perennial.wait.{kind_text}")
    } else {
        format!("perennial.step.{kind_text}")
    };
    let mut attrs = vec![
        run_attribute("perennial.workflow.id", run_id),
        run_attribute("perennial.workflow.root_id", root_id),
        KeyValue::new("perennial.step.seq", i64::from(step_seq)),
    ];
    if is_wait {
        attrs.push(KeyValue::new("perennial.wait.kind", kind_text.to_owned()));
        attrs.push(KeyValue::new("perennial.wait.outcome", end_text.to_owned()));
    } else {
        attrs.push(KeyValue::new("perennial.step.kind", kind_text.to_owned()));
        attrs.push(KeyValue::new("perennial.step.end", end_text.to_owned()));
    }
    let status = if step_is_error(state) {
        attrs.push(KeyValue::new("error.type", end_text.to_owned()));
        Status::error(end_text.to_owned())
    } else {
        Status::Unset
    };
    let mut events = Vec::new();
    if is_wait {
        let truncated = signal_rows.len() > SPAN_EVENT_MAXIMUM;
        for signal_row in signal_rows.iter().take(SPAN_EVENT_MAXIMUM) {
            let signal_seq: i64 = get(signal_row, "signal_seq")?;
            let signal_name: String = get(signal_row, "name")?;
            events.push(SpanEvent {
                name: "perennial.signal.consumed".to_owned(),
                time: end,
                attributes: vec![
                    KeyValue::new("perennial.signal.name", signal_name),
                    KeyValue::new("perennial.signal.seq", signal_seq),
                    KeyValue::new("perennial.step.seq", i64::from(step_seq)),
                ],
            });
        }
        if truncated {
            tracing::warn!(
                workflow_run_id = %run_id,
                step_seq,
                "the wait step has more signal events than the span event limit {SPAN_EVENT_MAXIMUM}; later events are left out of the span"
            );
        }
    }
    Ok(SpanRecord {
        trace_id,
        span_id,
        parent_span_id: wake_up_span_id,
        name,
        kind: SpanKind::Internal,
        start,
        end,
        status,
        attributes: attrs,
        events,
    })
}

/// Builds the span records of the end facts in `rows`, logs and drops any row
/// that does not build, and submits the records to the process sink.
pub(crate) fn submit_commit_spans(rows: &CommitSpanRows) {
    let mut spans = Vec::new();
    if let Some(run_row) = &rows.run {
        match build_run_span(run_row, &rows.run_signals) {
            Ok(span) => spans.push(span),
            Err(error) => {
                tracing::warn!(
                    workflow_run_id = logged_id(run_row, "id"),
                    "a run span could not be built and is dropped: {error}"
                );
            }
        }
    }
    for row in &rows.wake_ups {
        match build_wake_up_span(row) {
            Ok(span) => spans.push(span),
            Err(error) => {
                tracing::warn!(
                    workflow_run_id = logged_id(row, "workflow_run_id"),
                    wake_up_generation = get::<i64>(row, "wake_up_generation").ok(),
                    "a wake-up span could not be built and is dropped: {error}"
                );
            }
        }
    }
    let mut events_by_step: HashMap<i32, Vec<&Row>> = HashMap::new();
    for row in &rows.wait_signals {
        if let Ok(step_seq) = get::<i32>(row, "step_seq") {
            events_by_step.entry(step_seq).or_default().push(row);
        }
    }
    for row in &rows.steps {
        let step_seq = match get::<i32>(row, "step_seq") {
            Ok(step_seq) => step_seq,
            Err(error) => {
                tracing::warn!(
                    workflow_run_id = logged_id(row, "workflow_run_id"),
                    "a step span could not be built and is dropped: {error}"
                );
                continue;
            }
        };
        let signal_rows = events_by_step.remove(&step_seq).unwrap_or_default();
        match build_step_span(row, &signal_rows) {
            Ok(span) => spans.push(span),
            Err(error) => {
                tracing::warn!(
                    workflow_run_id = logged_id(row, "workflow_run_id"),
                    step_seq,
                    "a step span could not be built and is dropped: {error}"
                );
            }
        }
    }
    perennial_core_telemetry::telemetry::hierarchy::submit(spans);
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{
        decode_run_state, decode_step_kind, decode_step_state, decode_wake_up_end,
        decode_workflow_form, is_wait_kind, run_is_error, run_text, signal_delivery_text,
        step_is_error, step_kind_text, step_text, wake_up_end_text, wake_up_is_error,
        workflow_form_text, CommitSpanFailure,
    };
    use crate::db::row_decode::RowDecodeError;
    use crate::db_test_support::databases::TestDatabase;
    use perennial_core_model::catalog::{WakeUpEndCode, WorkflowRunState};
    use perennial_core_model::core::declarations::WorkflowForm;
    use perennial_core_model::core::workflow::{WorkflowStepKind, WorkflowStepState};

    fn assert_unknown_code_refused<T: std::fmt::Debug>(
        result: Result<T, CommitSpanFailure>,
        raw: i16,
    ) {
        match result {
            Err(CommitSpanFailure::RowDecode(RowDecodeError::Shape { statement, reason })) => {
                assert_eq!(statement, "hierarchy_commit_spans");
                assert!(
                    reason.contains(&raw.to_string()),
                    "reason `{reason}` did not name stored value {raw}"
                );
            }
            other => panic!("expected RowDecodeError::Shape for {raw}, got {other:?}"),
        }
    }

    /// Every row of a catalog table, with the id of its writer as a server gives
    /// it in the first three epochs of 2^32 transactions, and with the next id.
    #[tokio::test]
    async fn the_writer_of_a_row_is_found_above_the_first_2_to_the_32_transactions() {
        let database = TestDatabase::create_empty().await;
        let client = database.connect().await;
        let row = client
            .query_one(
                concat!(
                    "SELECT bool_and(",
                    written_by!(
                        "r",
                        "((r.xmin::text::bigint + epoch * 4294967296)::text)::xid8"
                    ),
                    "), bool_or(",
                    written_by!(
                        "r",
                        "((r.xmin::text::bigint + epoch * 4294967296 + 1)::text)::xid8"
                    ),
                    ") FROM pg_catalog.pg_namespace r, generate_series(0::bigint, 2) AS epoch"
                ),
                &[],
            )
            .await
            .expect("compare the writers");
        assert_eq!(
            (row.get::<_, bool>(0), row.get::<_, bool>(1)),
            (true, false),
            "(the writer is found, the next transaction is not)"
        );
        database.drop().await;
    }

    #[test]
    fn run_state_texts_errors_and_unknown_codes() {
        let expected = [
            (WorkflowRunState::Active, "open", true),
            (WorkflowRunState::Paused, "open", true),
            (WorkflowRunState::Quarantined, "open", true),
            (WorkflowRunState::Ending, "open", true),
            (WorkflowRunState::QuarantinedWhileEnding, "open", true),
            (WorkflowRunState::QuarantinedWhilePaused, "open", true),
            (WorkflowRunState::Completed, "completed", false),
            (WorkflowRunState::Failed, "failed", true),
            (WorkflowRunState::Cancelled, "cancelled", true),
            (WorkflowRunState::Expired, "expired", true),
        ];
        assert_eq!(expected.len(), WorkflowRunState::ALL.len());
        let seen: HashSet<WorkflowRunState> = expected.iter().map(|(state, _, _)| *state).collect();
        assert_eq!(seen.len(), WorkflowRunState::ALL.len());
        for (state, text, is_error) in expected {
            assert_eq!(decode_run_state(state.to_db_code()).expect("known"), state);
            assert_eq!(run_text(state), text, "{state:?}");
            assert_eq!(run_is_error(state), is_error, "{state:?}");
        }
        for raw in [-1, 0, 11, 99] {
            assert_unknown_code_refused(decode_run_state(raw), raw);
        }
    }

    #[test]
    fn workflow_form_texts_and_unknown_codes() {
        let expected = [
            (WorkflowForm::Graph, "graph"),
            (WorkflowForm::DurableFunction, "durable"),
        ];
        assert_eq!(expected.len(), WorkflowForm::ALL.len());
        let seen: HashSet<WorkflowForm> = expected.iter().map(|(form, _)| *form).collect();
        assert_eq!(seen.len(), WorkflowForm::ALL.len());
        for (form, text) in expected {
            assert_eq!(decode_workflow_form(form.as_i16()).expect("known"), form);
            assert_eq!(workflow_form_text(form), text, "{form:?}");
        }
        for raw in [-1, 0, 3, 99] {
            assert_unknown_code_refused(decode_workflow_form(raw), raw);
        }
    }

    #[test]
    fn step_state_texts_errors_and_unknown_codes() {
        let expected = [
            (WorkflowStepState::Pending, "pending", false),
            (WorkflowStepState::Ready, "ready", false),
            (WorkflowStepState::Started, "started", false),
            (WorkflowStepState::Succeeded, "succeeded", false),
            (WorkflowStepState::Failed, "failed", true),
            (WorkflowStepState::Skipped, "skipped", false),
            (WorkflowStepState::Cancelled, "cancelled", true),
            (WorkflowStepState::KeptRunning, "kept_running", false),
        ];
        assert_eq!(expected.len(), WorkflowStepState::ALL.len());
        let seen: HashSet<WorkflowStepState> =
            expected.iter().map(|(state, _, _)| *state).collect();
        assert_eq!(seen.len(), WorkflowStepState::ALL.len());
        let mut texts = HashSet::new();
        for (state, text, is_error) in expected {
            assert_eq!(decode_step_state(state.to_db_code()).expect("known"), state);
            let actual = step_text(state);
            assert_eq!(actual, text, "{state:?}");
            assert_ne!(actual, "unknown", "{state:?}");
            assert!(texts.insert(actual), "{state:?} has the text {actual} of another");
            assert_eq!(step_is_error(state), is_error, "{state:?}");
        }
        for raw in [-1, 0, 9, 99] {
            assert_unknown_code_refused(decode_step_state(raw), raw);
        }
    }

    #[test]
    fn step_kind_texts_wait_flags_and_unknown_codes() {
        let expected = [
            (WorkflowStepKind::QueuedTask, "queued_task", false),
            (WorkflowStepKind::InlineTask, "inline_task", false),
            (WorkflowStepKind::DatabaseTask, "database_task", false),
            (WorkflowStepKind::ChildWorkflow, "child_workflow", false),
            (WorkflowStepKind::Sleep, "sleep", true),
            (WorkflowStepKind::SignalWait, "signal_wait", true),
            (WorkflowStepKind::RecordedCommand, "command", false),
            (WorkflowStepKind::PublishedValue, "publish", false),
            (WorkflowStepKind::RecordedValue, "record", false),
            (WorkflowStepKind::SignalReply, "reply", false),
            (WorkflowStepKind::RecordedRead, "read", false),
            (WorkflowStepKind::SignalOrStart, "signal_or_start", false),
            (WorkflowStepKind::WaitForFirst, "wait_first", true),
            (WorkflowStepKind::WaitForAll, "wait_all", true),
            (WorkflowStepKind::StopSteps, "stop_steps", true),
            (WorkflowStepKind::Signal, "signal", false),
            (WorkflowStepKind::Join, "join_node", false),
            (WorkflowStepKind::Send, "send", false),
            (WorkflowStepKind::Start, "start", false),
        ];
        assert_eq!(expected.len(), WorkflowStepKind::ALL.len());
        let seen: HashSet<WorkflowStepKind> = expected.iter().map(|(kind, _, _)| *kind).collect();
        assert_eq!(seen.len(), WorkflowStepKind::ALL.len());
        let mut texts = HashSet::new();
        for (kind, text, is_wait) in expected {
            assert_eq!(decode_step_kind(kind.to_db_code()).expect("known"), kind);
            let actual = step_kind_text(kind);
            assert_eq!(actual, text, "{kind:?}");
            assert_ne!(actual, "unknown", "{kind:?}");
            assert!(texts.insert(actual), "{kind:?} has the text {actual} of another");
            assert_eq!(is_wait_kind(kind), is_wait, "{kind:?}");
        }
        for raw in [-1, 0, 20, 99] {
            assert_unknown_code_refused(decode_step_kind(raw), raw);
        }
    }

    #[test]
    fn signal_delivery_texts_and_unknown_codes() {
        assert_eq!(signal_delivery_text(1).expect("delivered"), "delivered");
        assert_eq!(signal_delivery_text(2).expect("buffered"), "buffered");
        for raw in [-1, 0, 3, 99] {
            assert_unknown_code_refused(signal_delivery_text(raw), raw);
        }
    }

    /// The span of a wake-up names each end code of the catalog with a text of
    /// its own, and refuses stored codes that name no wake-up end.
    #[test]
    fn the_span_of_a_wake_up_names_each_end_code_of_the_catalog() {
        let expected = [
            (WakeUpEndCode::Suspended, "suspended", false),
            (WakeUpEndCode::ReArmed, "re_armed", false),
            (WakeUpEndCode::Yielded, "yielded", false),
            (WakeUpEndCode::WorkflowRunEnded, "run_ended", false),
            (WakeUpEndCode::QuarantinedWorkflowRun, "quarantined", true),
            (WakeUpEndCode::NewSegment, "new_segment", false),
            (WakeUpEndCode::WorkerShutdownDrainBound, "stopped_at_drain", true),
            (WakeUpEndCode::CrashedAloneInFreshChildProcess, "crashed_alone", true),
            (WakeUpEndCode::TimeLimitAloneInOwnCode, "time_limit_alone", true),
            (WakeUpEndCode::WorkerLost, "worker_lost", true),
            (WakeUpEndCode::LostWithSharedChildProcess, "lost_with_shared_child", true),
            (WakeUpEndCode::KilledAsNeighbourOfBlockedLoop, "neighbour_blocked_loop", true),
            (WakeUpEndCode::BlockedSharedEventLoop, "held_event_loop", true),
            (WakeUpEndCode::StuckChildKilled, "stuck", true),
            (WakeUpEndCode::EndNotRecorded, "end_not_recorded", true),
            (WakeUpEndCode::LostInReusedChildProcess, "lost_in_reused_child", true),
            (WakeUpEndCode::TimeLimitOnSharedSeat, "time_limit_shared", true),
            (WakeUpEndCode::TimeLimitInDatabaseCall, "time_limit_database_call", true),
            (WakeUpEndCode::KilledAsNeighbourOfStuckOccupant, "neighbour_stuck", true),
            (WakeUpEndCode::SeatOccupantLeaseExpired, "seat_lease_expired", true),
            (WakeUpEndCode::SeatDefect, "seat_defect", true),
            (WakeUpEndCode::DatabaseCallFailed, "database_call_failed", true),
            (WakeUpEndCode::DatabaseStatementRefused, "database_statement_refused", true),
            (WakeUpEndCode::RecordUnreadable, "record_unreadable", true),
            (WakeUpEndCode::ResultRefusedByValueCodec, "result_refused_by_value_codec", true),
            (WakeUpEndCode::NotHeldByWorker, "not_held_by_worker", true),
        ];
        assert_eq!(expected.len(), WakeUpEndCode::ALL.len());
        let seen: HashSet<WakeUpEndCode> = expected.iter().map(|(code, _, _)| *code).collect();
        assert_eq!(seen.len(), WakeUpEndCode::ALL.len());
        let mut texts = HashSet::new();
        for (code, text, is_error) in expected {
            assert_eq!(decode_wake_up_end(code.to_db_code()).expect("known"), code);
            let actual = wake_up_end_text(code);
            assert_eq!(actual, text, "{code}");
            assert_ne!(actual, "unknown", "{code}");
            assert!(texts.insert(actual), "{code} has the text {actual} of another");
            assert_eq!(wake_up_is_error(code), is_error, "{code}");
        }
        for raw in [-1, 0, 19, 20, 22, 23, 27, 32, 99] {
            assert_unknown_code_refused(decode_wake_up_end(raw), raw);
        }
    }

    #[test]
    fn the_span_of_a_wake_up_that_a_failed_database_call_ended_is_an_error() {
        let failed =
            decode_wake_up_end(WakeUpEndCode::DatabaseCallFailed.to_db_code()).expect("known code");
        assert_eq!(wake_up_end_text(failed), "database_call_failed");
        assert!(wake_up_is_error(failed));
    }
}
