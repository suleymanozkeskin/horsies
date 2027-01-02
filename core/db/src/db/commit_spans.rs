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
use perennial_core_model::catalog::WakeUpEndCode;
use perennial_core_model::compiled_once::compiled_once;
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

fn run_text(state: i16) -> &'static str {
    match state {
        7 => "completed",
        8 => "failed",
        9 => "cancelled",
        10 => "expired",
        _ => "open",
    }
}

fn step_text(state: i16) -> &'static str {
    match state {
        1 => "pending",
        2 => "ready",
        3 => "started",
        4 => "succeeded",
        5 => "failed",
        6 => "skipped",
        7 => "cancelled",
        8 => "kept_running",
        _ => "unknown",
    }
}

fn step_kind_text(kind: i16) -> &'static str {
    match kind {
        1 => "queued_task",
        2 => "inline_task",
        3 => "database_task",
        4 => "child_workflow",
        5 => "sleep",
        6 => "signal_wait",
        7 => "command",
        8 => "publish",
        9 => "record",
        10 => "reply",
        11 => "read",
        12 => "signal_or_start",
        13 => "wait_first",
        14 => "wait_all",
        15 => "stop_steps",
        16 => "signal",
        17 => "join_node",
        18 => "send",
        19 => "start",
        _ => "unknown",
    }
}

fn is_wait_kind(kind: i16) -> bool {
    matches!(kind, 5 | 6 | 13 | 14 | 15)
}

/// How a wake-up ended, as its span says it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WakeUpEnd {
    text: &'static str,
    is_error: bool,
}

/// The end of a wake-up whose row holds the number `ended_how`. A number that is no code of
/// [`WakeUpEndCode`] is an error that the span names: a worker of a newer version can have
/// written the row. Pure.
fn wake_up_end_of(ended_how: i16) -> WakeUpEnd {
    match WakeUpEndCode::from_db_code(ended_how) {
        Some(code) => WakeUpEnd {
            text: wake_up_end_text(code),
            is_error: wake_up_is_error(code),
        },
        None => WakeUpEnd {
            text: "not_in_catalog",
            is_error: true,
        },
    }
}

fn wake_up_end_text(code: WakeUpEndCode) -> &'static str {
    match code {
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
        WakeUpEndCode::MemoryLimitAloneInFreshChildProcess => "memory_limit_alone",
    }
}

fn wake_up_is_error(code: WakeUpEndCode) -> bool {
    match code {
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
        | WakeUpEndCode::NotHeldByWorker
        | WakeUpEndCode::MemoryLimitAloneInFreshChildProcess => true,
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
    let state: i16 = get(run_row, "state")?;
    let form: i16 = get(run_row, "form")?;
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
        let accept_answer: i16 = get(row, "accept_answer")?;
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
        let delivery = if accept_answer == 1 {
            "delivered"
        } else {
            "buffered"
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
            if form == 1 { "graph" } else { "durable" }.to_owned(),
        ),
        KeyValue::new("perennial.workflow.version", i64::from(version_id)),
        run_attribute("perennial.workflow.root_id", root_id),
        KeyValue::new("perennial.workflow.depth", i64::from(depth)),
        KeyValue::new("perennial.workflow.origin", i64::from(origin)),
        KeyValue::new("perennial.workflow.end", run_end.to_owned()),
    ];
    let run_status = match state {
        7 => Status::Unset,
        _ => {
            run_attrs.push(KeyValue::new("error.type", run_end.to_owned()));
            Status::error(run_end.to_owned())
        }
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
    let ended_how: i16 = get(row, "ended_how")?;
    let wake_up_end = wake_up_end_of(ended_how);
    let mut attributes = vec![
        run_attribute("perennial.workflow.id", run_id),
        run_attribute("perennial.workflow.root_id", root_id),
        KeyValue::new("perennial.wake_up.generation", generation),
        id_attribute(
            "perennial.worker.id",
            IdField::Worker,
            &FieldForm::Signed(i64::from(worker_id)),
        ),
        KeyValue::new("perennial.wake_up.end", wake_up_end.text.to_owned()),
        KeyValue::new(
            "perennial.wake_up.steps_recorded",
            i64::from(steps_recorded),
        ),
    ];
    let status = if wake_up_end.is_error {
        attributes.push(KeyValue::new("error.type", wake_up_end.text.to_owned()));
        Status::error(wake_up_end.text.to_owned())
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
    let kind_code: i16 = get(row, "kind")?;
    let state: i16 = get(row, "state")?;
    let started: Option<DateTime<Utc>> = get(row, "started_at")?;
    let end: DateTime<Utc> = get(row, "ended_at")?;
    let start = started.unwrap_or(end);
    let kind_text = step_kind_text(kind_code);
    let end_text = step_text(state);
    let is_wait = is_wait_kind(kind_code);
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
    let status = if matches!(state, 5 | 7) {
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

    use super::{wake_up_end_of, WakeUpEnd};
    use crate::db_test_support::databases::TestDatabase;
    use perennial_core_model::catalog::{SeatEndCode, WakeUpEndCode};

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

    /// The span of a wake-up names each end code of the catalog with a text of
    /// its own.
    #[test]
    fn the_span_of_a_wake_up_names_each_end_code_of_the_catalog() {
        let mut texts = HashSet::new();
        for code in WakeUpEndCode::ALL {
            let text = wake_up_end_of(code.to_db_code()).text;
            assert_ne!(text, "not_in_catalog", "{code}");
            assert!(texts.insert(text), "{code} has the text {text} of another");
        }
    }

    #[test]
    fn the_span_of_a_wake_up_that_a_failed_database_call_ended_is_an_error() {
        let end = WakeUpEnd {
            text: "database_call_failed",
            is_error: true,
        };
        assert_eq!(
            wake_up_end_of(WakeUpEndCode::DatabaseCallFailed.to_db_code()),
            end
        );
    }

    /// A number that no catalog has, and one that ends attempts only.
    #[test]
    fn the_span_of_a_wake_up_names_a_number_outside_the_catalog_as_such() {
        let end = WakeUpEnd {
            text: "not_in_catalog",
            is_error: true,
        };
        for number in [i16::MAX, SeatEndCode::BodyEnded.to_db_code()] {
            assert_eq!(wake_up_end_of(number), end, "{number}");
        }
    }
}
