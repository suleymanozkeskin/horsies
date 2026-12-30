//! The rows of the history of a workflow run, from every table that holds one
//! of its events, in one ordered stream.
//!
//! The history of a run is not one table. Its events live in four places:
//!
//! | source | rows | event |
//! |---|---|---|
//! | the run row | one | the run started |
//! | `perennial_workflow_run_events` | one per stored event | state changes, the end, quarantines, step records, dropped duplicates, kept children, version moves, end hooks that did not start, consumed signals, signals not consumed, commands that changed no state |
//! | `perennial_workflow_run_signals` | one per accepted signal | the signal accepted, or the end request |
//! | `perennial_workflow_run_wake_ups` | one per wake-up that began | the wake-up ended |
//!
//! The events are ordered by `(time, source, id)`: the time of the event, then
//! the source in the order of the table above, then the id of the row in its
//! source (event seq, signal seq, wake-up generation). A position is that
//! triple. Each source is read after the position of the page cursor, at most
//! one page plus one row per source, so a page reads a bounded number of rows
//! and the merge of the four lists holds the next page and one row more.
//!
//! This module reads rows and writes nothing. It does not decode an event:
//! the caller assembles the typed events from the rows.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{checkout_batch, query_unnamed_in, roll_back, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::{
    absence_without_leaf_on, is_valid_workflow_uuid, look_up_run_in, RunLookup,
    WorkflowAbsenceReason, WorkflowReadError, WorkflowReadOutcome, WorkflowRunDetail,
    WorkflowRunLocation, WorkflowStepKind,
};
use crate::workflow_engine::signals::{workflow_run_leaves_in, WorkflowRunLeaves};
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Row, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::catalog::{ChildProcessExitKind, WakeUpEndCode, WorkflowEventKind};
use perennial_core_model::core::value_codec::ValueCodec;

static HISTORY_CHECKOUT: TypedStatement =
    TypedStatement::new("workflow_history_checkout", "SELECT 1", &[]);

/// The source of a history event. The order of the variants is the order of
/// events that happened at the same time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HistorySource {
    /// The run row: the run started.
    RunRow,
    /// A stored workflow run event.
    StoredEvent,
    /// An accepted signal.
    Signal,
    /// A wake-up that ended.
    WakeUp,
}

impl HistorySource {
    /// The stored tag of the source in a page cursor.
    pub const fn to_code(self) -> u8 {
        match self {
            Self::RunRow => 0,
            Self::StoredEvent => 1,
            Self::Signal => 2,
            Self::WakeUp => 3,
        }
    }

    /// The source of a cursor tag. `None`: no such source.
    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::RunRow),
            1 => Some(Self::StoredEvent),
            2 => Some(Self::Signal),
            3 => Some(Self::WakeUp),
            _ => None,
        }
    }
}

/// The place of one event in the history of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HistoryPosition {
    /// The time of the event, in microseconds since the Unix epoch.
    pub at_micros: i64,
    pub source: HistorySource,
    /// The id of the row in its source: 0 for the run row, the event seq, the
    /// signal seq, or the wake-up generation.
    pub id: i64,
}

impl HistoryPosition {
    /// The position of the row of `source` with the time `at` and the id `id`.
    pub fn of(at: DateTime<Utc>, source: HistorySource, id: i64) -> Self {
        Self {
            at_micros: at.timestamp_micros(),
            source,
            id,
        }
    }

    /// The time of the position.
    pub fn at(self) -> Option<DateTime<Utc>> {
        DateTime::<Utc>::from_timestamp_micros(self.at_micros)
    }
}

/// One stored workflow run event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredEventRow {
    pub seq: i64,
    pub at: DateTime<Utc>,
    pub step_seq: Option<i32>,
    pub kind: WorkflowEventKind,
    pub code: Option<i16>,
    pub data: Option<Vec<u8>>,
    pub operator_reason: Option<String>,
}

/// One accepted signal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalRow {
    pub signal_seq: i64,
    pub arrived_at: DateTime<Utc>,
    pub name: String,
    pub accept_answer: i16,
    /// The stored payload, through the value codec.
    pub payload: Vec<u8>,
}

/// One wake-up that ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeUpRow {
    pub generation: i64,
    /// The span of the wake-up: each step that it recorded names it.
    pub span_id: i64,
    pub began_at: DateTime<Utc>,
    pub ended_at: DateTime<Utc>,
    pub worker_id: i32,
    pub steps_recorded: i32,
    pub ended_how: WakeUpEndCode,
    pub exit_kind: Option<ChildProcessExitKind>,
    pub exit_value: Option<i32>,
}

/// The code and the kind of one state-bearing stored event (a state change or
/// a quarantine), for the state of the run after each of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateEventRow {
    pub seq: i64,
    pub kind: WorkflowEventKind,
    pub code: i16,
}

/// The version with which a run started, as its stored events show it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartedVersion {
    /// No version move changed the run: its row holds the version.
    InTheRunRow,
    /// The version that the first version move of the run replaced. The run
    /// row holds the version that the run has now.
    ReplacedByFirstMove(i16),
}

/// The rows of one page of the history of a run, each source after the
/// position that the page names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistorySourceRows {
    pub location: WorkflowRunLocation,
    /// The events after the position, at most one page plus one row.
    pub events: Vec<StoredEventRow>,
    pub signals: Vec<SignalRow>,
    pub wake_ups: Vec<WakeUpRow>,
    /// Every state change and quarantine event of the run, in seq order.
    pub state_events: Vec<StateEventRow>,
    pub started_version: StartedVersion,
}

/// How a source is cut after a position.
enum Keyset {
    /// From the start.
    Start,
    /// Rows strictly after the time (an earlier source in the same time is
    /// before the position).
    AfterTime(DateTime<Utc>),
    /// Rows at or after the time (a later source in the same time is after
    /// the position).
    FromTime(DateTime<Utc>),
    /// Rows of the same source after the time and the id.
    AfterRow(DateTime<Utc>, i64),
}

impl Keyset {
    /// How the rows of `source` are cut after `after`.
    fn of(after: Option<HistoryPosition>, source: HistorySource) -> Option<Self> {
        let Some(position) = after else {
            return Some(Self::Start);
        };
        let at = position.at()?;
        Some(match source.cmp(&position.source) {
            std::cmp::Ordering::Less => Self::AfterTime(at),
            std::cmp::Ordering::Equal => Self::AfterRow(at, position.id),
            std::cmp::Ordering::Greater => Self::FromTime(at),
        })
    }

    /// Static parameter types for the full keyset query (`$1` run id, `$2` class,
    /// `$3` limit, followed by 0–2 keyset parameters). Pure.
    const fn parameter_types(&self) -> &'static [ParameterType] {
        match self {
            Self::Start => &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int8,
            ],
            Self::AfterTime(_) | Self::FromTime(_) => &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int8,
                ParameterType::Timestamptz,
            ],
            Self::AfterRow(..) => &[
                ParameterType::Uuid,
                ParameterType::Int2,
                ParameterType::Int8,
                ParameterType::Timestamptz,
                ParameterType::Int8,
            ],
        }
    }

    /// Static SQL clause for `(at, id)` starting at `$4`. Pure.
    const fn clause(&self, source: HistorySource) -> &'static str {
        match (self, source) {
            (Self::Start, _) | (_, HistorySource::RunRow) => "",
            (Self::AfterTime(_), HistorySource::StoredEvent) => " AND e.at > $4",
            (Self::FromTime(_), HistorySource::StoredEvent) => " AND e.at >= $4",
            (Self::AfterRow(..), HistorySource::StoredEvent) => " AND (e.at, e.seq) > ($4, $5)",
            (Self::AfterTime(_), HistorySource::Signal) => " AND s.arrived_at > $4",
            (Self::FromTime(_), HistorySource::Signal) => " AND s.arrived_at >= $4",
            (Self::AfterRow(..), HistorySource::Signal) => {
                " AND (s.arrived_at, s.signal_seq) > ($4, $5)"
            }
            (Self::AfterTime(_), HistorySource::WakeUp) => " AND w.ended_at > $4",
            (Self::FromTime(_), HistorySource::WakeUp) => " AND w.ended_at >= $4",
            (Self::AfterRow(..), HistorySource::WakeUp) => {
                " AND (w.ended_at, w.wake_up_generation) > ($4, $5)"
            }
        }
    }
}

fn shape(statement: &'static str, reason: String) -> WorkflowReadError {
    BrokerError::RowDecode(perennial_core_db::db::row_decode::RowDecodeError::Shape {
        statement,
        reason,
    })
    .into()
}

fn col<'a, T: tokio_postgres::types::FromSql<'a>>(
    row: &'a Row,
    statement: &'static str,
    name: &'static str,
) -> Result<T, WorkflowReadError> {
    row.try_get(name).map_err(|cause| {
        BrokerError::RowDecode(perennial_core_db::db::row_decode::RowDecodeError::Column {
            statement,
            column: name,
            cause,
        })
        .into()
    })
}

/// A run and one page of its history sources, as of one moment.
pub(crate) struct RunHistory {
    pub(crate) detail: WorkflowRunDetail,
    pub(crate) sources: HistorySourceRows,
}

/// Reads the run `workflow_run_id` and one page of its history sources, after
/// `after`, in one snapshot. A run can end while a caller reads it: its row
/// and its events then both hold the end, or neither does.
///
/// Reads only. Each list holds at most `size + 1` rows. `Absent`: the run was
/// not found, or retention dropped it.
///
/// Errors: [`WorkflowReadError`] for a failed statement, a row outside its
/// check, or a value that `codec` cannot decode.
pub(crate) async fn read_run_history(
    pool: &CorePool,
    log: StatementLog,
    workflow_run_id: Uuid,
    after: Option<HistoryPosition>,
    size: usize,
    codec: Option<&dyn ValueCodec>,
) -> Result<WorkflowReadOutcome<RunHistory>, WorkflowReadError> {
    if !is_valid_workflow_uuid(workflow_run_id) {
        return Ok(WorkflowReadOutcome::Absent(
            WorkflowAbsenceReason::RunNotFound,
        ));
    }
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &HISTORY_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let run = match look_up_run_in(&mut tx, log, workflow_run_id, None, codec, deadline).await? {
        RunLookup::Found(run) => run,
        RunLookup::NotInLeaves(missing) => {
            roll_back(tx, deadline).await?;
            let reason = missing.reason(&mut conn, log, deadline).await?;
            return Ok(WorkflowReadOutcome::Absent(reason));
        }
    };
    let sources = read_sources_in(&mut tx, log, run.location(), after, size, deadline).await?;
    roll_back(tx, deadline).await?;
    match sources {
        Some(sources) => Ok(WorkflowReadOutcome::Found(RunHistory {
            detail: run.into_detail(codec)?,
            sources,
        })),
        None => {
            let gone = run.location();
            let id = (gone.workflow_run_id, gone.retention_class_id);
            let reason = absence_without_leaf_on(&mut conn, log, id, deadline).await?;
            Ok(WorkflowReadOutcome::Absent(reason.into()))
        }
    }
}

/// Reads one page of the history sources of the run at `location`, after
/// `after`, in one snapshot.
///
/// Reads only. Each list holds at most `size + 1` rows. `Absent`: the leaves
/// of the run are gone; the id range says why.
///
/// Errors: [`WorkflowReadError`] for a failed statement or a row outside its
/// check.
pub async fn read_history_sources(
    pool: &CorePool,
    log: StatementLog,
    location: WorkflowRunLocation,
    after: Option<HistoryPosition>,
    size: usize,
) -> Result<WorkflowReadOutcome<HistorySourceRows>, WorkflowReadError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &HISTORY_CHECKOUT, deadline).await?;
    let mut tx = conn
        .begin(IsolationLevel::RepeatableRead, deadline)
        .await
        .map_err(BrokerError::from)?;
    let sources = read_sources_in(&mut tx, log, location, after, size, deadline).await?;
    roll_back(tx, deadline).await?;
    Ok(match sources {
        Some(sources) => WorkflowReadOutcome::Found(sources),
        None => {
            let run = (location.workflow_run_id, location.retention_class_id);
            let reason = absence_without_leaf_on(&mut conn, log, run, deadline).await?;
            WorkflowReadOutcome::Absent(reason.into())
        }
    })
}

/// Reads one page of the history sources in the snapshot of `tx`. `None`: the
/// leaves of the run are gone.
async fn read_sources_in(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    location: WorkflowRunLocation,
    after: Option<HistoryPosition>,
    size: usize,
    deadline: WorkDeadline,
) -> Result<Option<HistorySourceRows>, WorkflowReadError> {
    let Some(leaves) = workflow_run_leaves_in(tx, log, location, deadline).await? else {
        return Ok(None);
    };
    let limit = i64::try_from(size.saturating_add(1)).unwrap_or(i64::MAX);
    let events = read_events(tx, log, &leaves, location, after, limit, deadline).await?;
    let signals = read_signals(tx, log, &leaves, location, after, limit, deadline).await?;
    let wake_ups = read_wake_ups(tx, log, &leaves, location, after, limit, deadline).await?;
    let (state_events, started_version) =
        read_state_events(tx, log, &leaves, location, deadline).await?;
    Ok(Some(HistorySourceRows {
        location,
        events,
        signals,
        wake_ups,
        state_events,
        started_version,
    }))
}

/// Runs `sql` with the run, the class, the limit and the keyset values using
/// fixed stack parameter arrays (no heap `Vec` or `Box<dyn SizedValue>`).
async fn run_keyset_query(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    label: &'static str,
    sql: &str,
    location: WorkflowRunLocation,
    limit: i64,
    keyset: &Keyset,
    deadline: WorkDeadline,
) -> Result<Vec<Row>, WorkflowReadError> {
    let types = keyset.parameter_types();
    match keyset {
        Keyset::Start => {
            let values: [&dyn perennial_core_db::db::SizedValue; 3] = [
                &location.workflow_run_id,
                &location.retention_class_id,
                &limit,
            ];
            query_unnamed_in(tx, log, label, sql, types, &values, deadline).await
        }
        Keyset::AfterTime(at) | Keyset::FromTime(at) => {
            let values: [&dyn perennial_core_db::db::SizedValue; 4] = [
                &location.workflow_run_id,
                &location.retention_class_id,
                &limit,
                at,
            ];
            query_unnamed_in(tx, log, label, sql, types, &values, deadline).await
        }
        Keyset::AfterRow(at, id) => {
            let values: [&dyn perennial_core_db::db::SizedValue; 5] = [
                &location.workflow_run_id,
                &location.retention_class_id,
                &limit,
                at,
                id,
            ];
            query_unnamed_in(tx, log, label, sql, types, &values, deadline).await
        }
    }
    .map_err(|failure| BrokerError::from(failure).into())
}

async fn read_events(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    after: Option<HistoryPosition>,
    limit: i64,
    deadline: WorkDeadline,
) -> Result<Vec<StoredEventRow>, WorkflowReadError> {
    const STMT: &str = "workflow_history_events";
    let Some(keyset) = Keyset::of(after, HistorySource::StoredEvent) else {
        return Ok(Vec::new());
    };
    let condition = keyset.clause(HistorySource::StoredEvent);
    let sql = format!(
        "SELECT e.seq, e.at, e.step_seq, e.kind, e.code, e.data, e.operator_reason \
         FROM perennial.{} e \
         WHERE e.workflow_run_id = $1 AND e.retention_class_id = $2{condition} \
         ORDER BY e.at, e.seq LIMIT $3",
        leaves.events
    );
    let rows = run_keyset_query(tx, log, STMT, &sql, location, limit, &keyset, deadline).await?;
    rows.iter()
        .map(|row| {
            let kind_raw: i16 = col(row, STMT, "kind")?;
            let kind = WorkflowEventKind::from_db_code(kind_raw)
                .ok_or_else(|| shape(STMT, format!("unknown workflow event kind {kind_raw}")))?;
            Ok(StoredEventRow {
                seq: col(row, STMT, "seq")?,
                at: col(row, STMT, "at")?,
                step_seq: col(row, STMT, "step_seq")?,
                kind,
                code: col(row, STMT, "code")?,
                data: col(row, STMT, "data")?,
                operator_reason: col(row, STMT, "operator_reason")?,
            })
        })
        .collect()
}

async fn read_signals(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    after: Option<HistoryPosition>,
    limit: i64,
    deadline: WorkDeadline,
) -> Result<Vec<SignalRow>, WorkflowReadError> {
    const STMT: &str = "workflow_history_signals";
    let Some(keyset) = Keyset::of(after, HistorySource::Signal) else {
        return Ok(Vec::new());
    };
    let condition = keyset.clause(HistorySource::Signal);
    let sql = format!(
        "SELECT s.signal_seq, s.arrived_at, n.name, s.accept_answer, s.payload \
         FROM perennial.{} s \
         JOIN perennial.perennial_signal_names n ON n.signal_name_id = s.signal_name_id \
         WHERE s.workflow_run_id = $1 AND s.retention_class_id = $2{condition} \
         ORDER BY s.arrived_at, s.signal_seq LIMIT $3",
        leaves.signals
    );
    let rows = run_keyset_query(tx, log, STMT, &sql, location, limit, &keyset, deadline).await?;
    rows.iter()
        .map(|row| {
            Ok(SignalRow {
                signal_seq: col(row, STMT, "signal_seq")?,
                arrived_at: col(row, STMT, "arrived_at")?,
                name: col(row, STMT, "name")?,
                accept_answer: col(row, STMT, "accept_answer")?,
                payload: col(row, STMT, "payload")?,
            })
        })
        .collect()
}

async fn read_wake_ups(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    after: Option<HistoryPosition>,
    limit: i64,
    deadline: WorkDeadline,
) -> Result<Vec<WakeUpRow>, WorkflowReadError> {
    const STMT: &str = "workflow_history_wake_ups";
    let Some(keyset) = Keyset::of(after, HistorySource::WakeUp) else {
        return Ok(Vec::new());
    };
    let condition = keyset.clause(HistorySource::WakeUp);
    let sql = format!(
        "SELECT w.wake_up_generation, w.span_id, w.began_at, w.ended_at, w.worker_id, w.steps_recorded, \
                w.ended_how, w.exit_kind, w.exit_value \
         FROM perennial.{} w \
         WHERE w.workflow_run_id = $1 AND w.retention_class_id = $2{condition} \
         ORDER BY w.ended_at, w.wake_up_generation LIMIT $3",
        leaves.wake_ups
    );
    let rows = run_keyset_query(tx, log, STMT, &sql, location, limit, &keyset, deadline).await?;
    rows.iter().map(|row| wake_up_row(row, STMT)).collect()
}

/// The wake-up of a row of `statement`, which selects the columns of
/// [`WakeUpRow`] by their names.
pub(crate) fn wake_up_row(
    row: &Row,
    statement: &'static str,
) -> Result<WakeUpRow, WorkflowReadError> {
    let how_raw: i16 = col(row, statement, "ended_how")?;
    let ended_how = WakeUpEndCode::from_db_code(how_raw)
        .ok_or_else(|| shape(statement, format!("unknown ended_how {how_raw}")))?;
    let kind_raw: Option<i16> = col(row, statement, "exit_kind")?;
    let exit_kind = kind_raw
        .map(|code| {
            ChildProcessExitKind::from_db_code(code)
                .ok_or_else(|| shape(statement, format!("unknown exit_kind {code}")))
        })
        .transpose()?;
    Ok(WakeUpRow {
        span_id: col(row, statement, "span_id")?,
        generation: col(row, statement, "wake_up_generation")?,
        began_at: col(row, statement, "began_at")?,
        ended_at: col(row, statement, "ended_at")?,
        worker_id: col(row, statement, "worker_id")?,
        steps_recorded: col(row, statement, "steps_recorded")?,
        ended_how,
        exit_kind,
        exit_value: col(row, statement, "exit_value")?,
    })
}

/// The version that the version move `row` replaced.
fn replaced_version(
    row: &Row,
    statement: &'static str,
) -> Result<StartedVersion, WorkflowReadError> {
    let version: Option<i16> = col(row, statement, "replaced_version")?;
    version
        .map(StartedVersion::ReplacedByFirstMove)
        .ok_or_else(|| {
            let reason = "a version move replaced no registered version";
            shape(statement, reason.to_owned())
        })
}

/// Reads the events that change what the run is, over the whole run: every
/// state change and quarantine, in seq order, and the version that its first
/// version move replaced. The data of a move starts with the id of that
/// version (four bytes, most significant first).
async fn read_state_events(
    tx: &mut perennial_core_db::db::Transaction<'_>,
    log: StatementLog,
    leaves: &WorkflowRunLeaves,
    location: WorkflowRunLocation,
    deadline: WorkDeadline,
) -> Result<(Vec<StateEventRow>, StartedVersion), WorkflowReadError> {
    const STMT: &str = "workflow_history_state_events";
    let sql = format!(
        "SELECT e.seq, e.kind, e.code, replaced.version AS replaced_version \
         FROM perennial.{} e \
         LEFT JOIN perennial.perennial_workflow_versions replaced \
           ON e.kind = 9 AND replaced.workflow_version_id = \
              ('x' || encode(substr(e.data, 1, 4), 'hex'))::bit(32)::integer \
         WHERE e.workflow_run_id = $1 AND e.retention_class_id = $2 AND e.kind IN (1, 2, 9) \
         ORDER BY e.seq",
        leaves.events
    );
    let rows = query_unnamed_in(
        tx,
        log,
        STMT,
        &sql,
        &[ParameterType::Uuid, ParameterType::Int2],
        &[&location.workflow_run_id, &location.retention_class_id],
        deadline,
    )
    .await
    .map_err(BrokerError::from)?;
    let mut state_events = Vec::with_capacity(rows.len());
    let mut started_version = StartedVersion::InTheRunRow;
    for row in &rows {
        let kind_raw: i16 = col(row, STMT, "kind")?;
        let kind = WorkflowEventKind::from_db_code(kind_raw)
            .ok_or_else(|| shape(STMT, format!("unknown workflow event kind {kind_raw}")))?;
        if kind == WorkflowEventKind::VersionMoved {
            if started_version == StartedVersion::InTheRunRow {
                started_version = replaced_version(row, STMT)?;
            }
            continue;
        }
        let code: Option<i16> = col(row, STMT, "code")?;
        state_events.push(StateEventRow {
            seq: col(row, STMT, "seq")?,
            kind,
            code: code.ok_or_else(|| shape(STMT, "a state event has no code".to_owned()))?,
        });
    }
    Ok((state_events, started_version))
}

#[cfg(test)]
mod keyset_perf_tests {
    use super::*;
    use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

    #[test]
    fn workflow_history_keyset_clause_and_types_make_zero_heap_allocs() {
        let now = Utc::now();
        let keysets = [
            Keyset::Start,
            Keyset::AfterTime(now),
            Keyset::FromTime(now),
            Keyset::AfterRow(now, 42),
        ];
        let sources = [
            HistorySource::StoredEvent,
            HistorySource::Signal,
            HistorySource::WakeUp,
        ];
        let before = alloc_count_of_this_thread();
        for keyset in &keysets {
            let types = keyset.parameter_types();
            assert!((3..=5).contains(&types.len()));
            for source in sources {
                let clause = keyset.clause(source);
                if matches!(keyset, Keyset::Start) {
                    assert!(clause.is_empty());
                } else {
                    assert!(clause.starts_with(" AND "));
                }
            }
        }
        let allocs = alloc_count_of_this_thread() - before;
        assert_eq!(
            allocs, 0,
            "keyset clause + parameter_types must make 0 heap allocs, got {allocs}"
        );
    }
}
