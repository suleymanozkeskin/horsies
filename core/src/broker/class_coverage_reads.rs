//! Database reads for fleet execution-class coverage, execution-class reports,
//! and retention-class partition-range coverage (`horsies_partition_ranges`).
//!
//! Each read executes as a single autocommit statement on [`CorePool`] so every
//! part observes one consistent database snapshot and one `horsies_now()`.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use uuid::Uuid;

use crate::broker::class_coverage::{
    class_coverage, class_report, live_worker_from_seats, refused, ClassReadRefused,
    ExecutionClassCoverage, ExecutionClassReport, LiveWorker, PartitionRangeCoverage,
    PartitionRangeEntry, PartitionRangeState, RetentionClassRangeCoverage, StreamHead,
};
use crate::broker::core_rows::{column, one_row, query_on, ReadUnit, RowDecodeError, StatementLog};
use crate::broker::error::BrokerError;
use crate::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS;
use crate::core::task::Execution;
use crate::db::{CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement};

/// Maximum snapshot rows scanned within the live window before refusing.
pub const LIVE_SNAPSHOT_ROW_LIMIT: usize = 20_000;

/// Maximum distinct `(queue, execution)` streams with waiting rows before refusing.
pub const PENDING_STREAM_LIMIT: usize = 3_000;

/// Maximum `(queue, execution, priority)` head groups before refusing.
pub const PENDING_HEAD_LIMIT: usize = 10_000;

const LIVE_WINDOW_SECONDS: f64 = WORKER_STATE_LIVE_WINDOW_SECONDS as f64;
const LIVE_SNAPSHOT_READ_LIMIT: i64 = LIVE_SNAPSHOT_ROW_LIMIT as i64 + 1;
const PENDING_STREAM_READ_LIMIT: i64 = PENDING_STREAM_LIMIT as i64 + 1;
const PENDING_HEAD_READ_LIMIT: i64 = PENDING_HEAD_LIMIT as i64 + 1;

static CLASS_COVERAGE_STMT: TypedStatement = TypedStatement::new(
    "class_coverage_read",
    "WITH recent AS ( \
         SELECT \
             s.worker_id, \
             s.snapshot_at, \
             s.seats_isolated, \
             s.seats_shared_async, \
             s.seats_shared_thread, \
             s.seats_down, \
             s.queue_ids \
         FROM horsies.horsies_worker_states s \
         JOIN horsies.horsies_workers w \
           ON w.worker_id = s.worker_id \
          AND w.dead_at IS NULL \
         WHERE s.snapshot_at >= horsies.horsies_now() - make_interval(secs => $1::double precision) \
         ORDER BY s.snapshot_at DESC \
         LIMIT $2 \
     ), \
     live AS ( \
         SELECT DISTINCT ON (r.worker_id) \
             r.worker_id, \
             r.snapshot_at, \
             r.seats_isolated, \
             r.seats_shared_async, \
             r.seats_shared_thread, \
             r.seats_down, \
             coalesce( \
                 (SELECT array_agg(q.name ORDER BY q.name) \
                  FROM horsies.horsies_queues q \
                  WHERE q.queue_id = ANY(r.queue_ids)), \
                 '{}'::text[] \
             ) AS queues \
         FROM recent r \
         ORDER BY r.worker_id, r.snapshot_at DESC \
     ), \
     streams AS ( \
         SELECT DISTINCT q.name AS queue_name, r.execution_mode \
         FROM horsies.horsies_attempt_queue e \
         JOIN horsies.horsies_claim_routes r ON r.route_id = e.route_id \
         JOIN horsies.horsies_queues q ON q.queue_id = r.queue_id \
         WHERE e.claimed_at IS NULL \
           AND e.parked_at IS NULL \
         ORDER BY q.name, r.execution_mode \
         LIMIT $3 \
     ) \
     SELECT \
         horsies.horsies_now() AS checked_at, \
         (SELECT count(*) FROM recent) AS recent_rows, \
         (SELECT coalesce(jsonb_agg(jsonb_build_object( \
             'worker_id', l.worker_id, \
             'snapshot_at', l.snapshot_at, \
             'queues', to_jsonb(l.queues), \
             'seats_isolated', l.seats_isolated, \
             'seats_shared_async', l.seats_shared_async, \
             'seats_shared_thread', l.seats_shared_thread, \
             'seats_down', l.seats_down \
         )), '[]'::jsonb)::text FROM live l) AS live, \
         (SELECT coalesce(jsonb_agg(jsonb_build_object( \
             'queue_name', s.queue_name, \
             'execution_mode', s.execution_mode \
         )), '[]'::jsonb)::text FROM streams s) AS streams",
    &[
        ParameterType::Float8,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static CLASS_REPORT_STMT: TypedStatement = TypedStatement::new(
    "class_report_read",
    "WITH recent AS ( \
         SELECT \
             s.worker_id, \
             s.snapshot_at, \
             s.seats_isolated, \
             s.seats_shared_async, \
             s.seats_shared_thread, \
             s.seats_down, \
             s.queue_ids \
         FROM horsies.horsies_worker_states s \
         JOIN horsies.horsies_workers w \
           ON w.worker_id = s.worker_id \
          AND w.dead_at IS NULL \
         WHERE s.snapshot_at >= horsies.horsies_now() - make_interval(secs => $1::double precision) \
         ORDER BY s.snapshot_at DESC \
         LIMIT $2 \
     ), \
     live AS ( \
         SELECT DISTINCT ON (r.worker_id) \
             r.worker_id, \
             r.snapshot_at, \
             r.seats_isolated, \
             r.seats_shared_async, \
             r.seats_shared_thread, \
             r.seats_down, \
             coalesce( \
                 (SELECT array_agg(q.name ORDER BY q.name) \
                  FROM horsies.horsies_queues q \
                  WHERE q.queue_id = ANY(r.queue_ids)), \
                 '{}'::text[] \
             ) AS queues \
         FROM recent r \
         ORDER BY r.worker_id, r.snapshot_at DESC \
     ), \
     heads AS ( \
         SELECT \
             q.name AS queue_name, \
             r.execution_mode, \
             e.priority, \
             min(e.due_at) AS min_due_at \
         FROM horsies.horsies_attempt_queue e \
         JOIN horsies.horsies_claim_routes r ON r.route_id = e.route_id \
         JOIN horsies.horsies_queues q ON q.queue_id = r.queue_id \
         WHERE e.claimed_at IS NULL \
           AND e.parked_at IS NULL \
         GROUP BY q.name, r.execution_mode, e.priority \
         ORDER BY q.name, r.execution_mode, e.priority \
         LIMIT $3 \
     ), \
     in_flight AS ( \
         SELECT \
             e.worker_id, \
             r.execution_mode, \
             count(*)::bigint AS held \
         FROM horsies.horsies_attempt_queue e \
         JOIN horsies.horsies_claim_routes r ON r.route_id = e.route_id \
         WHERE e.worker_id IS NOT NULL \
           AND e.state IN (2, 3, 5) \
           AND (e.state IN (3, 5) OR e.lease_until > horsies.horsies_now()) \
         GROUP BY e.worker_id, r.execution_mode \
     ) \
     SELECT \
         horsies.horsies_now() AS checked_at, \
         (SELECT count(*) FROM recent) AS recent_rows, \
         (SELECT coalesce(jsonb_agg(jsonb_build_object( \
             'worker_id', l.worker_id, \
             'snapshot_at', l.snapshot_at, \
             'queues', to_jsonb(l.queues), \
             'seats_isolated', l.seats_isolated, \
             'seats_shared_async', l.seats_shared_async, \
             'seats_shared_thread', l.seats_shared_thread, \
             'seats_down', l.seats_down \
         )), '[]'::jsonb)::text FROM live l) AS live, \
         (SELECT coalesce(jsonb_agg(jsonb_build_object( \
             'queue_name', h.queue_name, \
             'execution_mode', h.execution_mode, \
             'due_at', h.min_due_at \
         )), '[]'::jsonb)::text FROM heads h) AS heads, \
         (SELECT coalesce(jsonb_agg(jsonb_build_object( \
             'worker_id', f.worker_id, \
             'execution_mode', f.execution_mode, \
             'held', f.held \
         )), '[]'::jsonb)::text FROM in_flight f) AS in_flight",
    &[
        ParameterType::Float8,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
);

static PARTITION_RANGE_COVERAGE_STMT: TypedStatement = TypedStatement::new(
    "class_coverage_partition_ranges",
    "SELECT \
         horsies.horsies_now() AS checked_at, \
         c.retention_class_id, \
         c.family, \
         c.kind, \
         c.period_days, \
         c.leaf_days, \
         r.range_id, \
         r.lower_id, \
         r.upper_id, \
         r.state, \
         r.closed_at, \
         r.purged_at, \
         r.dropped_at \
     FROM horsies.horsies_retention_classes c \
     LEFT JOIN horsies.horsies_partition_ranges r \
       ON r.retention_class_id = c.retention_class_id \
     ORDER BY c.retention_class_id, r.lower_id NULLS FIRST",
    &[],
);

#[derive(Debug, Deserialize)]
struct StoredLiveWorker {
    worker_id: i32,
    snapshot_at: DateTime<Utc>,
    queues: Vec<String>,
    seats_isolated: i32,
    seats_shared_async: i32,
    seats_shared_thread: i32,
    seats_down: i32,
}

#[derive(Debug, Deserialize)]
struct StoredStream {
    queue_name: String,
    execution_mode: i16,
}

#[derive(Debug, Deserialize)]
struct StoredHead {
    queue_name: String,
    execution_mode: i16,
    due_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
struct StoredInFlight {
    worker_id: i32,
    execution_mode: i16,
    held: i64,
}

fn execution_from_mode(mode: i16) -> Result<Execution, ClassReadRefused> {
    match mode {
        1 => Ok(Execution::Isolated),
        2 => Ok(Execution::SharedAsync),
        3 => Ok(Execution::SharedThread),
        other => Err(refused(format!("unknown execution_mode code {other}"))),
    }
}

fn decode_json_part<T: DeserializeOwned>(
    statement: &'static str,
    part: &'static str,
    raw: &str,
) -> Result<Vec<T>, BrokerError> {
    serde_json::from_str(raw).map_err(|err| {
        BrokerError::RowDecode(RowDecodeError::Shape {
            statement,
            reason: format!("cannot decode `{part}` JSON array: {err}"),
        })
    })
}

fn build_live_workers(stored: Vec<StoredLiveWorker>) -> Result<Vec<LiveWorker>, ClassReadRefused> {
    let mut out = Vec::with_capacity(stored.len());
    for row in stored {
        let isolated = u64::try_from(row.seats_isolated).map_err(|_| {
            refused(format!(
                "worker {} has negative seats_isolated {}",
                row.worker_id, row.seats_isolated
            ))
        })?;
        let shared_async = u64::try_from(row.seats_shared_async).map_err(|_| {
            refused(format!(
                "worker {} has negative seats_shared_async {}",
                row.worker_id, row.seats_shared_async
            ))
        })?;
        let shared_thread = u64::try_from(row.seats_shared_thread).map_err(|_| {
            refused(format!(
                "worker {} has negative seats_shared_thread {}",
                row.worker_id, row.seats_shared_thread
            ))
        })?;
        let down = u64::try_from(row.seats_down).map_err(|_| {
            refused(format!(
                "worker {} has negative seats_down {}",
                row.worker_id, row.seats_down
            ))
        })?;
        out.push(live_worker_from_seats(
            row.worker_id.to_string(),
            row.snapshot_at,
            row.queues,
            isolated,
            shared_async,
            shared_thread,
            down,
        ));
    }
    Ok(out)
}

async fn checkout_for_unit(
    pool: &CorePool,
    stmt: &TypedStatement,
    unit: ReadUnit,
) -> Result<(crate::db::PooledConnection, crate::db::WorkDeadline), BrokerError> {
    let deadline = unit.deadline(pool);
    let conn = pool
        .checkout_before(unit.checkout_class(), deadline)
        .await
        .map_err(|cause| {
            BrokerError::Statement(StatementFailure::NotSent {
                statement: stmt.name(),
                cause: NotSentCause::Checkout(cause),
            })
        })?;
    Ok((conn, deadline))
}

/// Reads the fleet execution-class coverage check in one autocommit statement.
pub(crate) async fn read_class_coverage(
    pool: &CorePool,
    log: StatementLog,
    unit: ReadUnit,
) -> Result<ExecutionClassCoverage, BrokerError> {
    let (mut conn, deadline) = checkout_for_unit(pool, &CLASS_COVERAGE_STMT, unit).await?;
    let bound = CLASS_COVERAGE_STMT
        .bind()
        .value(&LIVE_WINDOW_SECONDS)
        .value(&LIVE_SNAPSHOT_READ_LIMIT)
        .value(&PENDING_STREAM_READ_LIMIT)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let row = one_row(rows, &CLASS_COVERAGE_STMT)?;

    let checked_at: DateTime<Utc> = column(&row, &CLASS_COVERAGE_STMT, "checked_at")?;
    let recent_rows: i64 = column(&row, &CLASS_COVERAGE_STMT, "recent_rows")?;
    if recent_rows > LIVE_SNAPSHOT_ROW_LIMIT as i64 {
        return Err(BrokerError::HistoryReadContract(
            refused(format!(
                "live worker snapshot rows reached the bound of {LIVE_SNAPSHOT_ROW_LIMIT}"
            ))
            .reason,
        ));
    }

    let raw_live: String = column(&row, &CLASS_COVERAGE_STMT, "live")?;
    let raw_streams: String = column(&row, &CLASS_COVERAGE_STMT, "streams")?;

    let stored_live: Vec<StoredLiveWorker> =
        decode_json_part(CLASS_COVERAGE_STMT.name(), "live", &raw_live)?;
    let stored_streams: Vec<StoredStream> =
        decode_json_part(CLASS_COVERAGE_STMT.name(), "streams", &raw_streams)?;

    if stored_streams.len() > PENDING_STREAM_LIMIT {
        return Err(BrokerError::HistoryReadContract(
            refused(format!(
                "pending streams reached the bound of {PENDING_STREAM_LIMIT}"
            ))
            .reason,
        ));
    }

    let workers = build_live_workers(stored_live)
        .map_err(|err| BrokerError::HistoryReadContract(err.reason))?;
    let streams = stored_streams
        .into_iter()
        .map(|s| Ok((s.queue_name, execution_from_mode(s.execution_mode)?)))
        .collect::<Result<Vec<_>, ClassReadRefused>>()
        .map_err(|err| BrokerError::HistoryReadContract(err.reason))?;

    class_coverage(checked_at, &workers, streams)
        .map_err(|err| BrokerError::HistoryReadContract(err.reason))
}

/// Reads the detailed fleet execution-class report (pending stream waits and
/// per-worker seat load) in one autocommit statement.
pub(crate) async fn read_class_report(
    pool: &CorePool,
    log: StatementLog,
    unit: ReadUnit,
) -> Result<ExecutionClassReport, BrokerError> {
    let (mut conn, deadline) = checkout_for_unit(pool, &CLASS_REPORT_STMT, unit).await?;
    let bound = CLASS_REPORT_STMT
        .bind()
        .value(&LIVE_WINDOW_SECONDS)
        .value(&LIVE_SNAPSHOT_READ_LIMIT)
        .value(&PENDING_HEAD_READ_LIMIT)
        .finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;
    let row = one_row(rows, &CLASS_REPORT_STMT)?;

    let checked_at: DateTime<Utc> = column(&row, &CLASS_REPORT_STMT, "checked_at")?;
    let recent_rows: i64 = column(&row, &CLASS_REPORT_STMT, "recent_rows")?;
    if recent_rows > LIVE_SNAPSHOT_ROW_LIMIT as i64 {
        return Err(BrokerError::HistoryReadContract(
            refused(format!(
                "live worker snapshot rows reached the bound of {LIVE_SNAPSHOT_ROW_LIMIT}"
            ))
            .reason,
        ));
    }

    let raw_live: String = column(&row, &CLASS_REPORT_STMT, "live")?;
    let raw_heads: String = column(&row, &CLASS_REPORT_STMT, "heads")?;
    let raw_in_flight: String = column(&row, &CLASS_REPORT_STMT, "in_flight")?;

    let stored_live: Vec<StoredLiveWorker> =
        decode_json_part(CLASS_REPORT_STMT.name(), "live", &raw_live)?;
    let stored_heads: Vec<StoredHead> =
        decode_json_part(CLASS_REPORT_STMT.name(), "heads", &raw_heads)?;
    let stored_in_flight: Vec<StoredInFlight> =
        decode_json_part(CLASS_REPORT_STMT.name(), "in_flight", &raw_in_flight)?;

    if stored_heads.len() > PENDING_HEAD_LIMIT {
        return Err(BrokerError::HistoryReadContract(
            refused(format!(
                "pending stream heads reached the bound of {PENDING_HEAD_LIMIT}"
            ))
            .reason,
        ));
    }

    let workers = build_live_workers(stored_live)
        .map_err(|err| BrokerError::HistoryReadContract(err.reason))?;
    let heads = stored_heads
        .into_iter()
        .map(|h| {
            Ok(StreamHead {
                queue_name: h.queue_name,
                execution: execution_from_mode(h.execution_mode)?,
                due_at: h.due_at,
            })
        })
        .collect::<Result<Vec<_>, ClassReadRefused>>()
        .map_err(|err| BrokerError::HistoryReadContract(err.reason))?;

    let mut in_flight: BTreeMap<(String, Execution), u64> = BTreeMap::new();
    for item in stored_in_flight {
        let execution = execution_from_mode(item.execution_mode)
            .map_err(|err| BrokerError::HistoryReadContract(err.reason))?;
        let held = u64::try_from(item.held).map_err(|_| {
            BrokerError::HistoryReadContract(format!(
                "worker {} has negative in_flight count {}",
                item.worker_id, item.held
            ))
        })?;
        in_flight.insert((item.worker_id.to_string(), execution), held);
    }

    class_report(checked_at, &workers, heads, &in_flight)
        .map_err(|err| BrokerError::HistoryReadContract(err.reason))
}

/// Reads partition-range coverage across every registered retention class
/// (`horsies_retention_classes` joined with `horsies_partition_ranges`).
pub(crate) async fn read_partition_range_coverage(
    pool: &CorePool,
    log: StatementLog,
    unit: ReadUnit,
) -> Result<PartitionRangeCoverage, BrokerError> {
    let (mut conn, deadline) =
        checkout_for_unit(pool, &PARTITION_RANGE_COVERAGE_STMT, unit).await?;
    let bound = PARTITION_RANGE_COVERAGE_STMT.bind().finish();
    let rows = query_on(&mut conn, log, &bound, deadline).await?;

    let mut checked_at: Option<DateTime<Utc>> = None;
    let mut by_class: BTreeMap<i16, RetentionClassRangeCoverage> = BTreeMap::new();

    for row in &rows {
        let ts: DateTime<Utc> = column(row, &PARTITION_RANGE_COVERAGE_STMT, "checked_at")?;
        if checked_at.is_none() {
            checked_at = Some(ts);
        }
        let retention_class_id: i16 =
            column(row, &PARTITION_RANGE_COVERAGE_STMT, "retention_class_id")?;
        let family: i16 = column(row, &PARTITION_RANGE_COVERAGE_STMT, "family")?;
        let kind: i16 = column(row, &PARTITION_RANGE_COVERAGE_STMT, "kind")?;
        let period_days: Option<i16> = column(row, &PARTITION_RANGE_COVERAGE_STMT, "period_days")?;
        let leaf_days: Option<i16> = column(row, &PARTITION_RANGE_COVERAGE_STMT, "leaf_days")?;

        let entry =
            by_class
                .entry(retention_class_id)
                .or_insert_with(|| RetentionClassRangeCoverage {
                    retention_class_id,
                    family,
                    kind,
                    period_days,
                    leaf_days,
                    open_ranges: 0,
                    closed_ranges: 0,
                    detaching_ranges: 0,
                    dropped_ranges: 0,
                    pinned_ranges: 0,
                    ranges: Vec::new(),
                });

        let range_id: Option<i32> = column(row, &PARTITION_RANGE_COVERAGE_STMT, "range_id")?;
        if let Some(range_id) = range_id {
            let lower_id: Uuid = column(row, &PARTITION_RANGE_COVERAGE_STMT, "lower_id")?;
            let upper_id: Uuid = column(row, &PARTITION_RANGE_COVERAGE_STMT, "upper_id")?;
            let state_code: i16 = column(row, &PARTITION_RANGE_COVERAGE_STMT, "state")?;
            let state = PartitionRangeState::from_db_code(state_code).ok_or_else(|| {
                RowDecodeError::Shape {
                    statement: PARTITION_RANGE_COVERAGE_STMT.name(),
                    reason: format!("unknown horsies_partition_ranges.state {state_code}"),
                }
            })?;
            let closed_at: Option<DateTime<Utc>> =
                column(row, &PARTITION_RANGE_COVERAGE_STMT, "closed_at")?;
            let purged_at: Option<DateTime<Utc>> =
                column(row, &PARTITION_RANGE_COVERAGE_STMT, "purged_at")?;
            let dropped_at: Option<DateTime<Utc>> =
                column(row, &PARTITION_RANGE_COVERAGE_STMT, "dropped_at")?;

            match state {
                PartitionRangeState::Open => entry.open_ranges += 1,
                PartitionRangeState::Closed => entry.closed_ranges += 1,
                PartitionRangeState::Detaching => entry.detaching_ranges += 1,
                PartitionRangeState::Dropped => entry.dropped_ranges += 1,
                PartitionRangeState::Pinned => entry.pinned_ranges += 1,
            }

            entry.ranges.push(PartitionRangeEntry {
                range_id,
                lower_id,
                upper_id,
                state,
                closed_at,
                purged_at,
                dropped_at,
            });
        }
    }

    Ok(PartitionRangeCoverage {
        checked_at: checked_at.unwrap_or_else(Utc::now),
        classes: by_class.into_values().collect(),
    })
}
