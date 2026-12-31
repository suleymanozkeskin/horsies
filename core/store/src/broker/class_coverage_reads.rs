//! The database read of the fleet execution-class coverage: which pending
//! `(queue, execution)` streams the live workers serve.
//!
//! The read executes as a single autocommit statement on [`CorePool`], so it
//! observes one consistent database snapshot and one `perennial_now()`. Its
//! stream part probes the claim index of the attempts or of the wake-ups once
//! for each priority of a route, as a claim does, so its cost follows the number
//! of routes and not the number of waiting entries.

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::broker::class_coverage::{
    class_coverage, ExecutionClassBudgets, ExecutionClassCoverage, LiveWorker,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{column, one_row, read_on, ReadUnit, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, NotSentCause, ParameterType, StatementFailure, TypedStatement,
};
use perennial_core_model::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS;
use perennial_core_model::core::task::ExecutionMode;

/// Maximum snapshot rows scanned within the live window before refusing.
pub const LIVE_SNAPSHOT_ROW_LIMIT: usize = 20_000;

/// Maximum distinct `(queue, execution)` streams with waiting rows before refusing.
pub const PENDING_STREAM_LIMIT: usize = 3_000;

const LIVE_WINDOW_SECONDS: f64 = WORKER_STATE_LIVE_WINDOW_SECONDS as f64;
const LIVE_SNAPSHOT_READ_LIMIT: i64 = LIVE_SNAPSHOT_ROW_LIMIT as i64 + 1;
const PENDING_STREAM_READ_LIMIT: i64 = PENDING_STREAM_LIMIT as i64 + 1;

pub(crate) static CLASS_COVERAGE_STMT: TypedStatement = TypedStatement::new(
    "class_coverage_read",
    "WITH recent AS ( \
         SELECT \
             s.worker_id, \
             s.snapshot_at, \
             s.seats_isolated, \
             s.seats_shared_async, \
             s.seats_shared_thread, \
             s.seats_down, \
             s.queue_ids, \
             s.child_modes, \
             s.child_states \
         FROM perennial.perennial_worker_states s \
         JOIN perennial.perennial_workers w \
           ON w.worker_id = s.worker_id \
          AND w.dead_at IS NULL \
          AND w.stopped_at IS NULL \
          AND w.drain_requested_at IS NULL \
         WHERE s.snapshot_at >= perennial.perennial_now() - make_interval(secs => $1::double precision) \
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
                 (SELECT pg_catalog.array_agg(DISTINCT c.mode) \
                  FROM unnest(r.child_modes, r.child_states) AS c(mode, state) \
                  WHERE c.state = 1), \
                 '{}'::smallint[] \
             ) AS serving_modes, \
             coalesce( \
                 (SELECT pg_catalog.array_agg(q.name ORDER BY q.name) \
                  FROM perennial.perennial_queues q \
                  WHERE q.queue_id = ANY(r.queue_ids)), \
                 '{}'::text[] \
             ) AS queues \
         FROM recent r \
         ORDER BY r.worker_id, r.snapshot_at DESC \
     ), \
     waiting AS ( \
         SELECT r.queue_id, r.execution_mode \
         FROM perennial.perennial_claim_routes r \
         WHERE r.kind = 1 \
           AND EXISTS ( \
               SELECT 1 FROM perennial.perennial_route_priorities p \
               CROSS JOIN LATERAL ( \
                   SELECT 1 FROM perennial.perennial_attempt_queue e \
                   WHERE e.route_id = p.route_id \
                     AND e.priority = p.priority \
                     AND e.claimed_at IS NULL \
                     AND e.parked_at IS NULL \
                     AND e.due_at <= perennial.perennial_now() \
                   LIMIT 1) due \
               WHERE p.route_id = r.route_id) \
         UNION \
         SELECT r.queue_id, r.execution_mode \
         FROM perennial.perennial_claim_routes r \
         WHERE r.kind = 2 \
           AND EXISTS ( \
               SELECT 1 FROM perennial.perennial_route_priorities p \
               CROSS JOIN LATERAL ( \
                   SELECT 1 FROM perennial.perennial_wake_up_queue e \
                   WHERE e.route_id = p.route_id \
                     AND e.priority = p.priority \
                     AND e.claimed_at IS NULL \
                     AND e.parked_at IS NULL \
                     AND e.due_at <= perennial.perennial_now() \
                   LIMIT 1) due \
               WHERE p.route_id = r.route_id) \
     ), \
     streams AS ( \
         SELECT q.name AS queue_name, w.execution_mode \
         FROM waiting w \
         JOIN perennial.perennial_queues q ON q.queue_id = w.queue_id \
         ORDER BY q.name, w.execution_mode \
         LIMIT $3 \
     ) \
     SELECT \
         perennial.perennial_now() AS checked_at, \
         (SELECT count(*) FROM recent) AS recent_rows, \
         (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object( \
             'worker_id', l.worker_id, \
             'snapshot_at', l.snapshot_at, \
             'queues', pg_catalog.to_jsonb(l.queues), \
             'seats_isolated', l.seats_isolated, \
             'seats_shared_async', l.seats_shared_async, \
             'seats_shared_thread', l.seats_shared_thread, \
             'seats_down', l.seats_down, \
             'serving_modes', pg_catalog.to_jsonb(l.serving_modes) \
         )), '[]'::jsonb)::text FROM live l) AS live, \
         (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object( \
             'queue_name', s.queue_name, \
             'execution_mode', s.execution_mode \
         )), '[]'::jsonb)::text FROM streams s) AS streams",
    &[
        ParameterType::Float8,
        ParameterType::Int8,
        ParameterType::Int8,
    ],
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
    /// The execution modes of the child processes that serve.
    serving_modes: Vec<i16>,
}

#[derive(Debug, Deserialize)]
struct StoredStream {
    queue_name: String,
    execution_mode: i16,
}

/// The execution mode of the stored code `mode` of `subject`. Pure.
///
/// Errors: the code is outside its CHECK.
fn execution_from_mode(subject: &str, mode: i16) -> Result<ExecutionMode, ContractBreach> {
    match mode {
        1 => Ok(ExecutionMode::Isolated),
        2 => Ok(ExecutionMode::SharedAsync),
        3 => Ok(ExecutionMode::SharedThread),
        other => Err(ContractBreach::outside_its_set(
            subject,
            "execution mode",
            other,
        )),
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

/// The live workers of the read, each with its seat budgets. Pure.
///
/// Errors: a count of seats or an execution mode outside its CHECK.
fn build_live_workers(stored: Vec<StoredLiveWorker>) -> Result<Vec<LiveWorker>, ContractBreach> {
    let mut out = Vec::with_capacity(stored.len());
    for row in stored {
        let worker = format!("worker {}", row.worker_id);
        let seats = |column: &'static str, stored: i32| {
            u64::try_from(stored)
                .map_err(|_| ContractBreach::outside_its_set(&worker, column, stored))
        };
        let isolated = seats("seats_isolated", row.seats_isolated)?;
        let shared_async = seats("seats_shared_async", row.seats_shared_async)?;
        let shared_thread = seats("seats_shared_thread", row.seats_shared_thread)?;
        let down = seats("seats_down", row.seats_down)?;
        let serving = row
            .serving_modes
            .into_iter()
            .map(|mode| execution_from_mode(&worker, mode))
            .collect::<Result<Vec<_>, _>>()?;
        out.push(LiveWorker {
            worker_id: row.worker_id.to_string(),
            snapshot_at: row.snapshot_at,
            queues: row.queues.into_iter().collect(),
            budgets: ExecutionClassBudgets::from_seat_counts(
                isolated,
                shared_async,
                shared_thread,
                down,
                &serving,
            ),
        });
    }
    Ok(out)
}

async fn checkout_for_unit(
    pool: &CorePool,
    stmt: &TypedStatement,
    unit: ReadUnit,
) -> Result<
    (
        perennial_core_db::db::PooledConnection,
        perennial_core_db::db::WorkDeadline,
    ),
    BrokerError,
> {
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
pub async fn read_class_coverage(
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
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let row = one_row(rows, &CLASS_COVERAGE_STMT)?;

    let checked_at: DateTime<Utc> = column(&row, &CLASS_COVERAGE_STMT, "checked_at")?;
    let recent_rows: i64 = column(&row, &CLASS_COVERAGE_STMT, "recent_rows")?;
    if recent_rows > LIVE_SNAPSHOT_ROW_LIMIT as i64 {
        return Err(ContractBreach::impossible(
            "the read of the class coverage",
            format!(
                "the snapshots of the live workers reached the bound of {LIVE_SNAPSHOT_ROW_LIMIT}"
            ),
        )
        .into());
    }

    let raw_live: String = column(&row, &CLASS_COVERAGE_STMT, "live")?;
    let raw_streams: String = column(&row, &CLASS_COVERAGE_STMT, "streams")?;

    let stored_live: Vec<StoredLiveWorker> =
        decode_json_part(CLASS_COVERAGE_STMT.name(), "live", &raw_live)?;
    let stored_streams: Vec<StoredStream> =
        decode_json_part(CLASS_COVERAGE_STMT.name(), "streams", &raw_streams)?;

    if stored_streams.len() > PENDING_STREAM_LIMIT {
        return Err(ContractBreach::impossible(
            "the read of the class coverage",
            format!("the pending streams reached the bound of {PENDING_STREAM_LIMIT}"),
        )
        .into());
    }

    let workers = build_live_workers(stored_live)?;
    let streams = stored_streams
        .into_iter()
        .map(|stream| {
            let route = format!("a route of queue {:?}", stream.queue_name);
            let execution = execution_from_mode(&route, stream.execution_mode)?;
            Ok((stream.queue_name, execution))
        })
        .collect::<Result<Vec<_>, ContractBreach>>()?;

    Ok(class_coverage(checked_at, &workers, streams)?)
}
