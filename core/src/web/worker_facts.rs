//! The typed facts of the workers, and the names of the run limits, for the
//! worker and run limit views. Each read is one statement on one snapshot.
//! The worker facts are the seam of the operations read: a worker's
//! liveness, drain request, seats and child processes as closed types, so a
//! view never decodes a smallint code.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::broker::core_rows::{checkout_batch, column, query_on, RowDecodeError, StatementLog};
use crate::broker::BrokerError;
use crate::core::defaults::PAGE_MAXIMUM;
use crate::db::{CorePool, ParameterType, Row, TypedStatement};

use super::time_text::{optional_utc, utc};

/// The most workers one read returns.
pub(crate) const WORKER_LIST_MAXIMUM: usize = PAGE_MAXIMUM;

static LIST_WORKERS: TypedStatement = TypedStatement::new(
    "web_list_workers",
    "SELECT w.worker_id, w.booted_at, w.alive_at, w.dead_at, w.reaped_at, \
            w.drain_requested_at, w.pid, w.hostname, w.process_name, \
            s.snapshot_at, s.memory_bytes, s.children_memory_bytes, s.cpu_millicores, \
            s.attempts_running, s.attempts_claimed, s.wake_ups_running, \
            s.seats_isolated, s.seats_shared_async, s.seats_shared_thread, s.seats_down, \
            s.child_process_count, s.tasks_without_body_count, s.telemetry_state, \
            s.profile_name, s.child_pids, s.child_modes, s.child_states, \
            s.child_occupants, s.child_stuck, \
            COALESCE((SELECT array_agg(q.name ORDER BY q.name) \
                        FROM horsies.horsies_queues q \
                       WHERE q.queue_id = ANY (s.queue_ids)), '{}'::text[]) AS queue_names, \
            horsies.horsies_now() AS database_time \
       FROM horsies.horsies_workers w \
       LEFT JOIN horsies.horsies_worker_states s ON s.worker_id = w.worker_id \
      WHERE $1::boolean OR w.dead_at IS NULL \
      ORDER BY w.worker_id DESC \
      LIMIT $2",
    &[ParameterType::Bool, ParameterType::Int8],
);

static LIST_RUN_LIMIT_NAMES: TypedStatement = TypedStatement::new(
    "web_list_run_limit_names",
    "SELECT name FROM horsies.horsies_run_limits \
      WHERE name > $1 ORDER BY name LIMIT $2",
    &[ParameterType::Text, ParameterType::Int8],
);

/// Where a worker stands, from its row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum WorkerLiveness {
    /// Beating, and no drain was asked.
    Live,
    /// Beating; a drain was requested.
    Draining {
        #[serde(serialize_with = "utc")]
        requested_at: DateTime<Utc>,
    },
    /// The reaper declared it dead; entries of it may still wait for the
    /// reaper.
    Dead {
        #[serde(serialize_with = "utc")]
        dead_at: DateTime<Utc>,
    },
    /// Dead, and the reaper found nothing left of it.
    Reaped {
        #[serde(serialize_with = "utc")]
        reaped_at: DateTime<Utc>,
    },
}

/// What one child process of a worker is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ChildState {
    Serving,
    Draining,
    /// Killed; its exit is not seen yet.
    Killed,
}

/// How the seats of a child process run attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ChildMode {
    Isolated,
    SharedAsync,
    SharedThread,
}

/// The state of the worker's metrics endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum TelemetryState {
    Off,
    Binding,
    Serving,
    Down,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ChildFacts {
    pub pid: i32,
    pub mode: ChildMode,
    pub state: ChildState,
    pub occupants: i16,
    pub stuck: i16,
}

/// The seats of a worker by mode, and the seats out of service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SeatFacts {
    pub isolated: i32,
    pub shared_async: i32,
    pub shared_thread: i32,
    pub down: i32,
}

/// What the worker's last snapshot says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SnapshotFacts {
    #[serde(serialize_with = "utc")]
    pub snapshot_at: DateTime<Utc>,
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
    pub cpu_millicores: Option<i32>,
    pub attempts_running: i32,
    pub attempts_claimed: i32,
    pub wake_ups_running: i32,
    pub seats: SeatFacts,
    pub telemetry: TelemetryState,
    pub profile_name: Option<String>,
    pub queues: Vec<String>,
    pub child_process_count: i32,
    pub children: Vec<ChildFacts>,
    pub tasks_without_body_count: i32,
}

/// One worker: its row, and its last snapshot when it wrote one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct WorkerFacts {
    pub worker_id: i32,
    pub pid: i32,
    pub hostname: String,
    pub process_name: String,
    #[serde(serialize_with = "utc")]
    pub booted_at: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub alive_at: DateTime<Utc>,
    pub liveness: WorkerLiveness,
    pub snapshot: Option<SnapshotFacts>,
}

/// The workers, newest first, with the database time of the read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct WorkerFactsRead {
    pub workers: Vec<WorkerFacts>,
    #[serde(serialize_with = "utc")]
    pub database_time: DateTime<Utc>,
}

/// Whether the read lists the workers that the reaper declared dead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeadWorkers {
    Included,
    Left,
}

/// Reads up to [`WORKER_LIST_MAXIMUM`] workers.
///
/// Errors: a failed statement, or a row that does not decode (a smallint
/// code outside its closed set is a row that does not decode).
pub(crate) async fn read_worker_facts(
    pool: &CorePool,
    log: StatementLog,
    dead: DeadWorkers,
) -> Result<WorkerFactsRead, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_WORKERS, deadline).await?;
    let include_dead = matches!(dead, DeadWorkers::Included);
    let limit = i64::try_from(WORKER_LIST_MAXIMUM).unwrap_or(i64::MAX);
    let rows = query_on(
        &mut conn,
        log,
        &LIST_WORKERS
            .bind()
            .value(&include_dead)
            .value(&limit)
            .finish(),
        deadline,
    )
    .await?;
    let mut database_time = None;
    let mut workers = Vec::with_capacity(rows.len());
    for row in &rows {
        database_time = Some(column(row, &LIST_WORKERS, "database_time")?);
        workers.push(worker_of(row)?);
    }
    match database_time {
        Some(database_time) => Ok(WorkerFactsRead {
            workers,
            database_time,
        }),
        None => Ok(WorkerFactsRead {
            workers,
            database_time: read_time(pool, log).await?,
        }),
    }
}

static DATABASE_TIME: TypedStatement = TypedStatement::new(
    "web_database_time",
    "SELECT horsies.horsies_now() AS database_time",
    &[],
);

async fn read_time(pool: &CorePool, log: StatementLog) -> Result<DateTime<Utc>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &DATABASE_TIME, deadline).await?;
    let rows = query_on(&mut conn, log, &DATABASE_TIME.bind().finish(), deadline).await?;
    let row = crate::broker::core_rows::one_row(rows, &DATABASE_TIME)?;
    Ok(column(&row, &DATABASE_TIME, "database_time")?)
}

fn worker_of(row: &Row) -> Result<WorkerFacts, RowDecodeError> {
    let statement = &LIST_WORKERS;
    let drain: Option<DateTime<Utc>> = column(row, statement, "drain_requested_at")?;
    let dead: Option<DateTime<Utc>> = column(row, statement, "dead_at")?;
    let reaped: Option<DateTime<Utc>> = column(row, statement, "reaped_at")?;
    let liveness = match (reaped, dead, drain) {
        (Some(reaped_at), _, _) => WorkerLiveness::Reaped { reaped_at },
        (None, Some(dead_at), _) => WorkerLiveness::Dead { dead_at },
        (None, None, Some(requested_at)) => WorkerLiveness::Draining { requested_at },
        (None, None, None) => WorkerLiveness::Live,
    };
    let snapshot_at: Option<DateTime<Utc>> = column(row, statement, "snapshot_at")?;
    let snapshot = match snapshot_at {
        Some(snapshot_at) => Some(snapshot_of(row, snapshot_at)?),
        None => None,
    };
    Ok(WorkerFacts {
        worker_id: column(row, statement, "worker_id")?,
        pid: column(row, statement, "pid")?,
        hostname: column(row, statement, "hostname")?,
        process_name: column(row, statement, "process_name")?,
        booted_at: column(row, statement, "booted_at")?,
        alive_at: column(row, statement, "alive_at")?,
        liveness,
        snapshot,
    })
}

fn shape(column_name: &'static str, reason: &str) -> RowDecodeError {
    RowDecodeError::Shape {
        statement: LIST_WORKERS.name(),
        reason: format!("{column_name}: {reason}"),
    }
}

fn snapshot_of(row: &Row, snapshot_at: DateTime<Utc>) -> Result<SnapshotFacts, RowDecodeError> {
    let statement = &LIST_WORKERS;
    let telemetry_code: i16 = column(row, statement, "telemetry_state")?;
    let telemetry = match telemetry_code {
        1 => TelemetryState::Off,
        2 => TelemetryState::Binding,
        3 => TelemetryState::Serving,
        4 => TelemetryState::Down,
        other => return Err(shape("telemetry_state", &format!("unknown code {other}"))),
    };
    Ok(SnapshotFacts {
        snapshot_at,
        memory_bytes: column(row, statement, "memory_bytes")?,
        children_memory_bytes: column(row, statement, "children_memory_bytes")?,
        cpu_millicores: column(row, statement, "cpu_millicores")?,
        attempts_running: column(row, statement, "attempts_running")?,
        attempts_claimed: column(row, statement, "attempts_claimed")?,
        wake_ups_running: column(row, statement, "wake_ups_running")?,
        seats: SeatFacts {
            isolated: column(row, statement, "seats_isolated")?,
            shared_async: column(row, statement, "seats_shared_async")?,
            shared_thread: column(row, statement, "seats_shared_thread")?,
            down: column(row, statement, "seats_down")?,
        },
        telemetry,
        profile_name: column(row, statement, "profile_name")?,
        queues: column(row, statement, "queue_names")?,
        child_process_count: column(row, statement, "child_process_count")?,
        children: children_of(row)?,
        tasks_without_body_count: column(row, statement, "tasks_without_body_count")?,
    })
}

fn children_of(row: &Row) -> Result<Vec<ChildFacts>, RowDecodeError> {
    let statement = &LIST_WORKERS;
    let pids: Vec<i32> = column(row, statement, "child_pids")?;
    let modes: Vec<i16> = column(row, statement, "child_modes")?;
    let states: Vec<i16> = column(row, statement, "child_states")?;
    let occupants: Vec<i16> = column(row, statement, "child_occupants")?;
    let stuck: Vec<i16> = column(row, statement, "child_stuck")?;
    let mut children = Vec::with_capacity(pids.len());
    for (index, pid) in pids.iter().enumerate() {
        let mode = match modes.get(index) {
            Some(1) => ChildMode::Isolated,
            Some(2) => ChildMode::SharedAsync,
            Some(3) => ChildMode::SharedThread,
            other => return Err(shape("child_modes", &format!("unknown code {other:?}"))),
        };
        let state = match states.get(index) {
            Some(1) => ChildState::Serving,
            Some(2) => ChildState::Draining,
            Some(3) => ChildState::Killed,
            other => return Err(shape("child_states", &format!("unknown code {other:?}"))),
        };
        children.push(ChildFacts {
            pid: *pid,
            mode,
            state,
            occupants: occupants.get(index).copied().unwrap_or_default(),
            stuck: stuck.get(index).copied().unwrap_or_default(),
        });
    }
    Ok(children)
}

/// The names of up to `size` run limits after `after`, in name order.
///
/// Errors: a failed statement or a row that does not decode.
pub(crate) async fn list_run_limit_names(
    pool: &CorePool,
    log: StatementLog,
    after: &str,
    size: usize,
) -> Result<Vec<String>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_RUN_LIMIT_NAMES, deadline).await?;
    let limit = i64::try_from(size.saturating_add(1)).unwrap_or(i64::MAX);
    let rows = query_on(
        &mut conn,
        log,
        &LIST_RUN_LIMIT_NAMES
            .bind()
            .value(&after)
            .value(&limit)
            .finish(),
        deadline,
    )
    .await?;
    let mut names = Vec::with_capacity(rows.len());
    for row in &rows {
        names.push(column(row, &LIST_RUN_LIMIT_NAMES, "name")?);
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_liveness_serializes_with_its_kind_and_its_time() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).expect("a time");
        let live = serde_json::to_string(&WorkerLiveness::Live).expect("json");
        assert_eq!(live, r#"{"kind":"live"}"#);
        let draining =
            serde_json::to_string(&WorkerLiveness::Draining { requested_at: at }).expect("json");
        assert!(
            draining.starts_with(r#"{"kind":"draining","requested_at":"#),
            "{draining}"
        );
    }
}
