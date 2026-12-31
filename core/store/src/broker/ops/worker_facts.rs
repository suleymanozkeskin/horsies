//! The typed facts of each unreaped worker: its row of `perennial_workers`
//! and its latest snapshot of `perennial_worker_states`, with the queue and
//! task names resolved.
//!
//! A worker that never wrote a snapshot has no snapshot facts: it is its own
//! entry of the list ([`WorkerEntry::NotYetReported`]) and never filled with
//! invented zeros.
//!
//! Reads only. A worker row is kept after its death: a declared-dead worker
//! stays listed for the live window of the worker state snapshots after its
//! declaration, whether or not a reaper has finished reaping it; an unreaped
//! dead worker stays listed until a reaper finishes it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use perennial_core_model::core::task::ExecutionMode;

use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::ops::worker_configuration::{start_of, worker_start_columns, WorkerStart};
use crate::broker::worker_state::{
    app_databases_without_listen_of, drain_clocks_of, stored_child_mode, AppDatabaseWithoutListen,
    ChildDrainClock, ChildState, HandlerChildSnapshotState, TelemetryState, WorkerStateError,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};

/// The most workers one read lists. A fleet of this size is beyond what a
/// server's connection limit allows (each worker holds at least five
/// connections); a read that meets more fails closed instead of growing.
pub const WORKER_FACTS_MAXIMUM: usize = 10_000;

/// How long after its end a worker stays in the read when the reaper has
/// reaped it or it stopped cleanly: the live window of the worker state
/// snapshots. Past it, the row is no longer listed. A dead worker that no
/// reaper has reaped stays listed until a reaper finishes it.
pub const ENDED_WORKER_LISTED_SECONDS: f64 =
    perennial_core_model::core::defaults::WORKER_STATE_LIVE_WINDOW_SECONDS as f64;

/// The state of a worker row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStateOfRow {
    Live,
    DrainRequested {
        requested_at: DateTime<Utc>,
    },
    /// The worker finished its drain, held no claimed or begun entry, and
    /// wrote its own stop at `stopped_at`.
    Stopped {
        stopped_at: DateTime<Utc>,
    },
    /// The reaper declared the worker dead at `dead_at`.
    DeclaredDead {
        dead_at: DateTime<Utc>,
    },
}

/// One child process of a worker snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildProcessFacts {
    pub pid: i32,
    pub mode: ExecutionMode,
    pub state: ChildState,
    pub occupants: i16,
    pub stuck_occupants: i16,
    /// The drain clock: running exactly when `state` is
    /// [`ChildState::Draining`] (the row's schema check holds it).
    pub drain: ChildDrainClock,
}

/// The seats that a snapshot declares, by mode, and the seats out of service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeatFacts {
    pub isolated: u32,
    pub shared_async: u32,
    pub shared_thread: u32,
    pub down: u32,
}

impl SnapshotFacts {
    /// The seats that hold work: each running attempt holds one seat, and each
    /// running wake-up holds one. A claimed attempt that has not begun holds
    /// none. Pure.
    pub fn seats_busy(&self) -> u32 {
        self.attempts_running.saturating_add(self.wake_ups_running)
    }
}

impl SeatFacts {
    /// The seats of every mode together.
    pub fn total(self) -> u64 {
        u64::from(self.isolated) + u64::from(self.shared_async) + u64::from(self.shared_thread)
    }
}

/// The latest snapshot of a worker, with names resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotFacts {
    pub snapshot_at: DateTime<Utc>,
    pub hostname: String,
    pub pid: i32,
    pub profile: Option<String>,
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
    pub cpu_millicores: Option<i32>,
    pub children_cpu_millicores: Option<i32>,
    pub attempts_running: u32,
    pub attempts_claimed: u32,
    pub wake_ups_running: u32,
    pub seats: SeatFacts,
    pub telemetry: TelemetryState,
    /// The stage of the handler child process of the event handlers.
    pub handler_child: HandlerChildSnapshotState,
    pub queues: Vec<String>,
    /// The first names of the tasks that the worker released for lack of a
    /// body (at most the snapshot list cap).
    pub tasks_without_body: Vec<String>,
    /// The true total of such tasks, at least `tasks_without_body.len()`.
    pub tasks_without_body_count: u32,
    pub child_processes: Vec<ChildProcessFacts>,
    /// The true total of child processes, at least `child_processes.len()`.
    pub child_process_count: u32,
    /// The app databases whose relay should listen and has no LISTEN now: it
    /// polls, and the worker tries the LISTEN again.
    pub app_databases_without_listen: Vec<AppDatabaseWithoutListen>,
}

/// One worker with its latest snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerFacts {
    pub worker_id: i32,
    pub state: WorkerStateOfRow,
    pub started_at: DateTime<Utc>,
    pub last_beat_at: DateTime<Utc>,
    pub snapshot: SnapshotFacts,
}

/// A worker that has written no snapshot yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnreportedWorker {
    pub worker_id: i32,
    pub state: WorkerStateOfRow,
    pub started_at: DateTime<Utc>,
    pub last_beat_at: DateTime<Utc>,
}

/// One worker of the list: it reported a snapshot, or it has not yet.
#[expect(
    clippy::large_enum_variant,
    reason = "the list holds each worker once, and a boxed snapshot would only move the bytes"
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerEntry {
    Reported(WorkerFacts),
    NotYetReported(UnreportedWorker),
}

impl WorkerEntry {
    /// The id of the worker.
    pub const fn worker_id(&self) -> i32 {
        match self {
            Self::Reported(worker) => worker.worker_id,
            Self::NotYetReported(worker) => worker.worker_id,
        }
    }
}

/// The answer of [`read_worker_facts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerFactsRead {
    /// Every listed worker, by worker id.
    pub workers: Vec<WorkerEntry>,
}

impl WorkerFactsRead {
    /// The workers that reported a snapshot, by worker id.
    pub fn reported(&self) -> impl Iterator<Item = &WorkerFacts> {
        self.workers.iter().filter_map(|entry| match entry {
            WorkerEntry::Reported(worker) => Some(worker),
            WorkerEntry::NotYetReported(_) => None,
        })
    }

    /// The workers that have not reported a snapshot, by worker id.
    pub fn not_yet_reported(&self) -> impl Iterator<Item = &UnreportedWorker> {
        self.workers.iter().filter_map(|entry| match entry {
            WorkerEntry::NotYetReported(worker) => Some(worker),
            WorkerEntry::Reported(_) => None,
        })
    }
}

/// Why the worker facts cannot be read.
#[derive(Debug, thiserror::Error)]
pub enum WorkerFactsError {
    /// More than [`WORKER_FACTS_MAXIMUM`] listed workers exist. Nothing
    /// is returned.
    #[error("more than {limit} listed workers exist; the worker facts are not listed")]
    TooManyWorkers { limit: usize },
    /// A stored code or array is outside what the schema allows.
    #[error("worker {worker_id}: {cause}")]
    StoredFact {
        worker_id: i32,
        cause: WorkerStateError,
    },
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

static READ_WORKER_FACTS: TypedStatement = TypedStatement::new(
    "ops_read_worker_facts",
    concat!(
        "SELECT ",
        worker_start_columns!(),
        ", \
         w.worker_id, w.booted_at, w.alive_at, w.dead_at, w.stopped_at, w.drain_requested_at, \
         s.snapshot_at, s.worker_started_at, s.memory_bytes, s.children_memory_bytes, s.pid, \
         s.cpu_millicores, s.children_cpu_millicores, s.attempts_running, s.attempts_claimed, s.wake_ups_running, \
         s.seats_isolated, s.seats_shared_async, s.seats_shared_thread, s.seats_down, \
         s.child_process_count, s.tasks_without_body_count, s.telemetry_state, s.handler_child_state, \
         s.child_pids, s.child_modes, s.child_states, s.child_occupants, s.child_stuck, \
         s.child_drain_started_at, s.child_drain_deadline, s.hostname, s.profile_name, \
         s.app_databases_without_listen, s.app_databases_without_listen_since, \
         coalesce((SELECT pg_catalog.array_agg(q.name ORDER BY q.name) FROM perennial.perennial_queues q \
                   WHERE q.queue_id = ANY (s.queue_ids)), ARRAY[]::text[]) AS queue_names, \
         coalesce((SELECT pg_catalog.array_agg(t.name ORDER BY t.name) FROM perennial.perennial_task_names t \
                   WHERE t.task_name_id = ANY (s.tasks_without_body)), ARRAY[]::text[]) \
             AS task_names_without_body \
     FROM perennial.perennial_workers w \
     LEFT JOIN LATERAL ( \
         SELECT * FROM perennial.perennial_worker_states ws \
         WHERE ws.worker_id = w.worker_id \
         ORDER BY ws.snapshot_at DESC LIMIT 1 \
     ) s ON true \
     WHERE (w.reaped_at IS NULL \
            OR w.dead_at >= perennial.perennial_now() - make_interval(secs => $2::double precision)) \
       AND (w.stopped_at IS NULL \
            OR w.stopped_at >= perennial.perennial_now() - make_interval(secs => $2::double precision)) \
     ORDER BY w.worker_id \
     LIMIT $1"
    ),
    &[ParameterType::Int8, ParameterType::Float8],
);

/// Reads the facts of every listed worker.
///
/// Errors: [`WorkerFactsError`]. Writes nothing.
pub async fn read_worker_facts(
    pool: &CorePool,
    log: StatementLog,
) -> Result<WorkerFactsRead, WorkerFactsError> {
    let rows = listed_rows(pool, log).await?;
    let workers = rows.iter().map(decode_worker).collect::<Result<_, _>>()?;
    Ok(WorkerFactsRead { workers })
}

/// One listed worker, and what it started with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedWorker {
    pub entry: WorkerEntry,
    pub start: WorkerStart,
}

/// Reads the facts of every listed worker as [`read_worker_facts`] does, by the
/// same statement, with what each one started with.
///
/// Errors: [`WorkerFactsError`]. Writes nothing.
pub async fn read_listed_workers(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<ListedWorker>, WorkerFactsError> {
    let rows = listed_rows(pool, log).await?;
    rows.iter()
        .map(|row| {
            Ok(ListedWorker {
                entry: decode_worker(row)?,
                start: start_of(row, &READ_WORKER_FACTS).map_err(BrokerError::from)?,
            })
        })
        .collect()
}

async fn listed_rows(pool: &CorePool, log: StatementLog) -> Result<Vec<Row>, WorkerFactsError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_WORKER_FACTS, deadline).await?;
    let limit = i64::try_from(WORKER_FACTS_MAXIMUM + 1)
        .unwrap_or_else(|_| panic!("the worker bound {WORKER_FACTS_MAXIMUM} passes i64"));
    let bound = READ_WORKER_FACTS
        .bind()
        .value(&limit)
        .value(&ENDED_WORKER_LISTED_SECONDS)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline)
        .await
        .map_err(BrokerError::from)?;
    if rows.len() > WORKER_FACTS_MAXIMUM {
        return Err(WorkerFactsError::TooManyWorkers {
            limit: WORKER_FACTS_MAXIMUM,
        });
    }
    Ok(rows)
}

/// Decodes one row into its entry.
fn decode_worker(row: &Row) -> Result<WorkerEntry, WorkerFactsError> {
    let statement = &READ_WORKER_FACTS;
    let worker_id: i32 = column(row, statement, "worker_id").map_err(BrokerError::from)?;
    let dead_at: Option<DateTime<Utc>> =
        column(row, statement, "dead_at").map_err(BrokerError::from)?;
    let drain_at: Option<DateTime<Utc>> =
        column(row, statement, "drain_requested_at").map_err(BrokerError::from)?;
    let stopped_at: Option<DateTime<Utc>> =
        column(row, statement, "stopped_at").map_err(BrokerError::from)?;
    let state = match (dead_at, stopped_at, drain_at) {
        (Some(dead_at), _, _) => WorkerStateOfRow::DeclaredDead { dead_at },
        (None, Some(stopped_at), _) => WorkerStateOfRow::Stopped { stopped_at },
        (None, None, Some(requested_at)) => WorkerStateOfRow::DrainRequested { requested_at },
        (None, None, None) => WorkerStateOfRow::Live,
    };
    let started_at: DateTime<Utc> =
        column(row, statement, "booted_at").map_err(BrokerError::from)?;
    let last_beat_at: DateTime<Utc> =
        column(row, statement, "alive_at").map_err(BrokerError::from)?;
    let snapshot_at: Option<DateTime<Utc>> =
        column(row, statement, "snapshot_at").map_err(BrokerError::from)?;
    match snapshot_at {
        None => Ok(WorkerEntry::NotYetReported(UnreportedWorker {
            worker_id,
            state,
            started_at,
            last_beat_at,
        })),
        Some(snapshot_at) => {
            let snapshot = decode_snapshot(row, worker_id, snapshot_at)?;
            Ok(WorkerEntry::Reported(WorkerFacts {
                worker_id,
                state,
                started_at,
                last_beat_at,
                snapshot,
            }))
        }
    }
}

/// A count column as an unsigned count (the CHECK keeps it at least 0).
fn count(row: &Row, name: &'static str) -> Result<u32, RowDecodeError> {
    let value: i32 = column(row, &READ_WORKER_FACTS, name)?;
    u32::try_from(value).map_err(|_| RowDecodeError::Shape {
        statement: READ_WORKER_FACTS.name(),
        reason: format!("column {name} is {value}, below its CHECK of 0"),
    })
}

fn decode_snapshot(
    row: &Row,
    worker_id: i32,
    snapshot_at: DateTime<Utc>,
) -> Result<SnapshotFacts, WorkerFactsError> {
    let statement = &READ_WORKER_FACTS;
    let telemetry_code: i16 =
        column(row, statement, "telemetry_state").map_err(BrokerError::from)?;
    let telemetry = TelemetryState::from_i16(telemetry_code)
        .map_err(|cause| WorkerFactsError::StoredFact { worker_id, cause })?;
    let handler_child_code: i16 =
        column(row, statement, "handler_child_state").map_err(BrokerError::from)?;
    let handler_child = HandlerChildSnapshotState::from_i16(handler_child_code)
        .map_err(|cause| WorkerFactsError::StoredFact { worker_id, cause })?;
    let child_processes = decode_children(row, worker_id)?;
    Ok(SnapshotFacts {
        snapshot_at,
        hostname: column(row, statement, "hostname").map_err(BrokerError::from)?,
        pid: column(row, statement, "pid").map_err(BrokerError::from)?,
        profile: column(row, statement, "profile_name").map_err(BrokerError::from)?,
        memory_bytes: column(row, statement, "memory_bytes").map_err(BrokerError::from)?,
        children_memory_bytes: column(row, statement, "children_memory_bytes")
            .map_err(BrokerError::from)?,
        cpu_millicores: column(row, statement, "cpu_millicores").map_err(BrokerError::from)?,
        children_cpu_millicores: column(row, statement, "children_cpu_millicores")
            .map_err(BrokerError::from)?,
        attempts_running: count(row, "attempts_running").map_err(BrokerError::from)?,
        attempts_claimed: count(row, "attempts_claimed").map_err(BrokerError::from)?,
        wake_ups_running: count(row, "wake_ups_running").map_err(BrokerError::from)?,
        seats: SeatFacts {
            isolated: count(row, "seats_isolated").map_err(BrokerError::from)?,
            shared_async: count(row, "seats_shared_async").map_err(BrokerError::from)?,
            shared_thread: count(row, "seats_shared_thread").map_err(BrokerError::from)?,
            down: count(row, "seats_down").map_err(BrokerError::from)?,
        },
        telemetry,
        handler_child,
        queues: column(row, statement, "queue_names").map_err(BrokerError::from)?,
        tasks_without_body: column(row, statement, "task_names_without_body")
            .map_err(BrokerError::from)?,
        tasks_without_body_count: count(row, "tasks_without_body_count")
            .map_err(BrokerError::from)?,
        child_process_count: count(row, "child_process_count").map_err(BrokerError::from)?,
        app_databases_without_listen: decode_without_listen(row, worker_id)?,
        child_processes,
    })
}

/// The app databases without a LISTEN of the two arrays of a row.
fn decode_without_listen(
    row: &Row,
    worker_id: i32,
) -> Result<Vec<AppDatabaseWithoutListen>, WorkerFactsError> {
    let statement = &READ_WORKER_FACTS;
    let names: Vec<String> =
        column(row, statement, "app_databases_without_listen").map_err(BrokerError::from)?;
    let since: Vec<DateTime<Utc>> =
        column(row, statement, "app_databases_without_listen_since").map_err(BrokerError::from)?;
    app_databases_without_listen_of(names, &since).map_err(|shape| {
        WorkerFactsError::Broker(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("worker {worker_id}: {shape}"),
        }))
    })
}

/// The child processes of the parallel arrays of a row.
fn decode_children(row: &Row, worker_id: i32) -> Result<Vec<ChildProcessFacts>, WorkerFactsError> {
    let statement = &READ_WORKER_FACTS;
    let pids: Vec<i32> = column(row, statement, "child_pids").map_err(BrokerError::from)?;
    let modes: Vec<i16> = column(row, statement, "child_modes").map_err(BrokerError::from)?;
    let states: Vec<i16> = column(row, statement, "child_states").map_err(BrokerError::from)?;
    let occupants: Vec<i16> =
        column(row, statement, "child_occupants").map_err(BrokerError::from)?;
    let stuck: Vec<i16> = column(row, statement, "child_stuck").map_err(BrokerError::from)?;
    let same_length = [modes.len(), states.len(), occupants.len(), stuck.len()]
        .iter()
        .all(|length| *length == pids.len());
    if !same_length {
        return Err(WorkerFactsError::Broker(BrokerError::RowDecode(
            RowDecodeError::Shape {
                statement: statement.name(),
                reason: format!("worker {worker_id}: the child arrays differ in length"),
            },
        )));
    }
    let stored = |cause| WorkerFactsError::StoredFact { worker_id, cause };
    let states = states
        .iter()
        .map(|code| ChildState::from_i16(*code))
        .collect::<Result<Vec<_>, _>>()
        .map_err(stored)?;
    let drain_started_at: Vec<DateTime<Utc>> =
        column(row, statement, "child_drain_started_at").map_err(BrokerError::from)?;
    let drain_deadline: Vec<DateTime<Utc>> =
        column(row, statement, "child_drain_deadline").map_err(BrokerError::from)?;
    let drains = drain_clocks_of(&states, &drain_started_at, &drain_deadline).map_err(|shape| {
        WorkerFactsError::Broker(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: statement.name(),
            reason: format!("worker {worker_id}: {shape}"),
        }))
    })?;
    let mut children = Vec::with_capacity(pids.len());
    for index in 0..pids.len() {
        children.push(ChildProcessFacts {
            pid: pids[index],
            mode: stored_child_mode(modes[index]).map_err(stored)?,
            state: states[index],
            occupants: occupants[index],
            stuck_occupants: stuck[index],
            drain: drains[index],
        });
    }
    Ok(children)
}
