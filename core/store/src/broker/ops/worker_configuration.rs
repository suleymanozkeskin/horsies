//! What one worker started with, and the priority of each queue of the cluster.
//!
//! Reads only. One statement.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use crate::broker::registries::{
    ChildrenConfiguration, ModeConfiguration, StartedConfiguration, TurnConfiguration,
    TurnsConfiguration, WorkerConfiguration,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::core::config::worker_profile::{
    MemoryBytes, MemoryLimitSetting, TaskCount, TaskLimitSetting,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuePriority {
    pub queue: String,
    pub priority: i16,
}

/// What a worker started with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStart {
    pub death_span: Duration,
    pub claim_lease: Duration,
    pub configuration: StartedConfiguration,
}

/// A registered worker, and every queue of the cluster, the first one claimed
/// first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredWorker {
    pub start: WorkerStart,
    pub queues: Vec<QueuePriority>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerStartRead {
    Registered(Box<RegisteredWorker>),
    /// No worker has this id.
    NotRegistered,
}

/// The columns that [`start_of`] reads, of the row `w` of `perennial_workers`.
macro_rules! worker_start_columns {
    () => {
        "(extract(epoch FROM w.death_span) * 1000000::numeric)::bigint AS death_span, \
         (extract(epoch FROM w.claim_lease) * 1000000::numeric)::bigint AS claim_lease, \
         (extract(epoch FROM w.beat_interval) * 1000000::numeric)::bigint AS beat_interval, \
         (extract(epoch FROM w.self_stop_after) * 1000000::numeric)::bigint AS self_stop_after, \
         (extract(epoch FROM w.drain_timeout) * 1000000::numeric)::bigint AS drain_timeout, \
         (extract(epoch FROM w.turn_linger) * 1000000::numeric)::bigint AS turn_linger, \
         (extract(epoch FROM w.turn_time_slice) * 1000000::numeric)::bigint AS turn_time_slice, \
         (extract(epoch FROM w.turn_time_limit) * 1000000::numeric)::bigint AS turn_time_limit, \
         w.turn_crash_limit, w.claims_past_seats, w.connections, \
         w.isolated_children, 1 AS isolated_seats, w.isolated_connections, \
         w.isolated_replaced_after_tasks, w.isolated_replaced_above_bytes, \
         w.shared_async_children, w.shared_async_seats, w.shared_async_connections, \
         w.shared_async_replaced_after_tasks, w.shared_async_replaced_above_bytes, \
         w.shared_thread_children, w.shared_thread_seats, w.shared_thread_connections, \
         w.shared_thread_replaced_after_tasks, w.shared_thread_replaced_above_bytes"
    };
}
pub(super) use worker_start_columns;

static READ_WORKER_START: TypedStatement = TypedStatement::new(
    "ops_read_worker_start",
    concat!(
        "SELECT ",
        worker_start_columns!(),
        ", \
         ARRAY(SELECT q.name FROM perennial.perennial_queues q ORDER BY q.priority, q.name) AS queue_names, \
         ARRAY(SELECT q.priority FROM perennial.perennial_queues q ORDER BY q.priority, q.name) AS queue_priorities \
     FROM perennial.perennial_workers w WHERE w.worker_id = $1::integer"
    ),
    &[ParameterType::Int4],
);

/// The columns of the children of one execution mode.
struct ModeColumns {
    children: &'static str,
    seats: &'static str,
    connections: &'static str,
    replaced_after_tasks: &'static str,
    replaced_above_bytes: &'static str,
}

const ISOLATED: ModeColumns = ModeColumns {
    children: "isolated_children",
    seats: "isolated_seats",
    connections: "isolated_connections",
    replaced_after_tasks: "isolated_replaced_after_tasks",
    replaced_above_bytes: "isolated_replaced_above_bytes",
};
const SHARED_ASYNC: ModeColumns = ModeColumns {
    children: "shared_async_children",
    seats: "shared_async_seats",
    connections: "shared_async_connections",
    replaced_after_tasks: "shared_async_replaced_after_tasks",
    replaced_above_bytes: "shared_async_replaced_above_bytes",
};
const SHARED_THREAD: ModeColumns = ModeColumns {
    children: "shared_thread_children",
    seats: "shared_thread_seats",
    connections: "shared_thread_connections",
    replaced_after_tasks: "shared_thread_replaced_after_tasks",
    replaced_above_bytes: "shared_thread_replaced_above_bytes",
};

/// Reads what the worker `worker_id` started with.
///
/// Errors: the statement failed, or its answer broke its contract
/// ([`BrokerError`]). Writes nothing.
pub async fn read_worker_start(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
) -> Result<WorkerStartRead, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_WORKER_START, deadline).await?;
    let bound = READ_WORKER_START.bind().value(&worker_id).finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    match rows.first() {
        Some(row) => Ok(WorkerStartRead::Registered(Box::new(registered_of(row)?))),
        None => Ok(WorkerStartRead::NotRegistered),
    }
}

fn broken(statement: &TypedStatement, reason: String) -> RowDecodeError {
    RowDecodeError::Shape {
        statement: statement.name(),
        reason,
    }
}

fn time_of(
    row: &Row,
    statement: &TypedStatement,
    name: &'static str,
) -> Result<Duration, RowDecodeError> {
    let micros: i64 = column(row, statement, name)?;
    u64::try_from(micros)
        .map(Duration::from_micros)
        .map_err(|_| broken(statement, format!("{name} is {micros} microseconds")))
}

fn number_of(
    row: &Row,
    statement: &TypedStatement,
    name: &'static str,
) -> Result<u32, RowDecodeError> {
    let number: i32 = column(row, statement, name)?;
    u32::try_from(number).map_err(|_| broken(statement, format!("{name} is {number}")))
}

fn registered_of(row: &Row) -> Result<RegisteredWorker, RowDecodeError> {
    let statement = &READ_WORKER_START;
    let names: Vec<String> = column(row, statement, "queue_names")?;
    let priorities: Vec<i16> = column(row, statement, "queue_priorities")?;
    Ok(RegisteredWorker {
        start: start_of(row, statement)?,
        queues: names
            .into_iter()
            .zip(priorities)
            .map(|(queue, priority)| QueuePriority { queue, priority })
            .collect(),
    })
}

/// What the worker of `row` started with. `statement` reads the columns of
/// [`worker_start_columns`].
pub(super) fn start_of(
    row: &Row,
    statement: &TypedStatement,
) -> Result<WorkerStart, RowDecodeError> {
    let beat: Option<i64> = column(row, statement, "beat_interval")?;
    Ok(WorkerStart {
        death_span: time_of(row, statement, "death_span")?,
        claim_lease: time_of(row, statement, "claim_lease")?,
        // The CHECK of the table sets the columns of the configuration together.
        configuration: match beat {
            None => StartedConfiguration::NoProfile,
            Some(_) => StartedConfiguration::OfProfile(Box::new(configuration_of(row, statement)?)),
        },
    })
}

fn configuration_of(
    row: &Row,
    statement: &TypedStatement,
) -> Result<WorkerConfiguration, RowDecodeError> {
    Ok(WorkerConfiguration {
        beat_interval: time_of(row, statement, "beat_interval")?,
        self_stop_after: time_of(row, statement, "self_stop_after")?,
        drain_timeout: time_of(row, statement, "drain_timeout")?,
        claims_past_seats: number_of(row, statement, "claims_past_seats")?,
        connections: number_of(row, statement, "connections")?,
        isolated: mode_of(row, statement, &ISOLATED)?,
        shared_async: mode_of(row, statement, &SHARED_ASYNC)?,
        shared_thread: mode_of(row, statement, &SHARED_THREAD)?,
        turns: turns_of(row, statement)?,
    })
}

fn turns_of(row: &Row, statement: &TypedStatement) -> Result<TurnsConfiguration, RowDecodeError> {
    let crash_limit: Option<i16> = column(row, statement, "turn_crash_limit")?;
    let Some(crash_limit) = crash_limit else {
        return Ok(TurnsConfiguration::NoWorkflows);
    };
    Ok(TurnsConfiguration::Turns(TurnConfiguration {
        linger: time_of(row, statement, "turn_linger")?,
        time_slice: time_of(row, statement, "turn_time_slice")?,
        time_limit: time_of(row, statement, "turn_time_limit")?,
        crash_limit,
    }))
}

fn mode_of(
    row: &Row,
    statement: &TypedStatement,
    names: &ModeColumns,
) -> Result<ModeConfiguration, RowDecodeError> {
    let children: Option<i32> = column(row, statement, names.children)?;
    if children.is_none() {
        return Ok(ModeConfiguration::NoChildren);
    }
    let tasks: Option<i32> = column(row, statement, names.replaced_after_tasks)?;
    let bytes: Option<i64> = column(row, statement, names.replaced_above_bytes)?;
    Ok(ModeConfiguration::Children(ChildrenConfiguration {
        children: number_of(row, statement, names.children)?,
        seats_per_child: number_of(row, statement, names.seats)?,
        connections_per_child: number_of(row, statement, names.connections)?,
        replaced_after: match tasks {
            None => TaskLimitSetting::NoTaskLimit {},
            Some(tasks) => TaskLimitSetting::TaskLimit {
                tasks: u32::try_from(tasks)
                    .ok()
                    .and_then(|tasks| TaskCount::try_from(tasks).ok())
                    .ok_or_else(|| {
                        broken(
                            statement,
                            format!("{} is {tasks}", names.replaced_after_tasks),
                        )
                    })?,
            },
        },
        replaced_above: match bytes {
            None => MemoryLimitSetting::NoMemoryLimit {},
            Some(bytes) => MemoryLimitSetting::MemoryLimit {
                bytes: u64::try_from(bytes)
                    .ok()
                    .and_then(|bytes| MemoryBytes::try_from(bytes).ok())
                    .ok_or_else(|| {
                        broken(
                            statement,
                            format!("{} is {bytes}", names.replaced_above_bytes),
                        )
                    })?,
            },
        },
    }))
}
