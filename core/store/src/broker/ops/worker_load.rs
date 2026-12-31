//! The load of one worker over time: its snapshots of a window, put into
//! buckets of equal length.
//!
//! A worker writes one snapshot at each snapshot interval
//! (`perennial_worker_states`), and the retention of the cluster removes the old
//! ones. A window of a week can hold hundreds of thousands of them, so the read
//! gives at most [`LOAD_BUCKETS`] points for every window. A bucket with no
//! snapshot has no point: the worker did not run then, or it wrote none.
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

use chrono::{DateTime, TimeDelta, Utc};

use crate::broker::core_rows::{checkout_batch, column, read_on, StatementLog};
use crate::broker::error::BrokerError;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};

/// The buckets of every window, so the most points of one read. Engine tuning:
/// more buckets give a finer drawing and a larger answer, and each point is
/// exact for its bucket at any number.
pub const LOAD_BUCKETS: i32 = 240;

/// How far back a load read goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadWindow {
    Hour,
    Day,
    Week,
}

impl LoadWindow {
    pub const ALL: [Self; 3] = [Self::Hour, Self::Day, Self::Week];

    /// The length of the window.
    pub const fn length(self) -> TimeDelta {
        match self {
            Self::Hour => TimeDelta::hours(1),
            Self::Day => TimeDelta::days(1),
            Self::Week => TimeDelta::days(7),
        }
    }

    /// The length of one bucket: a whole number of seconds for every window.
    pub fn bucket(self) -> TimeDelta {
        self.length() / LOAD_BUCKETS
    }
}

/// The load of a worker in one bucket: the most of each number that a snapshot
/// of the bucket has, and the mean of the busy seats.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LoadPoint {
    /// The start of the bucket.
    pub from: DateTime<Utc>,
    /// The seats that the worker declared.
    pub seats: i32,
    pub seats_down: i32,
    /// The seats that held a running attempt or a running wake-up.
    pub seats_busy: i32,
    pub seats_busy_mean: f64,
    /// The attempts that the worker held and that had not begun.
    pub attempts_claimed: i32,
    /// `None`: no snapshot of the bucket has the value.
    pub cpu_millicores: Option<i32>,
    pub children_cpu_millicores: Option<i32>,
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
}

/// The load of a worker from `from` to `until`, by the clock of the database.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerLoad {
    pub from: DateTime<Utc>,
    pub until: DateTime<Utc>,
    /// In time order, one for each bucket that has a snapshot.
    pub points: Vec<LoadPoint>,
}

pub(super) static READ_WORKER_LOAD: TypedStatement = TypedStatement::new(
    "ops_read_worker_load",
    "WITH clock AS MATERIALIZED (SELECT perennial.perennial_now() AS until_at), \
     span AS MATERIALIZED ( \
         SELECT until_at, until_at - make_interval(secs => $2::double precision) AS from_at, \
                $2::double precision / $3::integer::double precision AS bucket_seconds \
         FROM clock \
     ) \
     SELECT span.from_at, span.until_at, load.* \
     FROM span \
     LEFT JOIN LATERAL ( \
         SELECT \
             least( \
                 floor(extract(epoch FROM s.snapshot_at - span.from_at)::double precision \
                       / span.bucket_seconds)::integer, \
                 $3::integer - 1 \
             ) AS bucket, \
             max(s.seats_isolated + s.seats_shared_async + s.seats_shared_thread) AS seats, \
             max(s.seats_down) AS seats_down, \
             max(s.attempts_running + s.wake_ups_running) AS seats_busy, \
             avg(s.attempts_running + s.wake_ups_running)::double precision AS seats_busy_mean, \
             max(s.attempts_claimed) AS attempts_claimed, \
             max(s.cpu_millicores) AS cpu_millicores, \
             max(s.children_cpu_millicores) AS children_cpu_millicores, \
             max(s.memory_bytes) AS memory_bytes, \
             max(s.children_memory_bytes) AS children_memory_bytes \
         FROM perennial.perennial_worker_states s \
         WHERE s.worker_id = $1::integer \
           AND s.snapshot_at >= span.from_at AND s.snapshot_at <= span.until_at \
         GROUP BY 1 \
     ) load ON true \
     ORDER BY load.bucket",
    &[
        ParameterType::Int4,
        ParameterType::Float8,
        ParameterType::Int4,
    ],
);

/// Reads the load of the worker `worker_id` in `window`. A worker that is not
/// known, or that wrote no snapshot in the window, has no point.
///
/// Errors: the statement failed, or its answer broke its contract
/// ([`BrokerError`]). Writes nothing.
pub async fn read_worker_load(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    window: LoadWindow,
) -> Result<WorkerLoad, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &READ_WORKER_LOAD, deadline).await?;
    let window_seconds = window.length().as_seconds_f64();
    let bound = READ_WORKER_LOAD
        .bind()
        .value(&worker_id)
        .value(&window_seconds)
        .value(&LOAD_BUCKETS)
        .finish();
    let rows = read_on(&mut conn, log, &bound, deadline).await?;
    let Some(first) = rows.first() else {
        return Err(BrokerError::from(RowDecodeError::NoRow {
            statement: READ_WORKER_LOAD.name(),
        }));
    };
    let from = column(first, &READ_WORKER_LOAD, "from_at")?;
    let until = column(first, &READ_WORKER_LOAD, "until_at")?;
    let mut points = Vec::with_capacity(rows.len());
    for row in &rows {
        points.extend(point_of(row, from, window)?);
    }
    Ok(WorkerLoad {
        from,
        until,
        points,
    })
}

/// The point of one row; `None` for the row of a window with no snapshot.
fn point_of(
    row: &Row,
    from: DateTime<Utc>,
    window: LoadWindow,
) -> Result<Option<LoadPoint>, RowDecodeError> {
    let statement = &READ_WORKER_LOAD;
    let bucket: Option<i32> = column(row, statement, "bucket")?;
    let Some(bucket) = bucket else {
        return Ok(None);
    };
    Ok(Some(LoadPoint {
        from: from + window.bucket() * bucket,
        seats: column(row, statement, "seats")?,
        seats_down: column(row, statement, "seats_down")?,
        seats_busy: column(row, statement, "seats_busy")?,
        seats_busy_mean: column(row, statement, "seats_busy_mean")?,
        attempts_claimed: column(row, statement, "attempts_claimed")?,
        cpu_millicores: column(row, statement, "cpu_millicores")?,
        children_cpu_millicores: column(row, statement, "children_cpu_millicores")?,
        memory_bytes: column(row, statement, "memory_bytes")?,
        children_memory_bytes: column(row, statement, "children_memory_bytes")?,
    }))
}
