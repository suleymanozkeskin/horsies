//! The fleet collector: the gauges of the state of the whole cluster, read
//! from the database and rendered as the text of the web `/metrics`.
//!
//! A worker cannot know these values: the queue depth, the oldest waiting
//! task, the live workers, the classes that no worker serves. The web
//! handler reads them; no exporter process exists.
//!
//! - One read ([`read_fleet`]) runs each of the seven database queries of
//!   [`FleetQuery`] once, with its own time limit, and times it. The eighth
//!   value, `class_coverage`, is no query: the render derives it from
//!   `oldest_waiting`, `wake_up_backlog` and `workers`. A query that fails or
//!   passes its limit fails alone: its gauges are not set,
//!   `perennial.fleet.query.failed{query}` is 1, and the other queries answer.
//! - An answered `workers` query writes a series for every worker state and
//!   every execution class: a state or a class with no live worker is 0. An
//!   answered `open_waits` query writes a series for every kind of wait.
//! - The labels `queue` and `schedule` take the names that code declared
//!   (the rows of `perennial_queues` and the code-owned schedules). A schedule
//!   that data owns counts under `(data_schedule)`.
//! - A render ([`render_fleet`]) builds a registry for one reading, so a gauge
//!   of a queue that is gone leaves with it. The counters of failed queries
//!   live in [`FleetErrors`] and enter each render as their totals.
//! - Counts are bounded: a count that passes [`FLEET_COUNT_LIMIT`] stops
//!   there. A waiting task count past it is `perennial.queue.waiting.more_than`
//!   and sets no `perennial.queue.tasks{status="WAITING"}` series.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_model::core::task::ExecutionMode;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{CorePool, ParameterType, Row, TypedStatement};
use perennial_core_model::catalog::{TaskRunStateCode, WorkflowRunState};
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_store::broker::class_coverage::{
    stream_coverage, ExecutionClassBudgets, LiveWorker, StreamCoverageState,
};
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, non_negative_age_seconds, read_on, StatementLog,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::ops::worker_facts::{
    read_worker_facts, WorkerFactsError, WorkerFactsRead, WorkerStateOfRow,
};
use perennial_core_store::broker::worker_state::{ChildState, TelemetryState};
use perennial_core_store::broker::workflow_reads::WorkflowStepKind;
use perennial_core_telemetry::telemetry::catalog::{MetricId, Recorder};
use perennial_core_telemetry::telemetry::declared::{
    DeclaredNames, DeclaredValue, ErrorCodeValues, QueueName, ScheduleName, TaskName, WorkflowName,
};
use perennial_core_telemetry::telemetry::exposition::render;
use perennial_core_telemetry::telemetry::labels::{
    FleetQuery, FleetWorkerState, LabelValue, LiveTaskStatus, LiveWorkflowStatus, OpenWaitKind,
};
use perennial_core_telemetry::telemetry::registry::{
    Counter, Gauge, HandleRefused, Histogram, LabelSet, ProcessFacts, Registry, RegistryLabels,
    RegistryRefused, SeriesKey,
};

const LOG: StatementLog = StatementLog::Off;

pub use perennial_core_model::core::defaults::FLEET_COUNT_LIMIT;

/// The time between two reads of the database. A scrape between two reads
/// renders the last read, so scrapes add no load on the database.
pub const FLEET_READ_INTERVAL: Duration = Duration::from_secs(15);

/// A queue and an execution class: the key of the class gauges.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClassKey {
    pub queue: String,
    pub execution: ExecutionMode,
}

/// How many entries wait in a class: the exact count, or a count that
/// passed [`FLEET_COUNT_LIMIT`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitingCount {
    Exactly(u64),
    PastLimit,
}

/// The age of the oldest due waiting entry of a class.
#[derive(Debug, Clone, PartialEq)]
pub struct ClassAge {
    pub class: ClassKey,
    pub age: Duration,
}

/// The work of a class that a worker can claim now. The count and the age come
/// from one statement, so work that waits always has an oldest entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DueWork {
    Nothing,
    Waits {
        count: WaitingCount,
        oldest: Duration,
    },
}

impl DueWork {
    /// How many entries are due.
    pub const fn count(self) -> WaitingCount {
        match self {
            Self::Nothing => WaitingCount::Exactly(0),
            Self::Waits { count, oldest: _ } => count,
        }
    }

    /// The age of the oldest due entry. `None`: no entry is due.
    pub const fn oldest(self) -> Option<Duration> {
        match self {
            Self::Nothing => None,
            Self::Waits { count: _, oldest } => Some(oldest),
        }
    }
}

/// The task counts of the fleet: the due entries, the entries that become due
/// later, and the counts of the other states.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueueTasksRead {
    pub due: Vec<(ClassKey, DueWork)>,
    /// The unclaimed entries whose due time is ahead: a retry in its backoff,
    /// or a delayed start.
    pub later: Vec<(ClassKey, WaitingCount)>,
    pub other: Vec<(ClassKey, LiveTaskStatus, u64)>,
    /// The entries that wait for a place of their run limit. They are in the
    /// waiting ones of `other` too.
    pub limit_lines: Vec<(ClassKey, u64)>,
    /// The begun attempts of each worker.
    pub seated: Vec<SeatedWork>,
    /// The caps, from the moment of `other`.
    pub caps: CapsRead,
}

/// The attempts or the turns that run on the seats of one mode of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeatedWork {
    pub worker_id: i32,
    pub execution: ExecutionMode,
    pub count: u64,
}

/// A cap on the claimed and begun entries, and how many it counts now. After a
/// cap was lowered, more can be in use than its limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapUse {
    pub limit: u64,
    pub in_use: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ClusterCap {
    #[default]
    NoCap,
    Capped(CapUse),
}

/// The caps of the queues by name, a queue with no cap left out, and the cap of
/// the cluster.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CapsRead {
    pub queues: Vec<(String, CapUse)>,
    pub cluster: ClusterCap,
}

/// The wake-ups by class: the due ones that wait, the claimed ones, and the ones
/// that wait for a place of their run limit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WakeUpBacklogRead {
    pub due: Vec<(ClassKey, DueWork)>,
    pub held: Vec<(ClassKey, u64)>,
    pub limit_lines: Vec<(ClassKey, u64)>,
    /// The turns of each worker: a claimed wake-up has a seat.
    pub seated: Vec<SeatedWork>,
}

/// The last run of a schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleRun {
    /// A schedule that code owns, by name.
    OwnedByCode { name: String, age: Duration },
    /// A schedule that data owns: the age of its last run. Data schedules
    /// count together.
    OwnedByData { age: Duration },
}

/// What one query gave.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryOutcome<T> {
    Answered { value: T, took: Duration },
    Failed { cause: String, took: Duration },
}

impl<T> QueryOutcome<T> {
    fn took(&self) -> Duration {
        match self {
            Self::Answered { took, .. } | Self::Failed { took, .. } => *took,
        }
    }

    fn answered(&self) -> Option<&T> {
        match self {
            Self::Answered { value, .. } => Some(value),
            Self::Failed { .. } => None,
        }
    }
}

/// Everything one read of the fleet gave.
#[derive(Debug, Clone, PartialEq)]
pub struct FleetReading {
    /// The queues that code declared.
    pub queue_names: Vec<String>,
    /// The schedules that code owns.
    pub code_schedule_names: Vec<String>,
    pub queue_tasks: QueryOutcome<QueueTasksRead>,
    pub oldest_waiting: QueryOutcome<Vec<ClassAge>>,
    pub wake_up_backlog: QueryOutcome<WakeUpBacklogRead>,
    pub workers: QueryOutcome<WorkerFactsRead>,
    pub workflows: QueryOutcome<Vec<(LiveWorkflowStatus, u64)>>,
    /// The open waits of each kind that has one.
    pub open_waits: QueryOutcome<Vec<(OpenWaitKind, u64)>>,
    pub schedules: QueryOutcome<Vec<ScheduleRun>>,
}

/// The queries of `reading` that did not answer, each with its cause.
pub fn failed_queries(reading: &FleetReading) -> Vec<(FleetQuery, String)> {
    fn cause_of<T>(outcome: &QueryOutcome<T>) -> Option<String> {
        match outcome {
            QueryOutcome::Answered { .. } => None,
            QueryOutcome::Failed { cause, .. } => Some(cause.clone()),
        }
    }
    let causes = [
        (FleetQuery::QueueTasks, cause_of(&reading.queue_tasks)),
        (FleetQuery::OldestWaiting, cause_of(&reading.oldest_waiting)),
        (
            FleetQuery::WakeUpBacklog,
            cause_of(&reading.wake_up_backlog),
        ),
        (FleetQuery::Workers, cause_of(&reading.workers)),
        (FleetQuery::Workflows, cause_of(&reading.workflows)),
        (FleetQuery::OpenWaits, cause_of(&reading.open_waits)),
        (FleetQuery::Schedules, cause_of(&reading.schedules)),
    ];
    causes
        .into_iter()
        .filter_map(|(query, cause)| cause.map(|cause| (query, cause)))
        .collect()
}

/// The failed queries of the reads, as totals since the collector started.
#[derive(Debug, Default)]
pub struct FleetErrors {
    totals: [AtomicU64; FleetQuery::ALL.len()],
}

impl FleetErrors {
    /// Counts one failed query.
    pub fn note(&self, query: FleetQuery) {
        let _before = self.totals[query.position() as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The total of `query`.
    pub fn total(&self, query: FleetQuery) -> u64 {
        self.totals[query.position() as usize].load(Ordering::Relaxed)
    }
}

// ---------------------------------------------------------------------------
// The reads
// ---------------------------------------------------------------------------

static READ_QUEUE_NAMES: TypedStatement = TypedStatement::new(
    "fleet_read_queue_names",
    "SELECT name FROM perennial.perennial_queues ORDER BY name",
    &[],
);

static READ_CODE_SCHEDULE_NAMES: TypedStatement = TypedStatement::new(
    "fleet_read_code_schedule_names",
    "SELECT n.name FROM perennial.perennial_schedule_names n \
     JOIN perennial.perennial_schedule_definitions d USING (schedule_name_id) \
     WHERE d.owner = 1 ORDER BY n.name",
    &[],
);

/// The waiting task entries (state 1) of each class: the due ones with the due
/// time of the oldest, and the ones that become due later. Two ranges of the
/// claim index for each route priority, each count stopped at the limit plus
/// one.
pub(crate) static READ_WAITING_TASKS: TypedStatement = TypedStatement::new(
    "fleet_read_waiting_tasks",
    "SELECT q.name AS queue, r.execution_mode AS mode, \
            coalesce(sum(d.n), 0)::int8 AS due, \
            extract(epoch FROM (perennial.perennial_now() - min(d.oldest)))::float8 AS age_seconds, \
            coalesce(sum(l.n), 0)::int8 AS later \
     FROM perennial.perennial_claim_routes r \
     JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
     LEFT JOIN perennial.perennial_route_priorities p ON p.route_id = r.route_id \
     LEFT JOIN LATERAL ( \
         SELECT count(*)::int8 AS n, min(x.due_at) AS oldest FROM ( \
             SELECT a.due_at FROM perennial.perennial_attempt_queue a \
             WHERE a.route_id = p.route_id AND a.priority = p.priority \
               AND a.claimed_at IS NULL AND a.parked_at IS NULL \
               AND a.due_at <= perennial.perennial_now() \
             ORDER BY a.due_at LIMIT $1) x) d ON true \
     LEFT JOIN LATERAL ( \
         SELECT count(*)::int8 AS n FROM ( \
             SELECT 1 FROM perennial.perennial_attempt_queue a \
             WHERE a.route_id = p.route_id AND a.priority = p.priority \
               AND a.claimed_at IS NULL AND a.parked_at IS NULL \
               AND a.due_at > perennial.perennial_now() \
             LIMIT $1) x) l ON true \
     WHERE r.kind = 1 GROUP BY 1, 2",
    &[ParameterType::Int8],
);

/// Two parts from one snapshot: the claimed, begun and stop-requested task
/// entries by worker with the parked, limit-waiting and arriving ones (part 1),
/// and the permits in use of each cap (part 2). The capacities of a pool sum to
/// its limit, or to the permits in use while more run than the limit. The queue
/// of the cluster cap is NULL.
///
/// The claimed entries come by the lease index and the others by the index of the
/// parked ones. No entry is both claimed and parked (CHECKs of the table), so each
/// counts once. One condition with OR has no index: it would read every waiting
/// entry too. A parked entry has no worker.
static READ_OTHER_TASKS: TypedStatement = TypedStatement::new(
    "fleet_read_other_tasks",
    "SELECT 1::int2 AS part, q.name AS queue, r.execution_mode AS mode, a.state AS state, \
            a.worker_id AS worker_id, count(*)::int8 AS counted, NULL::int8 AS cap \
     FROM ( \
         SELECT c.route_id, c.state, c.worker_id FROM perennial.perennial_attempt_queue c \
         WHERE c.claimed_at IS NOT NULL \
         UNION ALL \
         SELECT p.route_id, p.state, NULL::int4 FROM perennial.perennial_attempt_queue p \
         WHERE p.parked_at IS NOT NULL \
     ) a \
     JOIN perennial.perennial_claim_routes r ON r.route_id = a.route_id \
     JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
     GROUP BY q.name, r.execution_mode, a.state, a.worker_id \
     UNION ALL \
     SELECT 2::int2, q.name, NULL::int2, NULL::int2, NULL::int4, \
            sum(s.capacity - s.free)::int8, p.permit_limit::int8 \
     FROM perennial.perennial_queue_permit_pools p \
     JOIN perennial.perennial_queue_permit_stripes s ON s.pool_id = p.pool_id \
     LEFT JOIN perennial.perennial_queues q ON q.queue_id = p.queue_id \
     GROUP BY p.pool_id, q.name, p.permit_limit",
    &[],
);

/// The claimed wake-ups by worker, over the index of the claimed ones, and the
/// wake-ups in the lines of the run limits, whose worker is NULL.
static READ_HELD_WAKE_UPS: TypedStatement = TypedStatement::new(
    "fleet_read_held_wake_ups",
    "SELECT q.name AS queue, r.execution_mode AS mode, w.worker_id AS worker_id, \
            count(*)::int8 AS counted \
     FROM perennial.perennial_wake_up_queue w \
     JOIN perennial.perennial_claim_routes r ON r.route_id = w.route_id \
     JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
     WHERE w.worker_id IS NOT NULL GROUP BY 1, 2, 3 \
     UNION ALL \
     SELECT q.name, r.execution_mode, NULL::int4, count(*)::int8 \
     FROM perennial.perennial_run_limit_waiters x \
     JOIN perennial.perennial_wake_up_queue w ON w.workflow_run_id = x.subject_id \
     JOIN perennial.perennial_claim_routes r ON r.route_id = w.route_id \
     JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
     WHERE x.subject_kind = 2 GROUP BY 1, 2",
    &[],
);

/// The age of the oldest due waiting task entry of each class: one probe of
/// the claim index per route priority.
pub(crate) static READ_OLDEST_WAITING_TASK: TypedStatement = TypedStatement::new(
    "fleet_read_oldest_waiting_task",
    "SELECT q.name AS queue, r.execution_mode AS mode, \
            extract(epoch FROM (clock_timestamp() - min(o.due_at)))::float8 AS age_seconds \
     FROM perennial.perennial_claim_routes r \
     JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
     JOIN perennial.perennial_route_priorities p ON p.route_id = r.route_id \
     CROSS JOIN LATERAL ( \
         SELECT a.due_at FROM perennial.perennial_attempt_queue a \
         WHERE a.route_id = p.route_id AND a.priority = p.priority \
           AND a.claimed_at IS NULL AND a.parked_at IS NULL AND a.due_at <= clock_timestamp() \
         ORDER BY a.due_at LIMIT 1) o \
     WHERE r.kind = 1 GROUP BY 1, 2",
    &[],
);

/// The due waiting wake-ups of each class with the due time of the oldest: one
/// range of the claim index for each route priority, each count stopped at the
/// limit plus one. A run that sleeps has an entry that no worker can claim yet;
/// it is not counted. Each wake-up route has a priority from its registration,
/// so a class with no due wake-up answers 0.
static READ_WAITING_WAKE_UPS: TypedStatement = TypedStatement::new(
    "fleet_read_waiting_wake_ups",
    "SELECT q.name AS queue, r.execution_mode AS mode, sum(d.n)::int8 AS due, \
            extract(epoch FROM (perennial.perennial_now() - min(d.oldest)))::float8 AS age_seconds \
     FROM perennial.perennial_claim_routes r \
     JOIN perennial.perennial_queues q ON q.queue_id = r.queue_id \
     JOIN perennial.perennial_route_priorities p ON p.route_id = r.route_id \
     CROSS JOIN LATERAL ( \
         SELECT count(*)::int8 AS n, min(x.due_at) AS oldest FROM ( \
             SELECT w.due_at FROM perennial.perennial_wake_up_queue w \
             WHERE w.route_id = p.route_id AND w.priority = p.priority \
               AND w.claimed_at IS NULL AND w.parked_at IS NULL \
               AND w.due_at <= perennial.perennial_now() \
             ORDER BY w.due_at LIMIT $1) x) d \
     WHERE r.kind = 2 GROUP BY 1, 2",
    &[ParameterType::Int8],
);

static READ_OPEN_WORKFLOWS: TypedStatement = TypedStatement::new(
    "fleet_read_open_workflows",
    "SELECT state, count(*)::int8 AS counted FROM perennial.perennial_workflow_runs \
     WHERE ended_at IS NULL GROUP BY state",
    &[],
);

/// The open waits by step kind. The table holds one narrow row for each open
/// wait and no other row, so the count reads the table.
static READ_OPEN_WAITS: TypedStatement = TypedStatement::new(
    "fleet_read_open_waits",
    "SELECT kind, count(*)::int8 AS counted FROM perennial.perennial_workflow_run_open_waits \
     GROUP BY kind",
    &[],
);

static READ_SCHEDULE_RUNS: TypedStatement = TypedStatement::new(
    "fleet_read_schedule_runs",
    "SELECT n.name AS name, d.owner AS owner, \
            extract(epoch FROM (clock_timestamp() - s.last_fire_at))::float8 AS age_seconds \
     FROM perennial.perennial_schedule_state s \
     JOIN perennial.perennial_schedule_names n USING (schedule_name_id) \
     JOIN perennial.perennial_schedule_definitions d USING (schedule_name_id) \
     WHERE s.last_fire_at IS NOT NULL",
    &[],
);

/// Why one query of the fleet did not answer.
#[derive(Debug, thiserror::Error)]
enum QueryFailed {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Row(#[from] RowDecodeError),
    #[error(transparent)]
    Workers(#[from] WorkerFactsError),
    #[error("{statement}: {reason}")]
    Stored {
        statement: &'static str,
        reason: String,
    },
}

fn execution_of(statement: &'static str, code: i16) -> Result<ExecutionMode, QueryFailed> {
    perennial_core_store::broker::registries::stored_execution_mode(code).map_err(|error| {
        QueryFailed::Stored {
            statement,
            reason: error.to_string(),
        }
    })
}

/// The status of a stored attempt queue state, as the fleet shows it.
fn task_status_of(statement: &'static str, state_code: i16) -> Result<LiveTaskStatus, QueryFailed> {
    let stored = AttemptQueueState::from_db_code(state_code).ok_or(QueryFailed::Stored {
        statement,
        reason: format!("the attempt queue state {state_code} is no state"),
    })?;
    match stored.public_state_code() {
        TaskRunStateCode::Waiting => Ok(LiveTaskStatus::Waiting),
        TaskRunStateCode::WaitsForWorkflowRun => Ok(LiveTaskStatus::WaitsForWorkflowRun),
        TaskRunStateCode::Claimed => Ok(LiveTaskStatus::Claimed),
        TaskRunStateCode::Running => Ok(LiveTaskStatus::Running),
        TaskRunStateCode::Cancelling => Ok(LiveTaskStatus::Cancelling),
        TaskRunStateCode::Ended => Err(QueryFailed::Stored {
            statement,
            reason: "a live attempt entry is in no ended state".to_owned(),
        }),
    }
}

/// A count that a `count(*)` statement read, as the fleet reads it.
///
/// Errors: [`QueryFailed::Stored`] for a negative count: no row count is
/// negative, so the answer is corrupt and is not read as zero. Pure.
fn count_of(statement: &'static str, counted: i64) -> Result<u64, QueryFailed> {
    u64::try_from(counted).map_err(|_| QueryFailed::Stored {
        statement,
        reason: format!("the count {counted} is negative"),
    })
}

/// The occupant count of each child process of a worker snapshot, by mode.
/// None when a count is negative: no seat count is, so the snapshot is
/// corrupt and none of it is counted. Pure.
fn occupants_of(
    children: &[perennial_core_store::broker::ops::worker_facts::ChildProcessFacts],
) -> Option<Vec<(ExecutionMode, u64)>> {
    children
        .iter()
        .map(|child| {
            u64::try_from(child.occupants)
                .ok()
                .map(|count| (child.mode, count))
        })
        .collect()
}

fn waiting_count_of(statement: &'static str, counted: i64) -> Result<WaitingCount, QueryFailed> {
    match counted > FLEET_COUNT_LIMIT {
        true => Ok(WaitingCount::PastLimit),
        false => count_of(statement, counted).map(WaitingCount::Exactly),
    }
}

/// The age that a statement read in seconds. A finite negative age is the age
/// of an entry that its client clock dated ahead of the database clock, within
/// the allowed skew: it has age zero.
///
/// Errors: [`QueryFailed::Stored`] for an age that is not a number, not
/// finite, or does not fit a duration; it is not read as zero. Pure.
fn age_of(statement: &'static str, seconds: f64) -> Result<Duration, QueryFailed> {
    non_negative_age_seconds(seconds).map_err(|cause| QueryFailed::Stored {
        statement,
        reason: format!("the age {seconds} seconds is no duration: {cause}"),
    })
}

/// Runs `read`, and gives its outcome with its time.
async fn timed<T, Fut>(read: Fut) -> QueryOutcome<T>
where
    Fut: std::future::Future<Output = Result<T, QueryFailed>>,
{
    let started = Instant::now();
    let result = read.await;
    let took = started.elapsed();
    match result {
        Ok(value) => QueryOutcome::Answered { value, took },
        Err(error) => QueryOutcome::Failed {
            cause: error.to_string(),
            took,
        },
    }
}

async fn rows_of(
    pool: &CorePool,
    statement: &'static TypedStatement,
    parameter: Option<i64>,
) -> Result<Vec<perennial_core_db::db::Row>, QueryFailed> {
    let deadline = pool.caller_work_deadline();
    let mut connection = checkout_batch(pool, statement, deadline).await?;
    let rows = match parameter {
        Some(value) => {
            let bound = statement.bind().value(&value).finish();
            read_on(&mut connection, LOG, &bound, deadline).await
        }
        None => {
            let bound = statement.bind().finish();
            read_on(&mut connection, LOG, &bound, deadline).await
        }
    }
    .map_err(BrokerError::from)?;
    Ok(rows)
}

async fn read_names(
    pool: &CorePool,
    statement: &'static TypedStatement,
) -> Result<Vec<String>, QueryFailed> {
    let rows = rows_of(pool, statement, None).await?;
    let mut names = Vec::with_capacity(rows.len());
    for row in &rows {
        names.push(column::<String>(row, statement, "name")?);
    }
    Ok(names)
}

/// The class of a row with the columns `queue` and `mode`.
fn class_of(row: &Row, statement: &'static TypedStatement) -> Result<ClassKey, QueryFailed> {
    Ok(ClassKey {
        queue: column(row, statement, "queue")?,
        execution: execution_of(statement.name(), column(row, statement, "mode")?)?,
    })
}

/// The due work of a row with the columns `due` and `age_seconds`.
///
/// Errors: a row that does not decode, or a count and an age that do not go
/// together.
fn due_work_of(row: &Row, statement: &'static TypedStatement) -> Result<DueWork, QueryFailed> {
    let due: i64 = column(row, statement, "due")?;
    let age: Option<f64> = column(row, statement, "age_seconds")?;
    match (due, age) {
        (0, None) => Ok(DueWork::Nothing),
        (1.., Some(seconds)) => Ok(DueWork::Waits {
            count: waiting_count_of(statement.name(), due)?,
            oldest: age_of(statement.name(), seconds)?,
        }),
        (due, age) => Err(QueryFailed::Stored {
            statement: statement.name(),
            reason: format!("{due} due entries have the oldest age {age:?}"),
        }),
    }
}

async fn read_class_ages(
    pool: &CorePool,
    statement: &'static TypedStatement,
) -> Result<Vec<ClassAge>, QueryFailed> {
    let rows = rows_of(pool, statement, None).await?;
    let mut ages = Vec::with_capacity(rows.len());
    for row in &rows {
        ages.push(ClassAge {
            class: class_of(row, statement)?,
            age: age_of(statement.name(), column(row, statement, "age_seconds")?)?,
        });
    }
    Ok(ages)
}

async fn read_queue_tasks(pool: &CorePool) -> Result<QueueTasksRead, QueryFailed> {
    let statement = &READ_WAITING_TASKS;
    let mut read = QueueTasksRead::default();
    for row in &rows_of(pool, statement, Some(FLEET_COUNT_LIMIT + 1)).await? {
        let class = class_of(row, statement)?;
        let later: i64 = column(row, statement, "later")?;
        read.due.push((class.clone(), due_work_of(row, statement)?));
        read.later
            .push((class, waiting_count_of(statement.name(), later)?));
    }
    let statement = &READ_OTHER_TASKS;
    for row in &rows_of(pool, statement, None).await? {
        let part: i16 = column(row, statement, "part")?;
        match part {
            1 => add_held_tasks(&mut read, row)?,
            2 => add_cap(&mut read.caps, row)?,
            other => {
                return Err(QueryFailed::Stored {
                    statement: statement.name(),
                    reason: format!("the part {other} is not known"),
                })
            }
        }
    }
    Ok(read)
}

/// Adds `count` to the entry `key` of `counts`.
fn add_count<K: PartialEq>(counts: &mut Vec<(K, u64)>, key: K, count: u64) {
    match counts.iter_mut().find(|(held, _)| *held == key) {
        Some((_, total)) => *total += count,
        None => counts.push((key, count)),
    }
}

/// Adds `count` to the work of `worker_id` on its seats of the mode `execution`.
fn add_seated(seated: &mut Vec<SeatedWork>, worker_id: i32, execution: ExecutionMode, count: u64) {
    let of_the_mode =
        |work: &&mut SeatedWork| work.worker_id == worker_id && work.execution == execution;
    match seated.iter_mut().find(of_the_mode) {
        Some(work) => work.count += count,
        None => seated.push(SeatedWork {
            worker_id,
            execution,
            count,
        }),
    }
}

/// Adds one count of the live task entries. The rows of a class come once for
/// each worker.
fn add_held_tasks(read: &mut QueueTasksRead, row: &Row) -> Result<(), QueryFailed> {
    let statement = &READ_OTHER_TASKS;
    let class = class_of(row, statement)?;
    let state: i16 = column(row, statement, "state")?;
    let status = task_status_of(statement.name(), state)?;
    let counted: i64 = column(row, statement, "counted")?;
    let count = count_of(statement.name(), counted)?;
    let worker_id: Option<i32> = column(row, statement, "worker_id")?;
    if let (LiveTaskStatus::Running | LiveTaskStatus::Cancelling, Some(worker_id)) =
        (status, worker_id)
    {
        add_seated(&mut read.seated, worker_id, class.execution, count);
    }
    if state == AttemptQueueState::WaitsForLimitPlace.to_db_code() {
        add_count(&mut read.limit_lines, class.clone(), count);
    }
    let same =
        |(held, of, _): &&mut (ClassKey, LiveTaskStatus, u64)| *held == class && *of == status;
    match read.other.iter_mut().find(same) {
        Some((_, _, total)) => *total += count,
        None => read.other.push((class, status, count)),
    }
    Ok(())
}

/// Adds one cap. The row of the cluster has no queue.
fn add_cap(caps: &mut CapsRead, row: &Row) -> Result<(), QueryFailed> {
    let statement = &READ_OTHER_TASKS;
    let limit: i64 = column(row, statement, "cap")?;
    let in_use: i64 = column(row, statement, "counted")?;
    let cap = CapUse {
        limit: count_of(statement.name(), limit)?,
        in_use: count_of(statement.name(), in_use)?,
    };
    let queue: Option<String> = column(row, statement, "queue")?;
    match queue {
        Some(queue) => caps.queues.push((queue, cap)),
        None => caps.cluster = ClusterCap::Capped(cap),
    }
    Ok(())
}

async fn read_wake_up_backlog(pool: &CorePool) -> Result<WakeUpBacklogRead, QueryFailed> {
    let statement = &READ_WAITING_WAKE_UPS;
    let rows = rows_of(pool, statement, Some(FLEET_COUNT_LIMIT + 1)).await?;
    let due = rows
        .iter()
        .map(|row| Ok((class_of(row, statement)?, due_work_of(row, statement)?)))
        .collect::<Result<Vec<_>, QueryFailed>>()?;
    let mut read = WakeUpBacklogRead {
        due,
        ..WakeUpBacklogRead::default()
    };
    let statement = &READ_HELD_WAKE_UPS;
    for row in &rows_of(pool, statement, None).await? {
        let class = class_of(row, statement)?;
        let counted: i64 = column(row, statement, "counted")?;
        let count = count_of(statement.name(), counted)?;
        let worker_id: Option<i32> = column(row, statement, "worker_id")?;
        match worker_id {
            Some(worker_id) => {
                add_seated(&mut read.seated, worker_id, class.execution, count);
                add_count(&mut read.held, class, count);
            }
            None => add_count(&mut read.limit_lines, class, count),
        }
    }
    Ok(read)
}

async fn read_open_workflows(
    pool: &CorePool,
) -> Result<Vec<(LiveWorkflowStatus, u64)>, QueryFailed> {
    let statement = &READ_OPEN_WORKFLOWS;
    let rows = rows_of(pool, statement, None).await?;
    let mut counts = Vec::with_capacity(rows.len());
    for row in &rows {
        let code: i16 = column(row, statement, "state")?;
        let counted: i64 = column(row, statement, "counted")?;
        let status = match WorkflowRunState::from_db_code(code) {
            Some(WorkflowRunState::Active) => LiveWorkflowStatus::Active,
            Some(WorkflowRunState::Paused) => LiveWorkflowStatus::Paused,
            Some(WorkflowRunState::Quarantined) => LiveWorkflowStatus::Quarantined,
            Some(WorkflowRunState::QuarantinedWhilePaused) => {
                LiveWorkflowStatus::QuarantinedWhilePaused
            }
            Some(WorkflowRunState::Ending) => LiveWorkflowStatus::Ending,
            Some(WorkflowRunState::QuarantinedWhileEnding) => {
                LiveWorkflowStatus::QuarantinedWhileEnding
            }
            Some(
                WorkflowRunState::Completed
                | WorkflowRunState::Failed
                | WorkflowRunState::Cancelled
                | WorkflowRunState::Expired,
            )
            | None => {
                return Err(QueryFailed::Stored {
                    statement: statement.name(),
                    reason: format!("the open workflow run state {code} is no open state"),
                })
            }
        };
        counts.push((status, count_of(statement.name(), counted)?));
    }
    Ok(counts)
}

/// The wait kind of a stored step kind. `None`: no step of the kind waits.
/// Pure.
fn open_wait_kind_of(kind: WorkflowStepKind) -> Option<OpenWaitKind> {
    match kind {
        WorkflowStepKind::Sleep => Some(OpenWaitKind::Sleep),
        WorkflowStepKind::SignalWait => Some(OpenWaitKind::SignalWait),
        WorkflowStepKind::WaitForFirst => Some(OpenWaitKind::WaitForFirst),
        WorkflowStepKind::WaitForAll => Some(OpenWaitKind::WaitForAll),
        WorkflowStepKind::StopSteps => Some(OpenWaitKind::StopSteps),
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
        | WorkflowStepKind::Start => None,
    }
}

async fn read_open_waits(pool: &CorePool) -> Result<Vec<(OpenWaitKind, u64)>, QueryFailed> {
    let statement = &READ_OPEN_WAITS;
    let rows = rows_of(pool, statement, None).await?;
    let mut counts = Vec::with_capacity(rows.len());
    for row in &rows {
        let code: i16 = column(row, statement, "kind")?;
        let counted: i64 = column(row, statement, "counted")?;
        let kind = WorkflowStepKind::from_db_code(code)
            .and_then(open_wait_kind_of)
            .ok_or_else(|| QueryFailed::Stored {
                statement: statement.name(),
                reason: format!("the open wait kind {code} is no step kind that waits"),
            })?;
        counts.push((kind, count_of(statement.name(), counted)?));
    }
    Ok(counts)
}

async fn read_schedule_runs(pool: &CorePool) -> Result<Vec<ScheduleRun>, QueryFailed> {
    let statement = &READ_SCHEDULE_RUNS;
    let rows = rows_of(pool, statement, None).await?;
    let mut runs = Vec::with_capacity(rows.len());
    let mut newest_data: Option<Duration> = None;
    for row in &rows {
        let age = age_of(statement.name(), column(row, statement, "age_seconds")?)?;
        let owner: i16 = column(row, statement, "owner")?;
        match owner {
            1 => runs.push(ScheduleRun::OwnedByCode {
                name: column(row, statement, "name")?,
                age,
            }),
            2 => newest_data = Some(newest_data.map_or(age, |held| held.min(age))),
            other => {
                return Err(QueryFailed::Stored {
                    statement: statement.name(),
                    reason: format!("the schedule owner {other} is no owner"),
                })
            }
        }
    }
    if let Some(age) = newest_data {
        runs.push(ScheduleRun::OwnedByData { age });
    }
    Ok(runs)
}

/// One read of the fleet: each query once, each timed. The label names come
/// first; when they cannot be read, every query fails with that cause.
pub async fn read_fleet(pool: &CorePool) -> FleetReading {
    let names = timed(async {
        let queues = read_names(pool, &READ_QUEUE_NAMES).await?;
        let schedules = read_names(pool, &READ_CODE_SCHEDULE_NAMES).await?;
        Ok((queues, schedules))
    })
    .await;
    let (queue_names, code_schedule_names) = match names {
        QueryOutcome::Answered { value, .. } => value,
        QueryOutcome::Failed { cause, took } => return all_failed(&cause, took),
    };
    FleetReading {
        queue_names,
        code_schedule_names,
        queue_tasks: timed(read_queue_tasks(pool)).await,
        oldest_waiting: timed(read_class_ages(pool, &READ_OLDEST_WAITING_TASK)).await,
        wake_up_backlog: timed(read_wake_up_backlog(pool)).await,
        workers: timed(async { Ok(read_worker_facts(pool, LOG).await?) }).await,
        workflows: timed(read_open_workflows(pool)).await,
        open_waits: timed(read_open_waits(pool)).await,
        schedules: timed(read_schedule_runs(pool)).await,
    }
}

fn failed<T>(cause: &str, took: Duration) -> QueryOutcome<T> {
    QueryOutcome::Failed {
        cause: cause.to_owned(),
        took,
    }
}

fn all_failed(cause: &str, took: Duration) -> FleetReading {
    FleetReading {
        queue_names: Vec::new(),
        code_schedule_names: Vec::new(),
        queue_tasks: failed(cause, took),
        oldest_waiting: failed(cause, took),
        wake_up_backlog: failed(cause, took),
        workers: failed(cause, took),
        workflows: failed(cause, took),
        open_waits: failed(cause, took),
        schedules: failed(cause, took),
    }
}

// ---------------------------------------------------------------------------
// The render
// ---------------------------------------------------------------------------

type QueueLabel = DeclaredValue<QueueName>;
type ScheduleLabel = DeclaredValue<ScheduleName>;

/// The handles of every metric of the fleet collector.
struct FleetHandles {
    queue_tasks: Gauge<(QueueLabel, ExecutionMode, LiveTaskStatus)>,
    waiting_more_than: Gauge<(QueueLabel, ExecutionMode)>,
    oldest_waiting: Gauge<(QueueLabel, ExecutionMode)>,
    wake_ups_waiting: Gauge<(QueueLabel, ExecutionMode)>,
    wake_ups_oldest: Gauge<(QueueLabel, ExecutionMode)>,
    workers: Gauge<(FleetWorkerState,)>,
    telemetry_down: Gauge<()>,
    seats: Gauge<(ExecutionMode,)>,
    seats_in_use: Gauge<(ExecutionMode,)>,
    unserved: Gauge<(QueueLabel, ExecutionMode)>,
    workflows: Gauge<(LiveWorkflowStatus,)>,
    open_waits: Gauge<(OpenWaitKind,)>,
    schedule_age: Gauge<(ScheduleLabel,)>,
    query_duration: Histogram<(FleetQuery,)>,
    query_errors: Counter<(FleetQuery,)>,
    query_failed: Gauge<(FleetQuery,)>,
}

impl FleetHandles {
    fn of(registry: &Registry) -> Result<Self, HandleRefused> {
        Ok(Self {
            queue_tasks: registry.gauge(MetricId::QueueTasks)?,
            waiting_more_than: registry.gauge(MetricId::QueueWaitingMoreThan)?,
            oldest_waiting: registry.gauge(MetricId::QueueOldestWaitingAge)?,
            wake_ups_waiting: registry.gauge(MetricId::WorkflowWakeUpsWaiting)?,
            wake_ups_oldest: registry.gauge(MetricId::WorkflowWakeUpsOldestWaitingAge)?,
            workers: registry.gauge(MetricId::FleetWorkers)?,
            telemetry_down: registry.gauge(MetricId::FleetWorkersTelemetryDown)?,
            seats: registry.gauge(MetricId::FleetSeats)?,
            seats_in_use: registry.gauge(MetricId::FleetSeatsInUse)?,
            unserved: registry.gauge(MetricId::FleetUnservedClasses)?,
            workflows: registry.gauge(MetricId::Workflows)?,
            open_waits: registry.gauge(MetricId::WorkflowOpenWaits)?,
            schedule_age: registry.gauge(MetricId::ScheduleLastRunAge)?,
            query_duration: registry.histogram(MetricId::FleetQueryDuration)?,
            query_errors: registry.counter(MetricId::FleetQueryErrors)?,
            query_failed: registry.gauge(MetricId::FleetQueryFailed)?,
        })
    }
}

/// The text of `/metrics` for `reading`, with the failed-query totals of
/// `errors`.
///
/// Errors: [`RegistryRefused`] never happens for the metrics of the fleet
/// collector; it is returned for a registry that refuses them, so the
/// caller answers a failure and not a wrong text.
pub fn render_fleet(
    reading: &FleetReading,
    errors: &FleetErrors,
) -> Result<String, RegistryRefused> {
    let queues = DeclaredNames::<QueueName>::new(reading.queue_names.clone()).declared;
    let schedules =
        DeclaredNames::<ScheduleName>::new(reading.code_schedule_names.clone()).declared;
    let labels = RegistryLabels {
        tasks: DeclaredNames::<TaskName>::none(),
        queues,
        workflows: DeclaredNames::<WorkflowName>::none(),
        schedules,
        error_codes: ErrorCodeValues::none(),
        process: ProcessFacts::NotAWorker,
    };
    let metrics: Vec<MetricId> = MetricId::ALL
        .into_iter()
        .filter(|metric| metric.spec().recorder == Recorder::FleetCollector)
        .collect();
    let registry = Registry::new(&metrics, labels)?;
    let handles = match FleetHandles::of(&registry) {
        Ok(handles) => handles,
        Err(refused) => panic!("a fleet registry holds the fleet metrics: {refused}"),
    };
    record_queries(&handles, reading, errors);
    record_tasks(&handles, &registry, reading);
    record_workers(&handles, &registry, reading);
    record_workflows_and_schedules(&handles, &registry, reading);
    Ok(render(&registry))
}

fn record_queries(handles: &FleetHandles, reading: &FleetReading, errors: &FleetErrors) {
    let outcomes = [
        (
            FleetQuery::QueueTasks,
            reading.queue_tasks.took(),
            reading.queue_tasks.answered().is_some(),
        ),
        (
            FleetQuery::OldestWaiting,
            reading.oldest_waiting.took(),
            reading.oldest_waiting.answered().is_some(),
        ),
        (
            FleetQuery::WakeUpBacklog,
            reading.wake_up_backlog.took(),
            reading.wake_up_backlog.answered().is_some(),
        ),
        (
            FleetQuery::Workers,
            reading.workers.took(),
            reading.workers.answered().is_some(),
        ),
        (
            FleetQuery::Workflows,
            reading.workflows.took(),
            reading.workflows.answered().is_some(),
        ),
        (
            FleetQuery::OpenWaits,
            reading.open_waits.took(),
            reading.open_waits.answered().is_some(),
        ),
        (
            FleetQuery::Schedules,
            reading.schedules.took(),
            reading.schedules.answered().is_some(),
        ),
    ];
    for (query, took, answered) in outcomes {
        let _timed = handles.query_duration.observe((query,), took);
        let _failed = handles
            .query_failed
            .set((query,), if answered { 0.0 } else { 1.0 });
    }
    let coverage_inputs = reading.oldest_waiting.answered().is_some()
        && reading.wake_up_backlog.answered().is_some()
        && reading.workers.answered().is_some();
    let _coverage = handles.query_failed.set(
        (FleetQuery::ClassCoverage,),
        if coverage_inputs { 0.0 } else { 1.0 },
    );
    for query in FleetQuery::ALL {
        let _total = handles.query_errors.add((query,), errors.total(query));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitingTotal {
    Exact(u64),
    MoreThan(u64),
}

impl WaitingTotal {
    fn of_count(count: WaitingCount) -> Self {
        match count {
            WaitingCount::Exactly(waiting) => Self::Exact(waiting),
            WaitingCount::PastLimit => Self::MoreThan(FLEET_COUNT_LIMIT as u64),
        }
    }

    fn plus(self, other: Self) -> Self {
        match (self, other) {
            (Self::Exact(left), Self::Exact(right)) => Self::Exact(left.saturating_add(right)),
            (
                Self::Exact(left) | Self::MoreThan(left),
                Self::Exact(right) | Self::MoreThan(right),
            ) => Self::MoreThan(left.saturating_add(right)),
        }
    }
}

/// Combines entries whose label sets map to the same [`SeriesKey`] (such as
/// multiple undeclared queue or schedule names collapsing onto the fallback
/// label) using `combine`, preserving first-seen series order. Pure.
fn combined_series<K: LabelSet, V>(
    entries: impl IntoIterator<Item = (K, V)>,
    mut combine: impl FnMut(V, V) -> V,
) -> Vec<(K, V)> {
    let mut positions: HashMap<SeriesKey, usize> = HashMap::new();
    let mut series: Vec<(K, Option<V>)> = Vec::new();
    for (labels, value) in entries {
        let key = labels.key();
        if let Some(&pos) = positions.get(&key) {
            let prev = series[pos]
                .1
                .take()
                .expect("every recorded series slot holds a value");
            series[pos].1 = Some(combine(prev, value));
        } else {
            positions.insert(key, series.len());
            series.push((labels, Some(value)));
        }
    }
    series
        .into_iter()
        .map(|(labels, value)| (labels, value.expect("every series slot holds a value")))
        .collect()
}

fn queue_label(registry: &Registry, class: &ClassKey) -> QueueLabel {
    registry.labels().queues.value_of(&class.queue)
}

fn record_queue_task_totals(handles: &FleetHandles, registry: &Registry, read: &QueueTasksRead) {
    // The status `WAITING` holds the due entries and the ones due later.
    let unclaimed = read
        .due
        .iter()
        .map(|(class, work)| (class, work.count()))
        .chain(read.later.iter().map(|(class, count)| (class, *count)));
    let waiting_entries = unclaimed
        .map(|(class, count)| {
            (
                (queue_label(registry, class), class.execution),
                WaitingTotal::of_count(count),
            )
        })
        .chain(read.other.iter().filter_map(|(class, status, counted)| {
            if *status != LiveTaskStatus::Waiting {
                return None;
            }
            let total = if *counted > FLEET_COUNT_LIMIT as u64 {
                WaitingTotal::MoreThan(FLEET_COUNT_LIMIT as u64)
            } else {
                WaitingTotal::Exact(*counted)
            };
            Some(((queue_label(registry, class), class.execution), total))
        }));
    for ((label, execution), total) in combined_series(waiting_entries, WaitingTotal::plus) {
        match total {
            WaitingTotal::Exact(count) => {
                let _set = handles
                    .queue_tasks
                    .set((label, execution, LiveTaskStatus::Waiting), count as f64);
            }
            WaitingTotal::MoreThan(bound) => {
                let _set = handles
                    .waiting_more_than
                    .set((label, execution), bound as f64);
            }
        }
    }
    let other_entries = read.other.iter().filter_map(|(class, status, counted)| {
        if *status == LiveTaskStatus::Waiting {
            return None;
        }
        Some((
            (queue_label(registry, class), class.execution, *status),
            *counted,
        ))
    });
    for ((label, execution, status), count) in combined_series(other_entries, u64::saturating_add) {
        let _set = handles
            .queue_tasks
            .set((label, execution, status), count as f64);
    }
}

fn record_tasks(handles: &FleetHandles, registry: &Registry, reading: &FleetReading) {
    if let Some(read) = reading.queue_tasks.answered() {
        record_queue_task_totals(handles, registry, read);
    }
    if let Some(ages) = reading.oldest_waiting.answered() {
        let entries = ages.iter().map(|entry| {
            (
                (queue_label(registry, &entry.class), entry.class.execution),
                entry.age,
            )
        });
        for ((label, execution), age) in combined_series(entries, Duration::max) {
            let _set = handles
                .oldest_waiting
                .set((label, execution), age.as_secs_f64());
        }
    }
    if let Some(read) = reading.wake_up_backlog.answered() {
        let waiting_entries = read.due.iter().map(|(class, work)| {
            let add = match work.count() {
                WaitingCount::Exactly(waiting) => waiting,
                WaitingCount::PastLimit => FLEET_COUNT_LIMIT as u64,
            };
            ((queue_label(registry, class), class.execution), add)
        });
        for ((label, execution), total) in combined_series(waiting_entries, u64::saturating_add) {
            let _set = handles
                .wake_ups_waiting
                .set((label, execution), total as f64);
        }
        let age_entries = read.due.iter().filter_map(|(class, work)| {
            let labels = (queue_label(registry, class), class.execution);
            work.oldest().map(|age| (labels, age))
        });
        for ((label, execution), age) in combined_series(age_entries, Duration::max) {
            let _set = handles
                .wake_ups_oldest
                .set((label, execution), age.as_secs_f64());
        }
    }
}

/// The state of a live worker row of `reported`: a drain request makes it
/// draining, a slot that is down makes it degraded.
fn worker_state_of(state: WorkerStateOfRow, seats_down: u32) -> Option<FleetWorkerState> {
    match (state, seats_down) {
        (WorkerStateOfRow::DeclaredDead { .. } | WorkerStateOfRow::Stopped { .. }, _) => None,
        (WorkerStateOfRow::DrainRequested { .. }, _) => Some(FleetWorkerState::Draining),
        (WorkerStateOfRow::Live, 0) => Some(FleetWorkerState::Serving),
        (WorkerStateOfRow::Live, _) => Some(FleetWorkerState::Degraded),
    }
}

/// The totals of the live workers of one read.
#[derive(Debug, Default)]
struct WorkerTotals {
    /// The live workers in each state, by the position of the state.
    states: [u64; FleetWorkerState::ALL.len()],
    telemetry_down: f64,
    seats: [u64; 3],
    in_use: [u64; 3],
    /// The workers that claim work: each live one with no drain request.
    claiming: Vec<LiveWorker>,
}

impl WorkerTotals {
    fn count_state(&mut self, state: FleetWorkerState) {
        let count = &mut self.states[state.position() as usize];
        *count = count.saturating_add(1);
    }

    fn add_worker(&mut self, facts: &perennial_core_store::broker::ops::worker_facts::WorkerFacts) {
        let Some(state) = worker_state_of(facts.state, facts.snapshot.seats.down) else {
            return;
        };
        self.count_state(state);
        if facts.snapshot.telemetry == TelemetryState::Down {
            self.telemetry_down += 1.0;
        }
        let seats = facts.snapshot.seats;
        let per_class = [seats.isolated, seats.shared_async, seats.shared_thread];
        for (index, count) in per_class.into_iter().enumerate() {
            self.seats[index] += u64::from(count);
        }
        match occupants_of(&facts.snapshot.child_processes) {
            Some(occupants) => {
                for (mode, count) in occupants {
                    let index = match mode {
                        ExecutionMode::Isolated => 0,
                        ExecutionMode::SharedAsync => 1,
                        ExecutionMode::SharedThread => 2,
                    };
                    self.in_use[index] += count;
                }
            }
            None => {
                tracing::error!(
                    worker_id = %facts.worker_id,
                    "a worker snapshot holds a negative occupant count; its in-use counts are \
                     not counted"
                );
            }
        }
        match state {
            FleetWorkerState::Serving | FleetWorkerState::Degraded => {
                self.claiming.push(claiming_worker_of(facts));
            }
            FleetWorkerState::Draining => {}
        }
    }
}

/// The worker of `facts` as the class coverage judges it. Pure.
fn claiming_worker_of(
    facts: &perennial_core_store::broker::ops::worker_facts::WorkerFacts,
) -> LiveWorker {
    let snapshot = &facts.snapshot;
    let serving_modes: Vec<ExecutionMode> = snapshot
        .child_processes
        .iter()
        .filter(|child| child.state == ChildState::Serving)
        .map(|child| child.mode)
        .collect();
    LiveWorker {
        worker_id: facts.worker_id.to_string(),
        snapshot_at: snapshot.snapshot_at,
        queues: snapshot.queues.iter().cloned().collect(),
        budgets: ExecutionClassBudgets::from_seat_counts(
            u64::from(snapshot.seats.isolated),
            u64::from(snapshot.seats.shared_async),
            u64::from(snapshot.seats.shared_thread),
            u64::from(snapshot.seats.down),
            &serving_modes,
        ),
    }
}

/// The worker gauges of an answered workers query. Each state and each
/// execution class has a series at each read: a state with no live worker
/// is 0, so a read with no live worker gives three series at 0 and not
/// none. A failed workers query sets no worker gauge.
fn record_workers(handles: &FleetHandles, registry: &Registry, reading: &FleetReading) {
    let Some(read) = reading.workers.answered() else {
        return;
    };
    let mut totals = WorkerTotals::default();
    for worker in read.reported() {
        totals.add_worker(worker);
    }
    for not_reported in read.not_yet_reported() {
        if let Some(state) = worker_state_of(not_reported.state, 0) {
            totals.count_state(state);
        }
    }
    for state in FleetWorkerState::ALL {
        let count = totals.states[state.position() as usize];
        let _set = handles.workers.set((state,), count as f64);
    }
    let _down = handles.telemetry_down.set((), totals.telemetry_down);
    for (index, execution) in ExecutionMode::ALL.into_iter().enumerate() {
        let _seats = handles.seats.set((execution,), totals.seats[index] as f64);
        let _in_use = handles
            .seats_in_use
            .set((execution,), totals.in_use[index] as f64);
    }
    record_unserved(handles, registry, reading, &totals.claiming);
}

/// 1 for each class with a due waiting task or a due wake-up that no worker of
/// `claiming` can take, 0 for each other class with one: the class has an oldest
/// due entry in the reading.
fn record_unserved(
    handles: &FleetHandles,
    registry: &Registry,
    reading: &FleetReading,
    claiming: &[LiveWorker],
) {
    let (Some(tasks), Some(wake_ups)) = (
        reading.oldest_waiting.answered(),
        reading.wake_up_backlog.answered(),
    ) else {
        return;
    };
    let due_tasks = tasks.iter().map(|oldest| &oldest.class);
    let due_wake_ups = wake_ups
        .due
        .iter()
        .filter_map(|(class, work)| work.oldest().map(|_age| class));
    let due: BTreeSet<&ClassKey> = due_tasks.chain(due_wake_ups).collect();
    let unserved_entries = due.into_iter().map(|class| {
        let unserved = match stream_coverage(&class.queue, class.execution, claiming) {
            Ok(StreamCoverageState::Served { .. }) => 0,
            Ok(StreamCoverageState::NoCapacity { .. } | StreamCoverageState::Unserved) => 1,
            Err(refused) => panic!("the seats of at most 10,000 workers fit in 64 bits: {refused}"),
        };
        ((queue_label(registry, class), class.execution), unserved)
    });
    for ((label, execution), total) in combined_series(unserved_entries, u64::saturating_add) {
        let _set = handles.unserved.set((label, execution), total as f64);
    }
}

fn record_workflows_and_schedules(
    handles: &FleetHandles,
    registry: &Registry,
    reading: &FleetReading,
) {
    if let Some(counts) = reading.workflows.answered() {
        for (status, counted) in counts {
            let _set = handles.workflows.set((*status,), *counted as f64);
        }
    }
    if let Some(counts) = reading.open_waits.answered() {
        for kind in OpenWaitKind::ALL {
            let open = counts
                .iter()
                .find(|(counted, _)| *counted == kind)
                .map_or(0, |(_, open)| *open);
            let _set = handles.open_waits.set((kind,), open as f64);
        }
    }
    if let Some(runs) = reading.schedules.answered() {
        let schedules = &registry.labels().schedules;
        let entries = runs.iter().map(|run| match run {
            ScheduleRun::OwnedByCode { name, age } => ((schedules.value_of(name),), *age),
            ScheduleRun::OwnedByData { age } => ((schedules.data_schedule(),), *age),
        });
        for ((label,), age) in combined_series(entries, Duration::max) {
            let _set = handles.schedule_age.set((label,), age.as_secs_f64());
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;
    use perennial_core_store::broker::ops::worker_facts::{
        SeatFacts, SnapshotFacts, WorkerEntry, WorkerFacts,
    };
    use perennial_core_store::broker::worker_state::HandlerChildSnapshotState;

    fn answered<T>(value: T) -> QueryOutcome<T> {
        QueryOutcome::Answered {
            value,
            took: Duration::from_millis(3),
        }
    }

    fn class(queue: &str, execution: ExecutionMode) -> ClassKey {
        ClassKey {
            queue: queue.to_owned(),
            execution,
        }
    }

    /// The oldest due task of a class, which became due `seconds` ago.
    fn due_for(seconds: u64, queue: &str, execution: ExecutionMode) -> ClassAge {
        ClassAge {
            class: class(queue, execution),
            age: Duration::from_secs(seconds),
        }
    }

    fn worker(state: WorkerStateOfRow, seats_down: u32, queues: &[&str]) -> WorkerFacts {
        WorkerFacts {
            worker_id: 1,
            state,
            started_at: Utc::now(),
            last_beat_at: Utc::now(),
            snapshot: SnapshotFacts {
                snapshot_at: Utc::now(),
                hostname: "host".to_owned(),
                pid: 1,
                profile: None,
                memory_bytes: None,
                children_memory_bytes: None,
                cpu_millicores: None,
                children_cpu_millicores: None,
                attempts_running: 0,
                attempts_claimed: 0,
                wake_ups_running: 0,
                seats: SeatFacts {
                    isolated: 2,
                    shared_async: 0,
                    shared_thread: 0,
                    down: seats_down,
                },
                telemetry: TelemetryState::Serving,
                handler_child: HandlerChildSnapshotState::Off,
                queues: queues.iter().map(|queue| (*queue).to_owned()).collect(),
                tasks_without_body: Vec::new(),
                tasks_without_body_count: 0,
                child_processes: Vec::new(),
                child_process_count: 0,
                app_databases_without_listen: Vec::new(),
            },
        }
    }

    fn due_work(count: WaitingCount, oldest_seconds: u64) -> DueWork {
        DueWork::Waits {
            count,
            oldest: Duration::from_secs(oldest_seconds),
        }
    }

    fn queue_tasks() -> QueueTasksRead {
        QueueTasksRead {
            due: vec![
                (
                    class("default", ExecutionMode::Isolated),
                    due_work(WaitingCount::Exactly(4), 90),
                ),
                (
                    class("reports", ExecutionMode::Isolated),
                    due_work(WaitingCount::PastLimit, 5),
                ),
            ],
            later: vec![(
                class("default", ExecutionMode::Isolated),
                WaitingCount::Exactly(3),
            )],
            other: vec![(
                class("default", ExecutionMode::Isolated),
                LiveTaskStatus::Running,
                2,
            )],
            ..QueueTasksRead::default()
        }
    }

    fn reading() -> FleetReading {
        FleetReading {
            queue_names: vec!["default".to_owned(), "reports".to_owned()],
            code_schedule_names: vec!["nightly".to_owned()],
            queue_tasks: answered(queue_tasks()),
            oldest_waiting: answered(vec![
                due_for(90, "default", ExecutionMode::Isolated),
                due_for(5, "reports", ExecutionMode::Isolated),
            ]),
            wake_up_backlog: answered(WakeUpBacklogRead::default()),
            workers: answered(WorkerFactsRead {
                workers: vec![
                    worker(WorkerStateOfRow::Live, 0, &["default"]),
                    worker(WorkerStateOfRow::Live, 1, &["default"]),
                    worker(
                        WorkerStateOfRow::DrainRequested {
                            requested_at: Utc::now(),
                        },
                        0,
                        &["default"],
                    ),
                    worker(
                        WorkerStateOfRow::DeclaredDead {
                            dead_at: Utc::now(),
                        },
                        0,
                        &["default"],
                    ),
                ]
                .into_iter()
                .map(WorkerEntry::Reported)
                .collect(),
            }),
            workflows: answered(vec![
                (LiveWorkflowStatus::Active, 3),
                (LiveWorkflowStatus::QuarantinedWhilePaused, 1),
            ]),
            open_waits: answered(vec![
                (OpenWaitKind::WaitForFirst, 4),
                (OpenWaitKind::Sleep, 2),
            ]),
            schedules: answered(vec![
                ScheduleRun::OwnedByCode {
                    name: "nightly".to_owned(),
                    age: Duration::from_secs(60),
                },
                ScheduleRun::OwnedByData {
                    age: Duration::from_secs(5),
                },
            ]),
        }
    }

    fn text_of(reading: &FleetReading) -> String {
        render_fleet(reading, &FleetErrors::default()).expect("the fleet registry builds")
    }

    #[test]
    fn a_read_that_answered_renders_its_gauges_with_the_names_of_the_catalog() {
        let text = text_of(&reading());

        assert!(text.contains(
            "perennial_queue_tasks{queue=\"default\",execution=\"ISOLATED\",status=\"WAITING\"} 7\n"
        ));
        assert!(text.contains(
            "perennial_queue_tasks{queue=\"default\",execution=\"ISOLATED\",status=\"RUNNING\"} 2\n"
        ));
        assert!(text
            .contains("perennial_queue_oldest_waiting_age_seconds{queue=\"default\",execution=\"ISOLATED\"} 90\n"));
        assert!(text.contains("perennial_workflows{status=\"QUARANTINED_WHILE_PAUSED\"} 1\n"));
        assert!(text.contains("perennial_fleet_query_failed{query=\"queue_tasks\"} 0\n"));
        assert!(!text.contains("perennial_exporter"));
        assert!(!text.contains("perennial_schema_version"));
    }

    #[test]
    fn a_waiting_count_past_the_limit_is_the_more_than_gauge_and_no_waiting_series() {
        let text = text_of(&reading());

        assert!(text.contains(
            "perennial_queue_waiting_more_than{queue=\"reports\",execution=\"ISOLATED\"} 100000\n"
        ));
        assert!(!text.contains(
            "perennial_queue_tasks{queue=\"reports\",execution=\"ISOLATED\",status=\"WAITING\"}"
        ));
    }

    #[test]
    fn the_live_workers_count_by_state_and_a_dead_worker_counts_nowhere() {
        let text = text_of(&reading());

        assert!(text.contains("perennial_fleet_workers{state=\"serving\"} 1\n"));
        assert!(text.contains("perennial_fleet_workers{state=\"degraded\"} 1\n"));
        assert!(text.contains("perennial_fleet_workers{state=\"draining\"} 1\n"));
        assert!(text.contains("perennial_fleet_seats{execution=\"ISOLATED\"} 6\n"));
    }

    /// An answered workers query writes every state: a state with no live
    /// worker is 0, also when no worker is live. A failed workers query
    /// writes no state.
    #[test]
    fn every_worker_state_is_written_and_a_state_with_no_live_worker_is_zero() {
        let mut no_worker = reading();
        no_worker.workers = answered(WorkerFactsRead {
            workers: Vec::new(),
        });
        let mut one_serving = reading();
        one_serving.workers = answered(WorkerFactsRead {
            workers: vec![WorkerEntry::Reported(worker(
                WorkerStateOfRow::Live,
                0,
                &["default"],
            ))],
        });
        let mut failed = reading();
        failed.workers = QueryOutcome::Failed {
            cause: "time limit".to_owned(),
            took: Duration::from_secs(1),
        };

        let none_text = text_of(&no_worker);
        let one_text = text_of(&one_serving);
        let failed_text = text_of(&failed);

        for state in ["serving", "degraded", "draining"] {
            let zero = format!("perennial_fleet_workers{{state=\"{state}\"}} 0\n");
            assert!(none_text.contains(&zero), "{zero}{none_text}");
        }
        assert!(one_text.contains("perennial_fleet_workers{state=\"serving\"} 1\n"));
        assert!(one_text.contains("perennial_fleet_workers{state=\"degraded\"} 0\n"));
        assert!(one_text.contains("perennial_fleet_workers{state=\"draining\"} 0\n"));
        assert!(
            !failed_text.contains("perennial_fleet_workers{"),
            "{failed_text}"
        );
    }

    /// An answered open waits query writes every kind, so an alert on a kind
    /// has a series before its first wait. A failed query writes none.
    #[test]
    fn every_kind_of_wait_is_written_and_a_kind_with_no_open_wait_is_zero() {
        let text = text_of(&reading());
        let mut failed = reading();
        failed.open_waits = QueryOutcome::Failed {
            cause: "time limit".to_owned(),
            took: Duration::from_secs(1),
        };

        for (kind, open) in [
            ("SLEEP", 2),
            ("SIGNAL_WAIT", 0),
            ("WAIT_FOR_FIRST", 4),
            ("WAIT_FOR_ALL", 0),
            ("STOP_STEPS", 0),
        ] {
            let line = format!("perennial_workflow_open_waits{{kind=\"{kind}\"}} {open}\n");
            assert!(text.contains(&line), "{line}{text}");
        }
        let failed_text = text_of(&failed);
        assert!(!failed_text.contains("perennial_workflow_open_waits{"));
        assert!(failed_text.contains("perennial_fleet_query_failed{query=\"open_waits\"} 1\n"));
    }

    #[test]
    fn a_class_with_due_tasks_and_no_worker_that_serves_it_is_unserved() {
        let text = text_of(&reading());

        assert!(text.contains(
            "perennial_fleet_unserved_classes{queue=\"default\",execution=\"ISOLATED\"} 0\n"
        ));
        assert!(text.contains(
            "perennial_fleet_unserved_classes{queue=\"reports\",execution=\"ISOLATED\"} 1\n"
        ));
    }

    /// The worker of the reading has isolated children only: they run the
    /// shared work of its queues too.
    #[test]
    fn a_shared_class_is_served_by_a_worker_with_isolated_children_only() {
        let mut sample = reading();
        sample.wake_up_backlog = answered(WakeUpBacklogRead {
            due: vec![(
                class("default", ExecutionMode::SharedAsync),
                due_work(WaitingCount::Exactly(1), 1),
            )],
            ..WakeUpBacklogRead::default()
        });

        let text = text_of(&sample);

        assert!(
            text.contains(
                "perennial_fleet_unserved_classes{queue=\"default\",execution=\"SHARED_ASYNC\"} 0\n"
            ),
            "{text}"
        );
    }

    /// The value of the unserved gauge of `default` and `ISOLATED`, when that
    /// class has a due task and `workers` are the workers of the fleet.
    fn unserved_with(workers: Vec<WorkerFacts>) -> Option<u8> {
        let mut sample = reading();
        sample.workers = answered(WorkerFactsRead {
            workers: workers.into_iter().map(WorkerEntry::Reported).collect(),
        });
        let text = text_of(&sample);
        let series = "perennial_fleet_unserved_classes{queue=\"default\",execution=\"ISOLATED\"} ";
        [0, 1]
            .into_iter()
            .find(|value| text.contains(&format!("{series}{value}\n")))
    }

    /// Only a worker that can claim a class serves it. A worker with every seat
    /// down and a worker with a drain request cannot, although they are live and
    /// declare seats of the class.
    #[test]
    fn a_worker_with_no_seat_in_service_or_a_drain_request_serves_no_class() {
        let live = |seats_down| worker(WorkerStateOfRow::Live, seats_down, &["default"]);
        let draining = worker(
            WorkerStateOfRow::DrainRequested {
                requested_at: Utc::now(),
            },
            0,
            &["default"],
        );

        assert_eq!(unserved_with(vec![live(1)]), Some(0), "one of two seats");
        assert_eq!(unserved_with(vec![live(2)]), Some(1), "every seat is down");
        assert_eq!(unserved_with(vec![draining.clone()]), Some(1));
        assert_eq!(unserved_with(vec![draining, live(0)]), Some(0));
    }

    /// Work that is not due needs no worker yet: a delayed send waits, and it
    /// makes no class unserved.
    #[test]
    fn a_class_with_no_due_work_has_no_unserved_series() {
        let mut sample = reading();
        sample.oldest_waiting = answered(Vec::new());
        sample.workers = answered(WorkerFactsRead {
            workers: Vec::new(),
        });

        let text = text_of(&sample);

        assert!(text.contains(
            "perennial_queue_tasks{queue=\"default\",execution=\"ISOLATED\",status=\"WAITING\"} 7\n"
        ));
        assert!(
            !text.contains("perennial_fleet_unserved_classes{"),
            "{text}"
        );
    }

    #[test]
    fn the_schedules_that_data_owns_count_under_one_value_and_never_under_a_name() {
        let text = text_of(&reading());

        assert!(text.contains("perennial_schedule_last_run_age_seconds{schedule=\"nightly\"} 60\n"));
        assert!(text
            .contains("perennial_schedule_last_run_age_seconds{schedule=\"(data_schedule)\"} 5\n"));
    }

    #[test]
    fn a_failed_query_fails_alone_with_no_series_and_one_error() {
        let mut failed = reading();
        failed.oldest_waiting = QueryOutcome::Failed {
            cause: "time limit".to_owned(),
            took: Duration::from_secs(5),
        };
        let errors = FleetErrors::default();
        for (query, _cause) in failed_queries(&failed) {
            errors.note(query);
        }

        let text = render_fleet(&failed, &errors).expect("the fleet registry builds");

        assert!(text.contains("perennial_fleet_query_failed{query=\"oldest_waiting\"} 1\n"));
        assert!(text.contains("perennial_fleet_query_failed{query=\"queue_tasks\"} 0\n"));
        assert!(text.contains("perennial_fleet_query_errors_total{query=\"oldest_waiting\"} 1\n"));
        assert!(!text.contains("perennial_queue_oldest_waiting_age_seconds{"));
        assert!(text.contains("perennial_queue_tasks{"));
        assert_eq!(failed_queries(&failed).len(), 1);
    }

    #[test]
    fn class_coverage_fails_when_a_query_that_it_reads_fails() {
        let mut failed = reading();
        failed.workers = QueryOutcome::Failed {
            cause: "closed".to_owned(),
            took: Duration::ZERO,
        };

        let text = text_of(&failed);

        assert!(text.contains("perennial_fleet_query_failed{query=\"class_coverage\"} 1\n"));
        assert!(!text.contains("perennial_fleet_unserved_classes{"));
    }

    #[test]
    fn a_read_that_found_no_names_fails_every_query() {
        let text = text_of(&all_failed("no database", Duration::from_secs(1)));

        for query in [
            "queue_tasks",
            "workers",
            "workflows",
            "open_waits",
            "schedules",
            "class_coverage",
        ] {
            assert!(
                text.contains(&format!(
                    "perennial_fleet_query_failed{{query=\"{query}\"}} 1\n"
                )),
                "{query}"
            );
        }
    }

    #[test]
    fn the_count_and_the_age_of_a_class_are_bounded_and_never_negative() {
        assert_eq!(
            waiting_count_of("probe", FLEET_COUNT_LIMIT).expect("a count"),
            WaitingCount::Exactly(100_000)
        );
        assert_eq!(
            waiting_count_of("probe", FLEET_COUNT_LIMIT + 1).expect("past the limit"),
            WaitingCount::PastLimit
        );
        assert_eq!(age_of("probe", -3.0).expect("an age"), Duration::ZERO);
        assert_eq!(
            age_of("probe", 2.5).expect("an age"),
            Duration::from_millis(2_500)
        );
    }

    /// The occupants of a snapshot are summed by mode; a negative count makes
    /// the whole snapshot unreadable, and no part of it counts as zero.
    #[test]
    fn a_negative_occupant_count_makes_the_snapshot_unreadable_and_never_zero() {
        use perennial_core_store::broker::ops::worker_facts::ChildProcessFacts;
        use perennial_core_store::broker::worker_state::ChildState;
        let child = |mode, occupants| ChildProcessFacts {
            pid: 1,
            mode,
            state: ChildState::Serving,
            occupants,
            stuck_occupants: 0,
            drain: perennial_core_store::broker::worker_state::ChildDrainClock::NoDrainClock,
        };
        assert_eq!(
            occupants_of(&[
                child(ExecutionMode::Isolated, 2),
                child(ExecutionMode::SharedAsync, 0)
            ]),
            Some(vec![
                (ExecutionMode::Isolated, 2),
                (ExecutionMode::SharedAsync, 0)
            ])
        );
        assert_eq!(occupants_of(&[child(ExecutionMode::Isolated, -1)]), None);
    }

    /// A negative count and an age that is no duration are corrupt answers
    /// of their statement; neither reads as zero.
    #[test]
    fn a_negative_count_and_an_age_that_is_no_duration_are_refused_and_never_zero() {
        assert!(matches!(
            count_of("probe", -1),
            Err(QueryFailed::Stored {
                statement: "probe",
                ..
            })
        ));
        assert!(matches!(
            waiting_count_of("probe", -5),
            Err(QueryFailed::Stored { .. })
        ));
        assert_eq!(count_of("probe", 0).expect("zero"), 0);
        for seconds in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                matches!(age_of("probe", seconds), Err(QueryFailed::Stored { .. })),
                "{seconds}"
            );
        }
    }

    #[test]
    fn a_negative_occupant_count_skips_only_in_use_and_still_counts_the_worker_and_its_classes() {
        let mut live = worker(WorkerStateOfRow::Live, 0, &["default"]);
        live.snapshot.telemetry = TelemetryState::Down;
        live.snapshot.child_processes = vec![
            perennial_core_store::broker::ops::worker_facts::ChildProcessFacts {
                pid: 100,
                mode: ExecutionMode::Isolated,
                state: perennial_core_store::broker::worker_state::ChildState::Serving,
                occupants: -1,
                stuck_occupants: 0,
                drain: perennial_core_store::broker::worker_state::ChildDrainClock::NoDrainClock,
            },
        ];
        live.snapshot.child_process_count = 1;
        let mut sample = reading();
        sample.queue_tasks = answered(QueueTasksRead {
            due: vec![(
                class("default", ExecutionMode::Isolated),
                due_work(WaitingCount::Exactly(1), 1),
            )],
            later: Vec::new(),
            other: Vec::new(),
            ..QueueTasksRead::default()
        });
        sample.workers = answered(WorkerFactsRead {
            workers: vec![WorkerEntry::Reported(live)],
        });

        let text = text_of(&sample);
        assert!(
            text.contains("perennial_fleet_workers{state=\"serving\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("perennial_fleet_workers_telemetry_down 1\n"),
            "{text}"
        );
        assert!(
            text.contains("perennial_fleet_seats{execution=\"ISOLATED\"} 2\n"),
            "{text}"
        );
        assert!(
            text.contains("perennial_fleet_seats_in_use{execution=\"ISOLATED\"} 0\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "perennial_fleet_unserved_classes{queue=\"default\",execution=\"ISOLATED\"} 0\n"
            ),
            "{text}"
        );
    }

    #[test]
    fn a_failed_workers_query_emits_no_telemetry_down_or_seat_series() {
        let mut failed = reading();
        failed.workers = QueryOutcome::Failed {
            cause: "time limit".to_owned(),
            took: Duration::from_secs(1),
        };

        let text = text_of(&failed);

        assert!(
            !text
                .lines()
                .any(|line| line.starts_with("perennial_fleet_workers_telemetry_down ")),
            "{text}"
        );
        assert!(!text.contains("perennial_fleet_seats{"));
        assert!(!text.contains("perennial_fleet_seats_in_use{"));
    }

    #[test]
    fn an_unknown_task_status_or_execution_mode_is_refused() {
        let bad_status = task_status_of("test_stmt", 99)
            .expect_err("an attempt queue state outside 1..=7 is refused");
        assert!(bad_status.to_string().contains("99"), "{bad_status}");

        let bad_mode =
            execution_of("test_stmt", 99).expect_err("an execution mode outside 1..=3 is refused");
        assert!(bad_mode.to_string().contains("99"), "{bad_mode}");
    }

    #[test]
    fn a_stopped_and_a_dead_worker_are_in_no_fleet_state() {
        let stopped = WorkerStateOfRow::Stopped {
            stopped_at: Utc::now(),
        };
        let dead = WorkerStateOfRow::DeclaredDead {
            dead_at: Utc::now(),
        };
        assert!(worker_state_of(stopped, 0).is_none());
        assert!(worker_state_of(dead, 0).is_none());
    }

    #[test]
    fn the_telemetry_down_gauge_counts_live_and_draining_workers_with_telemetry_down() {
        let mut live_down = worker(WorkerStateOfRow::Live, 0, &["default"]);
        live_down.snapshot.telemetry = TelemetryState::Down;
        let mut draining_down = worker(
            WorkerStateOfRow::DrainRequested {
                requested_at: Utc::now(),
            },
            0,
            &["default"],
        );
        draining_down.snapshot.telemetry = TelemetryState::Down;
        let mut dead_down = worker(
            WorkerStateOfRow::DeclaredDead {
                dead_at: Utc::now(),
            },
            0,
            &["default"],
        );
        dead_down.snapshot.telemetry = TelemetryState::Down;
        let serving_up = worker(WorkerStateOfRow::Live, 0, &["default"]);
        let mut sample = reading();
        sample.workers = answered(WorkerFactsRead {
            workers: [live_down, draining_down, dead_down, serving_up]
                .into_iter()
                .map(perennial_core_store::broker::ops::worker_facts::WorkerEntry::Reported)
                .collect(),
        });

        let text = text_of(&sample);

        assert!(
            text.contains("perennial_fleet_workers_telemetry_down 2\n"),
            "{text}"
        );
    }

    fn undeclared_class(name: &str, execution: ExecutionMode) -> ClassKey {
        ClassKey {
            queue: name.to_owned(),
            execution,
        }
    }

    #[test]
    fn undeclared_queues_sum_counts_and_keep_the_largest_age() {
        let first_iso = undeclared_class("undeclared_alpha", ExecutionMode::Isolated);
        let second_iso = undeclared_class("undeclared_beta", ExecutionMode::Isolated);
        let first_async = undeclared_class("undeclared_alpha", ExecutionMode::SharedAsync);
        let second_async = undeclared_class("undeclared_beta", ExecutionMode::SharedAsync);
        let mut sample = reading();
        sample.queue_tasks = answered(QueueTasksRead {
            due: vec![
                (first_iso.clone(), due_work(WaitingCount::Exactly(4), 1)),
                (second_iso.clone(), due_work(WaitingCount::Exactly(7), 1)),
                (first_async, due_work(WaitingCount::Exactly(3), 1)),
                (second_async, due_work(WaitingCount::PastLimit, 1)),
            ],
            later: Vec::new(),
            other: vec![
                (first_iso.clone(), LiveTaskStatus::Running, 2),
                (second_iso.clone(), LiveTaskStatus::Running, 5),
            ],
            ..QueueTasksRead::default()
        });
        sample.oldest_waiting = answered(vec![
            ClassAge {
                class: first_iso,
                age: Duration::from_secs(42),
            },
            ClassAge {
                class: second_iso,
                age: Duration::from_secs(9),
            },
        ]);

        let text = text_of(&sample);
        assert!(
            text.contains(
                "perennial_queue_tasks{queue=\"(unknown)\",execution=\"ISOLATED\",status=\"WAITING\"} 11\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "perennial_queue_tasks{queue=\"(unknown)\",execution=\"ISOLATED\",status=\"RUNNING\"} 7\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "perennial_queue_waiting_more_than{queue=\"(unknown)\",execution=\"SHARED_ASYNC\"} 100003\n"
            ),
            "{text}"
        );
        assert!(
            !text.contains(
                "perennial_queue_tasks{queue=\"(unknown)\",execution=\"SHARED_ASYNC\",status=\"WAITING\"}"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "perennial_queue_oldest_waiting_age_seconds{queue=\"(unknown)\",execution=\"ISOLATED\"} 42\n"
            ),
            "{text}"
        );
    }

    #[test]
    fn undeclared_queues_and_schedules_combine_wake_ups_unserved_and_schedule_ages() {
        let first_iso = undeclared_class("undeclared_alpha", ExecutionMode::Isolated);
        let second_iso = undeclared_class("undeclared_beta", ExecutionMode::Isolated);
        let mut sample = reading();
        sample.queue_tasks = answered(QueueTasksRead {
            due: vec![
                (first_iso.clone(), due_work(WaitingCount::Exactly(1), 1)),
                (second_iso.clone(), due_work(WaitingCount::Exactly(1), 1)),
            ],
            later: Vec::new(),
            other: Vec::new(),
            ..QueueTasksRead::default()
        });
        sample.wake_up_backlog = answered(WakeUpBacklogRead {
            due: vec![
                (first_iso, due_work(WaitingCount::Exactly(2), 18)),
                (second_iso, due_work(WaitingCount::Exactly(6), 5)),
            ],
            ..WakeUpBacklogRead::default()
        });
        sample.workers = answered(WorkerFactsRead {
            workers: Vec::new(),
        });
        sample.schedules = answered(vec![
            ScheduleRun::OwnedByCode {
                name: "undeclared_sched_a".to_owned(),
                age: Duration::from_secs(33),
            },
            ScheduleRun::OwnedByCode {
                name: "undeclared_sched_b".to_owned(),
                age: Duration::from_secs(11),
            },
        ]);

        let text = text_of(&sample);
        assert!(
            text.contains(
                "perennial_workflow_wake_ups_waiting{queue=\"(unknown)\",execution=\"ISOLATED\"} 8\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "perennial_workflow_wake_ups_oldest_waiting_age_seconds{queue=\"(unknown)\",execution=\"ISOLATED\"} 18\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "perennial_fleet_unserved_classes{queue=\"(unknown)\",execution=\"ISOLATED\"} 2\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("perennial_schedule_last_run_age_seconds{schedule=\"(unknown)\"} 33\n"),
            "{text}"
        );
    }

    /// The read of the running turns uses the index of the claimed wake-ups: it does not
    /// read the waiting ones, however many there are.
    #[tokio::test]
    async fn the_read_of_the_held_wake_ups_reads_no_waiting_entry() {
        use perennial_core_store::test_support::queue_plans::{
            fill_wake_up_queue, plan_in_a_core_session, reads_index,
        };
        let database = perennial_core_store::test_support::installed_database().await;
        let client = perennial_core_store::test_support::connect(database.url()).await;
        fill_wake_up_queue(&client).await;

        let plan = plan_in_a_core_session(&client, READ_HELD_WAKE_UPS.sql()).await;

        assert!(
            reads_index(&plan, "perennial_wake_up_queue_claimed_by_worker"),
            "{plan:#?}"
        );
        assert!(
            !plan
                .iter()
                .any(|line| line.contains("Seq Scan on perennial_wake_up_queue")),
            "{plan:#?}"
        );
    }

    /// The read of the claimed and the parked attempts uses their two indexes: it does
    /// not read the waiting entries, however many there are.
    #[tokio::test]
    async fn the_read_of_the_other_tasks_reads_no_waiting_entry() {
        use perennial_core_store::test_support::queue_plans::{
            fill_attempt_queue, plan_in_a_core_session, reads_index,
        };
        let database = perennial_core_store::test_support::installed_database().await;
        let client = perennial_core_store::test_support::connect(database.url()).await;
        fill_attempt_queue(&client).await;

        let plan = plan_in_a_core_session(&client, READ_OTHER_TASKS.sql()).await;

        for index in [
            "perennial_attempt_queue_lease",
            "perennial_attempt_queue_parked",
        ] {
            assert!(reads_index(&plan, index), "{index}: {plan:#?}");
        }
        assert!(
            !plan
                .iter()
                .any(|line| line.contains("Seq Scan on perennial_attempt_queue")),
            "{plan:#?}"
        );
    }
}
