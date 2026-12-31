//! Typed worker monitoring snapshots (`perennial_worker_states`).
//!
//! Every column is strictly typed (zero JSONB): scalar counts with explicit
//! units (`memory_bytes`, `children_memory_bytes`, `cpu_millicores`,
//! `children_cpu_millicores`), closed
//! smallint codes (`ExecutionMode`, `ChildState`, `TelemetryState`), and bounded
//! typed arrays (`queue_ids` <= 100, parallel `child_*` arrays <= 64,
//! `tasks_without_body` <= 64) paired with true uncapped totals
//! (`child_process_count`, `tasks_without_body_count`).

use chrono::{DateTime, Utc};
use perennial_core_model::core::config::worker_profile::{
    is_valid_profile_name, PROFILE_NAME_MAX_BYTES,
};
use perennial_core_model::core::task::ExecutionMode;
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System};

use crate::broker::core_rows::{column, one_row, StatementLog};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CheckoutClass, CorePool, ParameterType, StatementFailure, TypedStatement,
};
use perennial_core_model::core::defaults::{MONITORING_LIST_CAP, WORKER_SNAPSHOT_QUEUES_MAXIMUM};

pub mod gauge_facts;

#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-support"))]
pub use gauge_facts::{child_counts_by_state, seats_of_row};
pub use gauge_facts::{ChildrenRss, ClassCounts, ParentRss};

/// Maximum seat occupants allowed in one child process (matches DDL CHECK).
pub const MAX_CHILD_OCCUPANTS: i16 = 1_000;

/// Maximum UTF-8 byte length of `perennial_worker_states.hostname`.
pub const MAX_HOSTNAME_BYTES: usize = 255;

/// The execution mode of a stored `child_modes` code.
///
/// Errors: [`WorkerStateError::InvalidCode`] for a code outside the three
/// modes. Pure.
pub(crate) fn stored_child_mode(code: i16) -> Result<ExecutionMode, WorkerStateError> {
    ExecutionMode::from_db_code(code).ok_or(WorkerStateError::InvalidCode {
        field: "child_modes",
        code,
    })
}

/// Child process lifecycle state (`perennial_worker_states.child_states`).
///
/// A child process is serving, closing with healthy occupants, draining
/// with stuck seat occupants (its drain clock runs), or killed with its exit
/// not yet seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum ChildState {
    Serving = 1,
    Draining = 2,
    Killed = 3,
    Closing = 4,
}

impl ChildState {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, WorkerStateError> {
        match code {
            1 => Ok(Self::Serving),
            2 => Ok(Self::Draining),
            3 => Ok(Self::Killed),
            4 => Ok(Self::Closing),
            other => Err(WorkerStateError::InvalidCode {
                field: "child_states",
                code: other,
            }),
        }
    }
}

/// Metrics endpoint state (`perennial_worker_states.telemetry_state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum TelemetryState {
    Off = 1,
    Binding = 2,
    Serving = 3,
    Down = 4,
}

impl TelemetryState {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, WorkerStateError> {
        match code {
            1 => Ok(Self::Off),
            2 => Ok(Self::Binding),
            3 => Ok(Self::Serving),
            4 => Ok(Self::Down),
            other => Err(WorkerStateError::InvalidCode {
                field: "telemetry_state",
                code: other,
            }),
        }
    }
}

/// The state of the handler child process of the event handlers, as the
/// snapshot stores it (`perennial_worker_states.handler_child_state`). The
/// snapshot keeps the stage only: the pid of a running child and the cause of
/// a child that is down are not stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i16)]
pub enum HandlerChildSnapshotState {
    /// The worker runs no handler child.
    Off = 1,
    /// A child boots, or waits to boot again.
    Starting = 2,
    /// A child sent its ready frame and takes events.
    Up = 3,
    /// No child runs.
    Down = 4,
}

impl HandlerChildSnapshotState {
    pub const fn as_i16(self) -> i16 {
        self as i16
    }

    pub fn from_i16(code: i16) -> Result<Self, WorkerStateError> {
        match code {
            1 => Ok(Self::Off),
            2 => Ok(Self::Starting),
            3 => Ok(Self::Up),
            4 => Ok(Self::Down),
            other => Err(WorkerStateError::InvalidCode {
                field: "handler_child_state",
                code: other,
            }),
        }
    }
}

/// The drain clock of a child process in a snapshot
/// (`perennial_worker_states.child_drain_started_at` and
/// `child_drain_deadline`, one element per draining child in list order).
/// A draining child ([`ChildState::Draining`]) carries its running clock;
/// a child in any other state carries none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildDrainClock {
    /// No drain clock runs: the child serves, closes while its occupants
    /// finish, or was killed.
    NoDrainClock,
    /// The drain clock runs since `started_at`, when an occupant of the
    /// child was first stuck; the worker kills the child at `deadline` at
    /// the latest (the `max_drain_time` of its pool after `started_at`).
    Running {
        started_at: DateTime<Utc>,
        deadline: DateTime<Utc>,
    },
}

/// One element of the parallel child process arrays in `perennial_worker_states`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildProcessFact {
    pub pid: i32,
    pub mode: ExecutionMode,
    pub state: ChildState,
    pub occupants: i16,
    pub stuck: i16,
    /// The drain clock: [`ChildDrainClock::Running`] exactly when `state` is
    /// [`ChildState::Draining`]; the writer refuses any other pair.
    pub drain: ChildDrainClock,
}

/// Typed worker monitoring snapshot matching every column of
/// `perennial_worker_states`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStateSnapshot {
    pub worker_id: i32,
    /// Explicit snapshot timestamp, or `None` to stamp with `perennial_now()`.
    pub snapshot_at: Option<DateTime<Utc>>,
    pub worker_started_at: DateTime<Utc>,
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
    pub pid: i32,
    pub cpu_millicores: Option<i32>,
    /// The CPU use of the child processes together. `None`: no child was read.
    pub children_cpu_millicores: Option<i32>,
    pub attempts_running: i32,
    pub attempts_claimed: i32,
    pub wake_ups_running: i32,
    pub seats_isolated: i32,
    pub seats_shared_async: i32,
    pub seats_shared_thread: i32,
    pub seats_down: i32,
    /// True uncapped total number of child processes (>= truncated `children.len()`).
    pub child_process_count: i32,
    /// True uncapped total number of task names without body (>= truncated `tasks_without_body.len()`).
    pub tasks_without_body_count: i32,
    pub telemetry_state: TelemetryState,
    pub handler_child_state: HandlerChildSnapshotState,
    /// Queues served by this worker (at most [`WORKER_SNAPSHOT_QUEUES_MAXIMUM`] = 100).
    pub queue_ids: Vec<i16>,
    /// Child process facts (deterministically truncated to [`MONITORING_LIST_CAP`] = 64).
    pub children: Vec<ChildProcessFact>,
    /// Task name ids released for missing body (deterministically truncated to 64).
    pub tasks_without_body: Vec<i32>,
    pub hostname: String,
    pub profile_name: Option<String>,
    /// The app databases whose relay should listen and has no LISTEN now (at most
    /// [`MAX_APP_DATABASES`], the bound of the declared set).
    pub app_databases_without_listen: Vec<AppDatabaseWithoutListen>,
}

/// One decoded row returned from `perennial_worker_states`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerStateRow {
    pub worker_id: i32,
    pub snapshot_at: DateTime<Utc>,
    pub worker_started_at: DateTime<Utc>,
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
    pub pid: i32,
    pub cpu_millicores: Option<i32>,
    /// The CPU use of the child processes together. `None`: no child was read.
    pub children_cpu_millicores: Option<i32>,
    pub attempts_running: i32,
    pub attempts_claimed: i32,
    pub wake_ups_running: i32,
    pub seats_isolated: i32,
    pub seats_shared_async: i32,
    pub seats_shared_thread: i32,
    pub seats_down: i32,
    pub child_process_count: i32,
    pub tasks_without_body_count: i32,
    pub telemetry_state: TelemetryState,
    pub handler_child_state: HandlerChildSnapshotState,
    pub queue_ids: Vec<i16>,
    pub children: Vec<ChildProcessFact>,
    pub tasks_without_body: Vec<i32>,
    pub hostname: String,
    pub profile_name: Option<String>,
    pub app_databases_without_listen: Vec<AppDatabaseWithoutListen>,
}

/// Validation or database errors from worker state snapshot persistence/reads.
#[derive(Debug, thiserror::Error)]
pub enum WorkerStateError {
    #[error("worker state validation failed: {0}")]
    Validation(String),
    #[error("unknown code {code} in perennial_worker_states.{field}")]
    InvalidCode { field: &'static str, code: i16 },
    #[error("worker state statement failed: {0}")]
    Statement(#[from] StatementFailure),
    #[error("worker state row decode failed: {0}")]
    RowDecode(#[from] RowDecodeError),
}

impl WorkerStateSnapshot {
    /// Validates every field against `perennial_worker_states` CHECK constraints
    /// without cloning the snapshot.
    fn validate(&self) -> Result<(), WorkerStateError> {
        let non_negative_i32 = [
            ("attempts_running", self.attempts_running),
            ("attempts_claimed", self.attempts_claimed),
            ("wake_ups_running", self.wake_ups_running),
            ("seats_isolated", self.seats_isolated),
            ("seats_shared_async", self.seats_shared_async),
            ("seats_shared_thread", self.seats_shared_thread),
            ("seats_down", self.seats_down),
            ("child_process_count", self.child_process_count),
            ("tasks_without_body_count", self.tasks_without_body_count),
        ];
        for (field, value) in non_negative_i32 {
            if value < 0 {
                return Err(WorkerStateError::Validation(format!(
                    "{field} must be >= 0, got {value}"
                )));
            }
        }
        if let Some(bytes) = self.memory_bytes {
            if bytes < 0 {
                return Err(WorkerStateError::Validation(format!(
                    "memory_bytes must be >= 0, got {bytes}"
                )));
            }
        }
        if let Some(bytes) = self.children_memory_bytes {
            if bytes < 0 {
                return Err(WorkerStateError::Validation(format!(
                    "children_memory_bytes must be >= 0, got {bytes}"
                )));
            }
        }
        if let Some(cpu) = self.cpu_millicores {
            if cpu < 0 {
                return Err(WorkerStateError::Validation(format!(
                    "cpu_millicores must be >= 0, got {cpu}"
                )));
            }
        }
        if let Some(cpu) = self.children_cpu_millicores {
            if cpu < 0 {
                return Err(WorkerStateError::Validation(format!(
                    "children_cpu_millicores must be >= 0, got {cpu}"
                )));
            }
        }
        if self.hostname.is_empty() || self.hostname.len() > MAX_HOSTNAME_BYTES {
            return Err(WorkerStateError::Validation(format!(
                "hostname byte length {} must be in 1..={MAX_HOSTNAME_BYTES}",
                self.hostname.len()
            )));
        }
        if let Some(profile) = &self.profile_name {
            if !is_valid_profile_name(profile) {
                return Err(WorkerStateError::Validation(format!(
                    "profile_name {profile:?} is not 1 to {PROFILE_NAME_MAX_BYTES} bytes with no \
                     control character"
                )));
            }
        }
        if self.queue_ids.len() > WORKER_SNAPSHOT_QUEUES_MAXIMUM {
            return Err(WorkerStateError::Validation(format!(
                "queue_ids length {} exceeds maximum {WORKER_SNAPSHOT_QUEUES_MAXIMUM}",
                self.queue_ids.len()
            )));
        }
        for (idx, child) in self.children.iter().enumerate() {
            if child.occupants < 0 || child.occupants > MAX_CHILD_OCCUPANTS {
                return Err(WorkerStateError::Validation(format!(
                    "children[{idx}].occupants ({}) must be in 0..={MAX_CHILD_OCCUPANTS}",
                    child.occupants
                )));
            }
            if child.stuck < 0 {
                return Err(WorkerStateError::Validation(format!(
                    "children[{idx}].stuck ({}) must be >= 0",
                    child.stuck
                )));
            }
            check_drain_clock(idx, child)?;
        }
        Ok(())
    }

    /// Returns the normalized uncapped counts and the capped slices for
    /// `children` and `tasks_without_body`, borrowing directly from `self`
    /// with zero allocations.
    fn normalized_slices(&self) -> (i32, i32, &[ChildProcessFact], &[i32]) {
        let raw_children_len = i32::try_from(self.children.len()).unwrap_or(i32::MAX);
        let child_process_count = self.child_process_count.max(raw_children_len);
        let children = &self.children[..self.children.len().min(MONITORING_LIST_CAP)];

        let raw_missing_len = i32::try_from(self.tasks_without_body.len()).unwrap_or(i32::MAX);
        let tasks_without_body_count = self.tasks_without_body_count.max(raw_missing_len);
        let tasks_without_body =
            &self.tasks_without_body[..self.tasks_without_body.len().min(MONITORING_LIST_CAP)];

        (
            child_process_count,
            tasks_without_body_count,
            children,
            tasks_without_body,
        )
    }

    /// Validates every field against `perennial_worker_states` CHECK constraints
    /// and returns a normalized clone whose `children` and `tasks_without_body`
    /// arrays are deterministically capped at [`MONITORING_LIST_CAP`] (64)
    /// while preserving true uncapped counts.
    pub fn validated_and_normalized(&self) -> Result<Self, WorkerStateError> {
        self.validate()?;
        let mut normalized = self.clone();
        let raw_children_len = i32::try_from(normalized.children.len()).unwrap_or(i32::MAX);
        normalized.child_process_count = normalized.child_process_count.max(raw_children_len);
        normalized.children.truncate(MONITORING_LIST_CAP);

        let raw_missing_len =
            i32::try_from(normalized.tasks_without_body.len()).unwrap_or(i32::MAX);
        normalized.tasks_without_body_count =
            normalized.tasks_without_body_count.max(raw_missing_len);
        normalized.tasks_without_body.truncate(MONITORING_LIST_CAP);

        Ok(normalized)
    }
}

/// Refuses the drain clock of `child` (at `idx` of the list) unless it runs
/// exactly when the child drains, and its deadline is not before its start.
/// Pure.
fn check_drain_clock(idx: usize, child: &ChildProcessFact) -> Result<(), WorkerStateError> {
    match (child.state, child.drain) {
        (
            ChildState::Draining,
            ChildDrainClock::Running {
                started_at,
                deadline,
            },
        ) => match deadline >= started_at {
            true => Ok(()),
            false => Err(WorkerStateError::Validation(format!(
                "children[{idx}] drains with a deadline {deadline} before its drain start \
                     {started_at}"
            ))),
        },
        (ChildState::Draining, ChildDrainClock::NoDrainClock) => Err(WorkerStateError::Validation(
            format!("children[{idx}] drains with no drain clock"),
        )),
        (
            state @ (ChildState::Serving | ChildState::Killed | ChildState::Closing),
            ChildDrainClock::Running { .. },
        ) => Err(WorkerStateError::Validation(format!(
            "children[{idx}] is {state:?} and carries a drain clock, which only a draining child \
             has"
        ))),
        (
            ChildState::Serving | ChildState::Killed | ChildState::Closing,
            ChildDrainClock::NoDrainClock,
        ) => Ok(()),
    }
}

/// An app database whose relay should listen and has no LISTEN: the relay polls.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppDatabaseWithoutListen {
    /// The name that the app declares for the database.
    pub name: String,
    /// Since when the relay has no LISTEN: the start of the worker, or the loss
    /// of the connection.
    pub since: DateTime<Utc>,
}

/// The two arrays of the app databases without a LISTEN differ in length. The
/// schema check `perennial_worker_states_app_databases_list` refuses such a row.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{names} app databases without a LISTEN, and {times} times")]
pub struct WithoutListenShape {
    pub names: usize,
    pub times: usize,
}

/// The app databases without a LISTEN from the two arrays of a snapshot row.
/// Pure.
///
/// Errors: [`WithoutListenShape`] when the arrays differ in length.
pub(crate) fn app_databases_without_listen_of(
    names: Vec<String>,
    since: &[DateTime<Utc>],
) -> Result<Vec<AppDatabaseWithoutListen>, WithoutListenShape> {
    if names.len() != since.len() {
        return Err(WithoutListenShape {
            names: names.len(),
            times: since.len(),
        });
    }
    let pairs = names.into_iter().zip(since);
    Ok(pairs
        .map(|(name, since)| AppDatabaseWithoutListen {
            name,
            since: *since,
        })
        .collect())
}

/// Why the drain clock arrays of a snapshot row do not pair with its
/// draining children. The schema check `perennial_worker_states_child_drain_clocks`
/// refuses each of these rows, so a reader that meets one reads a row that
/// broke its contract.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DrainClockShape {
    #[error("the drain clock arrays differ in length: {started_at} starts, {deadlines} deadlines")]
    ArraysDiffer { started_at: usize, deadlines: usize },
    #[error("the draining child {index} has no drain clock: {clocks} clocks in the row")]
    DrainingChildWithoutClock { index: usize, clocks: usize },
    #[error("{clocks} drain clocks for {draining} draining children")]
    ClocksWithoutDrainingChild { clocks: usize, draining: usize },
}

/// The drain clock of each child of `states`, in list order: the clocks of
/// `started_at` and `deadline` (one per draining child, in list order) go to
/// the draining children, and every other child has none. Pure.
///
/// Errors: [`DrainClockShape`] when the clocks do not pair with the
/// draining children.
pub(crate) fn drain_clocks_of(
    states: &[ChildState],
    started_at: &[DateTime<Utc>],
    deadline: &[DateTime<Utc>],
) -> Result<Vec<ChildDrainClock>, DrainClockShape> {
    if started_at.len() != deadline.len() {
        return Err(DrainClockShape::ArraysDiffer {
            started_at: started_at.len(),
            deadlines: deadline.len(),
        });
    }
    let mut clocks = started_at.iter().zip(deadline.iter());
    let mut drains = Vec::with_capacity(states.len());
    for (index, state) in states.iter().enumerate() {
        let drain = match state {
            ChildState::Draining => match clocks.next() {
                Some((started_at, deadline)) => ChildDrainClock::Running {
                    started_at: *started_at,
                    deadline: *deadline,
                },
                None => {
                    return Err(DrainClockShape::DrainingChildWithoutClock {
                        index,
                        clocks: started_at.len(),
                    })
                }
            },
            ChildState::Serving | ChildState::Killed | ChildState::Closing => {
                ChildDrainClock::NoDrainClock
            }
        };
        drains.push(drain);
    }
    match clocks.next() {
        None => Ok(drains),
        Some(_) => Err(DrainClockShape::ClocksWithoutDrainingChild {
            clocks: started_at.len(),
            draining: states
                .iter()
                .filter(|state| **state == ChildState::Draining)
                .count(),
        }),
    }
}

static INSERT_WORKER_STATE_SNAPSHOT: TypedStatement = TypedStatement::new(
    "insert_worker_state_snapshot",
    "INSERT INTO perennial.perennial_worker_states ( \
         worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
         pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
         seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
         child_process_count, tasks_without_body_count, telemetry_state, queue_ids, \
         child_pids, child_modes, child_states, child_occupants, child_stuck, \
         tasks_without_body, hostname, profile_name, handler_child_state, \
         child_drain_started_at, child_drain_deadline, children_cpu_millicores, \
         app_databases_without_listen, app_databases_without_listen_since \
     ) VALUES ( \
         $1, COALESCE($2, perennial.perennial_now()), $3, $4, $5, \
         $6, $7, $8, $9, $10, \
         $11, $12, $13, $14, \
         $15, $16, $17, $18, \
         $19, $20, $21, $22, $23, \
         $24, $25, $26, $27, \
         $28, $29, $30, $31, $32 \
     ) \
     RETURNING snapshot_at",
    &[
        ParameterType::Int4,             // $1  worker_id
        ParameterType::Timestamptz,      // $2  snapshot_at (optional)
        ParameterType::Timestamptz,      // $3  worker_started_at
        ParameterType::Int8,             // $4  memory_bytes
        ParameterType::Int8,             // $5  children_memory_bytes
        ParameterType::Int4,             // $6  pid
        ParameterType::Int4,             // $7  cpu_millicores
        ParameterType::Int4,             // $8  attempts_running
        ParameterType::Int4,             // $9  attempts_claimed
        ParameterType::Int4,             // $10 wake_ups_running
        ParameterType::Int4,             // $11 seats_isolated
        ParameterType::Int4,             // $12 seats_shared_async
        ParameterType::Int4,             // $13 seats_shared_thread
        ParameterType::Int4,             // $14 seats_down
        ParameterType::Int4,             // $15 child_process_count
        ParameterType::Int4,             // $16 tasks_without_body_count
        ParameterType::Int2,             // $17 telemetry_state
        ParameterType::Int2Array,        // $18 queue_ids
        ParameterType::Int4Array,        // $19 child_pids
        ParameterType::Int2Array,        // $20 child_modes
        ParameterType::Int2Array,        // $21 child_states
        ParameterType::Int2Array,        // $22 child_occupants
        ParameterType::Int2Array,        // $23 child_stuck
        ParameterType::Int4Array,        // $24 tasks_without_body
        ParameterType::Text,             // $25 hostname
        ParameterType::Text,             // $26 profile_name
        ParameterType::Int2,             // $27 handler_child_state
        ParameterType::TimestamptzArray, // $28 child_drain_started_at
        ParameterType::TimestamptzArray, // $29 child_drain_deadline
        ParameterType::Int4,             // $30 children_cpu_millicores
        ParameterType::TextArray,        // $31 app_databases_without_listen
        ParameterType::TimestamptzArray, // $32 app_databases_without_listen_since
    ],
);

static READ_LATEST_WORKER_STATES: TypedStatement = TypedStatement::new(
    "read_latest_worker_states",
    "SELECT DISTINCT ON (worker_id) \
         worker_id, snapshot_at, worker_started_at, memory_bytes, children_memory_bytes, \
         pid, cpu_millicores, attempts_running, attempts_claimed, wake_ups_running, \
         seats_isolated, seats_shared_async, seats_shared_thread, seats_down, \
         child_process_count, tasks_without_body_count, telemetry_state, queue_ids, \
         child_pids, child_modes, child_states, child_occupants, child_stuck, \
         tasks_without_body, hostname, profile_name, handler_child_state, \
         child_drain_started_at, child_drain_deadline, children_cpu_millicores, \
         app_databases_without_listen, app_databases_without_listen_since \
     FROM perennial.perennial_worker_states \
     ORDER BY worker_id, snapshot_at DESC",
    &[],
);

/// Validates, normalizes (capping lists to [`MONITORING_LIST_CAP`]), and
/// inserts one typed worker monitoring snapshot into `perennial_worker_states`.
///
/// Returns the persisted `snapshot_at` timestamp.
pub async fn write_worker_state_snapshot(
    pool: &CorePool,
    log: StatementLog,
    snapshot: &WorkerStateSnapshot,
) -> Result<DateTime<Utc>, WorkerStateError> {
    snapshot.validate()?;
    let (child_process_count, tasks_without_body_count, children, tasks_without_body) =
        snapshot.normalized_slices();
    let telemetry_state = snapshot.telemetry_state.as_i16();
    let handler_child_state = snapshot.handler_child_state.as_i16();

    let mut child_pids = Vec::with_capacity(children.len());
    let mut child_modes = Vec::with_capacity(children.len());
    let mut child_states = Vec::with_capacity(children.len());
    let mut child_occupants = Vec::with_capacity(children.len());
    let mut child_stuck = Vec::with_capacity(children.len());
    let without_listen: Vec<String> = snapshot
        .app_databases_without_listen
        .iter()
        .map(|database| database.name.clone())
        .collect();
    let without_listen_since: Vec<DateTime<Utc>> = snapshot
        .app_databases_without_listen
        .iter()
        .map(|database| database.since)
        .collect();
    let mut child_drain_started_at = Vec::new();
    let mut child_drain_deadline = Vec::new();
    for child in children {
        child_pids.push(child.pid);
        child_modes.push(child.mode.to_db_code());
        child_states.push(child.state.as_i16());
        child_occupants.push(child.occupants);
        child_stuck.push(child.stuck);
        match child.drain {
            ChildDrainClock::NoDrainClock => {}
            ChildDrainClock::Running {
                started_at,
                deadline,
            } => {
                child_drain_started_at.push(started_at);
                child_drain_deadline.push(deadline);
            }
        }
    }

    let stmt = &INSERT_WORKER_STATE_SNAPSHOT;
    let bound = stmt
        .bind()
        .value(&snapshot.worker_id)
        .value(&snapshot.snapshot_at)
        .value(&snapshot.worker_started_at)
        .value(&snapshot.memory_bytes)
        .value(&snapshot.children_memory_bytes)
        .value(&snapshot.pid)
        .value(&snapshot.cpu_millicores)
        .value(&snapshot.attempts_running)
        .value(&snapshot.attempts_claimed)
        .value(&snapshot.wake_ups_running)
        .value(&snapshot.seats_isolated)
        .value(&snapshot.seats_shared_async)
        .value(&snapshot.seats_shared_thread)
        .value(&snapshot.seats_down)
        .value(&child_process_count)
        .value(&tasks_without_body_count)
        .value(&telemetry_state)
        .value(&snapshot.queue_ids)
        .value(&child_pids)
        .value(&child_modes)
        .value(&child_states)
        .value(&child_occupants)
        .value(&child_stuck)
        .value(&tasks_without_body)
        .value(&snapshot.hostname)
        .value(&snapshot.profile_name)
        .value(&handler_child_state)
        .value(&child_drain_started_at)
        .value(&child_drain_deadline)
        .value(&snapshot.children_cpu_millicores)
        .value(&without_listen)
        .value(&without_listen_since)
        .finish();
    log.log(stmt);
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    let row = one_row(rows, stmt)?;
    Ok(column(&row, stmt, "snapshot_at")?)
}

/// Reads the latest snapshot per worker (`SELECT DISTINCT ON (worker_id) ...
/// ORDER BY worker_id, snapshot_at DESC`) from `perennial_worker_states`.
pub async fn read_latest_worker_states(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Vec<WorkerStateRow>, WorkerStateError> {
    let stmt = &READ_LATEST_WORKER_STATES;
    let bound = stmt.bind().finish();
    log.log(stmt);
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let telemetry_code: i16 = column(row, stmt, "telemetry_state")?;
        let telemetry_state = TelemetryState::from_i16(telemetry_code)?;
        let handler_child_code: i16 = column(row, stmt, "handler_child_state")?;
        let handler_child_state = HandlerChildSnapshotState::from_i16(handler_child_code)?;

        let child_pids: Vec<i32> = column(row, stmt, "child_pids")?;
        let child_modes: Vec<i16> = column(row, stmt, "child_modes")?;
        let child_states: Vec<i16> = column(row, stmt, "child_states")?;
        let child_occupants: Vec<i16> = column(row, stmt, "child_occupants")?;
        let child_stuck: Vec<i16> = column(row, stmt, "child_stuck")?;
        let drain_started_at: Vec<DateTime<Utc>> = column(row, stmt, "child_drain_started_at")?;
        let drain_deadline: Vec<DateTime<Utc>> = column(row, stmt, "child_drain_deadline")?;

        let count = child_pids.len();
        if child_modes.len() != count
            || child_states.len() != count
            || child_occupants.len() != count
            || child_stuck.len() != count
        {
            return Err(WorkerStateError::RowDecode(RowDecodeError::Shape {
                statement: stmt.name(),
                reason: format!(
                    "mismatched parallel child array lengths: pids={count}, modes={}, \
                     states={}, occupants={}, stuck={}",
                    child_modes.len(),
                    child_states.len(),
                    child_occupants.len(),
                    child_stuck.len(),
                ),
            }));
        }

        let states = child_states
            .iter()
            .map(|code| ChildState::from_i16(*code))
            .collect::<Result<Vec<_>, _>>()?;
        let drains =
            drain_clocks_of(&states, &drain_started_at, &drain_deadline).map_err(|shape| {
                WorkerStateError::RowDecode(RowDecodeError::Shape {
                    statement: stmt.name(),
                    reason: shape.to_string(),
                })
            })?;
        let app_databases_without_listen = app_databases_without_listen_of(
            column(row, stmt, "app_databases_without_listen")?,
            &column::<Vec<DateTime<Utc>>>(row, stmt, "app_databases_without_listen_since")?,
        )
        .map_err(|shape| {
            WorkerStateError::RowDecode(RowDecodeError::Shape {
                statement: stmt.name(),
                reason: shape.to_string(),
            })
        })?;
        let mut children = Vec::with_capacity(count);
        for idx in 0..count {
            children.push(ChildProcessFact {
                pid: child_pids[idx],
                mode: stored_child_mode(child_modes[idx])?,
                state: states[idx],
                occupants: child_occupants[idx],
                stuck: child_stuck[idx],
                drain: drains[idx],
            });
        }

        out.push(WorkerStateRow {
            worker_id: column(row, stmt, "worker_id")?,
            snapshot_at: column(row, stmt, "snapshot_at")?,
            worker_started_at: column(row, stmt, "worker_started_at")?,
            memory_bytes: column(row, stmt, "memory_bytes")?,
            children_memory_bytes: column(row, stmt, "children_memory_bytes")?,
            pid: column(row, stmt, "pid")?,
            cpu_millicores: column(row, stmt, "cpu_millicores")?,
            children_cpu_millicores: column(row, stmt, "children_cpu_millicores")?,
            attempts_running: column(row, stmt, "attempts_running")?,
            attempts_claimed: column(row, stmt, "attempts_claimed")?,
            wake_ups_running: column(row, stmt, "wake_ups_running")?,
            seats_isolated: column(row, stmt, "seats_isolated")?,
            seats_shared_async: column(row, stmt, "seats_shared_async")?,
            seats_shared_thread: column(row, stmt, "seats_shared_thread")?,
            seats_down: column(row, stmt, "seats_down")?,
            child_process_count: column(row, stmt, "child_process_count")?,
            tasks_without_body_count: column(row, stmt, "tasks_without_body_count")?,
            telemetry_state,
            handler_child_state,
            queue_ids: column(row, stmt, "queue_ids")?,
            children,
            tasks_without_body: column(row, stmt, "tasks_without_body")?,
            hostname: column(row, stmt, "hostname")?,
            profile_name: column(row, stmt, "profile_name")?,
            app_databases_without_listen,
        });
    }
    Ok(out)
}

/// Process resource metrics collected via `sysinfo`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResourceMetrics {
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
    pub cpu_millicores: Option<i32>,
    /// The CPU use of the child processes together. `None`: no child was read.
    pub children_cpu_millicores: Option<i32>,
}

/// The CPU use in millicores of `percent`, in which 100 is one full core.
/// `None`: no finite number from zero on. Pure.
fn millicores_of(percent: f64) -> Option<i32> {
    (percent.is_finite() && percent >= 0.0)
        .then(|| (percent * 10.0).round().min(f64::from(i32::MAX)) as i32)
}

/// Collects the memory and the CPU use (1,000 millicores = 1 CPU core) of `pid`
/// and of `child_pids` together via `sysinfo`.
pub fn collect_resource_metrics(sys: &mut System, pid: Pid, child_pids: &[Pid]) -> ResourceMetrics {
    let mut targets = Vec::with_capacity(1 + child_pids.len());
    targets.push(pid);
    targets.extend_from_slice(child_pids);

    sys.refresh_processes_specifics(
        ProcessesToUpdate::Some(&targets),
        true,
        ProcessRefreshKind::nothing().with_cpu().with_memory(),
    );

    let (memory_bytes, cpu_millicores) = match sys.process(pid) {
        Some(process) => {
            let rss = i64::try_from(process.memory()).ok();
            (rss, millicores_of(f64::from(process.cpu_usage())))
        }
        None => (None, None),
    };

    let mut children_sum: u64 = 0;
    let mut children_cpu_percent: f64 = 0.0;
    let mut readable_children: usize = 0;
    for &child_pid in child_pids {
        if let Some(child_proc) = sys.process(child_pid) {
            children_sum = children_sum.saturating_add(child_proc.memory());
            children_cpu_percent += f64::from(child_proc.cpu_usage());
            readable_children += 1;
        }
    }
    let (children_memory_bytes, children_cpu_millicores) = match readable_children {
        0 => (None, None),
        1.. => (
            i64::try_from(children_sum).ok(),
            millicores_of(children_cpu_percent),
        ),
    };

    ResourceMetrics {
        memory_bytes,
        children_memory_bytes,
        cpu_millicores,
        children_cpu_millicores,
    }
}

#[cfg(test)]
mod worker_state_borrow_tests {
    use super::*;

    /// Exact-count test: validating and taking normalized slices of a
    /// `WorkerStateSnapshot` makes 0 heap allocations (no full snapshot clone).
    #[test]
    fn worker_state_validate_and_normalized_slices_make_zero_heap_allocs() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;

        let snapshot = WorkerStateSnapshot {
            worker_id: 1,
            snapshot_at: Some(Utc::now()),
            worker_started_at: Utc::now(),
            memory_bytes: Some(1024),
            children_memory_bytes: Some(2048),
            pid: 1234,
            cpu_millicores: Some(250),
            children_cpu_millicores: Some(500),
            attempts_running: 2,
            attempts_claimed: 4,
            wake_ups_running: 1,
            seats_isolated: 2,
            seats_shared_async: 4,
            seats_shared_thread: 4,
            seats_down: 0,
            child_process_count: 10,
            tasks_without_body_count: 5,
            telemetry_state: TelemetryState::Off,
            handler_child_state: HandlerChildSnapshotState::Off,
            queue_ids: vec![1, 2, 3],
            children: (0..80)
                .map(|i| ChildProcessFact {
                    pid: 2000 + i,
                    mode: ExecutionMode::Isolated,
                    state: ChildState::Serving,
                    occupants: 1,
                    stuck: 0,
                    drain: ChildDrainClock::NoDrainClock,
                })
                .collect(),
            tasks_without_body: (0..80).collect(),
            hostname: "worker-01".to_owned(),
            profile_name: Some("default".to_owned()),
            app_databases_without_listen: Vec::new(),
        };

        let before = alloc_count_of_this_thread();
        snapshot.validate().expect("valid snapshot");
        let (child_count, missing_count, children, missing) = snapshot.normalized_slices();
        let allocs = alloc_count_of_this_thread() - before;

        assert_eq!(child_count, 80);
        assert_eq!(missing_count, 80);
        assert_eq!(children.len(), MONITORING_LIST_CAP);
        assert_eq!(missing.len(), MONITORING_LIST_CAP);
        assert_eq!(
            allocs, 0,
            "validate + normalized_slices must make 0 heap allocs, got {allocs}"
        );
    }
}
