//! What a worker started with: the settings of its profile and its times, as
//! the worker resolved them. The registration writes them once, with the row of
//! the worker, and no later statement changes them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use tokio_postgres::types::ToSql;

use perennial_core_model::core::config::worker_profile::{MemoryLimitSetting, TaskLimitSetting};

/// The child processes of one execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildrenConfiguration {
    pub children: u32,
    /// The seats of one child; an isolated child has one.
    pub seats_per_child: u32,
    /// The most database connections of one child.
    pub connections_per_child: u32,
    /// The worker replaces a child after this many tasks.
    pub replaced_after: TaskLimitSetting,
    /// The worker replaces a child whose memory reaches this limit.
    pub replaced_above: MemoryLimitSetting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModeConfiguration {
    Children(ChildrenConfiguration),
    /// The profile starts no child of this mode.
    NoChildren,
}

/// The limits of one workflow turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnConfiguration {
    pub linger: Duration,
    pub time_slice: Duration,
    pub time_limit: Duration,
    pub crash_limit: i16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnsConfiguration {
    Turns(TurnConfiguration),
    /// The app of the worker has no workflow.
    NoWorkflows,
}

/// The resolved settings of a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerConfiguration {
    pub beat_interval: Duration,
    /// The worker stops itself after this time without a beat that arrived.
    pub self_stop_after: Duration,
    /// How long a stopping worker waits for its running work.
    pub drain_timeout: Duration,
    /// The tasks that the worker claims past its free seats.
    pub claims_past_seats: u32,
    /// The most database connections of the worker process.
    pub connections: u32,
    pub isolated: ModeConfiguration,
    pub shared_async: ModeConfiguration,
    pub shared_thread: ModeConfiguration,
    pub turns: TurnsConfiguration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartedConfiguration {
    OfProfile(Box<WorkerConfiguration>),
    /// The owner of the runs of a test runtime: it registers as a worker, and it
    /// has no profile and no child process. The declaration of a live check has
    /// none too, and it registers no worker.
    NoProfile,
}

/// The columns of the children of one mode. Each is NULL with no children; a
/// limit is NULL too when the profile sets none.
#[derive(Debug, Default)]
struct ModeColumns {
    children: Option<i32>,
    seats: Option<i32>,
    connections: Option<i32>,
    replaced_after_tasks: Option<i32>,
    replaced_above_bytes: Option<i64>,
}

/// The configuration columns of `perennial_workers`.
#[derive(Debug, Default)]
pub(super) struct ConfigurationColumns {
    beat_interval_micros: Option<i64>,
    self_stop_after_micros: Option<i64>,
    drain_timeout_micros: Option<i64>,
    claims_past_seats: Option<i32>,
    connections: Option<i32>,
    isolated: ModeColumns,
    shared_async: ModeColumns,
    shared_thread: ModeColumns,
    turn_linger_micros: Option<i64>,
    turn_time_slice_micros: Option<i64>,
    turn_time_limit_micros: Option<i64>,
    turn_crash_limit: Option<i16>,
}

/// The value of an interval column. A time past the range of the column holds
/// for ever, as the largest one does.
fn micros(time: Duration) -> Option<i64> {
    Some(i64::try_from(time.as_micros()).unwrap_or(i64::MAX))
}

/// The value of an integer column. The bounds of the profile settings are all
/// below the largest value of the column.
fn whole(number: u32) -> Option<i32> {
    match i32::try_from(number) {
        Ok(number) => Some(number),
        Err(refused) => panic!("the worker setting {number} is above its bound: {refused}"),
    }
}

impl ModeColumns {
    fn of(mode: &ModeConfiguration) -> Self {
        match mode {
            ModeConfiguration::NoChildren => Self::default(),
            ModeConfiguration::Children(children) => Self {
                children: whole(children.children),
                seats: whole(children.seats_per_child),
                connections: whole(children.connections_per_child),
                replaced_after_tasks: match children.replaced_after {
                    TaskLimitSetting::TaskLimit { tasks } => whole(tasks.get()),
                    TaskLimitSetting::NoTaskLimit {} => None,
                },
                replaced_above_bytes: match children.replaced_above {
                    MemoryLimitSetting::MemoryLimit { bytes } => {
                        Some(i64::try_from(bytes.get()).unwrap_or(i64::MAX))
                    }
                    MemoryLimitSetting::NoMemoryLimit {} => None,
                },
            },
        }
    }
}

impl ConfigurationColumns {
    pub(super) fn of(started: &StartedConfiguration) -> Self {
        let configuration = match started {
            StartedConfiguration::NoProfile => return Self::default(),
            StartedConfiguration::OfProfile(configuration) => configuration,
        };
        let turns = match configuration.turns {
            TurnsConfiguration::Turns(turns) => Self {
                turn_linger_micros: micros(turns.linger),
                turn_time_slice_micros: micros(turns.time_slice),
                turn_time_limit_micros: micros(turns.time_limit),
                turn_crash_limit: Some(turns.crash_limit),
                ..Self::default()
            },
            TurnsConfiguration::NoWorkflows => Self::default(),
        };
        Self {
            beat_interval_micros: micros(configuration.beat_interval),
            self_stop_after_micros: micros(configuration.self_stop_after),
            drain_timeout_micros: micros(configuration.drain_timeout),
            claims_past_seats: whole(configuration.claims_past_seats),
            connections: whole(configuration.connections),
            isolated: ModeColumns::of(&configuration.isolated),
            shared_async: ModeColumns::of(&configuration.shared_async),
            shared_thread: ModeColumns::of(&configuration.shared_thread),
            ..turns
        }
    }

    /// The values in the order of the insert of the worker row.
    pub(super) fn values(&self) -> [&(dyn ToSql + Sync); 23] {
        let Self {
            isolated,
            shared_async,
            shared_thread,
            ..
        } = self;
        [
            &self.beat_interval_micros,
            &self.self_stop_after_micros,
            &self.drain_timeout_micros,
            &self.turn_linger_micros,
            &self.turn_time_slice_micros,
            &self.turn_time_limit_micros,
            &self.turn_crash_limit,
            &self.claims_past_seats,
            &self.connections,
            &isolated.children,
            &isolated.connections,
            &isolated.replaced_after_tasks,
            &isolated.replaced_above_bytes,
            &shared_async.children,
            &shared_async.seats,
            &shared_async.connections,
            &shared_async.replaced_after_tasks,
            &shared_async.replaced_above_bytes,
            &shared_thread.children,
            &shared_thread.seats,
            &shared_thread.connections,
            &shared_thread.replaced_after_tasks,
            &shared_thread.replaced_above_bytes,
        ]
    }
}
