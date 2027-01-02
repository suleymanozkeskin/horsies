//! The route of what a worker started with.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use axum::extract::{Path, State};
use axum::Json;
use serde::Serialize;

use perennial_core_model::core::config::worker_profile::{MemoryLimitSetting, TaskLimitSetting};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::ops::worker_configuration::{
    read_worker_start, RegisteredWorker, WorkerStart, WorkerStartRead,
};
use perennial_core_store::broker::registries::{
    ModeConfiguration, StartedConfiguration, TurnsConfiguration, WorkerConfiguration,
};

use super::app::WebState;
use super::common::{parse_whole, ApiCode, ApiError};

/// The child processes of one execution mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ChildrenView {
    pub children: u32,
    pub seats_per_child: u32,
    pub connections_per_child: u32,
    /// `None`: no number of tasks replaces a child.
    pub replaced_after_tasks: Option<u32>,
    /// `None`: no size of its memory replaces a child.
    pub replaced_above_bytes: Option<u64>,
}

/// The limits of one workflow turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct TurnsView {
    pub linger_ms: u64,
    pub time_slice_ms: u64,
    pub time_limit_ms: u64,
    pub crash_limit: i16,
}

/// The settings of the profile of a worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ProfileSettingsView {
    pub beat_interval_ms: u64,
    pub self_stop_after_ms: u64,
    pub drain_timeout_ms: u64,
    pub claims_past_seats: u32,
    pub connections: u32,
    /// `None`: the profile starts no child of the mode.
    pub isolated: Option<ChildrenView>,
    pub shared_async: Option<ChildrenView>,
    pub shared_thread: Option<ChildrenView>,
    /// `None`: the app of the worker has no workflow.
    pub turns: Option<TurnsView>,
}

#[derive(Debug, Serialize)]
pub(crate) struct QueuePriorityView {
    pub queue: String,
    pub priority: i16,
}

/// What a worker started with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct WorkerStartView {
    pub death_span_ms: u64,
    pub claim_lease_ms: u64,
    /// `None`: a test runtime registered this worker, with no profile.
    pub profile: Option<ProfileSettingsView>,
}

/// What a worker started with, and the priority of each queue.
#[derive(Debug, Serialize)]
pub(crate) struct WorkerConfigurationView {
    pub worker_id: i32,
    #[serde(flatten)]
    pub start: WorkerStartView,
    /// Every queue of the cluster, the first one claimed first.
    pub queues: Vec<QueuePriorityView>,
}

fn milliseconds(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

impl ChildrenView {
    fn of(mode: &ModeConfiguration) -> Option<Self> {
        match mode {
            ModeConfiguration::NoChildren => None,
            ModeConfiguration::Children(children) => Some(Self {
                children: children.children,
                seats_per_child: children.seats_per_child,
                connections_per_child: children.connections_per_child,
                replaced_after_tasks: match children.replaced_after {
                    TaskLimitSetting::TaskLimit { tasks } => Some(tasks.get()),
                    TaskLimitSetting::NoTaskLimit {} => None,
                },
                replaced_above_bytes: match children.replaced_above {
                    MemoryLimitSetting::MemoryLimit { bytes } => Some(bytes.get()),
                    MemoryLimitSetting::NoMemoryLimit {} => None,
                },
            }),
        }
    }
}

impl ProfileSettingsView {
    fn of(configuration: &WorkerConfiguration) -> Self {
        Self {
            beat_interval_ms: milliseconds(configuration.beat_interval),
            self_stop_after_ms: milliseconds(configuration.self_stop_after),
            drain_timeout_ms: milliseconds(configuration.drain_timeout),
            claims_past_seats: configuration.claims_past_seats,
            connections: configuration.connections,
            isolated: ChildrenView::of(&configuration.isolated),
            shared_async: ChildrenView::of(&configuration.shared_async),
            shared_thread: ChildrenView::of(&configuration.shared_thread),
            turns: match configuration.turns {
                TurnsConfiguration::NoWorkflows => None,
                TurnsConfiguration::Turns(turns) => Some(TurnsView {
                    linger_ms: milliseconds(turns.linger),
                    time_slice_ms: milliseconds(turns.time_slice),
                    time_limit_ms: milliseconds(turns.time_limit),
                    crash_limit: turns.crash_limit,
                }),
            },
        }
    }
}

impl From<&WorkerStart> for WorkerStartView {
    fn from(start: &WorkerStart) -> Self {
        Self {
            death_span_ms: milliseconds(start.death_span),
            claim_lease_ms: milliseconds(start.claim_lease),
            profile: match &start.configuration {
                StartedConfiguration::NoProfile => None,
                StartedConfiguration::OfProfile(configuration) => {
                    Some(ProfileSettingsView::of(configuration))
                }
            },
        }
    }
}

impl WorkerConfigurationView {
    pub(crate) fn of(worker_id: i32, worker: &RegisteredWorker) -> Self {
        Self {
            worker_id,
            start: WorkerStartView::from(&worker.start),
            queues: worker
                .queues
                .iter()
                .map(|each| QueuePriorityView {
                    queue: each.queue.clone(),
                    priority: each.priority,
                })
                .collect(),
        }
    }
}

/// `GET /api/workers/{worker_id}/configuration`. Answers 404 for a worker that
/// is not registered.
pub(super) async fn worker_configuration(
    State(state): State<WebState>,
    Path(raw_id): Path<String>,
) -> Result<Json<WorkerConfigurationView>, ApiError> {
    let worker_id = parse_whole("worker id", &raw_id, 1)?;
    let worker_id = i32::try_from(worker_id)
        .map_err(|_| ApiError::invalid(format!("{raw_id:?} is not a worker id")))?;
    let pools = state.open().await?;
    let read = read_worker_start(pools.main(), StatementLog::Off, worker_id)
        .await
        .map_err(|error| ApiError::from_broker("worker configuration", &error))?;
    match read {
        WorkerStartRead::Registered(worker) => {
            Ok(Json(WorkerConfigurationView::of(worker_id, &worker)))
        }
        WorkerStartRead::NotRegistered => Err(ApiError::not_found(
            ApiCode::WorkerNotFound,
            format!("no worker {worker_id} is registered"),
        )),
    }
}
