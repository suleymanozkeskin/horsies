use crate::broker::registries::RegistrationError;
use crate::broker::{
    is_retryable_statement_failure, BrokerError, ListenError, SessionCheckFailure,
};
use crate::worker::liveness::{BeatError, LivenessTimingError};
use crate::worker::worker_state::WorkerStateError;

/// Message emitted when a child process's `child_process_start` hook fails.
pub const CHILD_HOOK_FAILURE_MESSAGE: &str =
    "the child_process_start hook failed in a worker child";

/// Errors produced by worker operations.
#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    /// Broker or database error.
    #[error("broker error: {0}")]
    Broker(#[from] BrokerError),

    /// Task-history coverage or partition contract error.
    #[error("task-history error: {0}")]
    History(#[from] crate::core::history::errors::HistoryError),

    /// Registry registration conflict or failure during worker boot.
    #[error("worker registration failed: {0}")]
    Registration(#[from] RegistrationError),

    /// Worker beat write or release-line stage probe failure.
    #[error("worker beat error: {0}")]
    Beat(#[from] BeatError),

    /// Invalid worker liveness timing configuration.
    #[error("invalid worker liveness timing: {0}")]
    LivenessTiming(#[from] LivenessTimingError),

    /// Worker state snapshot validation or persistence failure.
    #[error("worker state snapshot error: {0}")]
    WorkerState(#[from] WorkerStateError),

    /// Monotonic liveness watchdog triggered a fail-closed self-stop.
    #[error("worker self-stopped (exit code {exit_code}): {reason}")]
    SelfStopped { reason: String, exit_code: i32 },

    /// Failed to spawn a dedicated OS thread for worker liveness.
    #[error("failed to start worker liveness thread: {0}")]
    LivenessThreadStart(std::io::Error),

    /// Worker configuration error.
    #[error("configuration error: {0}")]
    Config(String),

    /// A worker-lifetime service loop (reaper, worker state, scheduler) died
    /// without a shutdown request. Fail-fatal: a worker claiming with a dead
    /// service loop silently loses recovery passes or monitoring snapshots.
    #[error("service loop '{service}' {reason}; worker stopped")]
    ServiceLoopDied {
        service: &'static str,
        reason: String,
    },

    /// A check of the worker's database start that runs no DDL did not finish
    /// within `bound`. Retryable: the start runs again after a backoff.
    #[error("a worker start check did not finish within {bound:?}")]
    StartTimedOut { bound: std::time::Duration },

    /// The last attempt of the worker start found the partition coverage gate
    /// held by another process and spent the start retry budget. Retryable.
    #[error(
        "the partition coverage gate (coverage_gate_busy) is still held by another process \
         after the worker start waited {} ms over {attempts} attempts",
        .waited.as_millis()
    )]
    CoverageGateBusy {
        waited: std::time::Duration,
        attempts: u64,
    },

    /// The profile's CPU placement cannot be planned or applied on this host.
    #[error("worker child start failed: {0}")]
    PlacementRefused(String),

    /// The spawner thread of the children could not start.
    #[error("worker child start failed: {0}")]
    SpawnerStart(String),

    /// The preload process of an `app` preload profile refused or did not report ready.
    #[error("worker child start failed: the preload parent refused: {reason}")]
    PreloadRefused { reason: String },

    /// A `child_process_start` hook failed in a child at the start. Never retried.
    #[error("{CHILD_HOOK_FAILURE_MESSAGE}")]
    ChildHookFailed,

    /// No child could start at worker boot.
    #[error("worker child start failed: {0}")]
    ChildrenStartFailed(String),

    /// After the start, no replacement child can start.
    #[error("worker child pool failed: {0}")]
    PoolFailed(String),

    /// A child's measured memory baseline is at or above its memory limit.
    #[error("child memory baseline exceeds limit: {0}")]
    BaselineOverLimit(String),

    /// The session check of the worker boot did not pass.
    #[error("session URL check failed: {0}")]
    SessionCheck(SessionCheckFailure),

    /// The broker's listener refused a notification subscription.
    #[error("listener subscription failed: {0}")]
    Listener(ListenError),
}

impl WorkerError {
    /// Whether this error is transient and the operation can be retried.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Broker(error) => error.is_retryable(),
            Self::History(error) => error.is_retryable(),
            Self::Registration(RegistrationError::Statement(_)) => true,
            Self::Registration(_) => false,
            Self::Beat(error) => error.is_retryable(),
            Self::LivenessTiming(_) => false,
            Self::WorkerState(WorkerStateError::Statement(failure)) => {
                is_retryable_statement_failure(failure)
            }
            Self::WorkerState(_) => false,
            Self::SelfStopped { .. } | Self::LivenessThreadStart(_) => false,
            Self::Config(_) | Self::ServiceLoopDied { .. } => false,
            Self::StartTimedOut { .. } | Self::CoverageGateBusy { .. } => true,
            Self::PlacementRefused(_)
            | Self::SpawnerStart(_)
            | Self::PreloadRefused { .. }
            | Self::ChildHookFailed
            | Self::ChildrenStartFailed(_)
            | Self::PoolFailed(_)
            | Self::BaselineOverLimit(_) => false,
            Self::SessionCheck(failure) => failure.is_retryable(),
            Self::Listener(refused) => refused.is_retryable(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The failure text names the current start hook, never the removed
    /// `on_child_start` name.
    #[test]
    fn the_child_hook_failure_text_names_the_child_process_start_hook() {
        let displayed = WorkerError::ChildHookFailed.to_string();
        assert_eq!(displayed, CHILD_HOOK_FAILURE_MESSAGE);
        assert!(displayed.contains("child_process_start"), "{displayed}");
        assert!(!displayed.contains("on_child_start"), "{displayed}");
    }
}
