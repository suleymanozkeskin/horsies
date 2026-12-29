//! What the worker did to a claimed task, as its events name it. The metrics count the same causes.

/// Why the worker released a claimed task before it ran (the `reason` label
/// of the claims-released metric, and the `reason` of a `ClaimReleased`
/// event).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::EventSchema)]
pub enum ReleaseReason {
    /// The worker is stopping.
    PoolStopping,
    /// No child could start.
    PoolFailed,
    /// Too many tasks wait for a slot.
    QueueFull,
    /// The task's route names a child kind that this worker does not run.
    NoChildOfItsKind,
    /// The runner heartbeats failed closed.
    RunnerBeatsFailedClosed,
    /// The worker stopped while the row waited for its queue cap.
    HeldForQueueCap,
    /// The claim pass found the workflow task not runnable.
    WorkflowNotRunnable,
    /// The claim pass returned a row of another class as `ISOLATED`.
    ReturnedAsIsolated,
    /// The claim pass returned a row of a task name that this worker does
    /// not register, while another worker can run it.
    RegisteredElsewhere,
    /// The claim pass returned a row of a task name that no live worker can
    /// run, while the grace of the row runs.
    AwaitingCapableWorker,
}

impl ReleaseReason {
    pub const ALL: [Self; 10] = [
        Self::PoolStopping,
        Self::PoolFailed,
        Self::QueueFull,
        Self::NoChildOfItsKind,
        Self::RunnerBeatsFailedClosed,
        Self::HeldForQueueCap,
        Self::WorkflowNotRunnable,
        Self::ReturnedAsIsolated,
        Self::RegisteredElsewhere,
        Self::AwaitingCapableWorker,
    ];
}

/// What the reaper did to a task row (the `action` of a `TaskRecovered` event).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, perennial_core_derive::EventSchema)]
pub enum RecoveryAction {
    /// A stale RUNNING row failed.
    RunningFailed,
    /// A stale RUNNING row got a retry.
    RunningRetried,
    /// A stale CLAIMED row went back to PENDING.
    ClaimRequeued,
    /// An orphaned workflow task was cancelled.
    OrphanCancelled,
    /// A PENDING row passed its `good_until` and expired.
    PendingExpired,
}

impl RecoveryAction {
    pub const ALL: [Self; 5] = [
        Self::RunningFailed,
        Self::RunningRetried,
        Self::ClaimRequeued,
        Self::OrphanCancelled,
        Self::PendingExpired,
    ];
}
