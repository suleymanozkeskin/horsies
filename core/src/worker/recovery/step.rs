//! The steps of a reaper pass, and what a pass reports about their ends.
//!
//! A pass runs its steps one after the other, each on its own: a step that
//! fails is recorded and the next step runs. A pass ends early only for a
//! [`PassEnd`] other than [`PassEnd::Completed`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::broker::BrokerError;
use crate::core::history::errors::HistoryError;
use crate::worker::relay::RelayError;

/// The number of steps of a reaper pass.
pub const RECOVERY_STEP_COUNT: usize = 17;

/// One step of a reaper pass, in the order the pass runs them. The name of a
/// step is the `step` label of `perennial.recovery.pass.failures`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RecoveryStep {
    /// The two-read declaration of stalled workers as dead.
    DeclareDead,
    /// The reap of the entries that dead workers hold.
    ReapDeadWorkers,
    /// The return of claims whose lease expired.
    LeaseExpiry,
    /// The expiry of task runs past their deadline before an attempt.
    TaskDeadlines,
    /// The expiry of workflow wake-ups past their deadline.
    WakeUpDeadlines,
    /// The arrival of task runs at their run limit.
    TaskArrivals,
    /// The arrival of workflow runs at their run limit.
    WorkflowArrivals,
    /// The promotion of run limit waiters when a limit grew.
    LimitGrow,
    /// The sweep of run limit keys that stayed idle.
    IdleLimitKeys,
    /// The creation of the partition leaves ahead.
    PartitionCoverage,
    /// The close of ranges with no live work.
    PartitionClose,
    /// The drop of expired ranges and feed leaves.
    PartitionDrop,
    /// The one-time analyze of grown open leaves.
    PartitionAnalyze,
    /// The retention sweep of the operational tables.
    OperationalSweeps,
    /// The relay of the held commands of the Perennial database.
    Relay,
    /// The wake of the waiters of changed values.
    ChangeWaiters,
    /// The purge of the pinned leaves.
    Purge,
}

impl RecoveryStep {
    /// Every step, in the order of a pass.
    pub const ALL: [RecoveryStep; RECOVERY_STEP_COUNT] = [
        Self::DeclareDead,
        Self::ReapDeadWorkers,
        Self::LeaseExpiry,
        Self::TaskDeadlines,
        Self::WakeUpDeadlines,
        Self::TaskArrivals,
        Self::WorkflowArrivals,
        Self::LimitGrow,
        Self::IdleLimitKeys,
        Self::PartitionCoverage,
        Self::PartitionClose,
        Self::PartitionDrop,
        Self::PartitionAnalyze,
        Self::OperationalSweeps,
        Self::Relay,
        Self::ChangeWaiters,
        Self::Purge,
    ];

    /// The name of the step: its metric label and its log text. Pure.
    pub fn name(self) -> &'static str {
        match self {
            Self::DeclareDead => "declare_dead",
            Self::ReapDeadWorkers => "reap_dead_workers",
            Self::LeaseExpiry => "lease_expiry",
            Self::TaskDeadlines => "task_deadlines",
            Self::WakeUpDeadlines => "wake_up_deadlines",
            Self::TaskArrivals => "task_arrivals",
            Self::WorkflowArrivals => "workflow_arrivals",
            Self::LimitGrow => "limit_grow",
            Self::IdleLimitKeys => "idle_limit_keys",
            Self::PartitionCoverage => "partition_coverage",
            Self::PartitionClose => "partition_close",
            Self::PartitionDrop => "partition_drop",
            Self::PartitionAnalyze => "partition_analyze",
            Self::OperationalSweeps => "operational_sweeps",
            Self::Relay => "relay",
            Self::ChangeWaiters => "change_waiters",
            Self::Purge => "purge",
        }
    }
}

/// Outcome of one step of a reaper pass: every non-done state is a distinct
/// variant, so an empty value never stands for off, not due, not reached, or
/// failed.
#[derive(Debug, Default)]
pub enum StepOutcome<T, E> {
    /// Turned off by [`super::ReaperPassOptions`].
    Off,
    /// Enabled, but its cadence was not yet due on this pass.
    NotDue,
    /// Not reached because the pass ended earlier (worker stop or closed pool).
    #[default]
    NotReached,
    /// Ran and failed with its typed error.
    Failed(E),
    /// Ran and produced its facts.
    Done(T),
}

impl<T, E> StepOutcome<T, E> {
    /// The facts when the step ran to completion.
    pub fn done(&self) -> Option<&T> {
        match self {
            Self::Done(value) => Some(value),
            Self::Off | Self::NotDue | Self::NotReached | Self::Failed(_) => None,
        }
    }

    /// The typed error when the step ran and failed.
    pub fn error(&self) -> Option<&E> {
        match self {
            Self::Failed(error) => Some(error),
            Self::Off | Self::NotDue | Self::NotReached | Self::Done(_) => None,
        }
    }

    /// Whether the step ran and succeeded.
    pub fn is_done(&self) -> bool {
        matches!(self, Self::Done(_))
    }

    #[cfg(test)]
    pub(crate) fn expect_done(&self) -> &T
    where
        T: std::fmt::Debug,
        E: std::fmt::Debug,
    {
        match self {
            Self::Done(value) => value,
            other @ (Self::Off | Self::NotDue | Self::NotReached | Self::Failed(_)) => {
                panic!("expected StepOutcome::Done, got {other:?}")
            }
        }
    }
}

/// Summary of a step that ran and failed, derived from [`StepOutcome::Failed`]
/// (or a failed partition sub-step/unit) for log cadence and metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryStepFailure {
    pub step: RecoveryStep,
    /// What failed, where and why, as text.
    pub cause: String,
}

/// Whether a step error means its database pool is closed.
pub(crate) trait StepPoolClosed {
    fn is_pool_closed(&self) -> bool;
}

impl StepPoolClosed for BrokerError {
    fn is_pool_closed(&self) -> bool {
        self.pool_is_closed()
    }
}

impl StepPoolClosed for HistoryError {
    fn is_pool_closed(&self) -> bool {
        self.pool_is_closed()
    }
}

impl StepPoolClosed for RelayError {
    fn is_pool_closed(&self) -> bool {
        self.pool_is_closed()
    }
}

/// Why a reaper pass ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PassEnd {
    /// Every step that the options turn on ran, or failed on its own.
    #[default]
    Completed,
    /// The worker stop was cancelled. The steps after it did not run.
    StoppedByWorker,
    /// A pool of the worker is closed, so no later statement can run. The
    /// steps after it did not run.
    PoolClosed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_steps_are_seventeen_with_distinct_names_in_pass_order() {
        let names: Vec<&str> = RecoveryStep::ALL.iter().map(|step| step.name()).collect();
        assert_eq!(names.len(), 17);
        let mut sorted = RecoveryStep::ALL;
        sorted.sort();
        assert_eq!(sorted, RecoveryStep::ALL);
        let mut unique = names.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), 17);
    }
}
