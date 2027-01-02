//! The recovery points of a worker: what a reaper pass of the worker
//! changed, and the steps that failed.
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::reaper_pass`] | `perennial.recovery.rows{action}`, `perennial.recovery.pass.failures{step}`, `perennial.recovery.runs.waiting_for_partition{step}`, `perennial.tasks.not_shared{task,placement}` |

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::{TelemetryOn, WorkerTelemetry};
use crate::worker::recovery::{ReaperPassReport, RecoveryStep};
use perennial_core_model::core::width::u64_of_usize;
use perennial_core_store::broker::task_placements::{NotSharedPlacement, TaskNotShared};
use perennial_core_store::history::purge::PurgePassReport;
use perennial_core_telemetry::telemetry::labels::{
    DeadlineStep, PassFailure, PlacementLabel, ReaperAction, RelaySource,
};

/// The metric label of a failed step. Pure.
pub(crate) fn failed_step_of(step: RecoveryStep) -> PassFailure {
    match step {
        RecoveryStep::DeclareDead => PassFailure::DeclareDead,
        RecoveryStep::ReapDeadWorkers => PassFailure::ReapDeadWorkers,
        RecoveryStep::LeaseExpiry => PassFailure::LeaseExpiry,
        RecoveryStep::TaskDeadlines => PassFailure::TaskDeadlines,
        RecoveryStep::WakeUpDeadlines => PassFailure::WakeUpDeadlines,
        RecoveryStep::TaskArrivals => PassFailure::TaskArrivals,
        RecoveryStep::WorkflowArrivals => PassFailure::WorkflowArrivals,
        RecoveryStep::LimitGrow => PassFailure::LimitGrow,
        RecoveryStep::IdleLimitKeys => PassFailure::IdleLimitKeys,
        RecoveryStep::TaskPlacements => PassFailure::TaskPlacements,
        RecoveryStep::PartitionCoverage => PassFailure::PartitionCoverage,
        RecoveryStep::PartitionClose => PassFailure::PartitionClose,
        RecoveryStep::PartitionDrop => PassFailure::PartitionDrop,
        RecoveryStep::PartitionAnalyze => PassFailure::PartitionAnalyze,
        RecoveryStep::OperationalSweeps => PassFailure::OperationalSweeps,
        RecoveryStep::Relay => PassFailure::Relay,
        RecoveryStep::ChangeWaiters => PassFailure::ChangeWaiters,
        RecoveryStep::Purge => PassFailure::Purge,
    }
}

/// How many rows each action of a reaper pass changed, for the actions
/// that changed one or more rows. Pure.
pub(crate) fn recovery_rows_of(report: &ReaperPassReport) -> Vec<(ReaperAction, u64)> {
    let mut rows = Vec::new();
    if let Some(declared) = report.declared_dead.done() {
        rows.push((ReaperAction::WorkerDeclaredDead, count(declared.len())));
    }
    if let Some(reaped) = report.reaped.done() {
        rows.push((
            ReaperAction::WorkerReaped,
            count(reaped.total_reaped_workers()),
        ));
        rows.push((
            ReaperAction::DeadWorkerClaimReleased,
            reaped.total_claimed_attempts_released(),
        ));
    }
    if let Some(&expired) = report.lease_expired_returned.done() {
        rows.push((ReaperAction::ClaimLeaseExpired, count(expired)));
    }
    rows.extend(expiry_rows_of(report));
    rows.extend(arrival_rows_of(report));
    if let Some(grow) = report.grow_pass.done() {
        rows.push((
            ReaperAction::LimitWaiterPromoted,
            count(grow.waiters_promoted),
        ));
    }
    if let Some(&swept) = report.idle_keys_swept.done() {
        rows.push((ReaperAction::IdleLimitKeySwept, count(swept)));
    }
    if let Some(change) = report.change_waiter_pass.done() {
        rows.push((ReaperAction::ChangeWaiterWoken, count(change.waiters_woken)));
    }
    if let Some(purge) = report.purge.done() {
        rows.extend(purge_rows_of(purge));
    }
    rows.retain(|(_, changed)| *changed > 0);
    rows
}

/// The rows that the purge step of a reaper pass deleted, by kind, summed
/// over the ranges of the pass. Pure.
pub(crate) fn purge_rows_of(purge: &PurgePassReport) -> [(ReaperAction, u64); 4] {
    let totals = purge.totals();
    [
        (
            ReaperAction::PurgedWorkflowRuns,
            count(totals.workflow_runs),
        ),
        (
            ReaperAction::PurgedWorkflowOwnedTaskRuns,
            count(totals.workflow_owned_task_runs),
        ),
        (
            ReaperAction::PurgedPlainTaskRuns,
            count(totals.plain_task_runs),
        ),
        (ReaperAction::PurgedFactRows, totals.rows),
    ]
}

/// The rows of the deadline passes of `report`. Pure.
fn expiry_rows_of(report: &ReaperPassReport) -> Vec<(ReaperAction, u64)> {
    let mut rows = Vec::new();
    if let Some(deadline) = report.deadline_pass.done() {
        rows.extend([
            (
                ReaperAction::TaskRunExpiredBeforeAttempt,
                count(deadline.expired_before_attempt),
            ),
            (
                ReaperAction::TaskRunExpiredWhileQueuePaused,
                count(deadline.expired_while_queue_paused),
            ),
            (
                ReaperAction::TaskRunExpiredWaitingForPlace,
                count(deadline.expired_waiting_for_limit_place),
            ),
        ]);
    }
    if let Some(wake_up) = report.wake_up_deadline_pass.done() {
        rows.extend([
            (
                ReaperAction::WorkflowRunExpiredWaitingForPlace,
                count(wake_up.expired_waiting_for_limit_place),
            ),
            (
                ReaperAction::WorkflowRunCancelledByEndWindowWaitingForPlace,
                count(wake_up.cancelled_by_end_window_waiting_for_limit_place),
            ),
            (
                ReaperAction::WorkflowRunEndingByEndWindowWhileQueuePaused,
                count(wake_up.paused_queue.entered_ending_by_end_window),
            ),
            (
                ReaperAction::WorkflowRunEndingByDeadlineWhileQueuePaused,
                count(wake_up.paused_queue.entered_ending_by_deadline),
            ),
        ]);
    }
    rows
}

/// How many runs each deadline step of `report` left waiting for a missing partition, for
/// the steps that ran to their end. Pure.
fn runs_waiting_for_partition_of(report: &ReaperPassReport) -> [Option<(DeadlineStep, usize)>; 2] {
    let tasks = report.deadline_pass.done().map(|pass| {
        (
            DeadlineStep::TaskDeadlines,
            pass.not_ended_partition_missing,
        )
    });
    let wake_ups = report.wake_up_deadline_pass.done().map(|pass| {
        (
            DeadlineStep::WakeUpDeadlines,
            pass.not_ended_partition_missing + pass.paused_queue.not_entered_partition_missing,
        )
    });
    [tasks, wake_ups]
}

/// The rows of the arrival passes of `report`. Pure.
fn arrival_rows_of(report: &ReaperPassReport) -> Vec<(ReaperAction, u64)> {
    let mut rows = Vec::new();
    if let Some(arrival) = report.arrival_pass.done() {
        rows.extend([
            (
                ReaperAction::ArrivalAdmitted,
                count(arrival.admitted_waiting),
            ),
            (ReaperAction::ArrivalQueued, count(arrival.queued_waiter)),
            (ReaperAction::ArrivalRefused, count(arrival.refused_ended)),
        ]);
    }
    if let Some(arrival) = report.workflow_arrival_pass.done() {
        rows.extend([
            (
                ReaperAction::WorkflowArrivalAdmitted,
                count(arrival.admitted_waiting),
            ),
            (
                ReaperAction::WorkflowArrivalQueued,
                count(arrival.queued_waiter),
            ),
            (
                ReaperAction::WorkflowArrivalRefused,
                count(arrival.refused_ended),
            ),
        ]);
    }
    rows
}

/// A count of rows as a counter step; a count past `u64` cannot occur on
/// any platform with 64-bit or smaller `usize`.
fn count(rows: usize) -> u64 {
    u64_of_usize(rows)
}

impl WorkerTelemetry {
    /// A reaper pass of this worker ended with `report`: one count of each
    /// action that changed a row, and the runs that wait for a partition. A
    /// deadline step that did not run to its end leaves its last value.
    pub(crate) fn reaper_pass(&self, report: &ReaperPassReport) {
        match self {
            Self::Off => {}
            Self::On(on) => on.reaper_pass(report),
        }
    }
}

impl TelemetryOn {
    /// Sets the series of each task of `tasks` to 1, and the series that were 1
    /// and are not in `tasks` to 0.
    fn tasks_not_shared(&self, tasks: &[TaskNotShared]) {
        let now: Vec<_> = tasks
            .iter()
            .map(|task| {
                let placement = match task.placement {
                    NotSharedPlacement::OnTest => PlacementLabel::OnTest,
                    NotSharedPlacement::RunsAlone => PlacementLabel::RunsAlone,
                };
                (self.task_label(&task.task_name), placement)
            })
            .collect();
        // A poisoned lock means a panic while it was held; the list is valid at each step.
        let mut before = self
            .not_shared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for series in before.iter().filter(|series| !now.contains(series)) {
            let _recorded = self.metrics.tasks_not_shared.set(*series, 0.0);
        }
        for series in &now {
            let _recorded = self.metrics.tasks_not_shared.set(*series, 1.0);
        }
        *before = now;
    }

    fn reaper_pass(&self, report: &ReaperPassReport) {
        for failure in report.failures() {
            let _recorded = self
                .metrics
                .recovery_failures
                .add((failed_step_of(failure.step),), 1);
        }
        for (action, changed) in recovery_rows_of(report) {
            let _recorded = self.metrics.recovery_rows.add((action,), changed);
        }
        for (step, runs) in runs_waiting_for_partition_of(report).into_iter().flatten() {
            let _recorded = self
                .metrics
                .runs_waiting_for_partition
                .set((step,), runs as f64);
        }
        if let Some(tasks) = report.tasks_not_shared.done() {
            self.tasks_not_shared(tasks);
        }
        if let Some(purge) = report.purge.done() {
            let _recorded = self
                .metrics
                .retention_clock_not_counted
                .set((), purge.time_not_counted.as_secs_f64());
        }
        if let Some(relay) = report.relay.done() {
            self.relay_pass(RelaySource::PerennialDatabase, relay);
        }
    }
}
