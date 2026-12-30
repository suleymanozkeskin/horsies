//! The claim points of a worker parent. Each point is one method of
//! [`WorkerTelemetry`]: with [`WorkerTelemetry::Off`] it is one branch; with
//! [`WorkerTelemetry::On`] it records the metrics of its step.
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::claimed`] | `perennial.task.queue.duration` |
//! | [`WorkerTelemetry::released`] | `perennial.task.claims.released` |
//! | [`WorkerTelemetry::claim_dropped`] | `perennial.task.claims.released` |
//! | [`WorkerTelemetry::begins_refused`] | `perennial.task.begins.refused` |
//! | [`WorkerTelemetry::wake_up_begin_refused`] | `perennial.workflow.wake_up.begins.refused` |
//! | [`WorkerTelemetry::claim_pass`] | `perennial.worker.claim.passes` |
//! | [`WorkerTelemetry::attempt_placed`] | `perennial.task.slot_wait.duration` |
//! | [`WorkerTelemetry::beats_failed_read`] | `perennial.worker.beats.failed` |
//! | [`WorkerTelemetry::listener_event`] | `perennial.worker.listener.events` |

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{QueueLabel, TaskLabel, TelemetryOn, WorkerTelemetry};
use crate::worker::claim_pass::DroppedClaimCause;
use crate::worker::executor::slots::{ChildPlacement, ClaimRead, ClaimedTask, Placed};
use perennial_core_model::core::lifecycle::SlotWait;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_telemetry::telemetry::labels::{
    ClaimPassResult, ClaimReleaseReason, ListenerEvent, RefusedBeginState,
};

/// The facts of one claimed row that give its queue wait: the time from the
/// due time of the task to its claim, both from the database clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueueWaitFacts<'a> {
    pub queue_name: &'a str,
    pub execution: ExecutionMode,
    pub due_at: DateTime<Utc>,
    pub claimed_at: DateTime<Utc>,
}

impl WorkerTelemetry {
    /// The claim statement returned a row with the facts `facts`: one queue
    /// wait.
    pub(crate) fn claimed(&self, facts: &QueueWaitFacts<'_>) {
        match self {
            Self::Off => {}
            Self::On(on) => on.claimed(facts),
        }
    }

    /// The worker released a claimed task before it reached a child, for
    /// `reason`.
    pub(crate) fn released(&self, reason: ClaimReleaseReason) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.claims_released.add((reason,), 1);
            }
        }
    }

    /// The worker dropped a claim at its begin, for `cause`.
    pub(crate) fn claim_dropped(&self, cause: DroppedClaimCause) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.claims_released.add((cause.reason(),), 1);
            }
        }
    }

    /// The database refused the begins of `attempts` claimed attempts with `sqlstate`,
    /// for a cause that is not of their runs.
    pub(crate) fn begins_refused(&self, sqlstate: &str, attempts: usize) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let state = RefusedBeginState::of(sqlstate);
                let attempts = u64::try_from(attempts).unwrap_or(u64::MAX);
                let _recorded = on.metrics.begins_refused.add((state,), attempts);
            }
        }
    }

    /// The database refused the begin of one claimed wake-up with `sqlstate`, for a cause
    /// that stays.
    pub(crate) fn wake_up_begin_refused(&self, sqlstate: &str) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let state = RefusedBeginState::of(sqlstate);
                let _recorded = on.metrics.wake_up_begins_refused.add((state,), 1);
            }
        }
    }

    /// A child took `task`, whose claim result the worker read at `read`:
    /// one slot wait. A task that no child took records nothing here.
    pub(crate) fn attempt_placed(
        &self,
        task: &ClaimedTask,
        read: ClaimRead,
        placement: &ChildPlacement,
    ) {
        match (self, placement) {
            (Self::Off, _) | (_, ChildPlacement::NotPlaced) => {}
            (Self::On(on), ChildPlacement::Placed(placed)) => on.placed(task, read, placed),
        }
    }

    /// The worker beats failed `failed` more times since the last read.
    pub(crate) fn beats_failed_read(&self, failed: u64) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.beats_failed.add((), failed);
            }
        }
    }

    /// The claim wakes of the worker saw the listener event `event`.
    pub(crate) fn listener_event(&self, event: ListenerEvent) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.listener_events.add((event,), 1);
            }
        }
    }

    /// One pass of the claim loop ended with `result`.
    pub(crate) fn claim_pass(&self, result: ClaimPassResult) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.claim_passes.add((result,), 1);
            }
        }
    }
}

impl TelemetryOn {
    /// The value of the `queue` label of `queue_name`.
    pub(super) fn queue_label(&self, queue_name: &str) -> QueueLabel {
        self.registry.labels().queues.value_of(queue_name)
    }

    /// The value of the `task` label of `task_name`.
    pub(super) fn task_label(&self, task_name: &str) -> TaskLabel {
        self.registry.labels().tasks.value_of(task_name)
    }

    fn claimed(&self, facts: &QueueWaitFacts<'_>) {
        // The claim takes due rows only, so `due_at <= claimed_at` on the
        // one database clock; a due time after the claim counts as no wait.
        let queue_wait = (facts.claimed_at - facts.due_at)
            .to_std()
            .unwrap_or(Duration::ZERO);
        let _recorded = self.metrics.queue_duration.observe(
            (self.queue_label(facts.queue_name), facts.execution),
            queue_wait,
        );
    }

    fn placed(&self, task: &ClaimedTask, read: ClaimRead, placed: &Placed) {
        let slot_wait = SlotWait::between(read.at, placed.at).duration();
        let _recorded = self.metrics.slot_wait.observe((task.execution,), slot_wait);
    }
}
