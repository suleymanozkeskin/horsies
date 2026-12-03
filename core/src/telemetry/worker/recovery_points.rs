//! The recovery point of a worker: a reaper pass of the worker changed a
//! task row.
//!
//! | Point | Event | Metrics |
//! |---|---|---|
//! | [`WorkerTelemetry::task_recovered`], [`WorkerTelemetry::tasks_recovered`] | `TaskRecovered` per row | `horsies.recovery.tasks{action}` |
//! | [`WorkerTelemetry::gate_lost`] | none | `horsies.recovery.gate.lost` |
//! | [`WorkerTelemetry::gate_busy_past_bound`] | none | `horsies.recovery.gate.busy_past_bound` |

use chrono::Utc;
use uuid::Uuid;

use super::{TelemetryOn, WorkerTelemetry};
use crate::broker::stale_recovery::RecoveredTask;
use crate::events::{self, TaskRecovered};
use crate::telemetry::labels::RecoveryAction;

impl WorkerTelemetry {
    /// A reaper pass of this worker lost the cluster-wide reaper gate.
    pub(crate) fn gate_lost(&self) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.recovery_gate_lost.add((), 1);
            }
        }
    }

    /// A run of reaper intervals of this worker in which another session
    /// held the cluster-wide reaper gate passed its report bound.
    pub(crate) fn gate_busy_past_bound(&self) {
        match self {
            Self::Off => {}
            Self::On(on) => {
                let _recorded = on.metrics.recovery_gate_busy_past_bound.add((), 1);
            }
        }
    }

    /// A reaper pass changed task `task_id` (`task_name` on `queue_name`)
    /// with `action`: one `TaskRecovered` and one count of `action`.
    pub(crate) fn task_recovered(
        &self,
        task_id: Uuid,
        task_name: &str,
        queue_name: &str,
        action: RecoveryAction,
    ) {
        match self {
            Self::Off => {}
            Self::On(on) => on.task_recovered(task_id, task_name, queue_name, action),
        }
    }

    /// A reaper pass changed each row of `tasks` with `action`: one
    /// `TaskRecovered` and one count of `action` per row, in the order of
    /// `tasks`.
    pub(crate) fn tasks_recovered(&self, tasks: &[RecoveredTask], action: RecoveryAction) {
        match self {
            Self::Off => {}
            Self::On(on) => tasks.iter().for_each(|task| {
                on.task_recovered(task.task_id, &task.task_name, &task.queue_name, action);
            }),
        }
    }
}

impl TelemetryOn {
    fn task_recovered(
        &self,
        task_id: Uuid,
        task_name: &str,
        queue_name: &str,
        action: RecoveryAction,
    ) {
        let _counted = self.metrics.recovery_tasks.add((action,), 1);
        let _emitted = self.emit(|| TaskRecovered {
            at: Utc::now(),
            task_id,
            task_name: events::TaskName::cut(task_name),
            queue: events::QueueName::cut(queue_name),
            action,
        });
    }
}
