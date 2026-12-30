//! The points of the child slots of a worker: a child sent its ready frame,
//! and a slot replaced its child. They record metrics only; each worker
//! snapshot sets `perennial.worker.slots.down` (`snapshot_points`).
//!
//! | Point | Metrics |
//! |---|---|
//! | [`WorkerTelemetry::child_started`] | `perennial.worker.children.started`, `perennial.worker.child.boot.duration` |
//! | [`WorkerTelemetry::child_replaced`] | `perennial.worker.children.replaced` |

use std::time::Duration;

use super::{TelemetryOn, WorkerTelemetry};
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_telemetry::telemetry::labels::ReplaceReason;

impl WorkerTelemetry {
    /// A child of kind `kind` sent its ready frame `boot_duration` after its
    /// boot began.
    pub(crate) fn child_started(&self, kind: ExecutionMode, boot_duration: Duration) {
        match self {
            Self::Off => {}
            Self::On(on) => on.child_started(kind, boot_duration),
        }
    }

    /// A child of kind `kind` left its slot for `reason`, and the slot boots
    /// a new child.
    pub(crate) fn child_replaced(&self, kind: ExecutionMode, reason: ReplaceReason) {
        match self {
            Self::Off => {}
            Self::On(on) => on.child_replaced(kind, reason),
        }
    }
}

impl TelemetryOn {
    fn child_started(&self, kind: ExecutionMode, boot_duration: Duration) {
        let _counted = self.metrics.children_started.add((kind,), 1);
        let _observed = self.metrics.child_boot.observe((kind,), boot_duration);
    }

    fn child_replaced(&self, kind: ExecutionMode, reason: ReplaceReason) {
        let _counted = self.metrics.children_replaced.add((kind, reason), 1);
    }
}
