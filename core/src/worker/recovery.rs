//! Worker recovery support primitives: pass fencing, cluster-wide reaper gate,
//! dual-clock maintenance due tracking, early-coverage backoff spacing, and
//! bounded failure logging.

use uuid::Uuid;

use crate::log_targets::STALE_RUNNING_PASS;

pub(crate) mod early_coverage;
pub(crate) mod failure_log;
pub(crate) mod fence;
pub(crate) mod gate;
pub(crate) mod maintenance_due;

/// Emits the structured attempt-scoped log event when recovery marks a stale
/// running attempt as failed.
pub(crate) fn log_stale_running_task_failed(task_id: Uuid, attempt: u32, trace_id: Option<Uuid>) {
    tracing::info!(
        target: STALE_RUNNING_PASS,
        %task_id,
        attempt,
        trace_id = trace_id.map(tracing::field::display),
        "stale RUNNING task marked FAILED",
    );
}
