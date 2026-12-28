//! The slot wait of a claimed task: the time from the read of the claim
//! result to the instant a child took the task, on the monotonic clock of
//! the worker. It is recorded by `WorkerTelemetry::attempt_placed`.

use std::time::Duration;

use tokio::time::Instant;

/// How long a claimed task waited for a slot: from the instant the worker
/// read the claim result to the instant a child took the task, on the
/// monotonic clock of the worker. The same wait as the `AttemptPlaced` event
/// and the `perennial.task.slot_wait.duration` metric.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotWait(Duration);

impl SlotWait {
    /// The wait from `read_at`, when the worker read the claim result, to
    /// `placed_at`, when a child took the task. A placement before the read
    /// cannot occur on a monotonic clock; it counts as no wait. Pure.
    pub fn between(read_at: Instant, placed_at: Instant) -> SlotWait {
        SlotWait(placed_at.saturating_duration_since(read_at))
    }

    pub fn duration(self) -> Duration {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_slot_wait_is_the_time_from_the_read_to_the_placement() {
        let read_at = Instant::now();
        let placed_at = read_at + Duration::from_micros(1_250);
        let wait = SlotWait::between(read_at, placed_at);
        assert_eq!(wait.duration(), Duration::from_micros(1_250));
    }

    #[test]
    fn a_placement_before_the_read_is_no_wait() {
        let placed_at = Instant::now();
        let read_at = placed_at + Duration::from_millis(3);
        assert_eq!(
            SlotWait::between(read_at, placed_at).duration(),
            Duration::ZERO
        );
    }
}
