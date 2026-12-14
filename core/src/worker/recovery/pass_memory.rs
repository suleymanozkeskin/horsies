//! What the recovery turns of one worker remember between passes.
//!
//! The coordinator of a worker owns one [`ReaperPassMemory`] for its life. It
//! holds the two things that a pass cannot read from the database: the
//! observations of the death tracker, the instant of the last purge pass, and
//! the failures in a row of each step.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use crate::worker::recovery::failure_log::FailureStreaks;
use crate::worker::recovery::owner_gone::OwnerDeathTracker;

/// When the purge step ran last, on the monotonic clock of the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeCadence {
    /// No purge pass ended without an error yet.
    NeverRan,
    /// The last purge pass that ended without an error ended at `at`.
    RanAt { at: Instant },
}

impl PurgeCadence {
    /// Whether the purge step is due at `now`: no pass ran yet, or the last
    /// one ran `every` or longer ago.
    pub fn is_due(&self, now: Instant, every: Duration) -> bool {
        match self {
            Self::NeverRan => true,
            Self::RanAt { at } => now.saturating_duration_since(*at) >= every,
        }
    }
}

/// The memory of one worker's recovery turns.
#[derive(Debug, Clone)]
pub struct ReaperPassMemory {
    /// The observed heartbeat counts of the peer workers.
    pub death_tracker: OwnerDeathTracker,
    /// When the purge step ran last.
    pub purge_cadence: PurgeCadence,
    /// The failures in a row of each step, for the log cadence.
    pub failure_streaks: FailureStreaks,
}

impl ReaperPassMemory {
    /// A memory that observed nothing: the tracker declares a worker stalled
    /// once its beat count stays unchanged for `death_span`, and the purge
    /// step is due at the first pass.
    pub fn new(death_span: Duration) -> Self {
        Self {
            death_tracker: OwnerDeathTracker::new(death_span),
            purge_cadence: PurgeCadence::NeverRan,
            failure_streaks: FailureStreaks::default(),
        }
    }

    /// Records that a purge pass ended without an error at `now`.
    pub fn record_purge_pass(&mut self, now: Instant) {
        self.purge_cadence = PurgeCadence::RanAt { at: now };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_purge_is_due_at_the_first_pass_and_again_after_its_interval() {
        let every = Duration::from_secs(60);
        let t0 = Instant::now();
        let mut memory = ReaperPassMemory::new(Duration::from_secs(30));
        assert!(memory.purge_cadence.is_due(t0, every));
        memory.record_purge_pass(t0);
        assert!(!memory
            .purge_cadence
            .is_due(t0 + Duration::from_secs(59), every));
        assert!(memory.purge_cadence.is_due(t0 + every, every));
    }
}
