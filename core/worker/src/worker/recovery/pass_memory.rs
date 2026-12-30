//! What the recovery turns and the purge turns of one worker remember between
//! passes.
//!
//! The coordinator of a worker owns one [`ReaperPassMemory`] for its life. It
//! holds what a pass cannot read from the database: the observations of the
//! death tracker, the instant of the last purge pass and where the purge of
//! each range goes on, where the relay step goes on, and the failures in a row
//! of each step. The purge loop of a worker owns one [`PurgeTurnMemory`] for its
//! life.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant, SystemTime};

use crate::worker::recovery::failure_log::FailureStreaks;
use crate::worker::recovery::owner_gone::{DeadWorkerClock, OwnerDeathTracker};
use crate::worker::relay::RelayWalk;
use perennial_core_store::history::purge::PurgePlaces;
use perennial_core_store::workflow_engine::graph_shape_sweep::GraphShapeSweepPosition;

/// A deadline tracked on both the monotonic clock and the wall clock.
///
/// The deadline is due once either clock reaches its target: the wall clock
/// keeps the timer from running late across a host sleep where the monotonic
/// clock pauses, and the monotonic clock keeps a wall-clock setback from
/// delaying the timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceDue {
    monotonic: Instant,
    wall: SystemTime,
}

impl MaintenanceDue {
    /// A deadline `interval` after `(monotonic, wall)`.
    pub fn after_from(monotonic: Instant, wall: SystemTime, interval: Duration) -> Self {
        Self {
            monotonic: monotonic + interval,
            wall: wall.checked_add(interval).unwrap_or(wall),
        }
    }

    /// Whether the deadline has been reached at `(monotonic, wall)`.
    pub fn is_due_at(&self, monotonic: Instant, wall: SystemTime) -> bool {
        monotonic >= self.monotonic || wall >= self.wall
    }
}

/// When the purge step ran last, on both the monotonic and wall clocks of the
/// worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PurgeCadence {
    /// No purge pass ended without an error yet.
    NeverRan,
    /// The last purge pass that ended without an error ended at `(monotonic, wall)`.
    RanAt {
        monotonic: Instant,
        wall: SystemTime,
    },
}

impl PurgeCadence {
    /// Whether the purge step is due at `(now, wall)`: no pass ran yet, or the
    /// last one ran `every` or longer ago on either clock.
    pub fn is_due_at(&self, now: Instant, wall: SystemTime, every: Duration) -> bool {
        match self {
            Self::NeverRan => true,
            Self::RanAt {
                monotonic,
                wall: ran_wall,
            } => MaintenanceDue::after_from(*monotonic, *ran_wall, every).is_due_at(now, wall),
        }
    }

    /// Whether the purge step is due at `now` (reading the current wall clock).
    pub fn is_due(&self, now: Instant, every: Duration) -> bool {
        self.is_due_at(now, SystemTime::now(), every)
    }
}

/// The memory of one worker's recovery turns.
#[derive(Debug, Clone)]
pub struct ReaperPassMemory {
    /// The observed heartbeat counts of the peer workers.
    pub death_tracker: OwnerDeathTracker,
    /// Since when this worker knows each dead peer.
    pub dead_worker_clock: DeadWorkerClock,
    /// The graph shape after which the next sweep of the shapes goes on.
    pub graph_shape_sweep: GraphShapeSweepPosition,
    /// When the purge step ran last.
    pub purge_cadence: PurgeCadence,
    /// Where the purge of each range goes on.
    pub purge_places: PurgePlaces,
    /// Where the relay step goes on in the held commands.
    pub(crate) relay_walk: RelayWalk,
    /// The failures in a row of each step, for the log cadence.
    pub failure_streaks: FailureStreaks,
}

impl Default for ReaperPassMemory {
    fn default() -> Self {
        Self::new()
    }
}

impl ReaperPassMemory {
    /// A memory that observed nothing: no worker is stalled yet, and the purge
    /// step is due at the first pass.
    pub fn new() -> Self {
        Self {
            death_tracker: OwnerDeathTracker::new(),
            dead_worker_clock: DeadWorkerClock::new(),
            graph_shape_sweep: GraphShapeSweepPosition::default(),
            purge_cadence: PurgeCadence::NeverRan,
            purge_places: PurgePlaces::default(),
            relay_walk: RelayWalk::default(),
            failure_streaks: FailureStreaks::default(),
        }
    }

    /// Records that a purge pass ended without an error at `(now, wall)`.
    pub fn record_purge_pass_at(&mut self, now: Instant, wall: SystemTime) {
        self.purge_cadence = PurgeCadence::RanAt {
            monotonic: now,
            wall,
        };
    }

    /// Records that a purge pass ended without an error at `now` (reading the
    /// current wall clock).
    pub fn record_purge_pass(&mut self, now: Instant) {
        self.record_purge_pass_at(now, SystemTime::now());
    }
}

/// The memory of the purge turns of one worker.
#[derive(Debug, Clone, Default)]
pub struct PurgeTurnMemory {
    /// Where the purge of each range goes on.
    pub places: PurgePlaces,
    /// The failures in a row of the purge, for the log cadence.
    pub failure_streaks: FailureStreaks,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_purge_is_due_at_the_first_pass_and_again_after_its_interval() {
        let every = Duration::from_secs(60);
        let t0 = Instant::now();
        let w0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut memory = ReaperPassMemory::new();
        assert!(memory.purge_cadence.is_due_at(t0, w0, every));
        memory.record_purge_pass_at(t0, w0);
        assert!(!memory.purge_cadence.is_due_at(
            t0 + Duration::from_secs(59),
            w0 + Duration::from_secs(59),
            every,
        ));
        assert!(memory
            .purge_cadence
            .is_due_at(t0 + every, w0 + every, every));
    }

    #[test]
    fn a_host_sleep_that_the_monotonic_clock_did_not_count_makes_maintenance_due() {
        let every = Duration::from_secs(60);
        let t0 = Instant::now();
        let w0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut memory = ReaperPassMemory::new();
        memory.record_purge_pass_at(t0, w0);
        // Monotonic clock advanced by 5s, but host slept 120s on wall clock.
        assert!(memory.purge_cadence.is_due_at(
            t0 + Duration::from_secs(5),
            w0 + Duration::from_secs(120),
            every,
        ));
    }

    #[test]
    fn a_wall_clock_set_back_keeps_the_monotonic_deadline() {
        let every = Duration::from_secs(60);
        let t0 = Instant::now();
        let w0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut memory = ReaperPassMemory::new();
        memory.record_purge_pass_at(t0, w0);
        // Wall clock jumped backwards by 1 hour: monotonic deadline still holds.
        let earlier_wall = w0 - Duration::from_secs(3_600);
        assert!(!memory
            .purge_cadence
            .is_due_at(t0 + Duration::from_secs(59), earlier_wall, every,));
        assert!(memory
            .purge_cadence
            .is_due_at(t0 + every, earlier_wall, every));
    }
}
