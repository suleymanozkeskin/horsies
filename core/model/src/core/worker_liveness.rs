//! The liveness timing of a worker, and the times in which its peers recover the
//! work of a lost one. The worker beats by it, and `check` prints it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::core::config::recovery::RecoveryConfig;
use crate::core::defaults::{
    CHILD_KILL_WAIT_MICROS, DEFAULT_BEAT_INTERVAL_MICROS, DEFAULT_LIVENESS_MARGIN_MICROS,
    DEFAULT_SELF_STOP_AFTER_MICROS,
};

/// Default duration waiting for a killed child process to exit before marking
/// its exit `NOT_SEEN` and stopping lease frames (5 s).
pub const CHILD_KILL_WAIT: Duration = Duration::from_micros(CHILD_KILL_WAIT_MICROS);

/// Invalid worker liveness timing configuration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LivenessTimingError {
    #[error("beat_interval must be greater than zero")]
    ZeroBeatInterval,
    #[error("self_stop_after ({self_stop_after:?}) must strictly exceed beat_interval ({beat_interval:?})")]
    SelfStopNotAboveBeatInterval {
        self_stop_after: Duration,
        beat_interval: Duration,
    },
    #[error("liveness_margin must be greater than zero")]
    ZeroLivenessMargin,
    #[error("child_kill_wait must be greater than zero")]
    ZeroChildKillWait,
}

/// Validated worker liveness timing parameters.
///
/// The timing invariant guarantees that a silent worker stops itself and kills
/// its child processes strictly before a peer can declare it dead:
///
/// ```text
/// death_span = self_stop_after + beat_interval + child_kill_wait + liveness_margin
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerLivenessTiming {
    /// Cadence between worker beats (`T_beat`).
    pub beat_interval: Duration,
    /// Monotonic silence bound after which the worker stops itself (`T_self`).
    pub self_stop_after: Duration,
    /// Safety margin added on top of self-stop, beat interval, and kill wait (`T_margin`).
    pub liveness_margin: Duration,
    /// Bound waiting for killed child processes to exit (`T_kill`, default `CHILD_KILL_WAIT`).
    pub child_kill_wait: Duration,
}

impl Default for WorkerLivenessTiming {
    fn default() -> Self {
        Self {
            beat_interval: Duration::from_micros(DEFAULT_BEAT_INTERVAL_MICROS),
            self_stop_after: Duration::from_micros(DEFAULT_SELF_STOP_AFTER_MICROS),
            liveness_margin: Duration::from_micros(DEFAULT_LIVENESS_MARGIN_MICROS),
            child_kill_wait: CHILD_KILL_WAIT,
        }
    }
}

impl WorkerLivenessTiming {
    /// Constructs and validates worker liveness timing with an explicit
    /// `child_kill_wait`.
    pub fn new(
        beat_interval: Duration,
        self_stop_after: Duration,
        liveness_margin: Duration,
        child_kill_wait: Duration,
    ) -> Result<Self, LivenessTimingError> {
        if beat_interval.is_zero() {
            return Err(LivenessTimingError::ZeroBeatInterval);
        }
        if self_stop_after <= beat_interval {
            return Err(LivenessTimingError::SelfStopNotAboveBeatInterval {
                self_stop_after,
                beat_interval,
            });
        }
        if liveness_margin.is_zero() {
            return Err(LivenessTimingError::ZeroLivenessMargin);
        }
        if child_kill_wait.is_zero() {
            return Err(LivenessTimingError::ZeroChildKillWait);
        }
        Ok(Self {
            beat_interval,
            self_stop_after,
            liveness_margin,
            child_kill_wait,
        })
    }

    /// Constructs timing with the default [`CHILD_KILL_WAIT`] (5 s).
    pub fn with_default_kill_wait(
        beat_interval: Duration,
        self_stop_after: Duration,
        liveness_margin: Duration,
    ) -> Result<Self, LivenessTimingError> {
        Self::new(
            beat_interval,
            self_stop_after,
            liveness_margin,
            CHILD_KILL_WAIT,
        )
    }

    /// Derives worker liveness timing from a validated [`RecoveryConfig`].
    pub fn from_recovery_config(config: &RecoveryConfig) -> Result<Self, LivenessTimingError> {
        Self::with_default_kill_wait(
            Duration::from_micros(config.beat_interval_micros),
            Duration::from_micros(config.self_stop_after_micros),
            Duration::from_micros(config.liveness_margin_micros),
        )
    }

    /// Total monotonic span (`T_dead`) a worker's `beat_count` must remain
    /// unchanged before peers may declare it dead:
    /// `self_stop_after + beat_interval + child_kill_wait + liveness_margin`.
    pub fn death_span(&self) -> Duration {
        self.self_stop_after
            .saturating_add(self.beat_interval)
            .saturating_add(self.child_kill_wait)
            .saturating_add(self.liveness_margin)
    }

    /// The span between the declaration of the death of this worker and the
    /// settlement of its begun work: `beat_interval + child_kill_wait`. A worker
    /// that still runs, because its clocks did not show how long it stood still,
    /// learns of its death at its next beat and then kills its children. So no
    /// retry of its work begins beside them.
    pub fn settle_span(&self) -> Duration {
        self.beat_interval.saturating_add(self.child_kill_wait)
    }
}

/// The wait of the recovery loop between two turns: the shortest of the check
/// interval, the claim lease and the beat interval, all above zero (the config
/// bounds are one second and up). A claim lease that passes is then seen
/// within one more lease. A beat count changes at most once per beat interval,
/// so a turn at that rate sees each change ([`LostWorkerTimes`] says when a dead
/// worker is recovered). Pure.
pub fn recovery_turn_interval(
    check_interval: Duration,
    claim_lease: Duration,
    beat_interval: Duration,
) -> Duration {
    check_interval.min(claim_lease).min(beat_interval)
}

/// The recovery turns that [`LostWorkerTimes::recovered_within`] counts: one until
/// a reaper reads the last beat count, one until the turn that declares the death,
/// and one for the run time of the turns themselves.
pub const RECOVERY_TURNS_OF_A_LOST_WORKER: u32 = 3;

/// The times from the last beat of a lost worker to the recovery of its work, as
/// a worker with the same settings recovers it. The one home of the bound that
/// `check` prints and that the page on heartbeats states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LostWorkerTimes {
    pub timing: WorkerLivenessTiming,
    /// The wait between two recovery turns ([`recovery_turn_interval`]).
    pub recovery_turn: Duration,
}

impl LostWorkerTimes {
    /// The times of a worker of the validated `config`.
    ///
    /// Errors: the liveness timing of the config is refused.
    pub fn from_recovery_config(config: &RecoveryConfig) -> Result<Self, LivenessTimingError> {
        let timing = WorkerLivenessTiming::from_recovery_config(config)?;
        Ok(Self {
            timing,
            recovery_turn: recovery_turn_interval(
                Duration::from_micros(config.check_interval_micros),
                Duration::from_micros(config.claim_lease_micros),
                timing.beat_interval,
            ),
        })
    }

    /// The longest time from the last beat to the recovery of the running work:
    /// the death span, the settle span and
    /// [`RECOVERY_TURNS_OF_A_LOST_WORKER`] recovery turns.
    ///
    /// The turns before the death do not add up, because each one reads the clock:
    /// the first read of the last count and the declaration each wait for one turn
    /// at most. The reaper wakes at the end of the settle span, so no turn waits
    /// there. The third turn covers the run time of the three turns that count, so
    /// the bound holds while a turn takes at most a third of its interval. It also
    /// needs a live worker with these settings that reaches the database. With a
    /// `self_stop_after` of 150 s and a `liveness_margin` of 10 s the bound is 320 s;
    /// measured: 276 s after a cut of the network, so at most 306 s after the last beat,
    /// which is up to one beat interval older than the cut. Pure.
    pub fn recovered_within(&self) -> Duration {
        self.timing
            .death_span()
            .saturating_add(self.timing.settle_span())
            .saturating_add(
                self.recovery_turn
                    .saturating_mul(RECOVERY_TURNS_OF_A_LOST_WORKER),
            )
    }
}
