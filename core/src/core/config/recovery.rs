//! Worker liveness, claim lease, and workflow wake-up timing configuration.

use serde::{Deserialize, Serialize};

use crate::core::defaults::{
    CHILD_KILL_WAIT_MICROS, DEFAULT_BEAT_INTERVAL_MICROS, DEFAULT_CLAIM_LEASE_MICROS,
    DEFAULT_LIVENESS_MARGIN_MICROS, DEFAULT_SELF_STOP_AFTER_MICROS,
    DEFAULT_SHUTDOWN_WAIT_LIMIT_MICROS, DEFAULT_WAKE_UP_LINGER_MICROS,
    DEFAULT_WAKE_UP_TIME_LIMIT_MICROS, DEFAULT_WAKE_UP_TIME_SLICE_MICROS,
    WORKER_STATE_LIVE_WINDOW_SECONDS,
};

/// Largest `worker_state_snapshot_interval_micros`: half the live window.
///
/// A worker reads as live only while its latest snapshot is inside the live
/// window. At half the window, the other half is room for a late snapshot
/// write.
pub const WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS: u64 =
    WORKER_STATE_LIVE_WINDOW_SECONDS * 1_000_000 / 2;

pub const BEAT_INTERVAL_MIN_MICROS: u64 = 1_000_000;
pub const BEAT_INTERVAL_MAX_MICROS: u64 = 120_000_000;

pub const SELF_STOP_AFTER_MIN_MICROS: u64 = 2_000_000;
/// Largest `self_stop_after_micros`: one hour.
pub const SELF_STOP_AFTER_MAX_MICROS: u64 = 3_600_000_000;

pub const LIVENESS_MARGIN_MIN_MICROS: u64 = 1_000_000;
pub const LIVENESS_MARGIN_MAX_MICROS: u64 = 600_000_000;

pub const CLAIM_LEASE_MIN_MICROS: u64 = 1_000_000;
pub const CLAIM_LEASE_MAX_MICROS: u64 = 3_600_000_000;

pub const SHUTDOWN_WAIT_LIMIT_MIN_MICROS: u64 = 1_000_000;
pub const SHUTDOWN_WAIT_LIMIT_MAX_MICROS: u64 = 3_600_000_000;

pub const WAKE_UP_CRASH_LIMIT_MIN: u32 = 1;
pub const WAKE_UP_CRASH_LIMIT_MAX: u32 = 1_000;

pub const WAKE_UP_TIME_LIMIT_MIN_MICROS: u64 = 1_000_000;
pub const WAKE_UP_TIME_LIMIT_MAX_MICROS: u64 = 3_600_000_000;

pub const WAKE_UP_TIME_SLICE_MIN_MICROS: u64 = 1_000_000;
pub const WAKE_UP_TIME_SLICE_MAX_MICROS: u64 = 600_000_000;

pub const WAKE_UP_LINGER_MIN_MICROS: u64 = 0;
pub const WAKE_UP_LINGER_MAX_MICROS: u64 = 60_000_000;

pub const CHECK_INTERVAL_MIN_MICROS: u64 = 1_000_000;
pub const CHECK_INTERVAL_MAX_MICROS: u64 = 600_000_000;

pub const SNAPSHOT_INTERVAL_MIN_MICROS: u64 = 1_000_000;

/// Worker liveness, claim lease, wake-up budgets, and periodic check intervals.
///
/// All time fields are whole microseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryConfig {
    /// Interval between worker liveness beats (1s–2min, default 30s).
    #[serde(default = "default_beat_interval_micros")]
    pub beat_interval_micros: u64,

    /// Silence duration after which a worker stops itself (2s–1hr, default 120s).
    /// Must be strictly greater than `beat_interval_micros`.
    #[serde(default = "default_self_stop_after_micros")]
    pub self_stop_after_micros: u64,

    /// Extra margin added to the worker death span (1s–10min, default 30s).
    #[serde(default = "default_liveness_margin_micros")]
    pub liveness_margin_micros: u64,

    /// Claim lease duration for claimed attempts and wake-ups (1s–1hr, default 60s).
    #[serde(default = "default_claim_lease_micros")]
    pub claim_lease_micros: u64,

    /// Maximum time a stopping worker waits for active work to drain (1s–1hr, default 300s).
    #[serde(default = "default_shutdown_wait_limit_micros")]
    pub shutdown_wait_limit_micros: u64,

    /// The crash count at which a workflow run is quarantined (1–1,000): blamed wake-ups,
    /// refused statements and unreadable records since the last wake-up that ran well.
    /// `None` on raw config defaults; required when workflows are declared.
    #[serde(default)]
    pub wake_up_crash_limit: Option<u32>,

    /// Total time limit for one workflow wake-up (1s–1hr, default 60s).
    /// Must be strictly greater than `wake_up_time_slice_micros + wake_up_linger_micros`.
    #[serde(default = "default_wake_up_time_limit_micros")]
    pub wake_up_time_limit_micros: u64,

    /// Per-turn time slice budget for one workflow wake-up (1s–10min, default 10s).
    #[serde(default = "default_wake_up_time_slice_micros")]
    pub wake_up_time_slice_micros: u64,

    /// Linger duration after a wake-up slice completes (0–60s, default 2s).
    #[serde(default = "default_wake_up_linger_micros")]
    pub wake_up_linger_micros: u64,

    /// Interval between background maintenance and recovery checks (1s–10min, default 30s).
    #[serde(default = "default_check_interval_micros")]
    pub check_interval_micros: u64,

    /// How often each worker persists a worker-state monitoring snapshot (1s to
    /// [`WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS`], half the live window; default 30s).
    #[serde(default = "default_worker_state_snapshot_interval_micros")]
    pub worker_state_snapshot_interval_micros: u64,
}

fn default_beat_interval_micros() -> u64 {
    DEFAULT_BEAT_INTERVAL_MICROS
}

fn default_self_stop_after_micros() -> u64 {
    DEFAULT_SELF_STOP_AFTER_MICROS
}

fn default_liveness_margin_micros() -> u64 {
    DEFAULT_LIVENESS_MARGIN_MICROS
}

fn default_claim_lease_micros() -> u64 {
    DEFAULT_CLAIM_LEASE_MICROS
}

fn default_shutdown_wait_limit_micros() -> u64 {
    DEFAULT_SHUTDOWN_WAIT_LIMIT_MICROS
}

fn default_wake_up_time_limit_micros() -> u64 {
    DEFAULT_WAKE_UP_TIME_LIMIT_MICROS
}

fn default_wake_up_time_slice_micros() -> u64 {
    DEFAULT_WAKE_UP_TIME_SLICE_MICROS
}

fn default_wake_up_linger_micros() -> u64 {
    DEFAULT_WAKE_UP_LINGER_MICROS
}

fn default_check_interval_micros() -> u64 {
    30_000_000
}

fn default_worker_state_snapshot_interval_micros() -> u64 {
    30_000_000
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            beat_interval_micros: default_beat_interval_micros(),
            self_stop_after_micros: default_self_stop_after_micros(),
            liveness_margin_micros: default_liveness_margin_micros(),
            claim_lease_micros: default_claim_lease_micros(),
            shutdown_wait_limit_micros: default_shutdown_wait_limit_micros(),
            wake_up_crash_limit: None,
            wake_up_time_limit_micros: default_wake_up_time_limit_micros(),
            wake_up_time_slice_micros: default_wake_up_time_slice_micros(),
            wake_up_linger_micros: default_wake_up_linger_micros(),
            check_interval_micros: default_check_interval_micros(),
            worker_state_snapshot_interval_micros: default_worker_state_snapshot_interval_micros(),
        }
    }
}

/// Validation error for [`RecoveryConfig`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecoveryConfigError {
    #[error("{field} ({value}) must be >= {min}")]
    BelowMinimum {
        field: &'static str,
        value: u64,
        min: u64,
    },

    #[error("{field} ({value}) must be <= {max}")]
    AboveMaximum {
        field: &'static str,
        value: u64,
        max: u64,
    },

    /// A snapshot interval above half the live window makes a live worker
    /// read as not live between its snapshots.
    #[error(
        "worker_state_snapshot_interval_micros={value} microseconds is above the cap of {cap} microseconds: \
         the cap is half the {window}s live window; a worker reads as live only \
         while its latest snapshot is inside the live window",
        window = WORKER_STATE_LIVE_WINDOW_SECONDS
    )]
    SnapshotIntervalAboveLiveWindowCap { value: u64, cap: u64 },

    /// `self_stop_after_micros` must strictly exceed `beat_interval_micros` so a healthy
    /// worker has time for beats to land before self-stopping.
    #[error(
        "self_stop_after_micros ({self_stop_after_micros} microseconds) must be strictly greater than \
         beat_interval_micros ({beat_interval_micros} microseconds)"
    )]
    SelfStopNotAboveBeatInterval {
        self_stop_after_micros: u64,
        beat_interval_micros: u64,
    },

    /// `wake_up_time_limit_micros` must strictly exceed `wake_up_time_slice_micros + wake_up_linger_micros`.
    #[error(
        "wake_up_time_limit_micros ({wake_up_time_limit_micros} microseconds) must be strictly greater than \
         wake_up_time_slice_micros ({wake_up_time_slice_micros} microseconds) + \
         wake_up_linger_micros ({wake_up_linger_micros} microseconds) = {slice_plus_linger_micros} microseconds"
    )]
    WakeUpTimeLimitNotAboveSlicePlusLinger {
        wake_up_time_limit_micros: u64,
        wake_up_time_slice_micros: u64,
        wake_up_linger_micros: u64,
        slice_plus_linger_micros: u64,
    },
}

impl RecoveryConfig {
    /// Total silent span in microseconds before other workers treat this worker as dead:
    /// `self_stop_after_micros + beat_interval_micros + CHILD_KILL_WAIT_MICROS + liveness_margin_micros`.
    pub fn death_span_micros(&self) -> u64 {
        self.self_stop_after_micros
            .saturating_add(self.beat_interval_micros)
            .saturating_add(CHILD_KILL_WAIT_MICROS)
            .saturating_add(self.liveness_margin_micros)
    }

    /// Validate all fields and cross-field ordering invariants.
    ///
    /// Returns every validation error found, not just the first.
    pub fn validate(&self) -> Vec<RecoveryConfigError> {
        let mut errors = Vec::new();

        check_bounds(
            &mut errors,
            "beat_interval_micros",
            self.beat_interval_micros,
            BEAT_INTERVAL_MIN_MICROS,
            BEAT_INTERVAL_MAX_MICROS,
        );
        check_bounds(
            &mut errors,
            "self_stop_after_micros",
            self.self_stop_after_micros,
            SELF_STOP_AFTER_MIN_MICROS,
            SELF_STOP_AFTER_MAX_MICROS,
        );
        check_bounds(
            &mut errors,
            "liveness_margin_micros",
            self.liveness_margin_micros,
            LIVENESS_MARGIN_MIN_MICROS,
            LIVENESS_MARGIN_MAX_MICROS,
        );
        check_bounds(
            &mut errors,
            "claim_lease_micros",
            self.claim_lease_micros,
            CLAIM_LEASE_MIN_MICROS,
            CLAIM_LEASE_MAX_MICROS,
        );
        check_bounds(
            &mut errors,
            "shutdown_wait_limit_micros",
            self.shutdown_wait_limit_micros,
            SHUTDOWN_WAIT_LIMIT_MIN_MICROS,
            SHUTDOWN_WAIT_LIMIT_MAX_MICROS,
        );
        if let Some(limit) = self.wake_up_crash_limit {
            check_bounds(
                &mut errors,
                "wake_up_crash_limit",
                u64::from(limit),
                u64::from(WAKE_UP_CRASH_LIMIT_MIN),
                u64::from(WAKE_UP_CRASH_LIMIT_MAX),
            );
        }
        check_bounds(
            &mut errors,
            "wake_up_time_limit_micros",
            self.wake_up_time_limit_micros,
            WAKE_UP_TIME_LIMIT_MIN_MICROS,
            WAKE_UP_TIME_LIMIT_MAX_MICROS,
        );
        check_bounds(
            &mut errors,
            "wake_up_time_slice_micros",
            self.wake_up_time_slice_micros,
            WAKE_UP_TIME_SLICE_MIN_MICROS,
            WAKE_UP_TIME_SLICE_MAX_MICROS,
        );
        check_bounds(
            &mut errors,
            "wake_up_linger_micros",
            self.wake_up_linger_micros,
            WAKE_UP_LINGER_MIN_MICROS,
            WAKE_UP_LINGER_MAX_MICROS,
        );
        check_bounds(
            &mut errors,
            "check_interval_micros",
            self.check_interval_micros,
            CHECK_INTERVAL_MIN_MICROS,
            CHECK_INTERVAL_MAX_MICROS,
        );

        if self.worker_state_snapshot_interval_micros < SNAPSHOT_INTERVAL_MIN_MICROS {
            errors.push(RecoveryConfigError::BelowMinimum {
                field: "worker_state_snapshot_interval_micros",
                value: self.worker_state_snapshot_interval_micros,
                min: SNAPSHOT_INTERVAL_MIN_MICROS,
            });
        } else if self.worker_state_snapshot_interval_micros
            > WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS
        {
            errors.push(RecoveryConfigError::SnapshotIntervalAboveLiveWindowCap {
                value: self.worker_state_snapshot_interval_micros,
                cap: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS,
            });
        }

        if self.self_stop_after_micros <= self.beat_interval_micros {
            errors.push(RecoveryConfigError::SelfStopNotAboveBeatInterval {
                self_stop_after_micros: self.self_stop_after_micros,
                beat_interval_micros: self.beat_interval_micros,
            });
        }

        let slice_plus_linger_micros = self
            .wake_up_time_slice_micros
            .saturating_add(self.wake_up_linger_micros);
        if self.wake_up_time_limit_micros <= slice_plus_linger_micros {
            errors.push(
                RecoveryConfigError::WakeUpTimeLimitNotAboveSlicePlusLinger {
                    wake_up_time_limit_micros: self.wake_up_time_limit_micros,
                    wake_up_time_slice_micros: self.wake_up_time_slice_micros,
                    wake_up_linger_micros: self.wake_up_linger_micros,
                    slice_plus_linger_micros,
                },
            );
        }

        errors
    }
}

fn check_bounds(
    errors: &mut Vec<RecoveryConfigError>,
    field: &'static str,
    value: u64,
    min: u64,
    max: u64,
) {
    if value < min {
        errors.push(RecoveryConfigError::BelowMinimum { field, value, min });
    } else if value > max {
        errors.push(RecoveryConfigError::AboveMaximum { field, value, max });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_engine_constants_and_validate() {
        let config = RecoveryConfig::default();
        assert_eq!(config.beat_interval_micros, 30_000_000);
        assert_eq!(config.self_stop_after_micros, 120_000_000);
        assert_eq!(config.liveness_margin_micros, 30_000_000);
        assert_eq!(config.claim_lease_micros, 60_000_000);
        assert_eq!(config.shutdown_wait_limit_micros, 300_000_000);
        assert_eq!(config.wake_up_crash_limit, None);
        assert_eq!(config.wake_up_time_limit_micros, 60_000_000);
        assert_eq!(config.wake_up_time_slice_micros, 10_000_000);
        assert_eq!(config.wake_up_linger_micros, 2_000_000);
        assert_eq!(config.check_interval_micros, 30_000_000);
        assert_eq!(config.worker_state_snapshot_interval_micros, 30_000_000);
        assert!(config.validate().is_empty(), "{:?}", config.validate());
    }

    #[test]
    fn death_span_sums_self_stop_beat_child_kill_and_margin() {
        let config = RecoveryConfig::default();
        assert_eq!(
            config.death_span_micros(),
            120_000_000 + 30_000_000 + CHILD_KILL_WAIT_MICROS + 30_000_000
        );
        assert_eq!(config.death_span_micros(), 185_000_000);

        let custom = RecoveryConfig {
            self_stop_after_micros: 90_000_000,
            beat_interval_micros: 15_000_000,
            liveness_margin_micros: 20_000_000,
            ..Default::default()
        };
        assert_eq!(
            custom.death_span_micros(),
            90_000_000 + 15_000_000 + 5_000_000 + 20_000_000
        );

        let saturating = RecoveryConfig {
            self_stop_after_micros: u64::MAX,
            ..Default::default()
        };
        assert_eq!(saturating.death_span_micros(), u64::MAX);
    }

    #[test]
    fn self_stop_must_strictly_exceed_beat_interval() {
        let equal = RecoveryConfig {
            beat_interval_micros: 30_000_000,
            self_stop_after_micros: 30_000_000,
            ..Default::default()
        };
        assert_eq!(
            equal.validate(),
            vec![RecoveryConfigError::SelfStopNotAboveBeatInterval {
                self_stop_after_micros: 30_000_000,
                beat_interval_micros: 30_000_000,
            }]
        );

        let above = RecoveryConfig {
            beat_interval_micros: 30_000_000,
            self_stop_after_micros: 30_001_000,
            ..Default::default()
        };
        assert!(above.validate().is_empty(), "{:?}", above.validate());
    }

    #[test]
    fn wake_up_time_limit_must_strictly_exceed_slice_plus_linger() {
        let equal = RecoveryConfig {
            wake_up_time_slice_micros: 10_000_000,
            wake_up_linger_micros: 2_000_000,
            wake_up_time_limit_micros: 12_000_000,
            ..Default::default()
        };
        assert_eq!(
            equal.validate(),
            vec![
                RecoveryConfigError::WakeUpTimeLimitNotAboveSlicePlusLinger {
                    wake_up_time_limit_micros: 12_000_000,
                    wake_up_time_slice_micros: 10_000_000,
                    wake_up_linger_micros: 2_000_000,
                    slice_plus_linger_micros: 12_000_000,
                }
            ]
        );

        let above = RecoveryConfig {
            wake_up_time_limit_micros: 12_001_000,
            ..equal
        };
        assert!(above.validate().is_empty(), "{:?}", above.validate());

        let zero_linger = RecoveryConfig {
            wake_up_time_slice_micros: 1_000_000,
            wake_up_linger_micros: 0,
            wake_up_time_limit_micros: 1_001_000,
            ..Default::default()
        };
        assert!(
            zero_linger.validate().is_empty(),
            "{:?}",
            zero_linger.validate()
        );
    }

    #[test]
    fn numeric_bounds_are_inclusive_and_refuse_one_step_out() {
        let min_valid = RecoveryConfig {
            beat_interval_micros: BEAT_INTERVAL_MIN_MICROS,
            self_stop_after_micros: SELF_STOP_AFTER_MIN_MICROS,
            liveness_margin_micros: LIVENESS_MARGIN_MIN_MICROS,
            claim_lease_micros: CLAIM_LEASE_MIN_MICROS,
            shutdown_wait_limit_micros: SHUTDOWN_WAIT_LIMIT_MIN_MICROS,
            wake_up_crash_limit: Some(WAKE_UP_CRASH_LIMIT_MIN),
            wake_up_time_limit_micros: WAKE_UP_TIME_SLICE_MIN_MICROS + 1,
            wake_up_time_slice_micros: WAKE_UP_TIME_SLICE_MIN_MICROS,
            wake_up_linger_micros: WAKE_UP_LINGER_MIN_MICROS,
            check_interval_micros: CHECK_INTERVAL_MIN_MICROS,
            worker_state_snapshot_interval_micros: SNAPSHOT_INTERVAL_MIN_MICROS,
        };
        assert!(
            min_valid.validate().is_empty(),
            "{:?}",
            min_valid.validate()
        );

        let max_valid = RecoveryConfig {
            beat_interval_micros: BEAT_INTERVAL_MAX_MICROS,
            self_stop_after_micros: SELF_STOP_AFTER_MAX_MICROS,
            liveness_margin_micros: LIVENESS_MARGIN_MAX_MICROS,
            claim_lease_micros: CLAIM_LEASE_MAX_MICROS,
            shutdown_wait_limit_micros: SHUTDOWN_WAIT_LIMIT_MAX_MICROS,
            wake_up_crash_limit: Some(WAKE_UP_CRASH_LIMIT_MAX),
            wake_up_time_limit_micros: WAKE_UP_TIME_LIMIT_MAX_MICROS,
            wake_up_time_slice_micros: WAKE_UP_TIME_SLICE_MAX_MICROS,
            wake_up_linger_micros: WAKE_UP_LINGER_MAX_MICROS,
            check_interval_micros: CHECK_INTERVAL_MAX_MICROS,
            worker_state_snapshot_interval_micros: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS,
        };
        assert!(
            max_valid.validate().is_empty(),
            "{:?}",
            max_valid.validate()
        );

        type BoundCase = (&'static str, fn(&mut RecoveryConfig), u64);

        let below_cases: &[BoundCase] = &[
            (
                "beat_interval_micros",
                |c| c.beat_interval_micros = BEAT_INTERVAL_MIN_MICROS - 1,
                BEAT_INTERVAL_MIN_MICROS,
            ),
            (
                "self_stop_after_micros",
                |c| {
                    c.beat_interval_micros = 1_000_000;
                    c.self_stop_after_micros = SELF_STOP_AFTER_MIN_MICROS - 1;
                },
                SELF_STOP_AFTER_MIN_MICROS,
            ),
            (
                "liveness_margin_micros",
                |c| c.liveness_margin_micros = LIVENESS_MARGIN_MIN_MICROS - 1,
                LIVENESS_MARGIN_MIN_MICROS,
            ),
            (
                "claim_lease_micros",
                |c| c.claim_lease_micros = CLAIM_LEASE_MIN_MICROS - 1,
                CLAIM_LEASE_MIN_MICROS,
            ),
            (
                "shutdown_wait_limit_micros",
                |c| c.shutdown_wait_limit_micros = SHUTDOWN_WAIT_LIMIT_MIN_MICROS - 1,
                SHUTDOWN_WAIT_LIMIT_MIN_MICROS,
            ),
            (
                "wake_up_crash_limit",
                |c| c.wake_up_crash_limit = Some(0),
                u64::from(WAKE_UP_CRASH_LIMIT_MIN),
            ),
            (
                "wake_up_time_limit_micros",
                |c| c.wake_up_time_limit_micros = WAKE_UP_TIME_LIMIT_MIN_MICROS - 1,
                WAKE_UP_TIME_LIMIT_MIN_MICROS,
            ),
            (
                "wake_up_time_slice_micros",
                |c| c.wake_up_time_slice_micros = WAKE_UP_TIME_SLICE_MIN_MICROS - 1,
                WAKE_UP_TIME_SLICE_MIN_MICROS,
            ),
            (
                "check_interval_micros",
                |c| c.check_interval_micros = CHECK_INTERVAL_MIN_MICROS - 1,
                CHECK_INTERVAL_MIN_MICROS,
            ),
            (
                "worker_state_snapshot_interval_micros",
                |c| c.worker_state_snapshot_interval_micros = SNAPSHOT_INTERVAL_MIN_MICROS - 1,
                SNAPSHOT_INTERVAL_MIN_MICROS,
            ),
        ];
        for &(field, mutate, expected_min) in below_cases {
            let mut config = RecoveryConfig::default();
            mutate(&mut config);
            let errors = config.validate();
            assert!(
                errors.iter().any(|e| matches!(
                    e,
                    RecoveryConfigError::BelowMinimum {
                        field: f,
                        min,
                        ..
                    } if *f == field && *min == expected_min
                )),
                "{field}: {errors:?}"
            );
        }

        let above_cases: &[BoundCase] = &[
            (
                "beat_interval_micros",
                |c| {
                    c.self_stop_after_micros = 200_000_000;
                    c.beat_interval_micros = BEAT_INTERVAL_MAX_MICROS + 1;
                },
                BEAT_INTERVAL_MAX_MICROS,
            ),
            (
                "self_stop_after_micros",
                |c| c.self_stop_after_micros = SELF_STOP_AFTER_MAX_MICROS + 1,
                SELF_STOP_AFTER_MAX_MICROS,
            ),
            (
                "liveness_margin_micros",
                |c| c.liveness_margin_micros = LIVENESS_MARGIN_MAX_MICROS + 1,
                LIVENESS_MARGIN_MAX_MICROS,
            ),
            (
                "claim_lease_micros",
                |c| c.claim_lease_micros = CLAIM_LEASE_MAX_MICROS + 1,
                CLAIM_LEASE_MAX_MICROS,
            ),
            (
                "shutdown_wait_limit_micros",
                |c| c.shutdown_wait_limit_micros = SHUTDOWN_WAIT_LIMIT_MAX_MICROS + 1,
                SHUTDOWN_WAIT_LIMIT_MAX_MICROS,
            ),
            (
                "wake_up_crash_limit",
                |c| c.wake_up_crash_limit = Some(WAKE_UP_CRASH_LIMIT_MAX + 1),
                u64::from(WAKE_UP_CRASH_LIMIT_MAX),
            ),
            (
                "wake_up_time_limit_micros",
                |c| c.wake_up_time_limit_micros = WAKE_UP_TIME_LIMIT_MAX_MICROS + 1,
                WAKE_UP_TIME_LIMIT_MAX_MICROS,
            ),
            (
                "wake_up_time_slice_micros",
                |c| {
                    c.wake_up_time_limit_micros = 700_000_000;
                    c.wake_up_time_slice_micros = WAKE_UP_TIME_SLICE_MAX_MICROS + 1;
                },
                WAKE_UP_TIME_SLICE_MAX_MICROS,
            ),
            (
                "wake_up_linger_micros",
                |c| {
                    c.wake_up_time_limit_micros = 100_000_000;
                    c.wake_up_linger_micros = WAKE_UP_LINGER_MAX_MICROS + 1;
                },
                WAKE_UP_LINGER_MAX_MICROS,
            ),
            (
                "check_interval_micros",
                |c| c.check_interval_micros = CHECK_INTERVAL_MAX_MICROS + 1,
                CHECK_INTERVAL_MAX_MICROS,
            ),
        ];
        for &(field, mutate, expected_max) in above_cases {
            let mut config = RecoveryConfig::default();
            mutate(&mut config);
            let errors = config.validate();
            assert!(
                errors.iter().any(|e| matches!(
                    e,
                    RecoveryConfigError::AboveMaximum {
                        field: f,
                        max,
                        ..
                    } if *f == field && *max == expected_max
                )),
                "{field}: {errors:?}"
            );
        }
    }

    #[test]
    fn snapshot_interval_cap_is_half_the_live_window() {
        assert_eq!(WORKER_STATE_LIVE_WINDOW_SECONDS, 120);
        assert_eq!(WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS, 60_000_000);

        let at_cap = RecoveryConfig {
            worker_state_snapshot_interval_micros: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS,
            ..Default::default()
        };
        assert!(at_cap.validate().is_empty());

        let above_cap = RecoveryConfig {
            worker_state_snapshot_interval_micros: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS + 1,
            ..Default::default()
        };
        assert_eq!(
            above_cap.validate(),
            vec![RecoveryConfigError::SnapshotIntervalAboveLiveWindowCap {
                value: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS + 1,
                cap: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS,
            }]
        );
    }

    #[test]
    fn serde_round_trips_and_rejects_unknown_fields() {
        let from_empty: RecoveryConfig =
            serde_json::from_str("{}").expect("empty object uses defaults");
        assert_eq!(from_empty, RecoveryConfig::default());

        let populated = RecoveryConfig {
            beat_interval_micros: 15_000_000,
            self_stop_after_micros: 90_000_000,
            liveness_margin_micros: 20_000_000,
            claim_lease_micros: 45_000_000,
            shutdown_wait_limit_micros: 180_000_000,
            wake_up_crash_limit: Some(5),
            wake_up_time_limit_micros: 45_000_000,
            wake_up_time_slice_micros: 8_000_000,
            wake_up_linger_micros: 1_500_000,
            check_interval_micros: 25_000_000,
            worker_state_snapshot_interval_micros: 20_000_000,
        };
        let encoded = serde_json::to_string(&populated).expect("recovery serializes");
        let decoded: RecoveryConfig =
            serde_json::from_str(&encoded).expect("recovery deserializes");
        assert_eq!(decoded, populated);
        assert!(decoded.validate().is_empty());

        for retired in [
            r#"{"requeue_stale_claimed": true}"#,
            r#"{"running_stale_threshold_ms": 300000}"#,
            r#"{"runner_heartbeat_interval_ms": 30000}"#,
            r#"{"claimer_heartbeat_interval_ms": 30000}"#,
            r#"{"no_capable_worker_grace_ms": 900000}"#,
            r#"{"beat_interval_ms": 30000}"#,
            r#"{"self_stop_after_ms": 120000}"#,
            r#"{"liveness_margin_ms": 30000}"#,
            r#"{"claim_lease_ms": 60000}"#,
            r#"{"shutdown_wait_limit_ms": 300000}"#,
            r#"{"wake_up_time_limit_ms": 60000}"#,
            r#"{"wake_up_time_slice_ms": 10000}"#,
            r#"{"wake_up_linger_ms": 2000}"#,
            r#"{"check_interval_ms": 30000}"#,
            r#"{"worker_state_snapshot_interval_ms": 30000}"#,
        ] {
            assert!(
                serde_json::from_str::<RecoveryConfig>(retired).is_err(),
                "retired field must be rejected: {retired}"
            );
        }
    }

    #[test]
    fn validate_returns_every_violation_of_one_config() {
        let config = RecoveryConfig {
            check_interval_micros: CHECK_INTERVAL_MIN_MICROS - 1,
            claim_lease_micros: CLAIM_LEASE_MAX_MICROS + 1,
            ..Default::default()
        };
        let errors = config.validate();
        assert!(
            errors.contains(&RecoveryConfigError::BelowMinimum {
                field: "check_interval_micros",
                value: CHECK_INTERVAL_MIN_MICROS - 1,
                min: CHECK_INTERVAL_MIN_MICROS,
            }),
            "{errors:?}"
        );
        assert!(
            errors.contains(&RecoveryConfigError::AboveMaximum {
                field: "claim_lease_micros",
                value: CLAIM_LEASE_MAX_MICROS + 1,
                max: CLAIM_LEASE_MAX_MICROS,
            }),
            "{errors:?}"
        );
    }
}
