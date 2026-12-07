//! Worker liveness, claim lease, and workflow wake-up timing configuration.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::outage_tolerance::OutageLimit;
use crate::core::defaults::{
    CHILD_KILL_WAIT_MS, DEFAULT_BEAT_INTERVAL_MS, DEFAULT_CLAIM_LEASE_MS,
    DEFAULT_LIVENESS_MARGIN_MS, DEFAULT_SELF_STOP_AFTER_MS, DEFAULT_SHUTDOWN_WAIT_LIMIT_MS,
    DEFAULT_WAKE_UP_LINGER_MS, DEFAULT_WAKE_UP_TIME_LIMIT_MS, DEFAULT_WAKE_UP_TIME_SLICE_MS,
    WORKER_STATE_LIVE_WINDOW_SECONDS,
};

/// Largest `worker_state_snapshot_interval_ms`: half the live window.
///
/// A worker reads as live only while its latest snapshot is inside the live
/// window. At half the window, the other half is room for a late snapshot
/// write.
pub const WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS: u64 = WORKER_STATE_LIVE_WINDOW_SECONDS * 1_000 / 2;

pub const BEAT_INTERVAL_MIN_MS: u64 = 1_000;
pub const BEAT_INTERVAL_MAX_MS: u64 = 120_000;

pub const SELF_STOP_AFTER_MIN_MS: u64 = 2_000;
/// Largest `self_stop_after_ms`: one hour.
pub const SELF_STOP_AFTER_MAX_MS: u64 = 3_600_000;

pub const LIVENESS_MARGIN_MIN_MS: u64 = 1_000;
pub const LIVENESS_MARGIN_MAX_MS: u64 = 600_000;

pub const CLAIM_LEASE_MIN_MS: u64 = 1_000;
pub const CLAIM_LEASE_MAX_MS: u64 = 3_600_000;

pub const SHUTDOWN_WAIT_LIMIT_MIN_MS: u64 = 1_000;
pub const SHUTDOWN_WAIT_LIMIT_MAX_MS: u64 = 3_600_000;

pub const WAKE_UP_CRASH_LIMIT_MIN: u32 = 1;
pub const WAKE_UP_CRASH_LIMIT_MAX: u32 = 1_000;

pub const WAKE_UP_TIME_LIMIT_MIN_MS: u64 = 1_000;
pub const WAKE_UP_TIME_LIMIT_MAX_MS: u64 = 3_600_000;

pub const WAKE_UP_TIME_SLICE_MIN_MS: u64 = 1_000;
pub const WAKE_UP_TIME_SLICE_MAX_MS: u64 = 600_000;

pub const WAKE_UP_LINGER_MIN_MS: u64 = 0;
pub const WAKE_UP_LINGER_MAX_MS: u64 = 60_000;

pub const CHECK_INTERVAL_MIN_MS: u64 = 1_000;
pub const CHECK_INTERVAL_MAX_MS: u64 = 600_000;

pub const SNAPSHOT_INTERVAL_MIN_MS: u64 = 1_000;

/// Worker liveness, claim lease, wake-up budgets, and periodic check intervals.
///
/// All time fields are in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryConfig {
    /// Interval between worker liveness beats (1s–2min, default 30s).
    #[serde(default = "default_beat_interval_ms")]
    pub beat_interval_ms: u64,

    /// Silence duration after which a worker stops itself (2s–1hr, default 120s).
    /// Must be strictly greater than `beat_interval_ms`.
    #[serde(default = "default_self_stop_after_ms")]
    pub self_stop_after_ms: u64,

    /// Extra margin added to the worker death span (1s–10min, default 30s).
    #[serde(default = "default_liveness_margin_ms")]
    pub liveness_margin_ms: u64,

    /// Claim lease duration for claimed attempts and wake-ups (1s–1hr, default 60s).
    #[serde(default = "default_claim_lease_ms")]
    pub claim_lease_ms: u64,

    /// Maximum time a stopping worker waits for active work to drain (1s–1hr, default 300s).
    #[serde(default = "default_shutdown_wait_limit_ms")]
    pub shutdown_wait_limit_ms: u64,

    /// Consecutive blamed wake-up crashes before a workflow run is quarantined (1–1,000).
    /// `None` on raw config defaults; required when workflows are declared.
    #[serde(default)]
    pub wake_up_crash_limit: Option<u32>,

    /// Total time limit for one workflow wake-up (1s–1hr, default 60s).
    /// Must be strictly greater than `wake_up_time_slice_ms + wake_up_linger_ms`.
    #[serde(default = "default_wake_up_time_limit_ms")]
    pub wake_up_time_limit_ms: u64,

    /// Per-turn time slice budget for one workflow wake-up (1s–10min, default 10s).
    #[serde(default = "default_wake_up_time_slice_ms")]
    pub wake_up_time_slice_ms: u64,

    /// Linger duration after a wake-up slice completes (0–60s, default 2s).
    #[serde(default = "default_wake_up_linger_ms")]
    pub wake_up_linger_ms: u64,

    /// Interval between background maintenance and recovery checks (1s–10min, default 30s).
    #[serde(default = "default_check_interval_ms")]
    pub check_interval_ms: u64,

    /// How often each worker persists a worker-state monitoring snapshot (1s to
    /// [`WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS`], half the live window; default 30s).
    #[serde(default = "default_worker_state_snapshot_interval_ms")]
    pub worker_state_snapshot_interval_ms: u64,
}

fn default_beat_interval_ms() -> u64 {
    DEFAULT_BEAT_INTERVAL_MS
}

fn default_self_stop_after_ms() -> u64 {
    DEFAULT_SELF_STOP_AFTER_MS
}

fn default_liveness_margin_ms() -> u64 {
    DEFAULT_LIVENESS_MARGIN_MS
}

fn default_claim_lease_ms() -> u64 {
    DEFAULT_CLAIM_LEASE_MS
}

fn default_shutdown_wait_limit_ms() -> u64 {
    DEFAULT_SHUTDOWN_WAIT_LIMIT_MS
}

fn default_wake_up_time_limit_ms() -> u64 {
    DEFAULT_WAKE_UP_TIME_LIMIT_MS
}

fn default_wake_up_time_slice_ms() -> u64 {
    DEFAULT_WAKE_UP_TIME_SLICE_MS
}

fn default_wake_up_linger_ms() -> u64 {
    DEFAULT_WAKE_UP_LINGER_MS
}

fn default_check_interval_ms() -> u64 {
    30_000
}

fn default_worker_state_snapshot_interval_ms() -> u64 {
    30_000
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            beat_interval_ms: default_beat_interval_ms(),
            self_stop_after_ms: default_self_stop_after_ms(),
            liveness_margin_ms: default_liveness_margin_ms(),
            claim_lease_ms: default_claim_lease_ms(),
            shutdown_wait_limit_ms: default_shutdown_wait_limit_ms(),
            wake_up_crash_limit: None,
            wake_up_time_limit_ms: default_wake_up_time_limit_ms(),
            wake_up_time_slice_ms: default_wake_up_time_slice_ms(),
            wake_up_linger_ms: default_wake_up_linger_ms(),
            check_interval_ms: default_check_interval_ms(),
            worker_state_snapshot_interval_ms: default_worker_state_snapshot_interval_ms(),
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
        "worker_state_snapshot_interval_ms={value}ms is above the cap of {cap}ms: \
         the cap is half the {window}s live window; a worker reads as live only \
         while its latest snapshot is inside the live window",
        window = WORKER_STATE_LIVE_WINDOW_SECONDS
    )]
    SnapshotIntervalAboveLiveWindowCap { value: u64, cap: u64 },

    /// `self_stop_after_ms` must strictly exceed `beat_interval_ms` so a healthy
    /// worker has time for beats to land before self-stopping.
    #[error(
        "self_stop_after_ms ({self_stop_after_ms}ms) must be strictly greater than \
         beat_interval_ms ({beat_interval_ms}ms)"
    )]
    SelfStopNotAboveBeatInterval {
        self_stop_after_ms: u64,
        beat_interval_ms: u64,
    },

    /// `wake_up_time_limit_ms` must strictly exceed `wake_up_time_slice_ms + wake_up_linger_ms`.
    #[error(
        "wake_up_time_limit_ms ({wake_up_time_limit_ms}ms) must be strictly greater than \
         wake_up_time_slice_ms ({wake_up_time_slice_ms}ms) + \
         wake_up_linger_ms ({wake_up_linger_ms}ms) = {slice_plus_linger_ms}ms"
    )]
    WakeUpTimeLimitNotAboveSlicePlusLinger {
        wake_up_time_limit_ms: u64,
        wake_up_time_slice_ms: u64,
        wake_up_linger_ms: u64,
        slice_plus_linger_ms: u64,
    },

    /// The declared outage duration exceeds the maximum allowed by the worker's
    /// `self_stop_after_ms` liveness bound.
    #[error(
        "OUTAGE_TOLERANCE_ABOVE_MAXIMUM: the declared outage duration {declared:?} is above the \
         maximum {maximum:?} for this worker ({limit_text}); declare at most {maximum:?}, or \
         raise self_stop_after_ms",
        limit_text = limit.describe()
    )]
    OutageToleranceAboveMaximum {
        declared: Duration,
        maximum: Duration,
        limit: OutageLimit,
    },

    /// A worker profile sets `held_results_budget` while the app declares
    /// `OutageTolerance::none()`: no budget exists to replace.
    #[error(
        "HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE: worker profile {profile:?} sets \
         held_results_budget, but the app declares OutageTolerance::none(), which holds no \
         result; declare OutageTolerance::tolerate(..), or remove the override"
    )]
    HeldResultsBudgetWithoutTolerance { profile: String },
}

impl RecoveryConfigError {
    /// The catalog code of the refusal when it carries a dedicated outage code.
    /// Field bound and relational refusals report through `CONFIG_INVALID_RECOVERY`.
    pub fn outage_code(&self) -> Option<crate::core::error::HorsiesErrorCode> {
        use crate::core::error::HorsiesErrorCode;
        match self {
            Self::OutageToleranceAboveMaximum { .. } => {
                Some(HorsiesErrorCode::OutageToleranceAboveMaximum)
            }
            Self::HeldResultsBudgetWithoutTolerance { .. } => {
                Some(HorsiesErrorCode::HeldResultsBudgetWithoutTolerance)
            }
            Self::BelowMinimum { .. }
            | Self::AboveMaximum { .. }
            | Self::SnapshotIntervalAboveLiveWindowCap { .. }
            | Self::SelfStopNotAboveBeatInterval { .. }
            | Self::WakeUpTimeLimitNotAboveSlicePlusLinger { .. } => None,
        }
    }
}

impl RecoveryConfig {
    /// Total silent span in milliseconds before other workers treat this worker as dead:
    /// `self_stop_after_ms + beat_interval_ms + CHILD_KILL_WAIT_MS + liveness_margin_ms`.
    pub fn death_span_ms(&self) -> u64 {
        self.self_stop_after_ms
            .saturating_add(self.beat_interval_ms)
            .saturating_add(CHILD_KILL_WAIT_MS)
            .saturating_add(self.liveness_margin_ms)
    }

    /// Validate all fields and cross-field ordering invariants.
    ///
    /// Returns every validation error found, not just the first.
    pub fn validate(&self) -> Vec<RecoveryConfigError> {
        let mut errors = Vec::new();

        check_bounds(
            &mut errors,
            "beat_interval_ms",
            self.beat_interval_ms,
            BEAT_INTERVAL_MIN_MS,
            BEAT_INTERVAL_MAX_MS,
        );
        check_bounds(
            &mut errors,
            "self_stop_after_ms",
            self.self_stop_after_ms,
            SELF_STOP_AFTER_MIN_MS,
            SELF_STOP_AFTER_MAX_MS,
        );
        check_bounds(
            &mut errors,
            "liveness_margin_ms",
            self.liveness_margin_ms,
            LIVENESS_MARGIN_MIN_MS,
            LIVENESS_MARGIN_MAX_MS,
        );
        check_bounds(
            &mut errors,
            "claim_lease_ms",
            self.claim_lease_ms,
            CLAIM_LEASE_MIN_MS,
            CLAIM_LEASE_MAX_MS,
        );
        check_bounds(
            &mut errors,
            "shutdown_wait_limit_ms",
            self.shutdown_wait_limit_ms,
            SHUTDOWN_WAIT_LIMIT_MIN_MS,
            SHUTDOWN_WAIT_LIMIT_MAX_MS,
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
            "wake_up_time_limit_ms",
            self.wake_up_time_limit_ms,
            WAKE_UP_TIME_LIMIT_MIN_MS,
            WAKE_UP_TIME_LIMIT_MAX_MS,
        );
        check_bounds(
            &mut errors,
            "wake_up_time_slice_ms",
            self.wake_up_time_slice_ms,
            WAKE_UP_TIME_SLICE_MIN_MS,
            WAKE_UP_TIME_SLICE_MAX_MS,
        );
        check_bounds(
            &mut errors,
            "wake_up_linger_ms",
            self.wake_up_linger_ms,
            WAKE_UP_LINGER_MIN_MS,
            WAKE_UP_LINGER_MAX_MS,
        );
        check_bounds(
            &mut errors,
            "check_interval_ms",
            self.check_interval_ms,
            CHECK_INTERVAL_MIN_MS,
            CHECK_INTERVAL_MAX_MS,
        );

        if self.worker_state_snapshot_interval_ms < SNAPSHOT_INTERVAL_MIN_MS {
            errors.push(RecoveryConfigError::BelowMinimum {
                field: "worker_state_snapshot_interval_ms",
                value: self.worker_state_snapshot_interval_ms,
                min: SNAPSHOT_INTERVAL_MIN_MS,
            });
        } else if self.worker_state_snapshot_interval_ms > WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS {
            errors.push(RecoveryConfigError::SnapshotIntervalAboveLiveWindowCap {
                value: self.worker_state_snapshot_interval_ms,
                cap: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS,
            });
        }

        if self.self_stop_after_ms <= self.beat_interval_ms {
            errors.push(RecoveryConfigError::SelfStopNotAboveBeatInterval {
                self_stop_after_ms: self.self_stop_after_ms,
                beat_interval_ms: self.beat_interval_ms,
            });
        }

        let slice_plus_linger_ms = self
            .wake_up_time_slice_ms
            .saturating_add(self.wake_up_linger_ms);
        if self.wake_up_time_limit_ms <= slice_plus_linger_ms {
            errors.push(
                RecoveryConfigError::WakeUpTimeLimitNotAboveSlicePlusLinger {
                    wake_up_time_limit_ms: self.wake_up_time_limit_ms,
                    wake_up_time_slice_ms: self.wake_up_time_slice_ms,
                    wake_up_linger_ms: self.wake_up_linger_ms,
                    slice_plus_linger_ms,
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
    use crate::core::error::HorsiesErrorCode;

    #[test]
    fn defaults_match_engine_constants_and_validate() {
        let config = RecoveryConfig::default();
        assert_eq!(config.beat_interval_ms, 30_000);
        assert_eq!(config.self_stop_after_ms, 120_000);
        assert_eq!(config.liveness_margin_ms, 30_000);
        assert_eq!(config.claim_lease_ms, 60_000);
        assert_eq!(config.shutdown_wait_limit_ms, 300_000);
        assert_eq!(config.wake_up_crash_limit, None);
        assert_eq!(config.wake_up_time_limit_ms, 60_000);
        assert_eq!(config.wake_up_time_slice_ms, 10_000);
        assert_eq!(config.wake_up_linger_ms, 2_000);
        assert_eq!(config.check_interval_ms, 30_000);
        assert_eq!(config.worker_state_snapshot_interval_ms, 30_000);
        assert!(config.validate().is_empty(), "{:?}", config.validate());
    }

    #[test]
    fn death_span_sums_self_stop_beat_child_kill_and_margin() {
        let config = RecoveryConfig::default();
        assert_eq!(
            config.death_span_ms(),
            120_000 + 30_000 + CHILD_KILL_WAIT_MS + 30_000
        );
        assert_eq!(config.death_span_ms(), 185_000);

        let custom = RecoveryConfig {
            self_stop_after_ms: 90_000,
            beat_interval_ms: 15_000,
            liveness_margin_ms: 20_000,
            ..Default::default()
        };
        assert_eq!(custom.death_span_ms(), 90_000 + 15_000 + 5_000 + 20_000);

        let saturating = RecoveryConfig {
            self_stop_after_ms: u64::MAX,
            ..Default::default()
        };
        assert_eq!(saturating.death_span_ms(), u64::MAX);
    }

    #[test]
    fn self_stop_must_strictly_exceed_beat_interval() {
        let equal = RecoveryConfig {
            beat_interval_ms: 30_000,
            self_stop_after_ms: 30_000,
            ..Default::default()
        };
        assert_eq!(
            equal.validate(),
            vec![RecoveryConfigError::SelfStopNotAboveBeatInterval {
                self_stop_after_ms: 30_000,
                beat_interval_ms: 30_000,
            }]
        );

        let above = RecoveryConfig {
            beat_interval_ms: 30_000,
            self_stop_after_ms: 30_001,
            ..Default::default()
        };
        assert!(above.validate().is_empty(), "{:?}", above.validate());
    }

    #[test]
    fn wake_up_time_limit_must_strictly_exceed_slice_plus_linger() {
        let equal = RecoveryConfig {
            wake_up_time_slice_ms: 10_000,
            wake_up_linger_ms: 2_000,
            wake_up_time_limit_ms: 12_000,
            ..Default::default()
        };
        assert_eq!(
            equal.validate(),
            vec![
                RecoveryConfigError::WakeUpTimeLimitNotAboveSlicePlusLinger {
                    wake_up_time_limit_ms: 12_000,
                    wake_up_time_slice_ms: 10_000,
                    wake_up_linger_ms: 2_000,
                    slice_plus_linger_ms: 12_000,
                }
            ]
        );

        let above = RecoveryConfig {
            wake_up_time_limit_ms: 12_001,
            ..equal
        };
        assert!(above.validate().is_empty(), "{:?}", above.validate());

        let zero_linger = RecoveryConfig {
            wake_up_time_slice_ms: 1_000,
            wake_up_linger_ms: 0,
            wake_up_time_limit_ms: 1_001,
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
            beat_interval_ms: BEAT_INTERVAL_MIN_MS,
            self_stop_after_ms: SELF_STOP_AFTER_MIN_MS,
            liveness_margin_ms: LIVENESS_MARGIN_MIN_MS,
            claim_lease_ms: CLAIM_LEASE_MIN_MS,
            shutdown_wait_limit_ms: SHUTDOWN_WAIT_LIMIT_MIN_MS,
            wake_up_crash_limit: Some(WAKE_UP_CRASH_LIMIT_MIN),
            wake_up_time_limit_ms: WAKE_UP_TIME_SLICE_MIN_MS + 1,
            wake_up_time_slice_ms: WAKE_UP_TIME_SLICE_MIN_MS,
            wake_up_linger_ms: WAKE_UP_LINGER_MIN_MS,
            check_interval_ms: CHECK_INTERVAL_MIN_MS,
            worker_state_snapshot_interval_ms: SNAPSHOT_INTERVAL_MIN_MS,
        };
        assert!(
            min_valid.validate().is_empty(),
            "{:?}",
            min_valid.validate()
        );

        let max_valid = RecoveryConfig {
            beat_interval_ms: BEAT_INTERVAL_MAX_MS,
            self_stop_after_ms: SELF_STOP_AFTER_MAX_MS,
            liveness_margin_ms: LIVENESS_MARGIN_MAX_MS,
            claim_lease_ms: CLAIM_LEASE_MAX_MS,
            shutdown_wait_limit_ms: SHUTDOWN_WAIT_LIMIT_MAX_MS,
            wake_up_crash_limit: Some(WAKE_UP_CRASH_LIMIT_MAX),
            wake_up_time_limit_ms: WAKE_UP_TIME_LIMIT_MAX_MS,
            wake_up_time_slice_ms: WAKE_UP_TIME_SLICE_MAX_MS,
            wake_up_linger_ms: WAKE_UP_LINGER_MAX_MS,
            check_interval_ms: CHECK_INTERVAL_MAX_MS,
            worker_state_snapshot_interval_ms: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS,
        };
        assert!(
            max_valid.validate().is_empty(),
            "{:?}",
            max_valid.validate()
        );

        type BoundCase = (&'static str, fn(&mut RecoveryConfig), u64);

        let below_cases: &[BoundCase] = &[
            (
                "beat_interval_ms",
                |c| c.beat_interval_ms = BEAT_INTERVAL_MIN_MS - 1,
                BEAT_INTERVAL_MIN_MS,
            ),
            (
                "self_stop_after_ms",
                |c| {
                    c.beat_interval_ms = 1_000;
                    c.self_stop_after_ms = SELF_STOP_AFTER_MIN_MS - 1;
                },
                SELF_STOP_AFTER_MIN_MS,
            ),
            (
                "liveness_margin_ms",
                |c| c.liveness_margin_ms = LIVENESS_MARGIN_MIN_MS - 1,
                LIVENESS_MARGIN_MIN_MS,
            ),
            (
                "claim_lease_ms",
                |c| c.claim_lease_ms = CLAIM_LEASE_MIN_MS - 1,
                CLAIM_LEASE_MIN_MS,
            ),
            (
                "shutdown_wait_limit_ms",
                |c| c.shutdown_wait_limit_ms = SHUTDOWN_WAIT_LIMIT_MIN_MS - 1,
                SHUTDOWN_WAIT_LIMIT_MIN_MS,
            ),
            (
                "wake_up_crash_limit",
                |c| c.wake_up_crash_limit = Some(0),
                u64::from(WAKE_UP_CRASH_LIMIT_MIN),
            ),
            (
                "wake_up_time_limit_ms",
                |c| c.wake_up_time_limit_ms = WAKE_UP_TIME_LIMIT_MIN_MS - 1,
                WAKE_UP_TIME_LIMIT_MIN_MS,
            ),
            (
                "wake_up_time_slice_ms",
                |c| c.wake_up_time_slice_ms = WAKE_UP_TIME_SLICE_MIN_MS - 1,
                WAKE_UP_TIME_SLICE_MIN_MS,
            ),
            (
                "check_interval_ms",
                |c| c.check_interval_ms = CHECK_INTERVAL_MIN_MS - 1,
                CHECK_INTERVAL_MIN_MS,
            ),
            (
                "worker_state_snapshot_interval_ms",
                |c| c.worker_state_snapshot_interval_ms = SNAPSHOT_INTERVAL_MIN_MS - 1,
                SNAPSHOT_INTERVAL_MIN_MS,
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
                "beat_interval_ms",
                |c| {
                    c.self_stop_after_ms = 200_000;
                    c.beat_interval_ms = BEAT_INTERVAL_MAX_MS + 1;
                },
                BEAT_INTERVAL_MAX_MS,
            ),
            (
                "self_stop_after_ms",
                |c| c.self_stop_after_ms = SELF_STOP_AFTER_MAX_MS + 1,
                SELF_STOP_AFTER_MAX_MS,
            ),
            (
                "liveness_margin_ms",
                |c| c.liveness_margin_ms = LIVENESS_MARGIN_MAX_MS + 1,
                LIVENESS_MARGIN_MAX_MS,
            ),
            (
                "claim_lease_ms",
                |c| c.claim_lease_ms = CLAIM_LEASE_MAX_MS + 1,
                CLAIM_LEASE_MAX_MS,
            ),
            (
                "shutdown_wait_limit_ms",
                |c| c.shutdown_wait_limit_ms = SHUTDOWN_WAIT_LIMIT_MAX_MS + 1,
                SHUTDOWN_WAIT_LIMIT_MAX_MS,
            ),
            (
                "wake_up_crash_limit",
                |c| c.wake_up_crash_limit = Some(WAKE_UP_CRASH_LIMIT_MAX + 1),
                u64::from(WAKE_UP_CRASH_LIMIT_MAX),
            ),
            (
                "wake_up_time_limit_ms",
                |c| c.wake_up_time_limit_ms = WAKE_UP_TIME_LIMIT_MAX_MS + 1,
                WAKE_UP_TIME_LIMIT_MAX_MS,
            ),
            (
                "wake_up_time_slice_ms",
                |c| {
                    c.wake_up_time_limit_ms = 700_000;
                    c.wake_up_time_slice_ms = WAKE_UP_TIME_SLICE_MAX_MS + 1;
                },
                WAKE_UP_TIME_SLICE_MAX_MS,
            ),
            (
                "wake_up_linger_ms",
                |c| {
                    c.wake_up_time_limit_ms = 100_000;
                    c.wake_up_linger_ms = WAKE_UP_LINGER_MAX_MS + 1;
                },
                WAKE_UP_LINGER_MAX_MS,
            ),
            (
                "check_interval_ms",
                |c| c.check_interval_ms = CHECK_INTERVAL_MAX_MS + 1,
                CHECK_INTERVAL_MAX_MS,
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
        assert_eq!(WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS, 60_000);

        let at_cap = RecoveryConfig {
            worker_state_snapshot_interval_ms: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS,
            ..Default::default()
        };
        assert!(at_cap.validate().is_empty());

        let above_cap = RecoveryConfig {
            worker_state_snapshot_interval_ms: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS + 1,
            ..Default::default()
        };
        assert_eq!(
            above_cap.validate(),
            vec![RecoveryConfigError::SnapshotIntervalAboveLiveWindowCap {
                value: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS + 1,
                cap: WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS,
            }]
        );
    }

    #[test]
    fn serde_round_trips_and_rejects_unknown_fields() {
        let from_empty: RecoveryConfig =
            serde_json::from_str("{}").expect("empty object uses defaults");
        assert_eq!(from_empty, RecoveryConfig::default());

        let populated = RecoveryConfig {
            beat_interval_ms: 15_000,
            self_stop_after_ms: 90_000,
            liveness_margin_ms: 20_000,
            claim_lease_ms: 45_000,
            shutdown_wait_limit_ms: 180_000,
            wake_up_crash_limit: Some(5),
            wake_up_time_limit_ms: 45_000,
            wake_up_time_slice_ms: 8_000,
            wake_up_linger_ms: 1_500,
            check_interval_ms: 25_000,
            worker_state_snapshot_interval_ms: 20_000,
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
        ] {
            assert!(
                serde_json::from_str::<RecoveryConfig>(retired).is_err(),
                "retired field must be rejected: {retired}"
            );
        }
    }

    #[test]
    fn outage_error_variants_expose_dedicated_catalog_codes() {
        let above = RecoveryConfigError::OutageToleranceAboveMaximum {
            declared: Duration::from_secs(200),
            maximum: Duration::from_secs(120),
            limit: OutageLimit::RegainWithinWindow,
        };
        assert_eq!(
            above.outage_code(),
            Some(HorsiesErrorCode::OutageToleranceAboveMaximum)
        );
        assert!(above.to_string().contains("self_stop_after_ms"));

        let without = RecoveryConfigError::HeldResultsBudgetWithoutTolerance {
            profile: "web".to_owned(),
        };
        assert_eq!(
            without.outage_code(),
            Some(HorsiesErrorCode::HeldResultsBudgetWithoutTolerance)
        );

        let bound = RecoveryConfigError::BelowMinimum {
            field: "check_interval_ms",
            value: 0,
            min: 1_000,
        };
        assert_eq!(bound.outage_code(), None);
    }
}
