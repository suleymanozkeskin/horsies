//! The sections of the worker manifest that configure the worker's own loops:
//! recovery (`RecoveryConfig`), retention (`RetentionConfig`), resilience
//! (`WorkerResilienceConfig`), payload guardrails (`PayloadPolicy`), and
//! outage tolerance (`OutageTolerance`).
//!
//! Each field is given explicitly without defaults. An optional setting is a
//! tagged choice enum with its own variant for unset. Cross-field ordering
//! rules (such as `self_stop_after_ms > beat_interval_ms` or
//! `wake_up_time_limit_ms > wake_up_time_slice_ms + wake_up_linger_ms`) remain
//! on the config types and run during config validation.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use crate::core::config::bounded::BoundedU32;
use crate::core::config::no_member_after_the_tag;
use crate::core::config::recovery::{
    BEAT_INTERVAL_MAX_MS, BEAT_INTERVAL_MIN_MS, CHECK_INTERVAL_MAX_MS, CHECK_INTERVAL_MIN_MS,
    CLAIM_LEASE_MAX_MS, CLAIM_LEASE_MIN_MS, LIVENESS_MARGIN_MAX_MS, LIVENESS_MARGIN_MIN_MS,
    SELF_STOP_AFTER_MAX_MS, SELF_STOP_AFTER_MIN_MS, SHUTDOWN_WAIT_LIMIT_MAX_MS,
    SHUTDOWN_WAIT_LIMIT_MIN_MS, SNAPSHOT_INTERVAL_MIN_MS, WAKE_UP_CRASH_LIMIT_MAX,
    WAKE_UP_CRASH_LIMIT_MIN, WAKE_UP_LINGER_MAX_MS, WAKE_UP_LINGER_MIN_MS,
    WAKE_UP_TIME_LIMIT_MAX_MS, WAKE_UP_TIME_LIMIT_MIN_MS, WAKE_UP_TIME_SLICE_MAX_MS,
    WAKE_UP_TIME_SLICE_MIN_MS, WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS,
};
use crate::core::config::retention::CLUSTER_WINDOW_MIN_DAYS;
use crate::core::config::{
    HeldResultsBudget, HeldResultsBudgetOverride, OutageDuration, OutageTolerance, PayloadPolicy,
    RecoveryConfig, RetentionConfig, WorkerResilienceConfig,
};
use crate::core::defaults::CLUSTER_WINDOW_MAX_DAYS;
use crate::core::history::periods::{MAX_RETENTION_DAYS, MIN_RETENTION_DAYS};
use crate::manifest_schema::{IntBound, ManifestValue, ValueType};

/// The largest `worker_state_snapshot_interval_ms` as the bound of its
/// manifest field. Half the live window fits a `u32`.
const SNAPSHOT_INTERVAL_MAX_MS: u32 = {
    assert!(WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS <= u32::MAX as u64);
    WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MS as u32
};

/// The largest payload threshold, in bytes.
pub const MAX_PAYLOAD_BYTES: u64 = u64::MAX;

bounded_count!(
    /// Milliseconds between worker liveness beats.
    BeatIntervalMs(BoundedU32<{ BEAT_INTERVAL_MIN_MS as u32 }, { BEAT_INTERVAL_MAX_MS as u32 }>)
        as "BEAT_INTERVAL_MS"
);
bounded_count!(
    /// Silence duration in milliseconds after which a worker stops itself.
    SelfStopAfterMs(
        BoundedU32<{ SELF_STOP_AFTER_MIN_MS as u32 }, { SELF_STOP_AFTER_MAX_MS as u32 }>
    ) as "SELF_STOP_AFTER_MS"
);
bounded_count!(
    /// Extra margin in milliseconds added to the worker death span.
    LivenessMarginMs(
        BoundedU32<{ LIVENESS_MARGIN_MIN_MS as u32 }, { LIVENESS_MARGIN_MAX_MS as u32 }>
    ) as "LIVENESS_MARGIN_MS"
);
bounded_count!(
    /// Claim lease duration in milliseconds.
    ClaimLeaseMs(BoundedU32<{ CLAIM_LEASE_MIN_MS as u32 }, { CLAIM_LEASE_MAX_MS as u32 }>)
        as "CLAIM_LEASE_MS"
);
bounded_count!(
    /// Maximum milliseconds a stopping worker waits for active work to drain.
    ShutdownWaitLimitMs(
        BoundedU32<{ SHUTDOWN_WAIT_LIMIT_MIN_MS as u32 }, { SHUTDOWN_WAIT_LIMIT_MAX_MS as u32 }>
    ) as "SHUTDOWN_WAIT_LIMIT_MS"
);
bounded_count!(
    /// Consecutive blamed wake-up crashes before a workflow run is quarantined.
    WakeUpCrashLimit(BoundedU32<WAKE_UP_CRASH_LIMIT_MIN, WAKE_UP_CRASH_LIMIT_MAX>)
        as "WAKE_UP_CRASH_LIMIT"
);
bounded_count!(
    /// Total time limit in milliseconds for one workflow wake-up.
    WakeUpTimeLimitMs(
        BoundedU32<{ WAKE_UP_TIME_LIMIT_MIN_MS as u32 }, { WAKE_UP_TIME_LIMIT_MAX_MS as u32 }>
    ) as "WAKE_UP_TIME_LIMIT_MS"
);
bounded_count!(
    /// Per-turn time slice budget in milliseconds for one workflow wake-up.
    WakeUpTimeSliceMs(
        BoundedU32<{ WAKE_UP_TIME_SLICE_MIN_MS as u32 }, { WAKE_UP_TIME_SLICE_MAX_MS as u32 }>
    ) as "WAKE_UP_TIME_SLICE_MS"
);
bounded_count!(
    /// Linger duration in milliseconds after a wake-up slice completes.
    WakeUpLingerMs(
        BoundedU32<{ WAKE_UP_LINGER_MIN_MS as u32 }, { WAKE_UP_LINGER_MAX_MS as u32 }>
    ) as "WAKE_UP_LINGER_MS"
);
bounded_count!(
    /// Milliseconds between background recovery and maintenance checks.
    CheckIntervalMs(
        BoundedU32<{ CHECK_INTERVAL_MIN_MS as u32 }, { CHECK_INTERVAL_MAX_MS as u32 }>
    ) as "CHECK_INTERVAL_MS"
);
bounded_count!(
    /// Milliseconds between two worker state snapshots: at most half the live window.
    SnapshotIntervalMs(BoundedU32<{ SNAPSHOT_INTERVAL_MIN_MS as u32 }, SNAPSHOT_INTERVAL_MAX_MS>)
        as "SNAPSHOT_INTERVAL_MS"
);
bounded_count!(
    /// Operational retention window in whole days (1 to 1,825 days).
    ClusterWindowDays(
        BoundedU32<{ CLUSTER_WINDOW_MIN_DAYS as u32 }, { CLUSTER_WINDOW_MAX_DAYS as u32 }>
    ) as "CLUSTER_WINDOW_DAYS"
);
bounded_count!(
    /// A retention period in whole days.
    RetentionPeriodDays(
        BoundedU32<{ MIN_RETENTION_DAYS as u32 }, { MAX_RETENTION_DAYS as u32 }>
    ) as "RETENTION_DAYS"
);
bounded_count!(
    /// Seconds between two partition coverage passes.
    MaintenanceIntervalSeconds(BoundedU32<60, 3_600>) as "MAINTENANCE_INTERVAL_SECONDS"
);
bounded_count!(
    /// Seconds between two retention sweeps.
    SweepIntervalSeconds(BoundedU32<30, 86_400>) as "SWEEP_INTERVAL_SECONDS"
);
bounded_count!(
    /// Rows of one retention delete.
    DeleteBatchSize(BoundedU32<50, 10_000>) as "DELETE_BATCH_SIZE"
);
bounded_count!(
    /// The first wait of the backoff after a database error, in milliseconds.
    RetryInitialMs(BoundedU32<100, 60_000>) as "RETRY_INITIAL_MS"
);
bounded_count!(
    /// The longest wait of the backoff after a database error, in milliseconds.
    RetryMaxMs(BoundedU32<500, 300_000>) as "RETRY_MAX_MS"
);
bounded_count!(
    /// Attempts of the backoff after a database error.
    RetryAttemptCount(BoundedU32<1, 10_000>) as "RETRY_ATTEMPTS"
);
bounded_count!(
    /// Milliseconds between two claim passes when no notification comes.
    PollIntervalMs(BoundedU32<1_000, 300_000>) as "POLL_INTERVAL_MS"
);

/// A payload threshold in bytes of UTF-8 text: 1 to [`MAX_PAYLOAD_BYTES`].
/// Only the parser constructs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct PayloadBytes(u64);

impl PayloadBytes {
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl TryFrom<u64> for PayloadBytes {
    type Error = String;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            1..=MAX_PAYLOAD_BYTES => Ok(Self(value)),
            0 => Err("a payload threshold must be at least 1 byte".to_owned()),
        }
    }
}

impl From<PayloadBytes> for u64 {
    fn from(bytes: PayloadBytes) -> Self {
        bytes.0
    }
}

impl ManifestValue for PayloadBytes {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "PAYLOAD_BYTES",
        min: 1,
        max: MAX_PAYLOAD_BYTES,
    });
}

/// Consecutive blamed wake-up crashes before a workflow run is quarantined.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum WakeUpCrashLimitChoice {
    /// Quarantine after `limit` consecutive blamed wake-up crashes.
    Limit { limit: WakeUpCrashLimit },
    /// Not set (valid when no workflows are declared).
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NotSet,
}

/// Worker liveness, claim lease, wake-up budgets, and periodic check intervals.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct RecoveryManifest {
    pub beat_interval_ms: BeatIntervalMs,
    pub self_stop_after_ms: SelfStopAfterMs,
    pub liveness_margin_ms: LivenessMarginMs,
    pub claim_lease_ms: ClaimLeaseMs,
    pub shutdown_wait_limit_ms: ShutdownWaitLimitMs,
    pub wake_up_crash_limit: WakeUpCrashLimitChoice,
    pub wake_up_time_limit_ms: WakeUpTimeLimitMs,
    pub wake_up_time_slice_ms: WakeUpTimeSliceMs,
    pub wake_up_linger_ms: WakeUpLingerMs,
    pub check_interval_ms: CheckIntervalMs,
    pub worker_state_snapshot_interval_ms: SnapshotIntervalMs,
}

/// How long a task sent on a queue keeps its history record.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum QueueRetention {
    /// `days` whole days.
    Days { days: RetentionPeriodDays },
    /// For ever.
    Forever,
}

/// How long records live and how their storage is maintained.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct RetentionManifest {
    pub worker_snapshot_days: ClusterWindowDays,
    pub incident_record_days: ClusterWindowDays,
    pub request_record_days: ClusterWindowDays,
    /// Finite periods a send may choose besides the default and the mapped
    /// periods.
    pub retention_periods: Vec<RetentionPeriodDays>,
    /// The retention of each mapped queue, by queue name.
    pub queue_retention: BTreeMap<String, QueueRetention>,
    pub partition_maintenance_interval_seconds: MaintenanceIntervalSeconds,
    pub retention_sweep_interval_seconds: SweepIntervalSeconds,
    pub retention_delete_batch_size: DeleteBatchSize,
}

/// How often the backoff after a database error tries again.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum RetryAttemptLimit {
    /// At most `attempts` attempts.
    Attempts { attempts: RetryAttemptCount },
    /// No limit on the attempts.
    NoLimit,
}

/// Retry and backoff after database errors, and the poll interval.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct ResilienceManifest {
    pub database_retry_initial_ms: RetryInitialMs,
    pub database_retry_max_ms: RetryMaxMs,
    pub database_retry_max_attempts: RetryAttemptLimit,
    pub notify_poll_interval_ms: PollIntervalMs,
}

/// A payload size threshold.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum PayloadLimit {
    /// A threshold of `bytes` bytes of UTF-8 text.
    Bytes { bytes: PayloadBytes },
    /// No threshold.
    NoLimit,
}

/// The size guard of serialized payloads.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct PayloadManifest {
    /// Log a warning for a payload above this size.
    pub warn_bytes: PayloadLimit,
    /// Refuse an enqueue whose payload is above this size.
    pub reject_bytes: PayloadLimit,
}

impl RecoveryManifest {
    /// The section as the config type. Total: every value is in its bounds.
    /// Pure.
    pub fn to_config(&self) -> RecoveryConfig {
        RecoveryConfig {
            beat_interval_ms: u64::from(self.beat_interval_ms.0.get()),
            self_stop_after_ms: u64::from(self.self_stop_after_ms.0.get()),
            liveness_margin_ms: u64::from(self.liveness_margin_ms.0.get()),
            claim_lease_ms: u64::from(self.claim_lease_ms.0.get()),
            shutdown_wait_limit_ms: u64::from(self.shutdown_wait_limit_ms.0.get()),
            wake_up_crash_limit: match self.wake_up_crash_limit {
                WakeUpCrashLimitChoice::Limit { limit } => Some(limit.0.get()),
                WakeUpCrashLimitChoice::NotSet => None,
            },
            wake_up_time_limit_ms: u64::from(self.wake_up_time_limit_ms.0.get()),
            wake_up_time_slice_ms: u64::from(self.wake_up_time_slice_ms.0.get()),
            wake_up_linger_ms: u64::from(self.wake_up_linger_ms.0.get()),
            check_interval_ms: u64::from(self.check_interval_ms.0.get()),
            worker_state_snapshot_interval_ms: u64::from(
                self.worker_state_snapshot_interval_ms.0.get(),
            ),
        }
    }
}

impl RetentionPeriodDays {
    /// The period as the duration type of the retention config.
    fn as_duration(self) -> chrono::Duration {
        chrono::Duration::days(i64::from(self.0.get()))
    }
}

impl ClusterWindowDays {
    fn as_u16(self) -> u16 {
        match u16::try_from(self.0.get()) {
            Ok(days) => days,
            Err(refused) => unreachable!(
                "a cluster window of {} days fits a u16: {refused}",
                self.0.get()
            ),
        }
    }
}

impl RetentionManifest {
    /// The section as the config type. Total: every value is in its bounds.
    /// Pure.
    pub fn to_config(&self) -> RetentionConfig {
        RetentionConfig {
            worker_snapshot_days: self.worker_snapshot_days.as_u16(),
            incident_record_days: self.incident_record_days.as_u16(),
            request_record_days: self.request_record_days.as_u16(),
            retention_periods: self
                .retention_periods
                .iter()
                .map(|days| days.as_duration())
                .collect(),
            queue_retention: self
                .queue_retention
                .iter()
                .map(|(queue, retention)| {
                    let period = match retention {
                        QueueRetention::Days { days } => Some(days.as_duration()),
                        QueueRetention::Forever => None,
                    };
                    (queue.clone(), period)
                })
                .collect::<HashMap<String, Option<chrono::Duration>>>(),
            partition_maintenance_interval_seconds: u64::from(
                self.partition_maintenance_interval_seconds.0.get(),
            ),
            retention_sweep_interval_seconds: u64::from(
                self.retention_sweep_interval_seconds.0.get(),
            ),
            retention_delete_batch_size: self.retention_delete_batch_size.0.get(),
        }
    }
}

impl ResilienceManifest {
    /// The section as the config type, whose 0 attempts means no limit.
    /// Total. Pure.
    pub fn to_config(&self) -> WorkerResilienceConfig {
        WorkerResilienceConfig {
            database_retry_initial_ms: u64::from(self.database_retry_initial_ms.0.get()),
            database_retry_max_ms: u64::from(self.database_retry_max_ms.0.get()),
            database_retry_max_attempts: match self.database_retry_max_attempts {
                RetryAttemptLimit::Attempts { attempts } => u64::from(attempts.0.get()),
                RetryAttemptLimit::NoLimit => 0,
            },
            notify_poll_interval_ms: u64::from(self.notify_poll_interval_ms.0.get()),
        }
    }
}

impl PayloadLimit {
    fn threshold(self) -> Option<u64> {
        match self {
            Self::Bytes { bytes } => Some(bytes.get()),
            Self::NoLimit => None,
        }
    }
}

impl PayloadManifest {
    /// The section as the config type. Total. Pure.
    pub fn to_config(&self) -> PayloadPolicy {
        PayloadPolicy {
            warn_bytes: self.warn_bytes.threshold(),
            reject_bytes: self.reject_bytes.threshold(),
        }
    }
}

/// What the workers of the app do while the database is away
/// (`AppConfig.database_outage_tolerance`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum OutageToleranceManifest {
    /// The worker rides through an outage of `duration_ms` milliseconds and
    /// holds finished results up to `held_results_budget_bytes` bytes.
    Tolerate {
        duration_ms: OutageDuration,
        held_results_budget_bytes: HeldResultsBudget,
    },
    /// The worker holds no result through an outage. A member after the tag
    /// is refused.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoTolerance,
}

impl OutageToleranceManifest {
    /// The tolerance as the config type. Total. Pure.
    pub fn to_config(self) -> OutageTolerance {
        match self {
            Self::Tolerate {
                duration_ms,
                held_results_budget_bytes,
            } => OutageTolerance::Tolerate {
                duration: duration_ms,
                held_results_budget: held_results_budget_bytes,
            },
            Self::NoTolerance => OutageTolerance::None,
        }
    }

    /// The manifest form of a tolerance. Total. Pure.
    pub fn of_config(tolerance: OutageTolerance) -> Self {
        match tolerance {
            OutageTolerance::Tolerate {
                duration,
                held_results_budget,
            } => Self::Tolerate {
                duration_ms: duration,
                held_results_budget_bytes: held_results_budget,
            },
            OutageTolerance::None => Self::NoTolerance,
        }
    }
}

/// The replacement that a worker profile gives for the app's held results
/// budget.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, horsies_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum HeldResultsBudgetChoice {
    /// The workers of the profile hold at most `bytes` bytes of results.
    Budget { bytes: HeldResultsBudget },
    /// The profile keeps the app's budget. A member after the tag is refused.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoOverride,
}

impl HeldResultsBudgetChoice {
    /// The choice as the config type. Total. Pure.
    pub fn to_config(self) -> HeldResultsBudgetOverride {
        match self {
            Self::Budget { bytes } => HeldResultsBudgetOverride::Budget { bytes },
            Self::NoOverride => HeldResultsBudgetOverride::NoOverride,
        }
    }

    /// The manifest form of an override. Total. Pure.
    pub fn of_config(choice: HeldResultsBudgetOverride) -> Self {
        match choice {
            HeldResultsBudgetOverride::Budget { bytes } => Self::Budget { bytes },
            HeldResultsBudgetOverride::NoOverride => Self::NoOverride,
        }
    }
}
