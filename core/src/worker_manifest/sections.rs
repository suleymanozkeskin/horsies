//! The sections of the worker manifest that configure the worker's own loops:
//! recovery (`RecoveryConfig`), retention (`RetentionConfig`) and payload
//! guardrails (`PayloadPolicy`).
//!
//! Each field is given explicitly without defaults. An optional setting is a
//! tagged choice enum with its own variant for unset. Cross-field ordering
//! rules (such as `self_stop_after_micros > beat_interval_micros` or
//! `wake_up_time_limit_micros > wake_up_time_slice_micros + wake_up_linger_micros`) remain
//! on the config types and run during config validation.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use crate::core::config::bounded::{BoundedU32, BoundedU64};
use crate::core::config::no_member_after_the_tag;
use crate::core::config::recovery::{
    BEAT_INTERVAL_MAX_MICROS, BEAT_INTERVAL_MIN_MICROS, CHECK_INTERVAL_MAX_MICROS,
    CHECK_INTERVAL_MIN_MICROS, CLAIM_LEASE_MAX_MICROS, CLAIM_LEASE_MIN_MICROS,
    LIVENESS_MARGIN_MAX_MICROS, LIVENESS_MARGIN_MIN_MICROS, SELF_STOP_AFTER_MAX_MICROS,
    SELF_STOP_AFTER_MIN_MICROS, SHUTDOWN_WAIT_LIMIT_MAX_MICROS, SHUTDOWN_WAIT_LIMIT_MIN_MICROS,
    SNAPSHOT_INTERVAL_MIN_MICROS, WAKE_UP_CRASH_LIMIT_MAX, WAKE_UP_CRASH_LIMIT_MIN,
    WAKE_UP_LINGER_MAX_MICROS, WAKE_UP_LINGER_MIN_MICROS, WAKE_UP_TIME_LIMIT_MAX_MICROS,
    WAKE_UP_TIME_LIMIT_MIN_MICROS, WAKE_UP_TIME_SLICE_MAX_MICROS, WAKE_UP_TIME_SLICE_MIN_MICROS,
    WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS,
};
use crate::core::config::retention::CLUSTER_WINDOW_MIN_DAYS;
use crate::core::config::{PayloadPolicy, RecoveryConfig, RetentionConfig};
use crate::core::defaults::CLUSTER_WINDOW_MAX_DAYS;
use crate::core::history::periods::{MAX_RETENTION_DAYS, MIN_RETENTION_DAYS};
use crate::manifest_schema::{IntBound, ManifestValue, ValueType};

/// The largest payload threshold, in bytes.
pub const MAX_PAYLOAD_BYTES: u64 = u64::MAX;

bounded_count!(
    /// Microseconds between worker liveness beats.
    BeatIntervalMicros(BoundedU64<BEAT_INTERVAL_MIN_MICROS, BEAT_INTERVAL_MAX_MICROS>)
        as "BEAT_INTERVAL_MICROS"
);
bounded_count!(
    /// Silence duration in microseconds after which a worker stops itself.
    SelfStopAfterMicros(
        BoundedU64<SELF_STOP_AFTER_MIN_MICROS, SELF_STOP_AFTER_MAX_MICROS>
    ) as "SELF_STOP_AFTER_MICROS"
);
bounded_count!(
    /// Extra margin in microseconds added to the worker death span.
    LivenessMarginMicros(
        BoundedU64<LIVENESS_MARGIN_MIN_MICROS, LIVENESS_MARGIN_MAX_MICROS>
    ) as "LIVENESS_MARGIN_MICROS"
);
bounded_count!(
    /// Claim lease duration in microseconds.
    ClaimLeaseMicros(BoundedU64<CLAIM_LEASE_MIN_MICROS, CLAIM_LEASE_MAX_MICROS>)
        as "CLAIM_LEASE_MICROS"
);
bounded_count!(
    /// Maximum microseconds a stopping worker waits for active work to drain.
    ShutdownWaitLimitMicros(
        BoundedU64<SHUTDOWN_WAIT_LIMIT_MIN_MICROS, SHUTDOWN_WAIT_LIMIT_MAX_MICROS>
    ) as "SHUTDOWN_WAIT_LIMIT_MICROS"
);
bounded_count!(
    /// The crash count at which a workflow run is quarantined: blamed wake-ups,
    /// refused statements and unreadable records since the last wake-up that ran well.
    WakeUpCrashLimit(BoundedU32<WAKE_UP_CRASH_LIMIT_MIN, WAKE_UP_CRASH_LIMIT_MAX>)
        as "WAKE_UP_CRASH_LIMIT"
);
bounded_count!(
    /// Total time limit in microseconds for one workflow wake-up.
    WakeUpTimeLimitMicros(
        BoundedU64<WAKE_UP_TIME_LIMIT_MIN_MICROS, WAKE_UP_TIME_LIMIT_MAX_MICROS>
    ) as "WAKE_UP_TIME_LIMIT_MICROS"
);
bounded_count!(
    /// Per-turn time slice budget in microseconds for one workflow wake-up.
    WakeUpTimeSliceMicros(
        BoundedU64<WAKE_UP_TIME_SLICE_MIN_MICROS, WAKE_UP_TIME_SLICE_MAX_MICROS>
    ) as "WAKE_UP_TIME_SLICE_MICROS"
);
bounded_count!(
    /// Linger duration in microseconds after a wake-up slice completes.
    WakeUpLingerMicros(
        BoundedU64<WAKE_UP_LINGER_MIN_MICROS, WAKE_UP_LINGER_MAX_MICROS>
    ) as "WAKE_UP_LINGER_MICROS"
);
bounded_count!(
    /// Microseconds between background recovery and maintenance checks.
    CheckIntervalMicros(
        BoundedU64<CHECK_INTERVAL_MIN_MICROS, CHECK_INTERVAL_MAX_MICROS>
    ) as "CHECK_INTERVAL_MICROS"
);
bounded_count!(
    /// Microseconds between two worker state snapshots: at most half the live window.
    SnapshotIntervalMicros(BoundedU64<SNAPSHOT_INTERVAL_MIN_MICROS, WORKER_STATE_SNAPSHOT_INTERVAL_MAX_MICROS>)
        as "SNAPSHOT_INTERVAL_MICROS"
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

/// The crash count at which a workflow run is quarantined.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum WakeUpCrashLimitChoice {
    /// Quarantine when the crash count of the run reaches `limit`.
    Limit { limit: WakeUpCrashLimit },
    /// Not set (valid when no workflows are declared).
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NotSet,
}

/// Worker liveness, claim lease, wake-up budgets, and periodic check intervals.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct RecoveryManifest {
    pub beat_interval_micros: BeatIntervalMicros,
    pub self_stop_after_micros: SelfStopAfterMicros,
    pub liveness_margin_micros: LivenessMarginMicros,
    pub claim_lease_micros: ClaimLeaseMicros,
    pub shutdown_wait_limit_micros: ShutdownWaitLimitMicros,
    pub wake_up_crash_limit: WakeUpCrashLimitChoice,
    pub wake_up_time_limit_micros: WakeUpTimeLimitMicros,
    pub wake_up_time_slice_micros: WakeUpTimeSliceMicros,
    pub wake_up_linger_micros: WakeUpLingerMicros,
    pub check_interval_micros: CheckIntervalMicros,
    pub worker_state_snapshot_interval_micros: SnapshotIntervalMicros,
}

/// How long a task sent on a queue keeps its history record.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum QueueRetention {
    /// `days` whole days.
    Days { days: RetentionPeriodDays },
    /// For ever.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    Forever,
}

/// How long records live and how their storage is maintained.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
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

/// A payload size threshold.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum PayloadLimit {
    /// A threshold of `bytes` bytes of UTF-8 text.
    Bytes { bytes: PayloadBytes },
    /// No threshold.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoLimit,
}

/// The size guard of serialized payloads.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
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
            beat_interval_micros: self.beat_interval_micros.0.get(),
            self_stop_after_micros: self.self_stop_after_micros.0.get(),
            liveness_margin_micros: self.liveness_margin_micros.0.get(),
            claim_lease_micros: self.claim_lease_micros.0.get(),
            shutdown_wait_limit_micros: self.shutdown_wait_limit_micros.0.get(),
            wake_up_crash_limit: match self.wake_up_crash_limit {
                WakeUpCrashLimitChoice::Limit { limit } => Some(limit.0.get()),
                WakeUpCrashLimitChoice::NotSet => None,
            },
            wake_up_time_limit_micros: self.wake_up_time_limit_micros.0.get(),
            wake_up_time_slice_micros: self.wake_up_time_slice_micros.0.get(),
            wake_up_linger_micros: self.wake_up_linger_micros.0.get(),
            check_interval_micros: self.check_interval_micros.0.get(),
            worker_state_snapshot_interval_micros: self
                .worker_state_snapshot_interval_micros
                .0
                .get(),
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
