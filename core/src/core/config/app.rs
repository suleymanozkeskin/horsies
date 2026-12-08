use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::app_databases::AppDatabases;
use super::broker::{PostgresConfig, PostgresConfigError};
use super::no_member_after_the_tag;
use super::outage_tolerance::{OutageLimit, OutageTolerance};
use super::payload::PayloadPolicy;
use super::queue::{Cap, CapError, CustomQueueConfig, QueueMode, DEFAULT_QUEUE_NAME};
use super::recovery::{RecoveryConfig, RecoveryConfigError};
use super::resilience::WorkerResilienceConfig;
use super::retention::RetentionConfig;
use super::schedule::ScheduleConfig;
use super::worker_profile::input::WorkerProfile;
use super::worker_profile::{
    describe_config_profile, worker_profiles_claim_errors, worker_profiles_database_step_errors,
    worker_profiles_shape_errors,
};
use crate::core::defaults::{
    BATCHES_AT_ONCE_MAXIMUM, DEFAULT_BATCHES_AT_ONCE, DEFAULT_CLAIM_LEASE_MS,
    DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS, MAX_CLAIM_RENEW_AGE_MS,
};
use crate::core::error::HorsiesError;
use crate::core::history::identity::key_horizon::KeyHorizon;

/// Application configuration.
///
/// Validated on construction via [`AppConfig::validate`]. Collects all
/// independent errors and returns them together (gated validation).
/// Deserialization refuses an unknown key in this struct and in every nested
/// config struct (Python `extra='forbid'`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    /// Queue routing mode.
    #[serde(default = "default_queue_mode")]
    pub queue_mode: QueueMode,

    /// Custom queue definitions (required when queue_mode = Custom).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom_queues: Option<Vec<CustomQueueConfig>>,

    /// PostgreSQL database configuration.
    pub database: PostgresConfig,

    /// What the workers do while the database is away: ride through an outage
    /// of a declared duration and hold finished results up to a byte budget
    /// ([`OutageTolerance::Tolerate`]), or hold none ([`OutageTolerance::None`]).
    /// Required, with no default: the right value is a choice of the workload.
    pub database_outage_tolerance: OutageTolerance,

    /// How long an idempotency key holds its task after the end of that task,
    /// for every keyed send of the app. A task declaration or a key can
    /// replace it. Required, with no default: the right value is how late a
    /// repeat of the workload can arrive. The JSON and TOML key is
    /// `idempotency_key_horizon_micros`, a number of microseconds.
    #[serde(rename = "idempotency_key_horizon_micros")]
    pub idempotency_key_horizon: KeyHorizon,

    /// Cluster-wide cap on concurrently RUNNING tasks. Default:
    /// [`ClusterCapSetting::NoClusterCap`].
    #[serde(default)]
    pub cluster_wide_cap: ClusterCapSetting,

    /// Prefetch buffer: 0 = hard cap mode, >0 = soft cap with lease.
    #[serde(default)]
    pub prefetch_buffer: u32,

    /// Claim lease duration in ms. Required when prefetch_buffer > 0.
    /// When set in hard cap mode (prefetch_buffer=0), overrides the default 60s
    /// lease used for crash-recovery safety.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claim_lease_ms: Option<u32>,

    /// Maximum age (ms) of a CLAIMED task that heartbeat will renew.
    /// Older claims are left to expire, preventing indefinite renewal of
    /// orphaned CLAIMED tasks after dispatch failure + requeue DB error.
    #[serde(default = "default_max_claim_renew_age_ms")]
    pub max_claim_renew_age_ms: u32,

    /// Payload-size guardrail applied at the encode boundaries.
    #[serde(default)]
    pub payload: PayloadPolicy,

    /// Recovery configuration.
    #[serde(default)]
    pub recovery: RecoveryConfig,

    /// Data-lifecycle and task-history retention policy.
    #[serde(default)]
    pub retention: RetentionConfig,

    /// Worker resilience configuration (database retry backoff, poll interval).
    #[serde(default)]
    pub resilience: WorkerResilienceConfig,

    /// Named worker settings: a worker runs the profile of its name. An app
    /// that runs no worker defines none. Every profile is checked with the
    /// app config, not only the one that a worker starts with: each count,
    /// size and limit against its bound, then the checks of the profile.
    #[serde(default)]
    pub worker_profiles: BTreeMap<String, WorkerProfile>,

    /// Scheduler configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schedule: Option<ScheduleConfig>,

    /// Auto-retry transient `ENQUEUE_FAILED` errors for task sends and workflow starts.
    ///
    /// When `true`, retries up to 3 times with exponential backoff (200ms, 400ms,
    /// 800ms cap). Only retries errors classified as retryable by
    /// [`BrokerError::is_retryable`]:
    ///
    /// - I/O errors, pool timeouts, pool closed, worker crashed, protocol/TLS errors
    /// - PostgreSQL connection exceptions (08xxx), admin shutdown (57P01),
    ///   crash shutdown (57P02), cannot connect now (57P03)
    /// - `ConnectionFailed`, `ListenerClosed`
    ///
    /// Non-retryable errors (`Serialization`, `Migration`, `InvalidStatus`,
    /// `PayloadMismatch`) are returned immediately.
    #[serde(default)]
    pub resend_on_transient_error: bool,

    /// Concurrent batch calls budgeted against PostgreSQL's shared lock table
    /// (`0..=BATCHES_AT_ONCE_MAXIMUM`, default `4`).
    #[serde(default = "default_batches_at_once")]
    pub batches_at_once: u32,

    /// Shared lock table entries reserved for non-horsies applications sharing
    /// the PostgreSQL server (default `1_000`).
    #[serde(default = "default_lock_entries_for_other_apps")]
    pub lock_entries_for_other_apps: u32,

    /// The app databases of the app, by name: the databases whose
    /// transactions a send in the caller's transaction joins. The producer
    /// manifest of the app's handle carries them, so the handle of a worker
    /// child (a copy of that manifest) resolves the same names. Default:
    /// none, and every send in a caller's transaction is refused. The JSON
    /// form is the manifest map, `{"core": {"kind": "SAME_AS_HORSIES_DATABASE"}}`.
    #[serde(default)]
    pub app_databases: AppDatabases,
}

/// The cluster-wide cap of RUNNING tasks (Python `ClusterCap`,
/// `NoClusterCap`). The JSON form is `{"kind": "cluster_cap", "tasks": 20}`
/// or `{"kind": "no_cluster_cap"}`. [`AppConfig::validate`] refuses a cap of
/// 0 tasks and a cap together with prefetch mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ClusterCapSetting {
    /// At most `tasks` tasks are RUNNING at once across every queue of the
    /// cluster.
    ClusterCap { tasks: u32 },
    /// No cluster-wide cap: only the queue and worker limits apply.
    #[default]
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoClusterCap,
}

impl ClusterCapSetting {
    /// The cap as the nullable parameter of the claim statement and of the
    /// `horsies_worker_states.cluster_wide_cap` column: `None` for
    /// [`Self::NoClusterCap`]. Pure.
    pub const fn claim_parameter(self) -> Option<u32> {
        match self {
            Self::ClusterCap { tasks } => Some(tasks),
            Self::NoClusterCap => None,
        }
    }
}

impl From<Cap> for ClusterCapSetting {
    fn from(cap: Cap) -> Self {
        match cap {
            Cap::Unlimited => Self::NoClusterCap,
            Cap::AtMost(tasks) => Self::ClusterCap { tasks: tasks.get() },
        }
    }
}

impl TryFrom<ClusterCapSetting> for Cap {
    type Error = CapError;

    fn try_from(setting: ClusterCapSetting) -> Result<Self, Self::Error> {
        match setting {
            ClusterCapSetting::NoClusterCap => Ok(Self::Unlimited),
            ClusterCapSetting::ClusterCap { tasks } => Self::at_most(tasks),
        }
    }
}

fn default_queue_mode() -> QueueMode {
    QueueMode::Default
}

fn default_max_claim_renew_age_ms() -> u32 {
    MAX_CLAIM_RENEW_AGE_MS
}

fn default_batches_at_once() -> u32 {
    DEFAULT_BATCHES_AT_ONCE
}

fn default_lock_entries_for_other_apps() -> u32 {
    DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS
}

/// Validation error for AppConfig.
#[derive(Debug, Clone, thiserror::Error)]
pub enum AppConfigError {
    #[error("{0}")]
    InvalidQueueMode(String),
    #[error("{0}")]
    InvalidClusterCap(String),
    #[error("{0}")]
    InvalidPrefetch(String),
    #[error("{0}")]
    DatabaseInvalidUrl(String),
    /// A TCP keepalive or user timeout value of the database config outside
    /// its bound.
    #[error("{0}")]
    InvalidKeepalive(String),
    #[error("{0}")]
    InvalidRecovery(String),
    /// An outage tolerance refusal of the config: a worker profile sets
    /// `held_results_budget` while the app declares no tolerance.
    #[error("{0}")]
    InvalidOutageTolerance(RecoveryConfigError),
    #[error("{0}")]
    InvalidRetention(String),
    #[error("{0}")]
    InvalidResilience(String),
    #[error("{0}")]
    InvalidSchedule(String),
    #[error("{0}")]
    InvalidPayload(String),
    /// A worker profile refusal. The message names the field path; the
    /// error also carries Python's notes and help.
    #[error("{}", .0.message)]
    InvalidWorkerProfile(HorsiesError),
}

impl AppConfigError {
    /// The catalog code of the refusal, as Python's config models report it.
    ///
    /// Every refusal has a code. `InvalidPayload` has `CONFIG_INVALID_PAYLOAD`;
    /// Python refuses the same thresholds through a field bound
    /// (`Field(ge=1)`).
    pub fn error_code(&self) -> Option<crate::core::error::HorsiesErrorCode> {
        use crate::core::error::HorsiesErrorCode;
        match self {
            Self::InvalidQueueMode(_) => Some(HorsiesErrorCode::ConfigInvalidQueueMode),
            Self::InvalidClusterCap(_) => Some(HorsiesErrorCode::ConfigInvalidClusterCap),
            Self::InvalidPrefetch(_) => Some(HorsiesErrorCode::ConfigInvalidPrefetch),
            Self::DatabaseInvalidUrl(_) => Some(HorsiesErrorCode::DatabaseInvalidUrl),
            Self::InvalidKeepalive(_) => Some(HorsiesErrorCode::ConfigInvalidKeepalive),
            Self::InvalidRecovery(_) => Some(HorsiesErrorCode::ConfigInvalidRecovery),
            Self::InvalidOutageTolerance(refusal) => refusal.outage_code(),
            Self::InvalidRetention(_) => Some(HorsiesErrorCode::ConfigInvalidRetention),
            Self::InvalidResilience(_) => Some(HorsiesErrorCode::ConfigInvalidResilience),
            Self::InvalidSchedule(_) => Some(HorsiesErrorCode::ConfigInvalidSchedule),
            Self::InvalidPayload(_) => Some(HorsiesErrorCode::ConfigInvalidPayload),
            Self::InvalidWorkerProfile(_) => Some(HorsiesErrorCode::ConfigInvalidWorkerProfile),
        }
    }

    /// The refusal as a [`crate::core::error::HorsiesError`] that carries
    /// its catalog code.
    ///
    /// A worker profile refusal keeps its notes and help.
    pub fn to_horsies_error(&self) -> HorsiesError {
        match self {
            Self::InvalidWorkerProfile(refusal) => refusal.clone(),
            Self::InvalidQueueMode(_)
            | Self::InvalidClusterCap(_)
            | Self::InvalidPrefetch(_)
            | Self::DatabaseInvalidUrl(_)
            | Self::InvalidKeepalive(_)
            | Self::InvalidRecovery(_)
            | Self::InvalidOutageTolerance(_)
            | Self::InvalidRetention(_)
            | Self::InvalidResilience(_)
            | Self::InvalidSchedule(_)
            | Self::InvalidPayload(_) => {
                let converted = HorsiesError::new(self.to_string());
                match self.error_code() {
                    Some(code) => converted.with_code(code),
                    None => converted,
                }
            }
        }
    }
}

impl AppConfig {
    /// Create an `AppConfig` from only a database URL, using library defaults
    /// for all other settings.
    ///
    /// This is the intended lightweight constructor for examples and simple
    /// apps. The outage tolerance and the key horizon have no default: the
    /// caller declares them. Override specific fields with struct update
    /// syntax when needed.
    ///
    /// ```rust
    /// use horsies_core::{AppConfig, CustomQueueConfig, KeyHorizon, OutageTolerance, QueueMode};
    ///
    /// let config = AppConfig {
    ///     queue_mode: QueueMode::Custom,
    ///     custom_queues: Some(vec![CustomQueueConfig {
    ///         name: "critical".into(),
    ///         priority: 1,
    ///         max_concurrency: Some(10),
    ///     }]),
    ///     ..AppConfig::from_database_url(
    ///         "postgresql://localhost/mydb",
    ///         OutageTolerance::none(),
    ///         KeyHorizon::from_days(1).expect("one day is a key horizon"),
    ///     )
    /// };
    /// ```
    pub fn from_database_url(
        url: impl Into<String>,
        database_outage_tolerance: OutageTolerance,
        idempotency_key_horizon: KeyHorizon,
    ) -> Self {
        Self {
            queue_mode: default_queue_mode(),
            custom_queues: None,
            database: PostgresConfig::from_database_url(url),
            database_outage_tolerance,
            idempotency_key_horizon,
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: default_max_claim_renew_age_ms(),
            payload: PayloadPolicy::default(),
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: default_batches_at_once(),
            lock_entries_for_other_apps: default_lock_entries_for_other_apps(),
            app_databases: AppDatabases::none(),
        }
    }

    /// Format the configuration as a human-readable string for logging.
    ///
    /// Masks the password in the database URL to avoid leaking credentials.
    /// Mirrors Python's `AppConfig.log_config()` / `_format_for_logging()`.
    pub fn format_for_logging(&self) -> String {
        let mut lines = Vec::new();

        // Queue mode and queues
        let mode_str = match self.queue_mode {
            QueueMode::Default => "DEFAULT",
            QueueMode::Custom => "CUSTOM",
        };
        lines.push(format!("  queue_mode: {}", mode_str));
        if let (QueueMode::Custom, Some(ref queues)) = (self.queue_mode, &self.custom_queues) {
            lines.push("  custom_queues:".to_owned());
            for queue in queues {
                let concurrency_label = match queue.max_concurrency {
                    Some(n) => n.to_string(),
                    None => "uncapped".to_owned(),
                };
                lines.push(format!(
                    "    - {} (priority={}, max_concurrency={})",
                    queue.name, queue.priority, concurrency_label,
                ));
            }
        }

        // Cluster-wide cap and prefetch settings
        if let ClusterCapSetting::ClusterCap { tasks } = self.cluster_wide_cap {
            lines.push(format!("  cluster_wide_cap: {}", tasks));
        }
        lines.push(format!("  prefetch_buffer: {}", self.prefetch_buffer));
        if let Some(lease) = self.claim_lease_ms {
            lines.push(format!("  claim_lease_ms: {}ms", lease));
        }
        lines.push(format!("  batches_at_once: {}", self.batches_at_once));
        lines.push(format!(
            "  lock_entries_for_other_apps: {}",
            self.lock_entries_for_other_apps,
        ));

        // Broker config with masked password
        let masked_url = mask_database_url(&self.database.database_url);
        lines.push("  database:".to_owned());
        lines.push(format!("    database_url: {}", masked_url));
        if let super::broker::SessionDatabase::Separate { url } = &self.database.session_database {
            lines.push(format!("    session_database: {}", mask_database_url(url)));
        }
        lines.push(format!(
            "    pgbouncer_transaction_mode: {}",
            self.database.pgbouncer_transaction_mode,
        ));
        lines.push(format!("    pool_size: {}", self.database.pool_size));
        lines.push(format!("    max_overflow: {}", self.database.max_overflow));

        lines.push(format!(
            "  database_outage_tolerance: {}",
            describe_outage_tolerance(self.database_outage_tolerance),
        ));
        lines.push(format!(
            "  idempotency_key_horizon: {}",
            self.idempotency_key_horizon,
        ));

        // Recovery config
        lines.push("  recovery:".to_owned());
        lines.push(format!(
            "    beat_interval: {}ms",
            self.recovery.beat_interval_ms,
        ));
        lines.push(format!(
            "    self_stop_after: {}ms",
            self.recovery.self_stop_after_ms,
        ));
        lines.push(format!(
            "    liveness_margin: {}ms",
            self.recovery.liveness_margin_ms,
        ));
        lines.push(format!(
            "    claim_lease: {}ms",
            self.recovery.claim_lease_ms,
        ));
        lines.push(format!(
            "    shutdown_wait_limit: {}ms",
            self.recovery.shutdown_wait_limit_ms,
        ));
        if let Some(limit) = self.recovery.wake_up_crash_limit {
            lines.push(format!("    wake_up_crash_limit: {}", limit));
        }
        lines.push(format!(
            "    wake_up_time_limit: {}ms",
            self.recovery.wake_up_time_limit_ms,
        ));
        lines.push(format!(
            "    wake_up_time_slice: {}ms",
            self.recovery.wake_up_time_slice_ms,
        ));
        lines.push(format!(
            "    wake_up_linger: {}ms",
            self.recovery.wake_up_linger_ms,
        ));
        lines.push(format!(
            "    check_interval: {}ms",
            self.recovery.check_interval_ms,
        ));
        lines.push(format!(
            "    worker_state_snapshot_interval: {}ms",
            self.recovery.worker_state_snapshot_interval_ms,
        ));

        lines.push("  retention:".to_owned());
        lines.push(format!(
            "    worker_snapshot_days: {}",
            self.retention.worker_snapshot_days,
        ));
        lines.push(format!(
            "    incident_record_days: {}",
            self.retention.incident_record_days,
        ));
        lines.push(format!(
            "    request_record_days: {}",
            self.retention.request_record_days,
        ));
        lines.push(format!(
            "    retention_periods: {}",
            self.retention.retention_periods.len(),
        ));
        lines.push(format!(
            "    queue_retention: {}",
            self.retention.queue_retention.len(),
        ));

        // Resilience config
        lines.push("  resilience:".to_owned());
        lines.push(format!(
            "    database_retry_initial: {}ms",
            self.resilience.database_retry_initial_ms,
        ));
        lines.push(format!(
            "    database_retry_max: {}ms",
            self.resilience.database_retry_max_ms,
        ));
        lines.push(format!(
            "    database_retry_max_attempts: {} (0=infinite)",
            self.resilience.database_retry_max_attempts,
        ));
        lines.push(format!(
            "    notify_poll_interval: {}ms",
            self.resilience.notify_poll_interval_ms,
        ));

        // Worker profiles, in name order
        if !self.worker_profiles.is_empty() {
            lines.push("  worker_profiles:".to_owned());
            for (name, profile) in &self.worker_profiles {
                lines.push(format!(
                    "    {name}: {}",
                    describe_config_profile(name, profile)
                ));
            }
        }

        // Schedule config
        if let Some(ref schedule) = self.schedule {
            lines.push("  schedule:".to_owned());
            lines.push(format!("    enabled: {}", schedule.enabled));
            lines.push(format!(
                "    schedules: {} schedule(s)",
                schedule.schedules.len(),
            ));
            for sched in &schedule.schedules {
                lines.push(format!("      - {}: {}", sched.name, sched.task_name,));
            }
            lines.push(format!(
                "    check_interval: {}s",
                schedule.check_interval_seconds,
            ));
        }

        lines.join("\n")
    }

    /// Validate the configuration. Returns all validation errors found.
    pub fn validate(&self) -> Vec<AppConfigError> {
        let mut errors = Vec::new();

        // Queue mode validation
        match self.queue_mode {
            QueueMode::Default => {
                if self.custom_queues.is_some() {
                    errors.push(AppConfigError::InvalidQueueMode(
                        "custom_queues must be None in DEFAULT mode".to_owned(),
                    ));
                }
            }
            QueueMode::Custom => {
                match &self.custom_queues {
                    None => {
                        errors.push(AppConfigError::InvalidQueueMode(
                            "custom_queues required in CUSTOM mode".to_owned(),
                        ));
                    }
                    Some(queues) if queues.is_empty() => {
                        errors.push(AppConfigError::InvalidQueueMode(
                            "custom_queues must not be empty in CUSTOM mode".to_owned(),
                        ));
                    }
                    Some(queues) => {
                        // Check for duplicate names
                        let names: Vec<&str> = queues.iter().map(|q| q.name.as_str()).collect();
                        let mut seen = std::collections::HashSet::new();
                        for name in &names {
                            if !seen.insert(name) {
                                errors.push(AppConfigError::InvalidQueueMode(format!(
                                    "duplicate queue name: '{}'",
                                    name
                                )));
                            }
                        }
                        // Validate individual queue configs (name non-empty, priority 1-100)
                        for queue in queues {
                            for e in queue.validate() {
                                errors.push(AppConfigError::InvalidQueueMode(e.to_string()));
                            }
                        }
                    }
                }
            }
        }

        let declared_queues: Vec<&str> = match self.queue_mode {
            QueueMode::Default => vec![DEFAULT_QUEUE_NAME],
            QueueMode::Custom => self
                .custom_queues
                .iter()
                .flatten()
                .map(|queue| queue.name.as_str())
                .collect(),
        };
        for error in self.retention.validate() {
            errors.push(AppConfigError::InvalidRetention(error.to_string()));
        }
        for error in self.retention.validate_queues(declared_queues) {
            errors.push(AppConfigError::InvalidRetention(error.to_string()));
        }

        // Cluster-wide cap and batch concurrency
        if self.cluster_wide_cap == (ClusterCapSetting::ClusterCap { tasks: 0 }) {
            errors.push(AppConfigError::InvalidClusterCap(
                "cluster_wide_cap.tasks must be positive".to_owned(),
            ));
        }
        if self.batches_at_once > BATCHES_AT_ONCE_MAXIMUM {
            errors.push(AppConfigError::InvalidClusterCap(format!(
                "batches_at_once ({}) must be at most {BATCHES_AT_ONCE_MAXIMUM}",
                self.batches_at_once,
            )));
        }

        // Prefetch + claim lease validation
        if self.prefetch_buffer > 0 && self.claim_lease_ms.is_none() {
            errors.push(AppConfigError::InvalidPrefetch(
                "claim_lease_ms required when prefetch_buffer > 0".to_owned(),
            ));
        }
        if let Some(lease) = self.claim_lease_ms {
            if lease == 0 {
                errors.push(AppConfigError::InvalidPrefetch(
                    "claim_lease_ms must be positive".to_owned(),
                ));
            }
        }
        // Note: claim_lease_ms IS allowed in hard cap mode (prefetch_buffer=0).
        // When set, it overrides the default 60s lease used for crash-recovery safety.

        let effective_lease_ms = self.claim_lease_ms.unwrap_or(DEFAULT_CLAIM_LEASE_MS as u32);
        let lease_value_valid =
            self.claim_lease_ms.is_none() || self.claim_lease_ms.unwrap_or(0) > 0;

        // max_claim_renew_age_ms must be positive (0 would renew no claim)
        // and >= effective lease.
        if self.max_claim_renew_age_ms == 0 {
            errors.push(AppConfigError::InvalidPrefetch(
                "max_claim_renew_age_ms must be positive".to_owned(),
            ));
        } else if lease_value_valid && self.max_claim_renew_age_ms < effective_lease_ms {
            errors.push(AppConfigError::InvalidPrefetch(format!(
                "max_claim_renew_age_ms must be >= effective claim lease: \
                 max_claim_renew_age_ms={}ms, effective lease={}ms",
                self.max_claim_renew_age_ms, effective_lease_ms,
            )));
        }

        // Prefetch + cluster cap conflict
        if matches!(self.cluster_wide_cap, ClusterCapSetting::ClusterCap { .. })
            && self.prefetch_buffer > 0
        {
            errors.push(AppConfigError::InvalidClusterCap(
                "CLUSTER_CAP_WITH_PREFETCH: cluster_wide_cap is incompatible with prefetch mode"
                    .to_owned(),
            ));
        }

        // Broker validation
        match self.database.validate() {
            Ok(()) => {}
            Err(PostgresConfigError::SocketValueOutOfBounds(refused)) => {
                errors.push(AppConfigError::InvalidKeepalive(refused.to_string()));
            }
            Err(
                error @ (PostgresConfigError::InvalidUrlScheme(_)
                | PostgresConfigError::InvalidSessionUrlScheme(_)
                | PostgresConfigError::MissingSessionDatabase
                | PostgresConfigError::SessionUrlIsTransactionPoolUrl),
            ) => errors.push(AppConfigError::DatabaseInvalidUrl(error.to_string())),
        }

        // Recovery validation
        for e in self.recovery.validate() {
            errors.push(AppConfigError::InvalidRecovery(e.to_string()));
        }

        // Resilience validation
        for e in self.resilience.validate() {
            errors.push(AppConfigError::InvalidResilience(e.to_string()));
        }

        // Payload guardrail validation
        for e in self.payload.validate() {
            errors.push(AppConfigError::InvalidPayload(e));
        }

        // Schedule section: checked with the app config, every error
        // collected (Python validates ScheduleConfig when AppConfig is built).
        if let Some(schedule) = &self.schedule {
            for e in schedule.errors() {
                errors.push(AppConfigError::InvalidSchedule(e));
            }
        }

        // Outage tolerance must not exceed worker self_stop_after_ms.
        if let OutageTolerance::Tolerate { duration, .. } = self.database_outage_tolerance {
            if duration.millis() > self.recovery.self_stop_after_ms {
                errors.push(AppConfigError::InvalidOutageTolerance(
                    RecoveryConfigError::OutageToleranceAboveMaximum {
                        declared: duration.get(),
                        maximum: Duration::from_millis(self.recovery.self_stop_after_ms),
                        limit: OutageLimit::RegainWithinWindow,
                    },
                ));
            }
        }

        // A profile override of the held results budget needs a budget to
        // replace.
        for refusal in self.profile_budget_without_tolerance() {
            errors.push(AppConfigError::InvalidOutageTolerance(refusal));
        }

        // Every worker profile is checked, not only the one that a worker
        // starts with, so a worker with a valid profile does not start from
        // a config with an invalid one.
        for refusal in worker_profiles_shape_errors(&self.worker_profiles) {
            errors.push(AppConfigError::InvalidWorkerProfile(refusal));
        }
        for refusal in worker_profiles_claim_errors(&self.worker_profiles, self.prefetch_buffer) {
            errors.push(AppConfigError::InvalidWorkerProfile(refusal));
        }
        for refusal in
            worker_profiles_database_step_errors(&self.worker_profiles, self.database.pool_size)
        {
            errors.push(AppConfigError::InvalidWorkerProfile(refusal));
        }

        errors
    }
}

impl AppConfig {
    /// The profiles that set `held_results_budget` while the app declares
    /// [`OutageTolerance::None`], in name order. Pure.
    fn profile_budget_without_tolerance(&self) -> Vec<RecoveryConfigError> {
        match self.database_outage_tolerance {
            OutageTolerance::Tolerate { .. } => Vec::new(),
            OutageTolerance::None => self
                .worker_profiles
                .iter()
                .filter(|(_, profile)| profile.held_results_budget.is_some())
                .map(
                    |(name, _)| RecoveryConfigError::HeldResultsBudgetWithoutTolerance {
                        profile: name.clone(),
                    },
                )
                .collect(),
        }
    }
}

/// The outage tolerance in one line, for logs. Pure.
fn describe_outage_tolerance(tolerance: OutageTolerance) -> String {
    match tolerance {
        OutageTolerance::None => "none".to_owned(),
        OutageTolerance::Tolerate {
            duration,
            held_results_budget,
        } => format!(
            "tolerate (duration={}ms, held_results_budget={} bytes)",
            duration.millis(),
            held_results_budget.size().size_bytes(),
        ),
    }
}

/// Mask the password in a PostgreSQL database URL for secure logging.
///
/// Replaces the password portion of `user:pass@host` with `***`.
/// If the URL cannot be parsed, returns the original URL.
/// Uses the **last** `@` as the credentials/host separator to handle
/// passwords that contain literal `@` characters.
///
/// Mirrors Python's `AppConfig._mask_database_url()`.
pub fn mask_database_url(url: &str) -> String {
    // Find the `://` separator first.
    let Some(scheme_end) = url.find("://") else {
        return url.to_owned();
    };
    let after_scheme = &url[scheme_end + 3..];

    // Use the LAST `@` as the separator (handles `@` in passwords).
    let Some(at_pos) = after_scheme.rfind('@') else {
        return url.to_owned(); // No credentials
    };

    let userinfo = &after_scheme[..at_pos];

    // Find the first `:` in userinfo that separates username from password.
    let Some(colon_pos) = userinfo.find(':') else {
        return url.to_owned(); // No password
    };

    let username = &userinfo[..colon_pos];
    let host_and_rest = &after_scheme[at_pos..]; // includes the '@'

    format!("{}://{}:***{}", &url[..scheme_end], username, host_and_rest,)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::config::broker::PostgresConfig;
    use crate::core::config::resilience::WorkerResilienceConfig;

    fn valid_database() -> PostgresConfig {
        PostgresConfig {
            database_url: "postgresql://localhost/test".to_owned(),
            session_database: crate::core::config::SessionDatabase::SameAsDatabaseUrl,
            pgbouncer_transaction_mode: false,
            pool_pre_ping: true,
            worker_pool_pre_ping: false,
            pool_size: 30,
            max_overflow: 30,
            retain_rerun_input_default: false,
            pool_timeout_seconds: 30,
            pool_recycle: crate::manifest::PoolRecycle::after_seconds(1800),
            echo: false,
            tcp_keepalives: Default::default(),
            tcp_user_timeout: Default::default(),
        }
    }

    #[test]
    fn valid_default_mode() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: None,
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        assert!(config.validate().is_empty());
    }

    /// Retention overrides must name declared queues ("default" in DEFAULT
    /// mode, custom_queues names in CUSTOM); a typo'd key would otherwise be
    /// a silent no-op. Parity with horsies PR #207.
    #[test]
    fn queue_retention_override_must_name_declared_queue() {
        let overrides = |queue: &str| RetentionConfig {
            queue_retention: std::collections::HashMap::from([(
                queue.to_owned(),
                Some(chrono::Duration::hours(24)),
            )]),
            ..Default::default()
        };

        // DEFAULT mode: only "default" is declared.
        let mut config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: None,
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: overrides("default"),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        assert!(config.validate().is_empty());
        config.recovery = RecoveryConfig::default();
        config.retention = overrides("metricz");
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].to_string().contains("metricz"));

        // CUSTOM mode: declared = custom queue names.
        config.queue_mode = QueueMode::Custom;
        config.custom_queues = Some(vec![CustomQueueConfig {
            name: "metrics".to_owned(),
            priority: 1,
            max_concurrency: Some(5),
        }]);
        config.retention = overrides("metrics");
        assert!(config.validate().is_empty());
        config.retention = overrides("default");
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].to_string().contains("default"));
    }

    #[test]
    fn custom_queues_in_default_mode() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: Some(vec![CustomQueueConfig {
                name: "high".to_owned(),
                priority: 1,
                max_concurrency: Some(5),
            }]),
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn missing_custom_queues_in_custom_mode() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Custom,
            custom_queues: None,
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn prefetch_without_lease() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: None,
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 5,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn cluster_cap_with_prefetch_conflict() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: None,
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::ClusterCap { tasks: 100 },
            prefetch_buffer: 5,
            claim_lease_ms: Some(60_000),
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
    }

    #[test]
    fn multiple_errors_collected() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Custom,
            custom_queues: None,
            database: PostgresConfig {
                database_url: "mysql://localhost/db".to_owned(),
                session_database: crate::core::config::SessionDatabase::SameAsDatabaseUrl,
                pgbouncer_transaction_mode: false,
                pool_pre_ping: true,
                worker_pool_pre_ping: false,
                pool_size: 30,
                max_overflow: 30,
                retain_rerun_input_default: false,
                pool_timeout_seconds: 30,
                pool_recycle: crate::manifest::PoolRecycle::after_seconds(1800),
                echo: false,
                tcp_keepalives: Default::default(),
                tcp_user_timeout: Default::default(),
            },
            cluster_wide_cap: ClusterCapSetting::ClusterCap { tasks: 0 },
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let errors = config.validate();
        // custom_queues missing + invalid database url + cluster_wide_cap=0
        assert_eq!(errors.len(), 3);
    }

    #[test]
    fn queue_priority_out_of_range_rejected() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Custom,
            custom_queues: Some(vec![CustomQueueConfig {
                name: "bad".to_owned(),
                priority: 0,
                max_concurrency: Some(5),
            }]),
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let errors = config.validate();
        assert!(
            errors.iter().any(|e| e.to_string().contains("priority")),
            "expected priority validation error, got: {:?}",
            errors,
        );
    }

    #[test]
    fn queue_priority_101_rejected() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Custom,
            custom_queues: Some(vec![CustomQueueConfig {
                name: "over".to_owned(),
                priority: 101,
                max_concurrency: Some(5),
            }]),
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let errors = config.validate();
        assert!(
            errors.iter().any(|e| e.to_string().contains("priority")),
            "expected priority validation error, got: {:?}",
            errors,
        );
    }

    // --- mask_database_url tests ---

    #[test]
    fn mask_url_with_password() {
        let masked = mask_database_url("postgresql://user:secret@localhost/db");
        assert_eq!(masked, "postgresql://user:***@localhost/db");
    }

    #[test]
    fn mask_url_without_password() {
        let masked = mask_database_url("postgresql://localhost/db");
        assert_eq!(masked, "postgresql://localhost/db");
    }

    #[test]
    fn mask_url_without_at() {
        let masked = mask_database_url("postgresql://localhost/db");
        assert_eq!(masked, "postgresql://localhost/db");
    }

    #[test]
    fn mask_url_with_complex_password() {
        let masked = mask_database_url("postgresql://admin:p@ss:w0rd@db.host.com:5432/mydb");
        // Uses last @ as separator, masks everything between first : and last @.
        assert_eq!(masked, "postgresql://admin:***@db.host.com:5432/mydb");
    }

    #[test]
    fn mask_url_no_scheme() {
        let masked = mask_database_url("not-a-url");
        assert_eq!(masked, "not-a-url");
    }

    // --- format_for_logging tests ---

    #[test]
    fn format_for_logging_masks_password() {
        let config = AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: None,
            database: PostgresConfig {
                database_url: "postgresql://user:secret@localhost/db".to_owned(),
                session_database: crate::core::config::SessionDatabase::SameAsDatabaseUrl,
                pgbouncer_transaction_mode: false,
                pool_pre_ping: true,
                worker_pool_pre_ping: false,
                pool_size: 30,
                max_overflow: 30,
                retain_rerun_input_default: false,
                pool_timeout_seconds: 30,
                pool_recycle: crate::manifest::PoolRecycle::after_seconds(1800),
                echo: false,
                tcp_keepalives: Default::default(),
                tcp_user_timeout: Default::default(),
            },
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: 180_000,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        };
        let output = config.format_for_logging();
        assert!(!output.contains("secret"), "password should be masked");
        assert!(
            output.contains("***"),
            "should contain masked password marker"
        );
        assert!(output.contains("queue_mode: DEFAULT"));
    }

    // --- Helper for reducing config boilerplate ---

    fn default_config() -> AppConfig {
        AppConfig {
            database_outage_tolerance: crate::OutageTolerance::none(),
            idempotency_key_horizon: crate::test_support::TEST_KEY_HORIZON,
            payload: crate::core::config::payload::PayloadPolicy::default(),
            queue_mode: QueueMode::Default,
            custom_queues: None,
            database: valid_database(),
            cluster_wide_cap: ClusterCapSetting::NoClusterCap,
            prefetch_buffer: 0,
            claim_lease_ms: None,
            max_claim_renew_age_ms: MAX_CLAIM_RENEW_AGE_MS,
            recovery: RecoveryConfig::default(),
            retention: RetentionConfig::default(),
            resilience: WorkerResilienceConfig::default(),
            worker_profiles: std::collections::BTreeMap::new(),
            schedule: None,
            resend_on_transient_error: false,
            batches_at_once: DEFAULT_BATCHES_AT_ONCE,
            lock_entries_for_other_apps: DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
            app_databases: crate::core::config::app_databases::AppDatabases::none(),
        }
    }

    // --- Claim lease validation (ported from Python test_app_config.py) ---

    #[test]
    fn claim_lease_ms_none_valid_with_no_prefetch() {
        let config = default_config();
        assert!(config.validate().is_empty());
    }

    #[test]
    fn claim_lease_ms_with_no_prefetch_accepted() {
        let mut config = default_config();
        config.claim_lease_ms = Some(60_000);
        assert!(config.validate().is_empty());
    }

    #[test]
    fn claim_lease_ms_zero_raises() {
        let mut config = default_config();
        config.claim_lease_ms = Some(0);
        let errors = config.validate();
        assert!(!errors.is_empty());
        assert!(errors
            .iter()
            .any(|e| e.to_string().contains("claim_lease_ms")));
    }

    #[test]
    fn claim_lease_ms_positive_is_valid() {
        let mut config = default_config();
        config.claim_lease_ms = Some(60_000);
        assert!(config.validate().is_empty());
    }

    // --- Default behavior (ported from Python test_app_config.py) ---

    #[test]
    fn defaults_queue_mode_is_default() {
        let config = default_config();
        assert!(matches!(config.queue_mode, QueueMode::Default));
    }

    #[test]
    fn defaults_cluster_wide_cap_is_none() {
        let config = default_config();
        assert_eq!(config.cluster_wide_cap, ClusterCapSetting::NoClusterCap);
    }

    #[test]
    fn defaults_custom_queues_is_none() {
        let config = default_config();
        assert!(config.custom_queues.is_none());
    }

    #[test]
    fn for_database_url_uses_expected_defaults() {
        let config = AppConfig::from_database_url(
            "postgresql://localhost/test",
            crate::OutageTolerance::none(),
            crate::test_support::TEST_KEY_HORIZON,
        );
        assert!(matches!(config.queue_mode, QueueMode::Default));
        assert!(config.custom_queues.is_none());
        assert_eq!(config.database.database_url, "postgresql://localhost/test");
        assert_eq!(config.prefetch_buffer, 0);
        assert!(config.claim_lease_ms.is_none());
        assert_eq!(config.max_claim_renew_age_ms, MAX_CLAIM_RENEW_AGE_MS);
        assert!(config.schedule.is_none());
        assert!(!config.resend_on_transient_error);
        assert_eq!(config.batches_at_once, DEFAULT_BATCHES_AT_ONCE);
        assert_eq!(
            config.lock_entries_for_other_apps,
            DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS
        );
    }

    #[test]
    fn defaults_prefetch_buffer_is_zero() {
        let config = default_config();
        assert_eq!(config.prefetch_buffer, 0);
    }

    #[test]
    fn defaults_max_claim_renew_age_ms() {
        let config = default_config();
        assert_eq!(config.max_claim_renew_age_ms, MAX_CLAIM_RENEW_AGE_MS);
    }

    // --- Multi-error collection (ported from Python test_app_config.py) ---

    #[test]
    fn multi_error_cluster_cap_and_prefetch() {
        let mut config = default_config();
        config.cluster_wide_cap = ClusterCapSetting::ClusterCap { tasks: 10 };
        config.prefetch_buffer = 5;
        // No claim_lease_ms => prefetch error + cluster_cap+prefetch conflict
        let errors = config.validate();
        assert!(errors.len() >= 2);
    }

    #[test]
    fn single_error_returns_one_error() {
        let mut config = default_config();
        config.claim_lease_ms = Some(0);
        let errors = config.validate();
        assert_eq!(errors.len(), 1);
    }

    // --- Queue mode validation (ported from Python test_app_config.py) ---

    #[test]
    fn custom_mode_with_empty_queues_raises() {
        let mut config = default_config();
        config.queue_mode = QueueMode::Custom;
        config.custom_queues = Some(vec![]);
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| e.to_string().contains("must not be empty")));
    }

    #[test]
    fn custom_mode_with_duplicate_names_raises() {
        let mut config = default_config();
        config.queue_mode = QueueMode::Custom;
        config.custom_queues = Some(vec![
            CustomQueueConfig {
                name: "q1".to_owned(),
                priority: 1,
                max_concurrency: Some(5),
            },
            CustomQueueConfig {
                name: "q1".to_owned(),
                priority: 2,
                max_concurrency: Some(10),
            },
        ]);
        let errors = config.validate();
        assert!(errors.iter().any(|e| e.to_string().contains("duplicate")));
    }

    #[test]
    fn custom_mode_with_valid_queues() {
        let mut config = default_config();
        config.queue_mode = QueueMode::Custom;
        config.custom_queues = Some(vec![
            CustomQueueConfig {
                name: "high".to_owned(),
                priority: 1,
                max_concurrency: Some(5),
            },
            CustomQueueConfig {
                name: "low".to_owned(),
                priority: 50,
                max_concurrency: Some(10),
            },
        ]);
        assert!(config.validate().is_empty());
    }

    // --- Cluster cap boundaries (ported from Python test_app_config.py) ---

    #[test]
    fn cluster_wide_cap_zero_raises() {
        let mut config = default_config();
        config.cluster_wide_cap = ClusterCapSetting::ClusterCap { tasks: 0 };
        let errors = config.validate();
        assert!(errors
            .iter()
            .any(|e| e.to_string().contains("cluster_wide_cap")));
    }

    #[test]
    fn cluster_wide_cap_minimum_valid() {
        let mut config = default_config();
        config.cluster_wide_cap = ClusterCapSetting::ClusterCap { tasks: 1 };
        assert!(config.validate().is_empty());
    }

    #[test]
    fn cluster_wide_cap_with_no_prefetch_valid() {
        let mut config = default_config();
        config.cluster_wide_cap = ClusterCapSetting::ClusterCap { tasks: 10 };
        // prefetch_buffer is 0 (default) — no conflict
        assert!(config.validate().is_empty());
    }

    // --- Format for logging (ported from Python test_app_config.py) ---

    #[test]
    fn format_for_logging_cluster_wide_cap_displayed() {
        let mut config = default_config();
        config.cluster_wide_cap = ClusterCapSetting::ClusterCap { tasks: 50 };
        let output = config.format_for_logging();
        assert!(output.contains("cluster_wide_cap: 50"));
    }

    #[test]
    fn format_for_logging_cluster_wide_cap_omitted_when_none() {
        let config = default_config();
        let output = config.format_for_logging();
        assert!(!output.contains("cluster_wide_cap"));
    }

    /// The JSON form of the cluster cap is tagged by `kind`; a plain number
    /// (the form before the union) is refused.
    #[test]
    fn the_cluster_cap_json_form_is_tagged() {
        let capped: AppConfig = serde_json::from_str(
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "cluster_wide_cap": {"kind": "cluster_cap", "tasks": 20}}"#,
        )
        .expect("a tagged cap parses");
        assert_eq!(
            capped.cluster_wide_cap,
            ClusterCapSetting::ClusterCap { tasks: 20 }
        );
        let uncapped: AppConfig = serde_json::from_str(
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "cluster_wide_cap": {"kind": "no_cluster_cap"}}"#,
        )
        .expect("no cap parses");
        assert_eq!(uncapped.cluster_wide_cap, ClusterCapSetting::NoClusterCap);
        assert!(serde_json::from_str::<AppConfig>(
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "cluster_wide_cap": 20}"#,
        )
        .is_err());
    }

    /// A keepalive value outside its bound is a refusal with
    /// `CONFIG_INVALID_KEEPALIVE`, not a URL refusal.
    #[test]
    fn a_keepalive_value_outside_its_bound_has_the_keepalive_code() {
        let mut config = default_config();
        config.database.tcp_keepalives = super::super::TcpKeepalivesConfig::On {
            idle_seconds: 0,
            interval_seconds: 10,
            probes: 3,
        };
        let errors = config.validate();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(
            errors[0].error_code(),
            Some(crate::core::error::HorsiesErrorCode::ConfigInvalidKeepalive)
        );
        assert!(errors[0]
            .to_string()
            .contains("tcp_keepalives.idle_seconds"));
    }

    #[test]
    fn format_for_logging_claim_lease_displayed() {
        let mut config = default_config();
        config.claim_lease_ms = Some(5000);
        let output = config.format_for_logging();
        assert!(output.contains("claim_lease_ms: 5000ms"));
    }

    #[test]
    fn format_for_logging_claim_lease_omitted_when_none() {
        let config = default_config();
        let output = config.format_for_logging();
        assert!(!output.contains("claim_lease_ms"));
    }

    #[test]
    fn format_for_logging_custom_queues_listed() {
        let mut config = default_config();
        config.queue_mode = QueueMode::Custom;
        config.custom_queues = Some(vec![CustomQueueConfig {
            name: "high".to_owned(),
            priority: 1,
            max_concurrency: Some(5),
        }]);
        let output = config.format_for_logging();
        assert!(output.contains("queue_mode: CUSTOM"));
        assert!(output.contains("high"));
    }

    #[test]
    fn format_for_logging_uncapped_queue_labelled() {
        let mut config = default_config();
        config.queue_mode = QueueMode::Custom;
        config.custom_queues = Some(vec![CustomQueueConfig {
            name: "bulk".to_owned(),
            priority: 1,
            max_concurrency: None,
        }]);
        let output = config.format_for_logging();
        assert!(output.contains("max_concurrency=uncapped"));
        assert!(!output.contains("max_concurrency=None"));
    }

    #[test]
    fn format_for_logging_schedule_displayed() {
        use crate::core::config::schedule::*;
        let mut config = default_config();
        config.schedule = Some(ScheduleConfig {
            enabled: true,
            schedules: vec![TaskSchedule {
                name: "daily-job".to_owned(),
                task_name: "my_task".to_owned(),
                pattern: SchedulePattern::Interval(IntervalSchedule {
                    every: std::time::Duration::from_secs(60),
                }),
                input: None,
                queue: None,
                enabled: true,
                timezone: "UTC".to_owned(),
                catch_up_missed: false,
                max_catch_up_runs: 100,
            }],
            check_interval_seconds: 5,
        });
        let output = config.format_for_logging();
        assert!(output.contains("schedule:"));
        assert!(output.contains("daily-job"));
    }

    #[test]
    fn format_for_logging_schedule_omitted_when_none() {
        let config = default_config();
        let output = config.format_for_logging();
        assert!(!output.contains("schedule:"));
    }

    // --- Routing of the database config refusals ---

    fn database_refusal_of(config: &AppConfig) -> AppConfigError {
        let mut errors = config.validate();
        assert_eq!(errors.len(), 1, "{errors:?}");
        errors.remove(0)
    }

    #[test]
    fn a_url_with_a_wrong_scheme_is_an_invalid_database_url() {
        let mut config = default_config();
        config.database.database_url = "mysql://localhost/db".to_owned();
        assert!(matches!(
            database_refusal_of(&config),
            AppConfigError::DatabaseInvalidUrl(_)
        ));
    }

    #[test]
    fn a_session_url_with_a_wrong_scheme_is_an_invalid_database_url() {
        let mut config = default_config();
        config.database.session_database = crate::core::config::SessionDatabase::Separate {
            url: "mysql://localhost/db".to_owned(),
        };
        assert!(matches!(
            database_refusal_of(&config),
            AppConfigError::DatabaseInvalidUrl(_)
        ));
    }

    #[test]
    fn transaction_pooling_without_a_session_database_is_an_invalid_database_url() {
        let mut config = default_config();
        config.database.pgbouncer_transaction_mode = true;
        assert!(matches!(
            database_refusal_of(&config),
            AppConfigError::DatabaseInvalidUrl(_)
        ));
    }

    #[test]
    fn a_session_url_equal_to_the_pool_url_is_an_invalid_database_url() {
        let mut config = default_config();
        config.database.pgbouncer_transaction_mode = true;
        config.database.session_database = crate::core::config::SessionDatabase::Separate {
            url: config.database.database_url.clone(),
        };
        assert!(matches!(
            database_refusal_of(&config),
            AppConfigError::DatabaseInvalidUrl(_)
        ));
    }

    #[test]
    fn a_socket_value_out_of_bounds_is_an_invalid_keepalive() {
        let mut config = default_config();
        config.database.tcp_user_timeout =
            super::super::TcpUserTimeoutConfig::After { milliseconds: 0 };
        assert!(matches!(
            database_refusal_of(&config),
            AppConfigError::InvalidKeepalive(_)
        ));
    }

    // --- Refusals ported from Python test_app_config.py ---

    /// Python `test_app_config.py` (match `max_claim_renew_age_ms must be
    /// positive`): 0 would renew no claim, so it is refused.
    #[test]
    fn max_claim_renew_age_ms_zero_is_refused() {
        let mut config = default_config();
        config.max_claim_renew_age_ms = 0;
        let errors = config.validate();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(matches!(errors[0], AppConfigError::InvalidPrefetch(_)));
        assert!(errors[0]
            .to_string()
            .contains("max_claim_renew_age_ms must be positive"));
        assert_eq!(
            errors[0].error_code(),
            Some(crate::core::error::HorsiesErrorCode::ConfigInvalidPrefetch),
        );
    }

    /// Every config refusal carries Python's catalog code.
    #[test]
    fn every_refusal_carries_its_catalog_code() {
        use crate::core::error::HorsiesErrorCode;
        let cases = [
            (
                AppConfigError::InvalidQueueMode(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidQueueMode),
            ),
            (
                AppConfigError::InvalidClusterCap(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidClusterCap),
            ),
            (
                AppConfigError::InvalidPrefetch(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidPrefetch),
            ),
            (
                AppConfigError::DatabaseInvalidUrl(String::new()),
                Some(HorsiesErrorCode::DatabaseInvalidUrl),
            ),
            (
                AppConfigError::InvalidRecovery(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidRecovery),
            ),
            (
                AppConfigError::InvalidRetention(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidRetention),
            ),
            (
                AppConfigError::InvalidResilience(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidResilience),
            ),
            (
                AppConfigError::InvalidSchedule(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidSchedule),
            ),
            (
                AppConfigError::InvalidPayload(String::new()),
                Some(HorsiesErrorCode::ConfigInvalidPayload),
            ),
        ];
        for (error, code) in cases {
            assert_eq!(error.error_code(), code, "{error:?}");
            assert_eq!(error.to_horsies_error().code, code, "{error:?}");
        }

        let mut config = default_config();
        config.cluster_wide_cap = ClusterCapSetting::ClusterCap { tasks: 0 };
        config.resilience.database_retry_initial_ms = 1;
        let codes: Vec<_> = config
            .validate()
            .iter()
            .map(AppConfigError::error_code)
            .collect();
        assert!(
            codes.contains(&Some(HorsiesErrorCode::ConfigInvalidClusterCap)),
            "{codes:?}"
        );
        assert!(
            codes.contains(&Some(HorsiesErrorCode::ConfigInvalidResilience)),
            "{codes:?}"
        );
    }

    /// Python validates `ScheduleConfig` when `AppConfig` is built
    /// (`core/models/app.py:60-62`): a bad schedule refuses the app config,
    /// and every schedule error is reported.
    #[test]
    fn schedule_section_is_checked_with_the_app_config() {
        use crate::core::config::schedule::*;
        let schedule = |name: &str| {
            TaskSchedule::new(
                name,
                "my_task",
                SchedulePattern::Interval(IntervalSchedule {
                    every: std::time::Duration::from_secs(60),
                }),
            )
        };
        let mut config = default_config();
        config.schedule = Some(ScheduleConfig::new(vec![
            schedule("bad_tz").timezone("Not/A_Timezone"),
            schedule("no_catch_up").max_catch_up_runs(0),
        ]));
        let errors = config.validate();
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert!(errors
            .iter()
            .all(|error| matches!(error, AppConfigError::InvalidSchedule(_))));
        assert!(errors[0].to_string().contains("invalid timezone"));
        assert!(errors[1].to_string().contains("max_catch_up_runs"));

        config.schedule = Some(ScheduleConfig::new(vec![schedule("good")]));
        assert!(config.validate().is_empty());
    }

    /// Python `test_config_models_forbid_extra.py`: an unknown key in the app
    /// config or in a nested config is refused, not dropped.
    #[test]
    fn unknown_keys_are_refused_at_every_level() {
        let accepted = r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"}}"#;
        let config: AppConfig = serde_json::from_str(accepted).expect("known keys only");
        assert!(config.validate().is_empty());

        let refused = [
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"}, "prefetch": 1}"#,
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db", "pool": 1}}"#,
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "queue_mode": "custom", "custom_queues": [{"name": "a", "prio": 1}]}"#,
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "payload": {"reject": 10}}"#,
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "resilience": {"db_retry_initial": 500}}"#,
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "recovery": {"check_interval": 500}}"#,
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"},
                "schedule": {"schedules": [], "interval": 1}}"#,
        ];
        for json in refused {
            let error = serde_json::from_str::<AppConfig>(json)
                .expect_err("an unknown key must be refused");
            assert!(
                error.to_string().contains("unknown field"),
                "{json}: {error}"
            );
        }
    }

    /// One TOML document per config level that `AppConfig` reaches, with its
    /// row key. The line `EXTRA` sits in the table of that level; the key
    /// goes there. The names are Python's models; the socket settings and
    /// `pool_recycle` of `database` are Rust forms of Python's flat
    /// `PostgresConfig` fields, with a row per variant. A new nested config
    /// type needs a row.
    const CONFIG_LEVELS: [(&str, &str); 37] = [
        (
            "extra_app_config",
            "EXTRA
idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
",
        ),
        (
            "extra_postgres_config",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
EXTRA
",
        ),
        (
            "extra_pool_recycle",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[database.pool_recycle]
kind = \"AFTER_SECONDS\"
seconds = 1800
EXTRA
",
        ),
        (
            "extra_tcp_keepalives",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[database.tcp_keepalives]
kind = \"ON\"
idle_seconds = 30
interval_seconds = 10
probes = 3
EXTRA
",
        ),
        (
            "extra_tcp_user_timeout",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[database.tcp_user_timeout]
kind = \"AFTER\"
milliseconds = 30000
EXTRA
",
        ),
        (
            "extra_pool_recycle_never",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[database.pool_recycle]
kind = \"NEVER\"
EXTRA
",
        ),
        (
            "extra_tcp_keepalives_off",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[database.tcp_keepalives]
kind = \"OFF\"
EXTRA
",
        ),
        (
            "extra_tcp_user_timeout_system_default",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[database.tcp_user_timeout]
kind = \"SYSTEM_DEFAULT\"
EXTRA
",
        ),
        (
            "extra_custom_queue_config",
            "queue_mode = \"custom\"
idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[[custom_queues]]
name = \"a\"
EXTRA
",
        ),
        (
            "extra_payload_policy",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[payload]
EXTRA
",
        ),
        (
            "extra_recovery_config",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[recovery]
EXTRA
",
        ),
        (
            "extra_retention_config",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[retention]
EXTRA
",
        ),
        (
            "extra_worker_resilience_config",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[resilience]
EXTRA
",
        ),
        (
            "extra_worker_profile",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default]
EXTRA
",
        ),
        (
            "extra_isolated_children",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
EXTRA
",
        ),
        (
            "extra_no_isolated_children",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"no_isolated_children\"
EXTRA
",
        ),
        (
            "extra_isolated_recycle",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
[worker_profiles.default.isolated.recycle]
EXTRA
",
        ),
        (
            "extra_task_limit",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
[worker_profiles.default.isolated.recycle.after]
kind = \"task_limit\"
tasks = 10
EXTRA
",
        ),
        (
            "extra_no_task_limit",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
[worker_profiles.default.isolated.recycle.after]
kind = \"no_task_limit\"
EXTRA
",
        ),
        (
            "extra_memory_limit",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
[worker_profiles.default.isolated.recycle.above]
kind = \"memory_limit\"
mb = 512
EXTRA
",
        ),
        (
            "extra_no_memory_limit",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
[worker_profiles.default.isolated.recycle.above]
kind = \"no_memory_limit\"
EXTRA
",
        ),
        (
            "extra_isolated_pool",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
[worker_profiles.default.isolated.pool]
EXTRA
",
        ),
        (
            "extra_pool_size",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.isolated]
kind = \"isolated_children\"
count = 1
[worker_profiles.default.isolated.task_send_pool]
kind = \"pool_size\"
connections = 2
EXTRA
",
        ),
        (
            "extra_shared_async_children",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"shared_async_children\"
count = 1
seats = 2
EXTRA
",
        ),
        (
            "extra_no_shared_async_children",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"no_shared_async_children\"
EXTRA
",
        ),
        (
            "extra_shared_recycle",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"shared_async_children\"
count = 1
seats = 2
[worker_profiles.default.shared_async.recycle]
EXTRA
",
        ),
        (
            "extra_shared_pool",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"shared_async_children\"
count = 1
seats = 2
[worker_profiles.default.shared_async.pool]
EXTRA
",
        ),
        (
            "extra_pool_size_setting",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"shared_async_children\"
count = 1
seats = 2
[worker_profiles.default.shared_async.pool.max_size]
kind = \"pool_size\"
connections = 2
EXTRA
",
        ),
        (
            "extra_pool_size_from_seats",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"shared_async_children\"
count = 1
seats = 2
[worker_profiles.default.shared_async.pool.max_size]
kind = \"pool_size_from_seats\"
EXTRA
",
        ),
        (
            "extra_executor_threads",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"shared_async_children\"
count = 1
seats = 2
[worker_profiles.default.shared_async.executor]
kind = \"executor_threads\"
threads = 2
EXTRA
",
        ),
        (
            "extra_executor_threads_from_seats",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_async]
kind = \"shared_async_children\"
count = 1
seats = 2
[worker_profiles.default.shared_async.executor]
kind = \"executor_threads_from_seats\"
EXTRA
",
        ),
        (
            "extra_shared_thread_children",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_thread]
kind = \"shared_thread_children\"
count = 1
seats = 2
EXTRA
",
        ),
        (
            "extra_no_shared_thread_children",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.shared_thread]
kind = \"no_shared_thread_children\"
EXTRA
",
        ),
        (
            "extra_parent_pool",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.pool]
EXTRA
",
        ),
        (
            "extra_claim_limits",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[worker_profiles.default.claim]
EXTRA
",
        ),
        (
            "extra_schedule_config",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[schedule]
EXTRA
",
        ),
        (
            "extra_task_schedule",
            "idempotency_key_horizon_micros = 86400000000
[database_outage_tolerance]
kind = 'none'

[database]
database_url = \"postgresql://localhost/db\"
[[schedule.schedules]]
name = \"a\"
task_name = \"t\"
pattern = { kind = \"interval\", every = \"PT5S\" }
EXTRA
",
        ),
    ];

    /// Python `test_config_models_forbid_extra.py::test_every_reachable_config_model_forbids_extra`,
    /// read from TOML as `horsies web <CONFIG>` reads the config: each config
    /// level that `AppConfig` reaches ([`CONFIG_LEVELS`]) refuses one unknown
    /// key, and the error names the key. The document without the key loads.
    /// The variants of the tagged schedule enums are in
    /// `schedule::tests::every_variant_of_the_tagged_schedule_enums_refuses_an_unknown_member`.
    #[test]
    fn an_unknown_toml_key_is_refused_by_name_at_every_config_level() {
        for (key, document) in CONFIG_LEVELS {
            let accepted = document.replace("EXTRA\n", "");
            let _config: AppConfig = toml::from_str(&accepted).unwrap_or_else(|error| {
                panic!("{key}: the document without the key must load: {error}")
            });
            let refused = document.replace("EXTRA\n", &format!("{key} = 1\n"));
            let error =
                toml::from_str::<AppConfig>(&refused).expect_err("an unknown key must be refused");
            let unknown_field = format!("unknown field `{key}`");
            assert!(error.to_string().contains(&unknown_field), "{key}: {error}");
        }
    }

    fn with_profiles(document: &str) -> AppConfig {
        serde_json::from_str(&format!(
            r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": 86400000000, "database": {{"database_url": "postgresql://localhost/db"}},
                "worker_profiles": {document}}}"#
        ))
        .expect("the worker profiles parse")
    }

    /// Python `test_worker_profile.py::TestAppConfigProfileChecks::test_no_profiles_is_valid`
    /// and `::test_valid_profiles_are_kept`: an app that runs no worker
    /// defines none, and valid profiles are kept by name.
    #[test]
    fn worker_profiles_default_to_none_and_are_kept_by_name() {
        let config: AppConfig =
            serde_json::from_str(r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgresql://localhost/db"}}"#)
                .expect("known keys only");
        assert!(config.worker_profiles.is_empty());
        assert!(AppConfig::from_database_url(
            "postgresql://localhost/db",
            crate::OutageTolerance::none(),
            crate::test_support::TEST_KEY_HORIZON,
        )
        .worker_profiles
        .is_empty());

        let config = with_profiles(
            r#"{"default": {"isolated": {"kind": "isolated_children", "count": 4}},
                "io": {"shared_async": {"kind": "shared_async_children", "count": 1, "seats": 4}}}"#,
        );
        assert!(config.validate().is_empty());
        let names: Vec<&str> = config.worker_profiles.keys().map(String::as_str).collect();
        assert_eq!(names, ["default", "io"]);
    }

    /// Python `AppConfig.validate_queue_configuration`: every worker profile
    /// is checked with the app config, and a refusal keeps
    /// `CONFIG_INVALID_WORKER_PROFILE`, its notes and its help.
    #[test]
    fn worker_profiles_are_checked_with_the_app_config() {
        let config = with_profiles(r#"{"empty": {}}"#);

        let errors = config.validate();

        assert_eq!(errors.len(), 1);
        assert_eq!(
            errors[0].to_string(),
            "worker_profiles['empty']: the profile starts no children",
        );
        assert_eq!(
            errors[0].error_code(),
            Some(crate::core::error::HorsiesErrorCode::ConfigInvalidWorkerProfile),
        );
        let refusal = errors[0].to_horsies_error();
        assert_eq!(
            refusal.code,
            Some(crate::core::error::HorsiesErrorCode::ConfigInvalidWorkerProfile),
        );
        assert_eq!(
            refusal.notes,
            ["a worker needs at least one child to run a task"],
        );
        assert!(refusal
            .help_text
            .as_deref()
            .is_some_and(|help| help.contains("isolated=IsolatedChildren(count=4)")));
        assert_eq!(
            crate::core::error::HorsiesErrorCode::ConfigInvalidWorkerProfile.to_string(),
            "HRS-218"
        );
    }

    /// Python `test_worker_profile.py::TestAppConfigProfileChecks::test_capacity_includes_the_prefetch_buffer`
    /// and `::test_capacity_with_prefetch_buffer_is_still_a_bound`: the claim
    /// check uses the app's `prefetch_buffer`.
    #[test]
    fn the_claim_check_of_a_profile_counts_the_prefetch_buffer() {
        let soft = |tasks: u32| {
            let mut config = with_profiles(&format!(
                r#"{{"soft": {{"isolated": {{"kind": "isolated_children", "count": 2}},
                    "claim": {{"claimed_per_worker": {{"kind": "task_limit", "tasks": {tasks}}}}}}}}}"#
            ));
            config.prefetch_buffer = 3;
            config.claim_lease_ms = Some(60_000);
            config
        };

        assert!(soft(5).validate().is_empty());
        let errors = soft(6).validate();
        assert_eq!(errors.len(), 1);
        assert!(
            errors[0].to_string().contains("capacity of the worker (5)"),
            "{}",
            errors[0],
        );
    }

    /// The JSON text of a config (the form that the TypeScript client sends)
    /// with a count and a seat count outside their bounds parses; validation
    /// refuses both values, each with its field path, in one list.
    #[test]
    fn a_profile_value_outside_its_bound_in_the_json_text_is_refused_with_its_path() {
        let config = with_profiles(
            r#"{"web": {"isolated": {"kind": "isolated_children", "count": 0},
                "shared_async": {"kind": "shared_async_children", "count": 1, "seats": 1001}}}"#,
        );

        let errors = config.validate();

        let messages: Vec<String> = errors.iter().map(ToString::to_string).collect();
        assert_eq!(
            messages,
            [
                "worker_profiles['web'].isolated.count: 0 is outside the bounds 1 to 1024",
                "worker_profiles['web'].shared_async.seats: 1001 is outside the bounds 1 to 1000",
            ],
        );
        assert!(errors.iter().all(|error| error.error_code()
            == Some(crate::core::error::HorsiesErrorCode::ConfigInvalidWorkerProfile)));
    }

    /// Python `test_worker_profile.py::TestAppConfigProfileChecks::test_log_config_lists_each_profile`.
    #[test]
    fn format_for_logging_lists_each_profile() {
        let config = with_profiles(
            r#"{"default": {"isolated": {"kind": "isolated_children", "count": 2}}}"#,
        );
        let profile = config.worker_profiles["default"]
            .checked("default")
            .expect("every value is inside its bound");

        let formatted = config.format_for_logging();

        assert!(formatted.contains("  worker_profiles:"), "{formatted}");
        assert!(
            formatted.contains(&format!(
                "    default: {}",
                crate::core::config::worker_profile::describe_worker_profile(&profile)
            )),
            "{formatted}",
        );
        let without = AppConfig::from_database_url(
            "postgresql://localhost/db",
            crate::OutageTolerance::none(),
            crate::test_support::TEST_KEY_HORIZON,
        )
        .format_for_logging();
        assert!(!without.contains("worker_profiles"), "{without}");
    }

    /// The refusal of `config` as a client folds `AppConfig::validate` into
    /// one error: each refusal through `to_horsies_error`, collected by a
    /// `ValidationReport`.
    fn config_refusal(config: &AppConfig) -> HorsiesError {
        let mut report = crate::core::error::ValidationReport::new("config");
        for refusal in config.validate() {
            report.add(refusal.to_horsies_error());
        }
        report.into_result().expect_err("the config is refused")
    }

    /// One retention refusal keeps `HRS-216`; two are collected into one
    /// error that keeps `HRS-216`, with a note each.
    #[test]
    fn retention_refusals_keep_hrs_216_for_single_and_collected_errors() {
        use crate::core::error::HorsiesErrorCode;

        let mut single = default_config();
        single.retention.worker_snapshot_days = 0;
        let error = config_refusal(&single);
        assert_eq!(error.code, Some(HorsiesErrorCode::ConfigInvalidRetention));

        let mut collected = default_config();
        collected.retention.worker_snapshot_days = 0;
        collected.retention.incident_record_days = 0;
        let error = config_refusal(&collected);
        assert_eq!(error.code, Some(HorsiesErrorCode::ConfigInvalidRetention));
        assert_eq!(error.notes.len(), 2);
    }

    fn profile_with_budget() -> WorkerProfile {
        WorkerProfile {
            isolated: crate::core::config::worker_profile::input::IsolatedChildren::new(1).into(),
            held_results_budget: Some(crate::ByteSize::from_mebibytes(64)),
            ..WorkerProfile::default()
        }
    }

    /// A profile budget with `OutageTolerance::None` is refused, in profile
    /// name order, with the code of the refusal; the same profile is valid
    /// with `Tolerate`.
    #[test]
    fn a_profile_budget_without_a_tolerance_is_refused_with_its_code() {
        use crate::core::error::HorsiesErrorCode;

        let mut config = default_config();
        config
            .worker_profiles
            .insert("web".to_owned(), profile_with_budget());
        config
            .worker_profiles
            .insert("batch".to_owned(), profile_with_budget());
        config.worker_profiles.insert(
            "plain".to_owned(),
            WorkerProfile {
                held_results_budget: None,
                ..profile_with_budget()
            },
        );

        let refusals: Vec<_> = config
            .validate()
            .into_iter()
            .filter_map(|error| match error {
                AppConfigError::InvalidOutageTolerance(
                    RecoveryConfigError::HeldResultsBudgetWithoutTolerance { profile },
                ) => Some(profile),
                _ => None,
            })
            .collect();
        assert_eq!(refusals, ["batch", "web"]);
        let error = config_refusal(&config);
        assert_eq!(
            error.code,
            Some(HorsiesErrorCode::HeldResultsBudgetWithoutTolerance)
        );

        config.database_outage_tolerance = crate::OutageTolerance::tolerate(
            std::time::Duration::from_secs(60),
            crate::ByteSize::from_mebibytes(256),
        )
        .expect("60 s and 256 MiB are inside their bounds");
        assert!(config.validate().is_empty(), "{:?}", config.validate());
    }

    /// A profile budget outside its bound is refused with its path and the
    /// code of the outage tolerance bound, in the shape errors of the profile.
    #[test]
    fn a_profile_budget_outside_its_bound_is_refused_with_its_path() {
        use crate::core::error::HorsiesErrorCode;

        for size in [
            crate::ByteSize::from_bytes(0),
            crate::ByteSize::from_bytes(
                crate::core::config::outage_tolerance::HELD_RESULTS_BUDGET_MAX_BYTES + 1,
            ),
        ] {
            let mut config = default_config();
            config.database_outage_tolerance = crate::OutageTolerance::tolerate(
                std::time::Duration::from_secs(60),
                crate::ByteSize::from_mebibytes(256),
            )
            .expect("60 s and 256 MiB are inside their bounds");
            config.worker_profiles.insert(
                "web".to_owned(),
                WorkerProfile {
                    held_results_budget: Some(size),
                    ..profile_with_budget()
                },
            );

            let refusals = config.validate();

            assert_eq!(refusals.len(), 1, "{refusals:?}");
            let error = refusals[0].to_horsies_error();
            assert_eq!(error.code, Some(HorsiesErrorCode::OutageToleranceInvalid));
            assert!(
                error
                    .message
                    .starts_with("worker_profiles['web'].held_results_budget"),
                "{}",
                error.message
            );
        }
    }

    /// The JSON config requires the outage tolerance: a document without it
    /// is refused by name.
    #[test]
    fn the_json_config_requires_the_outage_tolerance() {
        let error = serde_json::from_str::<AppConfig>(
            r#"{"database": {"database_url": "postgresql://localhost/db"}}"#,
        )
        .expect_err("the outage tolerance has no default");
        assert!(
            error.to_string().contains("database_outage_tolerance"),
            "{error}"
        );
    }

    /// The JSON config requires the key horizon, refuses one outside its
    /// bound, and reads the microseconds through the constructor.
    #[test]
    fn the_json_config_requires_a_bounded_key_horizon() {
        let missing = serde_json::from_str::<AppConfig>(
            r#"{"database_outage_tolerance": {"kind": "none"}, "database": {"database_url": "postgresql://localhost/db"}}"#,
        )
        .expect_err("the key horizon has no default");
        assert!(
            missing
                .to_string()
                .contains("idempotency_key_horizon_micros"),
            "{missing}"
        );
        let above_max = (crate::KEY_HORIZON_MAX_MICROS + 1).to_string();
        for refused in ["0", above_max.as_str()] {
            let text = format!(
                r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": {refused}, "database": {{"database_url": "postgresql://localhost/db"}}}}"#
            );
            let error = serde_json::from_str::<AppConfig>(&text)
                .expect_err("a horizon outside its bound is refused");
            assert!(
                error.to_string().contains("KEY_HORIZON_INVALID"),
                "{refused}: {error}"
            );
        }
        let accepted: AppConfig = serde_json::from_str(
            r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 2000000, "database": {"database_url": "postgresql://localhost/db"}}"#,
        )
        .expect("two seconds is a key horizon");
        assert_eq!(
            accepted.idempotency_key_horizon,
            KeyHorizon::from_seconds(2).expect("two seconds is a key horizon")
        );
        assert!(accepted
            .format_for_logging()
            .contains("idempotency_key_horizon: 2 s"));
    }

    /// The log lines state the declared tolerance for each variant.
    #[test]
    fn the_log_lines_state_the_outage_tolerance() {
        let none = default_config().format_for_logging();
        assert!(none.contains("database_outage_tolerance: none"), "{none}");
        let mut tolerate = default_config();
        tolerate.database_outage_tolerance = crate::OutageTolerance::tolerate(
            std::time::Duration::from_secs(60),
            crate::ByteSize::from_mebibytes(256),
        )
        .expect("60 s and 256 MiB are inside their bounds");
        let text = tolerate.format_for_logging();
        assert!(
            text.contains(
                "database_outage_tolerance: tolerate (duration=60000ms, \
                 held_results_budget=268435456 bytes)"
            ),
            "{text}"
        );
    }
    /// The JSON config reads the app databases as the manifest map, and an
    /// app that names none declares none.
    #[test]
    fn the_json_config_reads_the_app_databases_and_defaults_to_none() {
        let base = r#""database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 1000000, "database": {"database_url": "postgresql://localhost/db"}"#;
        let without = serde_json::from_str::<AppConfig>(&format!("{{{base}}}"))
            .expect("the app databases have a default");
        assert_eq!(without.app_databases, AppDatabases::none());
        let declared = serde_json::from_str::<AppConfig>(&format!(
            r#"{{{base}, "app_databases": {{"core": {{"kind": "SAME_AS_HORSIES_DATABASE"}}}}}}"#
        ))
        .expect("a declared set reads");
        assert_eq!(
            declared
                .app_databases
                .declared("core")
                .expect("core is declared")
                .name()
                .as_str(),
            "core"
        );
        let refused = serde_json::from_str::<AppConfig>(&format!(
            r#"{{{base}, "app_databases": {{"Core": {{"kind": "SAME_AS_HORSIES_DATABASE"}}}}}}"#
        ));
        assert!(refused.is_err(), "a name outside the rule is refused");
    }

    #[test]
    fn batches_at_once_bounds_and_defaults() {
        let mut config = default_config();
        assert_eq!(config.batches_at_once, DEFAULT_BATCHES_AT_ONCE);
        assert_eq!(
            config.lock_entries_for_other_apps,
            DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS
        );

        config.batches_at_once = 0;
        assert!(config.validate().is_empty());
        config.batches_at_once = BATCHES_AT_ONCE_MAXIMUM;
        assert!(config.validate().is_empty());

        config.batches_at_once = BATCHES_AT_ONCE_MAXIMUM + 1;
        let errors = config.validate();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].to_string().contains("batches_at_once"));
    }

    #[test]
    fn cluster_cap_with_prefetch_emits_named_refusal() {
        let mut config = default_config();
        config.cluster_wide_cap = ClusterCapSetting::ClusterCap { tasks: 10 };
        config.prefetch_buffer = 2;
        config.claim_lease_ms = Some(60_000);
        let errors = config.validate();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].to_string().contains("CLUSTER_CAP_WITH_PREFETCH"));
        assert_eq!(
            errors[0].error_code(),
            Some(crate::core::error::HorsiesErrorCode::ConfigInvalidClusterCap)
        );
    }

    #[test]
    fn outage_tolerance_validated_against_self_stop_after_ms() {
        use crate::core::error::HorsiesErrorCode;

        let mut config = default_config();
        config.recovery.self_stop_after_ms = 60_000;
        config.database_outage_tolerance = crate::OutageTolerance::tolerate(
            Duration::from_millis(60_000),
            crate::ByteSize::from_mebibytes(64),
        )
        .expect("60s is within global max");
        assert!(config.validate().is_empty());

        config.database_outage_tolerance = crate::OutageTolerance::tolerate(
            Duration::from_millis(60_001),
            crate::ByteSize::from_mebibytes(64),
        )
        .expect("60.001s is within global max");
        let errors = config.validate();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(
            errors[0].error_code(),
            Some(HorsiesErrorCode::OutageToleranceAboveMaximum)
        );
    }

    #[test]
    fn shared_database_step_connections_validated_against_database_pool_size() {
        let mut config = with_profiles(
            r#"{"io": {"shared_async": {"kind": "shared_async_children", "count": 1, "seats": 4,
                "database_step_connections": 5}}}"#,
        );
        config.database.pool_size = 5;
        assert!(config.validate().is_empty(), "{:?}", config.validate());

        config.database.pool_size = 4;
        let errors = config.validate();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0]
            .to_string()
            .contains("shared_async.database_step_connections"));
    }
}
