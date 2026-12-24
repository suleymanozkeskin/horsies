//! The sections of a worker manifest that the app config gives: every
//! profile, the queue and claim settings, and the recovery, retention and
//! payload sections ([`config_sections`]). Each client builds
//! them here from the core's [`AppConfig`]. The database and send sections,
//! the profile request, the tasks, the handlers, the span switch, the
//! metrics endpoint and the child launch stay with each client.
//!
//! A few config values have a tighter bound in the manifest (a count that
//! the claim function takes as a Postgres `integer`, a length with a shorter
//! range than the config holds). Such a value is refused with its field
//! ([`ConfigField`]) and the bound of its manifest field, never the value
//! ([`ManifestBoundRefused`]). Each client renders the field in the path
//! form of its own config.

use std::collections::BTreeMap;

use crate::core::config::bounded::{BoundedU32, BoundedU64};
use crate::core::config::worker_profile::{
    checked_worker_profiles, input, ChildPreload, DrainTimeout, ExecutorThreadsSetting,
    IsolatedSetting, MemoryLimitSetting, PoolSizeSetting, SharedAsyncSetting, SharedPool,
    SharedRecycle, SharedThreadSetting, TaskLimitSetting, WorkerProfile,
};
use crate::core::config::{
    AppConfig, ClusterCapSetting, CustomQueueConfig, PayloadPolicy, QueueMode, RecoveryConfig,
    RetentionConfig,
};
use crate::core::history::periods::RetentionDays;
use crate::worker_manifest as wire;

/// Nanoseconds in a microsecond.
const NANOS_PER_MICRO: u128 = 1_000;

/// The smallest payload threshold, in bytes ([`wire::PayloadBytes`]).
const MIN_PAYLOAD_BYTES: u64 = 1;

/// The sections of a worker manifest that the app config gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSections {
    /// Every profile of the config, by name.
    pub profiles: BTreeMap<String, wire::WorkerProfileManifest>,
    pub claim: wire::WorkerClaimManifest,
    pub recovery: wire::RecoveryManifest,
    pub retention: wire::RetentionManifest,
    pub payload: wire::PayloadManifest,
}

/// A config value that its worker manifest field refuses: outside the
/// field's bound, or missing where the field has no built-in value.
///
/// - `field`: the config field of the value. The value is not kept.
/// - `min`, `max`: the bound of the manifest field; both are inside it.
/// - `refused`: why the value is refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestBoundRefused {
    pub field: ConfigField,
    pub min: u64,
    pub max: u64,
    pub refused: RefusedValue,
}

/// Why a config value is refused by its worker manifest field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusedValue {
    /// The value is outside the bound of the field.
    OutsideBound,
    /// The field is required and has no built-in value; the config gives
    /// none.
    Missing,
}

/// A field of the app config whose value has a tighter bound in the worker
/// manifest. [`ConfigField::segments`] gives its path in the core's config
/// text; a client renders it in the path form of its own config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigField {
    PrefetchBuffer,
    ClaimLeaseMicros,
    MaxClaimRenewAgeMicros,
    ClusterWideCap,
    /// A field of the custom queue at `position` of `custom_queues`, from 0.
    CustomQueue {
        position: usize,
        field: CustomQueueField,
    },
    Recovery(RecoveryField),
    Retention(RetentionField),
    Payload(PayloadField),
    /// A value of the worker profile `name`. `field` is the path of the
    /// value inside the profile, with `.` between the members
    /// (`isolated.count`, `claim.per_queue_per_pass.tasks`,
    /// `drain_timeout`).
    WorkerProfile {
        name: String,
        field: String,
    },
}

/// A field of one custom queue (`CustomQueueConfig`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CustomQueueField {
    Priority,
    MaxConcurrency,
}

/// A field of the recovery section (`RecoveryConfig`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryField {
    BeatIntervalMicros,
    SelfStopAfterMicros,
    LivenessMarginMicros,
    ClaimLeaseMicros,
    ShutdownWaitLimitMicros,
    WakeUpCrashLimit,
    WakeUpTimeLimitMicros,
    WakeUpTimeSliceMicros,
    WakeUpLingerMicros,
    CheckIntervalMicros,
    WorkerStateSnapshotIntervalMicros,
}

/// A field of the retention section (`RetentionConfig`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionField {
    WorkerSnapshotDays,
    IncidentRecordDays,
    RequestRecordDays,
    /// The period at `position` of `retention_periods`, from 0.
    RetentionPeriod {
        position: usize,
    },
    /// The period of the queue `queue` in `queue_retention`.
    QueueRetention {
        queue: String,
    },
    PartitionMaintenanceIntervalSeconds,
    RetentionSweepIntervalSeconds,
    RetentionDeleteBatchSize,
}

/// A field of the payload section (`PayloadPolicy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadField {
    WarnBytes,
    RejectBytes,
}

/// One step of the path of a [`ConfigField`] in the core's config text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldSegment<'a> {
    /// A member of an object, by its name in the config text.
    Member(&'static str),
    /// An item of a list, by its position from 0.
    Position(usize),
    /// An entry of a map, by its key.
    Key(&'a str),
}

impl ConfigField {
    /// The path of the field in the core's config text, from the top
    /// object: for the priority of the first custom queue,
    /// `[Member("custom_queues"), Position(0), Member("priority")]`. Pure.
    pub fn segments(&self) -> Vec<FieldSegment<'_>> {
        match self {
            Self::PrefetchBuffer => vec![FieldSegment::Member("prefetch_buffer")],
            Self::ClaimLeaseMicros => vec![FieldSegment::Member("claim_lease_micros")],
            Self::MaxClaimRenewAgeMicros => {
                vec![FieldSegment::Member("max_claim_renew_age_micros")]
            }
            Self::ClusterWideCap => vec![FieldSegment::Member("cluster_wide_cap")],
            Self::CustomQueue { position, field } => vec![
                FieldSegment::Member("custom_queues"),
                FieldSegment::Position(*position),
                FieldSegment::Member(field.config_name()),
            ],
            Self::Recovery(field) => vec![
                FieldSegment::Member("recovery"),
                FieldSegment::Member(field.config_name()),
            ],
            Self::Retention(field) => field.segments(),
            Self::Payload(field) => vec![
                FieldSegment::Member("payload"),
                FieldSegment::Member(field.config_name()),
            ],
            Self::WorkerProfile { name, field } => {
                let mut path = vec![
                    FieldSegment::Member("worker_profiles"),
                    FieldSegment::Key(name.as_str()),
                ];
                path.extend(field.split('.').map(FieldSegment::Key));
                path
            }
        }
    }
}

impl CustomQueueField {
    const fn config_name(self) -> &'static str {
        match self {
            Self::Priority => "priority",
            Self::MaxConcurrency => "max_concurrency",
        }
    }
}

impl RecoveryField {
    const fn config_name(self) -> &'static str {
        match self {
            Self::BeatIntervalMicros => "beat_interval_micros",
            Self::SelfStopAfterMicros => "self_stop_after_micros",
            Self::LivenessMarginMicros => "liveness_margin_micros",
            Self::ClaimLeaseMicros => "claim_lease_micros",
            Self::ShutdownWaitLimitMicros => "shutdown_wait_limit_micros",
            Self::WakeUpCrashLimit => "wake_up_crash_limit",
            Self::WakeUpTimeLimitMicros => "wake_up_time_limit_micros",
            Self::WakeUpTimeSliceMicros => "wake_up_time_slice_micros",
            Self::WakeUpLingerMicros => "wake_up_linger_micros",
            Self::CheckIntervalMicros => "check_interval_micros",
            Self::WorkerStateSnapshotIntervalMicros => "worker_state_snapshot_interval_micros",
        }
    }
}

impl RetentionField {
    /// The path from the top object, through `retention`.
    fn segments(&self) -> Vec<FieldSegment<'_>> {
        let section = FieldSegment::Member("retention");
        let member = |name| vec![section, FieldSegment::Member(name)];
        match self {
            Self::WorkerSnapshotDays => member("worker_snapshot_days"),
            Self::IncidentRecordDays => member("incident_record_days"),
            Self::RequestRecordDays => member("request_record_days"),
            Self::RetentionPeriod { position } => vec![
                section,
                FieldSegment::Member("retention_periods"),
                FieldSegment::Position(*position),
            ],
            Self::QueueRetention { queue } => vec![
                section,
                FieldSegment::Member("queue_retention"),
                FieldSegment::Key(queue.as_str()),
            ],
            Self::PartitionMaintenanceIntervalSeconds => {
                member("partition_maintenance_interval_seconds")
            }
            Self::RetentionSweepIntervalSeconds => member("retention_sweep_interval_seconds"),
            Self::RetentionDeleteBatchSize => member("retention_delete_batch_size"),
        }
    }
}

impl PayloadField {
    const fn config_name(self) -> &'static str {
        match self {
            Self::WarnBytes => "warn_bytes",
            Self::RejectBytes => "reject_bytes",
        }
    }
}

/// The config sections of `config`. Pure: no I/O.
///
/// - Every profile of the config goes in, in its checked form
///   ([`checked_worker_profiles`]), whose bounds are the bounds of the
///   manifest fields: the worker checks the profile set and picks the
///   profile that the start asks for. A profile value outside its bound
///   is refused with [`ConfigField::WorkerProfile`].
/// - For the other sections, the builder does not depend on
///   `AppConfig::validate`: it checks each manifest bound itself.
///
/// Errors: [`ManifestBoundRefused`] for the first value outside its
/// manifest bound, in this order: the claim values (`prefetch_buffer`,
/// `claim_lease_micros`, `max_claim_renew_age_micros`, `cluster_wide_cap`, each
/// custom queue in config order), then the recovery, retention (each mapped
/// queue in name order) and payload sections, then the profiles (in name
/// order, then in field order).
pub fn config_sections(config: &AppConfig) -> Result<ConfigSections, ManifestBoundRefused> {
    let claim = claim_manifest(config)?;
    let recovery = recovery_manifest(&config.recovery)?;
    let retention = retention_manifest(&config.retention)?;
    let payload = payload_manifest(&config.payload)?;
    let profiles = checked_profiles(&config.worker_profiles)?;
    Ok(ConfigSections {
        profiles: profiles
            .iter()
            .map(|(name, profile)| (name.clone(), profile_manifest(profile)))
            .collect(),
        claim,
        recovery,
        retention,
        payload,
    })
}

/// Every profile of the config in its checked form, by name. Pure.
///
/// Errors: [`ManifestBoundRefused`] for the first profile value outside its
/// bound, with the bound of the value.
fn checked_profiles(
    profiles: &BTreeMap<String, input::WorkerProfile>,
) -> Result<BTreeMap<String, WorkerProfile>, ManifestBoundRefused> {
    checked_worker_profiles(profiles).map_err(|refusals| match refusals.first() {
        Some(first) => profile_refusal(first),
        None => unreachable!("a refused profile set has a refusal"),
    })
}

/// The manifest refusal of one profile value outside its bound. Pure.
fn profile_refusal(refusal: &input::ProfileValueRefused) -> ManifestBoundRefused {
    match refusal {
        input::ProfileValueRefused::OutOfBounds {
            profile,
            field,
            refused: bound,
        } => refused(
            ConfigField::WorkerProfile {
                name: profile.clone(),
                field: field.clone(),
            },
            u64::from(bound.min),
            u64::from(bound.max),
        ),
        input::ProfileValueRefused::OutOfBoundsU64 {
            profile,
            field,
            refused: bound,
        } => refused(
            ConfigField::WorkerProfile {
                name: profile.clone(),
                field: field.clone(),
            },
            bound.min,
            bound.max,
        ),
        input::ProfileValueRefused::DrainTimeout { profile, .. } => refused(
            ConfigField::WorkerProfile {
                name: profile.clone(),
                field: input::DRAIN_TIMEOUT_FIELD.to_owned(),
            },
            wire::MIN_DRAIN_TIMEOUT_MICROS,
            wire::MAX_DRAIN_TIMEOUT_MICROS,
        ),
        input::ProfileValueRefused::MaxDrainTimeZero { profile, field } => refused(
            ConfigField::WorkerProfile {
                name: profile.clone(),
                field: field.clone(),
            },
            1,
            wire::MAX_DRAIN_TIME_MICROS,
        ),
        input::ProfileValueRefused::MaxDrainTimeMissing { profile, field } => {
            ManifestBoundRefused {
                field: ConfigField::WorkerProfile {
                    name: profile.clone(),
                    field: field.clone(),
                },
                min: 1,
                max: wire::MAX_DRAIN_TIME_MICROS,
                refused: RefusedValue::Missing,
            }
        }
    }
}

/// `profile` with every value given. Total: each value of a checked
/// profile has the bound of its manifest field. Pure.
fn profile_manifest(profile: &WorkerProfile) -> wire::WorkerProfileManifest {
    wire::WorkerProfileManifest {
        isolated: isolated_manifest(&profile.isolated),
        shared_async: shared_async_manifest(&profile.shared_async),
        shared_thread: shared_thread_manifest(&profile.shared_thread),
        pool: wire::ParentPoolManifest {
            max_size: pool_max_size(profile.pool.max_size),
        },
        claim: wire::ClaimLimitsManifest {
            per_queue_per_pass: task_limit(profile.claim.per_queue_per_pass),
            claimed_per_worker: task_limit(profile.claim.claimed_per_worker),
        },
        drain_timeout_micros: drain_timeout_micros(profile.drain_timeout),
        preload: preload(profile.preload),
        parent_cpu: profile.parent_cpu,
    }
}

fn isolated_manifest(setting: &IsolatedSetting) -> wire::Isolated {
    match setting {
        IsolatedSetting::IsolatedChildren(children) => wire::Isolated::Children {
            count: wire::IsolatedCount(children.count),
            recycle: wire::IsolatedRecycleManifest {
                after: task_limit(children.recycle.after),
                above: memory_limit(children.recycle.above),
            },
            pool: wire::IsolatedPoolManifest {
                min_size: wire::ChildPoolMinSize(children.pool.min_size),
                max_size: wire::ChildPoolConnections(children.pool.max_size.connections),
                pre_ping: children.pool.pre_ping,
            },
        },
        IsolatedSetting::NoIsolatedChildren {} => wire::Isolated::NoChildren,
    }
}

fn shared_async_manifest(setting: &SharedAsyncSetting) -> wire::SharedAsync {
    match setting {
        SharedAsyncSetting::SharedAsyncChildren(children) => wire::SharedAsync::Children {
            count: wire::SharedAsyncCount(children.count),
            seats: wire::SharedAsyncSeatCount(children.seats),
            recycle: shared_recycle(&children.recycle),
            pool: shared_pool(&children.pool),
            executor: match children.executor {
                ExecutorThreadsSetting::ExecutorThreads { threads } => {
                    wire::DefaultExecutor::Threads {
                        threads: wire::DefaultExecutorThreadCount(threads),
                    }
                }
                ExecutorThreadsSetting::ExecutorThreadsFromSeats {} => {
                    wire::DefaultExecutor::FromSeats
                }
            },
            max_drain_time_micros: wire::MaxDrainTimeMicros(children.max_drain_time_micros),
            database_step_connections: wire::DatabaseStepConnections(
                children.database_step_connections,
            ),
        },
        SharedAsyncSetting::NoSharedAsyncChildren {} => wire::SharedAsync::NoChildren,
    }
}

fn shared_thread_manifest(setting: &SharedThreadSetting) -> wire::SharedThread {
    match setting {
        SharedThreadSetting::SharedThreadChildren(children) => wire::SharedThread::Children {
            count: wire::SharedThreadCount(children.count),
            seats: wire::SharedThreadSeatCount(children.seats),
            recycle: shared_recycle(&children.recycle),
            pool: shared_pool(&children.pool),
            max_drain_time_micros: wire::MaxDrainTimeMicros(children.max_drain_time_micros),
            database_step_connections: wire::DatabaseStepConnections(
                children.database_step_connections,
            ),
        },
        SharedThreadSetting::NoSharedThreadChildren {} => wire::SharedThread::NoChildren,
    }
}

fn shared_recycle(recycle: &SharedRecycle) -> wire::SharedRecycleManifest {
    wire::SharedRecycleManifest {
        after: task_limit(recycle.after),
        above: memory_limit(recycle.above),
    }
}

fn shared_pool(pool: &SharedPool) -> wire::SharedPoolManifest {
    wire::SharedPoolManifest {
        min_size: wire::ChildPoolMinSize(pool.min_size),
        max_size: pool_max_size(pool.max_size),
        pre_ping: pool.pre_ping,
    }
}

fn pool_max_size(setting: PoolSizeSetting) -> wire::PoolMaxSize {
    match setting {
        PoolSizeSetting::PoolSize { connections } => wire::PoolMaxSize::Connections {
            connections: wire::ChildPoolConnections(connections),
        },
        PoolSizeSetting::PoolSizeFromSeats {} => wire::PoolMaxSize::FromSeats,
    }
}

fn task_limit(setting: TaskLimitSetting) -> wire::TaskLimit {
    match setting {
        TaskLimitSetting::TaskLimit { tasks } => wire::TaskLimit::Tasks {
            tasks: wire::LimitTasks(tasks),
        },
        TaskLimitSetting::NoTaskLimit {} => wire::TaskLimit::NoLimit,
    }
}

fn memory_limit(setting: MemoryLimitSetting) -> wire::MemoryLimit {
    match setting {
        MemoryLimitSetting::MemoryLimit { bytes } => wire::MemoryLimit::Bytes {
            bytes: wire::LimitBytes(bytes),
        },
        MemoryLimitSetting::NoMemoryLimit {} => wire::MemoryLimit::NoLimit,
    }
}

fn preload(preload: ChildPreload) -> wire::Preload {
    match preload {
        ChildPreload::Library => wire::Preload::Library,
        ChildPreload::App => wire::Preload::App,
        ChildPreload::NoPreload => wire::Preload::NoPreload,
    }
}

/// `drain_timeout` in whole microseconds, rounded up, so the worker never
/// waits less than the profile asks (Python `drain_timeout_micros`). A
/// `DrainTimeout` is above 0 and at most 24 hours, so the count is inside
/// the manifest bound; another count is a defect.
fn drain_timeout_micros(drain_timeout: DrainTimeout) -> wire::DrainTimeoutMicros {
    let micros = drain_timeout.get().as_nanos().div_ceil(NANOS_PER_MICRO);
    u64::try_from(micros)
        .map_err(|_| "more microseconds than a u64 holds".to_owned())
        .and_then(wire::DrainTimeoutMicros::try_from)
        .unwrap_or_else(|refused| {
            unreachable!(
                "a drain timeout above 0 and at most 24 hours fits the manifest: {refused}"
            )
        })
}

/// The queue and claim settings (Python `worker_claim_manifest`).
fn claim_manifest(config: &AppConfig) -> Result<wire::WorkerClaimManifest, ManifestBoundRefused> {
    let prefetch_buffer = wire::ClaimCount(bounded(
        config.prefetch_buffer,
        ConfigField::PrefetchBuffer,
    )?);
    let claim_lease = match config.claim_lease_micros {
        None => wire::ClaimLease::WorkerDefault,
        Some(micros) => wire::ClaimLease::Microseconds {
            micros: wire::Microseconds(bounded_micros(micros, ConfigField::ClaimLeaseMicros)?),
        },
    };
    let max_claim_renew_age_micros = wire::Microseconds(bounded_micros(
        config.max_claim_renew_age_micros,
        ConfigField::MaxClaimRenewAgeMicros,
    )?);
    // The manifest keeps its own tags (`TASKS`, `NO_LIMIT`) for the two
    // config states.
    let cluster_wide_cap = match config.cluster_wide_cap {
        ClusterCapSetting::NoClusterCap => wire::ClusterWideCap::NoLimit,
        ClusterCapSetting::ClusterCap { tasks } => wire::ClusterWideCap::Tasks {
            tasks: wire::LimitTasks(bounded(tasks, ConfigField::ClusterWideCap)?),
        },
    };
    let queues = queues_manifest(config)?;
    Ok(wire::WorkerClaimManifest {
        queues,
        prefetch_buffer,
        claim_lease,
        max_claim_renew_age_micros,
        cluster_wide_cap,
    })
}

/// The queues of the app; in `Custom` mode each configured queue, in the
/// order of the config.
fn queues_manifest(config: &AppConfig) -> Result<wire::Queues, ManifestBoundRefused> {
    match config.queue_mode {
        QueueMode::Default => Ok(wire::Queues::Default),
        QueueMode::Custom => {
            let queues = config
                .custom_queues
                .iter()
                .flatten()
                .enumerate()
                .map(|(position, queue)| custom_queue_manifest(position, queue))
                .collect::<Result<Vec<_>, ManifestBoundRefused>>()?;
            Ok(wire::Queues::Custom { queues })
        }
    }
}

/// The custom queue at `position` of the config: its priority, then its
/// concurrency limit.
fn custom_queue_manifest(
    position: usize,
    queue: &CustomQueueConfig,
) -> Result<wire::CustomQueueManifest, ManifestBoundRefused> {
    let queue_field = |field| ConfigField::CustomQueue { position, field };
    Ok(wire::CustomQueueManifest {
        name: queue.name.clone(),
        priority: wire::QueuePriority(bounded(
            queue.priority,
            queue_field(CustomQueueField::Priority),
        )?),
        max_concurrency: match queue.max_concurrency {
            None => wire::QueueConcurrency::NoLimit,
            Some(tasks) => wire::QueueConcurrency::Tasks {
                tasks: wire::QueueConcurrencyLimit(bounded(
                    tasks,
                    queue_field(CustomQueueField::MaxConcurrency),
                )?),
            },
        },
    })
}

/// The recovery section.
fn recovery_manifest(
    config: &RecoveryConfig,
) -> Result<wire::RecoveryManifest, ManifestBoundRefused> {
    let field = ConfigField::Recovery;
    let wake_up_crash_limit = match config.wake_up_crash_limit {
        None => wire::WakeUpCrashLimitChoice::NotSet,
        Some(limit) => wire::WakeUpCrashLimitChoice::Limit {
            limit: wire::WakeUpCrashLimit(bounded(limit, field(RecoveryField::WakeUpCrashLimit))?),
        },
    };
    Ok(wire::RecoveryManifest {
        beat_interval_micros: wire::BeatIntervalMicros(bounded_micros(
            config.beat_interval_micros,
            field(RecoveryField::BeatIntervalMicros),
        )?),
        self_stop_after_micros: wire::SelfStopAfterMicros(bounded_micros(
            config.self_stop_after_micros,
            field(RecoveryField::SelfStopAfterMicros),
        )?),
        liveness_margin_micros: wire::LivenessMarginMicros(bounded_micros(
            config.liveness_margin_micros,
            field(RecoveryField::LivenessMarginMicros),
        )?),
        claim_lease_micros: wire::ClaimLeaseMicros(bounded_micros(
            config.claim_lease_micros,
            field(RecoveryField::ClaimLeaseMicros),
        )?),
        shutdown_wait_limit_micros: wire::ShutdownWaitLimitMicros(bounded_micros(
            config.shutdown_wait_limit_micros,
            field(RecoveryField::ShutdownWaitLimitMicros),
        )?),
        wake_up_crash_limit,
        wake_up_time_limit_micros: wire::WakeUpTimeLimitMicros(bounded_micros(
            config.wake_up_time_limit_micros,
            field(RecoveryField::WakeUpTimeLimitMicros),
        )?),
        wake_up_time_slice_micros: wire::WakeUpTimeSliceMicros(bounded_micros(
            config.wake_up_time_slice_micros,
            field(RecoveryField::WakeUpTimeSliceMicros),
        )?),
        wake_up_linger_micros: wire::WakeUpLingerMicros(bounded_micros(
            config.wake_up_linger_micros,
            field(RecoveryField::WakeUpLingerMicros),
        )?),
        check_interval_micros: wire::CheckIntervalMicros(bounded_micros(
            config.check_interval_micros,
            field(RecoveryField::CheckIntervalMicros),
        )?),
        worker_state_snapshot_interval_micros: wire::SnapshotIntervalMicros(bounded_micros(
            config.worker_state_snapshot_interval_micros,
            field(RecoveryField::WorkerStateSnapshotIntervalMicros),
        )?),
    })
}

/// The retention section: operational windows and retention periods in whole
/// days.
fn retention_manifest(
    config: &RetentionConfig,
) -> Result<wire::RetentionManifest, ManifestBoundRefused> {
    let field = ConfigField::Retention;
    let worker_snapshot_days = wire::ClusterWindowDays(bounded(
        u32::from(config.worker_snapshot_days),
        field(RetentionField::WorkerSnapshotDays),
    )?);
    let incident_record_days = wire::ClusterWindowDays(bounded(
        u32::from(config.incident_record_days),
        field(RetentionField::IncidentRecordDays),
    )?);
    let request_record_days = wire::ClusterWindowDays(bounded(
        u32::from(config.request_record_days),
        field(RetentionField::RequestRecordDays),
    )?);
    let retention_periods = config
        .retention_periods
        .iter()
        .enumerate()
        .map(|(position, period)| {
            period_days(*period, field(RetentionField::RetentionPeriod { position }))
        })
        .collect::<Result<Vec<_>, ManifestBoundRefused>>()?;
    let queue_retention = queue_retention_manifest(config)?;
    Ok(wire::RetentionManifest {
        worker_snapshot_days,
        incident_record_days,
        request_record_days,
        retention_periods,
        queue_retention,
        partition_maintenance_interval_seconds: wire::MaintenanceIntervalSeconds(bounded_wide(
            config.partition_maintenance_interval_seconds,
            field(RetentionField::PartitionMaintenanceIntervalSeconds),
        )?),
        retention_sweep_interval_seconds: wire::SweepIntervalSeconds(bounded_wide(
            config.retention_sweep_interval_seconds,
            field(RetentionField::RetentionSweepIntervalSeconds),
        )?),
        retention_delete_batch_size: wire::DeleteBatchSize(bounded(
            config.retention_delete_batch_size,
            field(RetentionField::RetentionDeleteBatchSize),
        )?),
    })
}

/// The retention of each mapped queue, in name order, so the first refusal
/// does not depend on the order of the map.
fn queue_retention_manifest(
    config: &RetentionConfig,
) -> Result<BTreeMap<String, wire::QueueRetention>, ManifestBoundRefused> {
    config
        .queue_retention
        .iter()
        .collect::<BTreeMap<_, _>>()
        .into_iter()
        .map(|(queue, period)| -> Result<_, ManifestBoundRefused> {
            let retention = match period {
                None => wire::QueueRetention::Forever,
                Some(period) => wire::QueueRetention::Days {
                    days: period_days(
                        *period,
                        ConfigField::Retention(RetentionField::QueueRetention {
                            queue: queue.clone(),
                        }),
                    )?,
                },
            };
            Ok((queue.clone(), retention))
        })
        .collect()
}

/// A retention period in whole days (Python `_period_days`): a period of
/// whole days inside the period bounds, else refused with those bounds.
fn period_days(
    period: chrono::Duration,
    field: ConfigField,
) -> Result<wire::RetentionPeriodDays, ManifestBoundRefused> {
    let days = RetentionDays::parse_period(period)
        .ok()
        .map(|days| u32::from(days.get()));
    Ok(wire::RetentionPeriodDays(within(days, field)?))
}

/// The payload section (Python `payload_manifest`): no threshold is no
/// limit.
fn payload_manifest(config: &PayloadPolicy) -> Result<wire::PayloadManifest, ManifestBoundRefused> {
    Ok(wire::PayloadManifest {
        warn_bytes: payload_limit(config.warn_bytes, PayloadField::WarnBytes)?,
        reject_bytes: payload_limit(config.reject_bytes, PayloadField::RejectBytes)?,
    })
}

fn payload_limit(
    threshold: Option<u64>,
    field: PayloadField,
) -> Result<wire::PayloadLimit, ManifestBoundRefused> {
    match threshold {
        None => Ok(wire::PayloadLimit::NoLimit),
        Some(bytes) => wire::PayloadBytes::try_from(bytes)
            .map(|bytes| wire::PayloadLimit::Bytes { bytes })
            .map_err(|_| {
                refused(
                    ConfigField::Payload(field),
                    MIN_PAYLOAD_BYTES,
                    wire::MAX_PAYLOAD_BYTES,
                )
            }),
    }
}

/// `value` as a bounded count of its manifest field.
fn bounded<const MIN: u32, const MAX: u32>(
    value: u32,
    field: ConfigField,
) -> Result<BoundedU32<MIN, MAX>, ManifestBoundRefused> {
    within(Some(value), field)
}

/// `value`, a length of the config in microseconds, as a bounded length of
/// its manifest field.
fn bounded_micros<const MIN: u64, const MAX: u64>(
    value: u64,
    field: ConfigField,
) -> Result<BoundedU64<MIN, MAX>, ManifestBoundRefused> {
    BoundedU64::try_from(value).map_err(|_out_of_bounds| refused(field, MIN, MAX))
}

/// `value`, a `u64` of the config, as a bounded count of its manifest field.
fn bounded_wide<const MIN: u32, const MAX: u32>(
    value: u64,
    field: ConfigField,
) -> Result<BoundedU32<MIN, MAX>, ManifestBoundRefused> {
    within(u32::try_from(value).ok(), field)
}

/// `value` inside `MIN` to `MAX`; no value (one that has no `u32` form) or
/// a value outside is refused with the bounds of the field.
fn within<const MIN: u32, const MAX: u32>(
    value: Option<u32>,
    field: ConfigField,
) -> Result<BoundedU32<MIN, MAX>, ManifestBoundRefused> {
    value
        .and_then(|value| BoundedU32::try_from(value).ok())
        .ok_or_else(|| refused(field, u64::from(MIN), u64::from(MAX)))
}

fn refused(field: ConfigField, min: u64, max: u64) -> ManifestBoundRefused {
    ManifestBoundRefused {
        field,
        min,
        max,
        refused: RefusedValue::OutsideBound,
    }
}

#[cfg(test)]
mod tests;
