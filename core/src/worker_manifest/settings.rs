//! The one constructor of the worker manifest of a client: from its v9
//! worker settings ([`WorkerSettings`]) and the parts of its config that the
//! worker shares with the app. The check of a client builds it once, as it
//! parses the database settings; a client never writes manifest text.
//!
//! What v9 does not state takes the value of the core:
//! - the profile: an isolated pool of [`DEFAULT_ISOLATED_POOL_CONNECTIONS`],
//!   shared pools and executor threads that follow the seats, a parent pool
//!   that follows the seats, no claim limit of a profile, the parent on the
//!   CPUs it inherits (v9 has no placement setting);
//! - the recovery check and snapshot intervals, the retention passes and the
//!   payload thresholds: the defaults of their config sections;
//! - the claim renew age: [`MAX_CLAIM_RENEW_AGE_MS`];
//! - the key horizon and the rerun input default, which no worker reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::num::NonZeroU16;
use std::time::Duration;

use super::sections::{
    BeatIntervalMs, CheckIntervalMs, ClaimLeaseMs, ClusterWindowDays, DeleteBatchSize,
    LivenessMarginMs, MaintenanceIntervalSeconds, PayloadBytes, PayloadLimit, PayloadManifest,
    RecoveryManifest, RetentionManifest, SelfStopAfterMs, ShutdownWaitLimitMs, SnapshotIntervalMs,
    SweepIntervalSeconds, WakeUpCrashLimit, WakeUpCrashLimitChoice, WakeUpLingerMs,
    WakeUpTimeLimitMs, WakeUpTimeSliceMs,
};
use super::{
    ChildCommandManifest, ChildLaunchManifest, ChildPoolConnections, ChildPoolMinSize,
    ChildStartHookManifest, ChildStartHookMs, ClaimCount, ClaimLease, ClaimLimitsManifest,
    ClusterWideCap, CustomQueueManifest, DatabaseStepConnections, DefaultExecutor, DrainTimeoutMs,
    EventHandlers, Isolated, IsolatedCount, IsolatedPoolManifest, IsolatedRecycleManifest, LimitMb,
    LimitTasks, MaxDrainTimeMs, MemoryLimit, MetricsEndpoint, Milliseconds, ParentPoolManifest,
    PoolMaxSize, Preload, PreloadLaunch, QueueConcurrency, QueueConcurrencyLimit, QueuePriority,
    Queues, SharedAsync, SharedAsyncCount, SharedAsyncSeatCount, SharedPoolManifest,
    SharedRecycleManifest, SharedThread, SharedThreadCount, SharedThreadSeatCount, TaskLimit,
    WorkerClaimManifest, WorkerDatabaseManifest, WorkerEndedSpans, WorkerManifest,
    WorkerManifestVersion, WorkerProfileManifest,
};
use crate::broker::registries::ClusterSettingsDeclaration;
use crate::client::worker_settings::{
    ChildLaunchSettings, ChildProcessStartSettings, IsolatedProcessesSettings, PreloadImports,
    PreloadSettings, QueueCapSettings, QueueSettings, RecycleAboveMemory, RecycleAfterCount,
    RecycleSettings, SchedulerSettings, SharedProcessSettings, SharedProcessesSettings,
    WorkerSettings, WorkflowPolicySettings,
};
use crate::client::{
    DatabaseSettings, MetricsPort, OtlpEndpoint, SessionConnection, TelemetrySettings,
};
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::config::bounded::BoundedU32;
use crate::core::config::child_sizing::DEFAULT_ISOLATED_POOL_CONNECTIONS;
use crate::core::config::worker_profile::{ParentCpu, ProfileRequest, MAX_MEMORY_LIMIT_MB};
use crate::core::config::{PayloadPolicy, PostgresConfig, RecoveryConfig, RetentionConfig};
use crate::core::defaults::MAX_CLAIM_RENEW_AGE_MS;
use crate::core::history::identity::key_horizon::{KeyHorizon, KEY_HORIZON_MIN_MICROS};
use crate::manifest::{SendManifest, SessionDatabase, WholeSeconds};
use crate::telemetry::listen::{ListenHost, ListenPort};
use crate::worker::executor::supervisor::spawner::ChildCommand;
use crate::worker_manifest::{SchedulerCheckIntervalSeconds, SchedulerChoice};

/// The bytes of one MiB: the unit of the memory limit of a child process.
const MIB: u64 = 1_048_576;

/// The host of the metrics endpoint: v9 binds the metrics port on
/// localhost.
const METRICS_HOST: &str = "localhost";

/// The pool of an isolated child process: no connection kept open, at most
/// [`DEFAULT_ISOLATED_POOL_CONNECTIONS`], no ping.
const ISOLATED_POOL: IsolatedPoolManifest = IsolatedPoolManifest {
    min_size: ChildPoolMinSize(BoundedU32::from_constant(0)),
    max_size: ChildPoolConnections(BoundedU32::from_constant(DEFAULT_ISOLATED_POOL_CONNECTIONS)),
    pre_ping: false,
};

/// The pool of a shared child process: no connection kept open, a size that
/// follows the seats, no ping.
const SHARED_POOL: SharedPoolManifest = SharedPoolManifest {
    min_size: ChildPoolMinSize(BoundedU32::from_constant(0)),
    max_size: PoolMaxSize::FromSeats,
    pre_ping: false,
};

/// A v9 worker setting, by its path in v9 `Worker`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkerSettingField {
    Isolated(ProcessSettingField),
    SharedAsync(ProcessSettingField),
    SharedThread(ProcessSettingField),
    Workflows(WorkflowPolicyField),
    PrefetchBuffer,
    ChildProcessStart,
    ClaimLease,
    BeatInterval,
    SelfStopAfter,
    LivenessMargin,
    ShutdownWaitLimit,
    /// v9 `Scheduler.check_interval`.
    SchedulerCheckInterval,
    /// The queue at `position` of the served queues, from 0.
    Queue {
        position: usize,
        field: QueueSettingField,
    },
    LaunchCommand,
    PreloadCommand,
    /// A value of v9 `Cluster`, which the definitions hold.
    Cluster(ClusterSettingField),
    /// v9 `Telemetry.metrics_port`.
    MetricsPort,
}

/// A setting of a group of child processes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProcessSettingField {
    Count,
    SeatsPerProcess,
    MaxDrainTime,
    DatabaseStepConnections,
    RecycleAfterCount,
    RecycleAboveMemoryBytes,
}

/// A setting of v9 `WorkflowPolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WorkflowPolicyField {
    WakeUpCrashLimit,
    WakeUpTimeLimit,
    WakeUpTimeSlice,
    Linger,
}

/// A setting of one served queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueueSettingField {
    Priority,
    Cap,
}

/// A setting of v9 `Cluster`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClusterSettingField {
    WorkerSnapshots,
    IncidentRecords,
    RepeatRecords,
    ClusterCap,
}

impl ProcessSettingField {
    const fn name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::SeatsPerProcess => "seats_per_process",
            Self::MaxDrainTime => "max_drain_time",
            Self::DatabaseStepConnections => "database_step_connections",
            Self::RecycleAfterCount => "recycle_after_count",
            Self::RecycleAboveMemoryBytes => "recycle_above_memory_bytes",
        }
    }
}

impl std::fmt::Display for WorkerSettingField {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Isolated(field) => write!(f, "isolated.{}", field.name()),
            Self::SharedAsync(field) => write!(f, "shared_async.{}", field.name()),
            Self::SharedThread(field) => write!(f, "shared_thread.{}", field.name()),
            Self::Workflows(field) => write!(f, "workflows.{}", workflow_field_name(*field)),
            Self::Queue { position, field } => write!(
                f,
                "queues[{position}].{}",
                match field {
                    QueueSettingField::Priority => "priority",
                    QueueSettingField::Cap => "cap",
                }
            ),
            Self::Cluster(field) => write!(f, "cluster.{}", cluster_field_name(*field)),
            Self::PrefetchBuffer => f.write_str("prefetch_buffer"),
            Self::ChildProcessStart => f.write_str("child_process_start.max_duration"),
            Self::ClaimLease => f.write_str("claim_lease"),
            Self::BeatInterval => f.write_str("beat_interval"),
            Self::SelfStopAfter => f.write_str("self_stop_after"),
            Self::LivenessMargin => f.write_str("liveness_margin"),
            Self::ShutdownWaitLimit => f.write_str("shutdown_wait_limit"),
            Self::SchedulerCheckInterval => f.write_str("scheduler.check_interval"),
            Self::LaunchCommand => f.write_str("launch.command"),
            Self::PreloadCommand => f.write_str("launch.preload.command"),
            Self::MetricsPort => f.write_str("telemetry.metrics_port"),
        }
    }
}

const fn workflow_field_name(field: WorkflowPolicyField) -> &'static str {
    match field {
        WorkflowPolicyField::WakeUpCrashLimit => "wake_up_crash_limit",
        WorkflowPolicyField::WakeUpTimeLimit => "wake_up_time_limit",
        WorkflowPolicyField::WakeUpTimeSlice => "wake_up_time_slice",
        WorkflowPolicyField::Linger => "linger",
    }
}

const fn cluster_field_name(field: ClusterSettingField) -> &'static str {
    match field {
        ClusterSettingField::WorkerSnapshots => "worker_snapshots",
        ClusterSettingField::IncidentRecords => "incident_records",
        ClusterSettingField::RepeatRecords => "repeat_records",
        ClusterSettingField::ClusterCap => "cluster_cap",
    }
}

/// Why a worker setting has no form in the worker manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum WorkerSettingCause {
    /// The value is outside the bound of its manifest field (for a length:
    /// in milliseconds; for a memory limit: in bytes).
    #[error("it is outside {minimum}..={maximum}")]
    OutsideBound { minimum: u64, maximum: u64 },
    /// The length has a part below a millisecond.
    #[error("it has a part below a millisecond")]
    NotWholeMilliseconds,
    /// The length has a part below a second.
    #[error("it has a part below a second")]
    NotWholeSeconds,
    /// A part of the command is not UTF-8 text.
    #[error("a part of it is not UTF-8 text")]
    NotUtf8,
}

/// A worker setting that has no form in the worker manifest. Nothing was
/// built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the worker setting `{field}` is refused: {cause}")]
pub(crate) struct WorkerSettingRefused {
    pub(crate) field: WorkerSettingField,
    pub(crate) cause: WorkerSettingCause,
}

/// The parts of the config of a client that its worker manifest is built of.
pub(crate) struct WorkerManifestParts<'a> {
    pub(crate) worker: &'a WorkerSettings,
    pub(crate) database: &'a DatabaseSettings,
    /// The broker config that the check parsed of `database`.
    pub(crate) connect: &'a PostgresConfig,
    pub(crate) app_databases: &'a AppDatabasesManifest,
    pub(crate) scheduler: &'a SchedulerSettings,
    pub(crate) telemetry: &'a TelemetrySettings,
    pub(crate) cluster: &'a ClusterSettingsDeclaration,
}

/// The refusal of `field` for a value outside `minimum..=maximum`. Pure.
const fn outside(field: WorkerSettingField, minimum: u64, maximum: u64) -> WorkerSettingRefused {
    WorkerSettingRefused {
        field,
        cause: WorkerSettingCause::OutsideBound { minimum, maximum },
    }
}

/// `value` as the bounded count of `field`. Pure.
///
/// Errors: [`WorkerSettingCause::OutsideBound`] outside `MIN..=MAX`.
fn bounded<const MIN: u32, const MAX: u32>(
    value: u64,
    field: WorkerSettingField,
) -> Result<BoundedU32<MIN, MAX>, WorkerSettingRefused> {
    u32::try_from(value)
        .ok()
        .and_then(|value| BoundedU32::try_from(value).ok())
        .ok_or(outside(field, u64::from(MIN), u64::from(MAX)))
}

/// `length` in whole milliseconds. Pure.
///
/// Errors: [`WorkerSettingCause::NotWholeMilliseconds`] for a part below a
/// millisecond; [`WorkerSettingCause::OutsideBound`] above `u64` of them.
fn millis(length: Duration, field: WorkerSettingField) -> Result<u64, WorkerSettingRefused> {
    if !length.subsec_nanos().is_multiple_of(1_000_000) {
        return Err(WorkerSettingRefused {
            field,
            cause: WorkerSettingCause::NotWholeMilliseconds,
        });
    }
    u64::try_from(length.as_millis()).map_err(|_| outside(field, 0, u64::MAX))
}

/// `length` as the bounded milliseconds of `field`. Pure.
fn bounded_millis<const MIN: u32, const MAX: u32>(
    length: Duration,
    field: WorkerSettingField,
) -> Result<BoundedU32<MIN, MAX>, WorkerSettingRefused> {
    bounded(millis(length, field)?, field)
}

/// The value of a core default that converts: each default is inside the
/// bound of its field by its own definition.
fn default_inside<T, E: std::fmt::Display>(converted: Result<T, E>, what: &str) -> T {
    match converted {
        Ok(value) => value,
        Err(refused) => unreachable!("the core default {what} is inside its bound: {refused}"),
    }
}

/// A core default as the bounded count of its field. Pure.
fn default_bounded<const MIN: u32, const MAX: u32>(value: u64, what: &str) -> BoundedU32<MIN, MAX> {
    match u32::try_from(value)
        .ok()
        .and_then(|value| BoundedU32::try_from(value).ok())
    {
        Some(bounded) => bounded,
        None => unreachable!("the core default {what} ({value}) is inside {MIN}..={MAX}"),
    }
}

/// The oldest claimed attempt whose lease the worker renews.
const CLAIM_RENEW_AGE: Milliseconds =
    Milliseconds(BoundedU32::from_constant(MAX_CLAIM_RENEW_AGE_MS));

/// The recycle count of a child process of `seats_per_process` seats: the
/// v9 count of the child process divided by its seats, rounded up. Pure.
fn task_limit(
    after: RecycleAfterCount,
    seats_per_process: u32,
    field: WorkerSettingField,
) -> Result<TaskLimit, WorkerSettingRefused> {
    match after {
        RecycleAfterCount::NoLimit => Ok(TaskLimit::NoLimit),
        RecycleAfterCount::Attempts(attempts) => {
            let per_seat = attempts.div_ceil(seats_per_process.max(1));
            bounded(u64::from(per_seat), field).map(|tasks| TaskLimit::Tasks {
                tasks: LimitTasks(tasks),
            })
        }
    }
}

/// The memory limit of a child process: the v9 bytes, rounded up to whole
/// MiB. Pure.
///
/// Errors: [`WorkerSettingCause::OutsideBound`] in bytes for 0 and above
/// the largest limit.
fn memory_limit(
    above: RecycleAboveMemory,
    field: WorkerSettingField,
) -> Result<MemoryLimit, WorkerSettingRefused> {
    let maximum = u64::from(MAX_MEMORY_LIMIT_MB) * MIB;
    match above {
        RecycleAboveMemory::NoLimit => Ok(MemoryLimit::NoLimit),
        RecycleAboveMemory::Bytes(bytes) => bounded(bytes.div_ceil(MIB), field)
            .map(|mb| MemoryLimit::Megabytes { mb: LimitMb(mb) })
            .map_err(|_| outside(field, 1, maximum)),
    }
}

/// The isolated child processes of the settings. Pure.
fn isolated_of(settings: IsolatedProcessesSettings) -> Result<Isolated, WorkerSettingRefused> {
    let field = WorkerSettingField::Isolated;
    match settings {
        IsolatedProcessesSettings::NoProcesses => Ok(Isolated::NoChildren),
        IsolatedProcessesSettings::Processes { count, recycle } => Ok(Isolated::Children {
            count: IsolatedCount(bounded(
                u64::from(count),
                field(ProcessSettingField::Count),
            )?),
            recycle: IsolatedRecycleManifest {
                after: task_limit(
                    recycle.after_count,
                    1,
                    field(ProcessSettingField::RecycleAfterCount),
                )?,
                above: memory_limit(
                    recycle.above_memory,
                    field(ProcessSettingField::RecycleAboveMemoryBytes),
                )?,
            },
            pool: ISOLATED_POOL,
        }),
    }
}

/// The recycle, the drain time and the database step connections of shared
/// child processes, common to both shared modes. Pure.
fn shared_parts(
    settings: &SharedProcessSettings,
    field: fn(ProcessSettingField) -> WorkerSettingField,
) -> Result<
    (
        SharedRecycleManifest,
        MaxDrainTimeMs,
        DatabaseStepConnections,
    ),
    WorkerSettingRefused,
> {
    let RecycleSettings {
        after_count,
        above_memory,
    } = settings.recycle;
    let recycle = SharedRecycleManifest {
        after_per_seat: task_limit(
            after_count,
            settings.seats_per_process,
            field(ProcessSettingField::RecycleAfterCount),
        )?,
        above: memory_limit(
            above_memory,
            field(ProcessSettingField::RecycleAboveMemoryBytes),
        )?,
    };
    let drain_field = field(ProcessSettingField::MaxDrainTime);
    let drain = MaxDrainTimeMs::try_from(millis(settings.max_drain_time, drain_field)?)
        .map_err(|_| outside(drain_field, 1, u64::MAX))?;
    let connections = DatabaseStepConnections(bounded(
        u64::from(settings.database_step_connections),
        field(ProcessSettingField::DatabaseStepConnections),
    )?);
    Ok((recycle, drain, connections))
}

/// The shared async child processes of the settings. Pure.
fn shared_async_of(settings: SharedProcessesSettings) -> Result<SharedAsync, WorkerSettingRefused> {
    let field = WorkerSettingField::SharedAsync;
    let SharedProcessesSettings::Processes(processes) = settings else {
        return Ok(SharedAsync::NoChildren);
    };
    let (recycle, max_drain_time_ms, database_step_connections) = shared_parts(&processes, field)?;
    Ok(SharedAsync::Children {
        count: SharedAsyncCount(bounded(
            u64::from(processes.count),
            field(ProcessSettingField::Count),
        )?),
        seats: SharedAsyncSeatCount(bounded(
            u64::from(processes.seats_per_process),
            field(ProcessSettingField::SeatsPerProcess),
        )?),
        recycle,
        pool: SHARED_POOL,
        executor: DefaultExecutor::FromSeats,
        max_drain_time_ms,
        database_step_connections,
    })
}

/// The shared thread child processes of the settings. Pure.
fn shared_thread_of(
    settings: SharedProcessesSettings,
) -> Result<SharedThread, WorkerSettingRefused> {
    let field = WorkerSettingField::SharedThread;
    let SharedProcessesSettings::Processes(processes) = settings else {
        return Ok(SharedThread::NoChildren);
    };
    let (recycle, max_drain_time_ms, database_step_connections) = shared_parts(&processes, field)?;
    Ok(SharedThread::Children {
        count: SharedThreadCount(bounded(
            u64::from(processes.count),
            field(ProcessSettingField::Count),
        )?),
        seats: SharedThreadSeatCount(bounded(
            u64::from(processes.seats_per_process),
            field(ProcessSettingField::SeatsPerProcess),
        )?),
        recycle,
        pool: SHARED_POOL,
        max_drain_time_ms,
        database_step_connections,
    })
}

/// The profile of the settings. Pure.
fn profile_of(worker: &WorkerSettings) -> Result<WorkerProfileManifest, WorkerSettingRefused> {
    let drain_field = WorkerSettingField::ShutdownWaitLimit;
    let drain_timeout_ms =
        DrainTimeoutMs::try_from(millis(worker.shutdown_wait_limit, drain_field)?)
            .map_err(|_| outside(drain_field, 1, super::MAX_DRAIN_TIMEOUT_MS))?;
    Ok(WorkerProfileManifest {
        isolated: isolated_of(worker.isolated)?,
        shared_async: shared_async_of(worker.shared_async)?,
        shared_thread: shared_thread_of(worker.shared_thread)?,
        pool: ParentPoolManifest {
            max_size: PoolMaxSize::FromSeats,
        },
        claim: ClaimLimitsManifest {
            per_queue_per_pass: TaskLimit::NoLimit,
            claimed_per_worker: TaskLimit::NoLimit,
        },
        drain_timeout_ms,
        preload: match &worker.launch.preload {
            PreloadSettings::NoPreload => Preload::NoPreload,
            PreloadSettings::Preload { imports, .. } => match imports {
                PreloadImports::Library => Preload::Library,
                PreloadImports::App => Preload::App,
            },
        },
        parent_cpu: worker.parent_cpu,
    })
}

/// The scheduler choice of the settings: the check interval as whole
/// seconds from 1 to 60. Pure.
///
/// Errors: [`WorkerSettingCause::NotWholeSeconds`] for a part below a
/// second; [`WorkerSettingCause::OutsideBound`], in seconds, outside 1 to 60.
fn scheduler_of(settings: &SchedulerSettings) -> Result<SchedulerChoice, WorkerSettingRefused> {
    let field = WorkerSettingField::SchedulerCheckInterval;
    let SchedulerSettings::RunScheduler { check_interval } = settings else {
        return Ok(SchedulerChoice::NoScheduler);
    };
    if check_interval.subsec_nanos() != 0 {
        return Err(WorkerSettingRefused {
            field,
            cause: WorkerSettingCause::NotWholeSeconds,
        });
    }
    bounded(check_interval.as_secs(), field).map(|seconds| SchedulerChoice::RunScheduler {
        check_interval_seconds: SchedulerCheckIntervalSeconds(seconds),
    })
}

/// The wake-up settings of the recovery section: the policy, or the core
/// defaults of a worker of no workflow. Pure.
fn wake_up_millis(
    workflows: WorkflowPolicySettings,
) -> Result<(WakeUpCrashLimitChoice, u64, u64, u64), WorkerSettingRefused> {
    let field = WorkerSettingField::Workflows;
    match workflows {
        WorkflowPolicySettings::NoPolicy => {
            let defaults = RecoveryConfig::default();
            Ok((
                WakeUpCrashLimitChoice::NotSet,
                defaults.wake_up_time_limit_ms,
                defaults.wake_up_time_slice_ms,
                defaults.wake_up_linger_ms,
            ))
        }
        WorkflowPolicySettings::Policy {
            wake_up_crash_limit,
            wake_up_time_limit,
            wake_up_time_slice,
            linger,
        } => Ok((
            WakeUpCrashLimitChoice::Limit {
                limit: WakeUpCrashLimit(bounded(
                    u64::from(wake_up_crash_limit),
                    field(WorkflowPolicyField::WakeUpCrashLimit),
                )?),
            },
            millis(
                wake_up_time_limit,
                field(WorkflowPolicyField::WakeUpTimeLimit),
            )?,
            millis(
                wake_up_time_slice,
                field(WorkflowPolicyField::WakeUpTimeSlice),
            )?,
            millis(linger, field(WorkflowPolicyField::Linger))?,
        )),
    }
}

/// The recovery section of the settings. Pure.
fn recovery_of(worker: &WorkerSettings) -> Result<RecoveryManifest, WorkerSettingRefused> {
    use WorkerSettingField as F;
    let (wake_up_crash_limit, limit, slice, linger) = wake_up_millis(worker.workflows)?;
    let field = WorkerSettingField::Workflows;
    let defaults = RecoveryConfig::default();
    Ok(RecoveryManifest {
        beat_interval_ms: BeatIntervalMs(bounded_millis(worker.beat_interval, F::BeatInterval)?),
        self_stop_after_ms: SelfStopAfterMs(bounded_millis(
            worker.self_stop_after,
            F::SelfStopAfter,
        )?),
        liveness_margin_ms: LivenessMarginMs(bounded_millis(
            worker.liveness_margin,
            F::LivenessMargin,
        )?),
        claim_lease_ms: ClaimLeaseMs(bounded_millis(worker.claim_lease, F::ClaimLease)?),
        shutdown_wait_limit_ms: ShutdownWaitLimitMs(bounded_millis(
            worker.shutdown_wait_limit,
            F::ShutdownWaitLimit,
        )?),
        wake_up_crash_limit,
        wake_up_time_limit_ms: WakeUpTimeLimitMs(bounded(
            limit,
            field(WorkflowPolicyField::WakeUpTimeLimit),
        )?),
        wake_up_time_slice_ms: WakeUpTimeSliceMs(bounded(
            slice,
            field(WorkflowPolicyField::WakeUpTimeSlice),
        )?),
        wake_up_linger_ms: WakeUpLingerMs(bounded(linger, field(WorkflowPolicyField::Linger))?),
        check_interval_ms: CheckIntervalMs(default_bounded(
            defaults.check_interval_ms,
            "check interval",
        )),
        worker_state_snapshot_interval_ms: SnapshotIntervalMs(default_bounded(
            defaults.worker_state_snapshot_interval_ms,
            "snapshot interval",
        )),
    })
}

/// The served queues of the settings, in their order. Pure.
fn queues_of(queues: &[QueueSettings]) -> Result<Queues, WorkerSettingRefused> {
    let manifests = queues
        .iter()
        .enumerate()
        .map(|(position, queue)| {
            let field = |field| WorkerSettingField::Queue { position, field };
            Ok(CustomQueueManifest {
                name: queue.name.clone(),
                priority: QueuePriority(bounded(
                    u64::from(queue.priority),
                    field(QueueSettingField::Priority),
                )?),
                max_concurrency: match queue.cap {
                    QueueCapSettings::Unlimited => QueueConcurrency::NoLimit,
                    QueueCapSettings::AtMost(tasks) => QueueConcurrency::Tasks {
                        tasks: QueueConcurrencyLimit(bounded(
                            u64::from(tasks),
                            field(QueueSettingField::Cap),
                        )?),
                    },
                },
            })
        })
        .collect::<Result<Vec<_>, WorkerSettingRefused>>()?;
    Ok(Queues::Custom { queues: manifests })
}

/// The claim section of the settings, with the cluster cap of the
/// definitions. Pure.
fn claim_of(
    worker: &WorkerSettings,
    cluster: &ClusterSettingsDeclaration,
) -> Result<WorkerClaimManifest, WorkerSettingRefused> {
    let cap_field = WorkerSettingField::Cluster(ClusterSettingField::ClusterCap);
    Ok(WorkerClaimManifest {
        queues: queues_of(&worker.queues)?,
        prefetch_buffer: ClaimCount(bounded(
            u64::from(worker.prefetch_buffer),
            WorkerSettingField::PrefetchBuffer,
        )?),
        claim_lease: ClaimLease::Milliseconds {
            ms: Milliseconds(bounded_millis(
                worker.claim_lease,
                WorkerSettingField::ClaimLease,
            )?),
        },
        max_claim_renew_age_ms: CLAIM_RENEW_AGE,
        cluster_wide_cap: match cluster.cluster_cap {
            None => ClusterWideCap::NoLimit,
            Some(cap) => ClusterWideCap::Tasks {
                tasks: LimitTasks(
                    u64::try_from(cap.limit)
                        .map_err(|_| outside(cap_field, 1, u64::from(i32::MAX.unsigned_abs())))
                        .and_then(|limit| bounded(limit, cap_field))?,
                ),
            },
        },
    })
}

/// The days of a window of the cluster settings. Pure.
fn window_days(
    days: i16,
    field: ClusterSettingField,
) -> Result<ClusterWindowDays, WorkerSettingRefused> {
    let field = WorkerSettingField::Cluster(field);
    u64::try_from(days)
        .map_err(|_| outside(field, 0, u64::from(u16::MAX)))
        .and_then(|days| bounded(days, field))
        .map(ClusterWindowDays)
}

/// The retention section: the windows of the cluster settings and the core
/// defaults of the retention passes. Pure.
fn retention_of(
    cluster: &ClusterSettingsDeclaration,
) -> Result<RetentionManifest, WorkerSettingRefused> {
    let defaults = RetentionConfig::default();
    Ok(RetentionManifest {
        worker_snapshot_days: window_days(
            cluster.worker_snapshot_days,
            ClusterSettingField::WorkerSnapshots,
        )?,
        incident_record_days: window_days(
            cluster.incident_record_days,
            ClusterSettingField::IncidentRecords,
        )?,
        request_record_days: window_days(
            cluster.request_record_days,
            ClusterSettingField::RepeatRecords,
        )?,
        retention_periods: Vec::new(),
        queue_retention: BTreeMap::new(),
        partition_maintenance_interval_seconds: MaintenanceIntervalSeconds(default_bounded(
            defaults.partition_maintenance_interval_seconds,
            "partition maintenance interval",
        )),
        retention_sweep_interval_seconds: SweepIntervalSeconds(default_bounded(
            defaults.retention_sweep_interval_seconds,
            "retention sweep interval",
        )),
        retention_delete_batch_size: DeleteBatchSize(default_bounded(
            u64::from(defaults.retention_delete_batch_size),
            "retention delete batch size",
        )),
    })
}

/// The payload section: the core defaults of the thresholds. Pure.
fn payload_default() -> PayloadManifest {
    let limit = |bytes: Option<u64>, what: &str| match bytes {
        None => PayloadLimit::NoLimit,
        Some(bytes) => PayloadLimit::Bytes {
            bytes: default_inside(PayloadBytes::try_from(bytes), what),
        },
    };
    let defaults = PayloadPolicy::default();
    PayloadManifest {
        warn_bytes: limit(defaults.warn_bytes, "payload warn threshold"),
        reject_bytes: limit(defaults.reject_bytes, "payload reject threshold"),
    }
}

/// The command `command` in the text form of the manifest. Pure.
///
/// Errors: [`WorkerSettingCause::NotUtf8`] for a part that is not UTF-8.
fn command_of(
    command: &ChildCommand,
    field: WorkerSettingField,
) -> Result<ChildCommandManifest, WorkerSettingRefused> {
    let text = |part: &OsStr| {
        part.to_str()
            .map(str::to_owned)
            .ok_or(WorkerSettingRefused {
                field,
                cause: WorkerSettingCause::NotUtf8,
            })
    };
    Ok(ChildCommandManifest {
        program: text(command.program.as_os_str())?,
        args: command
            .args
            .iter()
            .map(|arg| text(arg))
            .collect::<Result<Vec<String>, WorkerSettingRefused>>()?,
    })
}

/// How each child process starts. Pure.
fn launch_of(
    launch: &ChildLaunchSettings,
    start: ChildProcessStartSettings,
) -> Result<ChildLaunchManifest, WorkerSettingRefused> {
    let start_field = WorkerSettingField::ChildProcessStart;
    Ok(ChildLaunchManifest {
        command: command_of(&launch.command, WorkerSettingField::LaunchCommand)?,
        preload: match &launch.preload {
            PreloadSettings::NoPreload => PreloadLaunch::NoPreloadProgram,
            PreloadSettings::Preload { command, .. } => PreloadLaunch::Command {
                command: command_of(command, WorkerSettingField::PreloadCommand)?,
            },
        },
        program: launch.program.clone(),
        log_level: launch.log_level,
        start_hook: match start {
            ChildProcessStartSettings::NoStart => ChildStartHookManifest::NoStartHook,
            ChildProcessStartSettings::Within(limit) => ChildStartHookManifest::StartHook {
                max_duration_ms: ChildStartHookMs::try_from(millis(limit, start_field)?)
                    .map_err(|_| outside(start_field, 1, u64::MAX))?,
            },
        },
    })
}

/// The database section of the worker: the database settings of the
/// client, with the lengths that the check parsed into `connect`. Pure.
fn database_of(database: &DatabaseSettings, connect: &PostgresConfig) -> WorkerDatabaseManifest {
    WorkerDatabaseManifest {
        database_url: database.url.clone(),
        session_database: match &database.session {
            SessionConnection::SameAsDatabaseUrl => SessionDatabase::SameAsDatabaseUrl,
            SessionConnection::PoolerSessionUrl(url) => {
                SessionDatabase::Separate { url: url.clone() }
            }
        },
        pool_pre_ping: connect.pool_pre_ping,
        worker_pool_pre_ping: connect.worker_pool_pre_ping,
        pool_timeout_seconds: WholeSeconds::from_secs(connect.pool_timeout_seconds),
        pool_recycle: connect.pool_recycle,
        echo: connect.echo,
        tcp_keepalives: default_inside(connect.tcp_keepalives.checked(), "TCP keepalives"),
        tcp_user_timeout: default_inside(connect.tcp_user_timeout.checked(), "TCP user timeout"),
    }
}

/// The metrics endpoint of v9 `Telemetry.metrics_port`: on localhost. Pure.
fn metrics_of(metrics: MetricsPort) -> MetricsEndpoint {
    match metrics {
        MetricsPort::Off => MetricsEndpoint::NoMetricsEndpoint,
        MetricsPort::Port(port) => MetricsEndpoint::ListenAddress {
            host: metrics_host(),
            port: listen_port(port),
        },
    }
}

/// The host of the metrics endpoint. Pure.
fn metrics_host() -> ListenHost {
    match ListenHost::new(METRICS_HOST) {
        Ok(host) => host,
        Err(refused) => unreachable!("`{METRICS_HOST}` is a listen host: {refused:?}"),
    }
}

/// The listen port of a port that is not 0. Pure.
fn listen_port(port: NonZeroU16) -> ListenPort {
    match ListenPort::new(u32::from(port.get())) {
        Some(port) => port,
        None => unreachable!("a port from 1 to 65535 is a listen port: {port}"),
    }
}

impl WorkerManifest {
    /// The worker manifest of a client: its worker settings, its database,
    /// its app databases, its scheduler and its telemetry, with the cluster
    /// settings of its definitions. The event handlers are none: `serve`
    /// writes the handlers that `on_notice` registered. Pure.
    ///
    /// Errors: [`WorkerSettingRefused`] for the first setting that has no
    /// form in the manifest, in the order: the profile, the recovery, the
    /// claim, the retention windows, the launch. The rules across settings
    /// (a profile with no child process, a workflow policy that an app with
    /// workflows needs, a cap with a prefetch) are the rules of the check,
    /// which reads the manifest after.
    pub(crate) fn of_settings(
        parts: &WorkerManifestParts<'_>,
    ) -> Result<WorkerManifest, WorkerSettingRefused> {
        let worker = parts.worker;
        let profile = profile_of(worker)?;
        Ok(WorkerManifest {
            manifest_version: WorkerManifestVersion::CURRENT,
            database: database_of(parts.database, parts.connect),
            send: SendManifest {
                retain_rerun_input_default: false,
            },
            profiles: BTreeMap::from([(worker.name.clone(), profile)]),
            profile: ProfileRequest::Named {
                name: worker.name.clone(),
            },
            metrics_endpoint: metrics_of(parts.telemetry.metrics),
            recovery: recovery_of(worker)?,
            claim: claim_of(worker, parts.cluster)?,
            retention: retention_of(parts.cluster)?,
            payload: payload_default(),
            idempotency_key_horizon: default_inside(
                KeyHorizon::from_micros(KEY_HORIZON_MIN_MICROS),
                "key horizon",
            ),
            handlers: EventHandlers::NoHandlers,
            worker_ended_spans: match parts.telemetry.otlp_trace {
                OtlpEndpoint::Off => WorkerEndedSpans::NoSpans,
                OtlpEndpoint::Endpoint(_) => WorkerEndedSpans::MakeSpans,
            },
            child_launch: launch_of(&worker.launch, worker.child_process_start)?,
            app_databases: parts.app_databases.clone(),
            scheduler: scheduler_of(parts.scheduler)?,
        })
    }
}

#[cfg(test)]
mod tests;
