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
//! - the claim renew age: [`MAX_CLAIM_RENEW_AGE_MICROS`];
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
use std::num::{NonZeroU16, NonZeroU32};
use std::time::Duration;

use super::sections::{
    BeatIntervalMicros, CheckIntervalMicros, ClaimLeaseMicros, ClusterWindowDays, DeleteBatchSize,
    LivenessMarginMicros, MaintenanceIntervalSeconds, PayloadBytes, PayloadLimit, PayloadManifest,
    RecoveryManifest, RetentionManifest, SelfStopAfterMicros, ShutdownWaitLimitMicros,
    SnapshotIntervalMicros, SweepIntervalSeconds, WakeUpCrashLimit, WakeUpCrashLimitChoice,
    WakeUpLingerMicros, WakeUpTimeLimitMicros, WakeUpTimeSliceMicros,
};
use super::{
    ChildCommandManifest, ChildLaunchManifest, ChildPoolConnections, ChildPoolMinSize,
    ChildStartHookManifest, ChildStartHookMicros, ClaimCount, ClaimLease, ClaimLimitsManifest,
    ClusterWideCap, CustomQueueManifest, DatabaseStepConnections, DefaultExecutor,
    DrainTimeoutMicros, EventHandlers, Isolated, IsolatedCount, IsolatedPoolManifest,
    IsolatedRecycleManifest, LimitBytes, LimitTasks, MaxDrainTimeMicros, MemoryLimit,
    MetricsEndpoint, Microseconds, ParentPoolManifest, PoolMaxSize, Preload, PreloadLaunch,
    QueueConcurrency, QueueConcurrencyLimit, QueuePriority, Queues, SharedAsync, SharedAsyncCount,
    SharedAsyncSeatCount, SharedPoolManifest, SharedRecycleManifest, SharedThread,
    SharedThreadCount, SharedThreadSeatCount, TaskLimit, WorkerClaimManifest,
    WorkerDatabaseManifest, WorkerEndedSpans, WorkerManifest, WorkerManifestVersion,
    WorkerProfileManifest,
};
use crate::broker::registries::{ClusterSettingsDeclaration, QueueDeclaration, MAX_PRIORITY};
use crate::client::worker_settings::{
    ChildLaunchSettings, ChildProcessStartSettings, DatabaseStepConnectionsSetting,
    IsolatedProcessesSettings, PreloadImports, PreloadSettings, RecycleAboveMemory,
    RecycleAfterCount, RecycleSettings, SchedulerSettings, SharedProcessSettings,
    SharedProcessesSettings, WorkerSettings, WorkflowPolicySettings,
};
use crate::client::{
    DatabaseSettings, MetricsPort, OtlpEndpoint, SessionConnection, TelemetrySettings,
};
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::config::bounded::{BoundedU32, BoundedU64};
use crate::core::config::child_sizing::{
    shared_async_pool_connections, shared_thread_pool_connections,
    DEFAULT_ISOLATED_POOL_CONNECTIONS,
};
use crate::core::config::worker_profile::{
    ParentCpu, PoolConnectionCount, ProfileRequest, MAX_MEMORY_LIMIT_BYTES,
};
use crate::core::config::{PayloadPolicy, PostgresConfig, RecoveryConfig, RetentionConfig};
use crate::core::defaults::MAX_CLAIM_RENEW_AGE_MICROS;
use crate::core::history::identity::key_horizon::{KeyHorizon, KEY_HORIZON_MIN_MICROS};
use crate::manifest::{SendManifest, SessionDatabase};
use crate::telemetry::listen::{ListenHost, ListenPort};
use crate::worker::executor::supervisor::spawner::ChildCommand;
use crate::worker_manifest::{SchedulerCheckIntervalSeconds, SchedulerChoice};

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

impl WorkerSettingField {
    /// `true` when the setting is a length of time. Pure.
    const fn is_length(self) -> bool {
        match self {
            Self::Isolated(field) | Self::SharedAsync(field) | Self::SharedThread(field) => {
                matches!(field, ProcessSettingField::MaxDrainTime)
            }
            Self::Workflows(field) => !matches!(field, WorkflowPolicyField::WakeUpCrashLimit),
            Self::ChildProcessStart
            | Self::ClaimLease
            | Self::BeatInterval
            | Self::SelfStopAfter
            | Self::LivenessMargin
            | Self::ShutdownWaitLimit
            | Self::SchedulerCheckInterval => true,
            Self::PrefetchBuffer
            | Self::Queue { .. }
            | Self::LaunchCommand
            | Self::PreloadCommand
            | Self::Cluster(_)
            | Self::MetricsPort => false,
        }
    }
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
    /// in microseconds; for a memory limit: in bytes).
    #[error("it is outside {minimum}..={maximum}")]
    OutsideBound { minimum: u64, maximum: u64 },
    /// The length has a part below a microsecond.
    #[error("it has a part below a microsecond")]
    NotWholeMicroseconds,
    /// The length has a part below a second.
    #[error("it has a part below a second")]
    NotWholeSeconds,
    /// The length is zero, and its field takes a length above zero.
    #[error("it is not above zero")]
    NotAboveZero,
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

/// The parts of the config of a client that its worker manifest is built of,
/// with the parts of the definitions that it reads: the queues (a worker
/// serves every queue of its app) and the cluster settings.
pub(crate) struct WorkerManifestParts<'a> {
    /// The shared modes with a workflow version that runs database steps.
    pub(crate) database_steps: DatabaseStepModes,
    pub(crate) worker: &'a WorkerSettings,
    /// The queues of the definitions, after the check of their numbers.
    pub(crate) queues: &'a [QueueDeclaration],
    pub(crate) database: &'a DatabaseSettings,
    /// The broker config that the check parsed of `database`.
    pub(crate) connect: &'a PostgresConfig,
    pub(crate) app_databases: &'a AppDatabasesManifest,
    pub(crate) scheduler: &'a SchedulerSettings,
    pub(crate) telemetry: &'a TelemetrySettings,
    pub(crate) cluster: &'a ClusterSettingsDeclaration,
}

/// Whether a workflow version of one shared mode lists a database step task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DatabaseStepUse {
    RunsDatabaseSteps,
    RunsNone,
}

/// The database steps of the definitions, for each shared mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DatabaseStepModes {
    pub(crate) shared_async: DatabaseStepUse,
    pub(crate) shared_thread: DatabaseStepUse,
    /// The pool size of the database settings: the most connections for database
    /// steps that a child process takes from the definitions.
    pub(crate) database_pool_size: u32,
}

/// The connections for database steps of each child process of a mode: the ones
/// that `setting` names, or `wake_up_pool`, the size of the pool of the
/// wake-ups, when the definitions run database steps on the mode. Pure.
const fn step_connections_of(
    setting: DatabaseStepConnectionsSetting,
    steps: DatabaseStepUse,
    wake_up_pool: u32,
) -> u32 {
    match (setting, steps) {
        (DatabaseStepConnectionsSetting::PerProcess(connections), _) => connections,
        (DatabaseStepConnectionsSetting::FromDefinitions, DatabaseStepUse::RunsDatabaseSteps) => {
            wake_up_pool
        }
        (DatabaseStepConnectionsSetting::FromDefinitions, DatabaseStepUse::RunsNone) => 0,
    }
}

/// The size of the pool of the wake-ups of a child process with `seats` seats,
/// by the rule `rule` of its mode; 0 for a refused seat count of 0. Pure.
fn wake_up_pool_of(seats: u32, rule: fn(NonZeroU32) -> PoolConnectionCount) -> u32 {
    NonZeroU32::new(seats).map_or(0, |seats| rule(seats).get())
}

/// The refusal of `field` for a value outside `minimum..=maximum`. Pure.
const fn outside(field: WorkerSettingField, minimum: u64, maximum: u64) -> WorkerSettingRefused {
    WorkerSettingRefused {
        field,
        cause: WorkerSettingCause::OutsideBound { minimum, maximum },
    }
}

/// The refusal of `value` of `field` outside `minimum..=maximum`: a length
/// of zero is [`WorkerSettingCause::NotAboveZero`], any other value is
/// [`WorkerSettingCause::OutsideBound`]. Pure.
const fn refused_value(
    field: WorkerSettingField,
    value: u64,
    minimum: u64,
    maximum: u64,
) -> WorkerSettingRefused {
    match (field.is_length(), value) {
        (true, 0) => WorkerSettingRefused {
            field,
            cause: WorkerSettingCause::NotAboveZero,
        },
        (true, _) | (false, _) => outside(field, minimum, maximum),
    }
}

/// `value` as the bounded count (or length in whole units) of `field`. Pure.
///
/// Errors: [`WorkerSettingCause::OutsideBound`] outside `MIN..=MAX`, and
/// [`WorkerSettingCause::NotAboveZero`] for a length of zero.
fn bounded<const MIN: u32, const MAX: u32>(
    value: u64,
    field: WorkerSettingField,
) -> Result<BoundedU32<MIN, MAX>, WorkerSettingRefused> {
    u32::try_from(value)
        .ok()
        .and_then(|value| BoundedU32::try_from(value).ok())
        .ok_or(refused_value(field, value, u64::from(MIN), u64::from(MAX)))
}

/// `value` as the bounded length of `field`. Pure.
///
/// Errors: [`WorkerSettingCause::OutsideBound`] outside `MIN..=MAX`, and
/// [`WorkerSettingCause::NotAboveZero`] for a length of zero.
fn bounded_u64<const MIN: u64, const MAX: u64>(
    value: u64,
    field: WorkerSettingField,
) -> Result<BoundedU64<MIN, MAX>, WorkerSettingRefused> {
    BoundedU64::try_from(value).map_err(|_out_of_bounds| refused_value(field, value, MIN, MAX))
}

/// `length` in whole microseconds. Pure.
///
/// Errors: [`WorkerSettingCause::NotWholeMicroseconds`] for a part below a
/// microsecond; [`WorkerSettingCause::OutsideBound`] above `u64` of them.
fn micros(length: Duration, field: WorkerSettingField) -> Result<u64, WorkerSettingRefused> {
    if !length.subsec_nanos().is_multiple_of(1_000) {
        return Err(WorkerSettingRefused {
            field,
            cause: WorkerSettingCause::NotWholeMicroseconds,
        });
    }
    u64::try_from(length.as_micros()).map_err(|_| outside(field, 0, u64::MAX))
}

/// `length` as the bounded microseconds of `field`. Pure.
fn bounded_micros<const MIN: u64, const MAX: u64>(
    length: Duration,
    field: WorkerSettingField,
) -> Result<BoundedU64<MIN, MAX>, WorkerSettingRefused> {
    bounded_u64(micros(length, field)?, field)
}

/// The value of a core default that converts: each default is inside the
/// bound of its field by its own definition.
fn default_inside<T, E: std::fmt::Display>(converted: Result<T, E>, what: &str) -> T {
    match converted {
        Ok(value) => value,
        Err(refused) => unreachable!("the core default {what} is inside its bound: {refused}"),
    }
}

/// A core default length as the bounded length of its field. Pure.
fn default_bounded_micros<const MIN: u64, const MAX: u64>(
    value: u64,
    what: &str,
) -> BoundedU64<MIN, MAX> {
    match BoundedU64::try_from(value) {
        Ok(bounded) => bounded,
        Err(_out_of_bounds) => {
            unreachable!("the core default {what} ({value}) is inside {MIN}..={MAX}")
        }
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
const CLAIM_RENEW_AGE: Microseconds =
    Microseconds(BoundedU64::from_constant(MAX_CLAIM_RENEW_AGE_MICROS));

/// The recycle count of a child process: runs per child process. Pure.
fn task_limit(
    after: RecycleAfterCount,
    field: WorkerSettingField,
) -> Result<TaskLimit, WorkerSettingRefused> {
    match after {
        RecycleAfterCount::NoLimit => Ok(TaskLimit::NoLimit),
        RecycleAfterCount::Attempts(attempts) => {
            bounded(u64::from(attempts), field).map(|tasks| TaskLimit::Tasks {
                tasks: LimitTasks(tasks),
            })
        }
    }
}

/// The memory limit of a child process, in exact bytes. Pure.
///
/// Errors: [`WorkerSettingCause::OutsideBound`] in bytes for 0 and above
/// [`MAX_MEMORY_LIMIT_BYTES`].
fn memory_limit(
    above: RecycleAboveMemory,
    field: WorkerSettingField,
) -> Result<MemoryLimit, WorkerSettingRefused> {
    match above {
        RecycleAboveMemory::NoLimit => Ok(MemoryLimit::NoLimit),
        RecycleAboveMemory::Bytes(bytes) => {
            BoundedU64::<1, MAX_MEMORY_LIMIT_BYTES>::try_from(bytes)
                .map(|bytes| MemoryLimit::Bytes {
                    bytes: LimitBytes(bytes),
                })
                .map_err(|_| outside(field, 1, MAX_MEMORY_LIMIT_BYTES))
        }
    }
}

/// Adds the refusal of `result` to `refusals` and gives its value, or none
/// when it is refused. Pure.
fn take<T>(
    result: Result<T, WorkerSettingRefused>,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(refused) => {
            if !refusals.contains(&refused) {
                refusals.push(refused);
            }
            None
        }
    }
}

/// The isolated child processes of the settings, with every refused setting
/// of the group in `refusals`. Pure.
fn isolated_of(
    settings: IsolatedProcessesSettings,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<Isolated> {
    let field = WorkerSettingField::Isolated;
    match settings {
        IsolatedProcessesSettings::NoProcesses => Some(Isolated::NoChildren),
        IsolatedProcessesSettings::Processes { count, recycle } => {
            let count = take(
                bounded(u64::from(count), field(ProcessSettingField::Count)),
                refusals,
            );
            let after = take(
                task_limit(
                    recycle.after_count,
                    field(ProcessSettingField::RecycleAfterCount),
                ),
                refusals,
            );
            let above = take(
                memory_limit(
                    recycle.above_memory,
                    field(ProcessSettingField::RecycleAboveMemoryBytes),
                ),
                refusals,
            );
            match (count, after, above) {
                (Some(count), Some(after), Some(above)) => Some(Isolated::Children {
                    count: IsolatedCount(count),
                    recycle: IsolatedRecycleManifest { after, above },
                    pool: ISOLATED_POOL,
                }),
                _ => None,
            }
        }
    }
}

/// The recycle, the drain time and the database step connections
/// `step_connections` of shared child processes, common to both shared modes, with every refusal in
/// `refusals`. Pure.
fn shared_parts(
    settings: &SharedProcessSettings,
    step_connections: u32,
    field: fn(ProcessSettingField) -> WorkerSettingField,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<(
    SharedRecycleManifest,
    MaxDrainTimeMicros,
    DatabaseStepConnections,
)> {
    let RecycleSettings {
        after_count,
        above_memory,
    } = settings.recycle;
    let after = take(
        task_limit(after_count, field(ProcessSettingField::RecycleAfterCount)),
        refusals,
    );
    let above = take(
        memory_limit(
            above_memory,
            field(ProcessSettingField::RecycleAboveMemoryBytes),
        ),
        refusals,
    );
    let drain_field = field(ProcessSettingField::MaxDrainTime);
    let drain_micros = take(
        micros(settings.max_drain_time, drain_field).and_then(|micros| {
            MaxDrainTimeMicros::try_from(micros)
                .map_err(|_| refused_value(drain_field, micros, 1, u64::MAX))
        }),
        refusals,
    );
    let connections = take(
        bounded(
            u64::from(step_connections),
            field(ProcessSettingField::DatabaseStepConnections),
        ),
        refusals,
    );
    match (after, above, drain_micros, connections) {
        (Some(after), Some(above), Some(drain), Some(connections)) => Some((
            SharedRecycleManifest { after, above },
            drain,
            DatabaseStepConnections(connections),
        )),
        _ => None,
    }
}

/// The shared async child processes of the settings, with every refusal in
/// `refusals`. Pure.
fn shared_async_of(
    settings: SharedProcessesSettings,
    steps: DatabaseStepModes,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<SharedAsync> {
    let field = WorkerSettingField::SharedAsync;
    let SharedProcessesSettings::Processes(processes) = settings else {
        return Some(SharedAsync::NoChildren);
    };
    let step_connections = step_connections_of(
        processes.database_step_connections,
        steps.shared_async,
        wake_up_pool_of(processes.seats_per_process, shared_async_pool_connections)
            .min(steps.database_pool_size),
    );
    let parts = shared_parts(&processes, step_connections, field, refusals);
    let count = take(
        bounded(
            u64::from(processes.count),
            field(ProcessSettingField::Count),
        ),
        refusals,
    );
    let seats = take(
        bounded(
            u64::from(processes.seats_per_process),
            field(ProcessSettingField::SeatsPerProcess),
        ),
        refusals,
    );
    let (recycle, max_drain_time_micros, database_step_connections) = parts?;
    Some(SharedAsync::Children {
        count: SharedAsyncCount(count?),
        seats: SharedAsyncSeatCount(seats?),
        recycle,
        pool: SHARED_POOL,
        executor: DefaultExecutor::FromSeats,
        max_drain_time_micros,
        database_step_connections,
    })
}

/// The shared thread child processes of the settings, with every refusal in
/// `refusals`. Pure.
fn shared_thread_of(
    settings: SharedProcessesSettings,
    steps: DatabaseStepModes,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<SharedThread> {
    let field = WorkerSettingField::SharedThread;
    let SharedProcessesSettings::Processes(processes) = settings else {
        return Some(SharedThread::NoChildren);
    };
    let step_connections = step_connections_of(
        processes.database_step_connections,
        steps.shared_thread,
        wake_up_pool_of(processes.seats_per_process, shared_thread_pool_connections)
            .min(steps.database_pool_size),
    );
    let parts = shared_parts(&processes, step_connections, field, refusals);
    let count = take(
        bounded(
            u64::from(processes.count),
            field(ProcessSettingField::Count),
        ),
        refusals,
    );
    let seats = take(
        bounded(
            u64::from(processes.seats_per_process),
            field(ProcessSettingField::SeatsPerProcess),
        ),
        refusals,
    );
    let (recycle, max_drain_time_micros, database_step_connections) = parts?;
    Some(SharedThread::Children {
        count: SharedThreadCount(count?),
        seats: SharedThreadSeatCount(seats?),
        recycle,
        pool: SHARED_POOL,
        max_drain_time_micros,
        database_step_connections,
    })
}

/// The profile of the settings, with every refusal of its section in
/// `refusals`. Pure.
fn profile_of(
    worker: &WorkerSettings,
    steps: DatabaseStepModes,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<WorkerProfileManifest> {
    let drain_field = WorkerSettingField::ShutdownWaitLimit;
    let drain_micros = take(
        micros(worker.shutdown_wait_limit, drain_field).and_then(|micros| {
            DrainTimeoutMicros::try_from(micros)
                .map_err(|_| refused_value(drain_field, micros, 1, super::MAX_DRAIN_TIMEOUT_MICROS))
        }),
        refusals,
    );
    let isolated = isolated_of(worker.isolated, refusals);
    let shared_async = shared_async_of(worker.shared_async, steps, refusals);
    let shared_thread = shared_thread_of(worker.shared_thread, steps, refusals);
    let preload = match &worker.launch.preload {
        PreloadSettings::NoPreload => Preload::NoPreload,
        PreloadSettings::Preload { imports, .. } => match imports {
            PreloadImports::Library => Preload::Library,
            PreloadImports::App => Preload::App,
        },
    };
    match (isolated, shared_async, shared_thread, drain_micros) {
        (Some(isolated), Some(shared_async), Some(shared_thread), Some(drain_timeout_micros)) => {
            Some(WorkerProfileManifest {
                isolated,
                shared_async,
                shared_thread,
                pool: ParentPoolManifest {
                    max_size: PoolMaxSize::FromSeats,
                },
                claim: ClaimLimitsManifest {
                    per_queue_per_pass: TaskLimit::NoLimit,
                    claimed_per_worker: TaskLimit::NoLimit,
                },
                drain_timeout_micros,
                preload,
                parent_cpu: worker.parent_cpu,
            })
        }
        _ => None,
    }
}

/// The scheduler choice of the settings: the check interval as whole
/// seconds from 1 to 60, with its refusal in `refusals`.
///
/// Errors: [`WorkerSettingCause::NotWholeSeconds`] for a part below a
/// second; [`WorkerSettingCause::OutsideBound`], in seconds, outside 1 to 60.
fn scheduler_of(
    settings: &SchedulerSettings,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<SchedulerChoice> {
    let field = WorkerSettingField::SchedulerCheckInterval;
    let SchedulerSettings::RunScheduler { check_interval } = settings else {
        return Some(SchedulerChoice::NoScheduler);
    };
    if check_interval.subsec_nanos() != 0 {
        refusals.push(WorkerSettingRefused {
            field,
            cause: WorkerSettingCause::NotWholeSeconds,
        });
        return None;
    }
    let seconds = take(bounded(check_interval.as_secs(), field), refusals)?;
    Some(SchedulerChoice::RunScheduler {
        check_interval_seconds: SchedulerCheckIntervalSeconds(seconds),
    })
}

/// The refusals of the scheduler choice of `settings`: none for no scheduler
/// and for a check interval of whole seconds from 1 to 60. A process with no
/// worker has a scheduler choice too, so the check reads it on its own.
/// Pure.
pub(crate) fn scheduler_refusals(settings: &SchedulerSettings) -> Vec<WorkerSettingRefused> {
    let mut refusals = Vec::new();
    let _choice = scheduler_of(settings, &mut refusals);
    refusals
}

/// The wake-up settings of the recovery section: the policy, or the core
/// defaults of a worker of no workflow, with every refusal in `refusals`.
fn wake_up_micros(
    workflows: WorkflowPolicySettings,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<(WakeUpCrashLimitChoice, u64, u64, u64)> {
    let field = WorkerSettingField::Workflows;
    match workflows {
        WorkflowPolicySettings::NoPolicy => {
            let defaults = RecoveryConfig::default();
            Some((
                WakeUpCrashLimitChoice::NotSet,
                defaults.wake_up_time_limit_micros,
                defaults.wake_up_time_slice_micros,
                defaults.wake_up_linger_micros,
            ))
        }
        WorkflowPolicySettings::Policy {
            wake_up_crash_limit,
            wake_up_time_limit,
            wake_up_time_slice,
            linger,
        } => {
            let crash = take(
                bounded(
                    u64::from(wake_up_crash_limit),
                    field(WorkflowPolicyField::WakeUpCrashLimit),
                ),
                refusals,
            );
            let limit = take(
                micros(
                    wake_up_time_limit,
                    field(WorkflowPolicyField::WakeUpTimeLimit),
                ),
                refusals,
            );
            let slice = take(
                micros(
                    wake_up_time_slice,
                    field(WorkflowPolicyField::WakeUpTimeSlice),
                ),
                refusals,
            );
            let linger = take(micros(linger, field(WorkflowPolicyField::Linger)), refusals);
            Some((
                WakeUpCrashLimitChoice::Limit {
                    limit: WakeUpCrashLimit(crash?),
                },
                limit?,
                slice?,
                linger?,
            ))
        }
    }
}

/// The beat interval and the self-stop time of a worker, as the rule that
/// orders them reads them.
pub(crate) enum BeatAndSelfStopAfter {
    /// Both settings are inside their bounds.
    Both {
        beat: BeatIntervalMicros,
        self_stop: SelfStopAfterMicros,
    },
    /// At least one of the two is refused: the refusal is listed, and the
    /// order of the two is not read.
    SomeRefused,
}

/// The beat interval and the self-stop time of `worker`, with each refused
/// one in `refusals`. Pure.
fn beat_and_self_stop_of(
    worker: &WorkerSettings,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> BeatAndSelfStopAfter {
    let beat = take(
        bounded_micros(worker.beat_interval, WorkerSettingField::BeatInterval),
        refusals,
    );
    let self_stop = take(
        bounded_micros(worker.self_stop_after, WorkerSettingField::SelfStopAfter),
        refusals,
    );
    match (beat, self_stop) {
        (Some(beat), Some(self_stop)) => BeatAndSelfStopAfter::Both {
            beat: BeatIntervalMicros(beat),
            self_stop: SelfStopAfterMicros(self_stop),
        },
        (None, _) | (_, None) => BeatAndSelfStopAfter::SomeRefused,
    }
}

/// The recovery section of the settings, with every refusal of its section
/// in `refusals`. Pure.
fn recovery_of(
    worker: &WorkerSettings,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<RecoveryManifest> {
    use WorkerSettingField as F;
    let wake_up = wake_up_micros(worker.workflows, refusals);
    let field = WorkerSettingField::Workflows;
    let defaults = RecoveryConfig::default();
    let beat_and_self_stop = beat_and_self_stop_of(worker, refusals);
    let liveness = take(
        bounded_micros(worker.liveness_margin, F::LivenessMargin),
        refusals,
    );
    let claim_lease = take(bounded_micros(worker.claim_lease, F::ClaimLease), refusals);
    let shutdown = take(
        bounded_micros(worker.shutdown_wait_limit, F::ShutdownWaitLimit),
        refusals,
    );
    let (crash, limit, slice, linger) = wake_up?;
    let BeatAndSelfStopAfter::Both { beat, self_stop } = beat_and_self_stop else {
        return None;
    };
    let (limit, slice, linger) = match crash {
        WakeUpCrashLimitChoice::NotSet => (
            WakeUpTimeLimitMicros(default_bounded_micros(limit, "wake-up time limit")),
            WakeUpTimeSliceMicros(default_bounded_micros(slice, "wake-up time slice")),
            WakeUpLingerMicros(default_bounded_micros(linger, "wake-up linger")),
        ),
        WakeUpCrashLimitChoice::Limit { .. } => {
            let limit = take(
                bounded_u64(limit, field(WorkflowPolicyField::WakeUpTimeLimit)),
                refusals,
            )
            .map(WakeUpTimeLimitMicros);
            let slice = take(
                bounded_u64(slice, field(WorkflowPolicyField::WakeUpTimeSlice)),
                refusals,
            )
            .map(WakeUpTimeSliceMicros);
            let linger = take(
                bounded_u64(linger, field(WorkflowPolicyField::Linger)),
                refusals,
            )
            .map(WakeUpLingerMicros);
            (limit?, slice?, linger?)
        }
    };
    Some(RecoveryManifest {
        beat_interval_micros: beat,
        self_stop_after_micros: self_stop,
        liveness_margin_micros: LivenessMarginMicros(liveness?),
        claim_lease_micros: ClaimLeaseMicros(claim_lease?),
        shutdown_wait_limit_micros: ShutdownWaitLimitMicros(shutdown?),
        wake_up_crash_limit: crash,
        wake_up_time_limit_micros: limit,
        wake_up_time_slice_micros: slice,
        wake_up_linger_micros: linger,
        check_interval_micros: CheckIntervalMicros(default_bounded_micros(
            defaults.check_interval_micros,
            "check interval",
        )),
        worker_state_snapshot_interval_micros: SnapshotIntervalMicros(default_bounded_micros(
            defaults.worker_state_snapshot_interval_micros,
            "snapshot interval",
        )),
    })
}

/// The served queues: the queues of the definitions, in their order, with
/// every refusal in `refusals`. Pure.
fn queues_of(
    queues: &[QueueDeclaration],
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<Queues> {
    let mut manifests = Vec::with_capacity(queues.len());
    for (position, queue) in queues.iter().enumerate() {
        let field = |field| WorkerSettingField::Queue { position, field };
        let priority_field = field(QueueSettingField::Priority);
        let priority = u64::try_from(queue.priority)
            .map_err(|_| outside(priority_field, 1, u64::from(MAX_PRIORITY.unsigned_abs())))
            .and_then(|priority| bounded(priority, priority_field));
        let priority = take(priority, refusals);
        let cap_field = field(QueueSettingField::Cap);
        let cap = match queue.permit_limit {
            None => Some(QueueConcurrency::NoLimit),
            Some(limit) => {
                let converted = u64::try_from(limit)
                    .map_err(|_| outside(cap_field, 1, u64::from(i32::MAX.unsigned_abs())))
                    .and_then(|limit| bounded(limit, cap_field));
                take(converted, refusals).map(|limit| QueueConcurrency::Tasks {
                    tasks: QueueConcurrencyLimit(limit),
                })
            }
        };
        if let (Some(priority), Some(cap)) = (priority, cap) {
            manifests.push(CustomQueueManifest {
                name: queue.name.clone(),
                priority: QueuePriority(priority),
                max_concurrency: cap,
            });
        }
    }
    match manifests.len() == queues.len() {
        true => Some(Queues::Custom { queues: manifests }),
        false => None,
    }
}

/// The prefetch buffer and claim lease of `worker`, with every refusal in
/// `refusals`. Pure.
fn claim_fields(
    worker: &WorkerSettings,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<(ClaimCount, ClaimLease)> {
    let prefetch = take(
        bounded(
            u64::from(worker.prefetch_buffer),
            WorkerSettingField::PrefetchBuffer,
        ),
        refusals,
    );
    let lease = take(
        bounded_micros(worker.claim_lease, WorkerSettingField::ClaimLease),
        refusals,
    );
    Some((
        ClaimCount(prefetch?),
        ClaimLease::Microseconds {
            micros: Microseconds(lease?),
        },
    ))
}

/// The claim section of the settings, with the cluster cap of the
/// definitions and every refusal in `refusals`. Pure.
fn claim_of(
    worker: &WorkerSettings,
    queues: &[QueueDeclaration],
    cluster: &ClusterSettingsDeclaration,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<WorkerClaimManifest> {
    let cap_field = WorkerSettingField::Cluster(ClusterSettingField::ClusterCap);
    let queues = queues_of(queues, refusals);
    let fields = claim_fields(worker, refusals);
    let cap = match cluster.cluster_cap {
        None => Some(ClusterWideCap::NoLimit),
        Some(cap) => {
            let converted = u64::try_from(cap.limit)
                .map_err(|_| outside(cap_field, 1, u64::from(i32::MAX.unsigned_abs())))
                .and_then(|limit| bounded(limit, cap_field));
            take(converted, refusals).map(|limit| ClusterWideCap::Tasks {
                tasks: LimitTasks(limit),
            })
        }
    };
    match (queues, fields, cap) {
        (Some(queues), Some((prefetch_buffer, claim_lease)), Some(cluster_wide_cap)) => {
            Some(WorkerClaimManifest {
                queues,
                prefetch_buffer,
                claim_lease,
                max_claim_renew_age_micros: CLAIM_RENEW_AGE,
                cluster_wide_cap,
            })
        }
        _ => None,
    }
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
/// defaults of the retention passes, with every refusal in `refusals`. Pure.
fn retention_of(
    cluster: &ClusterSettingsDeclaration,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<RetentionManifest> {
    let defaults = RetentionConfig::default();
    let snapshots = take(
        window_days(
            cluster.worker_snapshot_days,
            ClusterSettingField::WorkerSnapshots,
        ),
        refusals,
    );
    let incidents = take(
        window_days(
            cluster.incident_record_days,
            ClusterSettingField::IncidentRecords,
        ),
        refusals,
    );
    let requests = take(
        window_days(
            cluster.request_record_days,
            ClusterSettingField::RepeatRecords,
        ),
        refusals,
    );
    Some(RetentionManifest {
        worker_snapshot_days: snapshots?,
        incident_record_days: incidents?,
        request_record_days: requests?,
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
/// Errors: [`WorkerSettingCause::NotUtf8`] for a part that is not UTF-8 (one
/// refusal of the command setting for every bad part together).
fn command_of(
    command: &ChildCommand,
    field: WorkerSettingField,
) -> Result<ChildCommandManifest, WorkerSettingRefused> {
    let not_utf8 = || WorkerSettingRefused {
        field,
        cause: WorkerSettingCause::NotUtf8,
    };
    let program = command.program.as_os_str().to_str().ok_or_else(not_utf8)?;
    let mut args = Vec::with_capacity(command.args.len());
    for arg in &command.args {
        args.push(arg.as_os_str().to_str().ok_or_else(not_utf8)?.to_owned());
    }
    Ok(ChildCommandManifest {
        program: program.to_owned(),
        args,
    })
}

/// How each child process starts, with every refusal in `refusals`. Pure.
fn launch_of(
    launch: &ChildLaunchSettings,
    start: ChildProcessStartSettings,
    refusals: &mut Vec<WorkerSettingRefused>,
) -> Option<ChildLaunchManifest> {
    let start_field = WorkerSettingField::ChildProcessStart;
    let command = take(
        command_of(&launch.command, WorkerSettingField::LaunchCommand),
        refusals,
    );
    let preload = match &launch.preload {
        PreloadSettings::NoPreload => Some(PreloadLaunch::NoPreloadProgram),
        PreloadSettings::Preload { command, .. } => take(
            command_of(command, WorkerSettingField::PreloadCommand),
            refusals,
        )
        .map(|command| PreloadLaunch::Command { command }),
    };
    let start_hook = match start {
        ChildProcessStartSettings::NoStart => Some(ChildStartHookManifest::NoStartHook),
        ChildProcessStartSettings::Within(limit) => take(
            micros(limit, start_field).and_then(|limit_micros| {
                ChildStartHookMicros::try_from(limit_micros)
                    .map_err(|_| refused_value(start_field, limit_micros, 1, u64::MAX))
            }),
            refusals,
        )
        .map(|max_duration_micros| ChildStartHookManifest::StartHook {
            max_duration_micros,
        }),
    };
    Some(ChildLaunchManifest {
        command: command?,
        preload: preload?,
        program: launch.program.clone(),
        log_level: launch.log_level,
        start_hook: start_hook?,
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
        pool_timeout_micros: connect.pool_timeout,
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

/// The claim section of a worker as the check reads it.
pub(crate) enum ClaimSection {
    /// Built of the settings and of the queues and the cluster settings of
    /// the definitions.
    Built(WorkerClaimManifest),
    /// Every setting of the claim section that is refused is listed. The
    /// section is not built: one of its settings, or the definitions that
    /// it reads, is refused.
    Refused(Vec<WorkerSettingRefused>),
    /// The queues or the cluster settings of the definitions are refused,
    /// and every setting of the claim section is inside its bound: the
    /// definitions rules report the definitions, and the section, which
    /// reads them, is not built.
    DefinitionsRefused,
}

/// The sections of the worker manifest that the rules of the check read,
/// each built on its own: a refused section does not hide the problems of
/// another, and refused definitions hide no section or setting problem.
/// Every refused setting inside a section is listed.
pub(crate) struct WorkerSections {
    pub(crate) profile: Result<WorkerProfileManifest, Vec<WorkerSettingRefused>>,
    pub(crate) recovery: Result<RecoveryManifest, Vec<WorkerSettingRefused>>,
    /// The two settings of the recovery section that a rule orders, read on
    /// their own: a refusal of another setting of the section does not hide
    /// the order of these two.
    pub(crate) beat_and_self_stop: BeatAndSelfStopAfter,
    pub(crate) claim: ClaimSection,
    /// The refusals of the sections that no rule reads: the retention
    /// windows, the launch and the scheduler.
    pub(crate) other_refusals: Vec<WorkerSettingRefused>,
}

impl WorkerSections {
    /// Every section of `worker`. `definitions` is the queues and the
    /// cluster settings of the definitions after their parse, or none when
    /// the parse refused them; `steps` is the database steps of the
    /// definitions. Pure.
    pub(crate) fn of(
        worker: &WorkerSettings,
        scheduler: &SchedulerSettings,
        definitions: Option<(&[QueueDeclaration], &ClusterSettingsDeclaration)>,
        steps: DatabaseStepModes,
    ) -> Self {
        let (claim, retention) = match definitions {
            None => {
                let mut own_refusals = Vec::new();
                let _fields = claim_fields(worker, &mut own_refusals);
                let claim = match own_refusals.is_empty() {
                    true => ClaimSection::DefinitionsRefused,
                    false => ClaimSection::Refused(own_refusals),
                };
                (claim, Ok(()))
            }
            Some((queues, cluster)) => {
                let mut claim_refusals = Vec::new();
                let claim = match claim_of(worker, queues, cluster, &mut claim_refusals) {
                    Some(claim) => ClaimSection::Built(claim),
                    None => ClaimSection::Refused(claim_refusals),
                };
                let mut retention_refusals = Vec::new();
                let retention = match retention_of(cluster, &mut retention_refusals) {
                    Some(_retention) => Ok(()),
                    None => Err(retention_refusals),
                };
                (claim, retention)
            }
        };
        let mut launch_refusals = Vec::new();
        let launch = match launch_of(
            &worker.launch,
            worker.child_process_start,
            &mut launch_refusals,
        ) {
            Some(_launch) => Ok(()),
            None => Err(launch_refusals),
        };
        let mut scheduler_refusals = Vec::new();
        let scheduler_choice = match scheduler_of(scheduler, &mut scheduler_refusals) {
            Some(_scheduler) => Ok(()),
            None => Err(scheduler_refusals),
        };
        let mut other_refusals = Vec::new();
        for section in [retention, launch, scheduler_choice] {
            if let Err(refused) = section {
                other_refusals.extend(refused);
            }
        }
        let mut profile_refusals = Vec::new();
        let profile = match profile_of(worker, steps, &mut profile_refusals) {
            Some(profile) => Ok(profile),
            None => Err(profile_refusals),
        };
        let mut recovery_refusals = Vec::new();
        let recovery = match recovery_of(worker, &mut recovery_refusals) {
            Some(recovery) => Ok(recovery),
            None => Err(recovery_refusals),
        };
        // The refusals of the two settings are listed by `recovery_of`.
        let beat_and_self_stop = beat_and_self_stop_of(worker, &mut Vec::new());
        Self {
            profile,
            recovery,
            beat_and_self_stop,
            claim,
            other_refusals,
        }
    }

    /// Every refused setting once: the refusals of the profile, the
    /// recovery, the claim, then the others; a setting that two sections
    /// read (the shutdown wait limit) is listed with its first refusal.
    /// Pure.
    pub(crate) fn refusals(&self) -> Vec<WorkerSettingRefused> {
        let mut listed: Vec<WorkerSettingRefused> = Vec::new();
        let mut add = |refusals: &[WorkerSettingRefused]| {
            for refused in refusals {
                if !listed.iter().any(|seen| seen.field == refused.field) {
                    listed.push(*refused);
                }
            }
        };
        if let Err(refusals) = &self.profile {
            add(refusals);
        }
        if let Err(refusals) = &self.recovery {
            add(refusals);
        }
        if let ClaimSection::Refused(refusals) = &self.claim {
            add(refusals);
        }
        add(&self.other_refusals);
        listed
    }
}

/// The first refusal of a section, in the order of the section. Pure.
fn first_refusal(mut refusals: Vec<WorkerSettingRefused>) -> WorkerSettingRefused {
    refusals.swap_remove(0)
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
        let mut profile_refusals = Vec::new();
        let profile = profile_of(worker, parts.database_steps, &mut profile_refusals)
            .ok_or_else(|| first_refusal(profile_refusals))?;
        let mut recovery_refusals = Vec::new();
        let recovery = recovery_of(worker, &mut recovery_refusals)
            .ok_or_else(|| first_refusal(recovery_refusals))?;
        let mut claim_refusals = Vec::new();
        let claim = claim_of(worker, parts.queues, parts.cluster, &mut claim_refusals)
            .ok_or_else(|| first_refusal(claim_refusals))?;
        let mut retention_refusals = Vec::new();
        let retention = retention_of(parts.cluster, &mut retention_refusals)
            .ok_or_else(|| first_refusal(retention_refusals))?;
        let mut launch_refusals = Vec::new();
        let launch = launch_of(
            &worker.launch,
            worker.child_process_start,
            &mut launch_refusals,
        )
        .ok_or_else(|| first_refusal(launch_refusals))?;
        let mut scheduler_refusals = Vec::new();
        let scheduler = scheduler_of(parts.scheduler, &mut scheduler_refusals)
            .ok_or_else(|| first_refusal(scheduler_refusals))?;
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
            recovery,
            claim,
            retention,
            payload: payload_default(),
            idempotency_key_horizon: default_inside(
                KeyHorizon::from_micros(KEY_HORIZON_MIN_MICROS),
                "key horizon",
            ),
            handlers: EventHandlers::NoHandlers,
            worker_ended_spans: match &parts.telemetry.otlp_trace {
                OtlpEndpoint::Off => WorkerEndedSpans::NoSpans,
                OtlpEndpoint::Endpoint(endpoint) => WorkerEndedSpans::MakeSpans {
                    endpoint: endpoint.clone(),
                },
            },
            child_launch: launch,
            app_databases: parts.app_databases.clone(),
            scheduler,
        })
    }
}

#[cfg(test)]
mod tests;
