//! The typed manifest that a client passes to the core to run one worker.
//!
//! One manifest holds everything the worker needs: the database settings,
//! every worker profile of the app with the profile that the start asks for,
//! the queues and claim settings of the app, the recovery, retention and
//! payload settings of the worker's loops (`sections`), the
//! execution class and the declared error codes of each registered task,
//! the event handlers of the app and the worker-ended span switch (which
//! decide the handler child), how a child and the preload process start,
//! the app databases that the app declares (the worker relays the outbox of
//! each separate one) and whether the process runs the scheduler. The
//! client resolves its
//! user config (Pydantic in Python) into it; the core picks and checks the
//! profile ([`select_worker_profile`]), so one resolver serves every client.
//! A client that holds the core's `AppConfig` builds the sections that the
//! config gives with [`config_sections`].
//!
//! As the producer manifest ([`crate::manifest`]), it holds values only: no
//! field has a default, and an unknown field is refused. A manifest that the
//! parser refuses is a defect of the client; the refusal names the field
//! path and never a value.
//!
//! The JSON form of each choice is an object with a `kind` key whose value is
//! the variant name in SCREAMING_SNAKE_CASE: `{"kind": "TASKS", "tasks": 100}`.
//! A length of time is a whole number of microseconds.

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::client::config::OtlpEndpointText;
use crate::core::config::app_databases::AppDatabasesManifest;
use crate::core::config::bounded::{BoundedU32, BoundedU64};
use crate::core::config::no_member_after_the_tag;
use crate::core::config::socket::{TcpKeepalivesConfig, TcpUserTimeoutConfig};
use crate::core::config::worker_profile::{
    input, select_worker_profile, ChildPreload, ClaimLimits, DatabaseStepConnectionCount,
    DrainTimeout, ExecutorThreadCount, ExecutorThreadsSetting, IsolatedChildCount,
    IsolatedChildren, IsolatedPool, IsolatedRecycle, IsolatedSetting, MemoryBytes,
    MemoryLimitSetting, ParentCpu, ParentPool, PoolConnectionCount, PoolMinSize, PoolSize,
    PoolSizeSetting, ProfileRequest, ProfileSelectionRefused, SelectedProfile,
    SharedAsyncChildCount, SharedAsyncChildren, SharedAsyncSeats, SharedAsyncSetting, SharedPool,
    SharedRecycle, SharedThreadChildCount, SharedThreadChildren, SharedThreadSeats,
    SharedThreadSetting, TaskCount, TaskLimitSetting, WorkerProfile, MAX_DRAIN_TIMEOUT,
    MAX_TASK_LIMIT,
};
use crate::core::history::identity::key_horizon::KeyHorizon;
use crate::core::PostgresConfig;
use crate::events::EventTypeName;
use crate::manifest::{
    parse_manifest, DatabaseUrl, ManifestRefused, PoolIdleClose, PoolRecycle, SendManifest,
    SessionDatabase, WholeMicroseconds,
};
use crate::manifest_schema::{IntBound, ItemType, ManifestValue, ValueType};
use crate::telemetry::listen::{ListenAddress, ListenHost, ListenPort};
use crate::worker::executor::protocol::{MAX_EVENT_HANDLERS, MAX_HANDLER_NAME_CHARS};
use crate::worker::scheduler::service::{MAX_CHECK_INTERVAL_SECONDS, MIN_CHECK_INTERVAL_SECONDS};

/// The one worker manifest version this core reads.
pub const WORKER_MANIFEST_VERSION: u32 = 1;

/// The shortest drain timeout of the manifest, in microseconds.
pub const MIN_DRAIN_TIMEOUT_MICROS: u64 = 1;

/// The longest drain timeout, in microseconds: [`MAX_DRAIN_TIMEOUT`].
pub const MAX_DRAIN_TIMEOUT_MICROS: u64 = MAX_DRAIN_TIMEOUT.as_micros() as u64;

/// The lowest priority of a custom queue (Python `CustomQueueConfig.priority`,
/// 1 first and 100 last).
pub const MAX_QUEUE_PRIORITY: u32 = 100;

/// A count of the manifest: the bounded config type `$inner` as a Python
/// `int`, with the name `$bound` of its Python constants. The bounds are the
/// ones of `$inner`, so they have one definition.
macro_rules! bounded_count {
    ($(#[$attr:meta])* $name:ident($inner:ty) as $bound:literal) => {
        $(#[$attr])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub $inner);

        impl ManifestValue for $name {
            const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
                name: $bound,
                min: <$inner>::SMALLEST.get() as u64,
                max: <$inner>::LARGEST.get() as u64,
            });
        }
    };
}

bounded_count!(
    /// A task count of a limit: 1 to `MAX_TASK_LIMIT`.
    LimitTasks(TaskCount) as "TASK_LIMIT"
);
bounded_count!(
    /// A memory limit of one child in bytes.
    LimitBytes(MemoryBytes) as "MEMORY_LIMIT_BYTES"
);
bounded_count!(
    /// Isolated children of a profile.
    IsolatedCount(IsolatedChildCount) as "ISOLATED_CHILDREN"
);
bounded_count!(
    /// Shared async children of a profile.
    SharedAsyncCount(SharedAsyncChildCount) as "SHARED_ASYNC_CHILDREN"
);
bounded_count!(
    /// Seats of one shared async child.
    SharedAsyncSeatCount(SharedAsyncSeats) as "SHARED_ASYNC_SEATS"
);
bounded_count!(
    /// Shared thread children of a profile.
    SharedThreadCount(SharedThreadChildCount) as "SHARED_THREAD_CHILDREN"
);
bounded_count!(
    /// Seats of one shared thread child.
    SharedThreadSeatCount(SharedThreadSeats) as "SHARED_THREAD_SEATS"
);
bounded_count!(
    /// The most connections of a pool of one process.
    ChildPoolConnections(PoolConnectionCount) as "CHILD_POOL_CONNECTIONS"
);
bounded_count!(
    /// Connections that a child pool keeps open.
    ChildPoolMinSize(PoolMinSize) as "CHILD_POOL_MIN_SIZE"
);
bounded_count!(
    /// Per-child connection count for database steps (0 disables).
    DatabaseStepConnections(DatabaseStepConnectionCount) as "DATABASE_STEP_CONNECTIONS"
);
bounded_count!(
    /// Threads of the default executor of a shared async child.
    DefaultExecutorThreadCount(ExecutorThreadCount) as "DEFAULT_EXECUTOR_THREADS"
);
bounded_count!(
    /// A count that the claim function takes as a Postgres `integer`: 0 to
    /// `MAX_TASK_LIMIT`.
    ClaimCount(BoundedU32<0, MAX_TASK_LIMIT>) as "CLAIM_COUNT"
);
bounded_count!(
    /// The most RUNNING tasks of one queue: 0 to `MAX_TASK_LIMIT`; 0 pauses
    /// the claims of the queue.
    QueueConcurrencyLimit(BoundedU32<0, MAX_TASK_LIMIT>) as "QUEUE_CONCURRENCY"
);
bounded_count!(
    /// The priority of a custom queue: 1 is claimed first, 100 last.
    QueuePriority(BoundedU32<1, MAX_QUEUE_PRIORITY>) as "QUEUE_PRIORITY"
);
bounded_count!(
    /// A length above zero in whole microseconds.
    Microseconds(BoundedU64<1, { u64::MAX }>) as "MICROSECONDS"
);

mod config_sections;
mod sections;
mod settings;

pub use config_sections::{
    config_sections, ConfigField, ConfigSections, CustomQueueField, FieldSegment,
    ManifestBoundRefused, PayloadField, RecoveryField, RefusedValue, RetentionField,
};
pub use sections::{
    BeatIntervalMicros, CheckIntervalMicros, ClaimLeaseMicros, ClusterWindowDays, DeleteBatchSize,
    LivenessMarginMicros, MaintenanceIntervalSeconds, PayloadBytes, PayloadLimit, PayloadManifest,
    QueueRetention, RecoveryManifest, RetentionManifest, RetentionPeriodDays, SelfStopAfterMicros,
    ShutdownWaitLimitMicros, SnapshotIntervalMicros, SweepIntervalSeconds, WakeUpCrashLimit,
    WakeUpCrashLimitChoice, WakeUpLingerMicros, WakeUpTimeLimitMicros, WakeUpTimeSliceMicros,
    MAX_PAYLOAD_BYTES,
};
pub(crate) use settings::{
    scheduler_refusals, BeatAndSelfStopAfter, ClaimSection, DatabaseStepModes, DatabaseStepUse,
    WorkerManifestParts, WorkerSections, WorkerSettingCause, WorkerSettingField,
    WorkerSettingRefused,
};

/// The manifest version. Only the parser constructs it, and it accepts only
/// [`WORKER_MANIFEST_VERSION`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct WorkerManifestVersion(u32);

impl WorkerManifestVersion {
    /// The version this core reads.
    pub const CURRENT: Self = Self(WORKER_MANIFEST_VERSION);

    pub const fn get(self) -> u32 {
        self.0
    }
}

impl TryFrom<u32> for WorkerManifestVersion {
    type Error = String;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        match value {
            WORKER_MANIFEST_VERSION => Ok(Self(value)),
            other => Err(format!(
                "worker manifest version {other} is not supported; this core reads version \
                 {WORKER_MANIFEST_VERSION}"
            )),
        }
    }
}

impl From<WorkerManifestVersion> for u32 {
    fn from(version: WorkerManifestVersion) -> Self {
        version.0
    }
}

impl ManifestValue for WorkerManifestVersion {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "MANIFEST_VERSION",
        min: WORKER_MANIFEST_VERSION as u64,
        max: WORKER_MANIFEST_VERSION as u64,
    });
}

/// How long a stopping worker waits for running tasks, in microseconds:
/// [`MIN_DRAIN_TIMEOUT_MICROS`] to [`MAX_DRAIN_TIMEOUT_MICROS`] (Python `WorkerProfile.drain_timeout`,
/// above 0 and at most 24 hours).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct DrainTimeoutMicros(u64);

impl DrainTimeoutMicros {
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The drain timeout of the config.
    pub fn drain_timeout(self) -> DrainTimeout {
        match DrainTimeout::try_from(Duration::from_micros(self.0)) {
            Ok(timeout) => timeout,
            Err(refused) => unreachable!(
                "a parsed drain timeout of {} microseconds is above 0 and at most 24 hours: {refused}",
                self.0
            ),
        }
    }
}

impl TryFrom<u64> for DrainTimeoutMicros {
    type Error = String;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            MIN_DRAIN_TIMEOUT_MICROS..=MAX_DRAIN_TIMEOUT_MICROS => Ok(Self(value)),
            _ => Err(format!(
                "a drain timeout must be from {MIN_DRAIN_TIMEOUT_MICROS} to {MAX_DRAIN_TIMEOUT_MICROS} \
microseconds"
            )),
        }
    }
}

impl From<DrainTimeoutMicros> for u64 {
    fn from(timeout: DrainTimeoutMicros) -> Self {
        timeout.0
    }
}

impl ManifestValue for DrainTimeoutMicros {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "DRAIN_TIMEOUT_MICROS",
        min: MIN_DRAIN_TIMEOUT_MICROS,
        max: MAX_DRAIN_TIMEOUT_MICROS,
    });
}

/// The manifest of a worker process.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct WorkerManifest {
    /// Always `WORKER_MANIFEST_VERSION`, the one version this core reads.
    pub manifest_version: WorkerManifestVersion,
    pub database: WorkerDatabaseManifest,
    pub send: SendManifest,
    /// Every worker profile of the app, by name. The core checks all of them,
    /// as AppConfig validation does, not only the one that the worker runs.
    pub profiles: BTreeMap<String, WorkerProfileManifest>,
    /// The profile that the start asks for (`perennial worker --profile`).
    pub profile: ProfileRequest,
    /// The metrics endpoint that the start asks for (the `Telemetry` metrics
    /// port of the selected Worker): a field of the process, not of the
    /// app's config.
    pub metrics_endpoint: MetricsEndpoint,
    pub claim: WorkerClaimManifest,
    pub recovery: RecoveryManifest,
    pub retention: RetentionManifest,
    pub payload: PayloadManifest,
    /// The app's idempotency key horizon (`AppConfig.idempotency_key_horizon`),
    /// in microseconds. The worker sends no keyed task; the field keeps the
    /// worker's app config whole.
    pub idempotency_key_horizon: KeyHorizon,
    /// The event handlers of the app. The worker starts its handler child
    /// when the app has one, or when `worker_ended_spans` is `MAKE_SPANS`.
    pub handlers: EventHandlers,
    /// Whether the handler child makes the span of each attempt that the
    /// worker ended.
    pub worker_ended_spans: WorkerEndedSpans,
    pub child_launch: ChildLaunchManifest,
    /// The app databases that the app declares, by name; empty when it
    /// declares none (API `Perennial.create(..., app_databases=...)`). The
    /// worker relays the outbox of each separate one.
    pub app_databases: AppDatabasesManifest,
    /// Whether the process runs the scheduler (API
    /// `Perennial.create(..., scheduler=...)`).
    pub scheduler: SchedulerChoice,
}

/// The wait between two ticks of the scheduler, in whole seconds: the
/// bounds of the scheduler service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchedulerCheckIntervalSeconds(
    pub BoundedU32<MIN_CHECK_INTERVAL_SECONDS, MAX_CHECK_INTERVAL_SECONDS>,
);

impl ManifestValue for SchedulerCheckIntervalSeconds {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "SCHEDULER_CHECK_INTERVAL_SECONDS",
        min: MIN_CHECK_INTERVAL_SECONDS as u64,
        max: MAX_CHECK_INTERVAL_SECONDS as u64,
    });
}

/// Whether the worker process runs the scheduler beside its loops. Several
/// schedulers never fire a fire time twice.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SchedulerChoice {
    /// The process runs the scheduler: one tick, then one every
    /// `check_interval_seconds` while no schedule is left due.
    RunScheduler {
        check_interval_seconds: SchedulerCheckIntervalSeconds,
    },
    /// The process runs no scheduler.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoScheduler,
}

/// The handler name that the manifest refuses. It was the `handler` label
/// value of a name outside the declared handlers; the rule stays until the
/// handler manifest changes.
const REFUSED_HANDLER_NAME: &str = "(unknown)";

/// The name of one event handler: 1 to [`MAX_HANDLER_NAME_CHARS`]
/// characters, and not `(unknown)`, the `handler` label value of a name
/// outside the declared handlers. It is the value of the `handler` label of
/// the handler's metrics. Only the parser constructs it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct HandlerNameText(String);

impl HandlerNameText {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for HandlerNameText {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let fallback = REFUSED_HANDLER_NAME;
        match (value.chars().count(), value == fallback) {
            (0, _) => Err("a handler name is empty".to_owned()),
            (_, true) => Err(format!(
                "a handler name is {fallback}, the label value of a name outside the declared \
                 handlers"
            )),
            (count, false) if count > MAX_HANDLER_NAME_CHARS => Err(format!(
                "a handler name has {count} characters; the most is {MAX_HANDLER_NAME_CHARS}"
            )),
            (_, false) => Ok(Self(value)),
        }
    }
}

impl From<HandlerNameText> for String {
    fn from(name: HandlerNameText) -> Self {
        name.0
    }
}

impl ManifestValue for HandlerNameText {
    const VALUE_TYPE: ValueType = ValueType::Str;
}

/// One event handler of the app.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct HandlerManifest {
    /// The name of the handler: the value of the `handler` label of
    /// the handler errors and handler dropped metrics. Each name is once in the
    /// manifest.
    pub name: HandlerNameText,
    /// The one event type that the handler takes.
    pub event_type: EventTypeName,
}

/// The event handlers of an app: 1 to [`MAX_EVENT_HANDLERS`] handlers,
/// each name once. Only the parser constructs it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<HandlerManifest>", into = "Vec<HandlerManifest>")]
pub struct HandlerList(Vec<HandlerManifest>);

impl HandlerList {
    /// The handlers, in the order of the manifest.
    pub fn handlers(&self) -> &[HandlerManifest] {
        &self.0
    }
}

impl TryFrom<Vec<HandlerManifest>> for HandlerList {
    type Error = String;

    fn try_from(handlers: Vec<HandlerManifest>) -> Result<Self, Self::Error> {
        match handlers.len() {
            0 => {
                return Err(
                    "the list of handlers is empty; an app with no handler is NO_HANDLERS"
                        .to_owned(),
                )
            }
            count if count > MAX_EVENT_HANDLERS => {
                return Err(format!(
                    "the app has {count} handlers; the most is {MAX_EVENT_HANDLERS}"
                ))
            }
            _ => {}
        }
        match first_repeated_name(&handlers) {
            Some(index) => Err(format!(
                "handler {index} has the name of an earlier handler; each name is once"
            )),
            None => Ok(Self(handlers)),
        }
    }
}

/// The position of the first handler whose name an earlier handler has.
/// Pure.
fn first_repeated_name(handlers: &[HandlerManifest]) -> Option<usize> {
    let mut names = std::collections::HashSet::with_capacity(handlers.len());
    handlers
        .iter()
        .position(|handler| !names.insert(handler.name.as_str()))
}

impl From<HandlerList> for Vec<HandlerManifest> {
    fn from(list: HandlerList) -> Self {
        list.0
    }
}

impl ManifestValue for HandlerList {
    const VALUE_TYPE: ValueType = ValueType::List(ItemType::Named("HandlerManifest"));
}

/// The event handlers that the app registered.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum EventHandlers {
    /// The handlers of the app, each with its name and the event type that
    /// it takes. The worker sends its handler child the events of these
    /// types only.
    Handlers { handlers: HandlerList },
    /// The app registered no event handler. A member after the tag is
    /// refused.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoHandlers,
}

/// Whether the handler child makes a span for each attempt that the worker
/// ended (a timeout kill, a crash, a blocked loop, a lost child). The child
/// of such an attempt is gone, so the span that it opened never ends.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum WorkerEndedSpans {
    /// The handler child makes these spans and exports them over OTLP to
    /// `endpoint`. The worker starts it also when the app has no handler, and
    /// sends it a `worker_ended_span` frame for each such attempt.
    MakeSpans {
        /// The OTLP trace endpoint URL.
        endpoint: OtlpEndpointText,
    },
    /// No span of an attempt that the worker ended.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoSpans,
}

/// The metrics endpoint of a worker process. There is no default address:
/// the `Telemetry` metrics endpoint of its app turns it on and names its
/// address.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum MetricsEndpoint {
    /// Serve the worker metrics and the health probes on `host`:`port`.
    ListenAddress {
        /// A host name or an IP address; an IPv6 address without brackets.
        host: ListenHost,
        port: ListenPort,
    },
    /// No metrics endpoint.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoMetricsEndpoint,
}

impl MetricsEndpoint {
    /// The endpoint on `address`. Pure.
    pub fn of_address(address: ListenAddress) -> Self {
        let (host, port) = address.into_parts();
        Self::ListenAddress { host, port }
    }
}

/// The connection settings of a worker. The pool of the worker process
/// holds the resolved pool of its profile with no overflow; the size and the
/// overflow of the app's pool do not apply to a worker.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct WorkerDatabaseManifest {
    /// The URL of the worker process and of each child.
    pub database_url: DatabaseUrl,
    pub session_database: SessionDatabase,
    /// Ping a pooled connection before use in every pool but the pool of the
    /// worker process, for example the pool that task code in a child sends
    /// through (`PostgresConfig.pool_pre_ping`).
    pub pool_pre_ping: bool,
    /// The same rule for the pool of the worker process
    /// (`PostgresConfig.worker_pool_pre_ping`).
    pub worker_pool_pre_ping: bool,
    /// The longest a checkout waits for a free connection, in whole
    /// microseconds; 0 does not wait.
    pub pool_timeout_micros: WholeMicroseconds,
    pub pool_recycle: PoolRecycle,
    /// When every pool of the worker and of its children closes an idle
    /// connection.
    pub pool_idle_close: PoolIdleClose,
    /// Log every statement through the log bridge.
    pub echo: bool,
    /// TCP keepalives of every core connection.
    pub tcp_keepalives: TcpKeepalivesConfig,
    /// TCP user timeout of every core connection.
    pub tcp_user_timeout: TcpUserTimeoutConfig,
}

/// A limit on a number of tasks.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum TaskLimit {
    /// A limit of `tasks` tasks.
    Tasks { tasks: LimitTasks },
    /// No limit on the number of tasks.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoLimit,
}

/// A limit on the resident memory (RSS) of a child.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum MemoryLimit {
    /// A limit of `bytes` bytes of RSS.
    Bytes { bytes: LimitBytes },
    /// No limit on the RSS of a child.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoLimit,
}

/// The most connections of a pool whose size can follow the seats.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum PoolMaxSize {
    /// A pool of at most `connections` connections.
    Connections { connections: ChildPoolConnections },
    /// The size follows the seats (`core::config::child_sizing`).
    #[serde(deserialize_with = "no_member_after_the_tag")]
    FromSeats,
}

/// The threads of the default executor of a shared async child.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum DefaultExecutor {
    /// A default executor of `threads` threads.
    Threads { threads: DefaultExecutorThreadCount },
    /// The threads follow the seats of the child (`core::config::child_sizing`).
    #[serde(deserialize_with = "no_member_after_the_tag")]
    FromSeats,
}

/// When the worker replaces an isolated child with a new one.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct IsolatedRecycleManifest {
    /// Replace a child after it completes this many tasks.
    pub after: TaskLimit,
    /// Replace a child when its own RSS reaches this limit.
    pub above: MemoryLimit,
}

/// When the worker replaces a shared child with a new one.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct SharedRecycleManifest {
    /// Replace a child after it completes this many tasks in the child process.
    pub after: TaskLimit,
    /// Replace a child when its own RSS reaches this limit in bytes.
    pub above: MemoryLimit,
}

/// The connection pool that each isolated child opens.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct IsolatedPoolManifest {
    /// Connections that the pool keeps open.
    pub min_size: ChildPoolMinSize,
    /// The most connections of the pool.
    pub max_size: ChildPoolConnections,
    /// Check each connection when a write takes it from the pool.
    pub pre_ping: bool,
}

/// The connection pool that each shared child opens. Its seats share it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct SharedPoolManifest {
    /// Connections that the pool keeps open.
    pub min_size: ChildPoolMinSize,
    pub max_size: PoolMaxSize,
    /// Check each connection when a write takes it from the pool.
    pub pre_ping: bool,
}

/// The isolated children of a profile.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum Isolated {
    /// `count` children; each runs one task at a time in its own process.
    Children {
        count: IsolatedCount,
        recycle: IsolatedRecycleManifest,
        pool: IsolatedPoolManifest,
    },
    /// The profile starts no isolated children.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoChildren,
}

/// Largest shared-child `max_drain_time_micros` accepted by the manifest.
pub const MAX_DRAIN_TIME_MICROS: u64 = u64::MAX;

/// The most time that a draining shared child runs before the worker kills
/// it, in microseconds: `1..=MAX_DRAIN_TIME_MICROS`. Required: it has no
/// built-in value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct MaxDrainTimeMicros(NonZeroU64);

impl MaxDrainTimeMicros {
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    pub const fn non_zero(self) -> NonZeroU64 {
        self.0
    }
}

impl TryFrom<u64> for MaxDrainTimeMicros {
    type Error = String;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        NonZeroU64::new(value)
            .map(Self)
            .ok_or_else(|| "max_drain_time_micros must be at least 1 microsecond".to_owned())
    }
}

impl From<MaxDrainTimeMicros> for u64 {
    fn from(value: MaxDrainTimeMicros) -> Self {
        value.0.get()
    }
}

impl ManifestValue for MaxDrainTimeMicros {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "MAX_DRAIN_TIME_MICROS",
        min: 1,
        max: MAX_DRAIN_TIME_MICROS,
    });
}

/// The shared async children of a profile.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SharedAsync {
    /// `count` children; each runs up to `seats` async tasks at once on one
    /// event loop.
    Children {
        count: SharedAsyncCount,
        seats: SharedAsyncSeatCount,
        recycle: SharedRecycleManifest,
        pool: SharedPoolManifest,
        executor: DefaultExecutor,
        max_drain_time_micros: MaxDrainTimeMicros,
        database_step_connections: DatabaseStepConnections,
    },
    /// The profile starts no shared async children.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoChildren,
}

/// The shared thread children of a profile.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum SharedThread {
    /// `count` children; each runs up to `seats` blocking tasks at once, each
    /// on a thread of its own.
    Children {
        count: SharedThreadCount,
        seats: SharedThreadSeatCount,
        recycle: SharedRecycleManifest,
        pool: SharedPoolManifest,
        max_drain_time_micros: MaxDrainTimeMicros,
        database_step_connections: DatabaseStepConnections,
    },
    /// The profile starts no shared thread children.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoChildren,
}

/// The connection pool of the worker process, with no overflow.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct ParentPoolManifest {
    pub max_size: PoolMaxSize,
}

/// Limits on the tasks that the worker claims.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct ClaimLimitsManifest {
    /// The most tasks that one claim pass takes from one queue.
    pub per_queue_per_pass: TaskLimit,
    /// The most CLAIMED tasks that the worker holds.
    pub claimed_per_worker: TaskLimit,
}

/// What a preload parent imports before it forks children (Linux only).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Preload {
    /// Library code only. Each child imports the app itself.
    Library,
    /// Library and app. Children share module state from the app's import.
    App,
    /// No preload parent. Every child starts with `exec`.
    NoPreload,
}

/// The settings of one worker, every value given.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct WorkerProfileManifest {
    pub isolated: Isolated,
    pub shared_async: SharedAsync,
    pub shared_thread: SharedThread,
    /// The connection pool of the worker process.
    pub pool: ParentPoolManifest,
    pub claim: ClaimLimitsManifest,
    /// How long a stopping worker waits for running tasks, in microseconds.
    pub drain_timeout_micros: DrainTimeoutMicros,
    pub preload: Preload,
    pub parent_cpu: ParentCpu,
}

/// The most RUNNING tasks of one custom queue.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum QueueConcurrency {
    /// At most `tasks` RUNNING tasks. The check of the queues refuses 0
    /// (`CapOfZero`); a queue pause stops the claims of a queue.
    Tasks { tasks: QueueConcurrencyLimit },
    /// No limit of the queue; the worker and cluster limits still apply.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoLimit,
}

/// One custom queue of the app.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct CustomQueueManifest {
    pub name: String,
    pub priority: QueuePriority,
    pub max_concurrency: QueueConcurrency,
}

/// The queues of the app. A worker serves
/// every queue of the app.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum Queues {
    /// The custom queues, in the order of the config.
    Custom { queues: Vec<CustomQueueManifest> },
    /// The one queue `default`.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    Default,
}

/// The lease of a claim.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum ClaimLease {
    /// The app sets no lease: the worker uses its default lease.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    WorkerDefault,
    /// A lease of `micros` microseconds.
    Microseconds { micros: Microseconds },
}

/// The most RUNNING tasks of the cluster.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum ClusterWideCap {
    /// At most `tasks` RUNNING tasks over every worker.
    Tasks { tasks: LimitTasks },
    /// No limit of the cluster.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoLimit,
}

/// The queue and claim settings of the app, which every worker of it shares.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct WorkerClaimManifest {
    pub queues: Queues,
    /// Tasks that a worker claims past its seats (`AppConfig.prefetch_buffer`);
    /// 0 is the hard cap mode.
    pub prefetch_buffer: ClaimCount,
    pub claim_lease: ClaimLease,
    /// The oldest CLAIMED task whose lease the worker renews, in microseconds
    /// (`AppConfig.max_claim_renew_age_micros`).
    pub max_claim_renew_age_micros: Microseconds,
    pub cluster_wide_cap: ClusterWideCap,
}

/// The program that starts each child and its first arguments, the
/// interpreter flags included. The core appends the descriptor number of
/// the child's socket and the worker pid.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct ChildCommandManifest {
    pub program: String,
    pub args: Vec<String>,
}

/// How the preload process of a worker starts (Linux). A profile whose
/// `preload` is `LIBRARY` or `APP` runs it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum PreloadLaunch {
    /// The program and its first arguments. The core appends the descriptor
    /// number of the preload's socket, the worker pid and the preload mode
    /// (`library` or `app`).
    Command { command: ChildCommandManifest },
    /// The child program has no preload process: every child starts with
    /// `exec`.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoPreloadProgram,
}

/// What a child runs.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum ChildProgram {
    /// A Python child: it imports the app before it reports ready.
    /// `app_locator` is `module:attribute` or a file path; `imports` are the
    /// task modules; `sys_path_roots` go first on `sys.path`;
    /// `parent_sys_path` and `parent_argv` are the `sys.path` and `sys.argv`
    /// of the worker process.
    Python {
        app_locator: String,
        imports: Vec<String>,
        sys_path_roots: Vec<String>,
        parent_sys_path: Vec<String>,
        parent_argv: Vec<String>,
    },
    /// The app program started again in child mode; its tasks are compiled in.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    Host,
}

/// The log level of the worker and its children (`perennial worker --log-level`).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkerLogLevel {
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

/// How each child of the worker starts. The children connect with the
/// `database_url` of the database section.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(deny_unknown_fields)]
pub struct ChildLaunchManifest {
    pub command: ChildCommandManifest,
    pub preload: PreloadLaunch,
    pub program: ChildProgram,
    pub log_level: WorkerLogLevel,
    /// The start hook that each child runs before it takes work, with its
    /// time limit (the worker's child process start), or none.
    pub start_hook: ChildStartHookManifest,
}

/// Largest start hook time limit accepted by the manifest, in microseconds:
/// the `u64` of the init frame.
pub const MAX_CHILD_START_HOOK_MICROS: u64 = u64::MAX;

/// The time limit of a child's start hook, in microseconds:
/// `1..=MAX_CHILD_START_HOOK_MICROS`. Required with a hook: it has no built-in
/// value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct ChildStartHookMicros(NonZeroU64);

impl ChildStartHookMicros {
    pub const fn non_zero(self) -> NonZeroU64 {
        self.0
    }
}

impl TryFrom<u64> for ChildStartHookMicros {
    type Error = String;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        NonZeroU64::new(value)
            .map(Self)
            .ok_or_else(|| "max_duration_micros must be at least 1 microsecond".to_owned())
    }
}

impl From<ChildStartHookMicros> for u64 {
    fn from(value: ChildStartHookMicros) -> Self {
        value.0.get()
    }
}

impl ManifestValue for ChildStartHookMicros {
    const VALUE_TYPE: ValueType = ValueType::Int(IntBound {
        name: "MAX_CHILD_START_HOOK_MICROS",
        min: 1,
        max: MAX_CHILD_START_HOOK_MICROS,
    });
}

/// Whether each child runs a start hook before it takes work.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, perennial_core_derive::ManifestSchema,
)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum ChildStartHookManifest {
    /// Each child runs the app's start hook, for at most `max_duration_micros`.
    StartHook {
        max_duration_micros: ChildStartHookMicros,
    },
    /// The children run no start hook.
    #[serde(deserialize_with = "no_member_after_the_tag")]
    NoStartHook,
}

/// Parse a worker manifest from its JSON text.
///
/// Pure: no I/O. Refuses unknown fields, missing fields, values outside
/// their bounds and every manifest version but [`WORKER_MANIFEST_VERSION`].
/// It does not check the profiles: [`WorkerManifest::selected_profile`]
/// does.
pub fn parse_worker_manifest(text: &str) -> Result<WorkerManifest, ManifestRefused> {
    parse_manifest(text)
}

/// Parse a set of worker profiles from its JSON text: an object of
/// [`WorkerProfileManifest`] by profile name, the form of the `profiles`
/// member of a worker manifest. The Python live check sends it
/// (`check_handle_worker_connections`); the worker manifest that holds the
/// same profiles is not built for a check.
///
/// Pure: no I/O. Refuses unknown fields, missing fields and values outside
/// their bounds, as [`parse_worker_manifest`] does for the member. It does
/// not check the set: AppConfig validation did.
pub fn parse_worker_profiles(
    text: &str,
) -> Result<BTreeMap<String, WorkerProfile>, ManifestRefused> {
    let manifests: BTreeMap<String, WorkerProfileManifest> = parse_manifest(text)?;
    Ok(manifests
        .iter()
        .map(|(name, profile)| (name.clone(), profile.to_profile()))
        .collect())
}

impl WorkerManifest {
    /// Every profile of the manifest as the config type, by name. Pure.
    pub fn profile_set(&self) -> BTreeMap<String, WorkerProfile> {
        self.profiles
            .iter()
            .map(|(name, profile)| (name.clone(), profile.to_profile()))
            .collect()
    }

    /// Every profile of the manifest in the config form, by name: the form
    /// that `AppConfig.worker_profiles` holds, with the same values. Pure.
    pub fn config_profiles(&self) -> BTreeMap<String, input::WorkerProfile> {
        self.profile_set()
            .into_iter()
            .map(|(name, profile)| (name, input::WorkerProfile::from(profile)))
            .collect()
    }

    /// The profile that the worker runs: the profile set is checked as
    /// AppConfig validation checks it, then the request picks one
    /// ([`select_worker_profile`]). Pure.
    ///
    /// Errors: [`ProfileSelectionRefused`], which names every refusal of the
    /// set, a missing request or an unknown name.
    pub fn selected_profile(&self) -> Result<SelectedProfile, ProfileSelectionRefused> {
        select_worker_profile(
            &self.profile_set(),
            &self.profile,
            self.claim.prefetch_buffer.0.get(),
        )
    }

    /// The broker config of the worker process that runs `selected`: a pool
    /// of the resolved worker pool with no overflow and the worker pre-ping
    /// (`PostgresConfig::worker_process_config`). Pure.
    pub fn worker_process_config(&self, selected: &SelectedProfile) -> PostgresConfig {
        self.app_broker_config(selected)
            .worker_process_config(NonZeroU32::from(selected.profile.resolved_parent_pool()))
    }

    /// The broker config of the app's connection settings, with the
    /// resolved worker pool of `selected` and no overflow, and the pre-ping
    /// of every pool but the worker's (`PostgresConfig.pool_pre_ping`). The
    /// children's connection settings and the runner heartbeat pool read it.
    /// Pure.
    pub fn app_broker_config(&self, selected: &SelectedProfile) -> PostgresConfig {
        let database = &self.database;
        let session_database = match &database.session_database {
            SessionDatabase::SameAsDatabaseUrl => crate::core::SessionDatabase::SameAsDatabaseUrl,
            SessionDatabase::Separate { url } => crate::core::SessionDatabase::Separate {
                url: url.expose().to_owned(),
            },
        };
        PostgresConfig {
            database_url: database.database_url.expose().to_owned(),
            session_database,
            pool_pre_ping: database.pool_pre_ping,
            worker_pool_pre_ping: database.worker_pool_pre_ping,
            // `worker_process_config` replaces both with the worker pool.
            pool_size: selected.profile.resolved_parent_pool().get(),
            max_overflow: 0,
            retain_rerun_input_default: self.send.retain_rerun_input_default,
            pool_timeout: database.pool_timeout_micros,
            pool_recycle: database.pool_recycle,
            pool_idle_close: database.pool_idle_close,
            echo: database.echo,
            tcp_keepalives: database.tcp_keepalives.into(),
            tcp_user_timeout: database.tcp_user_timeout.into(),
        }
    }
}

impl TaskLimit {
    fn setting(self) -> TaskLimitSetting {
        match self {
            Self::Tasks { tasks } => TaskLimitSetting::TaskLimit { tasks: tasks.0 },
            Self::NoLimit => TaskLimitSetting::NoTaskLimit {},
        }
    }
}

impl MemoryLimit {
    fn setting(self) -> MemoryLimitSetting {
        match self {
            Self::Bytes { bytes } => MemoryLimitSetting::MemoryLimit { bytes: bytes.0 },
            Self::NoLimit => MemoryLimitSetting::NoMemoryLimit {},
        }
    }
}

impl PoolMaxSize {
    fn setting(self) -> PoolSizeSetting {
        match self {
            Self::Connections { connections } => PoolSizeSetting::PoolSize {
                connections: connections.0,
            },
            Self::FromSeats => PoolSizeSetting::PoolSizeFromSeats {},
        }
    }
}

impl DefaultExecutor {
    fn setting(self) -> ExecutorThreadsSetting {
        match self {
            Self::Threads { threads } => {
                ExecutorThreadsSetting::ExecutorThreads { threads: threads.0 }
            }
            Self::FromSeats => ExecutorThreadsSetting::ExecutorThreadsFromSeats {},
        }
    }
}

impl SharedRecycleManifest {
    fn setting(self) -> SharedRecycle {
        SharedRecycle {
            after: self.after.setting(),
            above: self.above.setting(),
        }
    }
}

impl SharedPoolManifest {
    fn setting(self) -> SharedPool {
        SharedPool {
            min_size: self.min_size.0,
            max_size: self.max_size.setting(),
            pre_ping: self.pre_ping,
        }
    }
}

impl Isolated {
    fn setting(self) -> IsolatedSetting {
        match self {
            Self::Children {
                count,
                recycle,
                pool,
            } => IsolatedSetting::IsolatedChildren(IsolatedChildren {
                count: count.0,
                recycle: IsolatedRecycle {
                    after: recycle.after.setting(),
                    above: recycle.above.setting(),
                },
                pool: IsolatedPool {
                    min_size: pool.min_size.0,
                    max_size: PoolSize::new(pool.max_size.0),
                    pre_ping: pool.pre_ping,
                },
            }),
            Self::NoChildren => IsolatedSetting::NoIsolatedChildren {},
        }
    }
}

impl SharedAsync {
    fn setting(self) -> SharedAsyncSetting {
        match self {
            Self::Children {
                count,
                seats,
                recycle,
                pool,
                executor,
                max_drain_time_micros,
                database_step_connections,
            } => SharedAsyncSetting::SharedAsyncChildren(SharedAsyncChildren {
                count: count.0,
                seats: seats.0,
                recycle: recycle.setting(),
                pool: pool.setting(),
                executor: executor.setting(),
                max_drain_time_micros: max_drain_time_micros.non_zero(),
                database_step_connections: database_step_connections.0,
            }),
            Self::NoChildren => SharedAsyncSetting::NoSharedAsyncChildren {},
        }
    }
}

impl SharedThread {
    fn setting(self) -> SharedThreadSetting {
        match self {
            Self::Children {
                count,
                seats,
                recycle,
                pool,
                max_drain_time_micros,
                database_step_connections,
            } => SharedThreadSetting::SharedThreadChildren(SharedThreadChildren {
                count: count.0,
                seats: seats.0,
                recycle: recycle.setting(),
                pool: pool.setting(),
                max_drain_time_micros: max_drain_time_micros.non_zero(),
                database_step_connections: database_step_connections.0,
            }),
            Self::NoChildren => SharedThreadSetting::NoSharedThreadChildren {},
        }
    }
}

impl Preload {
    fn setting(self) -> ChildPreload {
        match self {
            Self::Library => ChildPreload::Library,
            Self::App => ChildPreload::App,
            Self::NoPreload => ChildPreload::NoPreload,
        }
    }
}

impl WorkerProfileManifest {
    /// The profile as the config type. Every value is in its bounds, so the
    /// mapping is total. Pure.
    pub fn to_profile(&self) -> WorkerProfile {
        WorkerProfile {
            isolated: self.isolated.setting(),
            shared_async: self.shared_async.setting(),
            shared_thread: self.shared_thread.setting(),
            pool: ParentPool {
                max_size: self.pool.max_size.setting(),
            },
            claim: ClaimLimits {
                per_queue_per_pass: self.claim.per_queue_per_pass.setting(),
                claimed_per_worker: self.claim.claimed_per_worker.setting(),
            },
            drain_timeout: self.drain_timeout_micros.drain_timeout(),
            preload: self.preload.setting(),
            parent_cpu: self.parent_cpu,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
