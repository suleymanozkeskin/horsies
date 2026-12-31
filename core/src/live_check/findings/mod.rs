//! The live check (`check_live`): this build's definitions against the live
//! database.
//!
//! It reads and never writes. It finds problems that a deploy of this build
//! would cause:
//! - a workflow version that the database holds with open runs and this build
//!   does not declare;
//! - a signal that an open run awaits and this build does not declare;
//! - a task that a version with open runs waits on or hooks, and this build
//!   does not declare;
//! - a graph version with runs that wait to be built, which this build does
//!   not declare as a graph;
//! - a definition that a registration of this build would refuse, so that no
//!   worker of it could start: a changed run limit, a task with another limit,
//!   a workflow of another form, a workflow version with other settings, run
//!   hooks or wait edges, a schedule name that data or another schedule set
//!   owns;
//! - a run limit whose live `max_open` differs from this build's seed;
//! - a stored task result that the app's codec cannot decode, and a stored
//!   outcome that does not fit the type of this build (of the newest values of
//!   each owner);
//! - a data schedule whose stored input does not fit the type of this build,
//!   and an open graph run with a pending child whose graph this build would
//!   build in another shape;
//! - a separate app database that has no outbox table, or is the Perennial
//!   database;
//! - a worker whose connections, with the relays of the separate app
//!   databases, exceed a server's usable connections;
//! - a shared lock table too small for the live workers and the batches;
//! - a live worker that registered other options of a task, other cluster
//!   settings or other schedules of the schedule set than this build declares;
//! - a route (a queue and an execution class) that holds waiting work and that
//!   no live worker serves.
//!
//! A problem is a finding; a failed read is an error. Neither changes the
//! database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};

mod host_values;
pub(crate) mod oldest_transaction;
mod problems;
mod registry;
mod registry_conflicts;
mod routes;
mod samples;
mod schedule_sets;
mod servers;
mod settings;
mod workers;

pub use problems::{live_problems_of, live_problems_of_all, LiveSites};
pub use registry_conflicts::RegistryConflict;
pub use schedule_sets::ScheduleSetDifferences;

use crate::check::CheckText;
use perennial_core_db::db::CorePool;
use perennial_core_durable::host::{AppCode, StoredValueOwner};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::config::AppConfig;
use perennial_core_model::core::declarations::RunLimitScope;
use perennial_core_model::core::value_codec::{ValueCodec, ValueCodecError};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::installation::{
    read_installation_on, InstallationQueryFailure, RecordedInstallation,
};
use perennial_core_store::broker::ops::refused_calls::{
    read_refused_calls, RefusedCallsError, RefusedHeldCalls,
};
use perennial_core_store::broker::ops::server_settings::{
    IsolationNotReadCommitted, SynchronousCommit,
};
use perennial_core_store::broker::ops::value_compression::PglzCause;
use perennial_core_store::broker::outbox::AppOutbox;
use perennial_core_store::broker::registries::RegistrationRequest;
use perennial_core_store::broker::task_placements::FoundBy;
#[cfg(test)]
pub use servers::{LOCK_ENTRIES_PER_WAKE_UP_SEAT, LOCK_ENTRIES_PER_WORKER_BASE};
use uuid::Uuid;

use perennial_core_model::core::keys::MatchKeyRule;
use perennial_core_worker::worker::connection_fit::{
    AppDatabaseRelayConnections, ServerAddress, WorkerWorkloadKind,
};

/// The most findings one check reports; the rest of that check are not
/// listed.
pub const FINDINGS_PER_CHECK_MAXIMUM: usize = 100;

/// The most open runs one finding counts.
pub const OPEN_RUN_COUNT_MAXIMUM: usize = 100_000;

/// The most stored values a caller may ask one check to decode.
pub const DECODE_SAMPLE_MAXIMUM: usize = 10_000;

/// How many stored values the codec check decodes when the call names no
/// sample: v9 `check_live()` takes none, so the client call passes this one.
pub const DEFAULT_DECODE_SAMPLE: usize = 100;

/// How many stored values the codec check decodes: 1 to
/// [`DECODE_SAMPLE_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeSample(usize);

/// The sample size is outside 1 to [`DECODE_SAMPLE_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the decode sample is 1..={DECODE_SAMPLE_MAXIMUM} values, got {requested}")]
pub struct DecodeSampleOutOfRange {
    pub requested: usize,
}

impl DecodeSample {
    /// The sample of `values` stored values.
    ///
    /// Errors: [`DecodeSampleOutOfRange`].
    pub const fn new(values: usize) -> Result<Self, DecodeSampleOutOfRange> {
        match values >= 1 && values <= DECODE_SAMPLE_MAXIMUM {
            true => Ok(Self(values)),
            false => Err(DecodeSampleOutOfRange { requested: values }),
        }
    }

    pub const fn values(self) -> usize {
        self.0
    }
}

/// A separate app database that the app declares, connected for the check.
pub struct SeparateAppDatabaseConnection {
    pub database: AppDatabaseName,
    pub outbox: AppOutbox,
    /// A pool on the app database.
    pub pool: CorePool,
    pub server: ServerAddress,
    /// The connections that one worker opens to it for its relay.
    pub relay: AppDatabaseRelayConnections,
}

/// What the check reads besides the Perennial database.
pub struct LiveCheckInputs<'a> {
    /// What this build registers.
    pub declared: &'a RegistrationRequest,
    pub config: &'a AppConfig,
    /// What the workers of this build serve: it sets the child pools that
    /// count as connections.
    pub workload: WorkerWorkloadKind,
    /// The app's codec; `None`: no custom codec.
    pub codec: Option<&'a dyn ValueCodec>,
    pub sample: DecodeSample,
    pub separate_databases: &'a [SeparateAppDatabaseConnection],
    /// The code of the app: its stored value type checks and its graph builders.
    pub host: &'a AppCode,
    /// The wake-up time limit that the workers of this build run with.
    pub wake_up_time_limit: WakeUpTimeLimit,
}

use crate::check::WakeUpTimeLimit;

/// Why a commit does not wait for a synchronous standby.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SynchronousReplicationGap {
    /// `synchronous_standby_names` names no standby.
    NoStandbyNames,
    /// A standby is named, and `synchronous_commit` makes a commit not wait for it.
    CommitDoesNotWait { commit: SynchronousCommit },
}

/// Why the attempts of a task run alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AloneBecause {
    /// The engine found it, in this task run.
    Found { by: FoundBy, run: Uuid },
    /// An operator set it, with this reason.
    SetByOperator { reason: String },
}

/// What a problem of a deploy is about, one variant per problem.
#[derive(Debug)]
pub enum LiveFinding {
    /// The database holds a version with open runs that this build does not
    /// declare.
    VersionDroppedWithOpenRuns {
        workflow: String,
        version: i16,
        open_runs: u64,
    },
    /// An open run awaits a signal that this build does not declare.
    SignalRemovedWhileAwaited {
        workflow: String,
        signal: String,
        awaiting_runs: u64,
    },
    /// The registry holds another match key rule of a signal than this build
    /// declares: another build registered it.
    SignalMatchKeyRuleDiffers {
        workflow: String,
        signal: String,
        stored: MatchKeyRule,
        declared: MatchKeyRule,
    },
    /// A version with open runs waits on or hooks a task that this build does
    /// not declare.
    TaskRemovedWhileReferenced {
        task: String,
        workflow: String,
        version: i16,
        reference: TaskReference,
    },
    /// Runs of a graph version wait to be built, and this build does not
    /// declare the version as a graph.
    GraphBuilderRemoved {
        workflow: String,
        version: i16,
        unbuilt_runs: u64,
    },
    /// The live `max_open` of a run limit differs from this build's seed.
    RunLimitMaxOpenDiffersFromSeed {
        limit: String,
        live_max_open: i32,
        seed_max_open: i32,
    },
    /// A sampled stored result cannot be decoded with the app's codec.
    ValueCodecCannotDecode {
        task_run_id: uuid::Uuid,
        cause: ValueCodecError,
    },
    /// The separate app database is the Perennial database.
    SeparateDatabaseIsEngineDatabase { database: AppDatabaseName },
    /// The separate app database has no outbox table.
    AppOutboxTableMissing { database: AppDatabaseName },
    /// The separate app database could not be checked.
    AppDatabaseUnreadable {
        database: AppDatabaseName,
        cause: String,
    },
    /// One worker of a profile opens more connections to a server than the
    /// server allows.
    ConnectionBudgetExceeded {
        profile: String,
        server: String,
        needed: u64,
        usable: u32,
        formula: String,
    },
    /// The connection limit of a server could not be read: its budget was
    /// not compared.
    ConnectionLimitUnreadable { server: String, cause: String },
    /// The shared lock table is smaller than the live workers and the batches
    /// need.
    SharedLockTableSmallForBatches {
        needed: u64,
        table_entries: u64,
        other_apps_margin: u32,
    },
    /// A route holds waiting tasks or workflow wake-ups, and no live worker
    /// serves its queue with its execution class. The work waits until a
    /// worker that serves the route starts.
    WaitingWorkOnUnservedRoute {
        queue: String,
        execution: perennial_core_model::core::task::ExecutionMode,
    },
    /// A route holds waiting tasks or workflow wake-ups, and live workers
    /// serve its queue with its execution class, but none currently has any
    /// serving capacity (all seats are down).
    WaitingWorkOnRouteWithNoCapacity {
        queue: String,
        execution: perennial_core_model::core::task::ExecutionMode,
        workers: usize,
    },
    /// A commit does not wait for a synchronous standby: it is not replicated
    /// before it is acknowledged.
    SynchronousReplicationOff { cause: SynchronousReplicationGap },
    /// A transaction that names no level does not run at READ COMMITTED.
    ServerDefaultIsolationNotReadCommitted { level: IsolationNotReadCommitted },
    /// Long stored values are compressed with pglz, not with lz4.
    ValueCompressionWithoutLz4 { cause: PglzCause },
    /// The server does not end idle transactions.
    IdleTransactionTimeoutOff,
    /// The server ends idle transactions only after the wake-up time limit or
    /// later.
    IdleTransactionTimeoutNotBelowWakeUpTimeLimit {
        idle_timeout: std::time::Duration,
        wake_up_time_limit: std::time::Duration,
    },
    /// The connections go through a transaction pooler, and the server ends no
    /// statement: one whose caller waits no more can keep its connection.
    StatementTimeoutOff,
    /// The connections go through a transaction pooler, and its sessions have `lacking` with
    /// other values than the core needs, a planner setting among them.
    PooledSessionLacksPlannerSettings {
        lacking: Vec<perennial_core_db::db::OtherSetting>,
    },
    /// The server of a URL of the app is not local, and its connections do not verify it.
    DatabaseServerIdentityNotVerified {
        server: perennial_core_operations::client_calls::server_identity::UnverifiedServer,
    },
    /// A live worker registered a task with another execution mode than this
    /// build declares.
    WorkersDisagreeOnTaskMode {
        task: String,
        registered_mode_code: Option<i16>,
        declared_mode: Option<perennial_core_model::core::task::execution::ExecutionMode>,
        registered_by: i32,
    },
    /// A live worker registered a task with another queue or other options than
    /// this build declares.
    WorkersDisagreeOnTaskQueueOrOptions {
        task: String,
        queue_differs: bool,
        options_differ: bool,
        registered_by: i32,
    },
    /// A live worker registered other cluster settings than this build
    /// declares.
    WorkersDisagreeOnClusterSettings {
        fields: Vec<&'static str>,
        registered_by: i32,
    },
    /// A live worker registered other schedules of the schedule set than this
    /// build declares.
    WorkersDisagreeOnSchedules {
        schedule_set: String,
        differences: ScheduleSetDifferences,
        registered_by: i32,
    },
    /// A live worker killed a child process and saw no exit.
    ChildProcessExitNotSeen { worker_id: i32, child_pid: i32 },
    /// The relay of an app database on a live worker should listen and has no
    /// LISTEN now: it polls.
    AppDatabaseRelayWithoutListen {
        worker_id: i32,
        database: String,
        /// Since when: the start of the worker, or the lost connection.
        since: DateTime<Utc>,
    },
    /// Task runs wait for a task whose registering worker is dead.
    TaskRunsWithoutLiveWorker { task: String, task_runs: u64 },
    /// Each attempt of a shared task runs alone.
    TaskRunsAlone {
        task: String,
        because: AloneBecause,
        since: DateTime<Utc>,
    },
    /// Held calls were refused at their apply in a recent window.
    HeldCallsRefused { refused: RefusedHeldCalls },
    /// A registration of this build would meet a conflict with the registry.
    RegistryConflict(RegistryConflict),
    /// The outbox table of the separate app database is not the table of this
    /// build.
    AppOutboxSchemaOld {
        database: AppDatabaseName,
        detail: String,
    },
    /// The outbox table of the separate app database belongs to another Perennial
    /// installation.
    AppOutboxOfAnotherInstallation {
        database: AppDatabaseName,
        detail: String,
    },
    /// A stored outcome does not fit the type of this build.
    StoredOutcomeTypeChanged {
        owner: StoredValueOwner,
        run_id: uuid::Uuid,
        reader: StoredValueReader,
        detail: CheckText,
    },
    /// The stored input of a code schedule does not fit the type of this
    /// build.
    ScheduleStoredInputDoesNotFit { schedule: String, detail: CheckText },
    /// An open graph run with a pending child has another graph shape than
    /// this build's builder gives for its input.
    BuilderWithPendingChildChanged {
        workflow: String,
        version: i16,
        workflow_run_id: uuid::Uuid,
    },
}

/// Whether a run still needs a stored outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoredValueReader {
    /// An open run reads the outcome again: the run of the step, or the parent
    /// of the workflow run.
    OpenRun,
    /// Every run that reads the outcome has ended. Only a caller can read it.
    NoOpenRun,
}

/// Why a task is referenced by a version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskReference {
    /// A wait edge of the version (a step, a child, an observed run).
    WaitEdge,
    /// A hook of the version.
    Hook,
}

/// The answer of [`check_live`].
#[derive(Debug)]
pub enum LiveCheckAnswer {
    /// No finding.
    Passed {
        /// The installation the check read.
        installation: RecordedInstallation,
        /// The samples of stored values that the check could not fill.
        short_samples: Vec<ShortSample>,
    },
    /// One or more findings, by check.
    Problems {
        /// The findings of the checks.
        findings: Vec<LiveFinding>,
        /// The installation the check read.
        installation: RecordedInstallation,
        /// The samples of stored values that the check could not fill.
        short_samples: Vec<ShortSample>,
    },
}

/// A sample of stored values that the live check could not fill: it stopped the
/// scan of the table at its time bound, before the oldest row. The check judged
/// the newest values only. It is no finding: the values that were read are
/// judged as in a full sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShortSample {
    /// Whose values the sample holds: a task, a workflow version, a step, or
    /// the value codec.
    pub values_of: String,
    /// The values that the check judged.
    pub judged: usize,
    /// The values that a full sample holds.
    pub wanted: usize,
    /// The rows of the table that the check read, from the newest one on.
    pub rows_read: u64,
}

/// Why the check could not run to its end. Findings found before the
/// failure are not returned.
#[derive(Debug, thiserror::Error)]
pub enum CheckLiveError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Workers(#[from] perennial_core_store::broker::ops::worker_facts::WorkerFactsError),
    #[error("the installation id read failed: {0}")]
    Installation(#[from] InstallationQueryFailure),
    #[error(transparent)]
    RefusedCalls(#[from] RefusedCallsError),
}

/// An in-memory count as the bound of a statement.
fn bound(count: usize) -> i64 {
    i64::try_from(count).unwrap_or_else(|_| panic!("the bound {count} passes i64"))
}

/// A count that a statement read.
///
/// Errors: [`RowDecodeError::Shape`] for a negative count (never zero).
fn count_of(
    statement: &'static str,
    column: &'static str,
    value: i64,
) -> Result<u64, perennial_core_db::db::row_decode::RowDecodeError> {
    perennial_core_store::broker::core_rows::count_column(statement, column, value)
}

/// The finding for the held calls that were refused in the window of the read,
/// when there are any.
async fn refused_call_finding(
    pool: &CorePool,
    log: StatementLog,
) -> Result<Option<LiveFinding>, RefusedCallsError> {
    let refused = read_refused_calls(pool, log).await?;
    Ok(match refused.by_code.is_empty() {
        true => None,
        false => Some(LiveFinding::HeldCallsRefused { refused }),
    })
}

/// Runs every check of the live check and returns the findings.
///
/// Reads only. Findings are in the order of the checks above.
pub async fn check_live(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Result<LiveCheckAnswer, CheckLiveError> {
    let bounds = samples::ScanBounds::of_check(pool);
    let mut findings = registry::registry_findings(pool, log, inputs.declared).await?;
    let of_the_codec = host_values::codec_findings(pool, log, inputs, bounds).await?;
    findings.extend(of_the_codec.findings);
    let mut short_samples = of_the_codec.short_samples;
    findings.extend(registry_conflicts::conflict_findings(pool, log, inputs.declared).await?);
    let of_the_host = host_values::host_findings(pool, log, inputs, bounds).await?;
    findings.extend(of_the_host.findings);
    short_samples.extend(of_the_host.short_samples);
    let worker_facts =
        perennial_core_store::broker::ops::worker_facts::read_worker_facts(pool, log).await?;
    findings.extend(servers::database_findings(pool, log, inputs, &worker_facts).await?);
    findings.extend(settings::setting_findings(pool, log, inputs.wake_up_time_limit).await?);
    findings.extend(servers::server_identity_findings(inputs.config));
    findings.extend(
        workers::registration_findings(
            pool,
            log,
            &inputs.declared.tasks,
            &inputs.declared.cluster_settings,
        )
        .await?,
    );
    findings.extend(
        schedule_sets::schedule_set_finding(pool, log, &inputs.declared.code_schedules).await?,
    );
    findings.extend(workers::snapshot_findings_of(&worker_facts));
    findings.extend(workers::orphaned_task_run_findings(pool, log).await?);
    findings.extend(workers::tasks_alone_findings(pool, log).await?);
    findings.extend(refused_call_finding(pool, log).await?);
    findings.extend(routes::unserved_route_findings(pool, log).await?);
    let installation = read_installation_on(pool).await?;
    Ok(match findings.is_empty() {
        true => LiveCheckAnswer::Passed {
            installation,
            short_samples,
        },
        false => LiveCheckAnswer::Problems {
            findings,
            installation,
            short_samples,
        },
    })
}

#[cfg(test)]
pub(crate) mod tests;
