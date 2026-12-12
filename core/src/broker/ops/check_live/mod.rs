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
//! - a run limit whose live `max_open` differs from this build's seed;
//! - a stored task result that the app's codec cannot decode (a bounded
//!   sample);
//! - a separate app database that has no outbox table, or is the horsies
//!   database;
//! - a worker whose connections, with the relays of the separate app
//!   databases, exceed a server's usable connections;
//! - a shared lock table too small for the live workers and the batches;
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

mod registry;
mod routes;
mod servers;

use crate::broker::core_rows::StatementLog;
use crate::broker::error::BrokerError;
use crate::broker::outbox::AppOutbox;
use crate::broker::registries::{RegistrationRequest, RunLimitScope};
use crate::core::config::app_databases::AppDatabaseName;
use crate::core::config::AppConfig;
use crate::core::value_codec::{ValueCodec, ValueCodecError};
use crate::db::CorePool;
#[cfg(test)]
pub use servers::{LOCK_ENTRIES_PER_WAKE_UP_SEAT, LOCK_ENTRIES_PER_WORKER_BASE};

use crate::worker::connection_fit::{
    AppDatabaseRelayConnections, ServerAddress, WorkerWorkloadKind,
};

/// The most findings one check reports; the rest of that check are not
/// listed.
pub const FINDINGS_PER_CHECK_MAXIMUM: usize = 100;

/// The most open runs one finding counts.
pub const OPEN_RUN_COUNT_MAXIMUM: usize = 100_000;

/// The most stored values a caller may ask one check to decode.
pub const DECODE_SAMPLE_MAXIMUM: usize = 10_000;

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

/// What the check reads besides the horsies database.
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
    /// A task or a workflow version binds a run limit with a scope other than
    /// the scope of the limit. Registration refuses it, so only a row written
    /// by hand has it.
    RunLimitBindingScopeDiffersFromLimit {
        limit: String,
        owner: BindingOwner,
        binding_scope: RunLimitScope,
        limit_scope: RunLimitScope,
    },
    /// A sampled stored result cannot be decoded with the app's codec.
    ValueCodecCannotDecode {
        task_run_id: uuid::Uuid,
        cause: ValueCodecError,
    },
    /// The separate app database is the horsies database.
    SeparateDatabaseIsHorsiesDatabase { database: AppDatabaseName },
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
    /// A worker profile of the config is refused, so its connections cannot
    /// be counted.
    WorkerProfileRefused { cause: String },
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
        execution: crate::core::task::Execution,
    },
}

/// The task or the workflow version that holds a run limit binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindingOwner {
    Task { name: String },
    WorkflowVersion { workflow: String, version: i16 },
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
    Passed,
    /// One or more findings, by check.
    Problems(Vec<LiveFinding>),
}

/// Why the check could not run to its end. Findings found before the
/// failure are not returned.
#[derive(Debug, thiserror::Error)]
pub enum CheckLiveError {
    #[error(transparent)]
    Broker(#[from] BrokerError),
    #[error(transparent)]
    Workers(#[from] crate::broker::ops::worker_facts::WorkerFactsError),
}

/// Runs every check of the live check and returns the findings.
///
/// Reads only. Findings are in the order of the checks above.
pub async fn check_live(
    pool: &CorePool,
    log: StatementLog,
    inputs: &LiveCheckInputs<'_>,
) -> Result<LiveCheckAnswer, CheckLiveError> {
    let mut findings = registry::registry_findings(pool, log, inputs.declared).await?;
    findings.extend(registry::codec_findings(pool, log, inputs.codec, inputs.sample).await?);
    findings.extend(servers::database_findings(pool, log, inputs).await?);
    findings.extend(routes::unserved_route_findings(pool, log).await?);
    Ok(match findings.is_empty() {
        true => LiveCheckAnswer::Passed,
        false => LiveCheckAnswer::Problems(findings),
    })
}

#[cfg(test)]
mod tests;
