//! Whether the connections of one worker of a profile fit the server.
//!
//! One worker of a profile opens connections itself:
//! - its parent pool (the resolved `WorkerProfile.pool`),
//! - its session pool when `session_database` differs from `database_url`,
//! - its notification listener (1 connection),
//! - its worker beat connections, on the beat writer thread: 1, and 1 more
//!   when `session_database` differs from `database_url`, because each beat
//!   also checks the session database,
//! - and the pool plus any configured `database_step_connections` of each child
//!   process (isolated, shared async, shared thread; zero split-once incident
//!   children).
//!
//! A closed shared child drains beside the child that its slot serves. The
//! count of a shared mode takes one draining child for each slot, while its
//! replacement boots. More closed children drain at once when their runs are
//! longer than the life of a child: they come on top of the count. The fit
//! never refuses a boot.
//!
//! The isolated child that a worker with shared children only starts while work
//! must run alone is not in the count: it comes on top of it too.
//!
//! The relay connections of each separate app database are counted per app
//! database (`app_database_relays`) and compared per server (`servers`):
//! with the worker's own connections when the app database is on the server
//! of the Perennial database, and with the other app databases on its server.
//!
//! The sum is compared against the usable slots on the PostgreSQL server:
//! `max_connections - superuser_reserved_connections - reserved_connections`
//! (PostgreSQL 16+). In PgBouncer transaction mode nothing is read because
//! pooled client connections do not map 1:1 to server backends.

use std::collections::BTreeMap;
use std::time::Duration;

mod app_database_relays;
mod servers;

pub use app_database_relays::AppDatabaseRelayConnections;
pub use servers::{
    connections_by_server, log_server_connection_fit, server_connection_fit_on, ServerAddress,
    ServerConnectionCount, ServerConnectionFit,
};

use perennial_core_db::db::{CheckoutClass, CorePool, TypedStatement};
use perennial_core_model::core::config::child_sizing::relay_places;
use perennial_core_model::core::config::worker_profile::{
    profile_path, quoted_profile_name, IsolatedSetting, SharedAsyncSetting, SharedThreadSetting,
    WorkerProfile,
};
#[cfg(any(test, feature = "test-support"))]
use perennial_core_model::core::config::AppConfig;
use perennial_core_model::core::config::PostgresConfig;
use perennial_core_model::core::error::{EngineErrorCode, PerennialError};
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_store::broker::core_rows::{column, one_row, StatementLog};
use perennial_core_store::broker::BrokerError;

/// Connections of the process listener of a worker: one connection carries
/// every `LISTEN` of the process.
pub const LISTENER_CONNECTIONS_PER_WORKER: u32 = 1;

/// Dedicated connection over which the worker beat writer thread updates
/// `perennial_workers` (`beat_count`, `alive_at`). A worker with a separate
/// session database has one more ([`beat_connections`]).
pub const WORKER_BEAT_CONNECTIONS_PER_WORKER: u32 = 1;

/// Longest wait for the server to answer the connection limit read.
pub const CONNECTION_LIMIT_READ_TIMEOUT: Duration = Duration::from_secs(10);

const CONNECTION_LIMIT_SQL: &str = "\
SELECT current_setting('max_connections')::int AS max_connections,
       current_setting('superuser_reserved_connections')::int AS superuser_reserved,
       COALESCE(current_setting('reserved_connections', true), '0')::int AS reserved";

static CONNECTION_LIMIT: TypedStatement =
    TypedStatement::new("server_connection_limit", CONNECTION_LIMIT_SQL, &[]);

/// Guidance included when a worker profile exceeds the server's usable slots.
pub const CONNECTIONS_HELP: &str = "lower the child counts, the pool max_size or \
database_step_connections of a mode (isolated.pool, shared_async.pool, shared_thread.pool), \
or the parent pool max_size (pool=ParentPool(max_size=PoolSize(connections=N))), raise \
max_connections, or send pooled connections through a transaction pooler \
(pgbouncer_transaction_mode=True)";

/// Server connection capacity and reserved slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerConnectionLimit {
    max_connections: u32,
    reserved: u32,
}

impl ServerConnectionLimit {
    pub fn max_connections(&self) -> u32 {
        self.max_connections
    }

    pub fn reserved(&self) -> u32 {
        self.reserved
    }

    /// Slots usable by an ordinary role; `0` when reserved slots consume all slots.
    pub fn usable(&self) -> u32 {
        self.max_connections.saturating_sub(self.reserved)
    }
}

/// Why the server connection limit could not be read.
#[derive(Debug, thiserror::Error)]
pub enum ConnectionLimitUnreadable {
    #[error("reading the server connection limit failed: {0}")]
    Database(BrokerError),
    #[error("the server did not answer the connection limit read within {bound:?}")]
    TimedOut { bound: Duration },
    #[error("the server setting {setting} reads as {value}, below 0")]
    NegativeSetting { setting: &'static str, value: i32 },
}

/// Builds a [`ServerConnectionLimit`] from the three server settings. Pure.
pub fn server_connection_limit(
    max_connections: i32,
    superuser_reserved: i32,
    reserved: i32,
) -> Result<ServerConnectionLimit, ConnectionLimitUnreadable> {
    let non_negative = |setting: &'static str, value: i32| {
        u32::try_from(value)
            .map_err(|_negative| ConnectionLimitUnreadable::NegativeSetting { setting, value })
    };
    let max_connections = non_negative("max_connections", max_connections)?;
    let superuser_reserved = non_negative("superuser_reserved_connections", superuser_reserved)?;
    let reserved = non_negative("reserved_connections", reserved)?;
    Ok(ServerConnectionLimit {
        max_connections,
        reserved: superuser_reserved.saturating_add(reserved),
    })
}

/// Reads the server connection limit with one autocommit statement on `pool`,
/// waiting at most [`CONNECTION_LIMIT_READ_TIMEOUT`]. Writes nothing.
pub async fn read_connection_limit_on(
    pool: &CorePool,
    log: StatementLog,
) -> Result<ServerConnectionLimit, ConnectionLimitUnreadable> {
    let statement = &CONNECTION_LIMIT;
    let bound = statement.bind().finish();
    log.log(statement);
    let read = pool.read(
        CheckoutClass::Batch,
        &bound,
        pool.worker_parent_work_deadline(),
    );
    let rows = match tokio::time::timeout(CONNECTION_LIMIT_READ_TIMEOUT, read).await {
        Err(_elapsed) => {
            return Err(ConnectionLimitUnreadable::TimedOut {
                bound: CONNECTION_LIMIT_READ_TIMEOUT,
            });
        }
        Ok(Err(failure)) => {
            return Err(ConnectionLimitUnreadable::Database(BrokerError::Statement(
                failure,
            )));
        }
        Ok(Ok(rows)) => rows,
    };
    let settings = one_row(rows, statement).and_then(|row| {
        Ok((
            column::<i32>(&row, statement, "max_connections")?,
            column::<i32>(&row, statement, "superuser_reserved")?,
            column::<i32>(&row, statement, "reserved")?,
        ))
    });
    match settings {
        Ok((max_connections, superuser_reserved, reserved)) => {
            server_connection_limit(max_connections, superuser_reserved, reserved)
        }
        Err(decode) => Err(ConnectionLimitUnreadable::Database(BrokerError::RowDecode(
            decode,
        ))),
    }
}

/// The field name of the children of `mode` on `WorkerProfile`. Pure.
pub const fn profile_field(mode: ExecutionMode) -> &'static str {
    match mode {
        ExecutionMode::Isolated => "isolated",
        ExecutionMode::SharedAsync => "shared_async",
        ExecutionMode::SharedThread => "shared_thread",
    }
}

/// The words of the children of `mode` in a refusal text. Pure.
const fn mode_words(mode: ExecutionMode) -> &'static str {
    match mode {
        ExecutionMode::Isolated => "isolated",
        ExecutionMode::SharedAsync => "shared async",
        ExecutionMode::SharedThread => "shared thread",
    }
}

/// Connection pools of the child processes of one execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModePools {
    pub mode: ExecutionMode,
    /// The children that serve: one per slot.
    pub children: u32,
    /// The children that drain beside the served ones at the drain peak:
    /// one per slot of a shared mode, none for isolated children.
    pub draining_children: u32,
    pub per_child: u32,
    /// Per-child database-step connections (`0` for isolated children or when disabled).
    pub database_step_connections: u32,
}

impl ModePools {
    /// The children of this mode at the drain peak: the served children and
    /// the draining ones.
    pub fn peak_children(&self) -> u64 {
        u64::from(self.children) + u64::from(self.draining_children)
    }

    /// Total connections opened by all children of this mode at the drain
    /// peak (runtime pool plus configured database-step connections per
    /// child).
    pub fn connections(&self) -> u64 {
        self.peak_children()
            * (u64::from(self.per_child) + u64::from(self.database_step_connections))
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Total database-step connections across all children of this mode at
    /// the drain peak.
    pub fn database_step_total(&self) -> u64 {
        self.peak_children() * u64::from(self.database_step_connections)
    }

    fn label(&self) -> String {
        match self.draining_children {
            0 => format!("{} {} children", self.children, mode_words(self.mode)),
            draining => format!(
                "{} {} children ({} serving + {draining} draining)",
                self.peak_children(),
                mode_words(self.mode),
                self.children,
            ),
        }
    }

    fn term(&self) -> String {
        if self.database_step_connections == 0 {
            format!(
                "{} x {}.pool max_size {}",
                self.label(),
                profile_field(self.mode),
                self.per_child
            )
        } else {
            format!(
                "{} x ({}.pool max_size {} + database_step_connections {})",
                self.label(),
                profile_field(self.mode),
                self.per_child,
                self.database_step_connections
            )
        }
    }
}

/// Session pool contribution of one worker process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionPoolTerm {
    /// Session work shares the worker's parent pool.
    SharedWithWorkerPool,
    /// Separate pool opened on a distinct session database URL.
    Separate { max_size: u32 },
}

impl SessionPoolTerm {
    pub fn connections(&self) -> u64 {
        match self {
            Self::SharedWithWorkerPool => 0,
            Self::Separate { max_size } => u64::from(*max_size),
        }
    }

    fn term(&self) -> Option<String> {
        match self {
            Self::SharedWithWorkerPool => None,
            Self::Separate { max_size } => Some(format!("session pool max_size {max_size}")),
        }
    }
}

/// PostgreSQL connections required by one worker process, broken down by component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerConnectionNeed {
    pub parent_pool: u32,
    pub session_pool: SessionPoolTerm,
    pub listener: u32,
    pub worker_beat: u32,
    /// One entry for each execution mode with children (zero split-once incident children).
    pub child_pools: Vec<ModePools>,
}

impl WorkerConnectionNeed {
    /// Total connections opened by the worker process itself.
    pub fn total(&self) -> u64 {
        u64::from(self.parent_pool)
            + self.session_pool.connections()
            + u64::from(self.listener)
            + u64::from(self.worker_beat)
            + self
                .child_pools
                .iter()
                .map(ModePools::connections)
                .sum::<u64>()
    }

    /// Human-readable term-by-term connection formula.
    pub fn formula(&self) -> String {
        let terms: Vec<String> = [
            Some(format!("parent pool max_size {}", self.parent_pool)),
            self.session_pool.term(),
            Some(format!("listener {}", self.listener)),
            Some(format!("worker beat {}", self.worker_beat)),
        ]
        .into_iter()
        .flatten()
        .chain(self.child_pools.iter().map(ModePools::term))
        .collect();
        format!("{} = {}", terms.join(" + "), self.total())
    }

    /// Note describing the places of the parent pool that the attempt calls of
    /// the children use. A child opens no connection for a send: its attempt
    /// calls run on the parent pool, which is counted above.
    pub fn relay_places_note(&self) -> String {
        format!(
            "counted in the parent pool max_size {}: the attempt calls that the children relay \
             (task sends among them) use at most {} of its connections at once",
            self.parent_pool,
            relay_places(self.parent_pool),
        )
    }
}

fn isolated_pools(isolated: &IsolatedSetting) -> Option<ModePools> {
    match isolated {
        IsolatedSetting::IsolatedChildren(children) => Some(ModePools {
            mode: ExecutionMode::Isolated,
            children: children.count.get(),
            draining_children: 0,
            per_child: children.pool.max_size.connections.get(),
            database_step_connections: 0,
        }),
        IsolatedSetting::NoIsolatedChildren {} => None,
    }
}

fn shared_async_pools(shared_async: &SharedAsyncSetting) -> Option<ModePools> {
    match shared_async {
        SharedAsyncSetting::SharedAsyncChildren(children) => Some(ModePools {
            mode: ExecutionMode::SharedAsync,
            children: children.count.get(),
            draining_children: children.count.get(),
            per_child: children.resolved_max_pool_size().get(),
            database_step_connections: children.database_step_connections.get(),
        }),
        SharedAsyncSetting::NoSharedAsyncChildren {} => None,
    }
}

fn shared_thread_pools(shared_thread: &SharedThreadSetting) -> Option<ModePools> {
    match shared_thread {
        SharedThreadSetting::SharedThreadChildren(children) => Some(ModePools {
            mode: ExecutionMode::SharedThread,
            children: children.count.get(),
            draining_children: children.count.get(),
            per_child: children.resolved_max_pool_size().get(),
            database_step_connections: children.database_step_connections.get(),
        }),
        SharedThreadSetting::NoSharedThreadChildren {} => None,
    }
}

fn session_pool_term(broker: &PostgresConfig, parent_pool: u32) -> SessionPoolTerm {
    match broker.effective_session_database_url() == broker.database_url {
        true => SessionPoolTerm::SharedWithWorkerPool,
        false => SessionPoolTerm::Separate {
            max_size: parent_pool,
        },
    }
}

/// Whether a worker profile serves plain tasks only (zero child DB pools) or
/// hosts workflow wake-up children (which open their runtime DB pool plus any
/// configured `database_step_connections`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerWorkloadKind {
    /// Plain task children only: children open `0` database connections because
    /// the worker parent performs all task-path DB I/O.
    TasksOnly,
    /// Worker hosts workflow wake-up children: each child opens its runtime
    /// pool (`max_size`) plus `database_step_connections`.
    WithWorkflows,
}

#[cfg(any(test, feature = "test-support"))]
/// Wake-up seat count and child database pool sizing for one execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpSeatPoolSizing {
    pub mode: ExecutionMode,
    pub children: u32,
    /// The children that drain beside the served ones at the drain peak
    /// (see [`ModePools::draining_children`]).
    pub draining_children: u32,
    pub wake_up_seats_per_child: u32,
    pub wake_up_pool_max_size: u32,
    pub database_step_connections: u32,
}

#[cfg(any(test, feature = "test-support"))]
impl WakeUpSeatPoolSizing {
    /// Total concurrent wake-up seats across all children of this mode.
    pub fn total_wake_up_seats(&self) -> u32 {
        self.children.saturating_mul(self.wake_up_seats_per_child)
    }

    /// Total child DB connections opened by all wake-up children of this
    /// mode at the drain peak.
    pub fn connections(&self) -> u64 {
        (u64::from(self.children) + u64::from(self.draining_children))
            * (u64::from(self.wake_up_pool_max_size) + u64::from(self.database_step_connections))
    }
}

#[cfg(any(test, feature = "test-support"))]
/// Computes wake-up seat and child database pool sizing per enabled child mode. Pure.
pub fn wake_up_seat_sizing(profile: &WorkerProfile) -> Vec<WakeUpSeatPoolSizing> {
    let mut out = Vec::new();
    if let IsolatedSetting::IsolatedChildren(children) = &profile.isolated {
        out.push(WakeUpSeatPoolSizing {
            mode: ExecutionMode::Isolated,
            children: children.count.get(),
            draining_children: 0,
            wake_up_seats_per_child: 1,
            wake_up_pool_max_size: children.pool.max_size.connections.get(),
            database_step_connections: 0,
        });
    }
    if let SharedAsyncSetting::SharedAsyncChildren(children) = &profile.shared_async {
        out.push(WakeUpSeatPoolSizing {
            mode: ExecutionMode::SharedAsync,
            children: children.count.get(),
            draining_children: children.count.get(),
            wake_up_seats_per_child: children.seats.get(),
            wake_up_pool_max_size: children.resolved_max_pool_size().get(),
            database_step_connections: children.database_step_connections.get(),
        });
    }
    if let SharedThreadSetting::SharedThreadChildren(children) = &profile.shared_thread {
        out.push(WakeUpSeatPoolSizing {
            mode: ExecutionMode::SharedThread,
            children: children.count.get(),
            draining_children: children.count.get(),
            wake_up_seats_per_child: children.seats.get(),
            wake_up_pool_max_size: children.resolved_max_pool_size().get(),
            database_step_connections: children.database_step_connections.get(),
        });
    }
    out
}

/// Computes the PostgreSQL connections required by one worker of `profile` on
/// `broker` for the given [`WorkerWorkloadKind`]. Pure.
///
/// Under [`WorkerWorkloadKind::TasksOnly`], child runtime pools and
/// `database_step_connections` contribute `0` connections because plain task
/// children open zero database pools. Under [`WorkerWorkloadKind::WithWorkflows`],
/// each child opens its full runtime pool plus `database_step_connections`.
pub fn worker_connection_need_for_workload(
    profile: &WorkerProfile,
    broker: &PostgresConfig,
    workload: WorkerWorkloadKind,
) -> WorkerConnectionNeed {
    let mut need = worker_connection_need(profile, broker);
    if workload == WorkerWorkloadKind::TasksOnly {
        for mode_pool in &mut need.child_pools {
            mode_pool.per_child = 0;
            mode_pool.database_step_connections = 0;
        }
    }
    need
}

/// Compares one worker profile's connection need under `workload` against `limit`. Pure.
pub fn compare_connections_for_workload(
    profile: &WorkerProfile,
    broker: &PostgresConfig,
    workload: WorkerWorkloadKind,
    limit: ServerConnectionLimit,
) -> ConnectionFit {
    let need = worker_connection_need_for_workload(profile, broker, workload);
    match need.total() > u64::from(limit.usable()) {
        true => ConnectionFit::ExceedsServer { need, limit },
        false => ConnectionFit::Fits { need, limit },
    }
}

/// The connections of the worker beat writer: one on the Perennial database, and
/// one more on a separate session database, which each beat checks too. Pure.
fn beat_connections(session_pool: SessionPoolTerm) -> u32 {
    match session_pool {
        SessionPoolTerm::SharedWithWorkerPool => WORKER_BEAT_CONNECTIONS_PER_WORKER,
        SessionPoolTerm::Separate { .. } => 2 * WORKER_BEAT_CONNECTIONS_PER_WORKER,
    }
}

/// Computes the PostgreSQL connections required by one worker of `profile` on
/// `broker`. Pure.
pub fn worker_connection_need(
    profile: &WorkerProfile,
    broker: &PostgresConfig,
) -> WorkerConnectionNeed {
    let parent_pool = profile.resolved_parent_pool().get();
    let session_pool = session_pool_term(broker, parent_pool);
    WorkerConnectionNeed {
        parent_pool,
        session_pool,
        listener: LISTENER_CONNECTIONS_PER_WORKER,
        worker_beat: beat_connections(session_pool),
        child_pools: [
            isolated_pools(&profile.isolated),
            shared_async_pools(&profile.shared_async),
            shared_thread_pools(&profile.shared_thread),
        ]
        .into_iter()
        .flatten()
        .collect(),
    }
}

/// Comparison of one worker's connection need against server usable slots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionFit {
    Fits {
        need: WorkerConnectionNeed,
        limit: ServerConnectionLimit,
    },
    ExceedsServer {
        need: WorkerConnectionNeed,
        limit: ServerConnectionLimit,
    },
}

impl ConnectionFit {
    pub fn describe(&self) -> String {
        match self {
            Self::Fits { need, limit } => fits_text(need, *limit),
            Self::ExceedsServer { need, limit } => exceeds_server_text(need, *limit),
        }
    }
}

fn fits_text(need: &WorkerConnectionNeed, limit: ServerConnectionLimit) -> String {
    format!(
        "one worker opens up to {} Postgres connections itself, of {} usable on the server; {}",
        need.total(),
        limit.usable(),
        need.relay_places_note()
    )
}

fn exceeds_server_text(need: &WorkerConnectionNeed, limit: ServerConnectionLimit) -> String {
    format!(
        "one worker opens up to {} Postgres connections itself, not counting task code; the \
         server has {} usable slots (max_connections {} - reserved {})",
        need.total(),
        limit.usable(),
        limit.max_connections(),
        limit.reserved()
    )
}

#[cfg(any(test, feature = "test-support"))]
/// Compares one worker profile's connection need against `limit`. Pure.
pub fn compare_connections(
    profile: &WorkerProfile,
    broker: &PostgresConfig,
    limit: ServerConnectionLimit,
) -> ConnectionFit {
    let need = worker_connection_need(profile, broker);
    match need.total() > u64::from(limit.usable()) {
        true => ConnectionFit::ExceedsServer { need, limit },
        false => ConnectionFit::Fits { need, limit },
    }
}
#[cfg(any(test, feature = "test-support"))]
fn exceeds_server_error(
    name: &str,
    need: &WorkerConnectionNeed,
    limit: ServerConnectionLimit,
) -> PerennialError {
    PerennialError::new(format!(
        "{}: {}",
        profile_path(name),
        exceeds_server_text(need, limit)
    ))
    .with_code(EngineErrorCode::CheckWorkerConnections)
    .with_note(need.formula())
    .with_note(need.relay_places_note())
    .with_help(CONNECTIONS_HELP)
}

#[cfg(any(test, feature = "test-support"))]
/// Returns one error per profile whose worker exceeds `limit.usable()`, in name order. Pure.
pub fn worker_connection_errors(
    profiles: &BTreeMap<String, WorkerProfile>,
    broker: &PostgresConfig,
    limit: ServerConnectionLimit,
) -> Vec<PerennialError> {
    profiles
        .iter()
        .filter_map(
            |(name, profile)| match compare_connections(profile, broker, limit) {
                ConnectionFit::ExceedsServer { need, limit } => {
                    Some(exceeds_server_error(name, &need, limit))
                }
                ConnectionFit::Fits { .. } => None,
            },
        )
        .collect()
}

/// Connection fit outcome read at worker boot.
#[derive(Debug)]
pub enum BootConnectionFit {
    /// PgBouncer transaction mode: server connection limit is not compared.
    NotComparedThroughPooler,
    /// Server connection limit could not be read.
    LimitUnreadable(ConnectionLimitUnreadable),
    /// Server limit was read and compared against the profile.
    Compared(ConnectionFit),
}

/// Reads the server connection limit on `pool` and compares the connections
/// of one worker of `profile` that serves `workload` with it
/// ([`compare_connections_for_workload`]), unless
/// `broker_config.pgbouncer_transaction_mode` is enabled.
pub async fn boot_connection_fit_on(
    profile: &WorkerProfile,
    workload: WorkerWorkloadKind,
    broker_config: &PostgresConfig,
    pool: &CorePool,
    log: StatementLog,
) -> BootConnectionFit {
    match broker_config.pgbouncer_transaction_mode() {
        true => BootConnectionFit::NotComparedThroughPooler,
        false => match read_connection_limit_on(pool, log).await {
            Ok(limit) => BootConnectionFit::Compared(compare_connections_for_workload(
                profile,
                broker_config,
                workload,
                limit,
            )),
            Err(cause) => BootConnectionFit::LimitUnreadable(cause),
        },
    }
}

/// Log severity for a boot connection fit record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootLogLevel {
    Info,
    Warning,
}

/// Formatted log record for a boot connection fit check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootConnectionLog {
    pub level: BootLogLevel,
    pub message: String,
}

/// Formats the boot connection fit log record. Pure.
pub fn boot_connection_log(name: &str, fit: &BootConnectionFit) -> BootConnectionLog {
    let profile = quoted_profile_name(name);
    match fit {
        BootConnectionFit::NotComparedThroughPooler => BootConnectionLog {
            level: BootLogLevel::Info,
            message: format!(
                "Worker profile {profile}: connections go through a transaction pooler; the \
                 server connection limit is not compared"
            ),
        },
        BootConnectionFit::LimitUnreadable(cause) => BootConnectionLog {
            level: BootLogLevel::Warning,
            message: format!(
                "Worker profile {profile}: the server connection limit could not be read \
                 ({cause}); the connections of this worker were not compared with it"
            ),
        },
        BootConnectionFit::Compared(fit @ ConnectionFit::Fits { .. }) => BootConnectionLog {
            level: BootLogLevel::Info,
            message: format!("Worker profile {profile}: {}", fit.describe()),
        },
        BootConnectionFit::Compared(fit @ ConnectionFit::ExceedsServer { need, .. }) => {
            BootConnectionLog {
                level: BootLogLevel::Warning,
                message: format!(
                    "Worker profile {profile}: {}. {}; {}. To fix: {CONNECTIONS_HELP}",
                    fit.describe(),
                    need.formula(),
                    need.relay_places_note()
                ),
            }
        }
    }
}

/// Emits `record` to `tracing` at its level.
pub fn log_boot_connection_fit(record: &BootConnectionLog) {
    match record.level {
        BootLogLevel::Info => tracing::info!("{}", record.message),
        BootLogLevel::Warning => tracing::warn!("{}", record.message),
    }
}

#[cfg(test)]
mod tests;
