//! Whether the connections of one worker of a profile fit the server.
//!
//! One worker of a profile opens connections itself:
//! - its parent pool (the resolved `WorkerProfile.pool`),
//! - its session pool when `session_database` differs from `database_url`,
//! - its notification listener (1 connection),
//! - its dedicated worker beat connection (1 connection on the beat writer
//!   thread),
//! - and the pool plus any configured `database_step_connections` of each child
//!   process (isolated, shared async, shared thread; zero split-once incident
//!   children).
//!
//! A shared slot holds at most two children: the child that it serves and a
//! draining child beside it, while the replacement boots. The count of a
//! shared mode is the drain peak: each slot counts one more child. The fit
//! reports that worst case and never refuses a boot.
//!
//! The relay connections of each separate app database are counted per app
//! database (`app_database_relays`) and compared per server (`servers`):
//! with the worker's own connections when the app database is on the server
//! of the horsies database, and with the other app databases on its server.
//!
//! The sum is compared against the usable slots on the PostgreSQL server:
//! `max_connections - superuser_reserved_connections - reserved_connections`
//! (PostgreSQL 16+). In PgBouncer transaction mode nothing is read because
//! pooled client connections do not map 1:1 to server backends.

use std::collections::BTreeMap;
use std::time::Duration;

mod app_database_relays;
mod servers;

pub use app_database_relays::{
    app_database_relay_connections, AppDatabaseRelayConnections, RELAY_LISTEN_CONNECTIONS,
};
pub use servers::{
    compare_server_connections, connections_by_server, log_server_connection_fit,
    server_connection_fit_on, ServerAddress, ServerConnectionCount, ServerConnectionFit,
    WorkerOnServer,
};

use crate::broker::core_rows::{column, one_row, StatementLog};
use crate::broker::BrokerError;
use crate::core::config::worker_profile::input::ProfileValueRefused;
use crate::core::config::worker_profile::{
    checked_worker_profiles, profile_path, quoted_profile_name, IsolatedSetting,
    SharedAsyncSetting, SharedThreadSetting, WorkerProfile,
};
use crate::core::config::{AppConfig, PostgresConfig};
use crate::core::error::{HorsiesError, HorsiesErrorCode};
use crate::db::{CheckoutClass, CorePool, TypedStatement};

/// Connections of the process listener of a worker: one connection carries
/// every `LISTEN` of the process.
pub const LISTENER_CONNECTIONS_PER_WORKER: u32 = 1;

/// Dedicated connection over which the worker beat writer thread updates
/// `horsies_workers` (`beat_count`, `alive_at`).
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

const LIMIT_UNREADABLE_HELP: &str = "the worker profiles were not compared with \
max_connections; check that the role can run current_setting('max_connections')";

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
    let read = pool.query(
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

/// Execution mode with child processes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildMode {
    Isolated,
    SharedAsync,
    SharedThread,
}

impl ChildMode {
    /// Field name of this mode on `WorkerProfile`.
    pub const fn field(self) -> &'static str {
        match self {
            Self::Isolated => "isolated",
            Self::SharedAsync => "shared_async",
            Self::SharedThread => "shared_thread",
        }
    }

    const fn words(self) -> &'static str {
        match self {
            Self::Isolated => "isolated",
            Self::SharedAsync => "shared async",
            Self::SharedThread => "shared thread",
        }
    }
}

/// Connection pools of the child processes of one execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModePools {
    pub mode: ChildMode,
    /// The children that serve: one per slot.
    pub children: u32,
    /// The children that drain beside the served ones at the drain peak:
    /// one per slot of a shared mode, none for isolated children.
    pub draining_children: u32,
    pub per_child: u32,
    /// Per-child database-step connections (`0` for isolated children or when disabled).
    pub database_step_connections: u32,
    pub task_send_pool: u32,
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

    /// Total database-step connections across all children of this mode at
    /// the drain peak.
    pub fn database_step_total(&self) -> u64 {
        self.peak_children() * u64::from(self.database_step_connections)
    }

    /// Additional connections opened by task code with one sending loop per child.
    pub fn task_sends(&self) -> u64 {
        self.peak_children() * u64::from(self.task_send_pool)
    }

    fn label(&self) -> String {
        match self.draining_children {
            0 => format!("{} {} children", self.children, self.mode.words()),
            draining => format!(
                "{} {} children ({} serving + {draining} draining)",
                self.peak_children(),
                self.mode.words(),
                self.children,
            ),
        }
    }

    fn term(&self) -> String {
        if self.database_step_connections == 0 {
            format!(
                "{} x {}.pool max_size {}",
                self.label(),
                self.mode.field(),
                self.per_child
            )
        } else {
            format!(
                "{} x ({}.pool max_size {} + database_step_connections {})",
                self.label(),
                self.mode.field(),
                self.per_child,
                self.database_step_connections
            )
        }
    }

    fn task_send_term(&self) -> String {
        format!(
            "{} x {}.task_send_pool {}",
            self.label(),
            self.mode.field(),
            self.task_send_pool
        )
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

    /// Additional connections opened if task code sends from one event loop per child.
    pub fn task_sends(&self) -> u64 {
        self.child_pools.iter().map(ModePools::task_sends).sum()
    }

    /// Total connections including one task-send loop per child.
    pub fn with_task_sends(&self) -> u64 {
        self.total() + self.task_sends()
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

    /// Note describing uncounted task-code send pools.
    pub fn task_sends_note(&self) -> String {
        let terms: Vec<String> = self
            .child_pools
            .iter()
            .map(ModePools::task_send_term)
            .collect();
        format!(
            "not counted: task code that sends opens a pool of the task_send_pool of its \
             child kind in its child, for each event loop that it sends from; with one such \
             loop in each child, {} = {} more, {} in all",
            terms.join(" + "),
            self.task_sends(),
            self.with_task_sends()
        )
    }
}

fn isolated_pools(isolated: &IsolatedSetting) -> Option<ModePools> {
    match isolated {
        IsolatedSetting::IsolatedChildren(children) => Some(ModePools {
            mode: ChildMode::Isolated,
            children: children.count.get(),
            draining_children: 0,
            per_child: children.pool.max_size.connections.get(),
            database_step_connections: 0,
            task_send_pool: children.task_send_pool.connections.get(),
        }),
        IsolatedSetting::NoIsolatedChildren {} => None,
    }
}

fn shared_async_pools(shared_async: &SharedAsyncSetting) -> Option<ModePools> {
    match shared_async {
        SharedAsyncSetting::SharedAsyncChildren(children) => Some(ModePools {
            mode: ChildMode::SharedAsync,
            children: children.count.get(),
            draining_children: children.count.get(),
            per_child: children.resolved_max_pool_size().get(),
            database_step_connections: children.database_step_connections.get(),
            task_send_pool: children.task_send_pool.connections.get(),
        }),
        SharedAsyncSetting::NoSharedAsyncChildren {} => None,
    }
}

fn shared_thread_pools(shared_thread: &SharedThreadSetting) -> Option<ModePools> {
    match shared_thread {
        SharedThreadSetting::SharedThreadChildren(children) => Some(ModePools {
            mode: ChildMode::SharedThread,
            children: children.count.get(),
            draining_children: children.count.get(),
            per_child: children.resolved_max_pool_size().get(),
            database_step_connections: children.database_step_connections.get(),
            task_send_pool: children.task_send_pool.connections.get(),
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

/// Wake-up seat count and child database pool sizing for one execution mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpSeatPoolSizing {
    pub mode: ChildMode,
    pub children: u32,
    /// The children that drain beside the served ones at the drain peak
    /// (see [`ModePools::draining_children`]).
    pub draining_children: u32,
    pub wake_up_seats_per_child: u32,
    pub wake_up_pool_max_size: u32,
    pub database_step_connections: u32,
}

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

/// Computes wake-up seat and child database pool sizing per enabled child mode. Pure.
pub fn wake_up_seat_sizing(profile: &WorkerProfile) -> Vec<WakeUpSeatPoolSizing> {
    let mut out = Vec::new();
    if let IsolatedSetting::IsolatedChildren(children) = &profile.isolated {
        out.push(WakeUpSeatPoolSizing {
            mode: ChildMode::Isolated,
            children: children.count.get(),
            draining_children: 0,
            wake_up_seats_per_child: 1,
            wake_up_pool_max_size: children.pool.max_size.connections.get(),
            database_step_connections: 0,
        });
    }
    if let SharedAsyncSetting::SharedAsyncChildren(children) = &profile.shared_async {
        out.push(WakeUpSeatPoolSizing {
            mode: ChildMode::SharedAsync,
            children: children.count.get(),
            draining_children: children.count.get(),
            wake_up_seats_per_child: children.seats.get(),
            wake_up_pool_max_size: children.resolved_max_pool_size().get(),
            database_step_connections: children.database_step_connections.get(),
        });
    }
    if let SharedThreadSetting::SharedThreadChildren(children) = &profile.shared_thread {
        out.push(WakeUpSeatPoolSizing {
            mode: ChildMode::SharedThread,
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

/// Computes the PostgreSQL connections required by one worker of `profile` on
/// `broker`. Pure.
pub fn worker_connection_need(
    profile: &WorkerProfile,
    broker: &PostgresConfig,
) -> WorkerConnectionNeed {
    let parent_pool = profile.resolved_parent_pool().get();
    WorkerConnectionNeed {
        parent_pool,
        session_pool: session_pool_term(broker, parent_pool),
        listener: LISTENER_CONNECTIONS_PER_WORKER,
        worker_beat: WORKER_BEAT_CONNECTIONS_PER_WORKER,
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
        need.task_sends_note()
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

fn exceeds_server_error(
    name: &str,
    need: &WorkerConnectionNeed,
    limit: ServerConnectionLimit,
) -> HorsiesError {
    HorsiesError::new(format!(
        "{}: {}",
        profile_path(name),
        exceeds_server_text(need, limit)
    ))
    .with_code(HorsiesErrorCode::CheckWorkerConnections)
    .with_note(need.formula())
    .with_note(need.task_sends_note())
    .with_help(CONNECTIONS_HELP)
}

/// Returns one error per profile whose worker exceeds `limit.usable()`, in name order. Pure.
pub fn worker_connection_errors(
    profiles: &BTreeMap<String, WorkerProfile>,
    broker: &PostgresConfig,
    limit: ServerConnectionLimit,
) -> Vec<HorsiesError> {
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

/// Builds the error reported when the server connection limit could not be read. Pure.
pub fn connection_limit_unreadable_error(cause: &ConnectionLimitUnreadable) -> HorsiesError {
    HorsiesError::new("the server connection limit could not be read")
        .with_code(HorsiesErrorCode::CheckWorkerConnections)
        .with_note(cause.to_string())
        .with_help(LIMIT_UNREADABLE_HELP)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LimitRead {
    NotNeeded,
    Needed,
}

fn limit_read(profiles: &BTreeMap<String, WorkerProfile>, broker: &PostgresConfig) -> LimitRead {
    match (profiles.is_empty(), broker.pgbouncer_transaction_mode) {
        (true, _) | (_, true) => LimitRead::NotNeeded,
        (false, false) => LimitRead::Needed,
    }
}

/// Live connection check of all profiles in `config` against the server behind `pool`.
pub async fn check_worker_connections_on(
    config: &AppConfig,
    pool: &CorePool,
    log: StatementLog,
) -> Vec<HorsiesError> {
    let profiles = match checked_worker_profiles(&config.worker_profiles) {
        Ok(profiles) => profiles,
        Err(refusals) => {
            return refusals
                .iter()
                .map(ProfileValueRefused::to_horsies_error)
                .collect();
        }
    };
    match limit_read(&profiles, &config.database) {
        LimitRead::NotNeeded => Vec::new(),
        LimitRead::Needed => match read_connection_limit_on(pool, log).await {
            Ok(limit) => worker_connection_errors(&profiles, &config.database, limit),
            Err(cause) => vec![connection_limit_unreadable_error(&cause)],
        },
    }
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
    match broker_config.pgbouncer_transaction_mode {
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
                    need.task_sends_note()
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
