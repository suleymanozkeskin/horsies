//! Core connection pools.
//!
//! - One pool per role ([`PoolRole`]); each role has its own size.
//! - A pool can keep a reserve: batch checkouts ([`CheckoutClass::Batch`])
//!   pass a gate that leaves [`Reserve::KeepFree`] connections for reserved
//!   users ([`CheckoutClass::Reserved`]: the reaper and per-task writes). No
//!   batch user holds a connection between batches.
//! - The idle ping: a connection that waited in the pool for longer than
//!   [`IdlePing::AfterIdle`] since its check-in is pinged before it is handed
//!   out; [`IdlePing::EveryCheckout`] pings every pooled connection. deadpool
//!   records the last checkout, not the check-in, so the checkout guard
//!   ([`PooledConnection`]) writes the check-in time into the pooled
//!   connection when it is dropped, and the manager's recycle reads it.
//! - A pool can keep connections open ([`KeptOpen`]): a task opens them when
//!   the pool is built and opens new ones when the count falls below it.
//! - A pool closes a connection that waited longer than its bound ([`IdleClose`]), down to the
//!   connections that it keeps open (`upkeep`).
//! - Every pool refuses PgBouncer statement pooling at its first checkout
//!   (`pooling_check`), the session pool included.
//! - A connection that a failure discarded runs nothing more, and leaves its
//!   pool when its guard drops: the guard takes it out of the pool and ends
//!   its client and its driver task at once. A run whose future was dropped
//!   before its reply discards its connection too. A dropped open
//!   transaction discards its connection (the server rolls the transaction
//!   back when the socket closes). A connection whose `COMMIT` has no answer is
//!   not discarded: it waits for the answer in its place of the pool
//!   ([`kept_commits`]). A refusal with `read_only_sql_transaction`
//!   (25006) discards its connection too: its server takes no writes, and
//!   the pool hands the newest returned connection out first, so a kept
//!   connection would meet the same refusal at the next write.
//! - A connection of a pool that keeps its session
//!   ([`StatementProtocol::PreparedPerConnection`]) runs
//!   [`KEPT_SESSION_SETUP_SQL`] once when it opens.
//! - The driver task of each connection keeps the replication-wait warning
//!   in the connection's notice slot (`notice`). A success reply after that
//!   warning is `OutcomeUnknown`
//!   ([`UnknownOutcomeCause::ReplicationWaitCancelled`]), never a confirmed
//!   commit.
//! - A pool opens and drives its connections on the runtime of the process,
//!   or on the runtime of its checkouts ([`ConnectionHome`]): the runner
//!   heartbeat pool, whose writer has a thread and a runtime of its own.
//! - A connection on which a statement sent, or a result read, a payload
//!   above the payload limit (`super::payload`) leaves its pool when its
//!   guard drops: the guard takes it out of the pool and ends its client and
//!   its driver task at once, so the driver's buffers are freed with them.
//!   Inside a transaction the connection stays usable until its guard drops.
//! - A `COMMIT` never gets a cancel request: the request could end its wait for
//!   a synchronous standby, and others would then read a commit that a failover
//!   takes back. At its deadline its outcome is unknown
//!   ([`UnknownOutcomeCause::CommitNotAnswered`]).
//! - A cancel request names a session, not a statement, and the protocol does
//!   not answer it: a request can reach the server after the statement that
//!   it was for. A connection that a run of this module cancelled runs nothing
//!   more. A connection that another task cancelled ([`CancelTarget`]) stays
//!   usable, serves no later checkout ([`LateCancel`]), and leaves its pool
//!   when its guard drops.

use std::fmt;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use deadpool::managed::{
    BuildError, Manager, Metrics, Object, Pool, PoolConfig, PoolError, QueueMode, RecycleError,
    RecycleResult, TimeoutType, Timeouts,
};
use deadpool::Runtime;
use deadpool_postgres::ClientWrapper;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;
use tokio_postgres::error::SqlState;
use tokio_postgres::{AsyncMessage, CancelToken, Row};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::claim_of_call::{is_claim_of_call_locked, ClaimOfCall, HeldByAnother};
use super::connect::{open_connection, ConnectPlan, DriverConnection};
use super::ddl::PartitionDdl;
use super::deadline::{PartitionDdlBound, WorkDeadline, WORST_END_AFTER_DEADLINE};
use super::failure::{
    error_scope, is_undefined_table, sqlstate_subject, CancelRequestOutcome, CheckoutFailure,
    ConnectError, ConnectFailure, ErrorScope, NotSentCause, RefusalCause, ServerState,
    SqlStateSubject, StatementFailure, UnknownOutcomeCause,
};
use super::feed_tap::FeedTap;
use super::idle_transaction::{
    session_idle_bound_sql, session_statement_limit_sql, IdleBoundAtBegin, ServerIdleLimit,
};
use super::install_lock::InstallLockHeld;
use super::leaf_statements::{
    Kept, LeafStatements, LEAF_STATEMENTS_OF_A_CONNECTION, LEAVES_IN_DROP_ORDER,
};
use super::notice::{ConnectionNotices, NoticeSlot};
use super::payload::{OversizedEvictions, OversizedPayload, Payload, PayloadFit, PAYLOAD_LIMIT};
use super::pooling_check::{run_pooling_check, PoolingCheckPassed};
use super::read_ahead::{AheadRead, PreparedForm};
use super::retention_class_cache::RetentionClassCache;
use super::send_defaults_cache::SendDefaultsCache;
use super::session_settings::{CoreSettings, READ_SHARED_SERVER_SQL};
use super::statement::{
    begin_and_query_rows_leaf, execute_count, execute_count_unnamed, prepared_form, prepared_text,
    query_first_rows_unnamed, query_rows, query_rows_leaf, query_rows_together, query_rows_unnamed,
    query_rows_with_follower, run_command, AttemptError, BoundStatement, CommitOfRun,
    CountedFirstRows, CountedRows, FirstAnswer, FollowerAttempt, LargestRow, LeafRun,
    ParameterBytes, ParameterType, SchemaChangeText, SqlScript, Stage, StatementProtocol,
    TogetherRead, CANCEL_GRACE, CANCEL_REQUEST_BOUND,
};
use super::transaction::{PermitReturns, TransactionCommand, BEGIN_STATEMENT_NAME};
#[cfg(any(test, feature = "test-support"))]
use super::transaction::{COMMIT_STATEMENT_NAME, ROLLBACK_STATEMENT_NAME};
use crate::process_runtime::spawn_on_process_runtime;
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::config::child_sizing::WORKER_RESERVED_CONNECTIONS;
use perennial_core_model::core::config::idle_close::IdleClose;
use perennial_core_model::core::width::usize_of_u32;
use perennial_core_model::own_frame::EntryFuture;

mod growth;
mod upkeep;

pub use growth::{Growth, IntervalShare, NeedRule};
use growth::{NextJudgement, Place, Places, PlacesClosed};
use upkeep::Upkeep;

/// PostgreSQL's upper limit of `max_connections`; no pool can be larger.
pub const POSTGRES_MAX_BACKENDS: u32 = 262_143;

/// Python's idle-ping rule: ping a connection that waited in the pool for
/// longer than this since its check-in.
pub const DEFAULT_IDLE_PING_AFTER: Duration = Duration::from_secs(1);

/// The bound of one idle ping. A ping that does not answer in time discards
/// the connection.
pub const IDLE_PING_BOUND: Duration = Duration::from_secs(5);

/// How often the task of a pool that keeps connections open compares the
/// open count with [`KeptOpen`].
pub const KEPT_OPEN_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The planner settings and the search path of the core, each set by `$set` (`SET`, `SET LOCAL`).
/// The reasons are at [`KEPT_SESSION_SETUP_SQL`].
#[macro_export]
macro_rules! core_statement_settings {
    ($set:literal) => {
        concat!(
            $set,
            " jit = off; ",
            $set,
            " plan_cache_mode = force_generic_plan; ",
            $set,
            " enable_seqscan = off; ",
            $set,
            " enable_bitmapscan = off; ",
            $set,
            " search_path = ",
            $crate::db::perennial_search_path!()
        )
    };
}
pub use core_statement_settings;

/// The settings of [`core_statement_settings`] with the values of the server up
/// to the end of the transaction: of its configuration, the database, the role
/// and the connection URL. For statements that are not the core's.
#[macro_export]
macro_rules! server_statement_settings {
    () => {
        "SET LOCAL jit TO DEFAULT; SET LOCAL plan_cache_mode TO DEFAULT; \
         SET LOCAL enable_seqscan TO DEFAULT; SET LOCAL enable_bitmapscan TO DEFAULT; \
         SET LOCAL search_path TO DEFAULT"
    };
}
pub use server_statement_settings;

/// The session settings of every connection that keeps its session (direct
/// and PgBouncer session pooling):
/// - `jit = off`: the core's statements are short; PostgreSQL's JIT compiles a
///   statement when its cost estimate passes `jit_above_cost`, and the compile
///   time then exceeds the run time by orders of magnitude.
/// - `plan_cache_mode = force_generic_plan`: every core statement is shaped for
///   a stable generic plan (verified by the generic-plan SQL suite), avoiding
///   five-execution custom-plan churn and parameter-skew plan flips.
/// - `enable_seqscan = off`: no statement of the core may read a growing table
///   whole; a new statement needs an index for its rows. The one plan of a
///   statement can be made while its table holds a few rows, and it stays until
///   the next `ANALYZE` of the table. Without this setting, such a plan can be a
///   whole-table read that goes on after the table has grown. A table without a
///   useful index is still read whole, so such a table must stay small.
///   Measured: one claim over 40 routes, plan made on a queue of one row, then
///   20,000 due attempts and no `ANALYZE`, PostgreSQL 18.7, median of 9 claims:
///   107 to 111 ms without the setting, 1.1 to 1.3 ms with it. After an `ANALYZE`:
///   1.4 to 1.5 ms without it, 1.0 to 1.7 ms with it.
/// - `enable_bitmapscan = off`: the reads at the front of a queue (a claim, an
///   expiry pass, the notices) go past the index entries of rows that ended. An
///   index scan marks such an entry as dead, so the next read skips it. A bitmap
///   scan never does, and returns each of them again up to the next `VACUUM`. For a
///   queue that was analysed while it was almost empty the two cost nearly the same,
///   so an `ANALYZE` can change from one to the other. Measured: 250 tasks per
///   second, PostgreSQL 18.7, `autovacuum_naptime` 1 min: a claim of 3 tasks read
///   989 pages and 14,777 index entries with a bitmap scan, 30 to 33 pages with an
///   index scan at 35,000 dead rows. Every index of the core is a B-tree, so each
///   read has an index scan in its place. PostgreSQL marks an entry only when no
///   transaction of the server is older than the end of its row, also one in another
///   database. While such a transaction is open, both scans read every entry of an
///   ended row again, and the index scan costs more: 10 waiting entries and 15,000
///   ended ones took 5.0 to 6.7 ms and 13,260 pages, with a bitmap scan 3.5 ms and
///   2,107 pages. After it ends, the next index scan marks them.
/// - `search_path`: the path that the baseline functions bind ([`PERENNIAL_SEARCH_PATH`]).
///   PostgreSQL keeps a plan for one search path. A function that binds none (a rule of a
///   row, the note of an owed notice) takes the path of its caller, so with two paths on one
///   session its plans are made again at each change. Measured: a function of six statements,
///   one call from the session and one from inside a function that binds the path, PostgreSQL
///   18.2: 46 us with the default path of the session, 9 us with this one. Each statement of
///   the core names its objects with their schema, so no answer depends on it.
/// - `default_transaction_isolation = 'read committed'`: a statement that the core
///   sends alone runs at the level that the core's own `BEGIN` names, whatever
///   default the server, the database or the role has.
///
/// A PgBouncer transaction-mode connection does not run it: its server
/// sessions are shared, so a session `SET` would reach other clients. There a
/// statement that the core sends alone runs at the default level of the server.
pub const KEPT_SESSION_SETUP_SQL: &str = concat!(
    core_statement_settings!("SET"),
    "; SET default_transaction_isolation = 'read committed'"
);

/// The SQL condition that a statement asks before its first write, when the
/// core sends it alone and it is right only at READ COMMITTED: the transaction
/// of the statement has that level. When the condition is false the statement
/// writes nothing, and its caller takes the path that begins its own
/// transaction at READ COMMITTED.
///
/// A kept session has the level by [`KEPT_SESSION_SETUP_SQL`]. A connection
/// through PgBouncer in transaction mode does not run that setting. There the
/// default level of the server, the database or the role holds, and it can be
/// above READ COMMITTED.
#[macro_export]
macro_rules! runs_at_read_committed {
    () => {
        "current_setting('transaction_isolation') = 'read committed'"
    };
}
pub use runs_at_read_committed;

pub const PING_SQL: &str = "SELECT 1";

/// Tests only: the two settings of a session around a read that runs alone. PostgreSQL then
/// refuses the read when it writes. No release sends them.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadOnlyProof {
    On,
    Off,
}

#[cfg(any(test, feature = "test-support"))]
impl ReadOnlyProof {
    pub const fn sql(self) -> &'static str {
        match self {
            Self::On => "SET default_transaction_read_only = on",
            Self::Off => "SET default_transaction_read_only = off",
        }
    }
}

/// The setting that a schema change in a transaction runs first: no
/// statement timeout for the rest of the transaction. A role or database
/// default `statement_timeout` would otherwise cancel a migration.
pub(crate) const SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = 0;";

const LOG_TARGET: &str = "perennial.db";

/// What a pool is for. Each role has its own pool and its own size.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PoolRole {
    /// The main URL (`database_url`) of a producer or a handle.
    Main,
    /// The session URL (`PostgresConfig.session_database`): partition maintenance and
    /// the schema install (its state reads, its advisory lock and its
    /// migrations).
    Session,
    /// The worker parent's pool on the main URL: claim loop, batch writers,
    /// and the reserve.
    WorkerProfile,
    /// The fenced runner heartbeat, on its own connection.
    RunnerHeartbeat,
    /// A worker's relay of the outbox of one separate app database.
    AppOutboxRelay,
}

impl PoolRole {
    pub fn as_str(self) -> &'static str {
        match self {
            PoolRole::Main => "main",
            PoolRole::Session => "session",
            PoolRole::WorkerProfile => "worker profile",
            PoolRole::RunnerHeartbeat => "runner heartbeat",
            PoolRole::AppOutboxRelay => "app outbox relay",
        }
    }
}

impl fmt::Display for PoolRole {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Connections a pool keeps free from batch checkouts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reserve {
    NoReserve,
    KeepFree(NonZeroU32),
}

/// Connections a pool keeps open whether or not a checkout asked for them
/// (psycopg's `min_size`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeptOpen {
    /// A connection opens at a checkout only.
    NoConnections,
    /// The pool opens this many connections when it is built, and opens a
    /// new one when the count falls below it.
    Connections(NonZeroU32),
}

/// A pool size, its reserve, the connections it keeps open and how it grows. Only
/// [`PoolSizing::new`], [`PoolSizing::keeping_open`] and `growing` build it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolSizing {
    size: NonZeroU32,
    reserve: Reserve,
    kept_open: KeptOpen,
    growth: Growth,
}

/// A pool size that cannot work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PoolSizingError {
    #[error("a pool needs at least one connection")]
    SizeZero,
    #[error("a pool of {size} connections is above PostgreSQL's limit of {limit}")]
    SizeAboveLimit { size: u32, limit: u32 },
    #[error(
        "a reserve of {reserve} connections leaves no connection for batches in a pool of {size}"
    )]
    ReserveNotBelowSize { size: u32, reserve: u32 },
    #[error("a pool of {size} connections cannot keep {kept} connections open")]
    KeptOpenAboveSize { size: u32, kept: u32 },
}

impl PoolSizing {
    /// Checks that the size is 1 to [`POSTGRES_MAX_BACKENDS`] and that the
    /// reserve leaves at least one connection for batches. The pool keeps no
    /// connection open ([`KeptOpen::NoConnections`]) and grows at once.
    pub fn new(size: u32, reserve: Reserve) -> Result<PoolSizing, PoolSizingError> {
        let Some(size) = NonZeroU32::new(size) else {
            return Err(PoolSizingError::SizeZero);
        };
        if size.get() > POSTGRES_MAX_BACKENDS {
            return Err(PoolSizingError::SizeAboveLimit {
                size: size.get(),
                limit: POSTGRES_MAX_BACKENDS,
            });
        }
        let kept_open = KeptOpen::NoConnections;
        match reserve {
            Reserve::NoReserve => Ok(PoolSizing {
                size,
                reserve,
                kept_open,
                growth: Growth::AtOnce,
            }),
            Reserve::KeepFree(kept) if kept.get() < size.get() => Ok(PoolSizing {
                size,
                reserve,
                kept_open,
                growth: Growth::AtOnce,
            }),
            Reserve::KeepFree(kept) => Err(PoolSizingError::ReserveNotBelowSize {
                size: size.get(),
                reserve: kept.get(),
            }),
        }
    }

    /// This sizing with `kept_open` connections kept open.
    ///
    /// Errors: [`PoolSizingError::KeptOpenAboveSize`] when `kept_open` is
    /// above the size (psycopg refuses a `min_size` above `max_size`).
    pub fn keeping_open(self, kept_open: KeptOpen) -> Result<PoolSizing, PoolSizingError> {
        match kept_open {
            KeptOpen::Connections(kept) if kept.get() > self.size.get() => {
                Err(PoolSizingError::KeptOpenAboveSize {
                    size: self.size.get(),
                    kept: kept.get(),
                })
            }
            KeptOpen::NoConnections | KeptOpen::Connections(_) => {
                Ok(PoolSizing { kept_open, ..self })
            }
        }
    }

    /// The connections the pool keeps open.
    pub fn kept_open(&self) -> KeptOpen {
        self.kept_open
    }

    /// This sizing with the growth `growth`. Pure.
    pub fn growing(self, growth: Growth) -> PoolSizing {
        PoolSizing { growth, ..self }
    }

    /// How the pool opens connections up to its size.
    pub fn growth(&self) -> Growth {
        self.growth
    }

    pub fn size(&self) -> u32 {
        self.size.get()
    }

    pub fn reserve(&self) -> Reserve {
        self.reserve
    }

    /// The most connections batch checkouts may hold at once.
    pub fn batch_limit(&self) -> u32 {
        match self.reserve {
            Reserve::NoReserve => self.size.get(),
            Reserve::KeepFree(kept) => self.size.get() - kept.get(),
        }
    }
}

/// The idle ping of a pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdlePing {
    /// No ping: a dead pooled connection fails its next statement.
    Off,
    /// Ping a connection that waited longer than this since its check-in.
    AfterIdle(Duration),
    /// Ping every pooled connection before it is handed out (psycopg's
    /// `ConnectionPool.check_connection` as a pool's `check`). A connection
    /// that the checkout opens is not pinged: it connected just before.
    EveryCheckout,
}

/// When a pool replaces a connection by age (SQLAlchemy's `pool_recycle`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionAge {
    Unlimited,
    ReplaceAfter(Duration),
}

/// The loop work that a pool carries. It decides the deadline of the worker
/// parent's own work ([`WorkDeadline::worker_parent_work`],
/// [`WorkDeadline::end_write`] and the work of a leaf creation).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoopWork {
    /// The pool serves a handle without a worker parent (a producer, a tool,
    /// a child): its statements have the caller bound of the pool and are
    /// caller work.
    NoLoops,
    /// The pool serves a worker parent, whose loops prove liveness once per
    /// worker beat interval.
    WorkerParent { beat_interval: Duration },
}

/// Everything a pool needs besides the connection plan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolPlan {
    pub role: PoolRole,
    pub sizing: PoolSizing,
    /// The longest a checkout waits for a free connection (gate included).
    /// It is the declared `pool_timeout_seconds`, and longer for the pool of
    /// the database steps of a child, whose steps wait until their wake-up
    /// stops.
    pub checkout_wait: Duration,
    pub idle_ping: IdlePing,
    pub max_age: ConnectionAge,
    pub idle_close: IdleClose,
    pub protocol: StatementProtocol,
}

/// The declared values that the deadlines of a pool come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolDeadlines {
    /// The bound of a unit of work for a caller, its checkout included.
    pub caller_unit: Duration,
    pub loop_work: LoopWork,
}

impl PoolDeadlines {
    /// The deadlines of a pool with no declared value: a unit of work for a
    /// caller has the longest checkout wait of `plan` as its bound, and no
    /// worker loop uses the pool.
    pub fn of_plan(plan: &PoolPlan) -> PoolDeadlines {
        PoolDeadlines {
            caller_unit: plan.checkout_wait,
            loop_work: LoopWork::NoLoops,
        }
    }

    fn caller_work_deadline(&self) -> WorkDeadline {
        WorkDeadline::caller_work(self.caller_unit)
    }

    fn worker_parent_work_deadline(&self) -> WorkDeadline {
        match self.loop_work {
            LoopWork::NoLoops => self.caller_work_deadline(),
            LoopWork::WorkerParent { beat_interval } => {
                WorkDeadline::worker_parent_work(beat_interval)
            }
        }
    }
    fn worker_parent_work_deadline_within(&self, budget_left: Duration) -> WorkDeadline {
        match self.loop_work {
            LoopWork::NoLoops => WorkDeadline::caller_work(self.caller_unit.min(budget_left)),
            LoopWork::WorkerParent { beat_interval } => {
                WorkDeadline::worker_parent_work(beat_interval.min(budget_left))
            }
        }
    }

    fn worker_parent_work_bound(&self) -> Duration {
        match self.loop_work {
            LoopWork::NoLoops => self.caller_unit,
            LoopWork::WorkerParent { beat_interval } => beat_interval,
        }
    }

    fn end_write_deadline(&self) -> WorkDeadline {
        match self.loop_work {
            LoopWork::NoLoops => self.caller_work_deadline(),
            LoopWork::WorkerParent { beat_interval } => {
                WorkDeadline::end_write(beat_interval, beat_interval)
            }
        }
    }

    fn end_write_bound(&self) -> Duration {
        match self.loop_work {
            LoopWork::NoLoops => self.caller_unit,
            LoopWork::WorkerParent { beat_interval } => beat_interval,
        }
    }

    fn end_write_deadline_within(&self, span_left: Duration) -> WorkDeadline {
        match self.loop_work {
            LoopWork::NoLoops => WorkDeadline::caller_work(self.caller_unit.min(span_left)),
            LoopWork::WorkerParent { beat_interval } => {
                WorkDeadline::end_write(beat_interval, span_left)
            }
        }
    }

    /// The time that a transaction of the pool may stay idle between two
    /// statements before the server ends its session: the longest unit of work
    /// of the pool, and the longest end of a statement after its deadline. A
    /// client that runs starts no statement after the deadline of its unit, so
    /// only a client that stands still meets it.
    ///
    /// It is a sum of values that have their own source, not a value of its own.
    /// With the defaults it is 40 s: 30 s for a unit (the bound of a caller's
    /// work, which is also the default beat interval), and 5 s each for a cancel
    /// request and for its reply. A longer unit makes it longer, and then a client
    /// that stands still keeps its locks longer. No answer depends on it: the
    /// server rolls the transaction back, as for a lost connection.
    fn idle_transaction_bound(&self) -> Duration {
        self.caller_unit
            .max(self.worker_parent_work_bound())
            .saturating_add(WORST_END_AFTER_DEADLINE)
    }

    /// The time after which the server ends a statement of the pool that runs with
    /// no transaction around it. The core cancels no such statement that writes, so
    /// without a limit one that waits for a lock would hold its session for as long
    /// as the lock is held. It is the bound of an idle transaction, for the same
    /// reason: after it no caller waits for an answer. PostgreSQL does not end the
    /// wait of a commit by it.
    fn session_limit(&self) -> Duration {
        self.idle_transaction_bound()
    }

    fn leaf_creation_deadline(&self, lock_wait: Duration, lock_steps: NonZeroU32) -> WorkDeadline {
        WorkDeadline::partition_ddl(self.leaf_creation_bound(lock_wait, lock_steps))
    }

    fn leaf_creation_bound(
        &self,
        lock_wait: Duration,
        lock_steps: NonZeroU32,
    ) -> PartitionDdlBound {
        PartitionDdlBound::LeafCreation {
            lock_wait,
            lock_steps,
            work: self.worker_parent_work_bound(),
        }
    }
}

/// Which checkouts the reserve gate applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckoutClass {
    /// Batch work: passes the reserve gate.
    Batch,
    /// Reserved users: never wait on the gate.
    Reserved,
}

/// The lifecycle stage of a pooled connection, as the pool sees it. A
/// discarded connection never goes back to its pool (`close_out_of_pool`),
/// so the pool holds only these two.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectionState {
    /// Opened at this time and not yet returned by a checkout.
    OpenedAt(Instant),
    /// Returned to the pool in a known state at this time.
    ReturnedAt(Instant),
}

/// The count of the prepares of each leaf statement, by its name, of the
/// connections of one pool; tests only.
#[cfg(any(test, feature = "test-support"))]
type LeafPrepares = Arc<std::sync::Mutex<std::collections::HashMap<&'static str, u64>>>;

/// A pooled connection: the driver client with its statement cache, the
/// handle of its driver task, the notice slot that its driver task writes,
/// its state, and the leaf statements that it holds prepared.
pub struct CoreConnection {
    client: ClientWrapper,
    driver: AbortHandle,
    notices: ConnectionNotices,
    state: ConnectionState,
    /// The statements that name a leaf and that this connection holds
    /// prepared ([`PooledConnection::query_leaf`]). They end with the
    /// connection.
    leaf_statements: LeafStatements<tokio_postgres::Statement>,
    /// The followers that this connection holds prepared
    /// ([`PooledConnection::query_with_follower`]). They end with the
    /// connection.
    followers: HeldFollowers,
    idle_bound_at_begin: IdleBoundAtBegin,
    session_setup: SessionSetup,
    server: ServerSeen,
    names: NamesOfConnection,
}

/// What a connection learned and set when it opened.
struct SessionStart {
    idle_bound_at_begin: IdleBoundAtBegin,
    session_setup: SessionSetup,
    server: ServerSeen,
}

/// What a connection set for its session when it opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionSetup {
    /// The connection keeps its session, which has the settings of this script: after a
    /// `RESET ALL` the same script gives them back.
    Ran(Arc<str>),
    /// PgBouncer transaction mode: the server session is shared, so nothing was set.
    /// It has the settings that the pooler and the server gave it.
    SharedSession(CoreSettings),
}

impl SessionSetup {
    /// Whether the session has the settings of the core. A session of its own has them: the
    /// connection does not open when they cannot be set. Pure.
    pub fn core_settings(&self) -> CoreSettings {
        match self {
            Self::Ran(_) => CoreSettings::Present,
            Self::SharedSession(settings) => settings.clone(),
        }
    }
}

/// What a checkout does with a pooled connection before it hands it out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandOut {
    /// Hand it out as it is.
    AsIs,
    /// Ping it first; a failed ping replaces it.
    AfterPing,
}

/// The step of a pooled connection in `state` under `idle_ping`, at `now`.
/// Pure.
fn hand_out(idle_ping: IdlePing, state: ConnectionState, now: Instant) -> HandOut {
    match (idle_ping, state) {
        (IdlePing::Off, ConnectionState::OpenedAt(_) | ConnectionState::ReturnedAt(_))
        | (IdlePing::AfterIdle(_), ConnectionState::OpenedAt(_)) => HandOut::AsIs,
        (IdlePing::AfterIdle(limit), ConnectionState::ReturnedAt(returned_at))
            if now.saturating_duration_since(returned_at) <= limit =>
        {
            HandOut::AsIs
        }
        (IdlePing::AfterIdle(_), ConnectionState::ReturnedAt(_))
        | (
            IdlePing::EveryCheckout,
            ConnectionState::OpenedAt(_) | ConnectionState::ReturnedAt(_),
        ) => HandOut::AfterPing,
    }
}

/// The runtime on which a pool opens its connections and runs the task that
/// drives each of them. A tokio-postgres connection lives only while that
/// task lives, and its socket belongs to that runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionHome {
    /// The runtime of the process ([`crate::process_runtime`]): a connection
    /// serves every runtime and thread of the process, and outlives the
    /// runtime of the caller that opened it.
    ProcessRuntime,
    /// The runtime of the checkout that opens the connection: no work on
    /// another runtime can delay its I/O, and the connection ends with that
    /// runtime. Only for a pool that one runtime alone checks out from (the
    /// runner heartbeat writer, on its own thread). Such a pool keeps no
    /// connection open ([`KeptOpen::NoConnections`]): no runtime of its
    /// checkouts runs when it is built.
    CheckoutRuntime,
}

/// Creates and recycles connections for one pool.
pub struct CoreManager {
    plan: Arc<ConnectPlan>,
    idle_ping: IdlePing,
    max_age: ConnectionAge,
    protocol: StatementProtocol,
    home: ConnectionHome,
    idle_transaction_bound: Duration,
    /// The places of the pool, which count the connections that open now.
    places: Arc<Places>,
    session_limit: Duration,
    names: Arc<SessionNames>,
}

impl CoreManager {
    /// The open and the setup of one connection, for [`Manager::create`].
    ///
    /// The future is an [`EntryFuture`]: each crate that checks a connection out
    /// compiles the checkout again, but not the code that opens a connection. It
    /// costs one allocation for each connection that opens, none for a checkout
    /// of an open one.
    fn open(&self) -> EntryFuture<'_, Result<CoreConnection, ConnectError>> {
        Box::pin(self.open_and_set_up())
    }

    /// Opens one connection and sets its session up.
    async fn open_and_set_up(&self) -> Result<CoreConnection, ConnectError> {
        let names = NamesOfConnection::of_new_connection(&self.names);
        let notices = ConnectionNotices::new();
        let (client, driver) = match self.home {
            ConnectionHome::ProcessRuntime => {
                open_on_process_runtime(Arc::clone(&self.plan), notices.clone()).await?
            }
            ConnectionHome::CheckoutRuntime => {
                open_on_checkout_runtime(&self.plan, notices.clone()).await?
            }
        };
        let abort = driver.abort_handle();
        // Dropping the wrapper on a failed setup aborts the driver task.
        let client = ClientWrapper::new(client, driver);
        let SessionStart {
            idle_bound_at_begin,
            session_setup,
            server,
        } = set_up_session(
            &client,
            self.protocol,
            &self.plan,
            (self.idle_transaction_bound, self.session_limit),
        )
        .await?;
        Ok(CoreConnection {
            client,
            driver: abort,
            notices,
            state: ConnectionState::OpenedAt(Instant::now()),
            leaf_statements: LeafStatements::new(LEAF_STATEMENTS_OF_A_CONNECTION),
            followers: HeldFollowers::default(),
            idle_bound_at_begin,
            session_setup,
            server,
            names,
        })
    }
}

impl Manager for CoreManager {
    type Type = CoreConnection;
    type Error = ConnectError;

    async fn create(&self) -> Result<CoreConnection, ConnectError> {
        let _opening = self.places.opening();
        self.open().await
    }

    async fn recycle(
        &self,
        connection: &mut CoreConnection,
        metrics: &Metrics,
    ) -> RecycleResult<ConnectError> {
        if connection.client.is_closed() {
            return Err(RecycleError::message("the connection is closed"));
        }
        if connection.names.are_unchecked() {
            return Err(RecycleError::message(
                "a session of the pool lost a prepared statement, and no check has passed for this \
                 connection",
            ));
        }
        if let ConnectionAge::ReplaceAfter(limit) = self.max_age {
            if metrics.age() > limit {
                return Err(RecycleError::message(
                    "the connection reached its maximum age",
                ));
            }
        }
        match hand_out(self.idle_ping, connection.state, Instant::now()) {
            HandOut::AsIs => Ok(()),
            HandOut::AfterPing => match connection.client.batch_execute(PING_SQL).await {
                Ok(()) => Ok(()),
                Err(error) => {
                    tracing::debug!(
                        target: LOG_TARGET,
                        %error,
                        "a pooled connection failed its ping: {error}; it is replaced",
                    );
                    Err(RecycleError::message(format!(
                        "the ping before checkout failed: {error}"
                    )))
                }
            },
        }
    }
}

/// Sets up a new connection of a pool, within the plan's connection attempt bound, and
/// gives what each `BEGIN` on it does for the bound of an idle transaction, what it set, and
/// the start of its server, which the same message reads.
///
/// A pool that keeps its session runs [`KEPT_SESSION_SETUP_SQL`] and sets the bound
/// `idle_transaction_bound` ([`session_idle_bound_sql`]) in one script. A pool in
/// PgBouncer transaction mode sets nothing, because the server session is not its own:
/// it reads the value of the server.
///
/// Errors: [`ConnectFailure::SessionSetupFailed`] when the statement fails,
/// [`ConnectFailure::TimedOut`] when it does not end within the bound. The
/// caller drops the connection on either.
async fn set_up_session(
    client: &ClientWrapper,
    protocol: StatementProtocol,
    plan: &ConnectPlan,
    (idle_transaction_bound, session_limit): (Duration, Duration),
) -> Result<SessionStart, ConnectError> {
    let bound = plan.attempt_bound();
    let setup = async {
        match protocol {
            StatementProtocol::PreparedPerConnection => {
                let script = format!(
                    "{KEPT_SESSION_SETUP_SQL}; {}; {}",
                    session_idle_bound_sql(idle_transaction_bound),
                    session_statement_limit_sql(session_limit)
                );
                client
                    .simple_query(&format!("{script}; {READ_SERVER_START_SQL}"))
                    .await
                    .map(|answer| SessionStart {
                        idle_bound_at_begin: IdleBoundAtBegin::HeldBySession {
                            statement_limit: session_limit,
                        },
                        session_setup: SessionSetup::Ran(script.into()),
                        server: ServerSeen::of_script(&answer),
                    })
                    .map_err(|error| (KEPT_SESSION_SETUP_SQL, error))
            }
            StatementProtocol::UnnamedOnly => read_shared_server(client)
                .await
                .map(|(limit, server, settings)| SessionStart {
                    idle_bound_at_begin: IdleBoundAtBegin::SetForEachTransaction(limit),
                    session_setup: SessionSetup::SharedSession(settings),
                    server,
                })
                .map_err(|error| (READ_SHARED_SERVER_SQL.as_str(), error)),
        }
    };
    let cause = match tokio::time::timeout(bound, setup).await {
        Ok(Ok(set_up)) => return Ok(set_up),
        Ok(Err((statement, error))) => ConnectFailure::SessionSetupFailed { statement, error },
        Err(_elapsed) => ConnectFailure::TimedOut { bound },
    };
    Err(ConnectError {
        masked_url: plan.masked_url().clone(),
        cause,
    })
}

/// The bound of an idle transaction that the server gives, the start of that server, and
/// whether the server session has the settings of the core, in one unnamed statement.
async fn read_shared_server(
    client: &ClientWrapper,
) -> Result<(ServerIdleLimit, ServerSeen, CoreSettings), tokio_postgres::Error> {
    let rows = client.query_typed(&READ_SHARED_SERVER_SQL, &[]).await?;
    let row = rows
        .first()
        .expect("an aggregate with no GROUP BY gives one row");
    Ok((
        ServerIdleLimit::of_millis(row.try_get("millis")?),
        ServerSeen::of_read(row.try_get("server_start")?),
        CoreSettings::of_read(
            row.try_get("setting_values")?,
            row.try_get("setting_sources")?,
        ),
    ))
}

/// Open a connection of `plan` and start its driver, both on the runtime of
/// the process ([`ConnectionHome::ProcessRuntime`]): the socket belongs to the
/// runtime that opened it, and the connection lives while its driver runs,
/// so the connection serves every runtime of the process and outlives the
/// runtime of the caller. The driver writes the notices of the connection
/// into `notices`.
///
/// Errors: the [`ConnectError`] of the attempt;
/// [`ConnectFailure::RuntimeUnavailable`] when the process runtime cannot be
/// used (nothing was connected).
async fn open_on_process_runtime(
    plan: Arc<ConnectPlan>,
    notices: ConnectionNotices,
) -> Result<(tokio_postgres::Client, JoinHandle<()>), ConnectError> {
    let masked_url = plan.masked_url().clone();
    let opening = spawn_on_process_runtime(async move {
        let (client, connection) = open_connection(&plan).await?;
        let driver = tokio::spawn(drive_connection(connection, notices));
        Ok::<_, ConnectError>((client, driver))
    })
    .map_err(|refusal| ConnectError {
        masked_url,
        cause: ConnectFailure::RuntimeUnavailable(refusal),
    })?;
    match opening.await {
        Ok(opened) => opened,
        // The process runtime lives in a static and never shuts down, so the
        // open is never cancelled; a panic in it is a defect, resumed here.
        Err(join) => match join.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(join) => unreachable!("the process runtime cancelled a connect: {join}"),
        },
    }
}

/// Open a connection of `plan` and start its driver, both on the runtime of
/// the calling task ([`ConnectionHome::CheckoutRuntime`]): the connection
/// ends with that runtime. The driver writes the notices of the connection
/// into `notices`. A caller that drops this future before it ends drops the
/// connection it was opening.
///
/// Errors: the [`ConnectError`] of the attempt; nothing was connected.
async fn open_on_checkout_runtime(
    plan: &ConnectPlan,
    notices: ConnectionNotices,
) -> Result<(tokio_postgres::Client, JoinHandle<()>), ConnectError> {
    let (client, connection) = open_connection(plan).await?;
    Ok((client, tokio::spawn(drive_connection(connection, notices))))
}

/// Drives one pooled connection until it closes.
///
/// Each notice goes to `notices` before the connection is polled again. The
/// driver forwards a reply to the client only on a later poll than the
/// messages before it, and the server sends a statement's notices before
/// its reply, so the slot holds the mark when the client reads the reply.
/// A pooled connection does not `LISTEN`, so a notification is not kept.
async fn drive_connection(mut connection: DriverConnection, notices: ConnectionNotices) {
    loop {
        match std::future::poll_fn(|context| connection.poll_message(context)).await {
            Some(Ok(AsyncMessage::Notice(notice))) => notices.record(&notice),
            Some(Ok(_notification)) => {}
            Some(Err(error)) => {
                tracing::debug!(
                    target: LOG_TARGET,
                    %error,
                    "a database connection ended with an error: {error}",
                );
                return;
            }
            None => return,
        }
    }
}

/// The reserve gate of a pool.
enum ReserveGate {
    Ungated,
    KeepFree { batch_permits: Arc<Semaphore> },
}

/// A permit of the reserve gate, held for the life of a checkout.
enum GatePermit {
    NotGated,
    Held { _permit: OwnedSemaphorePermit },
}

/// The status of a pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolStatus {
    pub max_size: usize,
    pub open: usize,
    pub idle: usize,
    pub waiting: usize,
}

/// How one statement may write for the running call in the place of a transaction
/// ([`CorePool::autocommit_write`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AutocommitWrite {
    /// As it is.
    Allowed,
    /// Only when the statement holds this claim up to its commit, as its last step
    /// ([`PooledConnection::query_that_holds_the_claim`]).
    HoldsTheClaim(ClaimOfCall),
    /// Not at all: the commit of a transaction reads the feed events that it keeps.
    NotAllowed,
}

/// One core pool.
pub struct CorePool {
    pool: Pool<CoreManager>,
    /// What the pool may have open now ([`Growth`]).
    places: Arc<Places>,
    /// The task that opens the kept connections and closes the idle ones; it ends with this value.
    _upkeep: Upkeep,
    plan: PoolPlan,
    deadlines: PoolDeadlines,
    connect: Arc<ConnectPlan>,
    gate: ReserveGate,
    /// Set once the statement-pooling check passed on this pool; a failure
    /// is not kept.
    pooling_check_passed: OnceCell<PoolingCheckPassed>,
    /// Where the guards of this pool count the connections that left the
    /// pool for a payload above the limit.
    evictions: Arc<OversizedEvictions>,
    /// The tap of the feed events that the transactions of this pool commit,
    /// when the process wants them ([`CorePool::tap_feed`]).
    feed_tap: OnceLock<Arc<FeedTap>>,
    /// Whether the statement names of the connections still mean their own statements.
    names: Arc<SessionNames>,
    /// Rung after each transaction of this pool that may have committed
    /// ([`CorePool::ring_at_commits`]).
    commit_bell: OnceLock<Arc<tokio::sync::Notify>>,
    /// The statements that the connections of this pool sent, for the tests
    /// that pin the round trips of a path.
    #[cfg(any(test, feature = "test-support"))]
    statements_sent: Arc<std::sync::atomic::AtomicU64>,
    /// The same statements by name, for the tests of a pool that other work
    /// uses beside the measured path.
    #[cfg(any(test, feature = "test-support"))]
    sent_by_name: sent_statements::SentOfPool,
    /// The leaf statements that the connections of this pool prepared, by
    /// the name of the statement, for the tests that pin one prepare of a
    /// statement for a connection.
    #[cfg(any(test, feature = "test-support"))]
    leaf_statements_prepared: LeafPrepares,
    /// The retention classes that the connections of this pool read.
    retention_classes: Arc<RetentionClassCache>,
    /// The registry facts that the sends of this pool remember.
    send_defaults: SendDefaultsCache,
    /// The runtime of the connections of this pool.
    home: ConnectionHome,
    /// Ends the waits of the connections whose commit has no answer, with the pool.
    kept_commits: kept_commits::KeptCommits,
}

/// What [`CorePool::tap_feed`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TapFeedOutcome {
    /// The pool taps its feed events into the tap from now on.
    Tapped,
    /// The pool already had a tap; it keeps it and the new tap gets nothing.
    AlreadyTapped,
}

impl CorePool {
    /// From now on, each transaction of this pool that commits keeps the
    /// feed events that it wrote in `tap`, read from the transaction just
    /// before its `COMMIT` ([`FeedTap`]). A connection that is already
    /// checked out keeps the setting that it had at its checkout. A pool has
    /// one tap for its lifetime.
    pub fn tap_feed(&self, tap: Arc<FeedTap>) -> TapFeedOutcome {
        match self.feed_tap.set(tap) {
            Ok(()) => TapFeedOutcome::Tapped,
            Err(_already_set) => TapFeedOutcome::AlreadyTapped,
        }
    }

    /// From now on, each transaction of this pool that commits, or whose
    /// `COMMIT` has no reply, notifies one waiter of `bell`. It costs no
    /// statement. A connection that is already checked out keeps the setting
    /// that it had at its checkout. A pool has one bell for its lifetime: a
    /// second call gives its bell back.
    pub fn ring_at_commits(
        &self,
        bell: Arc<tokio::sync::Notify>,
    ) -> Result<(), Arc<tokio::sync::Notify>> {
        self.commit_bell.set(bell)
    }

    /// Whether the `COMMIT` of a transaction that the running call opens on this pool does
    /// more than to commit: it checks the claim of the attempt that makes the call
    /// ([`super::claim_of_call`]), keeps the feed events ([`Self::tap_feed`]) or rings a
    /// bell ([`Self::ring_at_commits`]). Such a call may not write in autocommit.
    pub fn commit_has_a_duty(&self) -> bool {
        super::claim_of_call::claim_of_running_call().is_some()
            || self.feed_tap.get().is_some()
            || self.commit_bell.get().is_some()
    }

    /// Whether a write of the running call may run in autocommit if it rings
    /// the commit bell itself ([`PooledConnection::ring_commit_bell_after`]):
    /// no claim of a running call to check at commit, and no [`FeedTap`]
    /// ([`Self::tap_feed`]) to read before commit.
    pub fn autocommit_write_allowed(&self) -> bool {
        match self.autocommit_write() {
            AutocommitWrite::Allowed => true,
            AutocommitWrite::HoldsTheClaim(_) | AutocommitWrite::NotAllowed => false,
        }
    }

    /// How one statement may write for the running call in the place of a transaction. The
    /// statement rings the commit bell itself ([`PooledConnection::ring_commit_bell_after`]).
    pub fn autocommit_write(&self) -> AutocommitWrite {
        let claim = super::claim_of_call::claim_of_running_call();
        match (self.feed_tap.get().is_some(), claim) {
            (true, _) => AutocommitWrite::NotAllowed,
            (false, Some(claim)) => AutocommitWrite::HoldsTheClaim(claim),
            (false, None) => AutocommitWrite::Allowed,
        }
    }

    /// How the statements of this pool reach the server: prepared on each
    /// connection, or unnamed for a transaction pooler.
    pub fn protocol(&self) -> StatementProtocol {
        self.plan.protocol
    }

    /// The registry facts that the sends of this pool remember.
    pub fn send_defaults(&self) -> &SendDefaultsCache {
        &self.send_defaults
    }

    /// Builds a pool whose connections open and run on the process runtime
    /// ([`crate::process_runtime`]). Does no I/O: connections open at
    /// checkout. A plan that keeps connections open
    /// ([`KeptOpen::Connections`]) also starts the task that opens them
    /// (`upkeep`), on the process runtime.
    pub fn new(plan: PoolPlan, connect: Arc<ConnectPlan>) -> CorePool {
        let deadlines = PoolDeadlines::of_plan(&plan);
        CorePool::with_home(
            plan,
            connect,
            ConnectionHome::ProcessRuntime,
            deadlines,
            Arc::new(SessionNames::new()),
        )
    }

    /// Builds a pool whose connections open and run on the runtime of the
    /// checkout that opens them ([`ConnectionHome::CheckoutRuntime`]): a
    /// pool that one runtime alone checks out from. Does no I/O.
    ///
    /// # Panics
    ///
    /// When `plan` keeps connections open ([`KeptOpen::Connections`]): a
    /// defect of the caller, since no runtime of the checkouts runs when the
    /// pool is built.
    pub fn on_checkout_runtime(plan: PoolPlan, connect: Arc<ConnectPlan>) -> CorePool {
        let deadlines = PoolDeadlines::of_plan(&plan);
        let names = Arc::new(SessionNames::new());
        CorePool::with_home(
            plan,
            connect,
            ConnectionHome::CheckoutRuntime,
            deadlines,
            names,
        )
    }

    /// [`CorePool::on_checkout_runtime`] for a pool on the URL of this one. Both share what
    /// they know about their sessions: when one of them loses a prepared statement, both
    /// close their connections and check the URL again.
    pub fn on_checkout_runtime_beside(
        &self,
        plan: PoolPlan,
        connect: Arc<ConnectPlan>,
    ) -> CorePool {
        let deadlines = PoolDeadlines::of_plan(&plan);
        let names = Arc::clone(&self.names);
        CorePool::with_home(
            plan,
            connect,
            ConnectionHome::CheckoutRuntime,
            deadlines,
            names,
        )
    }

    /// A pool of one connection beside this one: the same server, settings and
    /// bounds. Does no I/O. Its connection opens at the first checkout, on the
    /// runtime of that checkout, and closes when the pool drops. For work that
    /// must not wait for a connection of this pool.
    pub fn one_connection_beside(&self) -> CorePool {
        let plan = PoolPlan {
            sizing: PoolSizing {
                size: NonZeroU32::MIN,
                reserve: Reserve::NoReserve,
                kept_open: KeptOpen::NoConnections,
                growth: Growth::AtOnce,
            },
            idle_close: IdleClose::Never,
            ..self.plan
        };
        let home = ConnectionHome::CheckoutRuntime;
        let (connect, names) = (Arc::clone(&self.connect), Arc::clone(&self.names));
        CorePool::with_home(plan, connect, home, self.deadlines, names)
            .counting_evictions_in(Arc::clone(&self.evictions))
    }

    /// [`CorePool::new`] with the deadlines of its units of work. The bound of an
    /// idle transaction of its sessions follows from them, so they are known
    /// before the first connection opens.
    pub fn with_deadlines(
        plan: PoolPlan,
        connect: Arc<ConnectPlan>,
        deadlines: PoolDeadlines,
    ) -> CorePool {
        CorePool::with_home(
            plan,
            connect,
            ConnectionHome::ProcessRuntime,
            deadlines,
            Arc::new(SessionNames::new()),
        )
    }

    /// [`CorePool::with_deadlines`] with the connections on `home`.
    fn with_home(
        plan: PoolPlan,
        connect: Arc<ConnectPlan>,
        home: ConnectionHome,
        deadlines: PoolDeadlines,
        names: Arc<SessionNames>,
    ) -> CorePool {
        let places = Arc::new(Places::of(plan.sizing));
        let manager = CoreManager {
            names: Arc::clone(&names),
            plan: Arc::clone(&connect),
            idle_ping: plan.idle_ping,
            max_age: plan.max_age,
            protocol: plan.protocol,
            home,
            idle_transaction_bound: deadlines.idle_transaction_bound(),
            places: Arc::clone(&places),
            session_limit: deadlines.session_limit(),
        };
        let config = PoolConfig {
            max_size: usize_of_u32(plan.sizing.size()),
            timeouts: checkout_timeouts(plan.checkout_wait),
            queue_mode: QueueMode::Lifo,
        };
        let pool: Pool<CoreManager> = match Pool::builder(manager)
            .config(config)
            .runtime(Runtime::Tokio1)
            .build()
        {
            Ok(pool) => pool,
            Err(BuildError::NoRuntimeSpecified) => {
                unreachable!("the pool builder was given the tokio runtime")
            }
        };
        let gate = match plan.sizing.reserve() {
            Reserve::NoReserve => ReserveGate::Ungated,
            Reserve::KeepFree(_) => ReserveGate::KeepFree {
                batch_permits: Arc::new(Semaphore::new(usize_of_u32(plan.sizing.batch_limit()))),
            },
        };
        let upkeep = Upkeep::start(&pool, &places, &plan, home);
        let kept_commits = kept_commits::KeptCommits::new(Arc::clone(&connect));
        CorePool {
            pool,
            places,
            _upkeep: upkeep,
            deadlines,
            plan,
            connect,
            gate,
            pooling_check_passed: OnceCell::new(),
            names,
            evictions: Arc::new(OversizedEvictions::default()),
            feed_tap: OnceLock::new(),
            commit_bell: OnceLock::new(),
            #[cfg(any(test, feature = "test-support"))]
            statements_sent: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            #[cfg(any(test, feature = "test-support"))]
            sent_by_name: sent_statements::SentOfPool::default(),
            #[cfg(any(test, feature = "test-support"))]
            leaf_statements_prepared: LeafPrepares::default(),
            retention_classes: Arc::new(RetentionClassCache::default()),
            send_defaults: SendDefaultsCache::default(),
            home,
            kept_commits,
        }
    }

    pub fn role(&self) -> PoolRole {
        self.plan.role
    }

    /// The pool, counting its evictions for a payload above the limit in
    /// `evictions`, which other pools may share. Builds nothing: no guard of
    /// the pool exists yet.
    pub fn counting_evictions_in(mut self, evictions: Arc<OversizedEvictions>) -> CorePool {
        self.evictions = evictions;
        self
    }

    /// The connections that left this pool for a payload above the limit,
    /// with those of the pools that share its tally.
    #[cfg(any(test, feature = "test-support"))]
    pub fn oversized_evictions(&self) -> u64 {
        self.evictions.total()
    }

    /// The retention classes that the connections of this pool read.
    pub fn retention_class_cache(&self) -> &RetentionClassCache {
        &self.retention_classes
    }

    /// The round trips of the connections of this pool so far: each query,
    /// execute, transaction command, script and DDL is one. A statement that
    /// is written together with its follower is one round trip for both
    /// ([`PooledConnection::query_with_follower`]); a pair in sequence is two.
    /// A prepare is not counted: the first run of a statement on a connection
    /// takes one more exchange with the server.
    #[cfg(any(test, feature = "test-support"))]
    pub fn statements_sent(&self) -> u64 {
        self.statements_sent
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How often this pool sent each statement, by its name.
    #[cfg(any(test, feature = "test-support"))]
    pub fn sent_by_name(&self) -> &sent_statements::SentOfPool {
        &self.sent_by_name
    }

    /// The leaf statements that the connections of this pool prepared so
    /// far: each is one round trip more than the run that needed it
    /// ([`PooledConnection::query_leaf`]).
    #[cfg(any(test, feature = "test-support"))]
    pub fn leaf_statements_prepared(&self) -> u64 {
        self.leaf_statements_prepared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .sum()
    }

    /// The times that the connections of this pool prepared the leaf
    /// statement with the name `statement` so far.
    #[cfg(any(test, feature = "test-support"))]
    pub fn leaf_statements_prepared_of(&self, statement: &str) -> u64 {
        self.leaf_statements_prepared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(statement)
            .copied()
            .unwrap_or(0)
    }

    /// The deadline of a unit of work for a caller that starts now, before
    /// its checkout. The unit passes the same value to its checkout
    /// ([`CorePool::checkout_before`]) and to each of its statements.
    pub fn caller_work_deadline(&self) -> WorkDeadline {
        self.deadlines.caller_work_deadline()
    }

    /// The bound of [`CorePool::caller_work_deadline`].
    pub fn caller_work_bound(&self) -> Duration {
        self.deadlines.caller_unit
    }

    /// The longest wait of a checkout for a free connection: the declared
    /// `pool_timeout_seconds`.
    pub fn checkout_wait_bound(&self) -> Duration {
        self.plan.checkout_wait
    }

    /// The deadline of a unit of the worker parent that starts now, before
    /// its checkout: one runner heartbeat interval on a worker pool, the
    /// caller-work deadline on a pool without worker loops
    /// ([`LoopWork::NoLoops`]).
    pub fn worker_parent_work_deadline(&self) -> WorkDeadline {
        self.deadlines.worker_parent_work_deadline()
    }

    /// The deadline of one send of the durable end path that starts now,
    /// before its checkout: the shorter of `span_left` and one runner
    /// heartbeat interval on a worker pool (or the caller bound on a
    /// pool without worker loops, [`LoopWork::NoLoops`]).
    pub fn end_write_deadline_within(&self, span_left: Duration) -> WorkDeadline {
        self.deadlines.end_write_deadline_within(span_left)
    }

    /// The deadline of the creation of one partition that starts now, before
    /// its checkout: `lock_steps` lock waits of `lock_wait` each, then the work
    /// of a unit of the worker parent on a worker pool, or
    /// the caller bound on a pool without worker loops.
    pub fn leaf_creation_deadline(
        &self,
        lock_wait: Duration,
        lock_steps: NonZeroU32,
    ) -> WorkDeadline {
        self.deadlines.leaf_creation_deadline(lock_wait, lock_steps)
    }

    /// The size of the pool and its reserve.
    pub fn sizing(&self) -> PoolSizing {
        self.plan.sizing
    }

    /// The connection plan that each new connection of the pool opens with.
    pub fn connect_plan(&self) -> &Arc<ConnectPlan> {
        &self.connect
    }

    /// The pool plan (size, checkout wait, protocol).
    #[cfg(any(test, feature = "test-support"))]
    pub fn plan(&self) -> PoolPlan {
        self.plan
    }

    /// Checks out a connection.
    ///
    /// Waits at most `checkout_wait` (gate and pool together). Until the
    /// statement-pooling check has passed on this pool, runs it on the
    /// checked-out connection. Sends nothing else.
    ///
    /// Errors: [`CheckoutFailure`]. After an error nothing was sent and no
    /// connection is held.
    pub async fn checkout(
        &self,
        class: CheckoutClass,
    ) -> Result<PooledConnection, CheckoutFailure> {
        self.checkout_within(class, self.plan.checkout_wait).await
    }

    /// Checks out a connection as [`CorePool::checkout`] does, waiting at
    /// most `wait` or the pool's `checkout_wait`, whichever is shorter. A
    /// zero wait takes a free connection or fails at once.
    ///
    /// Errors: [`CheckoutFailure`]. After an error nothing was sent and no
    /// connection is held.
    pub async fn checkout_within(
        &self,
        class: CheckoutClass,
        wait: Duration,
    ) -> Result<PooledConnection, CheckoutFailure> {
        self.checkout_bounded(class, wait.min(self.plan.checkout_wait))
            .await
    }

    /// Checks out the first connection of a process on this pool, waiting at most
    /// [`ConnectPlan::first_checkout_bound`]. A `checkout_wait` that is shorter
    /// does not cut it: a start that fails at the first host would fail at each
    /// retry.
    ///
    /// Errors: [`CheckoutFailure`]. After an error nothing was sent and no
    /// connection is held.
    pub async fn first_checkout(
        &self,
        class: CheckoutClass,
    ) -> Result<PooledConnection, CheckoutFailure> {
        self.checkout_bounded(class, self.connect.first_checkout_bound())
            .await
    }

    /// Checks out a connection, waiting at most `wait` for all steps together.
    #[compiled_once]
    async fn checkout_bounded(
        &self,
        class: CheckoutClass,
        wait: Duration,
    ) -> Result<PooledConnection, CheckoutFailure> {
        let started = Instant::now();
        // One bound over every step: the gate, deadpool's slot wait, the
        // recycle of each idle connection it tries, the create of a new one,
        // and the statement-pooling check. deadpool runs them one after
        // another, each with its own timeout, so their sum could pass
        // `wait`. A step cut here drops its connection, which is discarded
        // (see `checkout_steps`).
        match tokio::time::timeout(wait, self.checkout_steps(class, started, wait)).await {
            Ok(checked_out) => checked_out,
            Err(_elapsed) => Err(CheckoutFailure::TimedOut {
                role: self.plan.role,
                waited: started.elapsed(),
            }),
        }
    }

    /// The steps of [`CorePool::checkout_bounded`]. The connection is
    /// discarded when it is dropped before the statement-pooling check
    /// passed: a check cut by the bound may leave a transaction open.
    ///
    /// A pool whose statement names are in doubt first checks its URL ([`session_names`]).
    #[compiled_once]
    async fn checkout_steps(
        &self,
        class: CheckoutClass,
        started: Instant,
        wait: Duration,
    ) -> Result<PooledConnection, CheckoutFailure> {
        self.names
            .settle_doubt(&self.connect, self.plan.role)
            .await?;
        let permit = self.pass_gate(class).await?;
        let role = self.plan.role;
        let place = match self.places.take().await {
            Ok(place) => place,
            Err(PlacesClosed) => return Err(CheckoutFailure::PoolClosed { role }),
        };
        let object = match self.checked_connection(started, wait).await {
            Ok(object) => object,
            Err(failure) => {
                drop(place);
                return Err(failure);
            }
        };
        let mut connection = PooledConnection {
            object: Some(object),
            disposition: Disposition::Discard,
            fit: PayloadFit::WithinLimit,
            late_cancel: LateCancel::NotPossible,
            evictions: Arc::clone(&self.evictions),
            protocol: self.plan.protocol,
            connect: Arc::clone(&self.connect),
            plan: self.plan,
            feed_tap: self.feed_tap.get().cloned(),
            commit_bell: self.commit_bell.get().cloned(),
            claim_of_call: super::claim_of_call::claim_of_running_call(),
            #[cfg(any(test, feature = "test-support"))]
            statements_sent: Arc::clone(&self.statements_sent),
            #[cfg(any(test, feature = "test-support"))]
            sent_by_name: self.sent_by_name.clone(),
            #[cfg(any(test, feature = "test-support"))]
            leaf_statements_prepared: Arc::clone(&self.leaf_statements_prepared),
            #[cfg(any(test, feature = "test-support"))]
            step_gate_backend: super::step_gate::GateBackend::NotRead,
            #[cfg(any(test, feature = "test-support"))]
            last_statement: super::statement_sites::FIRST_OF_CHECKOUT,
            #[cfg(any(test, feature = "test-support"))]
            after_reply: super::statement_sites::AfterReply::Give,
            #[cfg(any(test, feature = "test-support"))]
            in_transaction: false,
            retention_classes: Arc::clone(&self.retention_classes),
            home: self.home,
            wait_ends: self.kept_commits.ends(),
            permit,
            place,
        };
        let connect = &self.connect;
        let checked = &mut connection;
        let _passed = self
            .pooling_check_passed
            .get_or_try_init(move || run_pooling_check(checked, role, connect))
            .await?;
        connection.disposition = Disposition::Reusable;
        Ok(connection)
    }

    /// A connection of the pool whose sessions were checked since the last lost name. A loss
    /// can come while the checkout waits for its place or opens the connection: then the
    /// connection closes, and the next one comes after a new check.
    ///
    /// Each round after the first one needs a new loss. The caller bounds the time of all.
    ///
    /// Errors: as [`CorePool::checkout_bounded`]; no connection is held.
    async fn checked_connection(
        &self,
        started: Instant,
        wait: Duration,
    ) -> Result<Object<CoreManager>, CheckoutFailure> {
        loop {
            self.names
                .settle_doubt(&self.connect, self.plan.role)
                .await?;
            let remaining = wait.saturating_sub(started.elapsed());
            let object = self
                .pool
                .timeout_get(&checkout_timeouts(remaining))
                .await
                .map_err(|error| self.checkout_failure(error, started))?;
            if !object.names.are_unchecked() {
                return Ok(object);
            }
            close_out_of_pool(object);
        }
    }

    /// Checks out the connection of a unit of work whose deadline is
    /// `deadline`, as [`CorePool::checkout`] does. The checkout waits at most
    /// the time left of `deadline` (or the checkout cap of its class), and
    /// the pool's `checkout_wait`, whichever is shortest; a connection that
    /// has to be opened is opened within the same time.
    ///
    /// Errors: [`CheckoutFailure`]; `TimedOut` also when `deadline` had
    /// passed before the call (then `waited` is zero: no wait took place). After an error nothing was sent and no
    /// connection is held.
    #[compiled_once]
    pub async fn checkout_before(
        &self,
        class: CheckoutClass,
        deadline: WorkDeadline,
    ) -> Result<PooledConnection, CheckoutFailure> {
        match deadline.checkout_left() {
            Some(wait) => self.checkout_within(class, wait).await,
            None => Err(CheckoutFailure::TimedOut {
                role: self.plan.role,
                waited: Duration::ZERO,
            }),
        }
    }

    /// Checks out a connection within `deadline` and runs one statement on
    /// it, within the same `deadline`.
    #[compiled_once]
    pub async fn query(
        &self,
        class: CheckoutClass,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let mut connection = self
            .checkout_before(class, deadline)
            .await
            .map_err(|cause| not_sent(statement, cause))?;
        connection.query(statement, deadline).await
    }

    /// Checks out a connection within `deadline` and runs one statement that only
    /// reads on it, within the same `deadline` ([`PooledConnection::read`]).
    #[compiled_once]
    pub async fn read(
        &self,
        class: CheckoutClass,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let mut connection = self
            .checkout_before(class, deadline)
            .await
            .map_err(|cause| not_sent(statement, cause))?;
        connection.read(statement, deadline).await
    }

    /// Checks out a connection within `deadline` and runs one statement on
    /// it, within the same `deadline`.
    pub async fn execute(
        &self,
        class: CheckoutClass,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        let mut connection = self
            .checkout_before(class, deadline)
            .await
            .map_err(|cause| not_sent(statement, cause))?;
        connection.execute(statement, deadline).await
    }

    /// Closes the pool: every later checkout fails with `PoolClosed`. Checked
    /// out connections end when their guards drop. A connection that waits for
    /// the answer to its commit closes now.
    pub fn close(&self) {
        self.pool.close();
        self.places.close();
        self.kept_commits.end();
        match &self.gate {
            ReserveGate::Ungated => {}
            ReserveGate::KeepFree { batch_permits } => batch_permits.close(),
        }
    }

    /// Whether [`close`](Self::close) ran.
    pub fn is_closed(&self) -> bool {
        self.pool.is_closed()
    }

    pub fn status(&self) -> PoolStatus {
        let status = self.pool.status();
        PoolStatus {
            max_size: status.max_size,
            open: status.size,
            idle: status.available,
            waiting: status.waiting,
        }
    }

    /// Whether a checkout of `class` that starts now would get its connection
    /// without a wait for another user of the pool: a connection is free, or the
    /// pool may open one. It looks once and holds nothing, so another checkout
    /// can take that connection first. A closed pool has no room.
    pub fn has_room(&self, class: CheckoutClass) -> bool {
        let passes_the_gate = match (&self.gate, class) {
            (ReserveGate::Ungated, _) | (ReserveGate::KeepFree { .. }, CheckoutClass::Reserved) => {
                true
            }
            (ReserveGate::KeepFree { batch_permits }, CheckoutClass::Batch) => {
                batch_permits.available_permits() > 0
            }
        };
        if !passes_the_gate || !self.places.has_a_free_one() {
            return false;
        }
        // The users above the open connections wait for one, or open one.
        let status = self.pool.status();
        status.available > 0 || status.size + status.waiting < status.max_size
    }

    /// The permit of the reserve gate. Waits as long as the caller lets it:
    /// [`CorePool::checkout_within`] bounds the wait.
    async fn pass_gate(&self, class: CheckoutClass) -> Result<GatePermit, CheckoutFailure> {
        let batch_permits = match (&self.gate, class) {
            (ReserveGate::Ungated, _) | (ReserveGate::KeepFree { .. }, CheckoutClass::Reserved) => {
                return Ok(GatePermit::NotGated)
            }
            (ReserveGate::KeepFree { batch_permits }, CheckoutClass::Batch) => {
                Arc::clone(batch_permits)
            }
        };
        match batch_permits.acquire_owned().await {
            Ok(permit) => Ok(GatePermit::Held { _permit: permit }),
            Err(_closed) => Err(CheckoutFailure::PoolClosed {
                role: self.plan.role,
            }),
        }
    }

    fn checkout_failure(
        &self,
        error: PoolError<ConnectError>,
        started: Instant,
    ) -> CheckoutFailure {
        let role = self.plan.role;
        match error {
            PoolError::Timeout(TimeoutType::Wait | TimeoutType::Create | TimeoutType::Recycle) => {
                CheckoutFailure::TimedOut {
                    role,
                    waited: started.elapsed(),
                }
            }
            PoolError::Backend(cause) => CheckoutFailure::ConnectFailed {
                role,
                cause: Box::new(cause),
            },
            PoolError::Closed => CheckoutFailure::PoolClosed { role },
            PoolError::NoRuntimeSpecified => {
                unreachable!("the {role} pool was built with the tokio runtime")
            }
            PoolError::PostCreateHook(_) => {
                unreachable!("the {role} pool has no post-create hook")
            }
        }
    }
}

/// deadpool's timeouts for one checkout: the wait for a free slot and the
/// create of a new connection each get `wait`, and the recycle of each idle
/// connection gets [`IDLE_PING_BOUND`]. deadpool runs them one after another,
/// so [`CorePool::checkout_within`] bounds the whole checkout by `wait` on
/// top of them.
fn checkout_timeouts(wait: Duration) -> Timeouts {
    Timeouts {
        wait: Some(wait),
        create: Some(wait),
        recycle: Some(IDLE_PING_BOUND),
    }
}

fn not_sent(statement: &BoundStatement<'_>, cause: CheckoutFailure) -> StatementFailure {
    StatementFailure::NotSent {
        statement: statement.statement().name(),
        cause: NotSentCause::Checkout(cause),
    }
}

/// What happens to a connection when its guard drops.
///
/// A run marks the connection `Discard` before it sends, and only its
/// settle marks it `Reusable` again. So a run whose future is dropped (a
/// caller's timeout, a cancelled task) leaves the connection out of the
/// pool: its statement may still run, or carry a cancel request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Back to the pool, with the check-in time recorded.
    Reusable,
    /// Out of the pool: the state is unknown (a lost reply, a statement that
    /// may still run, a broken session, a run whose future was dropped).
    Discard,
    /// A `COMMIT` was sent and has no answer. The connection runs nothing more
    /// for this checkout. It keeps its place in the pool until the server
    /// answers ([`kept_commits`]).
    CommitWaits,
}

/// Whether a cancel request that another task sent for the session of a
/// checkout can still reach the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LateCancel {
    /// No other task sent a request.
    NotPossible,
    /// Another task sent one request, and nothing says when it arrives. It
    /// ends at most one statement of the session (SQLSTATE 57014), whichever
    /// runs at its arrival; between two statements it does nothing.
    Possible,
}

/// A checked-out connection. Dropping it returns the connection to its pool,
/// or takes it out of its pool and closes it: after a failure that left its
/// state unknown, after a run that was dropped before its end, after a
/// payload above the limit, or after a cancel request of another task.
pub struct PooledConnection {
    /// The pooled connection: present from the checkout until the drop of
    /// the guard gives it back or takes it out of the pool.
    object: Option<Object<CoreManager>>,
    disposition: Disposition,
    /// Whether the payloads of this checkout keep the connection in its
    /// pool.
    fit: PayloadFit,
    late_cancel: LateCancel,
    evictions: Arc<OversizedEvictions>,
    protocol: StatementProtocol,
    connect: Arc<ConnectPlan>,
    plan: PoolPlan,
    /// The tap of the pool at the checkout of this connection.
    pub(super) feed_tap: Option<Arc<FeedTap>>,
    /// The commit bell of the pool at the checkout of this connection.
    pub(super) commit_bell: Option<Arc<tokio::sync::Notify>>,
    /// The claim that each commit on this connection holds
    /// ([`super::claim_of_call`]): the one of the call that checked it out;
    /// `None` for work that is no call of an attempt.
    pub claim_of_call: Option<super::claim_of_call::ClaimOfCall>,
    #[cfg(any(test, feature = "test-support"))]
    statements_sent: Arc<std::sync::atomic::AtomicU64>,
    #[cfg(any(test, feature = "test-support"))]
    sent_by_name: sent_statements::SentOfPool,
    #[cfg(any(test, feature = "test-support"))]
    leaf_statements_prepared: LeafPrepares,
    /// The server process id that the step gate of this checkout read
    /// ([`super::step_gate`]); tests only.
    #[cfg(any(test, feature = "test-support"))]
    step_gate_backend: super::step_gate::GateBackend,
    /// The statement that this checkout ran last, and what the watch of its
    /// database does with the answer of the running one
    /// ([`super::statement_sites`]); tests only.
    #[cfg(any(test, feature = "test-support"))]
    last_statement: &'static str,
    #[cfg(any(test, feature = "test-support"))]
    after_reply: super::statement_sites::AfterReply,
    #[cfg(any(test, feature = "test-support"))]
    in_transaction: bool,
    retention_classes: Arc<RetentionClassCache>,
    home: ConnectionHome,
    /// What ends the wait of this connection for the answer to a commit.
    wait_ends: Arc<kept_commits::WaitEnds>,
    /// Released after the connection went back to the pool (fields drop in
    /// order).
    permit: GatePermit,
    /// The place in the pool. It is freed after the drop of the guard gave the connection back:
    /// a field drops after the body of `Drop`. A connection that waits for the answer to its
    /// commit takes the place with it.
    place: Place,
}

/// The answer of a statement that ran with a follower
/// ([`PooledConnection::query_with_follower`]).
#[derive(Debug)]
pub struct Followed {
    /// The rows of the statement.
    pub rows: Vec<Row>,
    /// What became of its follower.
    pub follower: FollowerEnd,
}

/// What became of the follower of a statement that the server ran.
#[derive(Debug)]
pub enum FollowerEnd {
    /// The server ran it, after the commit of the statement.
    Ran,
    /// The server refused it, or its answer was lost. The statement keeps
    /// its answer.
    Failed(StatementFailure),
}

/// The prepared forms of the followers that one connection holds
/// ([`PooledConnection::query_with_follower`]), by the name of the follower.
/// A follower is a statement of the program, so the count of the entries is
/// the count of the pairs in its source: no data adds one.
#[derive(Default)]
struct HeldFollowers(Vec<(&'static str, tokio_postgres::Statement)>);

impl HeldFollowers {
    /// The prepared form of `follower`, when the connection holds it.
    fn held(&self, follower: &'static str) -> Option<tokio_postgres::Statement> {
        self.0
            .iter()
            .find(|(name, _prepared)| *name == follower)
            .map(|(_name, prepared)| prepared.clone())
    }

    /// Holds `prepared` as the form of `follower`, in the place of an earlier
    /// one.
    fn hold(&mut self, follower: &'static str, prepared: tokio_postgres::Statement) {
        self.0.retain(|(name, _prepared)| *name != follower);
        self.0.push((follower, prepared));
    }
}

/// What became of the follower of a pair, beside the outcome of its statement
/// ([`split_pair`]).
enum FollowerOutcome {
    /// The statement has no answer: its prepare failed, or the pair gave no
    /// answer at all. The pair does not tell what became of its follower.
    NotTold,
    /// The follower ended: it ran, or it failed. The cancel context is that
    /// of the pair.
    Ended(FollowerAttempt, CancelContext),
    /// The answer of the statement came, and no answer of the follower within
    /// the bound of the pair and the cancel grace.
    NoReply {
        bound: Duration,
        cancel: CancelRequestOutcome,
    },
}

/// Splits the outcome of a pair ([`query_rows_with_follower`]) into the
/// outcome of its statement and what became of its follower. `answered` holds
/// the answer of the statement when it came: its rows or its failure. Pure.
///
/// The answer of the statement stands, whatever the follower did after it. A
/// pair with no answer of its follower within the bound and the grace is a
/// statement that completed after a cancel: its answer is given, and its
/// connection runs nothing more.
///
/// # Panics
///
/// When `outcome` and `answered` disagree: a pair that ended with no answer of
/// its statement, or a prepare of the statement that failed after its answer
/// came.
fn split_pair(
    outcome: BoundedOutcome<FollowerAttempt>,
    answered: Option<Result<Vec<Row>, AttemptError>>,
) -> (BoundedOutcome<Vec<Row>>, FollowerOutcome) {
    match (outcome, answered) {
        (BoundedOutcome::Completed(Ok(attempt)), Some(answer)) => (
            BoundedOutcome::Completed(answer),
            FollowerOutcome::Ended(attempt, CancelContext::NotCancelled),
        ),
        (
            BoundedOutcome::CompletedAfterCancel {
                result: Ok(attempt),
                bound,
            },
            Some(answer),
        ) => (
            BoundedOutcome::CompletedAfterCancel {
                result: answer,
                bound,
            },
            FollowerOutcome::Ended(attempt, CancelContext::CancelledAfter(bound)),
        ),
        (BoundedOutcome::Abandoned { bound, cancel }, Some(answer)) => (
            BoundedOutcome::CompletedAfterCancel {
                result: answer,
                bound,
            },
            FollowerOutcome::NoReply { bound, cancel },
        ),
        (BoundedOutcome::Completed(Err(unprepared)), None) => (
            BoundedOutcome::Completed(Err(unprepared)),
            FollowerOutcome::NotTold,
        ),
        (
            BoundedOutcome::CompletedAfterCancel {
                result: Err(unprepared),
                bound,
            },
            None,
        ) => (
            BoundedOutcome::CompletedAfterCancel {
                result: Err(unprepared),
                bound,
            },
            FollowerOutcome::NotTold,
        ),
        (BoundedOutcome::Abandoned { bound, cancel }, None) => (
            BoundedOutcome::Abandoned { bound, cancel },
            FollowerOutcome::NotTold,
        ),
        (BoundedOutcome::NotAnswered { .. }, Some(_)) => {
            unreachable!("a pair whose statement has its answer is cancelled at its bound")
        }
        (BoundedOutcome::NotAnswered { bound }, None) => (
            BoundedOutcome::NotAnswered { bound },
            FollowerOutcome::NotTold,
        ),
        (BoundedOutcome::EndedAtItsLimit { .. }, _) => {
            unreachable!("a pair sets no limit of its own")
        }
        (
            BoundedOutcome::Completed(Ok(_))
            | BoundedOutcome::CompletedAfterCancel { result: Ok(_), .. },
            None,
        ) => panic!("a pair ended with no answer of its statement"),
        (
            BoundedOutcome::Completed(Err(_))
            | BoundedOutcome::CompletedAfterCancel { result: Err(_), .. },
            Some(_),
        ) => panic!("the prepare of the statement of a pair failed after its answer came"),
    }
}

impl PooledConnection {
    /// Runs one statement and reads every row, within `deadline`. The
    /// parameter bytes that it sent and the largest row that it read count
    /// toward the payload limit of the connection, whatever its outcome: a
    /// row read before an error counts. A caller that drops the run before
    /// it ends leaves the connection discarded, so it leaves its pool at the
    /// drop of the guard whatever it carried.
    ///
    /// No transaction is open on this connection, so the statement commits at its
    /// end, and the core never cancels it ([`CommitOfRun`]). Use [`Self::read`] for a
    /// statement that only reads.
    pub async fn query(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        self.query_showing(statement, CommitOfRun::ShowsItsWrites, deadline)
            .await
    }

    /// Runs one statement that writes and locks no row, with no transaction around
    /// it, and reads every row. The core cancels it at `deadline`.
    ///
    /// Tests run it in a session whose transactions are read-only, so PostgreSQL
    /// refuses a statement that writes (25006).
    ///
    /// Errors: as [`Self::query`].
    pub async fn read(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        #[cfg(any(test, feature = "test-support"))]
        self.set_read_only_proof(ReadOnlyProof::On).await;
        let answer = self
            .query_showing(statement, CommitOfRun::ShowsNothing, deadline)
            .await;
        #[cfg(any(test, feature = "test-support"))]
        self.set_read_only_proof(ReadOnlyProof::Off).await;
        answer
    }

    /// [`Self::query`] inside the open transaction of this connection.
    pub(super) async fn query_in_transaction(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        self.query_showing(statement, CommitOfRun::ShowsNothing, deadline)
            .await
    }

    /// Runs `statement`, whose commit shows `commit` to others.
    #[compiled_once]
    async fn query_showing(
        &mut self,
        statement: &BoundStatement<'_>,
        commit: CommitOfRun,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let name = statement.statement().name();
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = self.bounding(name, commit, deadline)?;
        self.start_run(&bounding);
        let sent = ParameterBytes::default();
        let read = LargestRow::default();
        let outcome = run_bounded(
            query_rows(
                &self.pooled().client,
                self.protocol,
                statement,
                &sent,
                &read,
            ),
            bounding,
            || self.cancel_target(),
        )
        .await;
        self.carried(name, Payload::SentParameters(sent.encoded()));
        self.carried(name, Payload::ReadRow(read.bytes()));
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// Runs `statement` in autocommit, within `deadline`. The statement holds `claim`, the claim
    /// of the running call, as its last step, and it writes nothing when it cannot.
    ///
    /// When another transaction holds the claim, the statement is refused at once. Then this
    /// waits for that transaction with no lock held, as the commit of a transaction does
    /// ([`super::Transaction::commit`]): most often it ends the attempt.
    ///
    /// Errors: as [`Self::query`]. The claim is gone; or it is still held after the other
    /// transaction, which changed nothing of it (the same call again can pass).
    pub async fn query_that_holds_the_claim(
        &mut self,
        statement: &BoundStatement<'_>,
        claim: ClaimOfCall,
        deadline: WorkDeadline,
    ) -> Result<Vec<Row>, StatementFailure> {
        let refused = match self.query(statement, deadline).await {
            Err(refused) if is_claim_of_call_locked(&refused) => refused,
            answer => return answer,
        };
        match claim.hold_on(self, HeldByAnother::Wait, deadline).await {
            Ok(()) => Err(refused),
            Err(ended) => Err(ended),
        }
    }

    /// Runs `statement` and then its `follower`, within `deadline`: the server
    /// runs `follower` in a transaction of its own, after the commit of
    /// `statement`. Gives the rows of `statement` as [`Self::query`] does, and
    /// what became of the follower. The payloads of both count toward the
    /// limit of the connection.
    ///
    /// A connection that holds the prepared form of `follower` runs the pair
    /// in one round trip ([`Self::pair_in_one_round_trip`]). Each other pair
    /// runs in sequence ([`Self::pair_in_sequence`]): the first pair of a
    /// connection, each pair of a pool for a transaction pooler, and in tests
    /// each pair of a task with a step gate or of a database with a watch.
    ///
    /// The follower never changes the answer of `statement`: not a follower
    /// that the server refuses, not one whose answer is lost, not one that
    /// cannot be prepared, and not one that gives no answer within
    /// `deadline`. A follower that the server refused leaves the connection
    /// usable; each other failure of a follower leaves it discarded, so it
    /// leaves its pool.
    ///
    /// What the caller must give: no open transaction on this connection, and
    /// a follower whose commit waits for no flush and no standby. A follower
    /// that reads a table sets `synchronous_commit` off for its own
    /// transaction (`set_config('synchronous_commit', 'off', true)`): a read
    /// can write WAL, and then a commit with the default setting waits. A
    /// warning of a cancelled wait of the follower would be read as a warning
    /// of `statement` ([`super::notice`]).
    ///
    /// Errors: as [`Self::query`], for `statement`. The answer does not tell
    /// what became of the follower then.
    pub async fn query_with_follower(
        &mut self,
        statement: &BoundStatement<'_>,
        follower: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Followed, StatementFailure> {
        match self.held_follower(follower.statement().name()) {
            Some(prepared) => {
                let follower = (follower, &prepared);
                self.pair_in_one_round_trip(statement, follower, deadline)
                    .await
            }
            None => self.pair_in_sequence(statement, follower, deadline).await,
        }
    }

    /// The prepared form of `follower` with which its pair goes in one round
    /// trip, when this connection holds one. It holds none before its first
    /// pair, and never on a pool for a transaction pooler
    /// ([`Self::hold_follower`]). In a test whose task has a step gate, or
    /// whose database has a watch, each statement stops at a site of its own.
    fn held_follower(&self, follower: &'static str) -> Option<tokio_postgres::Statement> {
        #[cfg(any(test, feature = "test-support"))]
        {
            if self.runs_each_statement_at_its_site() {
                return None;
            }
        }
        self.pooled().followers.held(follower)
    }

    /// The pair of [`Self::query_with_follower`] as one pipeline
    /// ([`query_rows_with_follower`]): both statements are written before an
    /// answer of either is read, so the pair costs one round trip.
    ///
    /// `deadline` bounds the pair. When it ends after the answer of
    /// `statement` came, the pool cancels the follower, and the answer of
    /// `statement` stands: also when the follower gives no answer within the
    /// cancel grace ([`split_pair`]). The connection is discarded then. When it
    /// ends before that answer, nothing is cancelled: `statement` can write.
    ///
    /// Errors: as [`Self::query`], for `statement`.
    async fn pair_in_one_round_trip(
        &mut self,
        statement: &BoundStatement<'_>,
        (follower, prepared_follower): (&BoundStatement<'_>, &tokio_postgres::Statement),
        deadline: WorkDeadline,
    ) -> Result<Followed, StatementFailure> {
        let name = statement.statement().name();
        let follower_name = follower.statement().name();
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        {
            sent_statements::record(follower_name);
            self.sent_by_name.record(follower_name);
        }
        let left = self.time_left(name, deadline)?;
        let bound = deadline.statement_bound();
        self.start_run(&Bounding::NeverCancelled {
            wait: left,
            bound,
            limit: ServerLimit::NotAtTheDeadline,
        });
        let (sent, read) = (ParameterBytes::default(), LargestRow::default());
        let (follower_sent, follower_read) = (ParameterBytes::default(), LargestRow::default());
        let first_answer = FirstAnswer::default();
        let outcome = {
            // On the heap: the pair holds the runs of two statements.
            let mut pair = Box::pin(query_rows_with_follower(
                &self.pooled().client,
                (statement, &sent, &read),
                (follower, &follower_sent, &follower_read),
                prepared_follower,
                &first_answer,
            ));
            match tokio::time::timeout(left, &mut pair).await {
                Ok(result) => BoundedOutcome::Completed(result),
                // The statement has committed, and the commit of its follower waits
                // for no standby: a cancel request can end only the follower.
                Err(_elapsed) if first_answer.is_there() => {
                    cancel_and_wait(pair.as_mut(), bound, self.cancel_target()).await
                }
                Err(_elapsed) => BoundedOutcome::NotAnswered { bound },
            }
        };
        if let BoundedOutcome::CompletedAfterCancel { .. } | BoundedOutcome::Abandoned { .. } =
            &outcome
        {
            self.disposition = Disposition::Discard;
        }
        self.carried(name, Payload::SentParameters(sent.encoded()));
        self.carried(name, Payload::ReadRow(read.bytes()));
        self.carried(
            follower_name,
            Payload::SentParameters(follower_sent.encoded()),
        );
        self.carried(follower_name, Payload::ReadRow(follower_read.bytes()));
        let (of_statement, of_follower) = split_pair(outcome, first_answer.take());
        let settled = self.settle(name, of_statement);
        // Before the failure of the statement is given: a follower whose end
        // leaves the state of the connection unknown discards it.
        let follower = self.follower_end(follower_name, of_follower);
        let rows = settled?;
        match follower {
            Some(follower) => Ok(Followed { rows, follower }),
            None => panic!("the pair of `{name}` gave rows and no end of `{follower_name}`"),
        }
    }

    /// What became of `follower`, as the caller of the pair reads it; none
    /// when the pair does not tell ([`FollowerOutcome::NotTold`]). A failure of
    /// the follower is sorted as the failure of a statement
    /// ([`Self::classify`]), which discards a connection whose state is not
    /// known. A follower that gave no reply discards the connection.
    ///
    /// A follower that the server refused leaves the connection usable, and
    /// the connection keeps its prepared form: the next pair goes in one
    /// round trip again.
    fn follower_end(
        &mut self,
        follower: &'static str,
        outcome: FollowerOutcome,
    ) -> Option<FollowerEnd> {
        match outcome {
            FollowerOutcome::NotTold => None,
            FollowerOutcome::Ended(FollowerAttempt::Ran, _cancel) => Some(FollowerEnd::Ran),
            FollowerOutcome::Ended(FollowerAttempt::Failed(attempt), cancel) => Some(
                FollowerEnd::Failed(self.classify(follower, attempt, cancel)),
            ),
            FollowerOutcome::NoReply { bound, cancel } => {
                self.discard();
                Some(FollowerEnd::Failed(StatementFailure::OutcomeUnknown {
                    statement: follower,
                    cause: UnknownOutcomeCause::NoReplyWithinBound {
                        bound,
                        grace: CANCEL_GRACE,
                        cancel,
                    },
                }))
            }
        }
    }

    /// Tests only: turns the read-only default of the session on before a read
    /// that runs alone, and off after it. A pool for a transaction pooler has no
    /// session of its own, and proves nothing. A failed setting has no answer here:
    /// the next run on the connection meets its cause.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn set_read_only_proof(&self, proof: ReadOnlyProof) {
        match (self.protocol, self.disposition) {
            (StatementProtocol::PreparedPerConnection, Disposition::Reusable) => {
                let _set = run_command(&self.pooled().client, proof.sql()).await;
            }
            (StatementProtocol::PreparedPerConnection | StatementProtocol::UnnamedOnly, _) => {}
        }
    }

    /// Tests only: whether each statement of this connection stops at a site
    /// of its own: its task has a step gate ([`super::step_gate`]), or its
    /// database has a watch ([`super::statement_sites`]).
    #[cfg(any(test, feature = "test-support"))]
    fn runs_each_statement_at_its_site(&self) -> bool {
        super::step_gate::has_step_gate()
            || super::statement_sites::is_watched(self.connect.first_attempt().get_dbname())
    }

    /// The pair of [`Self::query_with_follower`] in sequence: `statement` as
    /// [`Self::query`] runs it, and `follower` after its answer, so the server
    /// runs the follower after that commit. A statement that fails has no
    /// follower here.
    ///
    /// The answer of `statement` is read before the follower is prepared or
    /// written, so nothing of the follower can delay it. A follower that ran
    /// leaves its prepared form with the connection, and the next pair goes
    /// in one round trip ([`Self::hold_follower`]).
    ///
    /// In tests, each statement stops at its own site here: the gate of an
    /// explorer holds each of the two apart, and a watch can act at each: it
    /// can cut the follower of a statement that committed.
    ///
    /// Errors: as [`Self::query`], for `statement`.
    async fn pair_in_sequence(
        &mut self,
        statement: &BoundStatement<'_>,
        follower: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<Followed, StatementFailure> {
        let rows = self.query(statement, deadline).await?;
        // The commit of a follower waits for no standby, so a cancel is safe.
        let ran = self
            .query_showing(follower, CommitOfRun::ShowsNothing, deadline)
            .await;
        let follower = match ran {
            Ok(_rows) => {
                self.hold_follower(follower, deadline).await;
                FollowerEnd::Ran
            }
            Err(failure) => FollowerEnd::Failed(failure),
        };
        Ok(Followed { rows, follower })
    }

    /// Holds the prepared form of `follower`, which just ran on this
    /// connection, so that its next pair goes in one round trip. The run left
    /// the form in the cache of the connection, so this reads it with no round
    /// trip.
    ///
    /// A pool for a transaction pooler holds nothing: it prepares no
    /// statement, and it writes one statement in one write. So each of its
    /// pairs runs in sequence.
    ///
    /// A connection that the run of the follower left discarded holds
    /// nothing and stays discarded: a follower that ran to its end after the
    /// cancel request at its bound is such a run, and that request can still
    /// reach the backend.
    ///
    /// A form that cannot be read within `deadline` is not held. After the
    /// deadline nothing is read. A read that fails discards the connection:
    /// its cache did not hold what its last run prepared. So does a caller
    /// that drops the read before it ends.
    async fn hold_follower(&mut self, follower: &BoundStatement<'_>, deadline: WorkDeadline) {
        let name = follower.statement().name();
        match self.protocol {
            StatementProtocol::PreparedPerConnection => {}
            StatementProtocol::UnnamedOnly => return,
        }
        match self.disposition {
            Disposition::Reusable => {}
            Disposition::Discard | Disposition::CommitWaits => return,
        }
        let Ok(bounding) = self.bounding(name, CommitOfRun::ShowsNothing, deadline) else {
            return;
        };
        self.discard();
        let read = run_bounded(
            prepared_form(&self.pooled().client, follower),
            bounding,
            || self.cancel_target(),
        )
        .await;
        match read {
            BoundedOutcome::Completed(Ok(prepared)) => {
                self.disposition = Disposition::Reusable;
                self.pooled_mut().followers.hold(name, prepared);
            }
            BoundedOutcome::Completed(Err(_))
            | BoundedOutcome::CompletedAfterCancel { .. }
            | BoundedOutcome::Abandoned { .. }
            | BoundedOutcome::EndedAtItsLimit { .. }
            | BoundedOutcome::NotAnswered { .. } => self.discard(),
        }
    }

    /// Runs one statement and reads the count of affected rows, within
    /// `deadline`. The parameter bytes that it sent count toward the payload
    /// limit of the connection, whatever its outcome. A caller that drops
    /// the run before it ends leaves the connection discarded.
    ///
    /// No transaction is open on this connection, so the statement commits at its
    /// end, and the core never cancels it ([`CommitOfRun`]).
    pub async fn execute(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        self.execute_showing(statement, CommitOfRun::ShowsItsWrites, deadline)
            .await
    }

    /// [`Self::execute`] for a write that a later pass repeats until it holds
    /// ([`CommitOfRun::RepeatedUntilItHolds`]): the core cancels it at `deadline`.
    ///
    /// Errors: as [`Self::execute`]. After each of them the write can have happened or
    /// not, and the caller leaves the repeat to its next pass.
    pub async fn execute_repeated(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        self.execute_showing(statement, CommitOfRun::RepeatedUntilItHolds, deadline)
            .await
    }

    /// [`Self::execute`] inside the open transaction of this connection.
    pub(super) async fn execute_in_transaction(
        &mut self,
        statement: &BoundStatement<'_>,
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        self.execute_showing(statement, CommitOfRun::ShowsNothing, deadline)
            .await
    }

    /// Runs `statement`, whose commit shows `commit` to others.
    #[compiled_once]
    async fn execute_showing(
        &mut self,
        statement: &BoundStatement<'_>,
        commit: CommitOfRun,
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        let name = statement.statement().name();
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = self.bounding(name, commit, deadline)?;
        self.start_run(&bounding);
        let sent = ParameterBytes::default();
        let outcome = run_bounded(
            execute_count(&self.pooled().client, self.protocol, statement, &sent),
            bounding,
            || self.cancel_target(),
        )
        .await;
        self.carried(name, Payload::SentParameters(sent.encoded()));
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// The driver client, for the statement-pooling check and the listener's
    /// probes. Statements go through [`PooledConnection::query`] and
    /// [`PooledConnection::execute`].
    pub fn client(&self) -> &tokio_postgres::Client {
        &self.pooled().client
    }

    /// The retention classes that the connections of this pool read.
    pub fn retention_class_cache(&self) -> &RetentionClassCache {
        &self.retention_classes
    }

    /// The driver client, mutable: the registration of a worker runs its
    /// statements in one driver transaction on it
    /// ([`perennial_core_store::broker::registries::register_worker`]). The caller bounds
    /// the work and discards the connection when the work was cut. A failure of the work goes
    /// to [`Self::note_failure_of_driver_work`], because the pool does not see it.
    ///
    /// The driver prepares each statement by a name that it counts itself
    /// (`s0`, `s1`), so the connection must keep its session.
    ///
    /// # Panics
    ///
    /// - When the pool sends unnamed statements only: it can be behind PgBouncer
    ///   in transaction mode, where another process can hold the same names on the
    ///   same server connection (SQLSTATE 42P05). Such work takes the session pool.
    /// - When the guard holds no connection: only its drop takes it, and no
    ///   method runs after the drop.
    pub fn session_client_mut(&mut self) -> &mut tokio_postgres::Client {
        assert_eq!(
            self.protocol,
            StatementProtocol::PreparedPerConnection,
            "the driver client of the pool {:?} was taken for named statements, and its \
             connections may not keep their session",
            self.plan.role,
        );
        match &mut self.object {
            Some(object) => &mut object.client,
            None => panic!("a checkout guard ran a method after its drop took its connection"),
        }
    }

    /// Reads `failure`, with which work on [`Self::session_client_mut`] ended. When the server
    /// lost the name of a statement of the driver, the connection is discarded, and the pool
    /// checks its URL before the next checkout, as after a lost name of its own statements.
    pub fn note_failure_of_driver_work(&mut self, failure: &StatementFailure) {
        if let StatementFailure::StatementRefused {
            cause: RefusalCause::Server(error),
            ..
        } = failure
        {
            if says_that_a_name_is_lost(error.code()) {
                self.end_after_a_lost_name();
            }
        }
    }

    /// Ends this connection after its server lost the name of a statement, and puts the pool in
    /// doubt: it checks its URL before the next checkout.
    fn end_after_a_lost_name(&mut self) {
        self.pooled().names.doubt();
        self.discard();
    }

    /// The pooled connection of the guard.
    ///
    /// # Panics
    ///
    /// When the guard holds no connection: only its drop takes it, and no
    /// method runs after the drop.
    fn pooled(&self) -> &CoreConnection {
        match &self.object {
            Some(object) => object,
            None => panic!("a checkout guard ran a method after its drop took its connection"),
        }
    }

    /// The pooled connection of the guard, mutable: for the leaf statements
    /// that it holds prepared.
    ///
    /// # Panics
    ///
    /// As [`Self::pooled`].
    fn pooled_mut(&mut self) -> &mut CoreConnection {
        match &mut self.object {
            Some(object) => object,
            None => panic!("a checkout guard ran a method after its drop took its connection"),
        }
    }

    /// The fit of the checkout after a run of `statement` that carried
    /// `payload`. A run past the limit marks the connection to leave its
    /// pool when the guard drops; the run's own outcome stands, and the
    /// connection keeps running statements until then.
    fn carried(&mut self, statement: &'static str, payload: Payload) {
        self.fit = self.fit.after(statement, payload);
    }

    /// Marks the connection to be discarded when the guard drops. A connection
    /// whose commit has no answer goes on waiting for it: a transaction that is
    /// dropped inside its commit discards its connection too.
    pub fn discard(&mut self) {
        self.disposition = match self.disposition {
            Disposition::Reusable | Disposition::Discard => Disposition::Discard,
            Disposition::CommitWaits => Disposition::CommitWaits,
        };
    }

    /// Records that another task sent a cancel request to the
    /// [`PooledConnection::cancel_target`] of this connection. The connection
    /// keeps running statements, and leaves its pool when the guard drops.
    pub fn expect_late_cancel(&mut self) {
        self.late_cancel = LateCancel::Possible;
    }

    pub fn late_cancel(&self) -> LateCancel {
        self.late_cancel
    }

    /// Tests only: when the running task has a step gate
    /// ([`super::step_gate`]), reports `statement` and the server process id
    /// of this connection to it and waits until the explorer releases the
    /// statement. The first gate of a checkout reads the process id; no
    /// transaction of the checkout is open then. With no gate, it does
    /// nothing.
    #[cfg(any(test, feature = "test-support"))]
    async fn wait_at_step_gate(&mut self, statement: &'static str) {
        use super::step_gate::{has_step_gate, read_backend_pid, wait_at_step_gate, GateBackend};
        if !has_step_gate() {
            return;
        }
        let backend_pid = match self.step_gate_backend {
            GateBackend::Read(pid) => pid,
            GateBackend::NotRead => {
                let pid = read_backend_pid(&self.pooled().client).await;
                self.step_gate_backend = GateBackend::Read(pid);
                pid
            }
        };
        wait_at_step_gate(statement, backend_pid).await;
    }

    /// Tests only: the gate of the explorer ([`super::step_gate`]), then the
    /// site of `statement` ([`super::statement_sites`]): a watch of this
    /// database can hold the run here, lose the connection, or make the server
    /// refuse the statement.
    ///
    /// Errors, as the watch says: `NotSent` with a closed connection, or
    /// `StatementRefused`.
    #[cfg(any(test, feature = "test-support"))]
    async fn before_statement(&mut self, statement: &'static str) -> Result<(), StatementFailure> {
        use super::statement_sites::{reach, BeforeSend, Reached, SiteEffect};
        self.wait_at_step_gate(statement).await;
        let effect = match statement {
            BEGIN_STATEMENT_NAME => {
                self.in_transaction = true;
                SiteEffect::Bracket
            }
            COMMIT_STATEMENT_NAME => {
                self.in_transaction = false;
                SiteEffect::Committed
            }
            ROLLBACK_STATEMENT_NAME => {
                self.in_transaction = false;
                SiteEffect::Bracket
            }
            _ if self.in_transaction => SiteEffect::Open,
            _ => SiteEffect::Committed,
        };
        let reached = Reached {
            statement,
            after: self.last_statement,
            effect,
        };
        let steps = reach(self.connect.first_attempt().get_dbname(), reached);
        self.last_statement = statement;
        self.after_reply = steps.after;
        match steps.before {
            BeforeSend::Send => Ok(()),
            BeforeSend::HoldThenSend(hold) => {
                Box::pin(tokio::time::sleep(hold)).await;
                Ok(())
            }
            BeforeSend::LoseConnection => {
                self.discard();
                Err(StatementFailure::NotSent {
                    statement,
                    cause: NotSentCause::ConnectionClosed,
                })
            }
            BeforeSend::Refuse => Err(self.refused_in_its_place(statement).await),
        }
    }

    /// Tests only: the refusal of `statement` by the server. A block that raises
    /// runs in its place ([`super::statement_sites::REFUSAL_SQL`]), so an open
    /// transaction is aborted as by the statement itself, and a refused `COMMIT`
    /// ends its transaction.
    #[cfg(any(test, feature = "test-support"))]
    async fn refused_in_its_place(&mut self, statement: &'static str) -> StatementFailure {
        let client = &self.pooled().client;
        let refused = run_command(client, super::statement_sites::REFUSAL_SQL).await;
        if statement == COMMIT_STATEMENT_NAME {
            run_command(client, "ROLLBACK")
                .await
                .expect("the server ends the refused transaction");
        }
        match refused {
            Err(attempt) => self.classify(statement, attempt, CancelContext::NotCancelled),
            Ok(()) => panic!("the block that raises ran in the place of `{statement}`"),
        }
    }

    /// Tests only: [`Self::settle`], then the answer as the watch of this
    /// database says ([`super::statement_sites`]): at once, after a hold, or
    /// as a lost reply of a statement that the server ran.
    #[cfg(any(test, feature = "test-support"))]
    async fn settle_at_its_site<T>(
        &mut self,
        statement: &'static str,
        outcome: BoundedOutcome<T>,
    ) -> Result<T, StatementFailure> {
        use super::statement_sites::AfterReply;
        let answer = self.settle(statement, outcome);
        match std::mem::replace(&mut self.after_reply, AfterReply::Give) {
            AfterReply::Give => answer,
            AfterReply::HoldThenGive(hold) => {
                Box::pin(tokio::time::sleep(hold)).await;
                answer
            }
            AfterReply::LoseReply => {
                let _run = answer?;
                self.discard();
                Err(StatementFailure::OutcomeUnknown {
                    statement,
                    cause: UnknownOutcomeCause::NoReplyWithinBound {
                        bound: Duration::ZERO,
                        grace: CANCEL_GRACE,
                        cancel: super::CancelRequestOutcome::Sent,
                    },
                })
            }
        }
    }

    /// Prepares the connection for one run: unless the run settles
    /// ([`Self::settle`]), it is discarded, or it waits for the answer to a commit
    /// ([`Disposition::CommitWaits`]). And its notice slot is empty, so a mark
    /// read after the reply belongs to this run.
    fn start_run(&mut self, bounding: &Bounding) {
        #[cfg(any(test, feature = "test-support"))]
        self.statements_sent
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.disposition = match bounding {
            Bounding::Unbounded | Bounding::CancelAfter { .. } => Disposition::Discard,
            Bounding::NeverCancelled { .. } => Disposition::CommitWaits,
        };
        self.pooled().notices.clear();
    }

    /// Refuses to send on a discarded or closed connection.
    fn ensure_usable(&mut self, statement: &'static str) -> Result<(), StatementFailure> {
        match (self.disposition, self.pooled().client.is_closed()) {
            (Disposition::Discard | Disposition::CommitWaits, _) => {
                Err(StatementFailure::NotSent {
                    statement,
                    cause: NotSentCause::ConnectionDiscarded,
                })
            }
            (Disposition::Reusable, false) if self.pooled().names.are_unchecked() => {
                self.discard();
                Err(StatementFailure::NotSent {
                    statement,
                    cause: NotSentCause::ConnectionDiscarded,
                })
            }
            (Disposition::Reusable, true) => {
                self.discard();
                Err(StatementFailure::NotSent {
                    statement,
                    cause: NotSentCause::ConnectionClosed,
                })
            }
            (Disposition::Reusable, false) => {
                #[cfg(any(test, feature = "test-support"))]
                {
                    sent_statements::record(statement);
                    self.sent_by_name.record(statement);
                }
                Ok(())
            }
        }
    }

    /// What the connection set for its session when it opened.
    pub fn session_setup(&self) -> &SessionSetup {
        &self.pooled().session_setup
    }

    /// Runs one transaction-control command (simple query protocol, no
    /// parameters) within `deadline`, with the same three outcomes as a
    /// statement. A `COMMIT` is never cancelled ([`CommitOfRun`]): with no reply at
    /// its deadline it is `OutcomeUnknown`, and its connection waits for the reply
    /// ([`kept_commits`]).
    #[compiled_once]
    pub async fn command(
        &mut self,
        command: TransactionCommand,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        let name = command.name();
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = match command {
            TransactionCommand::Begin(_, _) | TransactionCommand::Rollback(_) => {
                self.bounding(name, CommitOfRun::ShowsNothing, deadline)?
            }
            TransactionCommand::Commit(PermitReturns::AtOnce) => {
                self.bounding(name, CommitOfRun::ShowsItsWrites, deadline)?
            }
            // The return of the permits before the `COMMIT` can wait for a lock. The
            // server ends it at the deadline (the text of the command sets the limit),
            // so its answer has the grace more to come.
            TransactionCommand::Commit(PermitReturns::OwedUntilCommit) => {
                Bounding::NeverCancelled {
                    wait: self.time_left(name, deadline)?.saturating_add(CANCEL_GRACE),
                    bound: deadline.statement_bound(),
                    limit: ServerLimit::AtTheDeadline,
                }
            }
        };
        let text = command.text(self.pooled().idle_bound_at_begin, deadline);
        self.start_run(&bounding);
        let outcome = run_bounded(run_command(&self.pooled().client, &text), bounding, || {
            self.cancel_target()
        })
        .await;
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// Runs a script (simple query protocol, no parameters) with the same
    /// three outcomes as a statement. [`crate::db::Transaction::run_script`]
    /// is the public form: a script runs inside a transaction.
    pub async fn run_script(
        &mut self,
        script: &SqlScript,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        self.run_script_text(script.name(), script.sql(), deadline)
            .await
    }

    /// [`Self::run_script`] of a text that is known only at run time. `name` names it in
    /// errors and logs.
    #[compiled_once]
    pub async fn run_script_text(
        &mut self,
        name: &'static str,
        sql: &str,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = self.bounding(name, CommitOfRun::ShowsNothing, deadline)?;
        self.start_run(&bounding);
        let outcome = run_bounded(run_command(&self.pooled().client, sql), bounding, || {
            self.cancel_target()
        })
        .await;
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// Runs one schema change inside the open transaction of this connection
    /// (a migration text, a step of an index swap), with no deadline: the only run
    /// of the core that has none. The simple query first
    /// sets `statement_timeout` to 0 for the rest of the transaction
    /// ([`SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL`]), so a role or database
    /// default does not cancel the change. PostgreSQL 13 and later time each
    /// statement of a simple query on its own, so the setting applies to the
    /// statements after it. [`crate::db::Transaction::run_schema_change`] is
    /// the form that callers use.
    ///
    /// Errors: the three outcomes of a statement.
    pub(crate) async fn run_schema_change_in_transaction(
        &mut self,
        change: &SchemaChangeText,
        _lock: &InstallLockHeld,
    ) -> Result<(), StatementFailure> {
        self.run_unbounded(change.name(), change.sql()).await
    }

    /// Runs `sql` with no deadline. A drop of the run before its reply sends
    /// a cancel request, within [`CANCEL_REQUEST_BOUND`]: a dropped
    /// connection sends none, and the server does not see a closed socket
    /// while a statement runs, so without it the statement would run to its
    /// end and keep its locks (the session install lock among them).
    pub async fn run_unbounded(
        &mut self,
        name: &'static str,
        sql: &str,
    ) -> Result<(), StatementFailure> {
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = Bounding::Unbounded;
        self.start_run(&bounding);
        let mut cancel = CancelOnDrop {
            arm: CancelArm::Armed {
                statement: name,
                target: self.cancel_target(),
            },
        };
        let outcome = run_bounded(run_command(&self.pooled().client, sql), bounding, || {
            self.cancel_target()
        })
        .await;
        cancel.disarm();
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// Where a cancel request of a statement on this connection goes: a new
    /// connection with the TLS of the plan, within the connect attempt bound
    /// of the URL or [`CANCEL_REQUEST_BOUND`], whichever is shorter.
    pub fn cancel_target(&self) -> CancelTarget {
        CancelTarget {
            token: self.pooled().client.cancel_token(),
            tls: self.connect.tls().clone(),
            bound: self.connect.attempt_bound().min(CANCEL_REQUEST_BOUND),
        }
    }

    /// Runs a leaf-targeted query using the unnamed statement protocol so
    /// runtime-validated relation names do not accumulate in the connection's
    /// prepared statement cache. Reads every row and the count of the command.
    #[compiled_once]
    pub async fn query_unnamed(
        &mut self,
        name: &'static str,
        commit: CommitOfRun,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&dyn crate::db::SizedValue],
        deadline: WorkDeadline,
    ) -> Result<CountedRows, StatementFailure> {
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = self.bounding(name, commit, deadline)?;
        self.start_run(&bounding);
        let sent = ParameterBytes::default();
        let read = LargestRow::default();
        let outcome = run_bounded(
            query_rows_unnamed(
                &self.pooled().client,
                sql,
                parameter_types,
                values,
                &sent,
                &read,
            ),
            bounding,
            || self.cancel_target(),
        )
        .await;
        self.carried(name, Payload::SentParameters(sent.encoded()));
        self.carried(name, Payload::ReadRow(read.bytes()));
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// Runs a query whose text names a leaf and that runs for each job, and
    /// reads every row and the count of the command.
    ///
    /// On a pool that prepares ([`StatementProtocol::PreparedPerConnection`])
    /// the connection holds the statement prepared after its first use
    /// ([`LeafStatements`]): the first use is one round trip more (the
    /// prepare), and each later run sends no text and makes no plan. Under
    /// [`StatementProtocol::UnnamedOnly`] the query runs as
    /// [`PooledConnection::query_unnamed`].
    ///
    /// A statement that the server refuses because a relation of its text
    /// does not exist (`42P01`: a leaf is gone) leaves the held statements.
    /// The refusal is the answer of the call, as for the unnamed statement:
    /// the call does not run the statement again.
    ///
    /// Use [`PooledConnection::query_unnamed`] for a statement that runs
    /// once for a leaf: there a prepare is one round trip with no later gain.
    ///
    /// Panics (a defect of the caller): a text that sets the order of its locks with
    /// [`leaves_in_drop_order`]. That order holds only while the server reads the text, and a
    /// prepared statement is read once.
    ///
    /// [`leaves_in_drop_order`]: perennial_core_store::history::partitions::drop_order::leaves_in_drop_order
    pub async fn query_leaf(
        &mut self,
        name: &'static str,
        commit: CommitOfRun,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&dyn crate::db::SizedValue],
        deadline: WorkDeadline,
    ) -> Result<CountedRows, StatementFailure> {
        assert!(
            !sql.starts_with(LEAVES_IN_DROP_ORDER),
            "the statement {name} sets the order of its locks in its text, so it runs unnamed"
        );
        match self.protocol {
            StatementProtocol::UnnamedOnly => {
                return self
                    .query_unnamed(name, commit, sql, parameter_types, values, deadline)
                    .await;
            }
            StatementProtocol::PreparedPerConnection => {}
        }
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = self.bounding(name, commit, deadline)?;
        self.start_run(&bounding);
        let sent = ParameterBytes::default();
        let read = LargestRow::default();
        let prepared = std::sync::OnceLock::new();
        let held = self.pooled_mut().leaf_statements.held(sql, parameter_types);
        let outcome = run_bounded(
            query_rows_leaf(
                &self.pooled().client,
                LeafRun {
                    held,
                    prepared: &prepared,
                },
                sql,
                parameter_types,
                values,
                &sent,
                &read,
            ),
            bounding,
            || self.cancel_target(),
        )
        .await;
        self.carried(name, Payload::SentParameters(sent.encoded()));
        self.carried(name, Payload::ReadRow(read.bytes()));
        if let Some(statement) = prepared.into_inner() {
            #[cfg(any(test, feature = "test-support"))]
            self.count_leaf_prepare(name);
            self.hold_leaf_statement(sql, parameter_types, statement);
        }
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        if answer.as_ref().is_err_and(names_a_missing_relation) {
            // The statement that leaves is closed on the server when this
            // handle of it drops.
            let _gone = self.pooled_mut().leaf_statements.forget(sql);
        }
        answer
    }

    /// Rings the commit bell of the pool ([`CorePool::ring_at_commits`]) after
    /// an autocommit write whose outcome is `result`: after `Ok` and after
    /// [`StatementFailure::OutcomeUnknown`], as [`super::Transaction::commit`]
    /// does.
    pub fn ring_commit_bell_after<T>(&self, result: &Result<T, StatementFailure>) {
        if let (Some(bell), Ok(_) | Err(StatementFailure::OutcomeUnknown { .. })) =
            (&self.commit_bell, result)
        {
            bell.notify_one();
        }
    }

    /// Pipelines `begin` (`BEGIN`) and the already-held prepared leaf query
    /// `(name, sql, parameter_types, values)` in one round trip when this
    /// connection uses [`StatementProtocol::PreparedPerConnection`], holds
    /// `sql` prepared, and (in tests) has no step gate or statement-site watch.
    ///
    /// Returns `None` when the connection must run `BEGIN` and the leaf query
    /// in sequence (transaction pooler, first use before prepare, or test
    /// site watch). Returns `Some(Err(begin_failure))` when `BEGIN` failed, or
    /// `Some(Ok(query_result))` when `BEGIN` opened the transaction and the
    /// leaf query produced `query_result`.
    pub(super) async fn pipeline_begin_and_leaf(
        &mut self,
        begin: TransactionCommand,
        (name, sql, parameter_types, values): (
            &'static str,
            &str,
            &[ParameterType],
            &[&dyn crate::db::SizedValue],
        ),
        deadline: WorkDeadline,
    ) -> Option<Result<Result<CountedRows, StatementFailure>, StatementFailure>> {
        assert!(
            !sql.starts_with(LEAVES_IN_DROP_ORDER),
            "the statement {name} sets the order of its locks in its text, so it runs unnamed"
        );
        let prepared = self.held_leaf_for_pipeline(sql, parameter_types)?;
        if let Err(failure) = self.ensure_usable(BEGIN_STATEMENT_NAME) {
            return Some(Err(failure));
        }
        #[cfg(any(test, feature = "test-support"))]
        {
            sent_statements::record(name);
            self.sent_by_name.record(name);
        }
        let bounding =
            match self.bounding(BEGIN_STATEMENT_NAME, CommitOfRun::ShowsNothing, deadline) {
                Ok(bounding) => bounding,
                Err(failure) => return Some(Err(failure)),
            };
        self.start_run(&bounding);
        let begin_text = begin.text(self.pooled().idle_bound_at_begin, deadline);
        let sent = ParameterBytes::default();
        let read = LargestRow::default();
        let outcome = run_bounded(
            begin_and_query_rows_leaf(
                &self.pooled().client,
                &begin_text,
                &prepared,
                (sql, parameter_types, values),
                &sent,
                &read,
            ),
            bounding,
            || self.cancel_target(),
        )
        .await;
        self.carried(name, Payload::SentParameters(sent.encoded()));
        self.carried(name, Payload::ReadRow(read.bytes()));
        Some(self.settle_begin_and_leaf(name, sql, outcome))
    }

    /// The held prepared form of `sql` for [`Self::pipeline_begin_and_leaf`],
    /// when this connection prepares statements, holds `sql`, and (in tests)
    /// does not stop each statement at its own site.
    fn held_leaf_for_pipeline(
        &mut self,
        sql: &str,
        parameter_types: &[ParameterType],
    ) -> Option<tokio_postgres::Statement> {
        match self.protocol {
            StatementProtocol::UnnamedOnly => return None,
            StatementProtocol::PreparedPerConnection => {}
        }
        #[cfg(any(test, feature = "test-support"))]
        {
            if self.runs_each_statement_at_its_site() {
                return None;
            }
        }
        self.pooled_mut().leaf_statements.held(sql, parameter_types)
    }

    /// Settles the outcome of [`Self::pipeline_begin_and_leaf`].
    fn settle_begin_and_leaf(
        &mut self,
        name: &'static str,
        sql: &str,
        outcome: BoundedOutcome<Result<CountedRows, AttemptError>>,
    ) -> Result<Result<CountedRows, StatementFailure>, StatementFailure> {
        match outcome {
            BoundedOutcome::Completed(Ok(Ok(rows))) => {
                let answer = success_reply(name, rows, self.pooled().notices.read());
                self.disposition = match answer {
                    Ok(_) => Disposition::Reusable,
                    Err(_) => Disposition::Discard,
                };
                Ok(answer)
            }
            BoundedOutcome::Completed(Ok(Err(query_err))) => {
                self.disposition = Disposition::Reusable;
                let failure = self.classify(name, query_err, CancelContext::NotCancelled);
                if names_a_missing_relation(&failure) {
                    let _gone = self.pooled_mut().leaf_statements.forget(sql);
                }
                Ok(Err(failure))
            }
            BoundedOutcome::Completed(Err(begin_err)) => {
                self.discard();
                Err(self.classify(BEGIN_STATEMENT_NAME, begin_err, CancelContext::NotCancelled))
            }
            BoundedOutcome::CompletedAfterCancel {
                result: Ok(Ok(rows)),
                ..
            } => {
                self.discard();
                Ok(success_reply(name, rows, self.pooled().notices.read()))
            }
            BoundedOutcome::CompletedAfterCancel {
                result: Ok(Err(query_err)),
                bound,
            } => {
                self.discard();
                let failure = self.classify(name, query_err, CancelContext::CancelledAfter(bound));
                if names_a_missing_relation(&failure) {
                    let _gone = self.pooled_mut().leaf_statements.forget(sql);
                }
                Ok(Err(failure))
            }
            BoundedOutcome::CompletedAfterCancel {
                result: Err(begin_err),
                bound,
            } => {
                self.discard();
                Err(self.classify(
                    BEGIN_STATEMENT_NAME,
                    begin_err,
                    CancelContext::CancelledAfter(bound),
                ))
            }
            BoundedOutcome::Abandoned { bound, cancel } => {
                self.discard();
                Err(StatementFailure::OutcomeUnknown {
                    statement: BEGIN_STATEMENT_NAME,
                    cause: UnknownOutcomeCause::NoReplyWithinBound {
                        bound,
                        grace: CANCEL_GRACE,
                        cancel,
                    },
                })
            }
            BoundedOutcome::EndedAtItsLimit { .. } | BoundedOutcome::NotAnswered { .. } => {
                unreachable!(
                    "a `BEGIN` with its first statement commits nothing, so it is cancelled"
                )
            }
        }
    }

    /// Runs `reads` in their order as one group: every request is written before an answer
    /// is read, so the group costs one round trip. Gives the answer of each read up to the
    /// first that failed, which is the last of the list.
    ///
    /// `None`, and nothing was sent: this connection cannot run them as a group. A pool for
    /// a transaction pooler sends one statement in one write only; a statement of a leaf is
    /// not held prepared yet; the connection or the deadline takes no statement; and in tests
    /// a task with a step gate or a database with a watch stops at each statement. The caller
    /// then runs each read by itself.
    ///
    /// `deadline` bounds the group. When it ends first, the pool sends one cancel request and
    /// discards the connection.
    pub(super) async fn run_together(
        &mut self,
        reads: &[AheadRead<'_>],
        deadline: WorkDeadline,
    ) -> Option<Vec<Result<CountedRows, StatementFailure>>> {
        let first = reads.first()?.name;
        match self.protocol {
            StatementProtocol::UnnamedOnly => return None,
            StatementProtocol::PreparedPerConnection => {}
        }
        #[cfg(any(test, feature = "test-support"))]
        if self.runs_each_statement_at_its_site() {
            return None;
        }
        let held = self.held_leaves_of(reads)?;
        self.ensure_usable(first).ok()?;
        // The group runs in a transaction ([`super::Transaction::read_ahead`]).
        let bounding = self
            .bounding(first, CommitOfRun::ShowsNothing, deadline)
            .ok()?;
        #[cfg(any(test, feature = "test-support"))]
        for read in reads {
            sent_statements::record(read.name);
            self.sent_by_name.record(read.name);
        }
        self.start_run(&bounding);
        let meters: Vec<(ParameterBytes, LargestRow)> =
            reads.iter().map(|_read| Default::default()).collect();
        let group = Box::pin(run_group(&self.pooled().client, reads, held, &meters));
        let outcome = run_bounded(group, bounding, || self.cancel_target()).await;
        for (read, (sent, largest)) in reads.iter().zip(&meters) {
            self.carried(read.name, Payload::SentParameters(sent.encoded()));
            self.carried(read.name, Payload::ReadRow(largest.bytes()));
        }
        Some(self.settle_group(reads, first, outcome))
    }

    /// The held prepared form of each read of a leaf, and none for a read of fixed text.
    /// `None`: a leaf statement is not held yet.
    fn held_leaves_of(
        &mut self,
        reads: &[AheadRead<'_>],
    ) -> Option<Vec<Option<tokio_postgres::Statement>>> {
        let leaves = &mut self.pooled_mut().leaf_statements;
        reads
            .iter()
            .map(|read| match read.form {
                PreparedForm::OfAFixedText => Some(None),
                PreparedForm::OfALeaf => leaves.held(&read.sql, read.parameter_types).map(Some),
            })
            .collect()
    }

    /// Settles the outcome of [`Self::run_together`], whose first read is `first`.
    fn settle_group(
        &mut self,
        reads: &[AheadRead<'_>],
        first: &'static str,
        outcome: BoundedOutcome<Vec<Result<CountedRows, AttemptError>>>,
    ) -> Vec<Result<CountedRows, StatementFailure>> {
        let (answers, cancel) = match outcome {
            BoundedOutcome::Completed(Ok(answers)) => {
                self.disposition = Disposition::Reusable;
                (answers, CancelContext::NotCancelled)
            }
            BoundedOutcome::Completed(Err(attempt)) => {
                self.disposition = Disposition::Reusable;
                return vec![Err(self.classify(
                    first,
                    attempt,
                    CancelContext::NotCancelled,
                ))];
            }
            // As in `settle`: after a cancel request the connection runs nothing more.
            BoundedOutcome::CompletedAfterCancel {
                result: Ok(answers),
                bound,
            } => {
                self.discard();
                (answers, CancelContext::CancelledAfter(bound))
            }
            BoundedOutcome::CompletedAfterCancel {
                result: Err(attempt),
                bound,
            } => {
                self.discard();
                let cancel = CancelContext::CancelledAfter(bound);
                return vec![Err(self.classify(first, attempt, cancel))];
            }
            BoundedOutcome::NotAnswered { .. } | BoundedOutcome::EndedAtItsLimit { .. } => {
                unreachable!("a group of reads is cancelled at its bound")
            }
            BoundedOutcome::Abandoned { bound, cancel } => {
                self.discard();
                return vec![Err(StatementFailure::OutcomeUnknown {
                    statement: first,
                    cause: UnknownOutcomeCause::NoReplyWithinBound {
                        bound,
                        grace: CANCEL_GRACE,
                        cancel,
                    },
                })];
            }
        };
        let mut settled = Vec::with_capacity(answers.len());
        for (read, answer) in reads.iter().zip(answers) {
            match answer {
                Ok(rows) => settled.push(Ok(rows)),
                Err(attempt) => {
                    let failure = self.classify(read.name, attempt, cancel);
                    if names_a_missing_relation(&failure) {
                        let _gone = self.pooled_mut().leaf_statements.forget(&read.sql);
                    }
                    settled.push(Err(failure));
                    break;
                }
            }
        }
        settled
    }

    /// Counts one prepare of the leaf statement `statement` for the pool of
    /// this checkout.
    #[cfg(any(test, feature = "test-support"))]
    fn count_leaf_prepare(&self, statement: &'static str) {
        *self
            .leaf_statements_prepared
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(statement)
            .or_insert(0) += 1;
    }

    /// Holds `statement`, which a run of this checkout prepared for `sql`,
    /// among the leaf statements of the connection. A statement that leaves
    /// them for it is closed on the server when its handle drops here.
    fn hold_leaf_statement(
        &mut self,
        sql: &str,
        parameter_types: &[ParameterType],
        statement: tokio_postgres::Statement,
    ) {
        match self
            .pooled_mut()
            .leaf_statements
            .keep(sql, parameter_types, statement)
        {
            Kept::WithRoom => {}
            // The last handle of the statement that left: the driver closes
            // the statement on the server.
            Kept::InPlaceOfTheLeastRecent(left) | Kept::InPlaceOfTheSameText(left) => drop(left),
        }
    }

    /// Runs a statement as [`PooledConnection::query_unnamed`] and keeps the
    /// first `most` rows of its answer. It reads the answer to its end and
    /// counts every row.
    pub async fn query_first_rows_unnamed(
        &mut self,
        name: &'static str,
        sql: &str,
        parameters: &[(ParameterType, &dyn crate::db::SizedValue)],
        most: usize,
        deadline: WorkDeadline,
    ) -> Result<CountedFirstRows, StatementFailure> {
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.wait_at_step_gate(name).await;
        let bounding = self.bounding(name, CommitOfRun::ShowsNothing, deadline)?;
        self.start_run(&bounding);
        let sent = ParameterBytes::default();
        let read = LargestRow::default();
        let outcome = run_bounded(
            query_first_rows_unnamed(&self.pooled().client, sql, parameters, most, &sent, &read),
            bounding,
            || self.cancel_target(),
        )
        .await;
        self.carried(name, Payload::SentParameters(sent.encoded()));
        self.carried(name, Payload::ReadRow(read.bytes()));
        self.settle(name, outcome)
    }

    /// Runs a leaf-targeted statement using the unnamed statement protocol
    /// and reads the count of affected rows. Outcomes as in
    /// [`PooledConnection::query_unnamed`].
    pub async fn execute_unnamed(
        &mut self,
        name: &'static str,
        commit: CommitOfRun,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&dyn crate::db::SizedValue],
        deadline: WorkDeadline,
    ) -> Result<u64, StatementFailure> {
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = self.bounding(name, commit, deadline)?;
        self.start_run(&bounding);
        let sent = ParameterBytes::default();
        let outcome = run_bounded(
            execute_count_unnamed(&self.pooled().client, sql, parameter_types, values, &sent),
            bounding,
            || self.cancel_target(),
        )
        .await;
        self.carried(name, Payload::SentParameters(sent.encoded()));
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// Runs one partition DDL statement (simple query protocol, no
    /// parameters) with the same three outcomes as a statement. A refusal
    /// keeps the server error, so a held lock (`55P03`, `lock_not_available`)
    /// and a statement timeout (`57014`) stay apart.
    ///
    /// On [`PooledConnection`] this runs in autocommit (no transaction is
    /// open while this method runs). Session settings (`statement_timeout`,
    /// `lock_timeout`) apply as the caller set them. Transactional partition
    /// DDL variants may also run inside a [`crate::db::Transaction`] via
    /// [`crate::db::Transaction::run_partition_ddl`].
    pub async fn run_partition_ddl(
        &mut self,
        ddl: &PartitionDdl,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        let name = ddl.name();
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.before_statement(name).await?;
        let bounding = self.bounding(name, CommitOfRun::ShowsNothing, deadline)?;
        self.start_run(&bounding);
        let sql = ddl.sql();
        let outcome = run_bounded(run_command(&self.pooled().client, &sql), bounding, || {
            self.cancel_target()
        })
        .await;
        #[cfg(not(any(test, feature = "test-support")))]
        let answer = self.settle(name, outcome);
        #[cfg(any(test, feature = "test-support"))]
        let answer = self.settle_at_its_site(name, outcome).await;
        answer
    }

    /// Runs one long maintenance statement (simple query protocol, no
    /// parameters) in autocommit, with the outcomes of
    /// [`PooledConnection::run_partition_ddl`]. A drop of the run before its
    /// reply sends a cancel request ([`CancelOnDrop`]): the server does not see
    /// a closed socket while a statement runs, so without it an index build or
    /// a `VACUUM` of a caller that stopped would run to its end and keep its
    /// lock.
    pub async fn run_cancelled_on_drop(
        &mut self,
        name: &'static str,
        sql: &str,
        deadline: WorkDeadline,
    ) -> Result<(), StatementFailure> {
        self.ensure_usable(name)?;
        #[cfg(any(test, feature = "test-support"))]
        self.wait_at_step_gate(name).await;
        let bounding = self.bounding(name, CommitOfRun::ShowsNothing, deadline)?;
        self.start_run(&bounding);
        let mut cancel = CancelOnDrop {
            arm: CancelArm::Armed {
                statement: name,
                target: self.cancel_target(),
            },
        };
        let outcome = run_bounded(run_command(&self.pooled().client, sql), bounding, || {
            self.cancel_target()
        })
        .await;
        cancel.disarm();
        self.settle(name, outcome)
    }

    /// The bounding of a run that ends at `deadline`.
    ///
    /// Errors: `NotSent` (a checkout `TimedOut`) when the deadline passed
    /// before the statement; nothing was sent.
    fn bounding(
        &self,
        statement: &'static str,
        commit: CommitOfRun,
        deadline: WorkDeadline,
    ) -> Result<Bounding, StatementFailure> {
        let left = self.time_left(statement, deadline)?;
        let bound = deadline.statement_bound();
        Ok(match commit {
            CommitOfRun::ShowsNothing | CommitOfRun::RepeatedUntilItHolds => {
                Bounding::CancelAfter { left, bound }
            }
            CommitOfRun::ShowsItsWrites => Bounding::NeverCancelled {
                wait: left,
                bound,
                limit: ServerLimit::NotAtTheDeadline,
            },
        })
    }

    /// The time that `deadline` leaves for `statement`.
    ///
    /// Errors: `NotSent` (a checkout `TimedOut`) when the deadline passed
    /// before the statement; nothing was sent.
    fn time_left(
        &self,
        statement: &'static str,
        deadline: WorkDeadline,
    ) -> Result<Duration, StatementFailure> {
        deadline.statement_left().ok_or(StatementFailure::NotSent {
            statement,
            cause: NotSentCause::Checkout(CheckoutFailure::TimedOut {
                role: self.plan.role,
                waited: Duration::ZERO,
            }),
        })
    }

    /// The answer of a run that ended. Only a run that ended without a
    /// cancel request and without a replication-wait warning gives the
    /// connection back to the pool; [`Self::classify`] discards it again
    /// after a failure that leaves its state unknown. A success reply is read
    /// with the notice slot ([`success_reply`]).
    fn settle<T>(
        &mut self,
        statement: &'static str,
        outcome: BoundedOutcome<T>,
    ) -> Result<T, StatementFailure> {
        match outcome {
            BoundedOutcome::Completed(Ok(value)) => {
                let answer = success_reply(statement, value, self.pooled().notices.read());
                self.disposition = match answer {
                    Ok(_) => Disposition::Reusable,
                    Err(_) => Disposition::Discard,
                };
                answer
            }
            BoundedOutcome::Completed(Err(attempt)) => {
                self.disposition = Disposition::Reusable;
                Err(self.classify(statement, attempt, CancelContext::NotCancelled))
            }
            // A cancel names the backend, not the statement: a stale cancel
            // could hit the next statement of this connection. The
            // connection runs nothing more, whatever the reply was.
            BoundedOutcome::CompletedAfterCancel {
                result: Ok(value), ..
            } => {
                self.discard();
                success_reply(statement, value, self.pooled().notices.read())
            }
            BoundedOutcome::CompletedAfterCancel {
                result: Err(attempt),
                bound,
            } => {
                self.discard();
                Err(self.classify(statement, attempt, CancelContext::CancelledAfter(bound)))
            }
            BoundedOutcome::Abandoned { bound, cancel } => {
                self.discard();
                Err(StatementFailure::OutcomeUnknown {
                    statement,
                    cause: UnknownOutcomeCause::NoReplyWithinBound {
                        bound,
                        grace: CANCEL_GRACE,
                        cancel,
                    },
                })
            }
            BoundedOutcome::EndedAtItsLimit { refusal, bound } => {
                self.disposition = Disposition::Reusable;
                Err(self.classify(statement, refusal, CancelContext::CancelledAfter(bound)))
            }
            BoundedOutcome::NotAnswered { bound } => {
                self.disposition = Disposition::CommitWaits;
                Err(commit_not_answered(statement, bound))
            }
        }
    }

    /// Sorts a driver error into the three outcomes.
    ///
    /// - A server ERROR that says that the name of the statement is not the one of this
    ///   connection ([`session_names`]): `NotSent`, because the statement did not run. The
    ///   connection is discarded, and the pool is in doubt.
    /// - A server ERROR: refused. The connection stays usable, unless its
    ///   server takes no writes ([`session_after_refusal`]): then it is
    ///   discarded.
    /// - A server FATAL or PANIC: the session ended. Before the run it is
    ///   `NotSent`; during the run the outcome is unknown.
    /// - Any other driver error: the connection is discarded. Before the run
    ///   (prepare) it is `NotSent`; during the run the outcome is unknown.
    fn classify(
        &mut self,
        statement: &'static str,
        attempt: AttemptError,
        cancel: CancelContext,
    ) -> StatementFailure {
        let server_error = attempt.error.as_db_error().cloned();
        let scope = server_error.as_ref().map(error_scope);
        match (attempt.stage, server_error, scope) {
            (Stage::Prepare | Stage::RunByName, Some(error), Some(ErrorScope::Statement))
                if says_that_a_name_is_lost(error.code()) =>
            {
                self.end_after_a_lost_name();
                StatementFailure::NotSent {
                    statement,
                    cause: NotSentCause::StatementNameLost(Box::new(error)),
                }
            }
            (
                Stage::Prepare | Stage::Run | Stage::RunByName,
                Some(error),
                Some(ErrorScope::Statement),
            ) => {
                match session_after_refusal(error.code()) {
                    SessionAfterRefusal::Usable => {}
                    SessionAfterRefusal::OnServerThatTakesNoWrites => self.discard(),
                }
                let cause = match (cancel, error.code() == &SqlState::QUERY_CANCELED) {
                    (CancelContext::CancelledAfter(bound), true) => {
                        RefusalCause::CancelledAfterBound {
                            bound,
                            error: Box::new(error),
                        }
                    }
                    (CancelContext::CancelledAfter(_) | CancelContext::NotCancelled, _) => {
                        RefusalCause::Server(Box::new(error))
                    }
                };
                StatementFailure::StatementRefused { statement, cause }
            }
            (Stage::Prepare, _, _) => {
                self.discard();
                StatementFailure::NotSent {
                    statement,
                    cause: NotSentCause::PrepareFailed(attempt.error),
                }
            }
            (Stage::Run | Stage::RunByName, Some(error), Some(ErrorScope::Session)) => {
                self.discard();
                StatementFailure::OutcomeUnknown {
                    statement,
                    cause: UnknownOutcomeCause::SessionTerminated(Box::new(error)),
                }
            }
            (Stage::Run | Stage::RunByName, _, _) => {
                self.discard();
                let cause = match self.pooled().client.is_closed() {
                    true => UnknownOutcomeCause::ConnectionLost(attempt.error),
                    false => UnknownOutcomeCause::DriverFailed(attempt.error),
                };
                StatementFailure::OutcomeUnknown { statement, cause }
            }
        }
    }
}

/// What a refusal of statement scope leaves of the session that met it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionAfterRefusal {
    /// The session runs the next statement.
    Usable,
    /// The server of the session takes no writes (25006): a standby, or a
    /// primary whose transactions are read-only. Every later write of the
    /// session meets the same refusal, and the pool hands the newest
    /// returned connection out first, so the connection is discarded. A new
    /// connection asks for a server that takes writes
    /// (`target_session_attrs`, [`super::connect`]).
    OnServerThatTakesNoWrites,
}

/// What a refusal of statement scope with SQLSTATE `code` leaves of its
/// session. `idle_in_transaction_session_timeout` (25P03) comes with
/// severity FATAL, whose scope discards the connection on its own. Pure.
fn session_after_refusal(code: &SqlState) -> SessionAfterRefusal {
    match sqlstate_subject(code.code()) {
        SqlStateSubject::ServerState(ServerState::TakesNoWrites) => {
            SessionAfterRefusal::OnServerThatTakesNoWrites
        }
        SqlStateSubject::ServerState(
            ServerState::IdleSessionEnded | ServerState::StorageFailed,
        )
        | SqlStateSubject::Request => SessionAfterRefusal::Usable,
    }
}

/// Back to the pool or taken out of it, by the disposition of the last run,
/// a late cancel, and the fit of the checkout:
///
/// | Disposition | Late cancel | Fit | Drop |
/// |---|---|---|---|
/// | `Reusable` | `NotPossible` | `WithinLimit` | back to the pool, with the check-in time |
/// | `Reusable` | `NotPossible` | `EvictOnReturn` | out of the pool now ([`close_out_of_pool`]); counted |
/// | `Reusable` | `Possible` | either | out of the pool now; not counted (the request could end a statement of the next checkout) |
/// | `Discard` | either | either | out of the pool now; not counted (the failure, or the drop of a run before its end, discarded it) |
/// | `CommitWaits` | either | either | waits for the answer in its place ([`kept_commits`]); then back to the pool, or out of it as a `Reusable` one of its row |
impl Drop for PooledConnection {
    fn drop(&mut self) {
        let Some(mut object) = self.object.take() else {
            return;
        };
        match (self.disposition, self.late_cancel, self.fit) {
            (Disposition::Reusable, LateCancel::NotPossible, PayloadFit::WithinLimit) => {
                object.state = ConnectionState::ReturnedAt(Instant::now());
            }
            (
                Disposition::Reusable,
                LateCancel::NotPossible,
                PayloadFit::EvictOnReturn(oversized),
            ) => {
                close_out_of_pool(object);
                self.evictions.count_one();
                log_eviction(self.plan.role, oversized);
            }
            (Disposition::Reusable, LateCancel::Possible, _) | (Disposition::Discard, _, _) => {
                close_out_of_pool(object);
            }
            (Disposition::CommitWaits, late_cancel, fit) => {
                let after = match (late_cancel, fit) {
                    (LateCancel::NotPossible, PayloadFit::WithinLimit) => {
                        AfterTheAnswer::BackToPool
                    }
                    (LateCancel::NotPossible, PayloadFit::EvictOnReturn(_))
                    | (LateCancel::Possible, _) => AfterTheAnswer::OutOfPool,
                };
                kept_commits::keep_until_answered(
                    object,
                    std::mem::replace(&mut self.permit, GatePermit::NotGated),
                    std::mem::replace(&mut self.place, Place::NotCounted),
                    after,
                    Arc::clone(&self.wait_ends),
                    self.home,
                    self.plan.role,
                );
            }
        }
    }
}

/// Whether the server refused the statement because a relation that its
/// text names does not exist (`42P01`): for a leaf statement, a leaf is gone.
fn names_a_missing_relation(failure: &StatementFailure) -> bool {
    match failure {
        StatementFailure::StatementRefused {
            cause: RefusalCause::Server(error),
            ..
        } => is_undefined_table(Some(error.code().code())),
        StatementFailure::StatementRefused {
            cause: RefusalCause::CancelledAfterBound { .. },
            ..
        }
        | StatementFailure::NotSent { .. }
        | StatementFailure::OutcomeUnknown { .. } => false,
    }
}

/// Takes `object` out of its pool and ends its driver task and its client
/// now, with the buffers of both. The pool counts one connection less, so
/// a later checkout opens a new one; nothing goes back to the idle queue.
fn close_out_of_pool(object: Object<CoreManager>) {
    let connection = Object::take(object);
    connection.driver.abort();
    drop(connection);
}

/// The log line of a connection that left its pool for its payload.
fn log_eviction(role: PoolRole, oversized: OversizedPayload) {
    let OversizedPayload { statement, payload } = oversized;
    let limit = PAYLOAD_LIMIT.size_bytes();
    tracing::debug!(
        target: LOG_TARGET,
        role = %role,
        statement,
        bytes = oversized.size_bytes(),
        limit,
        "a {role} pool connection closed on return: statement {statement} carried {payload}, \
         above the limit of {limit} bytes",
    );
}

/// What a success reply of `statement` means, by the notice slot read after
/// it. A reply after the replication-wait warning is `OutcomeUnknown`: the
/// statement committed on the primary and may not be on a standby, so it is
/// never reported as a confirmed commit. Pure.
fn success_reply<T>(
    statement: &'static str,
    value: T,
    notice: NoticeSlot,
) -> Result<T, StatementFailure> {
    match notice {
        NoticeSlot::NoWarning => Ok(value),
        NoticeSlot::ReplicationWaitCancelled => Err(StatementFailure::OutcomeUnknown {
            statement,
            cause: UnknownOutcomeCause::ReplicationWaitCancelled,
        }),
    }
}

/// The outcome of a run that can commit writes and has no reply at its deadline.
fn commit_not_answered(statement: &'static str, bound: Duration) -> StatementFailure {
    StatementFailure::OutcomeUnknown {
        statement,
        cause: UnknownOutcomeCause::CommitNotAnswered { bound },
    }
}

/// Prepares what a group still needs and runs it ([`query_rows_together`]). `held` has the
/// prepared form of each read of a leaf; a read of fixed text takes the form that the
/// connection keeps, or prepares it before the group goes.
///
/// Errors: a prepare failed; no read ran.
async fn run_group(
    client: &ClientWrapper,
    reads: &[AheadRead<'_>],
    held: Vec<Option<tokio_postgres::Statement>>,
    meters: &[(ParameterBytes, LargestRow)],
) -> Result<Vec<Result<CountedRows, AttemptError>>, AttemptError> {
    let mut group = Vec::with_capacity(reads.len());
    for ((read, held), (sent, largest)) in reads.iter().zip(held).zip(meters) {
        let prepared = match held {
            Some(held) => held,
            None => prepared_text(client, &read.sql, read.parameter_types).await?,
        };
        group.push(TogetherRead {
            sql: &read.sql,
            values: &read.values,
            prepared,
            sent,
            read: largest,
        });
    }
    Ok(query_rows_together(client, group).await)
}

/// Whether the core, or a limit that the run set for itself, ended the statement
/// after its bound.
#[derive(Clone, Copy, Debug)]
enum CancelContext {
    NotCancelled,
    CancelledAfter(Duration),
}

/// Where a cancel request for the session of one connection goes: the server
/// address of that connection. It needs no connection of a pool, and
/// PostgreSQL gives a cancel request no connection slot.
pub struct CancelTarget {
    token: CancelToken,
    tls: MakeRustlsConnect,
    bound: Duration,
}

impl CancelTarget {
    /// Sends the cancel request on a new connection, within `bound`.
    ///
    /// [`CancelRequestOutcome::Sent`] says that the request was written, not
    /// that the server handled it. After any other outcome, and after a drop of
    /// this future, a part of the request can be on its way. So a session that
    /// runs statements after this call can meet a [`LateCancel`].
    #[compiled_once]
    pub async fn send(self) -> CancelRequestOutcome {
        match tokio::time::timeout(self.bound, self.token.cancel_query(self.tls)).await {
            Ok(Ok(())) => CancelRequestOutcome::Sent,
            Ok(Err(error)) => CancelRequestOutcome::Failed(error),
            Err(_elapsed) => CancelRequestOutcome::TimedOut { bound: self.bound },
        }
    }
}

/// The cancel request of a run with no deadline, or of a long maintenance
/// statement, sent when the run is dropped before its reply: a stop request
/// cut the caller. The request runs
/// in its own task on the current runtime, within the bound of its target
/// ([`CANCEL_REQUEST_BOUND`] at most), and its outcome is logged. Outside a
/// runtime no task can run: the drop logs that no cancel was sent.
struct CancelOnDrop {
    arm: CancelArm,
}

/// Whether a drop of a [`CancelOnDrop`] sends its cancel request.
enum CancelArm {
    /// The run of `statement` has no reply yet: a drop sends the cancel
    /// request to `target`.
    Armed {
        statement: &'static str,
        target: CancelTarget,
    },
    /// The run has its reply: a drop sends nothing.
    Disarmed,
}

impl CancelOnDrop {
    /// The run has its reply: nothing is sent at the drop.
    fn disarm(&mut self) {
        self.arm = CancelArm::Disarmed;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        let (statement, target) = match std::mem::replace(&mut self.arm, CancelArm::Disarmed) {
            CancelArm::Armed { statement, target } => (statement, target),
            CancelArm::Disarmed => return,
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let _detached = runtime.spawn(async move {
                    let outcome = target.send().await;
                    log_cancel_on_drop(statement, &outcome);
                });
            }
            Err(_no_runtime) => tracing::warn!(
                statement,
                "the run of {statement} was dropped before its reply outside a runtime; no \
                 cancel request was sent, and the server runs the statement to its end",
            ),
        }
    }
}

/// The log line of the cancel request of a dropped run: info when the server
/// took it, a warning when it was not sent.
fn log_cancel_on_drop(statement: &'static str, outcome: &CancelRequestOutcome) {
    match outcome {
        CancelRequestOutcome::Sent => tracing::info!(
            statement,
            "the run of {statement} was dropped before its reply; a cancel request was sent",
        ),
        CancelRequestOutcome::Failed(_) | CancelRequestOutcome::TimedOut { .. } => {
            tracing::warn!(
                statement,
                %outcome,
                "the run of {statement} was dropped before its reply; the cancel request was \
                 not sent ({outcome}), and the server runs the statement to its end",
            );
        }
    }
}

/// The bound of one run. The [`CancelTarget`] is built lazily only if the
/// run actually hits its deadline, avoiding a heap allocation and TLS/token
/// clones on every normal statement.
#[derive(Clone, Copy)]
enum Bounding {
    /// No deadline: [`PooledConnection::run_schema_change_in_transaction`] only. Its caller
    /// holds a [`CancelOnDrop`] for the time of the run.
    Unbounded,
    /// After `left` the core sends a cancel request, then waits
    /// [`CANCEL_GRACE`]. `bound` is the declared bound of the deadline, for
    /// the error.
    CancelAfter { left: Duration, bound: Duration },
    /// The run can commit writes ([`CommitOfRun::ShowsItsWrites`]): after `wait`
    /// with no reply its outcome is unknown, and the server goes on with it.
    /// `bound` is the declared bound of the deadline, for the error.
    NeverCancelled {
        wait: Duration,
        bound: Duration,
        limit: ServerLimit,
    },
}

/// Whether the server ends the work of a run that the core does not cancel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ServerLimit {
    /// The run set `statement_timeout` to its deadline: a refusal by it is a
    /// refusal at the bound of the run.
    AtTheDeadline,
    /// The server ends the work later than the deadline, by the limit of the
    /// session ([`PoolDeadlines::session_limit`]), or never.
    NotAtTheDeadline,
}

/// How a bounded run ended.
enum BoundedOutcome<T> {
    /// The reply came within the bound.
    Completed(Result<T, AttemptError>),
    /// The reply came within the cancel grace after a cancel request.
    CompletedAfterCancel {
        result: Result<T, AttemptError>,
        bound: Duration,
    },
    /// No reply within the bound and the grace.
    Abandoned {
        bound: Duration,
        cancel: CancelRequestOutcome,
    },
    /// The server ended the run at the limit that the run set for itself. No
    /// cancel request was sent.
    EndedAtItsLimit {
        refusal: AttemptError,
        bound: Duration,
    },
    /// No reply to a run that the core does not cancel. The server goes on with
    /// it.
    NotAnswered { bound: Duration },
}

/// Sends the cancel request of a run that reached its `bound`, and waits
/// [`CANCEL_GRACE`] for its reply.
async fn cancel_and_wait<T, F>(
    mut run: std::pin::Pin<&mut F>,
    bound: Duration,
    target: CancelTarget,
) -> BoundedOutcome<T>
where
    F: std::future::Future<Output = Result<T, AttemptError>>,
{
    let cancel = target.send().await;
    match tokio::time::timeout(CANCEL_GRACE, run.as_mut()).await {
        Ok(result) => BoundedOutcome::CompletedAfterCancel { result, bound },
        Err(_elapsed) => BoundedOutcome::Abandoned { bound, cancel },
    }
}

/// Whether the server ended the statement of `refusal` with `query_canceled`
/// (57014), as it does at a `statement_timeout`. Pure.
fn is_cancelled(refusal: &AttemptError) -> bool {
    refusal.error.code() == Some(&SqlState::QUERY_CANCELED)
}

async fn run_bounded<T, F, C>(future: F, bounding: Bounding, make_cancel: C) -> BoundedOutcome<T>
where
    F: std::future::Future<Output = Result<T, AttemptError>>,
    C: FnOnce() -> CancelTarget,
{
    match bounding {
        Bounding::Unbounded => BoundedOutcome::Completed(future.await),
        Bounding::CancelAfter { left, bound } => {
            tokio::pin!(future);
            match tokio::time::timeout(left, &mut future).await {
                Ok(result) => BoundedOutcome::Completed(result),
                Err(_elapsed) => cancel_and_wait(future, bound, make_cancel()).await,
            }
        }
        Bounding::NeverCancelled { wait, bound, limit } => {
            match (tokio::time::timeout(wait, future).await, limit) {
                (Ok(Err(refusal)), ServerLimit::AtTheDeadline) if is_cancelled(&refusal) => {
                    BoundedOutcome::EndedAtItsLimit { refusal, bound }
                }
                (Ok(result), ServerLimit::AtTheDeadline | ServerLimit::NotAtTheDeadline) => {
                    BoundedOutcome::Completed(result)
                }
                (Err(_elapsed), _) => BoundedOutcome::NotAnswered { bound },
            }
        }
    }
}

mod kept_commits;
use kept_commits::AfterTheAnswer;

mod session_names;
use session_names::{says_that_a_name_is_lost, NamesOfConnection, SessionNames};
pub use session_names::{SESSION_CAPABILITY_TIMEOUT, SESSION_CHECK_CHANNEL_PREFIX};

mod server_look;
use server_look::{ServerSeen, READ_SERVER_START_SQL};

#[cfg(test)]
mod kept_commit_tests;

#[cfg(test)]
mod eviction_tests;

#[cfg(test)]
mod session_names_tests;

#[cfg(test)]
mod follower_tests;

#[cfg(test)]
mod read_ahead_tests;

#[cfg(test)]
mod idle_transaction_tests;

#[cfg(test)]
mod leaf_statement_tests;

#[cfg(any(test, feature = "test-support"))]
pub mod sent_statements;

#[cfg(test)]
mod tests {
    use super::*;

    const CALLER_UNIT: Duration = Duration::from_secs(30);
    const RUNNER_INTERVAL: Duration = Duration::from_secs(2);

    fn plan_with(loop_work: LoopWork) -> PoolDeadlines {
        PoolDeadlines {
            caller_unit: CALLER_UNIT,
            loop_work,
        }
    }

    #[test]
    fn a_pool_without_worker_loops_gives_every_unit_the_caller_bound() {
        use super::super::deadline::DeadlineClass;

        let plan = plan_with(LoopWork::NoLoops);
        for deadline in [
            plan.caller_work_deadline(),
            plan.worker_parent_work_deadline(),
            plan.end_write_deadline(),
        ] {
            assert_eq!(deadline.class(), DeadlineClass::CallerWork);
            assert_eq!(deadline.bound(), CALLER_UNIT);
        }
        assert_eq!(plan.worker_parent_work_bound(), CALLER_UNIT);
    }

    #[test]
    fn a_worker_pool_gives_parent_work_and_end_writes_one_beat_interval() {
        use super::super::deadline::DeadlineClass;

        let plan = plan_with(LoopWork::WorkerParent {
            beat_interval: RUNNER_INTERVAL,
        });
        let parent = plan.worker_parent_work_deadline();
        assert_eq!(parent.class(), DeadlineClass::WorkerParentWork);
        assert_eq!(parent.bound(), RUNNER_INTERVAL);
        assert_eq!(plan.worker_parent_work_bound(), RUNNER_INTERVAL);
        let end = plan.end_write_deadline();
        assert_eq!(end.class(), DeadlineClass::EndWrite);
        assert_eq!(end.bound(), RUNNER_INTERVAL);
        let caller = plan.caller_work_deadline();
        assert_eq!(caller.class(), DeadlineClass::CallerWork);
        assert_eq!(caller.bound(), CALLER_UNIT);
    }

    /// One send of an end write has the runner interval, or the time left in
    /// its span when that is shorter; a pool without worker loops cuts its
    /// caller bound to the span left.
    #[test]
    fn an_end_write_send_is_bounded_by_the_span_left() {
        use super::super::deadline::DeadlineClass;

        let worker = plan_with(LoopWork::WorkerParent {
            beat_interval: RUNNER_INTERVAL,
        });
        let short = RUNNER_INTERVAL / 4;
        let within = worker.end_write_deadline_within(short);
        assert_eq!(within.class(), DeadlineClass::EndWrite);
        assert_eq!(within.bound(), short);
        let long = worker.end_write_deadline_within(RUNNER_INTERVAL * 4);
        assert_eq!(long.bound(), RUNNER_INTERVAL);

        assert_eq!(
            worker.end_write_bound(),
            worker.end_write_deadline().bound()
        );

        let no_loops = plan_with(LoopWork::NoLoops);
        assert_eq!(
            no_loops.end_write_bound(),
            no_loops.end_write_deadline().bound()
        );
        let cut = no_loops.end_write_deadline_within(CALLER_UNIT / 2);
        assert_eq!(cut.class(), DeadlineClass::CallerWork);
        assert_eq!(cut.bound(), CALLER_UNIT / 2);
        assert_eq!(
            no_loops.end_write_deadline_within(CALLER_UNIT * 2).bound(),
            CALLER_UNIT
        );
    }

    /// A unit of the worker parent within a time budget has the deadline of
    /// a unit of its pool, or the budget left when that is shorter, in the
    /// class of the pool's units.
    #[test]
    fn a_unit_within_a_budget_is_bounded_by_the_budget_left() {
        use super::super::deadline::DeadlineClass;

        let worker = plan_with(LoopWork::WorkerParent {
            beat_interval: RUNNER_INTERVAL,
        });
        let cut = worker.worker_parent_work_deadline_within(RUNNER_INTERVAL / 4);
        assert_eq!(cut.class(), DeadlineClass::WorkerParentWork);
        assert_eq!(cut.bound(), RUNNER_INTERVAL / 4);
        assert_eq!(
            worker
                .worker_parent_work_deadline_within(RUNNER_INTERVAL * 4)
                .bound(),
            RUNNER_INTERVAL
        );

        let no_loops = plan_with(LoopWork::NoLoops);
        let cut = no_loops.worker_parent_work_deadline_within(CALLER_UNIT / 2);
        assert_eq!(cut.class(), DeadlineClass::CallerWork);
        assert_eq!(cut.bound(), CALLER_UNIT / 2);
        assert_eq!(
            no_loops
                .worker_parent_work_deadline_within(CALLER_UNIT * 2)
                .bound(),
            CALLER_UNIT
        );
    }

    /// A leaf creation waits at most the lock wait of the leaf function and
    /// then has the work bound of the pool's units, so the server answers
    /// `BUSY` before the client deadline.
    #[test]
    fn a_leaf_creation_gets_the_lock_wait_and_the_work_bound_of_the_pool() {
        use super::super::deadline::DeadlineClass;

        let lock_wait = Duration::from_secs(2);
        let lock_steps = NonZeroU32::new(4).expect("non-zero");
        for (loop_work, work) in [
            (LoopWork::NoLoops, CALLER_UNIT),
            (
                LoopWork::WorkerParent {
                    beat_interval: RUNNER_INTERVAL,
                },
                RUNNER_INTERVAL,
            ),
        ] {
            let deadline = plan_with(loop_work).leaf_creation_deadline(lock_wait, lock_steps);
            assert_eq!(deadline.class(), DeadlineClass::PartitionDdl);
            assert_eq!(deadline.bound(), lock_wait * 4 + work, "{loop_work:?}");
        }
    }

    fn keep(count: u32) -> Reserve {
        Reserve::KeepFree(NonZeroU32::new(count).expect("non-zero reserve"))
    }

    #[test]
    fn a_pool_without_reserve_gives_every_connection_to_batches() {
        let sizing = PoolSizing::new(10, Reserve::NoReserve).expect("valid sizing");
        assert_eq!(sizing.size(), 10);
        assert_eq!(sizing.batch_limit(), 10);
    }

    #[test]
    fn the_worker_reserve_keeps_two_connections_free() {
        let sizing =
            PoolSizing::new(10, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS)).expect("valid");
        assert_eq!(sizing.batch_limit(), 8);
    }

    #[test]
    fn the_reserve_must_leave_one_connection_for_batches() {
        assert_eq!(
            PoolSizing::new(2, keep(2)),
            Err(PoolSizingError::ReserveNotBelowSize {
                size: 2,
                reserve: 2
            }),
        );
        assert_eq!(
            PoolSizing::new(2, keep(3)),
            Err(PoolSizingError::ReserveNotBelowSize {
                size: 2,
                reserve: 3
            }),
        );
        assert_eq!(
            PoolSizing::new(3, keep(2)).map(|sizing| sizing.batch_limit()),
            Ok(1)
        );
    }

    #[test]
    fn size_bounds_are_checked() {
        assert_eq!(
            PoolSizing::new(0, Reserve::NoReserve),
            Err(PoolSizingError::SizeZero)
        );
        assert_eq!(
            PoolSizing::new(POSTGRES_MAX_BACKENDS + 1, Reserve::NoReserve),
            Err(PoolSizingError::SizeAboveLimit {
                size: POSTGRES_MAX_BACKENDS + 1,
                limit: POSTGRES_MAX_BACKENDS
            }),
        );
        assert!(PoolSizing::new(POSTGRES_MAX_BACKENDS, Reserve::NoReserve).is_ok());
    }

    #[test]
    fn a_pool_keeps_open_at_most_its_size() {
        let sizing = PoolSizing::new(3, Reserve::NoReserve).expect("valid sizing");
        assert_eq!(sizing.kept_open(), KeptOpen::NoConnections);
        let three = KeptOpen::Connections(NonZeroU32::new(3).expect("non-zero"));
        assert_eq!(
            sizing.keeping_open(three).map(|kept| kept.kept_open()),
            Ok(three)
        );
        assert_eq!(
            sizing.keeping_open(KeptOpen::Connections(NonZeroU32::new(4).expect("non-zero"))),
            Err(PoolSizingError::KeptOpenAboveSize { size: 3, kept: 4 }),
        );
        assert_eq!(sizing.keeping_open(KeptOpen::NoConnections), Ok(sizing));
    }

    #[test]
    fn every_checkout_pings_each_pooled_connection() {
        let returned_at = Instant::now();
        let at_once = returned_at;
        assert_eq!(
            hand_out(
                IdlePing::EveryCheckout,
                ConnectionState::OpenedAt(at_once),
                at_once
            ),
            HandOut::AfterPing
        );
        assert_eq!(
            hand_out(
                IdlePing::EveryCheckout,
                ConnectionState::ReturnedAt(returned_at),
                at_once
            ),
            HandOut::AfterPing
        );
    }

    #[test]
    fn the_idle_ping_pings_only_after_the_idle_limit() {
        let returned_at = Instant::now();
        let limit = DEFAULT_IDLE_PING_AFTER;
        let ping = IdlePing::AfterIdle(limit);
        assert_eq!(
            hand_out(
                ping,
                ConnectionState::ReturnedAt(returned_at),
                returned_at + limit
            ),
            HandOut::AsIs
        );
        assert_eq!(
            hand_out(
                ping,
                ConnectionState::ReturnedAt(returned_at),
                returned_at + limit + Duration::from_millis(1)
            ),
            HandOut::AfterPing
        );
        assert_eq!(
            hand_out(ping, ConnectionState::OpenedAt(returned_at), returned_at),
            HandOut::AsIs
        );
    }

    #[test]
    fn no_ping_hands_out_every_kept_connection() {
        let returned_at = Instant::now();
        let later = returned_at + Duration::from_secs(3600);
        assert_eq!(
            hand_out(
                IdlePing::Off,
                ConnectionState::ReturnedAt(returned_at),
                later
            ),
            HandOut::AsIs
        );
        assert_eq!(
            hand_out(IdlePing::Off, ConnectionState::OpenedAt(later), later),
            HandOut::AsIs
        );
    }

    #[test]
    fn only_a_server_that_takes_no_writes_ends_the_use_of_a_refused_session() {
        assert_eq!(
            session_after_refusal(&SqlState::READ_ONLY_SQL_TRANSACTION),
            SessionAfterRefusal::OnServerThatTakesNoWrites
        );
        for code in [
            SqlState::IO_ERROR,
            SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
            SqlState::T_R_SERIALIZATION_FAILURE,
            SqlState::LOCK_NOT_AVAILABLE,
            SqlState::UNIQUE_VIOLATION,
            SqlState::CHECK_VIOLATION,
        ] {
            assert_eq!(
                session_after_refusal(&code),
                SessionAfterRefusal::Usable,
                "{}",
                code.code()
            );
        }
    }

    #[test]
    fn a_success_reply_without_a_warning_is_confirmed() {
        let answer = success_reply("probe", 7_u64, NoticeSlot::NoWarning);
        assert!(matches!(answer, Ok(7)), "{answer:?}");
    }

    /// A success reply after the replication-wait warning committed on the
    /// primary only: its outcome is unknown, and a caller may replay it.
    #[test]
    fn a_success_reply_after_the_replication_wait_warning_is_unknown() {
        let answer = success_reply("commit", 7_u64, NoticeSlot::ReplicationWaitCancelled);
        let failure = answer.expect_err("the reply is not a confirmed commit");
        assert!(
            matches!(
                failure,
                StatementFailure::OutcomeUnknown {
                    statement: "commit",
                    cause: UnknownOutcomeCause::ReplicationWaitCancelled,
                }
            ),
            "{failure:?}",
        );
        assert_eq!(failure.transience(), super::super::Transience::Transient);
        assert_eq!(
            super::super::FailedTransactionOutcome::of(&failure),
            super::super::FailedTransactionOutcome::Unknown,
        );
    }

    #[tokio::test]
    async fn an_unbounded_run_is_completed() {
        let outcome = run_bounded(
            async { Ok::<u64, AttemptError>(7) },
            Bounding::Unbounded,
            || unreachable!("unbounded run builds no cancel target"),
        )
        .await;
        assert!(matches!(outcome, BoundedOutcome::Completed(Ok(7))));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn completed_bounded_run_builds_no_cancel_target() {
        let cancel_builds = std::sync::atomic::AtomicUsize::new(0);
        let bounding = Bounding::CancelAfter {
            left: Duration::from_secs(10),
            bound: Duration::from_secs(10),
        };
        let outcome = run_bounded(async { Ok::<u64, AttemptError>(42) }, bounding, || {
            cancel_builds.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            unreachable!("completing run must never construct CancelTarget")
        })
        .await;
        assert!(matches!(outcome, BoundedOutcome::Completed(Ok(42))));
        assert_eq!(cancel_builds.load(std::sync::atomic::Ordering::Relaxed), 0);
    }
}
