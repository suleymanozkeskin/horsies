//! The broker's core pools: one [`CorePool`] per role, built from a
//! [`PostgresConfig`].
//!
//! - The main URL (`database_url`) has one pool. A producer gets a
//!   [`PoolRole::Main`] pool with no reserve. A worker gets a
//!   [`PoolRole::WorkerProfile`] pool that keeps
//!   [`WORKER_RESERVED_CONNECTIONS`] free from batch checkouts, for the reaper
//!   and the per-task writes.
//! - The session URL has its own [`PoolRole::Session`] pool when it differs
//!   from the main URL; otherwise session work uses the main pool.
//! - Every pool: `pool_size + max_overflow` connections, `pool_timeout_seconds` as the
//!   checkout wait (longer in the pool of the database steps of a child),
//!   `pool_recycle` as the connection age limit, `pool_idle_close` as the longest wait of
//!   an idle connection, the 1 s idle
//!   ping when `pool_pre_ping` is on, and the TCP keepalives and TCP user
//!   timeout of the config ([`PostgresConfig::socket_settings`]) on each
//!   connection. The main pool sends unnamed statements only in PgBouncer
//!   transaction mode; the session pool always keeps its session.
//! - A child of a worker ([`PoolProfile::Child`]) gets the pool of Python's
//!   child (`clients/python/perennial/core/worker/child_pool.py:122-136`): its main URL pool
//!   keeps `min_size` connections open, and with `check` it pings every
//!   pooled connection at checkout in place of the 1 s idle ping. A shared
//!   child can have a second pool on the main URL, which only its database
//!   steps use ([`CoreHandle::database_step_pool`]).
//!
//! Building the pools connects to nothing: a connection opens at the first
//! checkout. A child's main pool that keeps connections open starts the task
//! that opens them.
//!
//! [`CoreHandle`] is `Idle`, `Open` or `Closed`: an operation opens the pools
//! when the handle is `Idle`, and [`CoreHandle::close`] closes them after the
//! writes in flight end (bounded by [`CLOSE_WRITE_BOUND`]) and a final drain
//! of the owed notices (bounded by [`CLOSE_NOTICE_DRAIN_BOUND`]). A closed
//! handle opens no pools again.
//!
//! The open pools carry the pump of the owed notices
//! ([`crate::broker::owed_notices`]): each write that owes a notice pokes it.
//! They also carry the sends that wait for a connection of the main pool
//! ([`crate::broker::waiting_sends`]).

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio_util::task::{task_tracker::TaskTrackerToken, TaskTracker};

use crate::broker::owed_notices::{
    drain_run, log_drain_run_end, NoticePump, PumpPool, RunDeadline, WatchStart, COMMIT_WATCH_SPAN,
};
use crate::broker::process_listener::ProcessListener;
use crate::broker::waiting_sends::WaitingSends;
use crate::history::rerun::caller::CallerTransactionId;
use perennial_core_db::db::{
    parse_connection_url, ConnectPlan, ConnectPlanError, ConnectPurpose, ConnectionAge,
    ConnectionEnvironment, CorePool, EnvironmentError, Growth, IdlePing, KeptOpen, LoopWork,
    OversizedEvictions, PoolDeadlines, PoolPlan, PoolRole, PoolSizing, PoolSizingError, Reserve,
    StatementProtocol, UrlError, WorkDeadline, DEFAULT_IDLE_PING_AFTER, WORST_END_AFTER_DEADLINE,
};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::config::child_sizing::WORKER_RESERVED_CONNECTIONS;
use perennial_core_model::core::config::idle_close::IdleClose;
use perennial_core_model::core::config::recovery::WAKE_UP_TIME_LIMIT_MAX_MICROS;
use perennial_core_model::core::config::socket::SocketSettings;
use perennial_core_model::core::defaults::APP_OUTBOX_RELAY_CONNECTIONS;
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::manifest::{PoolIdleClose, PoolRecycle};

/// The longest [`CoreHandle::close`] waits for the writes in flight
/// (Python's `CLOSE_HANDOFF_TIMEOUT`).
pub const CLOSE_WRITE_BOUND: Duration = Duration::from_secs(5);

/// The longest [`CoreHandle::close`] drains the owed notices after the
/// writes in flight ended. Rows left after it wait for the next drain of any
/// process.
pub const CLOSE_NOTICE_DRAIN_BOUND: Duration = Duration::from_secs(5);

/// The longest wait for a connection of the pool of the database steps: a step
/// waits until its wake-up stops ([`WorkDeadline::database_step_wait`]), so the
/// longest time limit of a wake-up bounds the wait.
const DATABASE_STEP_CHECKOUT_WAIT: Duration =
    Duration::from_micros(WAKE_UP_TIME_LIMIT_MAX_MICROS).saturating_add(WORST_END_AFTER_DEADLINE);

/// The process a broker's pools serve.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolProfile {
    /// A producer, or any other library handle, whatever its schema mode:
    /// the main URL pool keeps no reserve.
    Producer,
    /// A worker parent: the main URL pool is the worker profile pool, which
    /// keeps [`WORKER_RESERVED_CONNECTIONS`] free from batch checkouts.
    Worker,
    /// A child process of a worker: the main URL pool keeps no reserve,
    /// keeps `kept_open` connections open (Python `min_size`), and with
    /// `check` pings every pooled connection at checkout
    /// ([`IdlePing::EveryCheckout`], Python
    /// `check=ConnectionPool.check_connection`); without `check` it pings
    /// none. It opens connections up to its size as `growth` tells.
    Child {
        kept_open: KeptOpen,
        growth: Growth,
        check: bool,
    },
    /// The handle of a monitoring command (`perennial web`, `perennial metrics`):
    /// the pools of a producer, whose connections are
    /// [`ConnectPurpose::MonitoringReads`]: a URL with no
    /// `target_session_attrs` connects to the first host that answers. Only
    /// those commands build it.
    Monitoring,
}

impl PoolProfile {
    /// What the connections of the pools and of the listener of a handle
    /// of this profile are for. Pure.
    pub const fn connect_purpose(self) -> ConnectPurpose {
        match self {
            Self::Producer | Self::Worker | Self::Child { .. } => ConnectPurpose::Writes,
            Self::Monitoring => ConnectPurpose::MonitoringReads,
        }
    }
}

/// The pool that session work (schema work, partition maintenance) uses.
pub enum SessionPool {
    /// The session database is `database_url`, or a separate URL equal to
    /// it: session work uses the main pool.
    SameAsMain,
    /// A pool of its own on the URL of a separate session database.
    Separate { pool: Arc<CorePool> },
}

/// The core pools of one broker. Each pool is shared: the worker
/// coordinator and the outcome writers of a worker hold the same pools as
/// the connection of its process.
pub struct BrokerPools {
    main: Arc<CorePool>,
    session: SessionPool,
}

/// The connection settings of a broker pool were refused before any
/// connection opened. The same settings are refused again.
#[derive(Debug, thiserror::Error)]
pub enum PoolSettingsError {
    /// `PGPASSWORD` could not be read.
    #[error("reading the connection environment failed: {0}")]
    Environment(EnvironmentError),
    /// The statement layer refused the URL of a pool.
    #[error("the URL of the {role} pool is refused: {cause}")]
    Url { role: PoolRole, cause: UrlError },
    /// A libpq variable is set that libpq would apply to the connections of
    /// the pool, and the core does not apply it. The check of a client reads
    /// no variable, so only the connect finds this. The cause names the
    /// variable and what to do.
    #[error("the {role} pool does not open: {cause}")]
    LibpqVariable { role: PoolRole, cause: UrlError },
    /// A TLS file, `~/.pgpass` or the process user name could not be read.
    #[error("the connection plan of the {role} pool could not be loaded: {cause}")]
    Plan {
        role: PoolRole,
        cause: ConnectPlanError,
    },
    /// `pool_size + max_overflow` cannot carry the pool's role.
    #[error("the size of the {role} pool is refused: {cause}")]
    Sizing {
        role: PoolRole,
        cause: PoolSizingError,
    },
}

impl PoolSettingsError {
    /// The refusal `cause` of the parse of the URL of the pool `role`: of a
    /// set libpq variable, or of the text of the URL. Pure.
    pub fn of_url(role: PoolRole, cause: UrlError) -> PoolSettingsError {
        match cause.names_a_variable() {
            true => PoolSettingsError::LibpqVariable { role, cause },
            false => PoolSettingsError::Url { role, cause },
        }
    }
}

impl BrokerPools {
    /// Builds the pools of `config` for `profile` with an environment the
    /// caller read.
    ///
    /// Reads, per URL, the TLS files the URL names, `~/.pgpass` when no
    /// password is given, and the process user name when the URL names no
    /// user. Connects to nothing, but for a [`PoolProfile::Child`] main pool
    /// that keeps connections open: it starts the task that opens them, so it
    /// must run inside a tokio runtime. Every pool takes the socket settings
    /// of `config`.
    ///
    /// Errors: [`PoolSettingsError`]; nothing was built.
    #[cfg(any(test, feature = "test-support"))]
    pub fn open_with_environment(
        config: &PostgresConfig,
        profile: PoolProfile,
        environment: &ConnectionEnvironment,
    ) -> Result<BrokerPools, PoolSettingsError> {
        BrokerPools::open_with_loops(
            config,
            profile,
            LoopWork::NoLoops,
            environment,
            &Arc::new(OversizedEvictions::default()),
        )
    }

    /// As [`BrokerPools::open_with_environment`]; every pool of a
    /// [`PoolProfile::Worker`] carries `loops`, the main pool and a separate
    /// session pool alike, so the worker parent's units get the same
    /// deadline on either URL. The pools of the other profiles carry
    /// [`LoopWork::NoLoops`]. Every pool counts its connections that leave
    /// it for a payload above the limit in `evictions`.
    ///
    /// Errors: [`PoolSettingsError`]; nothing was built.
    pub(crate) fn open_with_loops(
        config: &PostgresConfig,
        profile: PoolProfile,
        loops: LoopWork,
        environment: &ConnectionEnvironment,
        evictions: &Arc<OversizedEvictions>,
    ) -> Result<BrokerPools, PoolSettingsError> {
        let socket = config.socket_settings();
        let main_shape = main_pool_shape(profile);
        let loop_work = match profile {
            PoolProfile::Worker => loops,
            PoolProfile::Producer | PoolProfile::Child { .. } | PoolProfile::Monitoring => {
                LoopWork::NoLoops
            }
        };
        let deadlines = PoolDeadlines {
            caller_unit: caller_unit_bound(config),
            loop_work,
        };
        let purpose = profile.connect_purpose();
        let main = open_pool(
            &config.database_url,
            main_pool_plan(config, profile).map_err(|cause| PoolSettingsError::Sizing {
                role: main_shape.role,
                cause,
            })?,
            environment,
            &socket,
            purpose,
            deadlines,
        )?
        .counting_evictions_in(Arc::clone(evictions));
        let session_url = config.effective_session_database_url();
        let session = match session_url == config.database_url {
            true => SessionPool::SameAsMain,
            false => {
                let pool = open_pool(
                    session_url,
                    pool_plan(
                        config,
                        PoolRole::Session,
                        Reserve::NoReserve,
                        StatementProtocol::PreparedPerConnection,
                    )
                    .map_err(|cause| PoolSettingsError::Sizing {
                        role: PoolRole::Session,
                        cause,
                    })?,
                    environment,
                    &socket,
                    purpose,
                    deadlines,
                )?
                .counting_evictions_in(Arc::clone(evictions));
                SessionPool::Separate {
                    pool: Arc::new(pool),
                }
            }
        };
        Ok(BrokerPools {
            main: Arc::new(main),
            session,
        })
    }

    /// The pool on `database_url`.
    pub fn main(&self) -> &CorePool {
        &self.main
    }

    /// The pool on `database_url`, shared: the worker coordinator and the
    /// outcome writers of a worker hold it.
    pub fn main_shared(&self) -> Arc<CorePool> {
        Arc::clone(&self.main)
    }

    /// The pool that session work checks out from
    /// ([`BrokerPools::session_work`]), shared: the recovery turn of a
    /// worker runs its partition maintenance on it.
    pub fn session_work_shared(&self) -> Arc<CorePool> {
        match &self.session {
            SessionPool::SameAsMain => Arc::clone(&self.main),
            SessionPool::Separate { pool, .. } => Arc::clone(pool),
        }
    }

    /// The pool for session work.
    pub fn session(&self) -> &SessionPool {
        &self.session
    }

    /// The pool that session work checks out from: the session pool, or the
    /// main pool when both URLs are the same. Either keeps its session: the
    /// config refuses PgBouncer transaction mode without a separate session
    /// URL.
    pub fn session_work(&self) -> &CorePool {
        match &self.session {
            SessionPool::SameAsMain => &self.main,
            SessionPool::Separate { pool, .. } => pool,
        }
    }

    /// The session URL with its password masked (the main URL when both are
    /// the same), from the connection plan of the session work pool.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn session_masked_url(&self) -> &perennial_core_db::db::MaskedUrl {
        self.session_work().connect_plan().masked_url()
    }

    /// Closes every pool: later checkouts fail with `PoolClosed`. Checked-out
    /// connections end when their guards drop.
    pub fn close(&self) {
        self.main.close();
        match &self.session {
            SessionPool::SameAsMain => {}
            SessionPool::Separate { pool, .. } => pool.close(),
        }
    }
}

/// The pools of an open handle, the writes that run on them, the pump that
/// sends the notices that the writes owe, and the sends that wait for a
/// connection of the main pool.
pub struct OpenPools {
    pools: BrokerPools,
    writes: TaskTracker,
    notices: NoticePump,
    waiting_sends: WaitingSends,
}

impl OpenPools {
    fn new(pools: BrokerPools) -> OpenPools {
        OpenPools {
            pools,
            writes: TaskTracker::new(),
            notices: NoticePump::new(),
            waiting_sends: WaitingSends::default(),
        }
    }

    pub fn pools(&self) -> &BrokerPools {
        &self.pools
    }

    /// Holds the notice pump (see `NoticePump::hold_for_test`).
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_the_pump_for_test(&self) {
        self.notices.hold_for_test();
    }

    pub fn main(&self) -> &CorePool {
        self.pools.main()
    }

    /// The pump of the owed notices of these pools.
    pub fn notices(&self) -> &NoticePump {
        &self.notices
    }

    /// The sends that wait for a connection of the main pool.
    pub(crate) fn waiting_sends(&self) -> &WaitingSends {
        &self.waiting_sends
    }

    /// A write that a task of the core makes for a call in flight: a close of
    /// the handle waits for it, also when the call has gone. The task counts it
    /// while the call is still counted, so no close ends its wait in between.
    pub(crate) fn write_for_a_call(&self) -> WriteInFlight {
        WriteInFlight {
            _token: self.writes.token(),
        }
    }
}

/// The pump drains and reads on the main pool.
impl PumpPool for OpenPools {
    fn pump(&self) -> &NoticePump {
        &self.notices
    }

    fn pool(&self) -> &CorePool {
        self.pools.main()
    }
}

/// A write in flight on an open handle, until it is dropped.
/// [`CoreHandle::close`] waits for it, up to [`CLOSE_WRITE_BOUND`]. It sends
/// nothing: a write that owes a notice pokes the pump itself.
pub struct WriteInFlight {
    _token: TaskTrackerToken,
}

/// Whether a close waits for the call that asked.
pub enum CloseWaitsFor {
    /// For this write, until the value is dropped.
    ThisWrite(WriteInFlight),
    /// Not for this call: it writes nothing, or it runs on pools that its
    /// handle did not open.
    NotThisCall,
    /// The handle is closed and no close waits any more: this write must not
    /// run. The pools can still be open for the notices that the close sends.
    ClosedBefore,
}

/// The stage of a broker's core pools.
enum HandleState {
    /// No pools were built yet. The next operation opens them.
    Idle,
    /// Pools built; operations run on them.
    Open(Arc<OpenPools>),
    /// The pools are closed, or close now. An operation gets them and fails
    /// with `PoolClosed`; no pools open again.
    Closed(Arc<OpenPools>),
}

/// The core pools of one broker and their stage.
///
/// The handle keeps what it needs to open the pools: the config, the profile
/// and the environment read at construction.
pub struct CoreHandle {
    config: PostgresConfig,
    profile: PoolProfile,
    loops: LoopWork,
    environment: ConnectionEnvironment,
    /// The tally of the connections that the pools of the handle took out
    /// for a payload above the limit: every pool that the handle opens counts
    /// in it.
    evictions: Arc<OversizedEvictions>,
    /// The process listener of the session URL of the config, with the
    /// connect purpose of the profile. It shares the one listener connection
    /// of every broker of the process on that URL; it connects at its first
    /// subscription.
    listener: ProcessListener,
    state: Mutex<HandleState>,
}

/// What a close found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseOutcome {
    /// The handle had no open pools: nothing to close.
    AlreadyIdle,
    /// Every write in flight ended within the bound; the pools are closed.
    Closed,
    /// `unfinished` writes did not end within [`CLOSE_WRITE_BOUND`]; their
    /// outcome is unknown. The pools are closed.
    ClosedWithWritesUnfinished { unfinished: usize },
}

impl CoreHandle {
    /// Builds the pools at once, so refused settings fail the constructor
    /// before any connection. Reads what
    /// [`BrokerPools::open_with_environment`] reads.
    #[cfg(any(test, feature = "test-support"))]
    pub fn open_with_environment(
        config: &PostgresConfig,
        profile: PoolProfile,
        environment: ConnectionEnvironment,
    ) -> Result<CoreHandle, PoolSettingsError> {
        CoreHandle::open_with_loops(config, profile, LoopWork::NoLoops, environment)
    }

    /// As [`CoreHandle::open_with_environment`]; the main pool of a
    /// [`PoolProfile::Worker`] carries `loops`.
    pub(crate) fn open_with_loops(
        config: &PostgresConfig,
        profile: PoolProfile,
        loops: LoopWork,
        environment: ConnectionEnvironment,
    ) -> Result<CoreHandle, PoolSettingsError> {
        let evictions = Arc::new(OversizedEvictions::default());
        let pools = BrokerPools::open_with_loops(config, profile, loops, &environment, &evictions)?;
        Ok(CoreHandle {
            config: config.clone(),
            profile,
            loops,
            environment,
            evictions,
            listener: ProcessListener::on_session_url(
                config.effective_session_database_url(),
                config.socket_settings(),
                profile.connect_purpose(),
            ),
            state: Mutex::new(HandleState::Open(Arc::new(OpenPools::new(pools)))),
        })
    }

    /// Builds the pools with the process environment.
    pub fn open(
        config: &PostgresConfig,
        profile: PoolProfile,
        loops: LoopWork,
    ) -> Result<CoreHandle, PoolSettingsError> {
        let environment =
            ConnectionEnvironment::capture().map_err(PoolSettingsError::Environment)?;
        CoreHandle::open_with_loops(config, profile, loops, environment)
    }

    /// A pool of `connections` connections on the main URL of the handle,
    /// which only the database steps of a child use, so an open step never
    /// holds a connection that a wake-up needs for its own writes. It keeps no
    /// connection open, and with `check` it pings each one at checkout; its
    /// other settings are those of the main pool of the child. A step may wait
    /// for its connection until its wake-up stops
    /// ([`DATABASE_STEP_CHECKOUT_WAIT`]), and each unit of work after that has
    /// the bound of [`caller_unit_bound`]. Connects to nothing until the first
    /// checkout.
    ///
    /// Errors: [`PoolSettingsError`]; nothing was built.
    pub fn database_step_pool(
        &self,
        connections: NonZeroU32,
        check: bool,
    ) -> Result<CorePool, PoolSettingsError> {
        let config = self.config.with_exact_pool(connections);
        let profile = PoolProfile::Child {
            kept_open: KeptOpen::NoConnections,
            growth: Growth::AtOnce,
            check,
        };
        let plan = main_pool_plan(&config, profile).map_err(|cause| PoolSettingsError::Sizing {
            role: main_pool_shape(profile).role,
            cause,
        })?;
        let pool = open_pool(
            &config.database_url,
            PoolPlan {
                checkout_wait: DATABASE_STEP_CHECKOUT_WAIT,
                ..plan
            },
            &self.environment,
            &config.socket_settings(),
            profile.connect_purpose(),
            PoolDeadlines {
                caller_unit: caller_unit_bound(&config),
                loop_work: LoopWork::NoLoops,
            },
        )?;
        Ok(pool.counting_evictions_in(Arc::clone(&self.evictions)))
    }

    /// The connections that the pools of the handle took out for a payload
    /// above the limit, since the handle was built. Opens nothing.
    #[cfg(any(test, feature = "test-support"))]
    pub fn oversized_evictions(&self) -> u64 {
        self.evictions.total()
    }

    /// The tally that `oversized_evictions` reads, shared with the handle.
    pub fn oversized_evictions_tally(&self) -> Arc<OversizedEvictions> {
        Arc::clone(&self.evictions)
    }

    /// The open pools, for a read. An `Idle` handle builds its pools first
    /// (no connection; the TLS files and `~/.pgpass` are read again).
    ///
    /// Errors: [`PoolSettingsError`] when the settings are refused at the
    /// reopen; the handle stays `Idle`.
    pub fn pools(&self) -> Result<Arc<OpenPools>, PoolSettingsError> {
        let mut state = self.lock_state();
        self.open_in(&mut state)
    }

    /// Registers a write that starts now: a close waits for it. It is counted
    /// under the state lock, so no close ends its wait between the look at the
    /// state and the count. Opens no pools.
    pub(crate) fn register_write(&self) -> CloseWaitsFor {
        match &*self.lock_state() {
            HandleState::Idle => CloseWaitsFor::NotThisCall,
            HandleState::Closed(_) => CloseWaitsFor::ClosedBefore,
            HandleState::Open(open) => CloseWaitsFor::ThisWrite(WriteInFlight {
                _token: open.writes.token(),
            }),
        }
    }

    /// Pokes the pump of the owed notices of the open pools: a drain run
    /// starts, or the running one drains once more. A handle with no open
    /// pools has no pump: nothing happens, and no pool opens.
    pub fn poke_notices(&self) {
        let open = match &*self.lock_state() {
            HandleState::Idle | HandleState::Closed(_) => return,
            HandleState::Open(open) => Arc::clone(open),
        };
        NoticePump::poke(&open);
    }

    /// Watches the caller's transaction `transaction` on the open pools:
    /// its commit pokes a drain. An `Idle` handle watches nothing
    /// ([`WatchStart::HandleIdle`]) and opens no pool.
    pub(crate) fn watch_commit(&self, transaction: CallerTransactionId) -> WatchStart {
        let open = match &*self.lock_state() {
            HandleState::Idle | HandleState::Closed(_) => return WatchStart::HandleIdle,
            HandleState::Open(open) => Arc::clone(open),
        };
        NoticePump::watch(&open, transaction)
    }

    /// The pools of an `Open` or a `Closed` state; an `Idle` state builds them
    /// and becomes `Open`.
    fn open_in(&self, state: &mut HandleState) -> Result<Arc<OpenPools>, PoolSettingsError> {
        match state {
            HandleState::Open(open) | HandleState::Closed(open) => Ok(Arc::clone(open)),
            HandleState::Idle => {
                let pools = BrokerPools::open_with_loops(
                    &self.config,
                    self.profile,
                    self.loops,
                    &self.environment,
                    &self.evictions,
                )?;
                let open = Arc::new(OpenPools::new(pools));
                *state = HandleState::Open(Arc::clone(&open));
                Ok(open)
            }
        }
    }

    /// Closes the open pools for good.
    ///
    /// Writes in flight run to their end on the open pools, within
    /// [`CLOSE_WRITE_BOUND`], and the handle becomes `Closed`; then
    /// the watch of the caller's transactions stops, within
    /// [`COMMIT_WATCH_SPAN`], before the pools close, so no watch reads or
    /// logs after the close; then the drain that runs in the background ends, and no
    /// other one starts; then when a write owed a notice or a commit was
    /// watched (the pump was poked), one drain run sends the owed
    /// notices, within [`CLOSE_NOTICE_DRAIN_BOUND`] (a failure is logged;
    /// the rows left wait for the next drain of any process); then the pools
    /// close, so a call in flight that checks out again fails with
    /// `PoolClosed`. Connections checked out at that moment end when their
    /// guards drop: a write on one of them can still commit.
    #[compiled_once]
    pub async fn close(&self) -> CloseOutcome {
        let open = match &*self.lock_state() {
            HandleState::Idle | HandleState::Closed(_) => return CloseOutcome::AlreadyIdle,
            HandleState::Open(open) => Arc::clone(open),
        };
        let outcome = self.end_writes(&open).await;
        let _watch_stopped =
            tokio::time::timeout(COMMIT_WATCH_SPAN, open.notices().stop_watch()).await;
        let drains_end = WorkDeadline::caller_work(CLOSE_NOTICE_DRAIN_BOUND);
        // A run that does not end within the bound fails on the closed pool, and says so.
        let _runs_ended =
            tokio::time::timeout(CLOSE_NOTICE_DRAIN_BOUND, open.notices().finish_runs()).await;
        match open.notices().counts().pokes {
            // No write on these pools owed a notice and no commit was watched:
            // they owe nothing, and a read-only role could not drain.
            0 => {}
            _ => {
                let drained = drain_run(open.main(), RunDeadline::Shared(drains_end)).await;
                log_drain_run_end(&drained);
            }
        }
        open.pools.close();
        outcome
    }

    /// Waits until no write runs on `open`, within [`CLOSE_WRITE_BOUND`], and
    /// makes the handle `Closed`. A write that registers during the wait is
    /// waited for too.
    async fn end_writes(&self, open: &Arc<OpenPools>) -> CloseOutcome {
        // The wait of the tracker ends only when the tracker takes no more tasks.
        let _closed_now = open.writes.close();
        let ended = tokio::time::timeout(CLOSE_WRITE_BOUND, async {
            open.writes.wait().await;
            while !self.closed_without_writes(open) {
                open.writes.wait().await;
            }
        })
        .await;
        match ended {
            Ok(()) => CloseOutcome::Closed,
            Err(_elapsed) => {
                let mut state = self.lock_state();
                let unfinished = open.writes.len();
                *state = HandleState::Closed(Arc::clone(open));
                outcome_after_bound(unfinished)
            }
        }
    }

    /// Makes the handle `Closed` when no write runs on `open`, in one step
    /// under the state lock. `false`: a write runs, and nothing changed.
    fn closed_without_writes(&self, open: &Arc<OpenPools>) -> bool {
        let mut state = self.lock_state();
        let no_write = open.writes.is_empty();
        if no_write {
            *state = HandleState::Closed(Arc::clone(open));
        }
        no_write
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, HandleState> {
        self.state
            .lock()
            .expect("the core handle state lock is held only for a state swap or a pool build")
    }
}

/// What a close found when its wait ended by the bound and `unfinished` writes
/// still ran: the last write can end between the bound and the count. Pure.
const fn outcome_after_bound(unfinished: usize) -> CloseOutcome {
    match unfinished {
        0 => CloseOutcome::Closed,
        unfinished => CloseOutcome::ClosedWithWritesUnfinished { unfinished },
    }
}

/// The role and reserve of the main URL pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MainPoolShape {
    role: PoolRole,
    reserve: Reserve,
}

fn main_pool_shape(profile: PoolProfile) -> MainPoolShape {
    match profile {
        PoolProfile::Producer | PoolProfile::Monitoring => MainPoolShape {
            role: PoolRole::Main,
            reserve: Reserve::NoReserve,
        },
        PoolProfile::Worker => MainPoolShape {
            role: PoolRole::WorkerProfile,
            reserve: Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS),
        },
        PoolProfile::Child { .. } => MainPoolShape {
            role: PoolRole::Main,
            reserve: Reserve::NoReserve,
        },
    }
}

/// The plan of the main URL pool of `profile`. Pure.
///
/// Errors: [`PoolSizingError`] as [`pool_plan`], and
/// [`PoolSizingError::KeptOpenAboveSize`] for a child that keeps more
/// connections open than its pool holds.
pub fn main_pool_plan(
    config: &PostgresConfig,
    profile: PoolProfile,
) -> Result<PoolPlan, PoolSizingError> {
    let shape = main_pool_shape(profile);
    let plan = pool_plan(config, shape.role, shape.reserve, runtime_protocol(config))?;
    match profile {
        PoolProfile::Producer | PoolProfile::Worker | PoolProfile::Monitoring => Ok(plan),
        PoolProfile::Child {
            kept_open,
            growth,
            check,
        } => Ok(PoolPlan {
            sizing: plan.sizing.keeping_open(kept_open)?.growing(growth),
            idle_ping: match check {
                true => IdlePing::EveryCheckout,
                false => IdlePing::Off,
            },
            ..plan
        }),
    }
}

/// The statement protocol of the main URL: unnamed statements only behind
/// PgBouncer transaction pooling.
fn runtime_protocol(config: &PostgresConfig) -> StatementProtocol {
    match config.pgbouncer_transaction_mode() {
        true => StatementProtocol::UnnamedOnly,
        false => StatementProtocol::PreparedPerConnection,
    }
}

/// The plan of one pool from the config's pool settings. Pure.
///
/// Errors: [`PoolSizingError`] when `pool_size + max_overflow` is zero, above
/// PostgreSQL's limit, or not above the reserve.
pub(crate) fn pool_plan(
    config: &PostgresConfig,
    role: PoolRole,
    reserve: Reserve,
    protocol: StatementProtocol,
) -> Result<PoolPlan, PoolSizingError> {
    let size = config.pool_size.saturating_add(config.max_overflow);
    Ok(PoolPlan {
        role,
        sizing: PoolSizing::new(size, reserve)?,
        checkout_wait: config.pool_timeout.as_duration(),
        idle_ping: match config.pool_pre_ping {
            true => IdlePing::AfterIdle(DEFAULT_IDLE_PING_AFTER),
            false => IdlePing::Off,
        },
        max_age: connection_age(config.pool_recycle),
        idle_close: idle_close(config.pool_idle_close),
        protocol,
    })
}

/// The bound of a unit of work for a caller (a send, a read, a page of a list),
/// its wait for a connection included. The released library gave a unit the
/// time of the default `pool_timeout_seconds`, and this is the same time. A
/// caller that sets a short wait for a connection keeps it for the work: the
/// two answer different questions.
const CALLER_WORK_BOUND: Duration = Duration::from_secs(30);

/// The bound of a unit of work for a caller on a pool of `config`:
/// [`CALLER_WORK_BOUND`], or the declared wait for a connection when that is
/// longer, because the unit holds that wait too. Pure.
fn caller_unit_bound(config: &PostgresConfig) -> Duration {
    config.pool_timeout.as_duration().max(CALLER_WORK_BOUND)
}

/// The age at which a pool replaces a connection: never, or after the
/// recycle microseconds. Pure.
fn connection_age(recycle: PoolRecycle) -> ConnectionAge {
    match recycle {
        PoolRecycle::Never => ConnectionAge::Unlimited,
        PoolRecycle::AfterMicroseconds { microseconds } => {
            ConnectionAge::ReplaceAfter(microseconds.as_duration())
        }
    }
}

/// When a pool closes an idle connection. Pure.
fn idle_close(setting: PoolIdleClose) -> IdleClose {
    match setting {
        PoolIdleClose::Never => IdleClose::Never,
        PoolIdleClose::AfterMicroseconds { microseconds } => {
            IdleClose::After(microseconds.as_duration())
        }
    }
}

/// The relay pool of one separate app database at `url`, for a worker:
/// [`APP_OUTBOX_RELAY_CONNECTIONS`] connection with no reserve; unnamed
/// statements only, because the app database may sit behind a transaction
/// pooler that the worker's config does not describe; the checkout wait, the
/// idle ping, the recycle age, the idle close and the socket settings of the worker's
/// `config` (never its URLs); and the worker's `loops`, so each unit of the
/// relay has the deadline of the other units of the worker parent. Connects to
/// nothing until the first checkout.
///
/// Errors: [`PoolSettingsError`] for a URL that the statement layer refuses, or
/// TLS files, a password file or a user name that cannot be read; nothing was
/// built.
pub fn app_outbox_relay_pool(
    url: &str,
    config: &PostgresConfig,
    loops: LoopWork,
    environment: &ConnectionEnvironment,
) -> Result<CorePool, PoolSettingsError> {
    let role = PoolRole::AppOutboxRelay;
    let plan = PoolPlan {
        role,
        sizing: PoolSizing::new(APP_OUTBOX_RELAY_CONNECTIONS, Reserve::NoReserve)
            .map_err(|cause| PoolSettingsError::Sizing { role, cause })?,
        checkout_wait: config.pool_timeout.as_duration(),
        idle_ping: match config.pool_pre_ping {
            true => IdlePing::AfterIdle(DEFAULT_IDLE_PING_AFTER),
            false => IdlePing::Off,
        },
        max_age: connection_age(config.pool_recycle),
        idle_close: idle_close(config.pool_idle_close),
        protocol: StatementProtocol::UnnamedOnly,
    };
    let deadlines = PoolDeadlines {
        caller_unit: caller_unit_bound(config),
        loop_work: loops,
    };
    open_pool(
        url,
        plan,
        environment,
        &config.socket_settings(),
        ConnectPurpose::Writes,
        deadlines,
    )
}

/// Parses one URL, loads its connection plan with `socket` for connections
/// of `purpose` and builds the pool with `deadlines`.
fn open_pool(
    url: &str,
    plan: PoolPlan,
    environment: &ConnectionEnvironment,
    socket: &SocketSettings,
    purpose: ConnectPurpose,
    deadlines: PoolDeadlines,
) -> Result<CorePool, PoolSettingsError> {
    let role = plan.role;
    let settings = parse_connection_url(url, environment)
        .map_err(|cause| PoolSettingsError::of_url(role, cause))?;
    let connect = ConnectPlan::load(&settings, environment, socket, purpose)
        .map_err(|cause| PoolSettingsError::Plan { role, cause })?;
    Ok(CorePool::with_deadlines(plan, Arc::new(connect), deadlines))
}

/// The core handle (producer pools) on the test database of `url`, for
/// brokers that tests build from the URL. The environment is isolated: test
/// URLs carry their password.
#[cfg(any(test, feature = "test-support"))]
pub fn handle_for_test_url(url: &str) -> CoreHandle {
    CoreHandle::open_with_environment(
        &PostgresConfig::from_database_url(url),
        PoolProfile::Producer,
        ConnectionEnvironment::isolated(),
    )
    .expect("the URL of a test database is accepted by the statement layer")
}

/// The open pools of the core handle on the test database of `url`: the required pool holder of a
/// worker part that a test builds.
#[cfg(any(test, feature = "test-support"))]
pub fn open_pools_for_test_url(url: &str) -> Arc<OpenPools> {
    handle_for_test_url(url)
        .pools()
        .expect("the pools of a test database open")
}

/// The open pools of a client with one connection to the test database of `url`, with a notice
/// pump that never drains. A test that holds the connection makes every send wait.
#[cfg(any(test, feature = "test-support"))]
pub fn open_pools_of_one_for_test_url(url: &str) -> Arc<OpenPools> {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = 1;
    config.max_overflow = 0;
    let handle = CoreHandle::open_with_environment(
        &config,
        PoolProfile::Producer,
        ConnectionEnvironment::isolated(),
    )
    .expect("the URL of a test database is accepted by the statement layer");
    let pools = handle.pools().expect("the pools of a test database open");
    pools.hold_the_pump_for_test();
    pools
}

/// The open pools of the test database of `url`, with a notice pump that never drains: the
/// required pool holder of code under test that reads the notices it owes from the outbox.
#[cfg(any(test, feature = "test-support"))]
pub fn open_pools_with_held_pump_for_test_url(url: &str) -> Arc<OpenPools> {
    let pools = open_pools_for_test_url(url);
    pools.hold_the_pump_for_test();
    pools
}

/// A main core pool on the test database of `url`, for the free lifecycle
/// writers that tests call with a pool of their own. The same pool as the
/// main pool of [`handle_for_test_url`]; connects to nothing until the first
/// checkout.
#[cfg(any(test, feature = "test-support"))]
pub fn core_pool_for_test_url(url: &str) -> CorePool {
    let config = PostgresConfig::from_database_url(url);
    let plan = pool_plan(
        &config,
        PoolRole::Main,
        Reserve::NoReserve,
        runtime_protocol(&config),
    )
    .expect("the size of a test pool is accepted by the statement layer");
    open_pool(
        &config.database_url,
        plan,
        &ConnectionEnvironment::isolated(),
        &config.socket_settings(),
        ConnectPurpose::Writes,
        PoolDeadlines::of_plan(&plan),
    )
    .expect("the URL of a test pool is accepted by the statement layer")
}

/// A core pool of one connection on the test database of `url`, whose checkout
/// waits at most `checkout_wait_seconds`. Connects to nothing until the
/// first checkout.
#[cfg(any(test, feature = "test-support"))]
pub fn core_pool_of_one_for_test_url(url: &str, checkout_wait_seconds: u32) -> CorePool {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = 1;
    config.max_overflow = 0;
    config.pool_timeout =
        perennial_core_model::manifest::WholeMicroseconds::from_secs(checkout_wait_seconds);
    let plan = pool_plan(
        &config,
        PoolRole::Main,
        Reserve::NoReserve,
        runtime_protocol(&config),
    )
    .expect("the size of a test pool is accepted by the statement layer");
    open_pool(
        &config.database_url,
        plan,
        &ConnectionEnvironment::isolated(),
        &config.socket_settings(),
        ConnectPurpose::Writes,
        PoolDeadlines::of_plan(&plan),
    )
    .expect("the URL of a test pool is accepted by the statement layer")
}

/// A worker profile core pool of `size` connections on the test database of
/// `url`: it keeps [`WORKER_RESERVED_CONNECTIONS`] free from batch
/// checkouts, as the pool of a worker. Connects to nothing until the first
/// checkout.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn worker_core_pool_for_test_url(url: &str, size: u32) -> CorePool {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = size;
    config.max_overflow = 0;
    let plan = pool_plan(
        &config,
        PoolRole::WorkerProfile,
        Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS),
        runtime_protocol(&config),
    )
    .expect("a test worker pool is larger than its reserve");
    open_pool(
        &config.database_url,
        plan,
        &ConnectionEnvironment::isolated(),
        &config.socket_settings(),
        ConnectPurpose::Writes,
        PoolDeadlines::of_plan(&plan),
    )
    .expect("the URL of a test pool is accepted by the statement layer")
}

/// A main pool of `size` connections on the test database of `url`, as the
/// main pool of a broker behind PgBouncer in transaction mode: unnamed
/// statements only, and no setting of the session. So a statement that runs
/// alone on it has the default isolation level of the database. Connects to
/// nothing until the first checkout.
#[cfg(any(test, feature = "test-support"))]
pub fn transaction_mode_core_pool_for_test_url(url: &str, size: u32) -> CorePool {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_size = size;
    config.max_overflow = 0;
    let plan = pool_plan(
        &config,
        PoolRole::Main,
        Reserve::NoReserve,
        StatementProtocol::UnnamedOnly,
    )
    .expect("a test pool has at least one connection");
    open_pool(
        &config.database_url,
        plan,
        &ConnectionEnvironment::isolated(),
        &config.socket_settings(),
        ConnectPurpose::Writes,
        PoolDeadlines::of_plan(&plan),
    )
    .expect("the URL of a test pool is accepted by the statement layer")
}

/// A session pool of `size` connections on the test database of `url`: no
/// reserve, statements prepared per connection, as the separate session pool
/// of a broker. Connects to nothing until the first checkout.
#[cfg(any(test, feature = "test-support"))]
pub fn session_core_pool_for_test_url(url: &str, size: u32) -> CorePool {
    let config = PostgresConfig::from_database_url(url);
    session_core_pool_for_test_config(config, size)
}

/// As [`session_core_pool_for_test_url`], with every caller deadline of the
/// pool `pool_timeout_seconds` long: a test that waits for a silent peer
/// ends its call at that bound.
#[cfg(any(test, feature = "test-support"))]
pub fn session_core_pool_for_test_url_with_timeout(
    url: &str,
    size: u32,
    pool_timeout_seconds: u32,
) -> CorePool {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_timeout =
        perennial_core_model::manifest::WholeMicroseconds::from_secs(pool_timeout_seconds);
    session_core_pool_for_test_config(config, size)
}

#[cfg(any(test, feature = "test-support"))]
fn session_core_pool_for_test_config(mut config: PostgresConfig, size: u32) -> CorePool {
    config.pool_size = size;
    config.max_overflow = 0;
    let plan = pool_plan(
        &config,
        PoolRole::Session,
        Reserve::NoReserve,
        StatementProtocol::PreparedPerConnection,
    )
    .expect("a test session pool has at least one connection");
    open_pool(
        &config.database_url,
        plan,
        &ConnectionEnvironment::isolated(),
        &config.socket_settings(),
        ConnectPurpose::Writes,
        PoolDeadlines::of_plan(&plan),
    )
    .expect("the URL of a test pool is accepted by the statement layer")
}

/// The main pool of a worker process on the test database of `url`, as
/// [`BrokerPools::open_with_loops`] builds it for a worker: the worker
/// profile, `loops`, and the declared `pool_timeout_seconds`; the other
/// settings are the defaults of the URL. Connects to nothing until the
/// first checkout.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn worker_main_pool_for_test_url(
    url: &str,
    loops: LoopWork,
    pool_timeout_seconds: u32,
) -> CorePool {
    let mut config = PostgresConfig::from_database_url(url);
    config.pool_timeout =
        perennial_core_model::manifest::WholeMicroseconds::from_secs(pool_timeout_seconds);
    let pools = BrokerPools::open_with_loops(
        &config,
        PoolProfile::Worker,
        loops,
        &ConnectionEnvironment::isolated(),
        &Arc::new(OversizedEvictions::default()),
    )
    .expect("the settings of a test worker pool are accepted by the statement layer");
    match Arc::try_unwrap(pools.main) {
        Ok(main) => main,
        Err(_) => panic!("the main pool of new broker pools has one handle"),
    }
}

/// The checkout wait of [`unpinged_single_connection_core_pool_for_url`].
#[cfg(any(test, feature = "test-support"))]
const TEST_CHECKOUT_WAIT: Duration = Duration::from_secs(30);

/// A core pool of one connection on the test database of `url` that never
/// pings a pooled connection at checkout (Python's worker pre-ping off) and
/// never replaces it for its age, with the default socket settings. Once a
/// statement is prepared on the connection, the statement is its only round
/// trip. Connects to nothing until the first checkout.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn unpinged_single_connection_core_pool_for_url(url: &str) -> CorePool {
    let plan = PoolPlan {
        role: PoolRole::Main,
        sizing: PoolSizing::new(1, Reserve::NoReserve)
            .expect("one connection with no reserve is a valid size"),
        checkout_wait: TEST_CHECKOUT_WAIT,
        idle_ping: IdlePing::Off,
        max_age: ConnectionAge::Unlimited,
        idle_close: IdleClose::Never,
        protocol: StatementProtocol::PreparedPerConnection,
    };
    open_pool(
        url,
        plan,
        &ConnectionEnvironment::isolated(),
        &perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS,
        ConnectPurpose::Writes,
        PoolDeadlines::of_plan(&plan),
    )
    .expect("the URL of a test pool is accepted by the statement layer")
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use super::*;
    use perennial_core_db::db::{CheckoutClass, CheckoutFailure};
    use perennial_core_model::core::config::socket::{
        KeepaliveProbes, KeepaliveSeconds, TcpKeepalivesConfig, TcpUserTimeoutConfig,
        TcpUserTimeoutMicros,
    };

    fn config() -> PostgresConfig {
        let mut config =
            PostgresConfig::from_database_url("postgresql://perennial:secret@db.example:5432/app");
        config.pool_size = 5;
        config.max_overflow = 3;
        config.pool_timeout = perennial_core_model::manifest::WholeMicroseconds::from_secs(7);
        config.pool_recycle = PoolRecycle::after_seconds(1800);
        config.pool_pre_ping = true;
        config
    }

    #[test]
    fn a_pool_takes_size_wait_age_and_ping_from_the_config() {
        let plan = pool_plan(
            &config(),
            PoolRole::Main,
            Reserve::NoReserve,
            StatementProtocol::PreparedPerConnection,
        )
        .expect("valid plan");
        assert_eq!(plan.role, PoolRole::Main);
        assert_eq!(plan.sizing.size(), 8);
        assert_eq!(plan.sizing.batch_limit(), 8);
        assert_eq!(plan.checkout_wait, Duration::from_secs(7));
        assert_eq!(
            plan.max_age,
            ConnectionAge::ReplaceAfter(Duration::from_secs(1800))
        );
        assert_eq!(plan.idle_close, IdleClose::After(Duration::from_secs(600)));
        assert_eq!(plan.idle_ping, IdlePing::AfterIdle(DEFAULT_IDLE_PING_AFTER));
        assert_eq!(plan.protocol, StatementProtocol::PreparedPerConnection);
    }

    #[test]
    fn a_pool_that_never_recycles_keeps_its_connections() {
        let mut config = config();
        config.pool_recycle = PoolRecycle::Never;
        let plan = pool_plan(
            &config,
            PoolRole::Main,
            Reserve::NoReserve,
            StatementProtocol::PreparedPerConnection,
        )
        .expect("valid plan");
        assert_eq!(plan.max_age, ConnectionAge::Unlimited);
    }

    #[test]
    fn a_pool_that_never_closes_idle_connections_keeps_them() {
        let mut config = config();
        config.pool_idle_close = PoolIdleClose::Never;
        let plan = main_pool_plan(&config, PoolProfile::Producer).expect("valid plan");
        assert_eq!(plan.idle_close, IdleClose::Never);
    }

    #[test]
    fn pre_ping_off_turns_the_idle_ping_off() {
        let mut config = config();
        config.pool_pre_ping = false;
        let plan = pool_plan(
            &config,
            PoolRole::Main,
            Reserve::NoReserve,
            StatementProtocol::PreparedPerConnection,
        )
        .expect("valid plan");
        assert_eq!(plan.idle_ping, IdlePing::Off);
    }

    #[test]
    fn a_worker_main_pool_keeps_the_reserve() {
        let shape = main_pool_shape(PoolProfile::Worker);
        assert_eq!(shape.role, PoolRole::WorkerProfile);
        assert_eq!(
            shape.reserve,
            Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS)
        );
        let plan = pool_plan(
            &config(),
            shape.role,
            shape.reserve,
            StatementProtocol::PreparedPerConnection,
        )
        .expect("valid plan");
        assert_eq!(plan.sizing.batch_limit(), 6);
    }

    #[test]
    fn a_producer_main_pool_keeps_no_reserve() {
        let shape = main_pool_shape(PoolProfile::Producer);
        assert_eq!(shape.role, PoolRole::Main);
        assert_eq!(shape.reserve, Reserve::NoReserve);
    }

    /// The handle of a monitoring command has the pools of a producer, and
    /// both of its connection plans (the main pool and a separate session
    /// pool) are plans of monitoring reads. Every other profile writes.
    #[test]
    fn a_monitoring_handle_has_producer_pools_whose_plans_are_monitoring_reads() {
        let shape = main_pool_shape(PoolProfile::Monitoring);
        assert_eq!(shape.role, PoolRole::Main);
        assert_eq!(shape.reserve, Reserve::NoReserve);
        let mut separate = config();
        separate.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://perennial:secret@direct.example:5432/app".to_owned(),
        };
        let pools = BrokerPools::open_with_environment(
            &separate,
            PoolProfile::Monitoring,
            &ConnectionEnvironment::isolated(),
        )
        .expect("pools build without I/O");
        assert_eq!(
            pools.main().connect_plan().purpose(),
            ConnectPurpose::MonitoringReads
        );
        assert_eq!(pools.session_work().role(), PoolRole::Session);
        assert_eq!(
            pools.session_work().connect_plan().purpose(),
            ConnectPurpose::MonitoringReads
        );
        for profile in [
            PoolProfile::Producer,
            PoolProfile::Worker,
            PoolProfile::Child {
                kept_open: KeptOpen::NoConnections,
                growth: Growth::AtOnce,
                check: false,
            },
        ] {
            assert_eq!(
                profile.connect_purpose(),
                ConnectPurpose::Writes,
                "{profile:?}"
            );
            let pools = BrokerPools::open_with_environment(
                &separate,
                profile,
                &ConnectionEnvironment::isolated(),
            )
            .expect("pools build without I/O");
            assert_eq!(
                pools.session_work().connect_plan().purpose(),
                ConnectPurpose::Writes,
                "{profile:?}"
            );
        }
    }

    fn kept(count: u32) -> KeptOpen {
        KeptOpen::Connections(NonZeroU32::new(count).expect("a kept count above 0"))
    }

    /// Python `_initialize_worker_pool(min_size=2, check_on_checkout=True)`:
    /// two connections stay open, and each checkout checks its connection.
    #[test]
    fn a_child_pool_keeps_its_minimum_open_and_checks_each_checkout() {
        let plan = main_pool_plan(
            &config(),
            PoolProfile::Child {
                kept_open: kept(2),
                growth: Growth::AtOnce,
                check: true,
            },
        )
        .expect("valid plan");
        assert_eq!(plan.role, PoolRole::Main);
        assert_eq!(plan.sizing.size(), 8);
        assert_eq!(plan.sizing.reserve(), Reserve::NoReserve);
        assert_eq!(plan.sizing.kept_open(), kept(2));
        assert_eq!(plan.idle_ping, IdlePing::EveryCheckout);
        assert_eq!(plan.checkout_wait, Duration::from_secs(7));
        assert_eq!(
            plan.max_age,
            ConnectionAge::ReplaceAfter(Duration::from_secs(1800))
        );
    }

    /// Python `check_on_checkout=False`: no check, also when the config's
    /// `pool_pre_ping` is on.
    #[test]
    fn a_child_pool_without_check_pings_no_connection() {
        let plan = main_pool_plan(
            &config(),
            PoolProfile::Child {
                kept_open: KeptOpen::NoConnections,
                growth: Growth::AtOnce,
                check: false,
            },
        )
        .expect("valid plan");
        assert_eq!(plan.idle_ping, IdlePing::Off);
        assert_eq!(plan.sizing.kept_open(), KeptOpen::NoConnections);
    }

    /// Python `ValueError('min_size must be <= max_size')`.
    #[test]
    fn a_child_pool_that_keeps_more_than_its_size_open_is_refused() {
        let refused = BrokerPools::open_with_environment(
            &config(),
            PoolProfile::Child {
                kept_open: kept(9),
                growth: Growth::AtOnce,
                check: false,
            },
            &ConnectionEnvironment::isolated(),
        );
        assert!(matches!(
            refused,
            Err(PoolSettingsError::Sizing {
                role: PoolRole::Main,
                cause: PoolSizingError::KeptOpenAboveSize { size: 8, kept: 9 },
            })
        ));
    }

    #[test]
    fn producer_and_worker_pools_keep_no_connection_open() {
        for profile in [PoolProfile::Producer, PoolProfile::Worker] {
            let plan = main_pool_plan(&config(), profile).expect("valid plan");
            assert_eq!(plan.sizing.kept_open(), KeptOpen::NoConnections);
            assert_eq!(plan.idle_ping, IdlePing::AfterIdle(DEFAULT_IDLE_PING_AFTER));
        }
    }

    #[test]
    fn a_worker_pool_that_cannot_keep_the_reserve_is_refused() {
        let mut config = config();
        config.pool_size = 2;
        config.max_overflow = 0;
        let shape = main_pool_shape(PoolProfile::Worker);
        assert_eq!(
            pool_plan(
                &config,
                shape.role,
                shape.reserve,
                StatementProtocol::PreparedPerConnection
            )
            .map(|plan| plan.sizing),
            Err(PoolSizingError::ReserveNotBelowSize {
                size: 2,
                reserve: 2
            }),
        );
    }

    #[test]
    fn a_zero_pool_is_refused() {
        let mut config = config();
        config.pool_size = 0;
        config.max_overflow = 0;
        assert_eq!(
            pool_plan(
                &config,
                PoolRole::Main,
                Reserve::NoReserve,
                StatementProtocol::PreparedPerConnection
            )
            .map(|plan| plan.sizing),
            Err(PoolSizingError::SizeZero),
        );
    }

    #[test]
    fn transaction_mode_sends_unnamed_statements_only() {
        let mut config = config();
        assert_eq!(
            runtime_protocol(&config),
            StatementProtocol::PreparedPerConnection
        );
        config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://user@session.example/db".to_owned(),
        };
        assert_eq!(runtime_protocol(&config), StatementProtocol::UnnamedOnly);
    }

    #[test]
    fn equal_urls_share_the_main_pool() {
        let pools = BrokerPools::open_with_environment(
            &config(),
            PoolProfile::Producer,
            &ConnectionEnvironment::isolated(),
        )
        .expect("pools build without I/O");
        assert!(matches!(pools.session, SessionPool::SameAsMain));
        assert_eq!(pools.main().role(), PoolRole::Main);
    }

    #[test]
    fn session_work_uses_the_main_pool_when_the_urls_are_equal() {
        let pools = BrokerPools::open_with_environment(
            &config(),
            PoolProfile::Worker,
            &ConnectionEnvironment::isolated(),
        )
        .expect("pools build without I/O");
        assert_eq!(pools.session_work().role(), PoolRole::WorkerProfile);

        let mut separate = config();
        separate.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://perennial:secret@direct.example:5432/app".to_owned(),
        };
        let pools = BrokerPools::open_with_environment(
            &separate,
            PoolProfile::Worker,
            &ConnectionEnvironment::isolated(),
        )
        .expect("pools build without I/O");
        assert_eq!(pools.session_work().role(), PoolRole::Session);
    }

    /// The declared `pool_timeout_seconds` bounds the wait for a connection
    /// only: a short one cuts no work after it, and a longer one still fits
    /// into the unit that holds it.
    #[test]
    fn a_short_wait_for_a_connection_cuts_no_unit_of_work() {
        for (declared, unit) in [(1, CALLER_WORK_BOUND), (90, Duration::from_secs(90))] {
            let mut config = config();
            config.pool_timeout =
                perennial_core_model::manifest::WholeMicroseconds::from_secs(declared);
            let pools = BrokerPools::open_with_environment(
                &config,
                PoolProfile::Producer,
                &ConnectionEnvironment::isolated(),
            )
            .expect("pools build without I/O");
            let pool = pools.main();
            assert_eq!(
                pool.checkout_wait_bound(),
                Duration::from_secs(u64::from(declared))
            );
            assert_eq!(pool.caller_work_deadline().bound(), unit);
        }
    }

    /// A worker's session pool carries the loops of the worker parent as its
    /// main pool does: partition maintenance on the session URL gets the
    /// same deadline as on the main URL. A producer's session pool has none.
    #[test]
    fn a_worker_session_pool_carries_the_worker_loops() {
        let interval = Duration::from_secs(2);
        let mut config = config();
        config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://perennial:secret@direct.example:5432/app".to_owned(),
        };
        let loops = LoopWork::WorkerParent {
            beat_interval: interval,
        };
        for (profile, parent_work) in [
            (PoolProfile::Worker, interval),
            (PoolProfile::Producer, CALLER_WORK_BOUND),
        ] {
            let pools = BrokerPools::open_with_loops(
                &config,
                profile,
                loops,
                &ConnectionEnvironment::isolated(),
                &Arc::new(OversizedEvictions::default()),
            )
            .expect("pools build without I/O");
            assert_eq!(pools.session_work().role(), PoolRole::Session);
            for pool in main_and_session(&pools) {
                assert_eq!(
                    pool.worker_parent_work_deadline().bound(),
                    parent_work,
                    "{profile:?} {:?}",
                    pool.role()
                );
            }
        }
    }

    #[test]
    fn a_distinct_session_url_gets_its_own_pool() {
        let mut config = config();
        config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://perennial:secret@direct.example:5432/app".to_owned(),
        };
        let pools = BrokerPools::open_with_environment(
            &config,
            PoolProfile::Worker,
            &ConnectionEnvironment::isolated(),
        )
        .expect("pools build without I/O");
        assert_eq!(pools.main().role(), PoolRole::WorkerProfile);
        assert!(matches!(
            pools.session(),
            SessionPool::Separate { pool, .. } if pool.role() == PoolRole::Session
        ));
        assert_eq!(
            pools.session_masked_url().as_str(),
            "postgresql://perennial:***@direct.example:5432/app"
        );
    }

    #[test]
    fn a_url_the_statement_layer_refuses_names_its_pool() {
        let mut config = config();
        config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://perennial@direct.example/app?keepalives=0".to_owned(),
        };
        let refused = BrokerPools::open_with_environment(
            &config,
            PoolProfile::Producer,
            &ConnectionEnvironment::isolated(),
        );
        assert!(matches!(
            refused,
            Err(PoolSettingsError::Url {
                role: PoolRole::Session,
                ..
            })
        ));
    }

    /// [`config`] with a distinct session URL, so the broker has a main and a
    /// session pool, and the given TCP settings.
    fn config_with_socket(
        tcp_keepalives: TcpKeepalivesConfig,
        tcp_user_timeout: TcpUserTimeoutConfig,
    ) -> PostgresConfig {
        let mut config = config();
        config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: "postgresql://perennial:secret@direct.example:5432/app".to_owned(),
        };
        config.tcp_keepalives = tcp_keepalives.into();
        config.tcp_user_timeout = tcp_user_timeout.into();
        config
    }

    /// The pools of `config` for each profile.
    fn pools_of_each_profile(config: &PostgresConfig) -> [BrokerPools; 2] {
        [PoolProfile::Producer, PoolProfile::Worker].map(|profile| {
            BrokerPools::open_with_environment(config, profile, &ConnectionEnvironment::isolated())
                .expect("pools build without I/O")
        })
    }

    /// The main pool and the session pool of `pools`.
    fn main_and_session(pools: &BrokerPools) -> [&CorePool; 2] {
        let SessionPool::Separate { pool: session, .. } = pools.session() else {
            panic!("a distinct session URL gets its own pool");
        };
        [pools.main(), session]
    }

    #[test]
    fn keepalives_off_and_the_system_user_timeout_reach_every_pool() {
        let config = config_with_socket(
            TcpKeepalivesConfig::Off,
            TcpUserTimeoutConfig::SystemDefault,
        );
        for pools in pools_of_each_profile(&config) {
            for pool in main_and_session(&pools) {
                let driver = pool.connect_plan().first_attempt();
                let role = pool.role();
                assert!(!driver.get_keepalives(), "{role} pool");
                assert_eq!(driver.get_tcp_user_timeout(), None, "{role} pool");
            }
        }
    }

    #[test]
    fn keepalive_values_and_a_user_timeout_reach_every_pool() {
        let config = config_with_socket(
            TcpKeepalivesConfig::On {
                idle_seconds: KeepaliveSeconds::try_from(45_u32).expect("in bounds"),
                interval_seconds: KeepaliveSeconds::try_from(7_u32).expect("in bounds"),
                probes: KeepaliveProbes::try_from(5_u32).expect("in bounds"),
            },
            TcpUserTimeoutConfig::After {
                microseconds: TcpUserTimeoutMicros::try_from(1_500_000_u64).expect("in bounds"),
            },
        );
        for pools in pools_of_each_profile(&config) {
            for pool in main_and_session(&pools) {
                let driver = pool.connect_plan().first_attempt();
                let role = pool.role();
                assert!(driver.get_keepalives(), "{role} pool");
                assert_eq!(
                    driver.get_keepalives_idle(),
                    Duration::from_secs(45),
                    "{role} pool"
                );
                assert_eq!(
                    driver.get_keepalives_interval(),
                    Some(Duration::from_secs(7)),
                    "{role} pool"
                );
                assert_eq!(driver.get_keepalives_retries(), Some(5), "{role} pool");
                assert_eq!(
                    driver.get_tcp_user_timeout(),
                    Some(&Duration::from_millis(1500)),
                    "{role} pool"
                );
            }
        }
    }

    fn open_handle() -> CoreHandle {
        CoreHandle::open_with_environment(
            &config(),
            PoolProfile::Producer,
            ConnectionEnvironment::isolated(),
        )
        .expect("a handle builds without I/O")
    }

    /// After a close an operation gets the closed pools, and a second close
    /// finds nothing to close.
    #[tokio::test]
    async fn a_closed_handle_opens_no_pools_again() {
        let handle = open_handle();
        let first = handle.pools().expect("open pools");

        assert_eq!(handle.close().await, CloseOutcome::Closed);
        assert!(matches!(
            first.main().checkout(CheckoutClass::Batch).await,
            Err(CheckoutFailure::PoolClosed { .. })
        ));

        let second = handle.pools().expect("the closed pools");
        assert!(Arc::ptr_eq(&first, &second), "no pools open after a close");
        assert!(matches!(
            handle.register_write(),
            CloseWaitsFor::ClosedBefore
        ));
        assert_eq!(handle.close().await, CloseOutcome::AlreadyIdle);
    }

    #[test]
    fn a_write_that_ends_at_the_bound_leaves_no_unfinished_write() {
        assert_eq!(outcome_after_bound(0), CloseOutcome::Closed);
        assert_eq!(
            outcome_after_bound(2),
            CloseOutcome::ClosedWithWritesUnfinished { unfinished: 2 }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_close_waits_for_a_write_in_flight_up_to_the_bound() {
        let handle = open_handle();
        let _open = handle.pools().expect("open pools");
        let write = handle.register_write();

        assert_eq!(
            handle.close().await,
            CloseOutcome::ClosedWithWritesUnfinished { unfinished: 1 }
        );
        drop(write);
    }

    /// A write that runs keeps its pools open, and one that starts while the
    /// close waits is waited for too.
    #[tokio::test(start_paused = true)]
    async fn a_close_waits_for_a_write_that_starts_during_its_wait() {
        let handle = open_handle();
        let open = handle.pools().expect("open pools");
        let first = handle.register_write();
        let started = tokio::time::Instant::now();
        let second_ends = Duration::from_secs(2);
        let writes = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let second = handle.register_write();
            assert!(matches!(second, CloseWaitsFor::ThisWrite(_)));
            assert!(Arc::ptr_eq(&open, &handle.pools().expect("open pools")));
            drop(first);
            tokio::time::sleep_until(started + second_ends).await;
            drop(second);
        };
        let ((), closed) = tokio::join!(writes, async {
            let outcome = handle.close().await;
            (outcome, started.elapsed())
        });

        assert_eq!(closed.0, CloseOutcome::Closed);
        assert!(closed.1 >= second_ends, "closed after {:?}", closed.1);
    }

    /// Python `test_broker_postgres.py::TestCloseAsyncErrorPaths::test_close_async_attempts_both_on_first_failure`:
    /// the first step of a close that does not end well does not stop the
    /// second. A write that outlives the bound leaves its outcome unknown,
    /// and the pools close all the same.
    #[tokio::test(start_paused = true)]
    async fn a_close_whose_write_outlives_the_bound_still_closes_the_pools() {
        let handle = open_handle();
        let open = handle.pools().expect("open pools");
        let write = handle.register_write();

        assert_eq!(
            handle.close().await,
            CloseOutcome::ClosedWithWritesUnfinished { unfinished: 1 }
        );
        assert!(matches!(
            open.main().checkout(CheckoutClass::Batch).await,
            Err(CheckoutFailure::PoolClosed { .. })
        ));
        drop(write);
    }

    #[tokio::test]
    async fn a_close_after_the_writes_ended_does_not_wait() {
        let handle = open_handle();
        let _open = handle.pools().expect("open pools");
        drop(handle.register_write());

        assert_eq!(handle.close().await, CloseOutcome::Closed);
    }
}

#[cfg(test)]
mod kept_session_tests {
    //! The session settings of the core pools on the test server: a connection
    //! that keeps its session runs `jit = off`,
    //! `plan_cache_mode = force_generic_plan`, `enable_seqscan = off`,
    //! `enable_bitmapscan = off` and `default_transaction_isolation = 'read committed'`,
    //! sent once in autocommit when the connection opens, so a rollback of a
    //! transaction on it keeps the settings. In PgBouncer transaction mode the main pool sets nothing (a
    //! session `SET` would reach other clients of the server connection), and
    //! the session pool still runs the settings.
    //!
    //! Each read also returns `pg_settings.source`: a `SET` on the connection
    //! makes it `session`. So the tests hold even on a server whose own
    //! settings already match, where the value alone could not tell the two
    //! apart.

    use std::num::NonZeroU32;

    use super::*;
    use crate::test_support::TestDatabase;
    use perennial_core_db::db::{
        CheckoutClass, IsolationLevel, PooledConnection, RollbackOutcome, TypedStatement,
    };

    /// The value and `pg_settings.source` of each kept setting on the connection.
    static KEPT_SESSION_SETTINGS: TypedStatement = TypedStatement::new(
        "test_kept_session_settings",
        "SELECT current_setting('jit') AS jit, \
                (SELECT source FROM pg_settings WHERE name = 'jit') AS jit_source, \
                current_setting('plan_cache_mode') AS plan_cache_mode, \
                (SELECT source FROM pg_settings WHERE name = 'plan_cache_mode') \
                    AS plan_cache_mode_source, \
                current_setting('enable_seqscan') AS enable_seqscan, \
                (SELECT source FROM pg_settings WHERE name = 'enable_seqscan') \
                    AS enable_seqscan_source, \
                current_setting('enable_bitmapscan') AS enable_bitmapscan, \
                (SELECT source FROM pg_settings WHERE name = 'enable_bitmapscan') \
                    AS enable_bitmapscan_source, \
                current_setting('default_transaction_isolation') AS isolation, \
                (SELECT source FROM pg_settings WHERE name = 'default_transaction_isolation') \
                    AS isolation_source, \
                current_setting('search_path') AS search_path, \
                (SELECT source FROM pg_settings WHERE name = 'search_path') \
                    AS search_path_source",
        &[],
    );

    /// A statement inside the transaction that the test rolls back.
    static STATEMENT_IN_TRANSACTION: TypedStatement =
        TypedStatement::new("test_statement_in_transaction", "SELECT 1", &[]);

    /// The kept settings as the connection runs them: each value and its
    /// `pg_settings.source`.
    #[derive(Debug, PartialEq, Eq)]
    struct KeptSessionSettings {
        jit: String,
        jit_source: String,
        plan_cache_mode: String,
        plan_cache_mode_source: String,
        enable_seqscan: String,
        enable_seqscan_source: String,
        enable_bitmapscan: String,
        enable_bitmapscan_source: String,
        isolation: String,
        isolation_source: String,
        search_path: String,
        search_path_source: String,
    }

    impl KeptSessionSettings {
        fn set_on_the_session() -> KeptSessionSettings {
            KeptSessionSettings {
                jit: "off".to_owned(),
                jit_source: "session".to_owned(),
                plan_cache_mode: "force_generic_plan".to_owned(),
                plan_cache_mode_source: "session".to_owned(),
                enable_seqscan: "off".to_owned(),
                enable_seqscan_source: "session".to_owned(),
                enable_bitmapscan: "off".to_owned(),
                enable_bitmapscan_source: "session".to_owned(),
                isolation: "read committed".to_owned(),
                isolation_source: "session".to_owned(),
                search_path: perennial_core_db::db::PERENNIAL_SEARCH_PATH.to_owned(),
                search_path_source: "session".to_owned(),
            }
        }
    }

    async fn kept_session_settings(connection: &mut PooledConnection) -> KeptSessionSettings {
        let rows = connection
            .query(
                &KEPT_SESSION_SETTINGS.bind().finish(),
                perennial_core_db::db_test_support::errors::test_deadline(),
            )
            .await
            .expect("read the kept session settings");
        let [row] = rows.as_slice() else {
            panic!("expected one row, got {}", rows.len());
        };
        KeptSessionSettings {
            jit: row.try_get("jit").expect("the jit column"),
            jit_source: row.try_get("jit_source").expect("the jit_source column"),
            plan_cache_mode: row
                .try_get("plan_cache_mode")
                .expect("the plan_cache_mode column"),
            plan_cache_mode_source: row
                .try_get("plan_cache_mode_source")
                .expect("the plan_cache_mode_source column"),
            enable_seqscan: row
                .try_get("enable_seqscan")
                .expect("the enable_seqscan column"),
            enable_seqscan_source: row
                .try_get("enable_seqscan_source")
                .expect("the enable_seqscan_source column"),
            enable_bitmapscan: row
                .try_get("enable_bitmapscan")
                .expect("the enable_bitmapscan column"),
            enable_bitmapscan_source: row
                .try_get("enable_bitmapscan_source")
                .expect("the enable_bitmapscan_source column"),
            isolation: row.try_get("isolation").expect("the isolation column"),
            isolation_source: row
                .try_get("isolation_source")
                .expect("the isolation_source column"),
            search_path: row.try_get("search_path").expect("the search_path column"),
            search_path_source: row
                .try_get("search_path_source")
                .expect("the search_path_source column"),
        }
    }

    /// A config of the test database whose pools hold one connection each.
    fn one_connection_config(database_url: &str) -> PostgresConfig {
        let mut config = PostgresConfig::from_database_url(database_url);
        config.pool_size = 1;
        config.max_overflow = 0;
        config
    }

    fn open_test_pools(config: &PostgresConfig) -> BrokerPools {
        BrokerPools::open_with_environment(
            config,
            PoolProfile::Producer,
            &ConnectionEnvironment::isolated(),
        )
        .expect("the pools of the test database build")
    }

    /// The settings survive a rollback of the first transaction.
    /// The connection opens at the first checkout, runs the settings, then the
    /// statement-pooling check; the transaction of the test rolls back after
    /// both, and the settings stay.
    #[tokio::test]
    async fn a_kept_session_runs_without_jit_after_a_transaction_rolls_back() {
        let database = TestDatabase::create_empty().await;
        let url = database.url().to_owned();
        let pools = open_test_pools(&one_connection_config(&url));
        let mut connection = pools
            .main()
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("check out the only connection");

        let deadline = perennial_core_db::db_test_support::errors::test_deadline();
        let mut transaction = connection
            .begin(IsolationLevel::ServerDefault, deadline)
            .await
            .expect("begin");
        transaction
            .query(&STATEMENT_IN_TRANSACTION.bind().finish(), deadline)
            .await
            .expect("the statement in the transaction");
        let rollback = transaction.rollback(deadline).await;
        let settings = kept_session_settings(&mut connection).await;
        drop(connection);
        pools.close();
        database.drop().await;

        assert!(
            matches!(rollback, RollbackOutcome::RolledBack),
            "{rollback:?}"
        );
        assert_eq!(settings, KeptSessionSettings::set_on_the_session());
    }

    /// The runtime pool in transaction mode keeps the server settings.
    /// The two URLs reach the same server directly and differ only in
    /// `application_name`, so the session URL gets a pool of its own.
    #[tokio::test]
    async fn in_transaction_mode_only_the_session_pool_turns_jit_off() {
        let database = TestDatabase::create_empty().await;
        let url = database.url().to_owned();
        let separator = if url.contains('?') { '&' } else { '?' };
        let mut config = one_connection_config(&url);
        config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: format!("{url}{separator}application_name=perennial_session"),
        };
        let pools = open_test_pools(&config);
        let SessionPool::Separate { pool: session, .. } = &pools.session else {
            panic!("a distinct session URL gets a pool of its own");
        };

        let mut main_connection = pools
            .main()
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("check out the main pool");
        let main_settings = kept_session_settings(&mut main_connection).await;
        let mut session_connection = session
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("check out the session pool");
        let session_settings = kept_session_settings(&mut session_connection).await;
        drop(main_connection);
        drop(session_connection);
        pools.close();
        database.drop().await;

        assert_ne!(main_settings.jit_source, "session", "{main_settings:?}");
        assert_ne!(
            main_settings.plan_cache_mode_source, "session",
            "{main_settings:?}"
        );
        assert_eq!(session_settings, KeptSessionSettings::set_on_the_session());
    }

    /// The four planner settings of a database or a role reach the sessions of a pooler that
    /// has no `connect_query`. The pooled connection then lacks the search path only, which
    /// chooses no plan.
    #[tokio::test]
    async fn a_pooled_session_takes_the_planner_settings_of_its_database() {
        let database = TestDatabase::create_empty().await;
        database
            .client()
            .batch_execute(
                "DO $do$ DECLARE one text; BEGIN \
                   FOREACH one IN ARRAY ARRAY['jit = off', 'enable_seqscan = off', \
                       'enable_bitmapscan = off', 'plan_cache_mode = force_generic_plan'] LOOP \
                     EXECUTE format('ALTER DATABASE %I SET %s', current_database(), one); \
                   END LOOP; END $do$",
            )
            .await
            .expect("the planner settings of the database");
        let url = database.url().to_owned();
        let separator = if url.contains('?') { '&' } else { '?' };
        let mut config = one_connection_config(&url);
        config.session_database = perennial_core_model::core::config::SessionDatabase::Separate {
            url: format!("{url}{separator}application_name=perennial_session"),
        };
        let pools = open_test_pools(&config);
        let connection = pools
            .main()
            .checkout(CheckoutClass::Reserved)
            .await
            .expect("check out the main pool");
        let found = connection.session_setup().core_settings();
        drop(connection);
        pools.close();
        database.drop().await;

        let perennial_core_db::db::CoreSettings::Lacking(lacking) = &found else {
            panic!("no session has the search path of the core by itself: {found:?}");
        };
        let names: Vec<&str> = lacking.iter().map(|setting| setting.name).collect();
        assert_eq!(names, ["search_path"]);
        assert!(found.lacking_for_the_planner().is_empty());
    }

    /// The most checks of the open count while a child pool opens its kept
    /// connections.
    const KEPT_OPEN_CHECKS: u32 = 100;
    const KEPT_OPEN_CHECK_EVERY: Duration = Duration::from_millis(50);

    /// Python `ConnectionPool(min_size=2).open()`: the connections open
    /// without a checkout, and the pool keeps no more than `min_size`.
    #[tokio::test]
    async fn a_child_pool_opens_its_kept_connections_without_a_checkout() {
        let database = TestDatabase::create_empty().await;
        let url = database.url().to_owned();
        let mut config = PostgresConfig::from_database_url(&url);
        config.pool_size = 3;
        config.max_overflow = 0;
        let pools = BrokerPools::open_with_environment(
            &config,
            PoolProfile::Child {
                kept_open: KeptOpen::Connections(NonZeroU32::new(2).expect("two")),
                growth: Growth::AtOnce,
                check: true,
            },
            &ConnectionEnvironment::isolated(),
        )
        .expect("the pools of the test database build");
        let mut status = pools.main().status();
        for _ in 0..KEPT_OPEN_CHECKS {
            if status.open >= 2 && status.idle >= 2 {
                break;
            }
            tokio::time::sleep(KEPT_OPEN_CHECK_EVERY).await;
            status = pools.main().status();
        }
        pools.close();
        database.drop().await;

        assert_eq!(status.open, 2, "{status:?}");
        assert_eq!(status.idle, 2, "{status:?}");
    }
}
#[cfg(test)]
mod dropped_run_tests;
#[cfg(test)]
mod eviction_tally_tests;
