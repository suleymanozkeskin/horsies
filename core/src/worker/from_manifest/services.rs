//! The services of a worker beside its claim loop and recovery turn: the
//! scheduler, the relays of the outboxes of the separate app databases, and
//! the router of the stop notices of running tasks.
//!
//! - The scheduler runs only when the manifest asks for it: one tick, then
//!   one every check interval while no schedule is left due. Its stop ends
//!   it between two ticks.
//! - The relays start before the worker serves ([`start_app_outbox_relays`])
//!   and run beside the claim loop until the serve stop; the coordinator
//!   closes their pools at its shutdown.
//! - The stop notice router reads the payloads of the stop notice channel
//!   (`horsies_task_cancel`) and rings the seat of the running attempt that
//!   a notice names; a gap, an overflow or an unreadable notice polls the
//!   stop states of every held attempt. It runs from the start of the
//!   children until after they stopped, so a stop request during the drain
//!   still reaches its child.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::broker::core_rows::StatementLog;
use crate::broker::pools::OpenPools;
use crate::broker::process_listener::{
    default_payload_capacity, fixed_channel, ListenError, ProcessListener,
};
use crate::core::config::app_databases::AppDatabases;
use crate::core::config::worker_profile::WorkerProfile;
use crate::core::PostgresConfig;
use crate::db::{ConnectionEnvironment, CorePool, LoopWork, PayloadSubscription};
use crate::worker::cancel_router::{
    spawn_cancel_router, LiveDispatches, PoolAttemptStopPoller, CANCEL_CHANNEL,
};
use crate::worker::connection_fit::{worker_connection_need_for_workload, WorkerWorkloadKind};
use crate::worker::relay::{AppOutboxListenStopped, AppOutboxRelayRefused, AppOutboxRelays};
use crate::worker::scheduler::service::{
    SchedulerConfig, SchedulerConfigError, SchedulerService, SchedulerStop,
};
use crate::worker::worker::WorkerCoordinator;

/// Whether the worker runs the scheduler, with its settings. Read from the
/// manifest once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SchedulerPlan {
    NoScheduler,
    RunScheduler(SchedulerConfig),
}

/// The scheduler of a serving worker.
pub(super) enum SchedulerRun {
    NoScheduler,
    Scheduler(SchedulerService),
}

impl SchedulerRun {
    /// The scheduler of `plan` on the main pool of `pools`.
    ///
    /// Errors: [`SchedulerConfigError`] when the settings are outside the
    /// bounds of the service.
    pub(super) fn of_plan(
        plan: SchedulerPlan,
        pools: &Arc<OpenPools>,
        log: StatementLog,
    ) -> Result<Self, SchedulerConfigError> {
        match plan {
            SchedulerPlan::NoScheduler => Ok(Self::NoScheduler),
            SchedulerPlan::RunScheduler(config) => SchedulerService::new(
                pools.pools().main_shared(),
                log,
                Some(Arc::clone(pools)),
                config,
                SchedulerStop::new(),
            )
            .map(Self::Scheduler),
        }
    }

    /// Runs the scheduler until `stop` is cancelled; the tick under way when
    /// the stop comes ends first. With no scheduler it waits for `stop`.
    pub(super) async fn run_until(&self, stop: &CancellationToken) {
        match self {
            Self::NoScheduler => stop.cancelled().await,
            Self::Scheduler(service) => {
                let handle = service.stop_handle();
                let stopped = async {
                    stop.cancelled().await;
                    handle.stop();
                };
                let ((), ()) = tokio::join!(service.run(), stopped);
            }
        }
    }
}

/// What the start of the relays of a worker reads.
pub(super) struct RelayStart<'a> {
    pub(super) app_databases: &'a AppDatabases,
    pub(super) process_config: &'a PostgresConfig,
    pub(super) profile: &'a WorkerProfile,
    pub(super) workload: WorkerWorkloadKind,
    pub(super) loops: LoopWork,
    pub(super) log: StatementLog,
}

/// Starts the relay of each separate app database of `start`: its pool,
/// its outbox and its wake, and logs the connections of the worker by
/// server. With no separate app database it starts nothing.
///
/// Errors: [`AppOutboxRelayRefused`] for the first database whose relay
/// cannot start (its LISTEN cannot be set up or receives nothing, or its
/// pool settings are refused); every relay pool opened before is closed.
pub(super) async fn start_app_outbox_relays(
    start: &RelayStart<'_>,
) -> Result<AppOutboxRelays, StartRelaysRefused> {
    let environment = ConnectionEnvironment::capture().map_err(StartRelaysRefused::Environment)?;
    let worker_own =
        worker_connection_need_for_workload(start.profile, start.process_config, start.workload);
    AppOutboxRelays::start(
        start.app_databases,
        start.process_config,
        &worker_own,
        start.loops,
        &environment,
        start.log,
    )
    .await
    .map_err(StartRelaysRefused::Relay)
}

/// Why the relays of a worker did not start. Nothing of any relay stays
/// open.
#[derive(Debug, thiserror::Error)]
pub enum StartRelaysRefused {
    /// The connection environment of the relay pools could not be read.
    #[error("the connection environment of the relay pools could not be read: {0}")]
    Environment(crate::db::EnvironmentError),
    /// The relay of one separate app database could not start.
    #[error("{0}")]
    Relay(AppOutboxRelayRefused),
}

/// How the relays of the separate app databases ended.
#[derive(Debug)]
pub enum AppOutboxRelaysEnd {
    /// The stop came before the worker served: no relay ran.
    NotRun,
    /// Each relay ran until the serve stop (none when the app declares no
    /// separate app database).
    RanUntilTheStop,
    /// The LISTEN of a relay stopped while the relays ran: every relay
    /// ended then, and the worker served on without them.
    ListenerStopped(AppOutboxListenStopped),
}

/// Runs the relays of `coordinator` until `stop` is cancelled. A stopped
/// listener ends every relay; it is logged with the database and the cause.
pub(super) async fn run_relays(
    coordinator: &WorkerCoordinator,
    stop: &CancellationToken,
) -> AppOutboxRelaysEnd {
    match coordinator.run_app_outbox_relays(stop).await {
        Ok(()) => AppOutboxRelaysEnd::RanUntilTheStop,
        Err(stopped) => {
            tracing::error!(
                database = %stopped.database,
                error = %stopped,
                "the relays of the app databases ended ({stopped}); the worker serves on \
                 without them, and held calls of every separate app database wait"
            );
            AppOutboxRelaysEnd::ListenerStopped(stopped)
        }
    }
}

/// Subscribes to the payloads of the stop notice channel on `listener`.
///
/// Errors: [`ListenError`] when the listener refuses the subscription.
pub(super) async fn subscribe_stop_notices(
    listener: &ProcessListener,
) -> Result<PayloadSubscription, ListenError> {
    listener
        .subscribe_payloads(fixed_channel(CANCEL_CHANNEL), default_payload_capacity())
        .await
}

/// The running router of the stop notices of a worker.
pub(super) struct StopNoticeRouter {
    stop: CancellationToken,
    task: JoinHandle<()>,
}

/// What the stop notice router of a worker reads.
pub(super) struct RouterStart {
    pub(super) subscription: PayloadSubscription,
    /// The attempts held on the seats of the worker's children.
    pub(super) live: LiveDispatches,
    pub(super) main_pool: Arc<CorePool>,
    pub(super) log: StatementLog,
    pub(super) worker_id: i32,
}

impl StopNoticeRouter {
    /// Starts the router of `start` on its own task.
    pub(super) fn start(start: RouterStart) -> Self {
        let stop = CancellationToken::new();
        let poller = PoolAttemptStopPoller {
            pool: start.main_pool,
            log: start.log,
            worker_id: start.worker_id,
        };
        let task = spawn_cancel_router(
            start.subscription,
            start.live,
            Arc::new(poller),
            stop.clone(),
        );
        Self { stop, task }
    }

    /// Stops the router and waits for its task; its subscription ends with
    /// it.
    ///
    /// # Panics
    ///
    /// When the router task panicked: its panic is resumed here.
    pub(super) async fn stop(self) {
        self.stop.cancel();
        match self.task.await {
            Ok(()) => {}
            Err(join_error) => match join_error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(cancelled) => unreachable!(
                    "the stop notice router is never aborted, yet its task ended: {cancelled}"
                ),
            },
        }
    }
}
