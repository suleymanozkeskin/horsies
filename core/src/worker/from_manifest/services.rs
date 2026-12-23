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
//!   a notice names; a reconnect of the listener, an overflow, an unreadable
//!   notice and each committed beat poll the stop states of every held
//!   attempt, so a lost notice delays a stop by at most one beat interval.
//!   It runs from the start of the children until after they stopped, so a
//!   stop request during the drain still reaches its child.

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

use super::supervision::on_own_task;
use crate::broker::core_rows::StatementLog;
use crate::broker::outbox::{
    compare_installations, read_outbox_owner, take_outbox, AppDatabaseInstallationCheck,
    AppDatabaseInstallationOutcome, AppOutbox, InstallationComparison, OutboxError,
};
use crate::broker::pools::{app_outbox_relay_pool, OpenPools};
use crate::caught_future::Panicked;
use crate::core::config::app_databases::AppDatabases;
use crate::core::config::worker_profile::WorkerProfile;
use crate::core::PostgresConfig;
use crate::db::{ConnectionEnvironment, CorePool, LoopWork, PayloadSubscription};
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::cancel_router::{
    spawn_cancel_router, BeatBell, LiveDispatches, PoolAttemptStopPoller, StopRoutes,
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
    /// The scheduler of `plan` on the main pool of `pools`, counting its
    /// refused fires in `telemetry`.
    ///
    /// Errors: [`SchedulerConfigError`] when the settings are outside the
    /// bounds of the service.
    pub(super) fn of_plan(
        plan: SchedulerPlan,
        pools: &Arc<OpenPools>,
        log: StatementLog,
        telemetry: &WorkerTelemetry,
        codec: Option<Arc<dyn crate::core::value_codec::ValueCodec>>,
    ) -> Result<Self, SchedulerConfigError> {
        match plan {
            SchedulerPlan::NoScheduler => Ok(Self::NoScheduler),
            SchedulerPlan::RunScheduler(config) => SchedulerService::new(
                pools.pools().main_shared(),
                log,
                Arc::clone(pools),
                config,
                SchedulerStop::new(),
            )
            .map(|service| {
                Self::Scheduler(service.with_telemetry(telemetry.clone()).with_codec(codec))
            }),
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
                let looped = service.clone();
                let ((), ()) = tokio::join!(
                    on_own_task(async move {
                        #[cfg(test)]
                        super::loop_tasks::unit_runs(super::supervision::ServiceLoop::Scheduler);
                        looped.run().await;
                    }),
                    stopped
                );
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

/// Checks the installation id of each separate app database of `start`
/// against the horsies database `horsies_pool`, with no URL comparison, and
/// makes an outbox with no owner belong to this installation
/// ([`take_outbox`]). The pool of each database is closed after its read. An unreachable database
/// is an outcome; it does not fail the check.
pub(super) async fn check_app_database_installations(
    start: &RelayStart<'_>,
    horsies_pool: &CorePool,
) -> Vec<AppDatabaseInstallationCheck> {
    let mut checks = Vec::new();
    let environment = match ConnectionEnvironment::capture() {
        Ok(environment) => environment,
        Err(cause) => {
            return start
                .app_databases
                .separate_entries()
                .map(|(database, _)| AppDatabaseInstallationCheck {
                    database: database.clone(),
                    outcome: AppDatabaseInstallationOutcome::Unreachable {
                        cause: cause.to_string(),
                    },
                })
                .collect();
        }
    };
    for (database, declared) in start.app_databases.separate_entries() {
        let outcome = match app_outbox_relay_pool(
            declared.database_url(),
            start.process_config,
            start.loops,
            &environment,
        ) {
            Ok(pool) => {
                let outbox = AppOutbox::of_declaration(database.clone(), declared);
                let outcome =
                    check_app_database_installation(horsies_pool, &pool, &outbox, start.log).await;
                pool.close();
                outcome
            }
            Err(cause) => AppDatabaseInstallationOutcome::Unreachable {
                cause: cause.to_string(),
            },
        };
        checks.push(AppDatabaseInstallationCheck {
            database: database.clone(),
            outcome,
        });
    }
    checks
}

/// The check of one separate app database `app_pool` with its `outbox`: the
/// installation ids of the two databases, then the owner of the outbox.
async fn check_app_database_installation(
    horsies_pool: &CorePool,
    app_pool: &CorePool,
    outbox: &AppOutbox,
    log: StatementLog,
) -> AppDatabaseInstallationOutcome {
    let unreachable = |cause: String| AppDatabaseInstallationOutcome::Unreachable { cause };
    let distinct = match compare_installations(horsies_pool, app_pool).await {
        Ok(InstallationComparison::Same { installation_id }) => {
            return AppDatabaseInstallationOutcome::Same { installation_id }
        }
        Ok(InstallationComparison::Distinct) => AppDatabaseInstallationOutcome::Distinct,
        Ok(InstallationComparison::NotRecorded) => AppDatabaseInstallationOutcome::NotRecorded,
        Err(cause) => return unreachable(cause.to_string()),
    };
    let owned = match read_outbox_owner(app_pool, outbox, log).await {
        Ok(owner) => take_outbox(horsies_pool, app_pool, outbox, owner, log).await,
        Err(cause) => Err(cause),
    };
    match owned {
        Ok(()) => distinct,
        Err(other_owner @ OutboxError::OutboxOfAnotherInstallation { .. }) => {
            AppDatabaseInstallationOutcome::OutboxOfAnotherInstallation {
                detail: other_owner.to_string(),
            }
        }
        Err(cause) => unreachable(cause.to_string()),
    }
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
    /// The loop of the relays panicked: its death is reported by the run end.
    Panicked,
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

/// The running router of the stop notices of a worker.
pub(super) struct StopNoticeRouter {
    stop: CancellationToken,
    task: RouterTask,
}

/// The task of the router: running, or ended with the way it ended.
enum RouterTask {
    Running(JoinHandle<StopRoutes>),
    Ended(RouterEnd),
}

/// How the task of the stop notice router ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RouterEnd {
    /// The task returned, with the stops that it routed: at its stop, or
    /// because its listener stopped.
    Returned(StopRoutes),
    /// The task panicked, with the text of its panic; its counts are lost.
    Panicked(String),
}

/// What the stop notice router of a worker reads.
pub(super) struct RouterStart {
    pub(super) subscription: PayloadSubscription,
    /// The attempts held on the seats of the worker's children.
    pub(super) live: LiveDispatches,
    pub(super) main_pool: Arc<CorePool>,
    pub(super) log: StatementLog,
    pub(super) worker_id: i32,
    /// Rung by the beat writer after each committed beat.
    pub(super) beats: BeatBell,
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
            start.beats,
            stop.clone(),
        );
        Self {
            stop,
            task: RouterTask::Running(task),
        }
    }

    /// Waits until the task of the router ended, and says how. The router
    /// stops only at [`StopNoticeRouter::stop`], so an end seen before it
    /// is an end while the worker serves. Cancel-safe.
    pub(super) async fn ended(&mut self) -> &RouterEnd {
        if let RouterTask::Running(task) = &mut self.task {
            let end = match task.await {
                Ok(routes) => RouterEnd::Returned(routes),
                Err(join_error) => match join_error.try_into_panic() {
                    Ok(panic) => RouterEnd::Panicked(Panicked::of_payload(panic.as_ref()).0),
                    Err(cancelled) => unreachable!(
                        "the stop notice router is never aborted, yet its task ended: {cancelled}"
                    ),
                },
            };
            self.task = RouterTask::Ended(end);
        }
        match &self.task {
            RouterTask::Ended(end) => end,
            RouterTask::Running(_) => unreachable!("the task of the router ended just above"),
        }
    }

    /// Stops the router and waits for its task; its subscription ends with
    /// it. Returns the stops that it routed: none when its task panicked
    /// (the panic is a service loop death, reported by the serve loop).
    pub(super) async fn stop(mut self) -> StopRoutes {
        self.stop.cancel();
        match self.ended().await {
            RouterEnd::Returned(routes) => *routes,
            RouterEnd::Panicked(_) => StopRoutes::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn router_of(task: JoinHandle<StopRoutes>) -> StopNoticeRouter {
        StopNoticeRouter {
            stop: CancellationToken::new(),
            task: RouterTask::Running(task),
        }
    }

    /// A router task that panics ends with its panic text, and its stop
    /// then gives no counts; one that returns ends with its counts.
    #[tokio::test]
    async fn a_router_task_that_panics_ends_with_its_text_and_one_that_returns_with_its_counts() {
        let panicking = tokio::spawn(async {
            if std::hint::black_box(true) {
                std::panic::resume_unwind(Box::new("the router broke"));
            }
            StopRoutes::default()
        });
        let mut router = router_of(panicking);
        assert_eq!(
            router.ended().await,
            &RouterEnd::Panicked("the router broke".to_owned())
        );
        assert_eq!(router.stop().await, StopRoutes::default());

        let routed = StopRoutes {
            by_notice: 3,
            ..StopRoutes::default()
        };
        let mut returning = router_of(tokio::spawn(async move { routed }));
        assert_eq!(returning.ended().await, &RouterEnd::Returned(routed));
        assert_eq!(returning.stop().await, routed);
    }
}
