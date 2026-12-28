//! The worker builder: one worker process from its manifest (the process
//! settings) and the app's definitions (the registration input).
//!
//! [`run_worker`] boots the worker, serves until its stop, and stops it.
//! The boot runs these steps in order, and stops at the first refusal
//! ([`WorkerStartRefused`]):
//!
//! 1. the plan of the manifest, with no I/O: the selected profile, the
//!    served queues, the child launch, the liveness timing;
//! 2. the memory fit log of the profile;
//! 3. the database start: the connect of the worker process, tried again
//!    by the library's start rule ([`crate::worker::backoff`]);
//! 4. the connection fit log of the profile;
//! 5. the registration of the worker, its definitions and its served
//!    queues, in one transaction;
//! 6. the beat and liveness runtime: the worker row stays alive from here
//!    on, so a slow child boot cannot let a peer declare it dead;
//! 7. the early partition coverage pass: sends are refused `IdRangeNotOpen`
//!    until it runs;
//! 8. the relays of the outboxes of the separate app databases: their
//!    pools, outboxes and wakes;
//! 9. the subscriptions of the process listener: the doorbell of each
//!    served claim route and the queue pause notice (the claim wakes), the
//!    stop notices, and the relay notice of the Perennial database;
//! 10. the child pools of the profile and the wait for their first
//!     generation, then the stop notice router;
//! 11. the coordinator: the held ends of the profile, one end batcher for
//!     the coordinator and the slots, the task and wake-up claim routes of
//!     the registration, the wake-up policy, the relays.
//!
//! It then serves until `stop` is cancelled or an operator asks the drain:
//! the claim loop (the wake-ups of each budget into its free seats, then
//! the tasks; woken by a doorbell, a freed seat, a ready child or the safety
//! poll), the recovery turn (the reaper, the expiry, deadline, arrival,
//! grow and idle key passes, the partition maintenance, the relay of the
//! held commands of the Perennial database, the change-waiter pass), the
//! registry refresh (the newest live worker writes its declaration again when
//! the last writer of the registry is gone), the relay of the held commands
//! at each relay notice, the
//! relays of the separate app databases and, when the manifest asks for
//! it, the scheduler. After a reconnect of the listener the claim loop
//! releases the wake-ups that the worker claimed and holds nowhere. The graceful stop releases the begun wake-ups that no seat
//! took, stops the pools by their drain timeout, stops the stop notice
//! router, drops the subscriptions, waits for the attempt ends in flight
//! before the end batcher closes, closes the relays, and closes every pool
//! and connection.
//!
//! Each boot step logs one INFO record on the target [`WORKER_BOOT`] with
//! the field `step` ([`BootStep`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod attempt_confirmations;
mod boot;
#[cfg(test)]
mod changed_mode_tests;
mod handler_child_boot;
#[cfg(test)]
mod handler_child_served_tests;
pub use handler_child_boot::HandlerChildEnd;
pub(crate) mod child_exits;
#[cfg(test)]
mod children_failure_tests;
#[cfg(test)]
mod claim_count_tests;
#[cfg(test)]
mod claim_release_tests;
pub(crate) mod claimed;
mod claimed_ahead;
#[cfg(test)]
mod claimed_ahead_tests;
#[cfg(test)]
mod closing_drain_tests;
#[cfg(test)]
mod cluster_permit_tests;
mod confirmations;
#[cfg(test)]
mod death_span_tests;
#[cfg(test)]
mod drain_tests;
#[cfg(test)]
mod engine_failure_tests;
#[cfg(test)]
mod exit_tests;
mod feed_sequencer;
#[cfg(test)]
mod feed_sequencer_tests;
#[cfg(test)]
mod forget_hold;
mod freed_seats;
#[cfg(test)]
mod fresh_child_tests;
#[cfg(test)]
mod host_tests;
#[cfg(test)]
mod idle_count_tests;
#[cfg(test)]
mod isolated_timeout_tests;
#[cfg(test)]
mod kept_claim_tests;
#[cfg(test)]
mod killed_span_tests;
#[cfg(test)]
mod late_call_tests;
#[cfg(test)]
mod left_call_tests;
#[cfg(test)]
mod lingering_wait_tests;
#[cfg(test)]
mod locked_run_tests;
#[cfg(test)]
pub(crate) mod loop_tasks;
#[cfg(test)]
mod loss_tests;
#[cfg(test)]
mod metrics_scrape;
#[cfg(test)]
mod notice_tests;
mod notices;
mod on_demand;
#[cfg(test)]
mod ops_drain_tests;
#[cfg(test)]
mod own_stop_served_tests;
#[cfg(test)]
pub(crate) mod parity_worker;
mod registry_refresh;
#[cfg(test)]
mod registry_refresh_tests;
#[cfg(test)]
mod relay_tests;
#[cfg(test)]
mod retention_served_tests;
#[cfg(test)]
mod schema_stop_tests;
mod seat_filler;
#[cfg(test)]
mod seat_filler_tests;
#[cfg(test)]
mod seat_notify_probe;
#[cfg(test)]
mod seat_notify_tests;
mod seat_places;
#[cfg(test)]
mod segment_limit_tests;
mod serve;
#[cfg(test)]
mod serve_tests;
mod services;
#[cfg(test)]
mod settle_call_site_tests;
#[cfg(test)]
mod site_walk;
mod snapshots;
mod started_configuration;
#[cfg(test)]
mod step_pool_tests;
mod step_rest;
#[cfg(test)]
mod step_stop_tests;
#[cfg(all(test, feature = "metrics-endpoint"))]
mod steps_metric_tests;
mod stop_grace;
mod supervision;
#[cfg(test)]
mod supervision_tests;
#[cfg(all(test, feature = "metrics-endpoint"))]
mod telemetry_tests;
#[cfg(test)]
mod test_child;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timer_tests;
#[cfg(test)]
mod wake_up_seat_tests;
#[cfg(test)]
mod wake_up_tests;
mod wake_ups;
mod worker_telemetry;
mod workflows;

pub use notices::HeldCommandRelayEnd;
pub(crate) use serve::log_settlement;
#[cfg(test)]
pub(in crate::worker) use serve::reconcile_claimed_wake_ups_at_the_stop;
pub use services::{AppOutboxRelaysEnd, StartRelaysRefused};
#[cfg(test)]
pub(crate) use supervision::LoopFault;
pub use supervision::{ServiceLoop, ServiceLoopCause, ServiceLoopDeath};
#[cfg(test)]
pub(crate) use test_child::parity_app;
pub use wake_ups::UnhostedWakeUps;

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::broker::client_family::ClientFamily;
use crate::broker::connect::ProcessConnectError;
use crate::broker::installation::InstallationId;
use crate::broker::outbox::AppDatabaseInstallationCheck;
use crate::broker::pools::{CloseOutcome, PoolSettingsError};
use crate::broker::process_listener::ChannelSubscriptionRefused;
use crate::broker::registries::{
    ClusterSettingsDeclaration, CodeSchedules, QueueDeclaration, RegistrationError,
    RetentionClassDeclaration, RunLimitDeclaration, SegmentStepLimit, TaskDeclaration,
    WorkflowDeclaration, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use crate::client::{AttemptApp, ConnectInputsRefused};
use crate::core::config::worker_profile::ProfileSelectionRefused;
use crate::core::history::errors::HistoryError;
use crate::core::value_codec::ValueCodec;
use crate::core::PostgresConfigError;
use crate::db::CheckoutFailure;
use crate::worker::backoff::{DatabaseStartFailed, StartRetrySchedule};
use crate::worker::cancel_router::StopRoutes;
use crate::worker::children::ChildrenStopped;
use crate::worker::config::ServedQueuesRefused;
use crate::worker::executor::placement::PlacementRefused;
use crate::worker::executor::slots::{ChildrenServeFailed, ChildrenStartFailed};
use crate::worker::executor::supervisor::{SpawnerStartError, SpawnerStopReport};
use crate::worker::linger_wakes::LingerWakeEnd;
use crate::worker::liveness::{LivenessTimingError, SchemaStop};
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker::own_stop::OwnStopWrite;
use crate::worker::runner_beats::SelfStopHook;
use crate::worker::scheduler::service::SchedulerConfigError;
use crate::worker::served_app::ServedApp;
use crate::worker::worker::CoordinatorStopped;
use crate::worker_manifest::WorkerManifest;
use crate::workflow_engine::wake_up::WakeUpPolicyError;

/// The log target of the boot step records: the worker logger of the clients.
pub const WORKER_BOOT: &str = "perennial.worker";

/// The app's definitions that a worker registers, besides its served
/// queues and its process: the registration input. The client bridges
/// build it from their `Definitions`; the API passes them at run time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppDefinitions {
    /// The queues that the tasks and the workflows of the app declare: name,
    /// priority and cap. The check refuses a priority outside 1 to 100 for
    /// each of them, with or without a worker.
    pub queues: Vec<QueueDeclaration>,
    pub retention_classes: Vec<RetentionClassDeclaration>,
    pub error_codes: Vec<String>,
    pub run_limits: Vec<RunLimitDeclaration>,
    pub tasks: Vec<TaskDeclaration>,
    pub workflows: Vec<WorkflowDeclaration>,
    pub workflow_versions: Vec<WorkflowVersionDeclaration>,
    pub code_schedules: CodeSchedules,
    pub cluster_settings: ClusterSettingsDeclaration,
}

impl AppDefinitions {
    /// The segment step limit of the durable function `name` version `version`,
    /// from its checked declaration; none for a graph or an absent version.
    pub fn durable_segment_limit(&self, name: &str, version: i16) -> Option<SegmentStepLimit> {
        self.workflow_versions.iter().find_map(|declared| {
            match (
                &declared.body,
                declared.workflow_name == name && declared.version == version,
            ) {
                (WorkflowVersionBody::DurableFunction { segment_limit, .. }, true) => {
                    Some(*segment_limit)
                }
                (WorkflowVersionBody::DurableFunction { .. }, false)
                | (WorkflowVersionBody::Graph, true | false) => None,
            }
        })
    }

    /// The segment step limit of each durable function version, by workflow
    /// name and version.
    pub fn durable_segment_limits(
        &self,
    ) -> std::collections::HashMap<(String, i16), SegmentStepLimit> {
        self.workflow_versions
            .iter()
            .filter_map(|declared| match &declared.body {
                WorkflowVersionBody::DurableFunction { segment_limit, .. } => Some((
                    (declared.workflow_name.clone(), declared.version),
                    *segment_limit,
                )),
                WorkflowVersionBody::Graph => None,
            })
            .collect()
    }
}

/// How the app stores its values.
#[derive(Clone)]
pub enum AppCodec {
    /// The values are stored as the client encoded them.
    PlainValues,
    /// The values pass this codec (for example an encryption) on their way
    /// to and from the database.
    Codec(Arc<dyn ValueCodec>),
}

impl AppCodec {
    /// The codec in the form of the coordinator. Pure.
    fn as_coordinator_codec(&self) -> Option<Arc<dyn ValueCodec>> {
        match self {
            Self::PlainValues => None,
            Self::Codec(codec) => Some(Arc::clone(codec)),
        }
    }
}

/// Everything a worker process starts from.
pub struct WorkerStart {
    pub manifest: WorkerManifest,
    pub definitions: AppDefinitions,
    /// The client family of the caller: the schema step records it in a
    /// new database and refuses a database of another family.
    pub family: ClientFamily,
    pub codec: AppCodec,
    /// What the liveness watchdog does at a self-stop, after it killed the
    /// children: a production worker ends its process
    /// ([`crate::worker::runner_beats::ProcessExitSelfStopHook`]).
    pub self_stop: Arc<dyn SelfStopHook>,
    /// The client that builds the `attempt.app` operations of the bodies in
    /// the children of this worker.
    pub app: AttemptApp,
    /// The app that this worker serves: a child whose program serves another
    /// one takes no work.
    pub served_app: ServedApp,
    /// A fault that a test plants in one service loop of the worker.
    #[cfg(test)]
    pub loop_fault: LoopFault,
}

/// One step of the worker boot, in its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootStep {
    MemoryFit,
    DatabaseStart,
    ConnectionFit,
    Registration,
    BeatRuntime,
    PartitionCoverage,
    AppOutboxRelays,
    Notices,
    Children,
    Serving,
}

impl BootStep {
    /// The `step` field of the boot record.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MemoryFit => "memory_fit",
            Self::DatabaseStart => "database_start",
            Self::ConnectionFit => "connection_fit",
            Self::Registration => "registration",
            Self::BeatRuntime => "beat_runtime",
            Self::PartitionCoverage => "partition_coverage",
            Self::AppOutboxRelays => "app_outbox_relays",
            Self::Notices => "notices",
            Self::Children => "children",
            Self::Serving => "serving",
        }
    }
}

/// Why the registration of the worker failed. The transaction committed
/// nothing.
#[derive(Debug, thiserror::Error)]
pub enum RegistrationRefused {
    /// No connection of the main pool was free within its checkout wait.
    #[error("no connection for the registration: {0}")]
    Checkout(CheckoutFailure),
    /// The registration ran longer than the caller work bound of the main
    /// pool; its connection was discarded.
    #[error("the registration ran longer than its bound of {bound:?}")]
    TimeLimitPassed { bound: Duration },
    /// The registry refused the definitions, or a statement failed.
    #[error("the registration was refused: {0}")]
    Refused(RegistrationError),
}

/// Why the wake-up policy of a worker that serves workflows is refused.
#[derive(Debug, thiserror::Error)]
pub enum WakeUpPolicyRefused {
    /// The definitions declare `versions` workflow versions and the
    /// recovery settings set no wake-up crash limit.
    #[error(
        "the definitions declare {versions} workflow versions and the recovery settings set no \
         wake-up crash limit"
    )]
    CrashLimitNotSet { versions: usize },
    /// The wake-up timing of the recovery settings is refused.
    #[error("the wake-up policy is refused: {0}")]
    Policy(WakeUpPolicyError),
}

/// Why a worker did not start. Each variant names the boot step and its
/// cause. After a refusal at or past the registration, the worker row
/// stays registered with no beat: a peer's reaper declares it dead.
#[derive(Debug, thiserror::Error)]
pub enum WorkerStartRefused {
    /// The profile set fails its checks, or the start names no profile or
    /// an unknown one; [`ProfileSelectionRefused::errors`] gives each cause.
    #[error("the worker profile is refused: {0:?}")]
    Profile(ProfileSelectionRefused),
    /// The manifest's queues cannot be served.
    #[error("the queues of the manifest cannot be served: {0}")]
    ServedQueues(ServedQueuesRefused),
    /// The connection settings that the children take are refused.
    #[error("the connection settings of the children are refused: {0}")]
    ChildConnectionSettings(PostgresConfigError),
    /// The connection settings of the worker process are refused: a pool
    /// field, a pooler setting, a socket setting, a URL or a pool size.
    #[error("the connection settings of the worker are refused: {0}")]
    ConnectionSettings(ConnectInputsRefused),
    /// The recovery settings give no valid liveness timing.
    #[error("the liveness timing of the recovery settings is refused: {0}")]
    LivenessTiming(LivenessTimingError),
    /// The worker serves workflows and its wake-up policy is refused.
    #[error("{0}")]
    WakeUpPolicy(WakeUpPolicyRefused),
    /// The cluster settings of the definitions name a stored value limit
    /// outside the bounds of `perennial_cluster_settings.stored_value_limit`.
    #[error(
        "the stored value limit {bytes} of the cluster settings is outside {}..={} bytes",
        crate::broker::registries::STORED_VALUE_MIN_BYTES,
        crate::broker::registries::STORED_VALUE_MAXIMUM
    )]
    StoredValueLimit { bytes: i64 },
    /// The scheduler settings are outside the bounds of the scheduler.
    #[error("the scheduler settings are refused: {0}")]
    Scheduler(SchedulerConfigError),
    /// The database start failed: not retryable, or the retries were used.
    #[error("{0}")]
    DatabaseStart(DatabaseStartFailed),
    /// The registration failed.
    #[error("{0}")]
    Registration(RegistrationRefused),
    /// The pool of the beat writer could not be built.
    #[error("the beat pool could not be built: {0}")]
    BeatPool(PoolSettingsError),
    /// The beat writer or the watchdog thread did not start.
    #[error("the beat threads did not start: {0}")]
    BeatThreads(std::io::Error),
    /// The early partition coverage pass failed.
    #[error("the partition coverage pass failed: {0}")]
    PartitionCoverage(HistoryError),
    /// The relay of a separate app database did not start.
    #[error("{0}")]
    AppOutboxRelays(StartRelaysRefused),
    /// A separate app database of the manifest is the Perennial database itself.
    #[error(
        "separate app database {database} is the Perennial database itself (installation {installation_id})"
    )]
    SeparateAppDatabaseIsEngineDatabase {
        database: crate::core::config::app_databases::AppDatabaseName,
        installation_id: InstallationId,
    },
    /// The outbox table of a separate app database belongs to another Perennial
    /// installation: a relay of this worker would refuse and delete its calls.
    #[error("app database {database}: {detail}")]
    AppOutboxOfAnotherInstallation {
        database: crate::core::config::app_databases::AppDatabaseName,
        detail: String,
    },
    /// The listener refused the subscription of one of its channels: a
    /// doorbell of a served route, the queue pause notice, the stop notices
    /// or the relay notice.
    #[error("{0}")]
    Notices(ChannelSubscriptionRefused),
    /// The spawner thread of the children did not start.
    #[error("the child spawner did not start: {0}")]
    Spawner(SpawnerStartError),
    /// The CPUs that the profile asks for cannot be given.
    #[error("the worker could not be placed: {0}")]
    Placement(PlacementRefused),
    /// The preload process did not load the app that the children share. Only the
    /// preload mode `app` refuses the start: its children share the state of the
    /// app's modules, and children that start with `exec` do not.
    #[error("the preload process of the children did not load the app: {reason}")]
    PreloadOfTheApp { reason: String },
    /// The first generation of the children did not start.
    #[error("{0}")]
    ChildrenStart(ChildrenStartFailed),
}

/// The boot report of a worker: the installation-id check of each separate
/// app database at boot, in name order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct WorkerBootReport {
    pub(crate) app_databases: Vec<AppDatabaseInstallationCheck>,
}

/// The step during which a stop ended the boot.
#[derive(Debug)]
pub enum StoppedDuringBoot {
    /// The stop came during a connect: its connections are closed.
    DatabaseConnect,
    /// The stop came during a wait between two connects: no connection was
    /// open. `last` is the cause of the last connect.
    DatabaseStart { last: ProcessConnectError },
    /// The stop came while the first generation of the children booted.
    Children(WorkerStopped),
}

/// What the stop of a serving worker did.
#[derive(Debug)]
pub struct WorkerStopped {
    /// The begun wake-ups that no child took (the stop or the failure of
    /// the pools), released unhosted.
    pub wake_ups: UnhostedWakeUps,
    /// How the relays of the separate app databases ended.
    pub app_outbox_relays: AppOutboxRelaysEnd,
    /// How the relay of the held commands at the relay notices ended.
    pub held_command_relay: HeldCommandRelayEnd,
    /// How the router of the linger wakes ended, with the notices it routed.
    pub linger_wakes: LingerWakeEnd,
    /// The stops that the stop notice router routed, by what found each.
    pub stop_routes: StopRoutes,
    /// The stop of the pools by their drain timeout.
    pub children: ChildrenStopped,
    /// The wait for the ends in flight and the close of the end batcher.
    pub end_path: CoordinatorStopped,
    /// The stop of the handler child.
    pub handler_child: HandlerChildEnd,
    /// The stop of the spawner thread.
    pub spawner: SpawnerStopReport,
    /// The close of the core pools.
    pub pools: CloseOutcome,
    /// The write of the own stop of the worker, after its beats ended and
    /// before its pools closed.
    pub own_stop: OwnStopWrite,
}

/// How a worker run ended.
#[derive(Debug)]
pub enum WorkerRunEnd {
    /// The stop came before the worker served.
    StoppedDuringBoot(StoppedDuringBoot),
    /// The worker served, then stopped.
    Stopped(WorkerStopped),
    /// A service of the worker died ([`ServiceLoop`]): a loop ended or
    /// panicked while the worker served, or a task that settles an end
    /// panicked. The worker stopped gracefully, as for any stop, and `death`
    /// names the first service that died and why. The process supervisor
    /// restarts the process; the error form is
    /// [`ServiceLoopDeath::into_error`].
    ServiceLoopDied {
        death: ServiceLoopDeath,
        stopped: WorkerStopped,
    },
    /// The children could not serve on while the worker served: no
    /// replacement child can start, or the first child of a kind that was
    /// down at the start is over its memory limit. The worker stopped
    /// gracefully, as for any stop, and `failure` states the cause. The
    /// answer of `serve` is the refusal that the same cause has at a start.
    ChildrenFailed {
        failure: ChildrenServeFailed,
        stopped: WorkerStopped,
    },
    /// A beat read a schema chain that serves only builds newer than this
    /// one: the claim gate closed, the watchdog killed the held children, and
    /// the worker stopped with no drain. `stop` states the versions. The
    /// answer of `serve` is the schema refusal.
    SchemaStopped {
        stop: SchemaStop,
        stopped: WorkerStopped,
    },
}

/// Boots the worker of `start`, serves until `stop` is cancelled (or an
/// operator asks the drain of the worker), and stops it gracefully. This
/// is the entry of a worker process: the client bridges and the CLI call it
/// with the definitions of the app and the manifest of the process.
///
/// Inputs: the manifest of the process, the app's definitions, the client
/// family, the value codec, the self-stop hook ([`WorkerStart`]), and the
/// stop token, which the caller owns and cancels to stop the worker.
///
/// Outcomes:
/// - `Ok(`[`WorkerRunEnd::Stopped`]`)`: the worker served, then stopped
///   gracefully; the report names how each part stopped.
/// - `Ok(`[`WorkerRunEnd::StoppedDuringBoot`]`)`: the stop came before the
///   worker served.
/// - `Ok(`[`WorkerRunEnd::ServiceLoopDied`]`)`: a service loop ended or
///   panicked while the worker served, or a task that settles an end
///   panicked; the worker stopped gracefully, and the end names the first
///   service that died.
/// - `Ok(`[`WorkerRunEnd::ChildrenFailed`]`)`: the children could not serve
///   on: no replacement child can start, or a late kind of child is over its
///   memory limit. The worker stopped gracefully; the end names the cause.
/// - `Ok(`[`WorkerRunEnd::SchemaStopped`]`)`: a beat read a schema chain
///   whose highest `min_compatible_version` is above the schema version of
///   this build. The worker stopped fail-closed at once (it never drains):
///   the claim gate closed, the held children were killed, and the loops
///   ended. The self-stop hook did not run.
/// - `Err(`[`WorkerStartRefused`]`)`: the first refusal of a boot step.
///   What the boot opened is closed. After a refusal at or past the
///   registration, the worker row stays registered with no beat, and a
///   peer's reaper declares it dead.
///
/// Side effects: it connects to the Perennial database (and to each declared
/// separate app database), may install the schema, registers the worker,
/// its definitions and its served queues, writes the beats of the worker
/// row, spawns and replaces child processes, claims and runs task attempts
/// and wake-ups, writes their ends, runs the recovery passes, takes over
/// the registry rows of dead registrants, relays the held commands and the
/// app outboxes, and runs the scheduler when the manifest asks for it.
///
/// It does not end the process: only the self-stop hook of `start` runs at
/// a liveness self-stop. It installs no signal handler. It runs on the
/// caller's tokio runtime and starts its own threads for the beat writer,
/// the liveness watchdog and the child spawner.
pub async fn run_worker(
    start: WorkerStart,
    stop: CancellationToken,
) -> Result<WorkerRunEnd, WorkerStartRefused> {
    run_worker_with(start, &StartRetrySchedule::WORKER_START, stop).await
}

/// [`run_worker`] with the retry rule `schedule` of the database start.
///
/// Errors: as [`run_worker`].
async fn run_worker_with(
    start: WorkerStart,
    schedule: &StartRetrySchedule,
    stop: CancellationToken,
) -> Result<WorkerRunEnd, WorkerStartRefused> {
    crate::refusal::install_defect_panic_hook();
    #[cfg(test)]
    let fault = start.loop_fault;
    #[cfg(not(test))]
    let fault = supervision::LoopFault::default();
    // The endpoint answers the probes from the start of the boot to the end of
    // the drain: a start can take minutes, when the database is away.
    let endpoint = WorkerEndpoint::of_setting(&start.manifest.metrics_endpoint);
    let endpoint_thread = endpoint.start();
    let end = boot_and_serve(start, schedule, &stop, fault, &endpoint).await;
    endpoint_thread.stop().await;
    end
}

/// Boots the worker of `start` and serves it until its stop.
///
/// Errors: as [`run_worker`].
async fn boot_and_serve(
    start: WorkerStart,
    schedule: &StartRetrySchedule,
    stop: &CancellationToken,
    fault: supervision::LoopFault,
    endpoint: &WorkerEndpoint,
) -> Result<WorkerRunEnd, WorkerStartRefused> {
    let booted = match Box::pin(boot::boot_worker(start, schedule, stop, endpoint)).await? {
        boot::Booted::Serving(booted) => booted,
        boot::Booted::StoppedDuringBoot(stopped) => {
            return Ok(WorkerRunEnd::StoppedDuringBoot(*stopped));
        }
    };
    log_boot_step(BootStep::Serving);
    Ok(Box::pin(serve::serve_until_stopped(*booted, stop, fault)).await)
}

/// Logs that the boot reached `step`.
fn log_boot_step(step: BootStep) {
    tracing::info!(target: WORKER_BOOT, step = step.as_str(), "worker boot: {}", step.as_str());
}

/// Logs the boot report: one record for each separate app database whose
/// installation id the boot checked, with its named outcome.
pub(crate) fn log_boot_report(report: &WorkerBootReport) {
    for check in &report.app_databases {
        let outcome = check.outcome.as_str();
        match &check.outcome {
            crate::broker::outbox::AppDatabaseInstallationOutcome::Unreachable { cause } => {
                tracing::warn!(
                    target: WORKER_BOOT,
                    database = %check.database,
                    outcome,
                    cause = %cause,
                    "worker boot: app database installation-id check: {outcome}"
                );
            }
            crate::broker::outbox::AppDatabaseInstallationOutcome::Distinct
            | crate::broker::outbox::AppDatabaseInstallationOutcome::NotRecorded
            | crate::broker::outbox::AppDatabaseInstallationOutcome::OutboxOfAnotherInstallation {
                ..
            }
            | crate::broker::outbox::AppDatabaseInstallationOutcome::Same { .. } => {
                tracing::info!(
                    target: WORKER_BOOT,
                    database = %check.database,
                    outcome,
                    "worker boot: app database installation-id check: {outcome}"
                );
            }
        }
    }
}
