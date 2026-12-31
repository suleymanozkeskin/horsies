//! The boot steps of the worker builder, in their order (the module root
//! names them). Each step is one function; [`boot_worker`] runs them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::ffi::OsString;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::claimed::QueueNames;
use super::handler_child_boot::{
    HandlerChildParts, HandlerChildStart, NoticePipeline, NoticeStart,
};
use super::notices::{
    served_permit_demands, served_route_demands, served_wake_up_route_ids,
    subscribe_worker_notices, ServingNotices, WorkerNotices,
};
use super::registry_refresh::RegistryRefresh;
use super::services::{
    check_app_database_installations, start_app_outbox_relays, RelayStart, RouterStart,
    SchedulerPlan, SchedulerRun, StopNoticeRouter,
};
use super::started_configuration::started_configuration_of;
use super::stop_grace::log_stop_grace;
use super::worker_telemetry::{telemetry_parts_of, HandlerChildNeed, WorkerTelemetryParts};
use super::workflows::{
    wake_up_claim_setup_of, wake_up_policy_of, WakeUpClaimSetup, WakeUpSetupInputs,
};
use super::{
    log_boot_step, BootStep, RegistrationRefused, StoppedDuringBoot, WorkerStart,
    WorkerStartRefused,
};
use crate::worker::backoff::{start_database, DatabaseStart, StartRetrySchedule};
use crate::worker::cancel_router::{
    BeatBell, HeldOccupants, HeldOccupantsAfterBeat, LiveDispatches, LiveWakeUps,
};
use crate::worker::children::{
    child_layout, child_spawn_path, claim_budget, claim_plan_of, finalize_queue_bound,
    pending_task_limit, plan_placement, ChildLaunch, ChildSpawnPath, PoolFacts, PreloadProgram,
    WorkerChildren,
};
use crate::worker::claim_pass::RegisteredTaskBodies;
use crate::worker::config::ServedQueues;
use crate::worker::connection_fit::WorkerWorkloadKind;
use crate::worker::death_notice::BeatAtDeathNotice;
use crate::worker::executor::placement::WorkerThreads;
use crate::worker::executor::protocol::{
    ChildConnection, ChildDatabaseInit, ChildLogLevel, ChildProgram, DatabaseUrl, NoticeForwarding,
    PythonProgram, StartHookLimit, StartHookMicros, StoredValueLimitBytes,
};
use crate::worker::executor::slots::{
    ChildrenStart, OutcomeWriter, SeatLeaseBound, WaitWithoutChild,
};
use crate::worker::executor::supervisor::notice_route::NoticeRoute;
use crate::worker::executor::supervisor::{AttemptRoute, WorkerAttemptCalls};
use crate::worker::executor::supervisor::{
    PreloadMode, PreloadStart, Spawner, SpawnerHandle, SpawnerStopReport,
};
use crate::worker::held_ends::{HeldEnds, HeldEndsCapacity};
use crate::worker::liveness::LivenessState;
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker::profile_fit::{
    log_connection_fit_at_boot, log_isolated_retries_at_boot, log_memory_fit_at_boot,
};
use crate::worker::reconnect_flush::JitterFraction;
use crate::worker::reconnect_flush::LockRegains;
use crate::worker::recovery::ReaperPassOptions;
use crate::worker::relay::AppOutboxRelays;
use crate::worker::runner_beats::{
    worker_beat_pool_beside, worker_session_beat_pool, SelfStopHook, WorkerBeatRuntime,
    WorkerBeatRuntimeConfig,
};
use crate::worker::scheduler::service::SchedulerConfig;
use crate::worker::server_settings_at_start::{
    log_server_settings_at_start, log_unverified_servers_at_start,
};
use crate::worker::worker::lost_ends::LostEndRule;
use crate::worker::worker::{WorkerCoordinator, WorkerCoordinatorConfig};
use perennial_core_db::db::{CheckoutClass, ConnectionEnvironment, CorePool, LoopWork};
use perennial_core_durable::durable::wake_up::WakeUpPolicy;
use perennial_core_model::catalog::engine_written_error_codes;
use perennial_core_model::check_words::inputs::WakeUpTimeLimit;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::config::app_databases::AppDatabases;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::config::recovery::RecoveryConfig;
use perennial_core_model::core::config::worker_profile::SelectedProfile;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::TaskKind;
use perennial_core_model::core::fault_seam::FaultSeam;
use perennial_core_model::core::served_app::ServedApp;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_liveness::{recovery_turn_interval, WorkerLivenessTiming};
use perennial_core_model::core::PostgresConfig;
use perennial_core_model::process_exit::ProcessExit;
use perennial_core_model::worker_manifest::{
    ChildCommandManifest, ChildProgram as ManifestChildProgram, ChildStartHookManifest, ClaimLease,
    EventHandlers, PreloadLaunch, SchedulerChoice, WorkerLogLevel, WorkerManifest,
};
use perennial_core_operations::client_calls::attempt::AttemptApp;
use perennial_core_operations::client_calls::connect_stage::value_codec_of;
use perennial_core_store::broker::claim_plan::ClaimPlan;
use perennial_core_store::broker::claims::ClaimRouteInput;
use perennial_core_store::broker::connect::{ConnectingProcess, ProcessConnection};
use perennial_core_store::broker::connect_inputs::ConnectInputs;
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ConnectedScope;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::outbox::{
    AppDatabaseInstallationCheck, AppDatabaseInstallationOutcome,
};
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage_at_boot;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::pools::PoolSettingsError;
use perennial_core_store::broker::process_listener::ProcessListener;
use perennial_core_store::broker::registries::{
    register_worker_with_codec, RegisteredIds, RegisteredWorker, RegistrationError,
    RegistrationRequest, StartedConfiguration, WorkerIdentity, WorkerRegistration,
};
use perennial_core_store::broker::terminalization::EndBatchOptions;
use perennial_core_store::broker::worker_state::HandlerChildSnapshotState;
use perennial_core_store::broker::PoolProfile;
use perennial_core_store::history::commands::CoverageOptions;

/// The process name of a worker in `perennial_workers`.
pub(super) const WORKER_PROCESS_NAME: &str = "perennial-worker";

/// The longest the stop of the spawner waits for the exits of its
/// children, after their pools stopped.
pub(super) const SPAWNER_STOP_BOUND: Duration = Duration::from_secs(10);

/// The end batch flushers of a worker: the 64-row batches that run at once.
const END_BATCH_FLUSHERS: NonZeroUsize = match NonZeroUsize::new(4) {
    Some(flushers) => flushers,
    None => panic!("4 is not zero"),
};

/// The plan of a manifest: every value that the boot reads from it, read
/// once, before any I/O.
pub(super) struct BootPlan {
    pub(super) selected: SelectedProfile,
    pub served: ServedQueues,
    /// The broker config of the worker process.
    pub(super) process_config: PostgresConfig,
    /// The settings of the worker process, parsed once for the pools of a
    /// worker parent.
    pub connect: ConnectInputs,
    pub launch: ChildLaunch,
    pub(super) timing: WorkerLivenessTiming,
    pub recovery: RecoveryConfig,
    pub payload: PayloadPolicy,
    pub prefetch_buffer: u32,
    pub claim_lease: Duration,
    /// The oldest claimed, not begun attempt whose lease the worker renews.
    pub max_claim_renew_age: Duration,
    pub workload: WorkerWorkloadKind,
    /// The wake-up policy: none for a worker of no workflow version.
    pub wake_up_policy: Option<WakeUpPolicy>,
    pub scheduler: SchedulerPlan,
    pub app_databases: AppDatabases,
    /// The stored value limit of the cluster settings, which every init
    /// frame carries.
    pub stored_value_limit: StoredValueLimitBytes,
}

/// The plan of `manifest` for a worker of `definitions`. Pure.
///
/// Errors: [`WorkerStartRefused::Profile`],
/// [`WorkerStartRefused::ServedQueues`],
/// [`WorkerStartRefused::ChildConnectionSettings`],
/// [`WorkerStartRefused::ConnectionSettings`],
/// [`WorkerStartRefused::LivenessTiming`],
/// [`WorkerStartRefused::WakeUpPolicy`],
/// [`WorkerStartRefused::StoredValueLimit`].
pub(super) fn plan_of(
    manifest: &WorkerManifest,
    definitions: &AppDefinitions,
    served_app: &ServedApp,
) -> Result<BootPlan, WorkerStartRefused> {
    let selected = manifest
        .selected_profile()
        .map_err(WorkerStartRefused::Profile)?;
    let served = ServedQueues::of_manifest(&manifest.claim.queues)
        .map_err(WorkerStartRefused::ServedQueues)?;
    let connection = ChildConnection::of_config(&manifest.app_broker_config(&selected))
        .map_err(WorkerStartRefused::ChildConnectionSettings)?;
    let process_config = manifest.worker_process_config(&selected);
    let connect = ConnectInputs::parse_config(process_config.clone(), PoolProfile::Worker)
        .map_err(WorkerStartRefused::ConnectionSettings)?;
    let recovery = manifest.recovery.to_config();
    let timing = WorkerLivenessTiming::from_recovery_config(&recovery)
        .map_err(WorkerStartRefused::LivenessTiming)?;
    let wake_up_policy =
        wake_up_policy_of(&recovery, definitions).map_err(WorkerStartRefused::WakeUpPolicy)?;
    let bytes = definitions.cluster_settings.stored_value_limit.bytes();
    let Ok(Some(stored_value_limit)) = u64::try_from(bytes).map(StoredValueLimitBytes::new) else {
        return Err(WorkerStartRefused::StoredValueLimit { bytes });
    };
    Ok(BootPlan {
        stored_value_limit,
        wake_up_policy,
        scheduler: scheduler_plan_of(manifest.scheduler),
        app_databases: manifest.app_databases.app_databases(),
        process_config,
        connect,
        launch: launch_of(manifest, connection, served_app),
        claim_lease: claim_lease_of(manifest.claim.claim_lease, &recovery),
        max_claim_renew_age: Duration::from_micros(
            manifest.claim.max_claim_renew_age_micros.0.get(),
        ),
        prefetch_buffer: manifest.claim.prefetch_buffer.0.get(),
        payload: manifest.payload.to_config(),
        workload: workload_of(definitions),
        selected,
        served,
        timing,
        recovery,
    })
}

/// The scheduler of the manifest's choice: its check interval, the other
/// settings of the service its own. Pure.
fn scheduler_plan_of(choice: SchedulerChoice) -> SchedulerPlan {
    match choice {
        SchedulerChoice::NoScheduler => SchedulerPlan::NoScheduler,
        SchedulerChoice::RunScheduler {
            check_interval_seconds,
        } => SchedulerPlan::RunScheduler(SchedulerConfig {
            check_interval_seconds: check_interval_seconds.0.get(),
            ..SchedulerConfig::default()
        }),
    }
}

/// What the children serve: workflows when the definitions hold a
/// workflow version. Pure.
fn workload_of(definitions: &AppDefinitions) -> WorkerWorkloadKind {
    match definitions.workflow_versions.is_empty() {
        true => WorkerWorkloadKind::TasksOnly,
        false => WorkerWorkloadKind::WithWorkflows,
    }
}

/// The claim lease of the manifest: the app's lease, or the worker's
/// recovery lease. Pure.
fn claim_lease_of(lease: ClaimLease, recovery: &RecoveryConfig) -> Duration {
    match lease {
        ClaimLease::WorkerDefault => Duration::from_micros(recovery.claim_lease_micros),
        ClaimLease::Microseconds { micros } => Duration::from_micros(micros.0.get()),
    }
}

/// A command of the manifest as the spawner's command. Pure.
fn command_of(command: &ChildCommandManifest) -> ChildCommand {
    ChildCommand {
        program: PathBuf::from(&command.program),
        args: command.args.iter().map(OsString::from).collect(),
    }
}

/// The child log level of a manifest level. Pure.
const fn child_log_level(level: WorkerLogLevel) -> ChildLogLevel {
    match level {
        WorkerLogLevel::Debug => ChildLogLevel::Debug,
        WorkerLogLevel::Info => ChildLogLevel::Info,
        WorkerLogLevel::Warning => ChildLogLevel::Warning,
        WorkerLogLevel::Error => ChildLogLevel::Error,
        WorkerLogLevel::Critical => ChildLogLevel::Critical,
    }
}

/// What every child of `manifest` runs, with the connection settings
/// `connection`, for the worker of `served_app`. Pure.
fn launch_of(
    manifest: &WorkerManifest,
    connection: ChildConnection,
    served_app: &ServedApp,
) -> ChildLaunch {
    let launch = &manifest.child_launch;
    ChildLaunch {
        command: command_of(&launch.command),
        preload: match &launch.preload {
            PreloadLaunch::Command { command } => PreloadProgram::Command(command_of(command)),
            PreloadLaunch::NoPreloadProgram => PreloadProgram::NoPreloadProgram,
        },
        program: match &launch.program {
            ManifestChildProgram::Python {
                app_locator,
                imports,
                sys_path_roots,
                parent_sys_path,
                parent_argv,
            } => ChildProgram::Python(PythonProgram {
                app_locator: app_locator.clone(),
                imports: imports.clone(),
                sys_path_roots: sys_path_roots.clone(),
                parent_sys_path: parent_sys_path.clone(),
                parent_argv: parent_argv.clone(),
            }),
            ManifestChildProgram::Host => ChildProgram::Host,
        },
        log_level: child_log_level(launch.log_level),
        start_hook: start_hook_of(launch.start_hook),
        database: ChildDatabaseInit {
            database_url: DatabaseUrl::new(manifest.database.database_url.expose().to_owned()),
            connection,
        },
        notice_forwarding: match &manifest.handlers {
            EventHandlers::Handlers { .. } => NoticeForwarding::Forwarded,
            EventHandlers::NoHandlers => NoticeForwarding::NotForwarded,
        },
        ended_spans: manifest.worker_ended_spans.clone(),
        served_app: served_app.clone(),
    }
}

/// The start hook of the children of a manifest, in the init frame's type:
/// both hold every time limit from 1 ms up. Pure.
fn start_hook_of(hook: ChildStartHookManifest) -> StartHookLimit {
    match hook {
        ChildStartHookManifest::StartHook {
            max_duration_micros,
        } => match StartHookMicros::new(max_duration_micros.non_zero().get()) {
            Some(limit) => StartHookLimit::Within(limit),
            None => panic!(
                "the manifest's start hook limit {} microseconds is outside the frame's bounds",
                max_duration_micros.non_zero()
            ),
        },
        ChildStartHookManifest::NoStartHook => StartHookLimit::NoStartHook,
    }
}

/// The registration of a worker of `plan`, with `definitions` and the
/// served queues of the plan. Pure but for the process facts it reads (pid,
/// host name).
///
/// # Panics
///
/// When the process id is above `i32::MAX`: a process id is a `pid_t`.
pub(super) fn registration_of(
    definitions: &AppDefinitions,
    plan: &BootPlan,
) -> RegistrationRequest {
    let pid = match i32::try_from(std::process::id()) {
        Ok(pid) => pid,
        Err(refused) => panic!("the process id is above the pid_t range: {refused}"),
    };
    RegistrationRequest {
        worker: WorkerIdentity {
            pid,
            hostname: gethostname::gethostname().to_string_lossy().into_owned(),
            process_name: WORKER_PROCESS_NAME.to_owned(),
            capabilities: capabilities_of(&plan.selected),
            death_span: plan.timing.death_span(),
            settle_span: plan.timing.settle_span(),
            claim_lease: plan.claim_lease,
            configuration: StartedConfiguration::OfProfile(Box::new(started_configuration_of(
                plan,
            ))),
        },
        prefetch_buffer: plan.prefetch_buffer,
        retention_classes: definitions.retention_classes.clone(),
        error_codes: error_codes_of(definitions),
        queues: plan.served.declarations(),
        run_limits: definitions.run_limits.clone(),
        tasks: definitions.tasks.clone(),
        workflows: definitions.workflows.clone(),
        workflow_versions: definitions.workflow_versions.clone(),
        code_schedules: definitions.code_schedules.clone(),
        cluster_settings: definitions.cluster_settings.clone(),
    }
}

/// The error codes of a worker's registration: the codes that the app
/// declares, then each code that the engine writes and the app does not
/// declare ([`engine_written_error_codes`]), so no app declares a code that
/// only the engine writes. Pure.
fn error_codes_of(definitions: &AppDefinitions) -> Vec<String> {
    let mut codes = definitions.error_codes.clone();
    for code in engine_written_error_codes() {
        if !codes.iter().any(|declared| declared == code) {
            codes.push(code.to_owned());
        }
    }
    codes
}

/// The capabilities of a worker of `selected`: the stored code of each
/// execution mode of its child processes, one byte each, in the order
/// isolated, shared async, shared thread. Its task names and workflow
/// versions are registered in their own rows. The isolated child that a worker
/// with shared children only starts on demand is no capability: the reads of the
/// coverage report the work that waits for it. Pure.
pub(super) fn capabilities_of(selected: &SelectedProfile) -> Vec<u8> {
    let layout = child_layout(&selected.profile);
    [
        (layout.isolated, ExecutionMode::Isolated),
        (layout.shared_async, ExecutionMode::SharedAsync),
        (layout.shared_thread, ExecutionMode::SharedThread),
    ]
    .into_iter()
    .filter(|(children, _)| *children > 0)
    .map(|(_, mode)| u8::try_from(mode.to_db_code()).unwrap_or(u8::MAX))
    .collect()
}

/// Registers the worker with `request` on a connection of `session_work`, the
/// pool whose connections keep their session, in one transaction, within the
/// caller work bound of the pool. The registration prepares its statements by
/// name, and behind PgBouncer in transaction mode a name of another process can
/// be on the same server connection.
///
/// Errors: [`RegistrationRefused`]; nothing was committed.
pub(super) async fn register(
    session_work: &CorePool,
    request: &RegistrationRequest,
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
) -> Result<RegisteredWorker, RegistrationRefused> {
    let bound = session_work.caller_work_bound();
    let mut connection = session_work
        .checkout(CheckoutClass::Batch)
        .await
        .map_err(RegistrationRefused::Checkout)?;
    match tokio::time::timeout(
        bound,
        register_worker_with_codec(connection.session_client_mut(), request, codec),
    )
    .await
    {
        Ok(Ok(registered)) => Ok(registered),
        Ok(Err(error)) => {
            if let RegistrationError::Statement(failure) = &error {
                connection.note_failure_of_driver_work(failure);
            }
            Err(RegistrationRefused::Refused(error))
        }
        Err(_elapsed) => {
            // The cut may leave the transaction open on the connection.
            connection.discard();
            Err(RegistrationRefused::TimeLimitPassed { bound })
        }
    }
}

/// How [`register_until_it_stays`] ended, when no registration was refused.
#[derive(Debug)]
pub(super) enum RegistrationEnd {
    Registered(Box<RegisteredWorker>),
    /// `stop` came during a wait. `last` is the cause of the last registration.
    StoppedDuringWait {
        last: RegistrationRefused,
    },
}

/// Registers the worker ([`register`]), and again by `schedule` while the server rolls the
/// registration back for another transaction: a deadlock (`40P01`) or a serialization
/// failure (`40001`). `stop` ends a wait between two registrations.
///
/// A repeat is safe: a registration is one transaction, and the server said that nothing of
/// it stays, so no row of the worker is there twice. The lost number of its sequence is of
/// no process. Every other refusal ends the start at once, also a lost reply: that
/// registration may have committed.
///
/// Errors: [`RegistrationRefused`] of the last registration.
pub(super) async fn register_until_it_stays(
    session_work: &CorePool,
    request: &RegistrationRequest,
    codec: Option<&dyn perennial_core_model::core::value_codec::ValueCodec>,
    schedule: &StartRetrySchedule,
    stop: &CancellationToken,
) -> Result<RegistrationEnd, RegistrationRefused> {
    let mut attempts = NonZeroU64::MIN;
    loop {
        let refused = match register(session_work, request, codec).await {
            Ok(registered) => return Ok(RegistrationEnd::Registered(Box::new(registered))),
            Err(refused) => refused,
        };
        if !refused.server_rolled_it_back() {
            return Err(refused);
        }
        let Some(wait) = schedule.wait_before(attempts, JitterFraction::random()) else {
            return Err(refused);
        };
        tracing::warn!(
            attempt = attempts.get(),
            wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
            "the server rolled the registration of the worker back ({refused}); the worker \
             registers again in {wait:?}"
        );
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = stop.cancelled() => {
                return Ok(RegistrationEnd::StoppedDuringWait { last: refused });
            }
        }
        attempts = attempts.saturating_add(1);
    }
}

/// The claim routes of a worker: each attempt route of the registration
/// whose mode the children of the plan serve, with the priority of its
/// queue; the `ISOLATED` route of each queue, by id and by name; the bodies
/// of the queued tasks of the definitions; the names of the queues; the
/// wake-up claims; the budgets of the children. Pure.
pub(super) struct ClaimSetup {
    pub routes: Vec<ClaimRouteInput>,
    pub isolated_routes: HashMap<i16, i32>,
    pub(super) isolated_routes_by_name: HashMap<String, i32>,
    pub bodies: RegisteredTaskBodies,
    pub queue_names: QueueNames,
    pub wake_up: WakeUpClaimSetup,
    pub plan: ClaimPlan,
}

/// The claim setup of `ids` for a worker of `plan` with `definitions`.
/// Pure.
pub(super) fn claim_setup_of(
    ids: &RegisteredIds,
    plan: &BootPlan,
    definitions: &AppDefinitions,
) -> ClaimSetup {
    let claim_plan = claim_plan_of(&plan.selected.profile);
    let served_classes = claim_plan.served_classes();
    let priorities: HashMap<String, i16> = plan
        .served
        .declarations()
        .into_iter()
        .map(|queue| (queue.name, queue.priority))
        .collect();
    let queue_names = QueueNames::of_registered(&ids.queues);
    let wake_up = wake_up_claim_setup_of(
        ids,
        &WakeUpSetupInputs {
            plan: claim_plan,
            queue_names: &queue_names,
            priorities: &priorities,
            definitions,
        },
    );
    let mut setup = ClaimSetup {
        routes: Vec::new(),
        isolated_routes: HashMap::new(),
        isolated_routes_by_name: HashMap::new(),
        bodies: bodies_of(ids, definitions),
        queue_names: queue_names.clone(),
        wake_up,
        plan: claim_plan,
    };
    for (&(queue_id, mode), &route_id) in &ids.attempt_routes {
        let Some(name) = queue_names.get(queue_id) else {
            continue;
        };
        if mode == ExecutionMode::Isolated {
            let _first = setup.isolated_routes.insert(queue_id, route_id);
            let _first = setup
                .isolated_routes_by_name
                .insert(name.to_owned(), route_id);
        }
        if let (true, Some(&queue_priority)) =
            (served_classes.contains(&mode), priorities.get(name))
        {
            setup.routes.push(ClaimRouteInput {
                route_id,
                queue_id,
                queue_priority,
                execution_mode: mode,
            });
        }
    }
    setup.routes.sort_by_key(|route| route.route_id);
    setup
}

/// The registered bodies: each queued task of the definitions with its
/// declared mode. Pure.
fn bodies_of(ids: &RegisteredIds, definitions: &AppDefinitions) -> RegisteredTaskBodies {
    RegisteredTaskBodies::from_ids(definitions.tasks.iter().filter_map(|task| {
        match (
            task.kind(),
            task.execution_mode(),
            ids.task_names.get(&task.name),
        ) {
            (TaskKind::Queued, Some(mode), Some(&task_name_id)) => Some((task_name_id, mode)),
            (TaskKind::Queued | TaskKind::DatabaseStep, _, _) => None,
        }
    }))
}

/// The beat runtime of a booting worker and what it shares with the rest
/// of the worker: the liveness state (its gate closes the claim gate), the
/// held dispatches of the children (the lease frames and the kills of a
/// self-stop), the bell of the stop poll after each beat, and the regains of
/// the end path.
pub(super) struct StartedBeats {
    pub runtime: WorkerBeatRuntime,
    pub pool: Arc<CorePool>,
    /// The session path pool of a split main and session URL.
    pub session_pool: Option<Arc<CorePool>>,
    pub liveness: LivenessState,
    pub(super) live: LiveDispatches,
    /// The wake-ups that the children hold (their lease frames and the
    /// kills of a self-stop).
    pub wake_ups: LiveWakeUps,
    pub(super) beat_bell: BeatBell,
    pub regains: LockRegains,
}

impl StartedBeats {
    /// The beat writer and the watchdog of the worker `registration`, on a beat
    /// pool of its own beside `main`, the main pool of the worker; `self_stop` ends the worker at a self-stop.
    ///
    /// Errors: [`WorkerStartRefused::BeatPool`],
    /// [`WorkerStartRefused::BeatThreads`].
    fn start(
        plan: &BootPlan,
        main: &CorePool,
        registration: WorkerRegistration,
        self_stop: &Arc<dyn SelfStopHook>,
        log: StatementLog,
    ) -> Result<StartedBeats, WorkerStartRefused> {
        let environment = ConnectionEnvironment::capture()
            .map_err(|cause| WorkerStartRefused::BeatPool(PoolSettingsError::Environment(cause)))?;
        let pool = Arc::new(
            worker_beat_pool_beside(main, &plan.process_config, &environment)
                .map_err(WorkerStartRefused::BeatPool)?,
        );
        let session_pool = match plan.process_config.effective_session_database_url()
            == plan.process_config.database_url
        {
            true => None,
            false => Some(Arc::new(
                worker_session_beat_pool(&plan.process_config, &environment)
                    .map_err(WorkerStartRefused::BeatPool)?,
            )),
        };
        let liveness = LivenessState::new(CancellationToken::new());
        let held = HeldOccupants::default();
        held.give_lease(Some(plan.timing.self_stop_after));
        let beat_bell = BeatBell::new();
        let regains = LockRegains::new();
        let config = WorkerBeatRuntimeConfig {
            lease_sink: Arc::new(HeldOccupantsAfterBeat::new(held.clone(), beat_bell.clone())),
            child_kill_hook: Arc::new(held.clone()),
            self_stop_hook: Arc::clone(self_stop),
            regains: regains.clone(),
            ..WorkerBeatRuntimeConfig::production(
                registration,
                plan.timing,
                log,
                ProcessExit::Standard,
            )
        };
        let runtime = WorkerBeatRuntime::start_with_session_path(
            Arc::clone(&pool),
            session_pool.clone(),
            liveness.clone(),
            config,
        )
        .map_err(WorkerStartRefused::BeatThreads)?;
        Ok(StartedBeats {
            runtime,
            pool,
            session_pool,
            liveness,
            live: held.attempts,
            wake_ups: held.wake_ups,
            beat_bell,
            regains,
        })
    }

    /// Stops the beat threads, then closes the beat pools.
    pub fn stop(self) {
        self.runtime.stop();
        self.pool.close();
        if let Some(session_pool) = self.session_pool {
            session_pool.close();
        }
    }
}

/// The held ends of a worker of `plan` on `beats`: the claim gate closes
/// at its claim budget; each end is held at most `T_self` with no answer of the
/// database about it.
fn held_ends_of(
    plan: &BootPlan,
    beats: &StartedBeats,
    telemetry: crate::worker::telemetry::WorkerTelemetry,
) -> HeldEnds {
    HeldEnds::new(
        HeldEndsCapacity::of_claim_budget(claim_budget(
            &plan.selected.profile,
            plan.prefetch_buffer,
        )),
        plan.timing.self_stop_after,
        beats.liveness.gate(),
        beats.regains.clone(),
        telemetry,
    )
}

/// What the boot steps after the database start read.
struct BootContext<'a> {
    start: &'a WorkerStart,
    plan: &'a BootPlan,
    pools: &'a Arc<OpenPools>,
    /// The listener of the process, for the subscriptions of the worker.
    listener: &'a ProcessListener,
    log: StatementLog,
    /// The telemetry of the worker.
    telemetry: WorkerTelemetryParts,
    /// `perennial_workers.booted_at` of the registration of this process.
    booted_at: chrono::DateTime<chrono::Utc>,
}

/// The coordinator of a worker registered as `ids`, with the claim setup
/// `setup`, the held ends `held_ends`, the relays `relays` and the registry
/// of the wake-ups that its children hold `live_wake_ups`, on the pools of
/// `context`.
fn coordinator_of(
    context: &BootContext<'_>,
    ids: &RegisteredIds,
    setup: &ClaimSetup,
    held_ends: HeldEnds,
    relays: AppOutboxRelays,
    live_wake_ups: LiveWakeUps,
) -> WorkerCoordinator {
    let plan = context.plan;
    let profile = &plan.selected.profile;
    WorkerCoordinator::new(
        context.pools.pools().main_shared(),
        context.pools.pools().session_work_shared(),
        context.log,
        context.start.codec.as_coordinator_codec(),
        Arc::clone(context.pools),
        relays,
        WorkerCoordinatorConfig {
            worker_id: ids.worker_id,
            routes: setup.routes.clone(),
            isolated_routes: setup.isolated_routes.clone(),
            registered_bodies: setup.bodies.clone(),
            wake_up_routes: setup.wake_up.routes.clone(),
            registered_workflow_versions: setup.wake_up.versions.clone(),
            segment_limits: setup.wake_up.segment_limits.clone(),
            wake_up_policy: plan.wake_up_policy,
            claim_limit: claim_budget(profile, plan.prefetch_buffer),
            claim_lease: plan.claim_lease,
            max_claim_renew_age: plan.max_claim_renew_age,
            end_batch_flushers: END_BATCH_FLUSHERS,
            end_batch_queue_capacity: finalize_queue_bound(profile, plan.prefetch_buffer).get(),
            end_batch_options: end_batch_options_of(plan),
            held_ends,
            owner_death_span: plan.timing.death_span(),
            reaper_options: ReaperPassOptions::of_a_served_worker(),
            live_wake_ups,
        },
    )
}

/// The options of the attempt-end writes of the worker: the stored value
/// limit that its definitions declare. Pure.
pub(super) fn end_batch_options_of(plan: &BootPlan) -> EndBatchOptions {
    EndBatchOptions::of_declared_limit(plan.stored_value_limit.get())
}

/// When the recovery loop of a worker does its work.
#[derive(Clone, Copy)]
pub(super) struct RecoverySchedule {
    /// The wait between two recovery turns.
    pub(super) turn_every: Duration,
    /// When the worker looks for its lost ends.
    pub(super) lost_ends: LostEndRule,
}

/// The serving parts of a booted worker: the coordinator (with the relays
/// of the separate app databases), the outcome writer of the slots (on the
/// coordinator's end batcher), the pools of the children and their spawner,
/// the held ends, the queue names, the budgets of the children, the begun
/// wake-ups that wait for a seat, the scheduler, the stop notice router and
/// the subscriptions of the serve loops.
pub(crate) struct ServingParts {
    pub coordinator: Arc<WorkerCoordinator>,
    pub writer: OutcomeWriter,
    pub children: WorkerChildren,
    pub(super) spawner: Spawner,
    pub held_ends: HeldEnds,
    /// The telemetry of the worker: its points and its metrics endpoint.
    pub telemetry: WorkerTelemetryParts,
    pub queue_names: QueueNames,
    pub claim_plan: ClaimPlan,
    /// The attempts that the worker claims ahead of its free seats.
    pub(super) claim_ahead: u32,
    pub scheduler: SchedulerRun,
    /// The loop that sequences the pending feed groups.
    pub(super) feed_sequencer: super::feed_sequencer::FeedSequencerLoop,
    pub router: StopNoticeRouter,
    /// Asks for a beat at the notice that this worker was declared dead.
    pub(super) beat_at_death_notice: BeatAtDeathNotice,
    pub notices: ServingNotices,
    /// The notice pipeline and the handler child of the app's event
    /// handlers.
    pub handler: HandlerParts,
    pub drain_timeout: Duration,
    pub(super) recovery: RecoverySchedule,
    /// The interval of the worker state snapshots.
    pub(super) snapshot_every: Duration,
    /// The facts of the worker that its snapshots repeat.
    pub(super) snapshot_facts: super::snapshots::StaticFacts,
    /// What the worker writes into the registry again when the worker that
    /// wrote it last is gone.
    pub(super) registry_refresh: RegistryRefresh,
}

/// A worker that booted: its connection, its beats and its serving parts.
pub(crate) struct BootedWorker {
    pub connection: ProcessConnection,
    pub(super) beats: StartedBeats,
    pub(super) serving: ServingParts,
}

/// How the boot ended, when no step refused.
pub(super) enum Booted {
    Serving(Box<BootedWorker>),
    StoppedDuringBoot(Box<StoppedDuringBoot>),
}

/// Runs the boot steps of `start`: the plan, the logs of the memory fit and of
/// the stop grace, the database start by `schedule`, then [`boot_connected`].
/// `endpoint`, the metrics endpoint of the worker, runs already.
///
/// Errors: [`WorkerStartRefused`] of the first step that refuses; what the
/// boot opened is closed.
pub(super) async fn boot_worker(
    start: WorkerStart,
    schedule: &StartRetrySchedule,
    stop: &CancellationToken,
    endpoint: &WorkerEndpoint,
) -> Result<Booted, WorkerStartRefused> {
    if let perennial_core_model::worker_manifest::WorkerEndedSpans::MakeSpans { endpoint } =
        &start.manifest.worker_ended_spans
    {
        perennial_core_telemetry::telemetry::hierarchy::install_otlp_sink(
            endpoint.as_str().to_owned(),
        );
    }
    let plan = plan_of(&start.manifest, &start.definitions, &start.served_app)?;
    log_boot_step(BootStep::MemoryFit);
    let _memory = log_memory_fit_at_boot(&plan.selected);
    let _isolated_retries =
        log_isolated_retries_at_boot(&plan.selected, &plan.served, &start.definitions.tasks);
    log_stop_grace(&plan.timing, plan.selected.profile.drain_timeout.get());
    // Before the first login: the operator reads it also when the connection fails.
    let _servers = log_unverified_servers_at_start(&plan.process_config, &plan.app_databases);
    log_boot_step(BootStep::DatabaseStart);
    let loops = LoopWork::WorkerParent {
        beat_interval: plan.timing.beat_interval,
    };
    let process = ConnectingProcess::Worker { loops };
    let connected = start_database(&plan.connect, start.family, process, schedule, stop)
        .await
        .map_err(WorkerStartRefused::DatabaseStart)?;
    let connection = match connected {
        DatabaseStart::Connected(connection) => connection,
        DatabaseStart::StoppedDuringAttempt => {
            return Ok(Booted::StoppedDuringBoot(Box::new(
                StoppedDuringBoot::DatabaseConnect,
            )));
        }
        DatabaseStart::StoppedDuringWait { last } => {
            return Ok(Booted::StoppedDuringBoot(Box::new(
                StoppedDuringBoot::DatabaseStart { last },
            )));
        }
    };
    let ended = boot_connected(&start, &plan, (&connection, schedule), stop, endpoint).await;
    end_of_start(connection, ended).await
}

/// The answer of a start whose steps after the database start ended with `ended`. A start that
/// does not serve closes `connection`.
///
/// Errors: the refusal in `ended`.
async fn end_of_start(
    connection: ProcessConnection,
    ended: Result<ConnectedBoot, WorkerStartRefused>,
) -> Result<Booted, WorkerStartRefused> {
    let (beats, start) = match ended {
        Ok(ConnectedBoot::Registered(registered)) => *registered,
        Ok(ConnectedBoot::StoppedBeforeRegistration { last }) => {
            let _closed = connection.close().await;
            return Ok(Booted::StoppedDuringBoot(Box::new(
                StoppedDuringBoot::Registration { last },
            )));
        }
        Err(refused) => {
            let _closed = connection.close().await;
            return Err(refused);
        }
    };
    match start {
        ServingStart::Serving(serving) => Ok(Booted::Serving(Box::new(BootedWorker {
            connection,
            beats,
            serving,
        }))),
        ServingStart::StoppedDuringStart(serving) => {
            let booted = BootedWorker {
                connection,
                beats,
                serving,
            };
            let stopped = Box::pin(super::serve::stop_worker(booted)).await;
            Ok(Booted::StoppedDuringBoot(Box::new(
                StoppedDuringBoot::Children(stopped),
            )))
        }
    }
}

/// How the start of the serving parts ended, when no step refused.
enum ServingStart {
    Serving(ServingParts),
    /// The stop came while the first generation of the children booted.
    StoppedDuringStart(ServingParts),
}

/// How the steps after the database start ended, when none refused.
enum ConnectedBoot {
    /// The worker is registered and gives beats.
    Registered(Box<(StartedBeats, ServingStart)>),
    /// The stop came while the start waited to register again.
    StoppedBeforeRegistration { last: RegistrationRefused },
}

/// The steps after the database start: the connection fit log, the log of the
/// idle transaction timeout of the server, the registration, the beat runtime, then [`boot_serving`].
///
/// Errors: [`WorkerStartRefused`] of the first step that refuses; a beat
/// runtime that started is stopped.
async fn boot_connected(
    start: &WorkerStart,
    plan: &BootPlan,
    (connection, schedule): (&ProcessConnection, &StartRetrySchedule),
    stop: &CancellationToken,
    endpoint: &WorkerEndpoint,
) -> Result<ConnectedBoot, WorkerStartRefused> {
    let log = connection.statement_log();
    let pools = connection
        .core()
        .pools()
        .map_err(WorkerStartRefused::BeatPool)?;
    log_boot_step(BootStep::ConnectionFit);
    let _fit = log_connection_fit_at_boot(
        &plan.selected,
        plan.workload,
        &plan.process_config,
        pools.main(),
        log,
    )
    .await;
    let wake_up_time_limit = WakeUpTimeLimit::OfWorker(Duration::from_micros(
        start.manifest.recovery.wake_up_time_limit_micros.0.get(),
    ));
    let _settings = log_server_settings_at_start(pools.main(), log, wake_up_time_limit).await;
    log_boot_step(BootStep::Registration);
    let codec = match &start.codec {
        perennial_core_model::core::declarations::AppCodec::PlainValues => None,
        perennial_core_model::core::declarations::AppCodec::Codec(codec) => Some(codec.as_ref()),
    };
    let registered = register_until_it_stays(
        pools.pools().session_work(),
        &registration_of(&start.definitions, plan),
        codec,
        schedule,
        stop,
    )
    .await
    .map_err(WorkerStartRefused::Registration)?;
    let RegisteredWorker { booted_at, ids } = match registered {
        RegistrationEnd::Registered(registered) => *registered,
        RegistrationEnd::StoppedDuringWait { last } => {
            return Ok(ConnectedBoot::StoppedBeforeRegistration { last });
        }
    };
    log_boot_step(BootStep::BeatRuntime);
    let registration = WorkerRegistration {
        worker_id: ids.worker_id,
        booted_at,
    };
    let beats = StartedBeats::start(plan, pools.main(), registration, &start.self_stop, log)?;
    let booted_telemetry = telemetry_parts_of(start, plan, ids.worker_id, endpoint.clone());
    let context = BootContext {
        start,
        plan,
        pools: &pools,
        listener: connection.listener(),
        log,
        telemetry: booted_telemetry.parts,
        booted_at,
    };
    match boot_serving(&context, &ids, &beats, stop, booted_telemetry.handler_child).await {
        Ok(serving) => Ok(ConnectedBoot::Registered(Box::new((beats, serving)))),
        Err(refused) => {
            beats.stop();
            Err(refused)
        }
    }
}

/// The steps after the beat runtime: the early partition coverage pass and
/// the first worker state snapshot (written only after the pass returned),
/// the scheduler, the claim setup, the relays, the subscriptions of the
/// listener, the child pools and their first generation with the stop
/// notice router, then the serving parts ([`serving_parts_of`]).
///
/// Errors: [`WorkerStartRefused::PartitionCoverage`],
/// [`WorkerStartRefused::Scheduler`], [`WorkerStartRefused::AppOutboxRelays`],
/// [`WorkerStartRefused::Notices`], [`WorkerStartRefused::Spawner`],
/// [`WorkerStartRefused::Placement`], [`WorkerStartRefused::ChildrenStart`];
/// started relays, pools and the spawner are closed and stopped, and the
/// subscriptions are dropped.
async fn cover_and_report_first_state(
    context: &BootContext<'_>,
    ids: &RegisteredIds,
    handler_need: &HandlerChildNeed,
) -> Result<super::snapshots::StaticFacts, WorkerStartRefused> {
    let covered = ensure_partition_coverage_at_boot(
        context.pools.pools().session_work(),
        context.log,
        &CoverageOptions::default(),
    )
    .await
    .map_err(WorkerStartRefused::PartitionCoverage)?;
    if covered.units_wait_timed_out > 0 || covered.units_held_by_another_worker > 0 {
        tracing::warn!(
            target: crate::worker::from_manifest::WORKER_BOOT,
            units_wait_timed_out = covered.units_wait_timed_out,
            units_held_by_another_worker = covered.units_held_by_another_worker,
            "worker boot: partition coverage deferred units held past the boot work deadline"
        );
    }
    for failure in &covered.failures {
        tracing::warn!(
            target: crate::worker::from_manifest::WORKER_BOOT,
            unit = ?failure.unit,
            error = %failure.error,
            "worker boot: the partition coverage of {:?} failed, and the next coverage pass tries \
             it again: {}",
            failure.unit,
            failure.error
        );
    }
    let facts = super::snapshots::StaticFacts::of_process(
        &context.plan.selected.name,
        QueueNames::of_registered(&ids.queues).ids(),
        chrono::Utc::now(),
    );
    let handler_child_state = match handler_need {
        HandlerChildNeed::NotNeeded => HandlerChildSnapshotState::Off,
        HandlerChildNeed::Needed(_) => HandlerChildSnapshotState::Starting,
    };
    super::snapshots::write_first_snapshot(
        context.pools.pools().main_shared().as_ref(),
        context.log,
        ids.worker_id,
        &facts,
        &context.plan.selected.profile,
        context.telemetry.endpoint.telemetry_state(),
        handler_child_state,
    )
    .await;
    Ok(facts)
}

async fn boot_serving(
    context: &BootContext<'_>,
    ids: &RegisteredIds,
    beats: &StartedBeats,
    stop: &CancellationToken,
    handler_need: HandlerChildNeed,
) -> Result<ServingStart, WorkerStartRefused> {
    log_boot_step(BootStep::PartitionCoverage);
    let snapshot_facts = cover_and_report_first_state(context, ids, &handler_need).await?;
    let scheduler = SchedulerRun::of_plan(
        context.plan.scheduler,
        context.pools,
        context.log,
        &context.telemetry.telemetry,
        Some(value_codec_of(&context.start.codec)),
    )
    .map_err(WorkerStartRefused::Scheduler)?;
    let setup = claim_setup_of(ids, context.plan, &context.start.definitions);
    let (relays, notices) = start_relays_and_notices(context, ids.worker_id, &setup).await?;
    log_boot_step(BootStep::Children);
    let notices_pipeline = NoticePipeline::start(&NoticeStart {
        handlers: &context.start.manifest.handlers,
        pools: context.pools.pools(),
        log: context.log,
        telemetry: &context.telemetry.telemetry,
    });
    let (children, spawner, started) = match start_children(
        context,
        ids.worker_id,
        beats,
        stop,
        notices_pipeline.route(Arc::clone(context.pools) as _),
    )
    .await
    {
        Ok(started) => started,
        Err(refused) => {
            relays.close();
            notices_pipeline.stop().await;
            return Err(refused);
        }
    };
    let handler_child = start_handler_child(context, handler_need, &spawner, &children);
    handler_child.log_first_boot().await;
    let router = StopNoticeRouter::start(RouterStart {
        subscription: notices.stop_notices,
        live: beats.live.clone(),
        main_pool: context.pools.pools().main_shared(),
        log: context.log,
        worker_id: ids.worker_id,
        beats: beats.beat_bell.clone(),
    });
    let beat_at_death_notice =
        BeatAtDeathNotice::start(notices.death_notice, beats.runtime.beat_now());
    let running = RunningParts {
        beat_at_death_notice,
        relays,
        children,
        spawner,
        scheduler,
        router,
        notices: notices.serving,
        handler: HandlerParts {
            notices: notices_pipeline,
            child: handler_child,
        },
    };
    let serving = serving_parts_of(context, ids, beats, running, setup, snapshot_facts);
    Ok(match started {
        FirstGeneration::Started => ServingStart::Serving(serving),
        FirstGeneration::Stopped => ServingStart::StoppedDuringStart(serving),
    })
}

/// Starts the relays of the separate app databases, then subscribes, on the
/// listener of the process, to the claim wakes of the routes of `setup`,
/// the stop notices, the relay notice and the death notice of the worker
/// `worker_id`.
///
/// Errors: [`WorkerStartRefused::AppOutboxRelays`],
/// [`WorkerStartRefused::Notices`]; the relays that started are closed.
async fn start_relays_and_notices(
    context: &BootContext<'_>,
    worker_id: i32,
    setup: &ClaimSetup,
) -> Result<(AppOutboxRelays, WorkerNotices), WorkerStartRefused> {
    let plan = context.plan;
    log_boot_step(BootStep::AppOutboxRelays);
    let relay_start = RelayStart {
        app_databases: &plan.app_databases,
        process_config: &plan.process_config,
        profile: &plan.selected.profile,
        workload: plan.workload,
        loops: LoopWork::WorkerParent {
            beat_interval: plan.timing.beat_interval,
        },
        log: context.log,
    };
    let report = super::WorkerBootReport {
        app_databases: check_app_database_installations(
            &relay_start,
            &context.pools.pools().main_shared(),
        )
        .await,
    };
    super::log_boot_report(&report);
    report
        .app_databases
        .iter()
        .try_for_each(accept_app_database)?;
    let relays = start_app_outbox_relays(&relay_start)
        .await
        .map_err(WorkerStartRefused::AppOutboxRelays)?;
    log_boot_step(BootStep::Notices);
    let wake_up_routes = served_wake_up_route_ids(setup);
    match subscribe_worker_notices(
        context.listener,
        worker_id,
        &served_route_demands(setup),
        &served_permit_demands(setup),
        &wake_up_routes,
    )
    .await
    {
        Ok(notices) => Ok((relays, notices)),
        Err(refused) => {
            relays.close();
            Err(WorkerStartRefused::Notices(refused))
        }
    }
}

/// Whether the worker starts with the app database of `check`. An app database
/// that could not be read does not stop the start. Pure.
///
/// Errors: [`WorkerStartRefused::SeparateAppDatabaseIsEngineDatabase`],
/// [`WorkerStartRefused::AppOutboxOfAnotherInstallation`].
fn accept_app_database(check: &AppDatabaseInstallationCheck) -> Result<(), WorkerStartRefused> {
    let database = check.database.clone();
    match &check.outcome {
        AppDatabaseInstallationOutcome::Distinct
        | AppDatabaseInstallationOutcome::NotRecorded
        | AppDatabaseInstallationOutcome::Unreachable { .. } => Ok(()),
        AppDatabaseInstallationOutcome::Same { installation_id } => {
            Err(WorkerStartRefused::SeparateAppDatabaseIsEngineDatabase {
                database,
                installation_id: *installation_id,
            })
        }
        AppDatabaseInstallationOutcome::OutboxOfAnotherInstallation { detail } => {
            Err(WorkerStartRefused::AppOutboxOfAnotherInstallation {
                database,
                detail: detail.clone(),
            })
        }
    }
}

/// The parts of a booting worker that run before its coordinator exists.
struct RunningParts {
    beat_at_death_notice: BeatAtDeathNotice,
    handler: HandlerParts,
    relays: AppOutboxRelays,
    children: WorkerChildren,
    spawner: Spawner,
    scheduler: SchedulerRun,
    router: StopNoticeRouter,
    notices: ServingNotices,
}

/// The event handler parts of a worker: the notice pipeline and the handler
/// child.
pub struct HandlerParts {
    pub notices: NoticePipeline,
    pub child: HandlerChildParts,
}

/// The sends and starts setting of the client that serves the worker. A worker
/// that a test starts with no client turned nothing off. Pure.
fn sends_and_starts_of(app: &AttemptApp) -> SendsAndStarts {
    match app {
        AttemptApp::OfClient(facts) => facts.build_facts().sends_and_starts,
        AttemptApp::NoClient => SendsAndStarts::Allowed,
    }
}

/// The handler child of the worker, started on `spawner` when the telemetry
/// boot asked for one.
fn start_handler_child(
    context: &BootContext<'_>,
    need: HandlerChildNeed,
    spawner: &Spawner,
    children: &WorkerChildren,
) -> HandlerChildParts {
    HandlerChildParts::start(HandlerChildStart {
        need,
        launch: &context.plan.launch,
        stored_value_limit: context.plan.stored_value_limit,
        sends_and_starts: sends_and_starts_of(&context.start.app),
        cpus: children.child_cpus(),
        spawner: spawner.handle(),
    })
}

/// The serving parts of a worker registered as `ids` with the claim setup
/// `setup`: the held ends, the coordinator (which takes the relays), the
/// outcome writer of the slots on its end batcher, and the parts of
/// `running`.
fn serving_parts_of(
    context: &BootContext<'_>,
    ids: &RegisteredIds,
    beats: &StartedBeats,
    running: RunningParts,
    setup: ClaimSetup,
    snapshot_facts: super::snapshots::StaticFacts,
) -> ServingParts {
    let profile = &context.plan.selected.profile;
    let held_ends = held_ends_of(context.plan, beats, context.telemetry.telemetry.clone());
    let coordinator = Arc::new(coordinator_of(
        context,
        ids,
        &setup,
        held_ends.clone(),
        running.relays,
        beats.wake_ups.clone(),
    ));
    let writer = OutcomeWriter::new(
        context.pools.pools().main_shared(),
        context.log,
        ids.worker_id,
        context.plan.payload.clone(),
        Arc::clone(context.pools),
        held_ends.clone(),
    )
    .with_batcher(coordinator.batcher().clone(), setup.isolated_routes_by_name);
    ServingParts {
        coordinator,
        writer,
        children: running.children,
        spawner: running.spawner,
        held_ends,
        telemetry: context.telemetry.clone(),
        queue_names: setup.queue_names,
        claim_plan: setup.plan,
        claim_ahead: context.plan.prefetch_buffer,
        scheduler: running.scheduler,
        feed_sequencer: super::feed_sequencer::FeedSequencerLoop {
            pool: context.pools.pools().main_shared(),
            log: context.log,
            pump: Arc::clone(context.pools),
            telemetry: context.telemetry.telemetry.clone(),
        },
        router: running.router,
        beat_at_death_notice: running.beat_at_death_notice,
        notices: running.notices,
        handler: running.handler,
        drain_timeout: profile.drain_timeout.get(),
        recovery: RecoverySchedule {
            turn_every: recovery_turn_interval(
                Duration::from_micros(context.plan.recovery.check_interval_micros),
                context.plan.claim_lease,
                Duration::from_micros(context.plan.recovery.beat_interval_micros),
            ),
            lost_ends: LostEndRule::of_timing(context.booted_at, &context.plan.timing),
        },
        snapshot_every: Duration::from_micros(
            context.plan.recovery.worker_state_snapshot_interval_micros,
        ),
        snapshot_facts,
        registry_refresh: RegistryRefresh {
            main: context.pools.pools().main_shared(),
            session_work: context.pools.pools().session_work_shared(),
            log: context.log,
            worker_id: ids.worker_id,
            declaration: Arc::new(registration_of(&context.start.definitions, context.plan)),
            codec: context.start.codec.as_coordinator_codec(),
        },
    }
}

/// Whether the first generation of the children started.
enum FirstGeneration {
    Started,
    /// The stop came during the start.
    Stopped,
}

/// The route of the `attempt_call` frames of the children: the calls run on
/// the pools of the worker parent, under the worker's semaphore of relayed
/// calls.
fn attempt_route_of(context: &BootContext<'_>) -> AttemptRoute {
    let connected = Connected::new(
        ConnectedScope::WorkerParent {
            pools: Arc::clone(context.pools),
            log: context.log,
        },
        value_codec_of(&context.start.codec),
    );
    AttemptRoute::Served(Arc::new(WorkerAttemptCalls::new(
        Arc::new(connected),
        context.pools.main().sizing().size(),
        context.start.family,
        FaultSeam::Production,
        context.start.app.clone(),
    )))
}

/// Starts the preload process of `path`, when it has one, and waits until it is
/// ready, until its start failed, or for `stop`. The children start with `exec`
/// when there is no ready preload process: a slower start with more memory.
///
/// Errors: [`WorkerStartRefused::PreloadOfTheApp`], for the mode `app` alone.
async fn start_preload(
    path: ChildSpawnPath,
    spawner: &SpawnerHandle,
    stop: &CancellationToken,
) -> Result<(), WorkerStartRefused> {
    let plan = match path {
        ChildSpawnPath::FromPreload(plan) => *plan,
        ChildSpawnPath::ExecEachChild => return Ok(()),
    };
    let mode = plan.mode;
    let start = tokio::select! {
        start = spawner.start_preload(plan) => start,
        // The caller sees the stop at its next wait.
        () = stop.cancelled() => return Ok(()),
    };
    let reason = match start {
        PreloadStart::Ready { pid } => {
            tracing::info!(
                "Preload process pid={} is ready; the children fork from it",
                pid.get()
            );
            return Ok(());
        }
        PreloadStart::SpawnerStopped => return Ok(()),
        PreloadStart::Unsupported(why) => {
            match cfg!(target_os = "linux") {
                true => tracing::warn!("No preload process: {why}; each child starts with exec"),
                false => tracing::debug!("No preload process: {why}; each child starts with exec"),
            }
            return Ok(());
        }
        PreloadStart::Refused { reason } => reason,
        PreloadStart::StartFailed { detail } => detail,
    };
    match mode {
        PreloadMode::Library => {
            tracing::warn!("No preload process: {reason}; each child starts with exec");
            Ok(())
        }
        PreloadMode::App => Err(WorkerStartRefused::PreloadOfTheApp { reason }),
    }
}

/// Starts the spawner, the preload process and the pools of the profile of
/// `plan` for worker `worker_id`, and waits for their first generation, or for
/// `stop`.
///
/// Errors: [`WorkerStartRefused::Spawner`], [`WorkerStartRefused::Placement`],
/// [`WorkerStartRefused::PreloadOfTheApp`], [`WorkerStartRefused::ChildrenStart`];
/// started pools and the spawner are stopped.
async fn start_children(
    context: &BootContext<'_>,
    worker_id: i32,
    beats: &StartedBeats,
    stop: &CancellationToken,
    notices: NoticeRoute,
) -> Result<(WorkerChildren, Spawner, FirstGeneration), WorkerStartRefused> {
    let plan = context.plan;
    let profile = &plan.selected.profile;
    let placement = plan_placement(profile.parent_cpu).map_err(WorkerStartRefused::Placement)?;
    let spawner = Spawner::start().map_err(WorkerStartRefused::Spawner)?;
    let facts = PoolFacts {
        attempts: attempt_route_of(context),
        worker_id,
        pending_limit: pending_task_limit(profile, plan.prefetch_buffer),
        placement,
        workload: plan.workload,
        telemetry: context.telemetry.telemetry.clone(),
        stored_value_limit: plan.stored_value_limit,
        sends_and_starts: sends_and_starts_of(&context.start.app),
        notices,
        seat_lease_bound: SeatLeaseBound::of(&plan.timing),
        wait_without_child: WaitWithoutChild::of(&plan.timing),
    };
    let path = child_spawn_path(profile, &plan.launch, &facts);
    if let Err(refused) = start_preload(path, &spawner.handle(), stop).await {
        let _spawner: SpawnerStopReport = spawner.stop(SPAWNER_STOP_BOUND);
        return Err(refused);
    }
    let children = WorkerChildren::start(
        profile,
        &plan.launch,
        &facts,
        &spawner.handle(),
        &beats.live,
        &beats.wake_ups,
    );
    let threads = WorkerThreads::of_this_process();
    let first = tokio::select! {
        first = children.wait_first_generation(&threads) => first,
        () = stop.cancelled() => Ok(ChildrenStart::Stopped),
    };
    match first {
        Ok(ChildrenStart::Started { .. }) => Ok((children, spawner, FirstGeneration::Started)),
        Ok(ChildrenStart::Stopped) => Ok((children, spawner, FirstGeneration::Stopped)),
        Err(failed) => {
            let _stopped = children.stop(profile.drain_timeout.get()).await;
            let _spawner: SpawnerStopReport = spawner.stop(SPAWNER_STOP_BOUND);
            Err(WorkerStartRefused::ChildrenStart(failed))
        }
    }
}
