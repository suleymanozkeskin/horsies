//! The in-process worker of a test runtime: the production coordinator, the
//! production claim and begin passes, the production child host and slots, the
//! production end path, and the production durable and graph wake-up engines.
//! Only the place where a body runs is the test's: the child of an attempt
//! lives in this process ([`InProcessSlots`]).
//!
//! One [`Worker`] is one registered worker row. A crash or a lost worker
//! ends it without a stop, and the runtime boots a new one; the reaper of
//! the new worker declares the old one dead and recovers its entries.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::connection::{ConnectionRefused, DirectConnection};
use crate::HistoryError;
use perennial_core_db::db::{ConnectPlan, CorePool, LoopWork};
use perennial_core_durable::durable::wake_up::WakeUpPolicy;
use perennial_core_model::catalog::engine_written_error_codes;
use perennial_core_model::core::config::payload::PayloadPolicy;
use perennial_core_model::core::declarations::AppDefinitions;
use perennial_core_model::core::declarations::{QueueDeclaration, TaskKind};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::PostgresConfig;
use perennial_core_store::broker::claims::{ClaimRouteInput, WakeUpClaimRouteInput};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::partition_maintenance::ensure_partition_coverage;
use perennial_core_store::broker::pools::{CoreHandle, OpenPools, PoolProfile, PoolSettingsError};
use perennial_core_store::broker::registries::{
    register_worker, register_worker_with_codec, RegisteredIds, RegisteredWorker,
    RegistrationError, RegistrationRequest, WorkerIdentity,
};
use perennial_core_store::broker::terminalization::EndBatchOptions;
use perennial_core_store::history::commands::CoverageOptions;
use perennial_core_worker::worker::cancel_router::LiveWakeUps;
use perennial_core_worker::worker::claim_pass::{
    ClaimedAheadAttempt, RegisteredTaskBodies, RegisteredWorkflowVersions,
};
use perennial_core_worker::worker::executor::slots::in_process::InProcessSlots;
use perennial_core_worker::worker::executor::slots::OutcomeWriter;
use perennial_core_worker::worker::from_manifest::claimed::QueueNames;
use perennial_core_worker::worker::held_ends::{HeldEnds, HeldEndsCapacity};
use perennial_core_worker::worker::liveness::LivenessState;
use perennial_core_worker::worker::reconnect_flush::LockRegains;
use perennial_core_worker::worker::recovery::ReaperPassOptions;
use perennial_core_worker::worker::relay::AppOutboxRelays;
use perennial_core_worker::worker::worker::{WorkerCoordinator, WorkerCoordinatorConfig};

/// The `capabilities` of the in-process worker: the three execution modes.
const WORKER_CAPABILITIES: [u8; 3] = [1, 2, 3];

/// The name of the in-process worker's process.
const WORKER_PROCESS_NAME: &str = "test-runtime";

/// The most attempts that one claim of the in-process worker takes.
const CLAIM_LIMIT: usize = 16;

/// The claim lease of the in-process worker.
const CLAIM_LEASE: Duration = Duration::from_secs(60);

/// The oldest claim that the worker still renews.
const MAX_CLAIM_RENEW_AGE: Duration = Duration::from_secs(180);

/// The span after which a worker whose beat count did not change is dead.
/// A test runtime never lets the reaper wait for it: the recovery turns that
/// judge a dead worker run at instants this span apart.
pub(crate) const OWNER_DEATH_SPAN: Duration = Duration::from_secs(30);

/// The span between the declaration of the death of such a worker and the
/// settlement of its begun work. The recovery turns run at instants this span
/// apart too.
pub(crate) const OWNER_SETTLE_SPAN: Duration = Duration::from_secs(20);

/// The wait of the held end store before an end that no send applied stops
/// the worker.
const SELF_STOP_AFTER: Duration = Duration::from_secs(120);

/// The flushers of the end batcher of the in-process worker.
const END_BATCH_FLUSHERS: NonZeroUsize = NonZeroUsize::MIN;

/// The queue bound of the end batcher of the in-process worker.
const END_BATCH_QUEUE: usize = 256;

/// The seats that the held end store counts: one claim limit of ends.
const HELD_END_SEATS: NonZeroUsize = match NonZeroUsize::new(CLAIM_LIMIT) {
    Some(seats) => seats,
    None => panic!("the claim limit is not zero"),
};

/// Why a worker did not boot. The database holds what the failed step had
/// committed before it failed.
#[derive(Debug, thiserror::Error)]
pub enum WorkerBootRefused {
    #[error("the pools of the in-process worker did not open: {0}")]
    Pools(PoolSettingsError),
    #[error("{0}")]
    Connection(#[from] ConnectionRefused),
    #[error("the registration of the in-process worker was refused: {0}")]
    Registration(RegistrationError),
    #[error("the partition coverage pass failed: {0}")]
    Coverage(HistoryError),
    #[error("the wake-up policy is refused: {0}")]
    WakeUpPolicy(String),
}

/// What a worker boots from.
pub(crate) struct BootInputs<'a> {
    pub(crate) plan: &'a ConnectPlan,
    pub(crate) url: &'a str,
    pub(crate) definitions: &'a AppDefinitions,
    pub(crate) queues: &'a [QueueDeclaration],
    pub(crate) wake_up_crash_limit: i16,
    /// The codec that the claim decodes inputs with; none for plain values.
    pub(crate) codec: Option<Arc<dyn perennial_core_model::core::value_codec::ValueCodec>>,
}

/// One in-process worker.
pub(crate) struct Worker {
    /// Holds the pools of the worker.
    _handle: CoreHandle,
    pub(crate) pools: Arc<OpenPools>,
    pub(crate) pool: Arc<CorePool>,
    pub(crate) coordinator: Arc<WorkerCoordinator>,
    pub(crate) writer: OutcomeWriter,
    pub(crate) ids: RegisteredIds,
    /// `perennial_workers.booted_at` of the registration of the worker.
    pub(crate) booted_at: DateTime<Utc>,
    pub(crate) queue_names: QueueNames,
    /// The slots whose children run the bodies of the attempts.
    pub(crate) slots: InProcessSlots,
    unanswered_begins: Mutex<Vec<ClaimedAheadAttempt>>,
    pub(crate) stop: CancellationToken,
}

impl Worker {
    /// Registers a new worker row with the definitions, opens its pools and
    /// builds its coordinator.
    ///
    /// Errors: [`WorkerBootRefused`] at the first step that failed.
    pub(crate) async fn boot(inputs: &BootInputs<'_>) -> Result<Worker, WorkerBootRefused> {
        let handle = open_handle(inputs.url)?;
        let pools = handle.pools().map_err(WorkerBootRefused::Pools)?;
        let mut direct = DirectConnection::open(inputs.plan).await?;
        let request = registration_of(inputs);
        let RegisteredWorker { booted_at, ids } =
            register_worker_with_codec(direct.client_mut(), &request, inputs.codec.as_deref())
                .await
                .map_err(WorkerBootRefused::Registration)?;
        let pool = pools.pools().main_shared();
        ensure_partition_coverage(&pool, StatementLog::Off, &CoverageOptions::default())
            .await
            .map_err(WorkerBootRefused::Coverage)?;
        let policy = WakeUpPolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_millis(100),
            Duration::from_secs(1),
            inputs.wake_up_crash_limit,
        )
        .map_err(|error| WorkerBootRefused::WakeUpPolicy(error.to_string()))?;
        let queue_names = QueueNames::of_registered(&ids.queues);
        let end_options = end_options_of(inputs.definitions);
        let (coordinator, writer) = coordinator_of(&pools, &ids, inputs, policy, end_options);
        Ok(Worker {
            _handle: handle,
            pools,
            pool,
            coordinator: Arc::new(coordinator),
            writer,
            ids,
            booted_at,
            queue_names,
            slots: InProcessSlots::default(),
            unanswered_begins: Mutex::default(),
            stop: CancellationToken::new(),
        })
    }
}

impl Worker {
    fn unanswered_begins(&self) -> MutexGuard<'_, Vec<ClaimedAheadAttempt>> {
        // A poisoned lock means a panic while it was held; the list is still a
        // valid value.
        self.unanswered_begins
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Keeps `attempts`, whose begin got no reply and may have committed, for
    /// the next claim turn: the same begin tells.
    pub(crate) fn keep_unanswered_begins(&self, attempts: Vec<ClaimedAheadAttempt>) {
        self.unanswered_begins().extend(attempts);
    }

    /// Takes out the attempts whose begin got no reply.
    pub(crate) fn take_unanswered_begins(&self) -> Vec<ClaimedAheadAttempt> {
        std::mem::take(&mut *self.unanswered_begins())
    }

    /// Stops the worker as a worker stops: ends its children, waits for the
    /// ends in flight, closes the end batcher, then closes the pools.
    pub(crate) async fn stop(&self) {
        self.slots.end();
        let _stopped = self.coordinator.shutdown().await;
        let _closed = self._handle.close().await;
    }

    /// Ends the worker as a crash of its host ends it: its children end, its
    /// connections close, and nothing is written for it. Its row stays alive
    /// until a peer's reaper declares it dead.
    pub(crate) async fn abandon(&self) {
        self.slots.end();
        let _closed = self._handle.close().await;
    }
}

fn open_handle(url: &str) -> Result<CoreHandle, WorkerBootRefused> {
    CoreHandle::open(
        &PostgresConfig::from_database_url(url),
        PoolProfile::Worker,
        LoopWork::NoLoops,
    )
    .map_err(WorkerBootRefused::Pools)
}

/// The registration request of the in-process worker. Pure but for the
/// process id.
pub(super) fn registration_of(inputs: &BootInputs<'_>) -> RegistrationRequest {
    let definitions = inputs.definitions;
    let mut error_codes = definitions.error_codes.clone();
    for code in engine_written_error_codes() {
        if !error_codes.iter().any(|declared| declared == code) {
            error_codes.push(code.to_owned());
        }
    }
    RegistrationRequest {
        worker: WorkerIdentity {
            pid: i32::try_from(std::process::id()).unwrap_or(i32::MAX),
            hostname: "test-runtime-host".to_owned(),
            process_name: WORKER_PROCESS_NAME.to_owned(),
            capabilities: WORKER_CAPABILITIES.to_vec(),
            death_span: OWNER_DEATH_SPAN,
            settle_span: OWNER_SETTLE_SPAN,
            claim_lease: CLAIM_LEASE,
            configuration:
                perennial_core_store::broker::registries::StartedConfiguration::NoProfile,
        },
        prefetch_buffer: 0,
        retention_classes: definitions.retention_classes.clone(),
        error_codes,
        queues: inputs.queues.to_vec(),
        run_limits: definitions.run_limits.clone(),
        tasks: definitions.tasks.clone(),
        workflows: definitions.workflows.clone(),
        workflow_versions: definitions.workflow_versions.clone(),
        code_schedules: definitions.code_schedules.clone(),
        cluster_settings: definitions.cluster_settings.clone(),
    }
}

/// The claim routes of the registration, with the priority of each queue.
fn claim_routes_of(
    ids: &RegisteredIds,
    queues: &[QueueDeclaration],
) -> (Vec<ClaimRouteInput>, HashMap<i16, i32>) {
    let priority_of = |queue_id: i16| {
        ids.queues
            .iter()
            .find(|(_, id)| **id == queue_id)
            .and_then(|(name, _)| queues.iter().find(|queue| &queue.name == name))
            .map(|queue| queue.priority)
            .unwrap_or_else(|| panic!("queue id {queue_id} was registered from a declared queue"))
    };
    let mut routes: Vec<ClaimRouteInput> = ids
        .attempt_routes
        .iter()
        .map(|(&(queue_id, mode), &route_id)| ClaimRouteInput {
            route_id,
            queue_id,
            queue_priority: priority_of(queue_id),
            execution_mode: mode,
        })
        .collect();
    routes.sort_by_key(|route| route.route_id);
    let isolated = routes
        .iter()
        .filter(|route| route.execution_mode == ExecutionMode::Isolated)
        .map(|route| (route.queue_id, route.route_id))
        .collect();
    (routes, isolated)
}

/// The wake-up claim routes of the registration, with the priority of each
/// queue.
fn wake_up_routes_of(
    ids: &RegisteredIds,
    queues: &[QueueDeclaration],
) -> Vec<WakeUpClaimRouteInput> {
    let priority_of = |queue_id: i16| {
        ids.queues
            .iter()
            .find(|(_, id)| **id == queue_id)
            .and_then(|(name, _)| queues.iter().find(|queue| &queue.name == name))
            .map(|queue| queue.priority)
            .unwrap_or_else(|| panic!("queue id {queue_id} was registered from a declared queue"))
    };
    let mut routes: Vec<WakeUpClaimRouteInput> = ids
        .wake_up_routes
        .iter()
        .map(
            |(&(queue_id, workflow_version_id, mode), &route_id)| WakeUpClaimRouteInput {
                route_id,
                workflow_version_id,
                queue_id,
                queue_priority: priority_of(queue_id),
                execution_mode: mode,
            },
        )
        .collect();
    routes.sort_by_key(|route| route.route_id);
    routes
}

/// The held end store of the in-process worker.
fn held_ends_of(regains: LockRegains) -> HeldEnds {
    HeldEnds::new(
        HeldEndsCapacity::of_count(HELD_END_SEATS),
        SELF_STOP_AFTER,
        LivenessState::new(CancellationToken::new()).gate(),
        regains,
        perennial_core_worker::worker::telemetry::WorkerTelemetry::Off,
    )
}

/// The end options that carry the registered stored value limit of
/// `definitions`.
///
/// Defect: a limit below zero; the registration of the worker refuses it
/// before the options are made.
fn end_options_of(definitions: &AppDefinitions) -> EndBatchOptions {
    let limit = u64::try_from(definitions.cluster_settings.stored_value_limit.bytes())
        .expect("the registration kept the stored value limit above zero");
    EndBatchOptions::of_declared_limit(limit)
}

/// The coordinator and the outcome writer of a registered worker.
fn coordinator_of(
    pools: &Arc<OpenPools>,
    ids: &RegisteredIds,
    inputs: &BootInputs<'_>,
    policy: WakeUpPolicy,
    end_options: EndBatchOptions,
) -> (WorkerCoordinator, OutcomeWriter) {
    let (routes, isolated_routes) = claim_routes_of(ids, inputs.queues);
    let wake_up_routes = wake_up_routes_of(ids, inputs.queues);
    let bodies =
        RegisteredTaskBodies::from_ids(inputs.definitions.tasks.iter().filter_map(|task| {
            let id = ids.task_names.get(&task.name)?;
            match (task.kind(), task.execution_mode()) {
                (TaskKind::Queued, Some(mode)) => Some((*id, mode)),
                (TaskKind::Queued, None) | (TaskKind::DatabaseStep, _) => None,
            }
        }));
    let versions = RegisteredWorkflowVersions::from_ids(
        wake_up_routes
            .iter()
            .map(|route| (route.workflow_version_id, route.execution_mode)),
    );
    let held_ends = held_ends_of(LockRegains::new());
    let isolated_by_name: HashMap<String, i32> = isolated_routes
        .iter()
        .filter_map(|(queue_id, route_id)| {
            let name = ids
                .queues
                .iter()
                .find(|(_, id)| *id == queue_id)
                .map(|(name, _)| name.clone())?;
            Some((name, *route_id))
        })
        .collect();
    let segment_limits = inputs.definitions.durable_segment_limits();
    let coordinator = WorkerCoordinator::new(
        pools.pools().main_shared(),
        pools.pools().session_work_shared(),
        StatementLog::Off,
        inputs.codec.clone(),
        Arc::clone(pools),
        AppOutboxRelays::none(),
        WorkerCoordinatorConfig {
            worker_id: ids.worker_id,
            routes,
            isolated_routes,
            registered_bodies: bodies,
            wake_up_routes,
            registered_workflow_versions: versions,
            segment_limits,
            wake_up_policy: Some(policy),
            claim_limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(
                CLAIM_LIMIT as u32,
            ),
            claim_lease: CLAIM_LEASE,
            max_claim_renew_age: MAX_CLAIM_RENEW_AGE,
            end_batch_flushers: END_BATCH_FLUSHERS,
            end_batch_queue_capacity: END_BATCH_QUEUE,
            end_batch_options: end_options,
            held_ends: held_ends.clone(),
            owner_death_span: OWNER_DEATH_SPAN,
            reaper_options: reaper_options(),
            live_wake_ups: LiveWakeUps::default(),
        },
    );
    let writer = OutcomeWriter::new(
        pools.pools().main_shared(),
        StatementLog::Off,
        ids.worker_id,
        PayloadPolicy::default(),
        Arc::clone(pools),
        held_ends,
    )
    .with_batcher(coordinator.batcher().clone(), isolated_by_name);
    (coordinator, writer)
}

/// The passes of one recovery turn of a test runtime: every pass but the
/// partition maintenance. A clock move brings the id ranges to its time
/// ([`super::day_ranges`]).
///
/// The purge runs at every turn (`purge_every` is zero): a test moves the
/// clock and expects the purge of the ranges that the move made due. Its
/// report is in the report of the turn, and a turn whose purge changed a
/// row counts as a step that ran.
fn reaper_options() -> ReaperPassOptions {
    ReaperPassOptions {
        run_partition_maintenance: false,
        purge_every: Duration::ZERO,
        ..ReaperPassOptions::default()
    }
}
