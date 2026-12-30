//! The children of a worker: one pool of each kind of child that the
//! worker's profile names (isolated, shared async, shared thread), on one
//! board, started through the spawner thread.
//!
//! - [`ChildLaunch`]: what every child runs, from the host.
//! - [`child_spawn_path`]: whether the children fork from a preload process.
//! - [`WorkerChildren::start`]: the pools of the profile, booting at once;
//!   [`WorkerChildren::wait_first_generation`]: the wait for the first
//!   child of every slot, the placement of the worker's threads and the
//!   memory baseline guard.
//! - [`WorkerChildren::free_capacity`]: the children or seats of each kind
//!   that take a task at once, for the claim; [`ChildrenView`]: the service
//!   state, the down slots and the RSS of every slot, for the claim plan
//!   and the worker snapshot.
//! - [`WorkerChildren::submit_watched`]: the route of a claimed attempt to
//!   the pool of its kind.
//! - [`OnDemandIsolated`]: the isolated child that a worker with shared
//!   children only starts while work waits for one.
//! - [`WorkerChildren::stop`]: every pool stops with the drain timeout.
//!
//! The pools never run user code in the worker process: every task runs in
//! a child. A child opens a database pool only when the worker serves
//! workflows ([`WorkerWorkloadKind::WithWorkflows`]); a child of a worker of
//! tasks only opens none. The Python, Rust and TypeScript clients start
//! their children through these pools.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use uuid::Uuid;

use crate::worker::cancel_router::{LiveDispatches, LiveWakeUps};
use crate::worker::connection_fit::WorkerWorkloadKind;
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::placement::{
    plan_own_core, CpuPlacement, PlacementRefused, WorkerThreads,
};
use crate::worker::executor::protocol::{
    ChildDatabaseInit, ChildKind, ChildLogLevel, ChildPool, ChildProgram, DatabaseStepConnections,
    ExecutorThreads, InitFrame, IsolatedChild, MaxDrainTimeMicros, NoticeForwarding, PoolMaxSize,
    PoolMinSize, ProcessId, SharedAsyncChild, SharedThreadChild, StartHookLimit,
    StoredValueLimitBytes, WakeUpFrame,
};
use crate::worker::executor::slots::board::{
    DrainClockRun, DrainingChild, OnDemandSlot, SlotChildren,
};
use crate::worker::executor::slots::on_demand::{OnDemandSeat, WaitingWork};
use crate::worker::executor::slots::pool::IsolatedWakeUpSeats;
use crate::worker::executor::slots::shared::SharedWakeUpSeats;
#[cfg(any(test, feature = "test-support"))]
use crate::worker::executor::slots::ChildRss;
#[cfg(any(test, feature = "test-support"))]
use crate::worker::executor::slots::DownState;
use crate::worker::executor::slots::SubmittedWakeUp;
use crate::worker::executor::slots::{
    children_failure_while_serving, dispatch_route, start_children, AttemptConfirmationRun,
    AttemptEnd, BaselineLimits, BeginOnReady, ChildLayout, ChildOfRun, ChildrenServeFailed,
    ChildrenStart, ChildrenStartFailed, Claimed, DispatchRoute, FreeCapacity, IsolatedPool,
    IsolatedPoolConfig, IsolatedRunPlan, NotRunCause, PlacementWatch, PoolBoard, PoolService,
    PoolStopReport, SeatLeaseBound, SharedPool, SharedPoolConfig, SharedSlotService, SlotPhase,
    Submitted, TaskLimit, WaitWithoutChild,
};
use crate::worker::executor::supervisor::notice_route::NoticeRoute;
use crate::worker::executor::supervisor::AttemptRoute;
use crate::worker::executor::supervisor::{
    PreloadMode, PreloadPlan, SpawnerHandle, CHILD_KILL_WAIT,
};
use crate::worker::held_ends::HeldEndsCapacity;
use crate::worker::telemetry::WorkerTelemetry;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::child_start::{AsyncSeats, ThreadSeats};
use perennial_core_model::core::config::worker_profile::{
    ChildPreload, IsolatedPool as IsolatedPoolSetting, IsolatedSetting, MemoryLimitSetting,
    ParentCpu, PoolMinAboveMax, ResolvedPool, SharedAsyncSetting, SharedThreadSetting,
    TaskLimitSetting, WorkerProfile,
};
use perennial_core_model::core::served_app::ServedApp;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::worker_manifest::WorkerEndedSpans;
use perennial_core_store::broker::claim_plan::ClaimPlan;
use perennial_core_store::broker::worker_state::{
    ChildDrainClock, ChildProcessFact, ChildState, ClassCounts,
};

#[cfg(test)]
mod tests;

/// The process name of every child (Python `process_name='perennial-child'`).
pub const CHILD_PROCESS_NAME: &str = "perennial-child";

/// The tasks that may wait in one pool per task of the claim budget.
const PENDING_TASKS_PER_CLAIM_BUDGET: NonZeroUsize = match NonZeroUsize::new(2) {
    Some(count) => count,
    None => panic!("2 is not zero"),
};

/// The rows of the end batch queue above the most rows that can wait in
/// it: one, so the bound is strictly above them.
const FINALIZE_QUEUE_MARGIN_ROWS: usize = 1;

/// What every child of the worker runs, from the host: the program to
/// start, what it loads, its log level, and the database that a child of a
/// worker that serves workflows connects to.
#[derive(Debug, Clone)]
pub struct ChildLaunch {
    /// The program of each child. The spawner appends the socket descriptor
    /// and the worker pid.
    pub command: ChildCommand,
    /// How the preload process starts, for a profile whose children fork
    /// from one.
    pub preload: PreloadProgram,
    /// The Python app to import, or the tasks of the app program started
    /// again in child mode.
    pub program: ChildProgram,
    pub log_level: ChildLogLevel,
    /// The start hook that each child runs before it takes work, with its
    /// time limit, or none.
    pub start_hook: StartHookLimit,
    /// The URL and the connection settings of the app's broker config
    /// ([`crate::worker::executor::protocol::ChildConnection::of_config`]).
    /// Only a child of a worker that serves workflows gets them.
    pub database: ChildDatabaseInit,
    /// Whether the children that commit feed events send them to the worker
    /// parent: when the app has an event handler.
    pub notice_forwarding: NoticeForwarding,
    /// The worker's setting for the spans of the attempts that it ends. A task
    /// child exports the span of each attempt that it ends to the endpoint.
    pub ended_spans: WorkerEndedSpans,
    /// The app that the worker serves: each child compares it with its own.
    pub served_app: ServedApp,
}

/// How the preload process of the children starts (Linux).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreloadProgram {
    /// The program and its first arguments. The spawner appends the
    /// descriptor of the preload's socket, the worker pid and the mode.
    Command(ChildCommand),
    /// The child program has no preload process (a host child): every child
    /// starts with `exec`.
    NoPreloadProgram,
}

/// How the children of a worker start.
#[derive(Debug, Clone)]
pub enum ChildSpawnPath {
    /// Each child forks from the preload process of this plan
    /// ([`SpawnerHandle::start_preload`]). Boxed: a plan holds an init
    /// frame.
    FromPreload(Box<PreloadPlan>),
    /// Each child starts with `exec`: the profile asks for no preload, or
    /// the child program has no preload process.
    ExecEachChild,
}

/// How the children of `profile` start with `launch`: from a preload
/// process when the profile asks for one and the child program has one.
/// The init frame of the preload process is the init frame of the first
/// kind of child of the profile, in the order isolated, shared async, shared
/// thread (Python sends the isolated init frame). Pure.
pub fn child_spawn_path(
    profile: &WorkerProfile,
    launch: &ChildLaunch,
    facts: &PoolFacts,
) -> ChildSpawnPath {
    let mode = match profile.preload {
        ChildPreload::Library => PreloadMode::Library,
        ChildPreload::App => PreloadMode::App,
        ChildPreload::NoPreload => return ChildSpawnPath::ExecEachChild,
    };
    let command = match &launch.preload {
        PreloadProgram::Command(command) => command.clone(),
        PreloadProgram::NoPreloadProgram => return ChildSpawnPath::ExecEachChild,
    };
    let first_kind = isolated_kind(profile)
        .or_else(|| shared_async_kind(profile))
        .or_else(|| shared_thread_kind(profile));
    match first_kind {
        Some(child_kind) => ChildSpawnPath::FromPreload(Box::new(PreloadPlan {
            command,
            mode,
            init: init_frame(launch, child_kind, facts),
        })),
        None => panic!("a selected worker profile has a child of at least one kind"),
    }
}

use perennial_core_model::core::config::bounded::ClaimLimit;

/// The claim budget of the worker (`B`): `max(seats + prefetch_buffer,
/// claimed_per_worker)`, with no claimed limit as 0. One claim pass claims
/// at most this many attempts. Pure.
pub fn claim_budget(profile: &WorkerProfile, prefetch_buffer: u32) -> ClaimLimit {
    let claimed_per_worker = match profile.claim.claimed_per_worker {
        TaskLimitSetting::TaskLimit { tasks } => u64::from(tasks.get()),
        TaskLimitSetting::NoTaskLimit {} => 0,
    };
    let budget =
        (u64::from(profile.seat_count()) + u64::from(prefetch_buffer)).max(claimed_per_worker);
    ClaimLimit::try_from(budget)
        .expect("a selected worker profile has a positive claim budget within i32::MAX")
}

/// The most tasks that may wait for a slot or a seat in one pool: twice the
/// claim budget of the worker ([`claim_budget`]). Pure.
pub fn pending_task_limit(profile: &WorkerProfile, prefetch_buffer: u32) -> NonZeroUsize {
    NonZeroUsize::new(claim_budget(profile, prefetch_buffer).get())
        .expect("ClaimLimit is >= 1")
        .saturating_mul(PENDING_TASKS_PER_CLAIM_BUDGET)
}

/// The bound of the end batch queue of the worker (`Q`): `2·B + 1`. Pure.
///
/// Each held end has at most one row in the queue, and submits again only
/// after its answer. The claim gate closes when the held ends and the ends
/// in transit reach the claim budget `B` ([`claim_budget`],
/// [`HeldEndsCapacity::of_claim_budget`]), and at most `B` attempts are in
/// flight; so `Q` is strictly above the rows that can wait, and above the
/// pending task limit `2·B` ([`pending_task_limit`]). A submit on a full queue gets its item back
/// and is sent again by the resend rule of the end path.
pub fn finalize_queue_bound(profile: &WorkerProfile, prefetch_buffer: u32) -> NonZeroUsize {
    let in_flight = claim_budget(profile, prefetch_buffer);
    HeldEndsCapacity::of_claim_budget(in_flight)
        .get()
        .saturating_add(in_flight.get())
        .saturating_add(FINALIZE_QUEUE_MARGIN_ROWS)
}

/// The children of each kind of the profile, on the board. Pure.
pub fn child_layout(profile: &WorkerProfile) -> ChildLayout {
    let count = |children: u32| usize::try_from(children).unwrap_or(usize::MAX);
    ChildLayout {
        isolated: count(profile.isolated.child_count()),
        shared_async: count(profile.shared_async.child_count()),
        shared_thread: count(profile.shared_thread.child_count()),
    }
}

/// The recycle limit of a task count. Pure.
fn task_limit(setting: TaskLimitSetting) -> TaskLimit {
    match setting {
        TaskLimitSetting::TaskLimit { tasks } => {
            TaskLimit::After(NonZeroU64::from(NonZeroU32::from(tasks)))
        }
        TaskLimitSetting::NoTaskLimit {} => TaskLimit::Off,
    }
}

/// The recycle limit of the RSS of a child: the `recycle.above` of its
/// mode, in whole MB. Pure.
fn memory_limit(setting: MemoryLimitSetting) -> MemoryLimit {
    match setting {
        MemoryLimitSetting::MemoryLimit { bytes } => MemoryLimit::AtBytes(NonZeroU64::from(bytes)),
        MemoryLimitSetting::NoMemoryLimit {} => MemoryLimit::Off,
    }
}

/// The memory limit of each kind, for the baseline guard (Python
/// `_check_memory_baseline`). Pure.
pub fn baseline_limits(profile: &WorkerProfile) -> BaselineLimits {
    BaselineLimits {
        isolated: match profile.isolated {
            IsolatedSetting::IsolatedChildren(children) => memory_limit(children.recycle.above),
            IsolatedSetting::NoIsolatedChildren {} => MemoryLimit::Off,
        },
        shared_async: match profile.shared_async {
            SharedAsyncSetting::SharedAsyncChildren(children) => {
                memory_limit(children.recycle.above)
            }
            SharedAsyncSetting::NoSharedAsyncChildren {} => MemoryLimit::Off,
        },
        shared_thread: match profile.shared_thread {
            SharedThreadSetting::SharedThreadChildren(children) => {
                memory_limit(children.recycle.above)
            }
            SharedThreadSetting::NoSharedThreadChildren {} => MemoryLimit::Off,
        },
    }
}

/// Whether a worker of `layout` starts an isolated child on demand: it has
/// children, and none of them is isolated. Pure.
fn on_demand_slot_of(layout: ChildLayout) -> OnDemandSlot {
    match (layout.isolated, layout.shared_async + layout.shared_thread) {
        (0, 1..) => OnDemandSlot::LastSlot,
        (1.., _) | (0, 0) => OnDemandSlot::NoSlot,
    }
}

/// The claim plan of a worker of `profile`: a budget for each kind of child of
/// the profile, and for the isolated child that a worker with shared children
/// only starts on demand. Pure.
pub fn claim_plan_of(profile: &WorkerProfile) -> ClaimPlan {
    let layout = child_layout(profile);
    let plan = ClaimPlan::for_children(layout.isolated, layout.shared_async, layout.shared_thread);
    match on_demand_slot_of(layout) {
        OnDemandSlot::NoSlot => plan,
        OnDemandSlot::LastSlot => plan.with_isolated_on_demand(),
    }
}

/// The board of the slots of `layout`, with the slot of the on-demand child
/// when the worker has one, and the routes of `facts`.
fn board_of(layout: ChildLayout, facts: &PoolFacts) -> Arc<PoolBoard> {
    let board = PoolBoard::new(layout)
        .with_telemetry(facts.telemetry.clone())
        .with_notice_route(facts.notices.clone())
        .with_attempt_route(facts.attempts.clone())
        .with_seat_lease_bound(facts.seat_lease_bound)
        .with_wait_without_child(facts.wait_without_child);
    Arc::new(match on_demand_slot_of(layout) {
        OnDemandSlot::NoSlot => board,
        OnDemandSlot::LastSlot => board.with_on_demand_slot(),
    })
}

/// The CPUs of the worker and its children. `OWN_CORE` that the machine
/// cannot give fails the start before any child starts.
///
/// Errors: [`PlacementRefused`].
pub fn plan_placement(parent_cpu: ParentCpu) -> Result<CpuPlacement, PlacementRefused> {
    match parent_cpu {
        ParentCpu::Shared => Ok(CpuPlacement::SharedCpus),
        ParentCpu::OwnCore => plan_own_core().map(CpuPlacement::OwnCore),
    }
}

/// A count of the profile in the protocol's bound type. Both carry the same
/// bounds, so a value outside the protocol's is a defect.
fn protocol_count<T>(value: u32, convert: fn(u64) -> Option<T>, field: &str) -> T {
    match convert(u64::from(value)) {
        Some(converted) => converted,
        None => panic!("the profile's {field} {value} is outside the frame's bounds"),
    }
}

/// The child pool of a resolved pool of the profile. A pool whose
/// `min_size` is above its resolved `max_size` is a defect: the profile
/// check refuses it.
fn child_pool(resolved: Result<ResolvedPool, PoolMinAboveMax>) -> ChildPool {
    match resolved {
        Ok(pool) => ChildPool {
            min_size: protocol_count(pool.min_size().get(), PoolMinSize::new, "pool min_size"),
            max_size: protocol_count(pool.max_size().get(), PoolMaxSize::new, "pool max_size"),
            check: pool.pre_ping(),
        },
        Err(refused) => panic!(
            "a selected worker profile has a pool with min_size {} above max_size {}",
            refused.min_size.get(),
            refused.max_size.get()
        ),
    }
}

/// The first frame of a child of kind `child_kind`: the launch of the host,
/// and the database settings only for a worker that serves workflows.
/// Pure.
fn init_frame(launch: &ChildLaunch, child_kind: ChildKind, facts: &PoolFacts) -> InitFrame {
    InitFrame {
        program: launch.program.clone(),
        log_level: launch.log_level,
        database: match facts.workload {
            WorkerWorkloadKind::TasksOnly => None,
            WorkerWorkloadKind::WithWorkflows => Some(launch.database.clone()),
        },
        process_name: CHILD_PROCESS_NAME.to_owned(),
        child_kind,
        start_hook: launch.start_hook,
        stored_value_limit: facts.stored_value_limit,
        sends_and_starts: facts.sends_and_starts,
        notice_forwarding: match facts.workload {
            WorkerWorkloadKind::TasksOnly => NoticeForwarding::NotForwarded,
            WorkerWorkloadKind::WithWorkflows => launch.notice_forwarding,
        },
        ended_spans: launch.ended_spans.clone(),
        served_app: launch.served_app.clone(),
    }
}

/// The child kind of the isolated children of the profile, when it has
/// some.
fn isolated_kind(profile: &WorkerProfile) -> Option<ChildKind> {
    let IsolatedSetting::IsolatedChildren(children) = profile.isolated else {
        return None;
    };
    Some(ChildKind::Isolated(IsolatedChild {
        pool: child_pool(children.resolved_pool()),
    }))
}

/// The child kind of the shared async children of the profile, when it has
/// some.
fn shared_async_kind(profile: &WorkerProfile) -> Option<ChildKind> {
    let SharedAsyncSetting::SharedAsyncChildren(children) = profile.shared_async else {
        return None;
    };
    Some(ChildKind::SharedAsync(SharedAsyncChild {
        seats: protocol_count(children.seats.get(), AsyncSeats::new, "shared async seats"),
        pool: child_pool(children.resolved_pool()),
        executor_threads: protocol_count(
            children.resolved_executor_threads().get(),
            ExecutorThreads::new,
            "shared async executor threads",
        ),
        max_drain_time: drain_time_of(children.max_drain_time_micros),
        database_step_connections: protocol_count(
            children.database_step_connections.get(),
            DatabaseStepConnections::new,
            "shared async database_step_connections",
        ),
    }))
}

/// The child kind of the shared thread children of the profile, when it has
/// some.
fn shared_thread_kind(profile: &WorkerProfile) -> Option<ChildKind> {
    let SharedThreadSetting::SharedThreadChildren(children) = profile.shared_thread else {
        return None;
    };
    Some(ChildKind::SharedThread(SharedThreadChild {
        seats: protocol_count(
            children.seats.get(),
            ThreadSeats::new,
            "shared thread seats",
        ),
        pool: child_pool(children.resolved_pool()),
        recycle_above: memory_limit(children.recycle.above),
        max_drain_time: drain_time_of(children.max_drain_time_micros),
        database_step_connections: protocol_count(
            children.database_step_connections.get(),
            DatabaseStepConnections::new,
            "shared thread database_step_connections",
        ),
    }))
}

/// The drain time of a shared group of the profile, in the frame's type:
/// both hold every value from 1 ms up. Pure.
fn drain_time_of(max_drain_time_micros: NonZeroU64) -> MaxDrainTimeMicros {
    match MaxDrainTimeMicros::new(max_drain_time_micros.get()) {
        Some(drain) => drain,
        None => panic!(
            "the profile's max_drain_time_micros {max_drain_time_micros} is outside the frame's bounds"
        ),
    }
}

/// The fixed facts that every pool of the worker shares.
#[derive(Debug, Clone)]
pub struct PoolFacts {
    /// The id of the worker in `perennial_workers`, which every run frame
    /// carries.
    pub worker_id: i32,
    /// Tasks that may wait in one pool ([`pending_task_limit`]).
    pub pending_limit: NonZeroUsize,
    /// The CPUs of the worker and its children ([`plan_placement`]).
    pub placement: CpuPlacement,
    /// What the children serve: it decides whether a child opens a
    /// database pool.
    pub workload: WorkerWorkloadKind,
    /// Where the boots of the slots are told.
    pub telemetry: WorkerTelemetry,
    /// The registered stored value limit of the cluster, which every init
    /// frame carries.
    pub stored_value_limit: StoredValueLimitBytes,
    /// Whether the client that serves the worker runs the creating calls, which
    /// every init frame carries.
    pub sends_and_starts: SendsAndStarts,
    /// Where the `notice_events` frames of the children go.
    pub notices: NoticeRoute,
    /// Where the `attempt_call` frames of the children go.
    pub attempts: AttemptRoute,
    /// How long a lost child whose exit is not seen holds its occupants.
    pub seat_lease_bound: SeatLeaseBound,
    /// How long begun work waits in a pool with no serving child.
    pub wait_without_child: WaitWithoutChild,
}

/// The config of the isolated pool of the profile, when it has isolated
/// children (Python `_slot_pool_config`, `child_kind=IsolatedChild(...)`).
/// Pure.
fn isolated_pool_config(
    profile: &WorkerProfile,
    launch: &ChildLaunch,
    facts: &PoolFacts,
) -> Option<IsolatedPoolConfig> {
    let IsolatedSetting::IsolatedChildren(children) = profile.isolated else {
        return None;
    };
    let kind = isolated_kind(profile)?;
    Some(IsolatedPoolConfig {
        command: launch.command.clone(),
        init: init_frame(launch, kind, facts),
        worker_id: facts.worker_id,
        pending_limit: facts.pending_limit,
        tasks_per_child: task_limit(children.recycle.after),
        memory_per_child: memory_limit(children.recycle.above),
        child_cpus: facts.placement.child_cpus(),
        kill_wait: CHILD_KILL_WAIT,
    })
}

/// The config of the pool of the one isolated child that a worker with shared
/// children only starts on demand: the default pool of an isolated child, and
/// no recycle limit, because the child ends when no work waits for it. Pure.
fn on_demand_pool_config(launch: &ChildLaunch, facts: &PoolFacts) -> IsolatedPoolConfig {
    let kind = ChildKind::Isolated(IsolatedChild {
        pool: child_pool(IsolatedPoolSetting::default().resolved()),
    });
    IsolatedPoolConfig {
        command: launch.command.clone(),
        init: init_frame(launch, kind, facts),
        worker_id: facts.worker_id,
        pending_limit: facts.pending_limit,
        tasks_per_child: TaskLimit::Off,
        memory_per_child: MemoryLimit::Off,
        child_cpus: facts.placement.child_cpus(),
        kill_wait: CHILD_KILL_WAIT,
    }
}

/// The config of a shared pool of children of `kind` with the recycle
/// limits `tasks_per_child` and `memory_per_child`. Pure.
fn shared_pool_config(
    kind: ChildKind,
    recycle: (TaskLimitSetting, MemoryLimitSetting),
    launch: &ChildLaunch,
    facts: &PoolFacts,
) -> SharedPoolConfig {
    let (tasks_per_child, memory_per_child) = recycle;
    SharedPoolConfig {
        command: launch.command.clone(),
        init: init_frame(launch, kind, facts),
        worker_id: facts.worker_id,
        pending_limit: facts.pending_limit,
        tasks_per_child: task_limit(tasks_per_child),
        memory_per_child: memory_limit(memory_per_child),
        child_cpus: facts.placement.child_cpus(),
        kill_wait: CHILD_KILL_WAIT,
    }
}

/// The config of the shared async pool of the profile, when it has shared
/// async children. Pure.
fn shared_async_pool_config(
    profile: &WorkerProfile,
    launch: &ChildLaunch,
    facts: &PoolFacts,
) -> Option<SharedPoolConfig> {
    let SharedAsyncSetting::SharedAsyncChildren(children) = profile.shared_async else {
        return None;
    };
    let kind = shared_async_kind(profile)?;
    let recycle = (children.recycle.after, children.recycle.above);
    Some(shared_pool_config(kind, recycle, launch, facts))
}

/// The config of the shared thread pool of the profile, when it has shared
/// thread children. Pure.
fn shared_thread_pool_config(
    profile: &WorkerProfile,
    launch: &ChildLaunch,
    facts: &PoolFacts,
) -> Option<SharedPoolConfig> {
    let SharedThreadSetting::SharedThreadChildren(children) = profile.shared_thread else {
        return None;
    };
    let kind = shared_thread_kind(profile)?;
    let recycle = (children.recycle.after, children.recycle.above);
    Some(shared_pool_config(kind, recycle, launch, facts))
}

/// The seats of one child of each shared kind (0 for a kind with no
/// children).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeatsPerChild {
    pub shared_async: u32,
    pub shared_thread: u32,
}

impl SeatsPerChild {
    /// The seats of each shared kind of `profile`. Pure.
    pub fn of_profile(profile: &WorkerProfile) -> Self {
        Self {
            shared_async: match profile.shared_async {
                SharedAsyncSetting::SharedAsyncChildren(children) => children.seats.get(),
                SharedAsyncSetting::NoSharedAsyncChildren {} => 0,
            },
            shared_thread: match profile.shared_thread {
                SharedThreadSetting::SharedThreadChildren(children) => children.seats.get(),
                SharedThreadSetting::NoSharedThreadChildren {} => 0,
            },
        }
    }
}

/// A read view of the slots of a worker: its board and the seats of each
/// shared child. The claim loop and the snapshot loop read it; clones share
/// the board.
#[derive(Clone)]
pub struct ChildrenView {
    board: Arc<PoolBoard>,
    seats: SeatsPerChild,
}

impl ChildrenView {
    /// The service state of every slot, for the claim plan of the worker
    /// ([`PoolService::plan`]): an isolated slot counts unless it is down; a
    /// shared slot counts its seats while it boots, serves or retires, the
    /// runs of a closing child, nothing when down, and the runs of the child
    /// that drains beside its child.
    ///
    /// The slot of an on-demand child is no declared slot: it is not in it.
    pub fn service(&self) -> PoolService {
        let shared = |class: ExecutionMode, seats: u32| -> Vec<SharedSlotService> {
            self.board
                .slot_children_of(class)
                .iter()
                .map(|children| SharedSlotService {
                    service: children.phase.service(),
                    seats,
                    draining: children.draining_seats(),
                })
                .collect()
        };
        PoolService {
            isolated: match self.board.on_demand_slot() {
                OnDemandSlot::LastSlot => Vec::new(),
                OnDemandSlot::NoSlot => self
                    .board
                    .phases_of(ExecutionMode::Isolated)
                    .iter()
                    .map(SlotPhase::service)
                    .collect(),
            },
            shared_async: shared(ExecutionMode::SharedAsync, self.seats.shared_async),
            shared_thread: shared(ExecutionMode::SharedThread, self.seats.shared_thread),
        }
    }

    /// The claim plan of the worker: a budget for each kind of its declared
    /// slots, and for its on-demand child.
    pub fn plan(&self) -> ClaimPlan {
        let declared = self.service().plan();
        match self.board.on_demand_slot() {
            OnDemandSlot::NoSlot => declared,
            OnDemandSlot::LastSlot => declared.with_isolated_on_demand(),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Every slot that is down, with its board index (Python `_down_slots`).
    pub fn down_slots(&self) -> Vec<(usize, DownState)> {
        self.board.down_slots()
    }

    #[cfg(any(test, feature = "test-support"))]
    /// The last RSS reading of the child of each slot that has one, in slot
    /// order: the ready frame of the child, then each result frame.
    pub fn child_rss(&self) -> Vec<ChildRss> {
        self.board.child_rss()
    }

    #[cfg(any(test, feature = "test-support"))]
    /// The kind of the children of the slot at board index `slot`, an index
    /// of [`ChildrenView::down_slots`].
    pub fn kind_of(&self, slot: usize) -> ExecutionMode {
        self.board.class_of(slot)
    }

    /// What the worker snapshot reads from the slots: the seats of each kind
    /// and those out of service, the down slots, and the child processes,
    /// each with its occupants. A slot with no child (booting, retiring or
    /// down) has no child fact of its own; a killed child whose exit is not
    /// seen keeps one. An on-demand child takes the place of a shared seat, so
    /// its slot declares no seat.
    pub fn board_facts(&self) -> BoardFacts {
        let now = SnapshotClock::now();
        let mut facts = BoardFacts::default();
        for mode in ExecutionMode::ALL {
            let seats_per_child = match mode {
                ExecutionMode::Isolated => match self.board.on_demand_slot() {
                    OnDemandSlot::NoSlot => 1,
                    OnDemandSlot::LastSlot => 0,
                },
                ExecutionMode::SharedAsync => self.seats.shared_async,
                ExecutionMode::SharedThread => self.seats.shared_thread,
            };
            for slot in self.board.slot_children_of(mode) {
                facts.seats = facts.seats.plus(mode, seats_per_child);
                if is_out_of_service(&slot) {
                    facts.seats_down = facts.seats_down.plus(mode, seats_per_child);
                }
                match slot.phase {
                    SlotPhase::Down(_) => facts.slots_down = facts.slots_down.plus(mode, 1),
                    SlotPhase::NoChildNeeded | SlotPhase::Booting | SlotPhase::Retiring => {}
                    SlotPhase::Serving { pid, runs } => {
                        facts.push_child(pid, mode, SnapshotChild::Serving { runs });
                    }
                    SlotPhase::Closing { pid, runs } => {
                        facts.push_child(pid, mode, SnapshotChild::Closing { runs });
                    }
                }
                for child in &slot.killed {
                    let killed = SnapshotChild::Killed {
                        runs: child.runs,
                        stuck: child.stuck,
                    };
                    facts.push_child(child.pid, mode, killed);
                }
                for child in &slot.draining {
                    match child {
                        DrainingChild::NoChild => {}
                        DrainingChild::Closing { pid, runs } => {
                            facts.push_child(*pid, mode, SnapshotChild::Closing { runs: *runs });
                        }
                        DrainingChild::Draining {
                            pid,
                            runs,
                            stuck,
                            clock,
                        } => {
                            let draining = SnapshotChild::Draining {
                                runs: *runs,
                                stuck: *stuck,
                                clock: now.wall_clock_of(*clock),
                            };
                            facts.push_child(*pid, mode, draining);
                        }
                    }
                }
            }
        }
        facts
    }
}

/// Whether the seats of `slot` are out of service: the slot is down, or it
/// has no child to serve beside a child that drains or that was killed with
/// its exit not seen. A slot between two children, or in its first boot, is in
/// service. Pure.
fn is_out_of_service(slot: &SlotChildren) -> bool {
    match slot.phase {
        SlotPhase::Down(_) => true,
        SlotPhase::Booting | SlotPhase::Retiring => {
            !(slot.draining.is_empty() && slot.killed.is_empty())
        }
        SlotPhase::NoChildNeeded | SlotPhase::Serving { .. } | SlotPhase::Closing { .. } => false,
    }
}

/// What the worker snapshot reads from the slots ([`ChildrenView::board_facts`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BoardFacts {
    /// The seats that the worker declares, by kind: the seats of every slot.
    pub seats: ClassCounts,
    /// The seats of them that are out of service, by kind.
    pub seats_down: ClassCounts,
    /// The slots that are down, by kind.
    pub slots_down: ClassCounts,
    /// The child processes, in slot order.
    pub children: Vec<ChildProcessFact>,
}

/// A child process with a slot, as the snapshot writes it: each state with
/// its own facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SnapshotChild {
    /// It serves its slot with `runs` occupants; none of them is stuck, for a
    /// child with a stuck occupant drains.
    Serving { runs: u32 },
    /// It is closed and its `runs` occupants are finishing: no drain clock.
    Closing { runs: u32 },
    /// It is closed, with `runs` occupants of which `stuck` are stuck, and
    /// its drain clock `clock` runs.
    Draining {
        runs: u32,
        stuck: u32,
        clock: ChildDrainClock,
    },
    /// The worker killed it and its exit was not seen, with `runs` occupants
    /// of which `stuck` were stuck.
    Killed { runs: u32, stuck: u32 },
}

/// The monotonic clock and the wall clock, read together once for a
/// snapshot: a time that the worker keeps on the monotonic clock (a drain clock
/// of the board, the loss of a LISTEN) is written in wall-clock time against
/// this pair.
#[derive(Debug, Clone, Copy)]
pub(super) struct SnapshotClock {
    monotonic: tokio::time::Instant,
    wall: DateTime<Utc>,
}

impl SnapshotClock {
    pub(super) fn now() -> Self {
        Self {
            monotonic: tokio::time::Instant::now(),
            wall: Utc::now(),
        }
    }

    /// The running drain clock `clock` in wall-clock time. Pure.
    fn wall_clock_of(self, clock: DrainClockRun) -> ChildDrainClock {
        ChildDrainClock::Running {
            started_at: self.wall_time_of(clock.started_at),
            deadline: self.wall_time_of(clock.kill_at),
        }
    }

    /// The wall-clock time of the monotonic instant `instant`. Pure.
    ///
    /// # Panics
    ///
    /// When `instant` is so far from this snapshot that the wall clock
    /// cannot hold it: an instant of this process is not before its start, and
    /// one of a drain clock is at most a `max_drain_time` ahead, far within the
    /// range.
    pub(super) fn wall_time_of(self, instant: tokio::time::Instant) -> DateTime<Utc> {
        let wall = match instant.checked_duration_since(self.monotonic) {
            Some(ahead) => chrono::TimeDelta::from_std(ahead)
                .ok()
                .and_then(|ahead| self.wall.checked_add_signed(ahead)),
            None => chrono::TimeDelta::from_std(self.monotonic.duration_since(instant))
                .ok()
                .and_then(|behind| self.wall.checked_sub_signed(behind)),
        };
        wall.unwrap_or_else(|| {
            panic!(
                "the instant {instant:?} is too far from the snapshot at {:?} ({}) \
                 for a wall-clock time",
                self.monotonic, self.wall
            )
        })
    }
}

impl BoardFacts {
    /// The seats in service, by kind: the declared seats less the ones out of
    /// service. Pure.
    pub fn seats_in_service(&self) -> ClassCounts {
        ExecutionMode::ALL
            .into_iter()
            .fold(ClassCounts::default(), |counts, mode| {
                let down = self.seats_down.of(mode);
                counts.plus(mode, self.seats.of(mode).saturating_sub(down))
            })
    }

    fn push_child(&mut self, pid: ProcessId, mode: ExecutionMode, child: SnapshotChild) {
        let (state, runs, stuck, drain) = match child {
            SnapshotChild::Serving { runs } => {
                (ChildState::Serving, runs, 0, ChildDrainClock::NoDrainClock)
            }
            SnapshotChild::Killed { runs, stuck } => (
                ChildState::Killed,
                runs,
                stuck,
                ChildDrainClock::NoDrainClock,
            ),
            SnapshotChild::Closing { runs } => {
                (ChildState::Closing, runs, 0, ChildDrainClock::NoDrainClock)
            }
            SnapshotChild::Draining { runs, stuck, clock } => {
                (ChildState::Draining, runs, stuck, clock)
            }
        };
        self.children.push(ChildProcessFact {
            pid: i32::try_from(pid.get()).unwrap_or(i32::MAX),
            mode,
            state,
            occupants: i16::try_from(runs).unwrap_or(i16::MAX),
            stuck: i16::try_from(stuck).unwrap_or(i16::MAX),
            drain,
        });
    }
}

/// What the stop of the pools did: the worst report of any pool, with the
/// tasks that the drain deadline killed in every pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildrenStopped {
    pub report: PoolStopReport,
}

/// The seats of a worker that run its wake-ups: the pool of each kind of
/// child that the profile has. A wake-up goes to the pool of the budget
/// that claimed it, or to a fresh isolated child.
#[derive(Clone)]
pub struct WakeUpSeats {
    isolated: Option<IsolatedWakeUpSeats>,
    shared_async: Option<SharedWakeUpSeats>,
    shared_thread: Option<SharedWakeUpSeats>,
}

impl WakeUpSeats {
    /// Queues the fresh-process confirmation `begin`, claimed and not begun,
    /// on the isolated pool: its slot begins it on a fresh child once that
    /// child is ready. A worker with no isolated pool takes none:
    /// `NotDispatched(NoChildOfItsKind)`, and the confirmation stays not
    /// begun.
    pub fn submit_confirmation(&self, begin: BeginOnReady) -> SubmittedWakeUp {
        match &self.isolated {
            Some(seats) => seats.submit_confirmation(begin),
            None => SubmittedWakeUp::NotDispatched(NotRunCause::NoChildOfItsKind),
        }
    }

    /// Queues the begun wake-up `frame` that the budget `budget` claimed:
    /// on a fresh isolated child when `child` asks for one, else on a seat
    /// of the pool of the budget. Its end comes on the receiver of
    /// [`SubmittedWakeUp::Queued`], exactly once. A pool that the profile
    /// does not have takes none: `NotDispatched(NoChildOfItsKind)`.
    pub fn submit(
        &self,
        budget: ExecutionMode,
        frame: WakeUpFrame,
        child: ChildOfRun,
    ) -> SubmittedWakeUp {
        let not_served = SubmittedWakeUp::NotDispatched(NotRunCause::NoChildOfItsKind);
        match (child, budget) {
            (ChildOfRun::FreshChild, _) | (ChildOfRun::AnyChild, ExecutionMode::Isolated) => {
                match &self.isolated {
                    Some(seats) => seats.submit(frame, child),
                    None => not_served,
                }
            }
            (ChildOfRun::AnyChild, ExecutionMode::SharedAsync) => match &self.shared_async {
                Some(seats) => seats.submit(frame),
                None => not_served,
            },
            (ChildOfRun::AnyChild, ExecutionMode::SharedThread) => match &self.shared_thread {
                Some(seats) => seats.submit(frame),
                None => not_served,
            },
        }
    }
}

/// The isolated child that a worker with shared children only starts on demand:
/// its pool of one slot and its seat.
#[derive(Clone)]
pub struct OnDemandIsolated {
    pool: IsolatedPool,
    seat: Arc<OnDemandSeat>,
}

impl OnDemandIsolated {
    /// Starts the slot of the child on `board`, with no process: the child
    /// starts when work waits for it. A child that holds a dispatch or a wake-up
    /// registers it in `registries`.
    fn start(
        config: IsolatedPoolConfig,
        board: &Arc<PoolBoard>,
        spawner: &SpawnerHandle,
        registries: (LiveDispatches, LiveWakeUps),
    ) -> Self {
        let seat = Arc::new(OnDemandSeat::default());
        let pool = IsolatedPool::start_on_demand(
            config,
            Arc::clone(board),
            spawner.clone(),
            registries,
            Arc::clone(&seat),
        );
        Self { pool, seat }
    }

    /// When the claim loop looks at the isolated routes, and what the seat
    /// keeps.
    pub fn seat(&self) -> &OnDemandSeat {
        &self.seat
    }

    /// A look found work on an isolated route.
    pub fn work_waits(&self) -> WaitingWork {
        self.seat.work_waits()
    }

    /// A look found no work on an isolated route: the idle child ends.
    pub fn no_work_waits(&self) {
        self.seat.no_work_waits(self.pool.on_demand_child());
    }
}

/// The pools of a worker on one board, and the registry of the dispatches
/// that their children hold. Clones share the pools; the worker stops them
/// once every loop that dispatches through them ended.
#[derive(Clone)]
pub struct WorkerChildren {
    board: Arc<PoolBoard>,
    view: ChildrenView,
    placement: CpuPlacement,
    limits: BaselineLimits,
    isolated: Option<IsolatedPool>,
    shared_async: Option<SharedPool>,
    shared_thread: Option<SharedPool>,
    /// The seat of the on-demand child, whose pool is then `isolated`.
    on_demand: Option<OnDemandIsolated>,
}

impl WorkerChildren {
    /// Starts one pool per kind of child of `profile` on a new board, on the
    /// current runtime, through `spawner`. Each slot boots its child at
    /// once; [`WorkerChildren::wait_first_generation`] waits for them.
    /// A child that holds a dispatch registers it in `live`, where the
    /// cancel router finds it; a child that holds a wake-up registers it in
    /// `wake_ups`, where the beats renew its lease.
    pub fn start(
        profile: &WorkerProfile,
        launch: &ChildLaunch,
        facts: &PoolFacts,
        spawner: &SpawnerHandle,
        live: &LiveDispatches,
        wake_ups: &LiveWakeUps,
    ) -> Self {
        let layout = child_layout(profile);
        let board = board_of(layout, facts);
        let isolated = isolated_pool_config(profile, launch, facts).map(|config| {
            IsolatedPool::start_with_wake_ups(
                config,
                Arc::clone(&board),
                spawner.clone(),
                live.clone(),
                wake_ups.clone(),
            )
        });
        let on_demand = match board.on_demand_slot() {
            OnDemandSlot::NoSlot => None,
            OnDemandSlot::LastSlot => Some(OnDemandIsolated::start(
                on_demand_pool_config(launch, facts),
                &board,
                spawner,
                (live.clone(), wake_ups.clone()),
            )),
        };
        let isolated = isolated.or_else(|| on_demand.as_ref().map(|child| child.pool.clone()));
        let shared_async = shared_async_pool_config(profile, launch, facts).map(|config| {
            SharedPool::start_with_wake_ups(
                config,
                Arc::clone(&board),
                spawner.clone(),
                live.clone(),
                wake_ups.clone(),
            )
        });
        let shared_thread = shared_thread_pool_config(profile, launch, facts).map(|config| {
            SharedPool::start_with_wake_ups(
                config,
                Arc::clone(&board),
                spawner.clone(),
                live.clone(),
                wake_ups.clone(),
            )
        });
        Self {
            view: ChildrenView {
                board: Arc::clone(&board),
                seats: SeatsPerChild::of_profile(profile),
            },
            board,
            placement: facts.placement.clone(),
            limits: baseline_limits(profile),
            isolated,
            shared_async,
            shared_thread,
            on_demand,
        }
    }

    /// The isolated child that the worker starts on demand; none for a worker
    /// with isolated children.
    pub fn on_demand(&self) -> Option<&OnDemandIsolated> {
        self.on_demand.as_ref()
    }

    /// Waits for the first child of every slot, places the threads of the
    /// worker process `threads` by the placement of the pools, then runs the
    /// memory baseline guard of each kind ([`start_children`]).
    ///
    /// Errors: [`ChildrenStartFailed`]: the pools failed, the worker could
    /// not be placed, or a baseline is at or above the limit of its kind.
    /// The pools keep running; the caller stops them.
    pub async fn wait_first_generation(
        &self,
        threads: &WorkerThreads,
    ) -> Result<ChildrenStart, ChildrenStartFailed> {
        start_children(&self.board, &self.placement, threads, &self.limits).await
    }

    /// Waits until the children cannot serve on, and returns why
    /// ([`children_failure_while_serving`]). It waits forever while they
    /// serve. The pools keep running; the caller stops them.
    pub async fn failed_while_serving(&self) -> ChildrenServeFailed {
        children_failure_while_serving(&self.board, &self.limits).await
    }

    /// The CPUs of a child that the worker adds to its placement (the
    /// handler child).
    pub fn child_cpus(&self) -> ChildCpus {
        self.placement.child_cpus()
    }

    /// A read view of the slots, for the claim plan and the snapshot.
    pub fn view(&self) -> ChildrenView {
        self.view.clone()
    }

    /// The board of every slot: the first generation, the pool failure and
    /// the stop.
    pub fn board(&self) -> &Arc<PoolBoard> {
        &self.board
    }

    /// The children or seats of each kind that take a task at once (Python
    /// `Worker._free_children`): the isolated children that wait for a task
    /// and the free seats of the open shared children, less the runs of the
    /// closed shared children and the tasks that wait for one. A kind with no pool has 0. Each pool is read under its
    /// own lock. A worker with an on-demand child gives the isolated place and
    /// the shared seats that its seat leaves ([`OnDemandSeat::capacity`]).
    pub fn free_capacity(&self) -> FreeCapacity {
        let free = self.free_of_pools();
        match &self.on_demand {
            None => free,
            Some(on_demand) => on_demand
                .seat
                .capacity(free, on_demand.pool.on_demand_child()),
        }
    }

    /// Starts the on-demand child when work waits for it and a shared seat is
    /// free: the child takes the place of that seat. Nothing for a worker with
    /// isolated children.
    pub fn start_on_demand_child_in_a_free_seat(&self) {
        if let Some(on_demand) = &self.on_demand {
            on_demand
                .seat
                .start_in_place_of_a_seat(self.free_of_pools());
        }
    }

    /// The free places of each pool, each read under its own lock.
    fn free_of_pools(&self) -> FreeCapacity {
        FreeCapacity {
            isolated: self.isolated.as_ref().map_or(0, IsolatedPool::free_slots),
            shared_async: self.shared_async.as_ref().map_or(0, SharedPool::free_seats),
            shared_thread: self
                .shared_thread
                .as_ref()
                .map_or(0, SharedPool::free_seats),
        }
    }

    /// The tasks that wait in the pools with no free seat for them: the
    /// tasks that the worker claimed ahead of its free seats, summed over
    /// its pools. Each pool is read under its own lock.
    pub fn tasks_claimed_ahead(&self) -> u32 {
        let isolated = self
            .isolated
            .as_ref()
            .map_or(0, IsolatedPool::waiting_past_free_slots);
        let shared = [&self.shared_async, &self.shared_thread]
            .into_iter()
            .flatten()
            .map(SharedPool::waiting_past_free_seats)
            .fold(0_u32, u32::saturating_add);
        isolated.saturating_add(shared)
    }

    /// The occupants that wait in the pool of `budget` with no free seat
    /// for them; 0 for a budget with no pool.
    pub fn waiting_past_free_of(&self, budget: ExecutionMode) -> u32 {
        match budget {
            ExecutionMode::Isolated => self
                .isolated
                .as_ref()
                .map_or(0, IsolatedPool::waiting_past_free_slots),
            ExecutionMode::SharedAsync => self
                .shared_async
                .as_ref()
                .map_or(0, SharedPool::waiting_past_free_seats),
            ExecutionMode::SharedThread => self
                .shared_thread
                .as_ref()
                .map_or(0, SharedPool::waiting_past_free_seats),
        }
    }

    /// Routes one claimed attempt (Python `_dispatch_one`) and submits it to
    /// the pool of its kind; `watch` is told when a child takes it. An
    /// attempt that must run alone in a fresh child ([`ChildOfRun::FreshChild`])
    /// goes to the isolated pool whatever its class, as an isolated run of
    /// its options. The end of the attempt comes on the receiver of
    /// [`Submitted::Queued`], exactly once. An attempt of a class this
    /// worker does not serve, or a route to a kind with no pool, never
    /// reaches a child: `NotDispatched(NoChildOfItsKind)`, and `watch` drops
    /// untold.
    pub fn submit_watched(
        &self,
        claimed: Claimed,
        child: ChildOfRun,
        watch: PlacementWatch,
    ) -> Submitted {
        let Claimed { task, input } = claimed;
        let class = match child {
            ChildOfRun::AnyChild => task.execution,
            ChildOfRun::FreshChild => ExecutionMode::Isolated,
        };
        let route = match dispatch_route(class, self.view.plan(), &task.options) {
            Ok(route) => route,
            Err(unserved) => {
                let log = task.log();
                tracing::error!(
                    task_run_id = %task.task_id,
                    attempt = log.attempt.get(),
                    workflow_run_id = log.step.run_field(),
                    step_seq = log.step.seq_field(),
                    trace_id = log.trace_id.log_field(),
                    "{unserved}; the attempt goes back to the queue"
                );
                return Submitted::NotDispatched(NotRunCause::NoChildOfItsKind);
            }
        };
        match (
            route,
            &self.isolated,
            &self.shared_async,
            &self.shared_thread,
        ) {
            (
                DispatchRoute::Isolated {
                    work,
                    deadline,
                    cancel_stop,
                },
                Some(pool),
                _,
                _,
            ) => pool.submit_watched(
                &task,
                input,
                IsolatedRunPlan {
                    work,
                    deadline,
                    cancel_stop,
                    child,
                },
                watch,
            ),
            (DispatchRoute::SharedAsync(work), _, Some(pool), _) => {
                pool.submit_watched(&task, input, work, watch)
            }
            (DispatchRoute::SharedThread(work), _, _, Some(pool)) => {
                pool.submit_watched(&task, input, work, watch)
            }
            (
                DispatchRoute::Isolated { .. }
                | DispatchRoute::SharedAsync(_)
                | DispatchRoute::SharedThread(_),
                _,
                _,
                _,
            ) => Submitted::NotDispatched(NotRunCause::NoChildOfItsKind),
        }
    }

    /// Submits the task confirmation `run` (the retry of an attempt lost in
    /// a reused child, claimed and not begun) to the isolated pool, whose
    /// slot begins it on a fresh child once that child is ready, as an
    /// isolated run of its stored options; `watch` is told when the child
    /// takes it. A worker with no isolated pool, or whose plan serves no
    /// isolated class, never begins it: `NotDispatched(NoChildOfItsKind)`.
    pub fn submit_confirmation_watched(
        &self,
        run: AttemptConfirmationRun,
        watch: PlacementWatch,
    ) -> Submitted {
        let route = dispatch_route(ExecutionMode::Isolated, self.view.plan(), &run.options);
        match (route, &self.isolated) {
            (
                Ok(DispatchRoute::Isolated {
                    work,
                    deadline,
                    cancel_stop,
                }),
                Some(pool),
            ) => {
                let plan = IsolatedRunPlan {
                    work,
                    deadline,
                    cancel_stop,
                    child: ChildOfRun::FreshChild,
                };
                pool.submit_confirmation_watched(run, plan, watch)
            }
            (
                Ok(
                    DispatchRoute::Isolated { .. }
                    | DispatchRoute::SharedAsync(_)
                    | DispatchRoute::SharedThread(_),
                )
                | Err(_),
                _,
            ) => Submitted::NotDispatched(NotRunCause::NoChildOfItsKind),
        }
    }

    /// The seats that run the wake-ups of this worker: every pool, each
    /// for the wake-ups that its budget claims.
    pub fn wake_up_seats(&self) -> WakeUpSeats {
        WakeUpSeats {
            isolated: self.isolated.as_ref().map(IsolatedPool::wake_up_seats),
            shared_async: self.shared_async.as_ref().map(SharedPool::wake_up_seats),
            shared_thread: self.shared_thread.as_ref().map(SharedPool::wake_up_seats),
        }
    }

    /// Stops every pool with `drain_timeout` (Python `SlotPool.stop`): no
    /// new task; waiting tasks end `NotDispatched(PoolStopping)`; running
    /// tasks get until the drain timeout, then their children are killed.
    /// The pools stop together, on the one drain deadline of the board; the
    /// stop ends within `drain_timeout` plus the bound of a pool stop past
    /// its drain deadline.
    pub async fn stop(self, drain_timeout: Duration) -> ChildrenStopped {
        let WorkerChildren {
            board,
            isolated,
            shared_async,
            shared_thread,
            ..
        } = self;
        board.begin_stop();
        let isolated = async move {
            match isolated {
                Some(pool) => pool.stop(drain_timeout).await,
                None => PoolStopReport::Drained,
            }
        };
        let shared_async = stop_shared(shared_async, drain_timeout);
        let shared_thread = stop_shared(shared_thread, drain_timeout);
        let (isolated, shared_async, shared_thread) =
            tokio::join!(isolated, shared_async, shared_thread);
        ChildrenStopped {
            report: join_stop_reports([isolated, shared_async, shared_thread]),
        }
    }
}

/// Stops the shared pool `pool` with `drain_timeout`; a kind with no pool
/// is drained.
async fn stop_shared(pool: Option<SharedPool>, drain_timeout: Duration) -> PoolStopReport {
    match pool {
        Some(pool) => pool.stop(drain_timeout).await,
        None => PoolStopReport::Drained,
    }
}

/// How far the stop of one pool went, worst last.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum StopReach {
    Drained,
    Killed,
    Aborted,
}

/// One report for the pools: the worst of `reports`, with the killed tasks
/// of every pool in pool order. Pure.
fn join_stop_reports(reports: [PoolStopReport; 3]) -> PoolStopReport {
    let mut reach = StopReach::Drained;
    let mut killed: Vec<Uuid> = Vec::new();
    for report in reports {
        let (pool_reach, pool_killed) = match report {
            PoolStopReport::Drained => (StopReach::Drained, Vec::new()),
            PoolStopReport::KilledAtDrainDeadline { killed } => (StopReach::Killed, killed),
            PoolStopReport::AbortedAfterDrain { killed } => (StopReach::Aborted, killed),
        };
        reach = reach.max(pool_reach);
        killed.extend(pool_killed);
    }
    match reach {
        StopReach::Drained => PoolStopReport::Drained,
        StopReach::Killed => PoolStopReport::KilledAtDrainDeadline { killed },
        StopReach::Aborted => PoolStopReport::AbortedAfterDrain { killed },
    }
}

/// The end of one submitted attempt: the end the pool sent, or at once for
/// an attempt that never reached a child.
pub async fn attempt_end(submitted: Submitted) -> AttemptEnd {
    match submitted {
        Submitted::NotDispatched(cause) => AttemptEnd::NotDispatched(cause),
        Submitted::Queued(receiver) => receive_end(receiver).await,
    }
}

/// Every answer sends one end, from its drop when the slot ends without one,
/// so a closed channel with no end is a defect.
async fn receive_end(receiver: oneshot::Receiver<AttemptEnd>) -> AttemptEnd {
    match receiver.await {
        Ok(end) => end,
        Err(closed) => panic!("a submitted attempt got no end from its pool: {closed}"),
    }
}
