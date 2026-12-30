//! The pool of isolated children: the FIFO of tasks and wake-ups (the seat
//! occupants), the answer of each, and the stop. The state of each slot, the failure and the stop live on
//! the [`PoolBoard`], which every pool of the worker shares.

use std::collections::{BTreeMap, VecDeque};
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::{oneshot, watch, Notify};
use tokio::task::JoinSet;
use tokio::time::Instant;
use uuid::Uuid;

use super::attempt_begin::{AttemptBeginOnReady, AttemptConfirmationRun};
use super::board::{PoolBoard, PoolHealth, SlotPhase};
#[cfg(any(test, feature = "test-support"))]
use super::budgets::SlotService;
use super::defects::run_slot_task;
use super::dispatch::{AttemptEnd, AttemptLog, ClaimedTask, NotRunCause};
use super::isolated::run_slot;
use super::on_demand::{OnDemandChild, OnDemandSeat};
use super::route::{IsolatedCancelStop, IsolatedDeadline};
use super::wake_up_end::{BeginOnReady, SubmittedWakeUp, WakeUpAnswer, WakeUpEnd, WakeUpWork};
use crate::worker::cancel_router::{HeldChildControl, LiveDispatches, LiveWakeUps, SeatLease};
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::protocol::{
    InitFrame, IsolatedWork, ProcessId, RunFrame, TaskInputText, WakeUpFrame,
};
use crate::worker::executor::supervisor::{
    ChildChannel, ChildId, ChildSource, ExitState, LeaseRenewal, RunLeaseLine, SpawnerHandle,
    WorkerKillMark, CHILD_KILL_WAIT, FRAME_WRITE_BOUND,
};
use crate::worker::held_ends::{EndHandOver, EndSubject, HandOverSlotGuard, HeldEnds};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::OutputLimit;
use perennial_core_model::events::QueueName;

/// Monotonic + wall-clock timestamp recorded when a claim result was read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimRead {
    pub at: Instant,
    pub wall: DateTime<Utc>,
}

impl ClaimRead {
    pub fn now() -> Self {
        Self {
            at: Instant::now(),
            wall: Utc::now(),
        }
    }
}

/// Bridge implementing [`HeldChildControl`] for an active [`ChildChannel`].
#[derive(Clone)]
pub(super) struct SlotHeldChild {
    id: ChildId,
    pid: ProcessId,
    spawner: SpawnerHandle,
    kill_mark: WorkerKillMark,
    run_lease_line: RunLeaseLine,
    runtime: tokio::runtime::Handle,
}

impl SlotHeldChild {
    pub(super) fn of(channel: &ChildChannel, spawner: &SpawnerHandle) -> Arc<dyn HeldChildControl> {
        Arc::new(Self {
            id: channel.id(),
            pid: channel.pid(),
            spawner: spawner.clone(),
            kill_mark: channel.kill_mark(),
            run_lease_line: channel.run_lease_line(),
            runtime: tokio::runtime::Handle::current(),
        })
    }
}

impl SlotHeldChild {
    /// Sends the child the time that `lease` has left once the line to the
    /// child is held; the write is bounded by `write_bound`
    /// ([`FRAME_WRITE_BOUND`] in a worker).
    ///
    /// A child that does not take the frame in that time is killed: a part of
    /// the frame can be on its socket, so no later frame can reach it. The
    /// loss reads as a death of the child, as for a run frame that it does
    /// not take, not as a kill at the stop of the worker.
    async fn renew_seat_lease(&self, lease: SeatLease, write_bound: Duration) {
        let lease_now = || lease.run_lease_at(std::time::Instant::now());
        match self.run_lease_line.renew(lease_now, write_bound).await {
            LeaseRenewal::Sent | LeaseRenewal::ChildGone => {}
            LeaseRenewal::LineBusy => tracing::debug!(
                pid = self.pid.get(),
                "the seat lease of a child was not renewed: its slot holds the socket of the \
                 child; the next beat renews it",
            ),
            LeaseRenewal::WriteFailed(kind) => tracing::debug!(
                pid = self.pid.get(),
                error = ?kind,
                "the seat lease of a child was not renewed: its socket is closed ({kind:?})",
            ),
            LeaseRenewal::WriteStalled => {
                tracing::error!(
                    pid = self.pid.get(),
                    "a child did not take its seat lease frame in time; killing it",
                );
                match self.spawner.request_kill(self.id) {
                    // The answer only feeds a log; the slot sees the loss.
                    Ok(_answer) => {}
                    Err(refused) => tracing::error!(
                        pid = self.pid.get(),
                        refused = ?refused,
                        "cannot kill a child that did not take its seat lease frame",
                    ),
                }
            }
        }
    }
}

impl HeldChildControl for SlotHeldChild {
    fn update_seat_lease(&self, lease: SeatLease) {
        let child = self.clone();
        drop(self.runtime.spawn(async move {
            child.renew_seat_lease(lease, FRAME_WRITE_BOUND).await;
        }));
    }

    fn kill_for_self_stop(&self) -> bool {
        self.kill_mark.mark();
        self.spawner.request_kill(self.id).is_ok()
    }

    #[cfg(any(test, feature = "test-support"))]
    fn pid(&self) -> Option<ProcessId> {
        Some(self.pid)
    }
}

/// After the drain deadline kills the busy children, the slot tasks get
/// this long more before they are aborted: the wait for a killed child.
pub(super) const AFTER_DRAIN_KILL_WAIT: Duration = CHILD_KILL_WAIT;

/// The longest a pool stop takes past its drain timeout ([`stop_slots`]):
/// the wait for the slots after the drain deadline killed their children,
/// then the wait after their abort, [`AFTER_DRAIN_KILL_WAIT`] each.
pub(crate) const POOL_STOP_AFTER_DRAIN_DEADLINE: Duration = AFTER_DRAIN_KILL_WAIT.saturating_mul(2);

/// Recycle a child after this many tasks (per seat for a shared child).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskLimit {
    Off,
    After(NonZeroU64),
}

/// The fixed facts of an isolated pool. The number of its slots is on the
/// board.
#[derive(Debug, Clone)]
pub struct IsolatedPoolConfig {
    /// The program of each child. The spawner appends the socket descriptor
    /// and the worker pid.
    pub command: ChildCommand,
    /// The first frame of each child; its kind is isolated.
    pub init: InitFrame,
    pub worker_id: i32,
    /// Tasks that wait for a slot, at most (Python: `2 * max(seats +
    /// prefetch, max_claim_per_worker)`).
    pub pending_limit: NonZeroUsize,
    pub tasks_per_child: TaskLimit,
    pub memory_per_child: MemoryLimit,
    /// The CPUs of each child, set before its init frame.
    pub child_cpus: ChildCpus,
    /// The longest wait for the exit of a child after a `SIGKILL`:
    /// [`CHILD_KILL_WAIT`] in a worker.
    pub kill_wait: Duration,
}

/// The placement of a task on a child: the child took its run frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Placed {
    pub child_pid: ProcessId,
    /// The execution class of the child: the class of its slot. A task of a
    /// shared class can run on an isolated child (the route rule).
    pub child_execution: ExecutionMode,
    /// When the child took the task (monotonic clock of the worker).
    pub at: Instant,
    /// The same time on the wall clock of the worker.
    pub wall: DateTime<Utc>,
}

/// A placement as it travels to the submitter: the placement, and the
/// hand-over of the held ends that the attempt took when its child took it.
#[derive(Debug)]
struct PlacedHandOver {
    placed: Placed,
    hand_over: EndHandOver,
}

/// Where the submitter of a task is told that a child took it: the
/// placement goes to this sender, at most once, with the hand-over that it
/// takes from `ends` when the child takes the task.
#[derive(Debug)]
pub struct PlacementWatch {
    to: oneshot::Sender<PlacedHandOver>,
    ends: HeldEnds,
    /// Whose end the hand-over is.
    subject: EndSubject,
}

/// The submitter's end of a watched placement ([`watched_placement`]): the
/// placement comes on this receiver; the sender drops when the task ends
/// before a child takes it.
#[derive(Debug)]
pub struct PlacementReceipt(oneshot::Receiver<PlacedHandOver>);

/// What a submitter received of a watched placement.
#[derive(Debug)]
pub(crate) enum ReceivedPlacement {
    /// A child took the task. Until this value drops, the liveness watchdog
    /// counts the attempt as held, also after the slot dropped its
    /// dispatch.
    Placed {
        placed: Placed,
        /// Held for its drop: it ends the hand-over.
        _hand_over: EndHandOver,
    },
    /// The task ended before a child took it.
    NotPlaced,
}

impl ReceivedPlacement {
    /// The placement, with no hand-over.
    pub(crate) fn placement(&self) -> ChildPlacement {
        match self {
            Self::Placed { placed, .. } => ChildPlacement::Placed(*placed),
            Self::NotPlaced => ChildPlacement::NotPlaced,
        }
    }
}

/// Whether a child took a submitted task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildPlacement {
    /// A child took the task.
    Placed(Placed),
    /// The task ended before a child took it.
    NotPlaced,
}

impl PlacementReceipt {
    /// Wait until a child takes the task, or until the task ends before a
    /// child takes it.
    pub(crate) async fn placement(self) -> ReceivedPlacement {
        match self.0.await {
            Ok(PlacedHandOver { placed, hand_over }) => ReceivedPlacement::Placed {
                placed,
                _hand_over: hand_over,
            },
            Err(_no_child_took_it) => ReceivedPlacement::NotPlaced,
        }
    }
}

/// A watched placement: the watch that a submit takes, and the receipt that
/// its submitter waits on. The hand-over of the placed attempt `subject` comes
/// from `ends`.
pub(crate) fn watched_placement(
    ends: &HeldEnds,
    subject: EndSubject,
) -> (PlacementWatch, PlacementReceipt) {
    let (sender, receiver) = oneshot::channel();
    (
        PlacementWatch {
            to: sender,
            ends: ends.clone(),
            subject,
        },
        PlacementReceipt(receiver),
    )
}

/// A watched placement whose hand-over comes from held ends of its own, for
/// the tests that do not read the hand-over.
#[cfg(any(test, feature = "test-support"))]
pub(crate) fn test_watched_placement() -> (PlacementWatch, PlacementReceipt) {
    watched_placement(
        &crate::worker::held_ends::test_held_ends(),
        EndSubject::TaskRun(Uuid::from_u128(1)),
    )
}

/// Where the placement of one task goes, once its pool knows the execution
/// class of the child.
enum PlacementNotice {
    Unwatched,
    Watched {
        watch: PlacementWatch,
        child_execution: ExecutionMode,
    },
    /// A child took the task and the placement went out with its hand-over.
    /// The answer keeps the slot guard of the hand-over: when the answer
    /// drops (after its end was sent, or with its fallback), the end is in
    /// transit to its writer.
    Placed {
        _slot_guard: HandOverSlotGuard,
    },
}

/// The answer to one submitted task. Exactly one end reaches the caller:
/// the one sent, or the fallback when the slot ends without sending one.
/// A watched placement is told at most once, when a child takes the task.
pub(super) struct Answer {
    sender: Option<oneshot::Sender<AttemptEnd>>,
    fallback: AttemptEnd,
    placement: PlacementNotice,
}

impl Answer {
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn new(sender: oneshot::Sender<AttemptEnd>) -> Self {
        let (watch, _receipt) = test_watched_placement();
        Self::watched(sender, watch, ExecutionMode::Isolated)
    }

    /// The answer of a task of a pool whose children are of the class
    /// `child_execution`, whose placement goes to `watch`.
    pub(super) fn watched(
        sender: oneshot::Sender<AttemptEnd>,
        watch: PlacementWatch,
        child_execution: ExecutionMode,
    ) -> Self {
        let placement = PlacementNotice::Watched {
            watch,
            child_execution,
        };
        Self {
            sender: Some(sender),
            fallback: AttemptEnd::NotDispatched(NotRunCause::PoolStopping),
            placement,
        }
    }

    /// The frame goes to the child `pid`: from now on, an answer that never
    /// comes means its end is not known. A watched placement is told now,
    /// with the hand-over that the attempt takes now: the slot still holds
    /// the dispatch of the run, so the attempt is held for liveness with no
    /// gap until its end is read.
    pub(super) fn child_took_it(&mut self, pid: ProcessId) {
        self.fallback = AttemptEnd::EndUnknown { pid };
        match std::mem::replace(&mut self.placement, PlacementNotice::Unwatched) {
            PlacementNotice::Unwatched => {}
            // A child takes a task once.
            placed @ PlacementNotice::Placed { .. } => self.placement = placed,
            PlacementNotice::Watched {
                watch,
                child_execution,
            } => {
                let (hand_over, slot_guard) = watch.ends.hand_over(watch.subject);
                self.placement = PlacementNotice::Placed {
                    _slot_guard: slot_guard,
                };
                // The submitter may have gone away; the placement and its
                // hand-over then drop at once.
                let _unread = watch.to.send(PlacedHandOver {
                    placed: Placed {
                        child_pid: pid,
                        child_execution,
                        at: Instant::now(),
                        wall: Utc::now(),
                    },
                    hand_over,
                });
            }
        }
    }

    pub(super) fn send(mut self, end: AttemptEnd) {
        if let Some(sender) = self.sender.take() {
            // The caller may have gone away; the end is then not needed.
            let _ = sender.send(end);
        }
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(self.fallback.clone());
        }
    }
}

/// Which child of its pool an isolated run may start on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildOfRun {
    /// Any child that waits for a task.
    AnyChild,
    /// A child that ran no task before: the run starts alone in a fresh
    /// child process (the fresh-process confirmation of a suspect of an
    /// unexplained child death, or its last try). One slot whose child ran a
    /// task retires it and boots a fresh one for the run.
    FreshChild,
}

/// The child that a queued occupant waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WaitsFor {
    /// Any child that waits for a task.
    AnyChild,
    /// A child that ran no task, and no slot boots one for it yet.
    FreshChild,
    /// A child that ran no task: a slot retired its used child for this
    /// occupant and boots a fresh one. The occupant keeps its place in the
    /// queue, and a fresh child of another slot may take it before.
    FreshChildThatBoots,
}

impl WaitsFor {
    /// What an occupant that may start on `child` waits for when it is
    /// queued. Pure.
    fn of(child: ChildOfRun) -> Self {
        match child {
            ChildOfRun::AnyChild => Self::AnyChild,
            ChildOfRun::FreshChild => Self::FreshChild,
        }
    }
}

/// How an isolated run is sent: its work, its deadline, the stop of an
/// operator cancel, and the child it may start on.
#[derive(Debug, Clone)]
pub struct IsolatedRunPlan {
    pub work: IsolatedWork,
    pub deadline: IsolatedDeadline,
    pub cancel_stop: IsolatedCancelStop,
    pub child: ChildOfRun,
}

/// Whether the child of a slot ran a task before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChildHistory {
    NoTaskRun,
    RanTasks,
}

/// What an idle slot found in the queue.
pub(super) enum Taken {
    /// The first occupant that this slot's child may run, now busy on this
    /// slot.
    Run(Box<QueuedOccupant>, BusySlot),
    /// The first occupant that no slot serves yet needs a fresh child, and
    /// this slot's child ran a task: this slot boots a fresh child for it. The
    /// occupant stays in the queue, and no other used slot leaves for it.
    NeedsFreshChild,
    /// No occupant waits that this slot's child may run.
    Nothing,
}

/// What a slot does about the waiting occupants ([`SlotQueue::first_for`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstFor {
    /// Run the occupant at this place of the queue.
    Run(usize),
    /// Boot a fresh child for the occupant at this place of the queue.
    BootFreshChild(usize),
    Nothing,
}

/// What a task attempt queued on an isolated slot carries.
pub(super) enum AttemptWork {
    /// A begun attempt: its run frame.
    Begun(RunFrame),
    /// A fresh-process confirmation that the slot begins on its fresh
    /// child: its run frame is built from the claimed task that the begin
    /// gives, with `input` and `work`.
    BeginOnReady {
        task_id: Uuid,
        claim_generation: i64,
        begin: AttemptBeginOnReady,
        input: TaskInputText,
        work: IsolatedWork,
    },
}

impl AttemptWork {
    /// The task run of the attempt.
    pub(super) fn task_id(&self) -> Uuid {
        match self {
            Self::Begun(frame) => frame.task_id,
            Self::BeginOnReady { task_id, .. } => *task_id,
        }
    }

    /// The claim generation of the attempt.
    pub(super) fn claim_generation(&self) -> i64 {
        match self {
            Self::Begun(frame) => frame.claim_generation,
            Self::BeginOnReady {
                claim_generation, ..
            } => *claim_generation,
        }
    }
}

/// The run frame of the begun `task` with `input` and `work`, for a child of
/// the pool of the worker `worker_id`. Pure.
pub(super) fn run_frame_of(
    task: &ClaimedTask,
    input: TaskInputText,
    work: IsolatedWork,
    worker_id: i32,
) -> RunFrame {
    RunFrame {
        task_id: task.task_id,
        task_name: task.task_name.clone(),
        queue_name: QueueName::cut(&task.queue_name),
        attempt: task.retry.attempt(),
        max_retries: task.retry.max_retries_allowed(),
        worker_id,
        claim_generation: task.claim_generation,
        begun_at: task.begun_at,
        retention_class_id: task.retention_class_id,
        tree_root: task.tree_root.uuid(),
        operation_chain_root: task.operation_chain_root,
        lineage: task.lineage.clone(),
        origin: task.origin,
        workflow: task.workflow,
        work,
        trace: task.trace.clone(),
        input,
    }
}

/// One task that waits for a slot.
pub(super) struct QueuedRun {
    pub(super) work: AttemptWork,
    pub(super) deadline: IsolatedDeadline,
    pub(super) cancel_stop: IsolatedCancelStop,
    pub(super) output_limit: OutputLimit,
    /// The child that the task waits for.
    pub(super) waits_for: WaitsFor,
    pub(super) answer: Answer,
    /// The log fields of the attempt.
    pub(super) log: AttemptLog,
}

/// One wake-up that waits for a slot: the worker began it, and a child of
/// the pool runs it.
pub(super) struct QueuedWakeUp {
    pub(super) work: WakeUpWork,
    /// The child that the wake-up waits for.
    pub(super) waits_for: WaitsFor,
    pub(super) answer: WakeUpAnswer,
}

/// One occupant that waits for a slot: a task attempt or a wake-up.
pub(super) enum QueuedOccupant {
    Attempt(QueuedRun),
    WakeUp(QueuedWakeUp),
}

impl QueuedOccupant {
    /// The child that the occupant waits for.
    fn waits_for(&self) -> WaitsFor {
        match self {
            Self::Attempt(run) => run.waits_for,
            Self::WakeUp(wake_up) => wake_up.waits_for,
        }
    }

    /// A slot boots a fresh child for the occupant.
    fn slot_boots_for_it(&mut self) {
        match self {
            Self::Attempt(run) => run.waits_for = WaitsFor::FreshChildThatBoots,
            Self::WakeUp(wake_up) => wake_up.waits_for = WaitsFor::FreshChildThatBoots,
        }
    }

    /// The occupant as the busy occupants of the pool name it.
    fn busy(&self) -> BusyOccupant {
        match self {
            Self::Attempt(run) => BusyOccupant::Attempt(run.work.task_id()),
            Self::WakeUp(wake_up) => BusyOccupant::WakeUp(wake_up.work.workflow_run_id()),
        }
    }

    /// Answers an occupant that never reached a child, for `cause`.
    fn answer_not_run(self, cause: NotRunCause) {
        match self {
            Self::Attempt(run) => run.answer.send(AttemptEnd::NotDispatched(cause)),
            Self::WakeUp(wake_up) => wake_up.answer.send(WakeUpEnd::NotDispatched(cause)),
        }
    }
}

/// A busy occupant of the pool: the task run of an attempt, or the
/// workflow run of a wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BusyOccupant {
    Attempt(Uuid),
    WakeUp(Uuid),
}

/// The tasks that wait for a slot, the slot tasks that wait for a task, and
/// the tasks that a child of the pool runs or may still run, under one
/// lock: a slot that takes a task leaves the idle count and adds the task
/// to the busy tasks in the same step, so the free and the taken slots read
/// under the lock are exact.
struct SlotQueue {
    runs: VecDeque<QueuedOccupant>,
    /// The slot tasks that wait in `isolated::next_run`: their child is
    /// ready and holds no task.
    idle: usize,
    /// The busy tasks, by the ticket of their [`BusySlot`]: a task that a
    /// slot took, until the slot ended it and, when the child left with it,
    /// until the child's exit is seen. One per slot, and one more for each
    /// child whose exit is not seen yet.
    busy: BTreeMap<u64, BusyOccupant>,
    /// The ticket of the next task that a slot takes.
    next_busy: u64,
}

impl SlotQueue {
    /// What a slot whose child has `history` does about the waiting occupants:
    /// it takes the first one that its child may run. A used child passes over
    /// an occupant that another slot boots a fresh child for. Pure.
    fn first_for(&self, history: ChildHistory) -> FirstFor {
        for (at, occupant) in self.runs.iter().enumerate() {
            match (occupant.waits_for(), history) {
                (WaitsFor::AnyChild, _)
                | (WaitsFor::FreshChild | WaitsFor::FreshChildThatBoots, ChildHistory::NoTaskRun) => {
                    return FirstFor::Run(at)
                }
                (WaitsFor::FreshChild, ChildHistory::RanTasks) => {
                    return FirstFor::BootFreshChild(at)
                }
                (WaitsFor::FreshChildThatBoots, ChildHistory::RanTasks) => {}
            }
        }
        FirstFor::Nothing
    }

    /// The occupants that wait for an idle slot: a slot boots a fresh child
    /// for each of the others. Pure.
    fn waiting_for_idle(&self) -> usize {
        self.runs
            .iter()
            .filter(|occupant| occupant.waits_for() != WaitsFor::FreshChildThatBoots)
            .count()
    }
}

/// The tasks whose children the drain deadline killed, in the order of the
/// kills (Python `StopReport.killed_task_ids`). The slot tasks of one pool
/// note them; the stop of the pool takes them. Each slot notes at most the
/// runs of its child once, at the one drain deadline, so the seats of the
/// pool bound the list.
#[derive(Debug, Default)]
pub(super) struct DrainKills(Mutex<Vec<Uuid>>);

impl DrainKills {
    /// Note the tasks of a child that the drain deadline kills.
    pub(super) fn note(&self, task_ids: impl IntoIterator<Item = Uuid>) {
        lock(&self.0).extend(task_ids);
    }

    /// Take the noted tasks, in the order of the kills.
    fn take(&self) -> Vec<Uuid> {
        std::mem::take(&mut *lock(&self.0))
    }
}

/// When the slots of an isolated pool have a child.
#[derive(Clone)]
pub(super) enum ChildStart {
    /// Each slot boots a child at once and replaces it when it leaves.
    AtOnce,
    /// The one slot boots a child while work waits for it.
    OnDemand(Arc<OnDemandSeat>),
}

/// The state that the pool and its slot tasks share.
pub(super) struct PoolShared {
    pub(super) config: IsolatedPoolConfig,
    /// Where the children come from: the spawner in a worker.
    pub(super) source: Arc<dyn ChildSource>,
    pub(super) spawner: SpawnerHandle,
    pub(super) live: LiveDispatches,
    /// The registry of the wake-ups that the children of the pool hold: the
    /// beats renew their leases, and a self-stop kills their children.
    pub(super) wake_ups: LiveWakeUps,
    pub(super) board: Arc<PoolBoard>,
    queue: Mutex<SlotQueue>,
    pub(super) queued: Notify,
    pub(super) drain_kills: DrainKills,
    pub(super) child_start: ChildStart,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A poisoned lock means a panic while it was held; the queue and the
    // noted kills are still valid values.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl PoolShared {
    /// A slot task whose child is ready and holds no task starts to wait
    /// for one: it counts as an idle slot until it takes a task or the guard
    /// drops.
    pub(super) fn idle_slot(self: &Arc<Self>) -> IdleSlot<'_> {
        lock(&self.queue).idle += 1;
        self.board.note_place_open();
        IdleSlot {
            shared: self,
            counted: IdleCount::Counted,
        }
    }

    /// The slots that take a task at once: the idle slots less the tasks
    /// that wait for one. 0 once the pools stop or failed.
    fn free_slots(&self) -> u32 {
        let queue = lock(&self.queue);
        match self.board.not_serving() {
            true => 0,
            false => {
                let free = queue.idle.saturating_sub(queue.waiting_for_idle());
                u32::try_from(free).unwrap_or(u32::MAX)
            }
        }
    }

    /// The occupants that wait in the queue for a slot.
    pub(super) fn waiting(&self) -> usize {
        lock(&self.queue).runs.len()
    }

    /// The tasks that wait for an idle slot, with none for them.
    fn waiting_past_idle(&self) -> u32 {
        let queue = lock(&self.queue);
        let past = queue.waiting_for_idle().saturating_sub(queue.idle);
        u32::try_from(past).unwrap_or(u32::MAX)
    }

    /// Gives the work that waits for a child back, because no child of the pool
    /// could start for so long: a worker with a child takes it. Writes one line
    /// when work waited.
    pub(super) fn release_waiting(&self) {
        let waiting = self.waiting();
        if waiting > 0 {
            tracing::warn!(
                waiting,
                "no child of the isolated pool could start for {}s: the {waiting} begun runs that wait \
                 for one go back to the queue",
                self.board.wait_without_child().get().as_secs(),
            );
            self.answer_waiting(NotRunCause::PoolFailed);
        }
    }

    fn answer_waiting(&self, cause: NotRunCause) {
        let waiting: Vec<QueuedOccupant> = lock(&self.queue).runs.drain(..).collect();
        for occupant in waiting {
            occupant.answer_not_run(cause);
        }
    }
}

/// Whether an idle slot is still in the idle count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdleCount {
    Counted,
    Left,
}

/// One slot task in the idle count of its pool (Python: a slot in `Idle`).
/// It leaves the count when it takes a task, in the step that takes it, or
/// when it drops. A slot that drops it with no task may have used the wake of
/// a waiting task: it wakes another idle slot in its place.
pub(super) struct IdleSlot<'a> {
    shared: &'a Arc<PoolShared>,
    counted: IdleCount,
}

impl IdleSlot<'_> {
    /// Take the first waiting task that this slot's child (of `history`) may
    /// run, or leave for the first one that needs a fresh child and has no
    /// slot yet ([`SlotQueue::first_for`]). A slot that takes a task leaves
    /// the idle count and adds the task to the busy tasks under the same
    /// lock; the task stays busy until the returned [`BusySlot`] drops.
    pub(super) fn take(&mut self, history: ChildHistory) -> Taken {
        let mut queue = lock(&self.shared.queue);
        let at = match queue.first_for(history) {
            FirstFor::Nothing => return Taken::Nothing,
            FirstFor::BootFreshChild(at) => {
                if let Some(occupant) = queue.runs.get_mut(at) {
                    occupant.slot_boots_for_it();
                }
                return Taken::NeedsFreshChild;
            }
            FirstFor::Run(at) => at,
        };
        let Some(run) = queue.runs.remove(at) else {
            return Taken::Nothing;
        };
        match self.counted {
            IdleCount::Counted => {
                queue.idle -= 1;
                self.counted = IdleCount::Left;
            }
            // A slot that took a task returns it from `next_run` at once.
            IdleCount::Left => panic!("an isolated slot took a second task while it waited"),
        }
        let ticket = queue.next_busy;
        queue.next_busy += 1;
        let _first = queue.busy.insert(ticket, run.busy());
        Taken::Run(
            Box::new(run),
            BusySlot {
                shared: Arc::clone(self.shared),
                ticket,
            },
        )
    }
}

/// One busy task of a pool: a slot took it, and a child of the pool runs it
/// or may still run it. The task leaves the busy tasks when this value
/// drops.
pub(super) struct BusySlot {
    shared: Arc<PoolShared>,
    ticket: u64,
}

impl BusySlot {
    /// Release the task once the child that ran it can no longer run its
    /// code: at once when `exit` shows the child's exit, else when `exit`
    /// shows it later, at the latest at the stop of the pool. Until then the
    /// task stays busy: a kill that was not delivered, or an exit that was
    /// not seen, leaves a child that may still run it. The wait does not
    /// hold the slot, which boots its next child meanwhile.
    pub(super) fn release_after_exit(self, exit: watch::Receiver<ExitState>) {
        let exited = *exit.borrow() != ExitState::Running;
        match exited {
            true => drop(self),
            false => {
                let stop = self.shared.board.stop.clone();
                tokio::spawn(hold_until_exit(self, exit, stop));
            }
        }
    }
}

impl Drop for BusySlot {
    fn drop(&mut self) {
        let _released = lock(&self.shared.queue).busy.remove(&self.ticket);
    }
}

/// Hold `busy` until `exit` shows the exit of its child, the spawner ends
/// (no exit can be seen any more), or the pool stops.
async fn hold_until_exit(
    busy: BusySlot,
    mut exit: watch::Receiver<ExitState>,
    stop: tokio_util::sync::CancellationToken,
) {
    tokio::select! {
        _seen = exit.wait_for(|state| *state != ExitState::Running) => {}
        () = stop.cancelled() => {}
    }
    drop(busy);
}

impl Drop for IdleSlot<'_> {
    fn drop(&mut self) {
        match self.counted {
            IdleCount::Left => {}
            IdleCount::Counted => {
                let tasks_wait = {
                    let mut queue = lock(&self.shared.queue);
                    queue.idle -= 1;
                    !queue.runs.is_empty()
                };
                if tasks_wait {
                    self.shared.queued.notify_one();
                }
            }
        }
    }
}

/// Answer every waiting task with `PoolFailed` when the pools fail. Ends at
/// the stop, which answers the waiting tasks itself.
async fn answer_at_failure(shared: Arc<PoolShared>) {
    tokio::select! {
        () = shared.board.failed.cancelled() => shared.answer_waiting(NotRunCause::PoolFailed),
        () = shared.board.stop.cancelled() => {}
    }
}

/// The task never reaches a child when the pools stop or failed.
pub(super) fn not_run_cause(health: &PoolHealth) -> Option<NotRunCause> {
    match health {
        PoolHealth::Serving => None,
        PoolHealth::Failed(_) => Some(NotRunCause::PoolFailed),
        PoolHealth::Stopping => Some(NotRunCause::PoolStopping),
    }
}

/// What a submit gave.
#[derive(Debug)]
pub enum Submitted {
    /// The task waits for a slot; its end comes on the receiver, exactly
    /// once.
    Queued(oneshot::Receiver<AttemptEnd>),
    /// The task never reached a child: no body of its attempt ran. Its row
    /// is begun; the row of a confirmation that waited for its fresh child is
    /// claimed.
    NotDispatched(NotRunCause),
}

/// How the stop ended. `killed` names the tasks whose children the drain
/// deadline killed, in the order of the kills.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolStopReport {
    /// Every slot ended within the drain timeout, and no child was killed.
    Drained,
    /// The drain deadline killed the busy children; every slot ended after.
    KilledAtDrainDeadline { killed: Vec<Uuid> },
    /// Slot tasks still ran one kill wait (`CHILD_KILL_WAIT`, 5 s) after the
    /// kills and were aborted. Their tasks got the end their answer held.
    AbortedAfterDrain { killed: Vec<Uuid> },
}

/// When the slot tasks of a pool ended at its stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotsEnded {
    /// Within the drain timeout.
    InDrain,
    /// After the drain deadline, within the wait after the kills.
    AfterKills,
    /// Not within the wait after the kills: the rest were aborted.
    Aborted,
}

impl PoolStopReport {
    /// The report of a stop whose slots ended `ended`, with the tasks the
    /// drain deadline killed. The deadline is the board's, so another pool
    /// can pass it while this pool's slots still end within their drain
    /// timeout; kills then make the report `KilledAtDrainDeadline`. Pure.
    pub(super) fn of(ended: SlotsEnded, killed: Vec<Uuid>) -> PoolStopReport {
        match (ended, killed.is_empty()) {
            (SlotsEnded::InDrain, true) => PoolStopReport::Drained,
            (SlotsEnded::InDrain, false) | (SlotsEnded::AfterKills, _) => {
                PoolStopReport::KilledAtDrainDeadline { killed }
            }
            (SlotsEnded::Aborted, _) => PoolStopReport::AbortedAfterDrain { killed },
        }
    }
}

/// The seats of an isolated pool that take wake-ups. Cloned into each task
/// that settles a wake-up; a submit after the pool stopped is answered
/// `NotDispatched(PoolStopping)`.
#[derive(Clone)]
pub struct IsolatedWakeUpSeats {
    shared: Arc<PoolShared>,
}

impl IsolatedWakeUpSeats {
    /// Queues the begun wake-up `frame` for the next idle slot of the child
    /// `child`. Its end comes on the receiver of [`SubmittedWakeUp::Queued`],
    /// exactly once.
    pub fn submit(&self, frame: WakeUpFrame, child: ChildOfRun) -> SubmittedWakeUp {
        self.queue(WakeUpWork::Begun(frame), child)
    }

    /// Queues the fresh-process confirmation `begin`, not begun, for the
    /// next idle slot, which begins it on a fresh child once that child is
    /// ready. Its end comes on the receiver of [`SubmittedWakeUp::Queued`],
    /// exactly once; an end of `NotDispatched` before the begin ran leaves
    /// the confirmation not begun.
    pub fn submit_confirmation(&self, begin: BeginOnReady) -> SubmittedWakeUp {
        self.queue(WakeUpWork::BeginOnReady(begin), ChildOfRun::FreshChild)
    }

    fn queue(&self, work: WakeUpWork, child: ChildOfRun) -> SubmittedWakeUp {
        let (sender, receiver) = oneshot::channel();
        {
            let mut queue = lock(&self.shared.queue);
            // Read under the queue lock, as for a task.
            if let Some(cause) = not_run_cause(&self.shared.board.health()) {
                return SubmittedWakeUp::NotDispatched(cause);
            }
            if queue.runs.len() >= self.shared.config.pending_limit.get() {
                return SubmittedWakeUp::NotDispatched(NotRunCause::QueueFull);
            }
            queue.runs.push_back(QueuedOccupant::WakeUp(QueuedWakeUp {
                work,
                waits_for: WaitsFor::of(child),
                answer: WakeUpAnswer::new(sender),
            }));
        }
        self.shared.queued.notify_one();
        SubmittedWakeUp::Queued(receiver)
    }
}

/// The bounds, the child and the log fields of one queued task attempt.
#[derive(Debug, Clone, Copy)]
struct QueuedRunParts {
    deadline: IsolatedDeadline,
    cancel_stop: IsolatedCancelStop,
    output_limit: OutputLimit,
    child: ChildOfRun,
    log: AttemptLog,
}

/// Where the children of a pool come from, and when a slot has one.
struct PoolChildren {
    source: Arc<dyn ChildSource>,
    spawner: SpawnerHandle,
    start: ChildStart,
}

/// The isolated children of a worker. Clones share the slots of the pool;
/// the worker stops it once every loop that dispatches through it ended.
#[derive(Clone)]
pub struct IsolatedPool {
    shared: Arc<PoolShared>,
    slots: Arc<tokio::sync::Mutex<JoinSet<()>>>,
}

impl IsolatedPool {
    /// Start one slot task per isolated slot of `board` on the current
    /// runtime. Each boots its child at once.
    #[cfg(any(test, feature = "test-support"))]
    pub fn start(
        config: IsolatedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        live: LiveDispatches,
    ) -> Self {
        let source: Arc<dyn ChildSource> = Arc::new(spawner.clone());
        let children = PoolChildren {
            spawner,
            source,
            start: ChildStart::AtOnce,
        };
        Self::start_with(config, board, children, live, LiveWakeUps::default())
    }

    /// As [`IsolatedPool::start`], whose children run the wake-ups that the
    /// worker submits: each held wake-up registers in `wake_ups`, where the
    /// beats renew its lease and a self-stop kills its child.
    pub fn start_with_wake_ups(
        config: IsolatedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        live: LiveDispatches,
        wake_ups: LiveWakeUps,
    ) -> Self {
        let children = PoolChildren {
            source: Arc::new(spawner.clone()),
            spawner,
            start: ChildStart::AtOnce,
        };
        Self::start_with(config, board, children, live, wake_ups)
    }

    /// As [`IsolatedPool::start_with_wake_ups`], for the one slot of a board
    /// with an on-demand slot ([`PoolBoard::with_on_demand_slot`]): its child
    /// starts and ends as `seat` says.
    pub fn start_on_demand(
        config: IsolatedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        registries: (LiveDispatches, LiveWakeUps),
        seat: Arc<OnDemandSeat>,
    ) -> Self {
        let children = PoolChildren {
            source: Arc::new(spawner.clone()),
            spawner,
            start: ChildStart::OnDemand(seat),
        };
        let (live, wake_ups) = registries;
        Self::start_with(config, board, children, live, wake_ups)
    }

    /// Start the pool with its children from `source`, a source over
    /// `spawner` that a test builds.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn start_from_source(
        config: IsolatedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        source: Arc<dyn ChildSource>,
        live: LiveDispatches,
    ) -> Self {
        let children = PoolChildren {
            spawner,
            source,
            start: ChildStart::AtOnce,
        };
        Self::start_with(config, board, children, live, LiveWakeUps::default())
    }

    fn start_with(
        config: IsolatedPoolConfig,
        board: Arc<PoolBoard>,
        children: PoolChildren,
        live: LiveDispatches,
        wake_ups: LiveWakeUps,
    ) -> Self {
        let PoolChildren {
            source,
            spawner,
            start,
        } = children;
        let indices: Range<usize> = board.slots_of(ExecutionMode::Isolated);
        let shared = Arc::new(PoolShared {
            config,
            source,
            spawner,
            live,
            wake_ups,
            board,
            queue: Mutex::new(SlotQueue {
                runs: VecDeque::new(),
                idle: 0,
                busy: BTreeMap::new(),
                next_busy: 1,
            }),
            queued: Notify::new(),
            drain_kills: DrainKills::default(),
            child_start: start,
        });
        let mut slots = JoinSet::new();
        for index in indices {
            let slot = run_slot(Arc::clone(&shared), index);
            slots.spawn(run_slot_task(Arc::clone(&shared.board), index, slot));
        }
        slots.spawn(answer_at_failure(Arc::clone(&shared)));
        Self {
            shared,
            slots: Arc::new(tokio::sync::Mutex::new(slots)),
        }
    }

    /// The state that the slots of the pool share, for the tests of one part
    /// of a slot.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn shared(&self) -> &Arc<PoolShared> {
        &self.shared
    }

    /// Queue one task for the next idle slot, with no kill for an operator
    /// cancel. The input is dropped once the frame is sent.
    #[cfg(any(test, feature = "test-support"))]
    pub fn submit(
        &self,
        task: &ClaimedTask,
        input: TaskInputText,
        work: IsolatedWork,
        deadline: IsolatedDeadline,
    ) -> Submitted {
        self.submit_with_cancel_stop(
            task,
            input,
            work,
            deadline,
            IsolatedCancelStop::CooperativeOnly,
        )
    }

    /// As `IsolatedPool::submit`, with the stop of an operator cancel.
    #[cfg(any(test, feature = "test-support"))]
    pub fn submit_with_cancel_stop(
        &self,
        task: &ClaimedTask,
        input: TaskInputText,
        work: IsolatedWork,
        deadline: IsolatedDeadline,
        cancel_stop: IsolatedCancelStop,
    ) -> Submitted {
        let (watch, _receipt) = test_watched_placement();
        let plan = IsolatedRunPlan {
            work,
            deadline,
            cancel_stop,
            child: ChildOfRun::AnyChild,
        };
        self.submit_watched(task, input, plan, watch)
    }

    /// Queue one task for the next idle slot of the child that `plan`
    /// names, with its deadline and the stop of an operator cancel; `watch`
    /// is told when a child takes the task, with the kind `ISOLATED`. The
    /// input is dropped once the frame is sent.
    pub fn submit_watched(
        &self,
        task: &ClaimedTask,
        input: TaskInputText,
        plan: IsolatedRunPlan,
        watch: PlacementWatch,
    ) -> Submitted {
        let IsolatedRunPlan {
            work,
            deadline,
            cancel_stop,
            child,
        } = plan;
        let frame = run_frame_of(task, input, work, self.shared.config.worker_id);
        self.queue_run(
            AttemptWork::Begun(frame),
            QueuedRunParts {
                deadline,
                cancel_stop,
                output_limit: task.options.output_limit(),
                child,
                log: task.log(),
            },
            watch,
        )
    }

    /// Queue the task confirmation `run` for the next idle slot, which
    /// retires a child that ran a task, boots a fresh one, and begins the
    /// confirmation on it once it is ready ([`AttemptWork::BeginOnReady`]),
    /// with the deadline and the cancel stop of `plan` (whose `child` is a
    /// fresh child whatever it names). `watch` is told when the child takes
    /// it, with the kind `ISOLATED`. Its end comes on the receiver of
    /// [`Submitted::Queued`], exactly once: `NotDispatched` before the
    /// begin ran leaves the confirmation not begun; `NotBegun` when the
    /// begin began no attempt.
    pub fn submit_confirmation_watched(
        &self,
        run: AttemptConfirmationRun,
        plan: IsolatedRunPlan,
        watch: PlacementWatch,
    ) -> Submitted {
        let AttemptConfirmationRun {
            task_id,
            claim_generation,
            options,
            log,
            input,
            begin,
        } = run;
        let work = AttemptWork::BeginOnReady {
            task_id,
            claim_generation,
            begin,
            input,
            work: plan.work,
        };
        let parts = QueuedRunParts {
            deadline: plan.deadline,
            cancel_stop: plan.cancel_stop,
            output_limit: options.output_limit(),
            child: ChildOfRun::FreshChild,
            log,
        };
        self.queue_run(work, parts, watch)
    }

    /// Queue `work` with `parts` for the next idle slot; `watch` is told
    /// when a child takes it.
    fn queue_run(
        &self,
        work: AttemptWork,
        parts: QueuedRunParts,
        watch: PlacementWatch,
    ) -> Submitted {
        let QueuedRunParts {
            deadline,
            cancel_stop,
            output_limit,
            child,
            log,
        } = parts;
        let (sender, receiver) = oneshot::channel();
        {
            let mut queue = lock(&self.shared.queue);
            // Read under the queue lock: a failure that fires after this
            // read finds the task in the queue and answers it.
            if let Some(cause) = not_run_cause(&self.shared.board.health()) {
                return Submitted::NotDispatched(cause);
            }
            if queue.runs.len() >= self.shared.config.pending_limit.get() {
                return Submitted::NotDispatched(NotRunCause::QueueFull);
            }
            queue.runs.push_back(QueuedOccupant::Attempt(QueuedRun {
                work,
                deadline,
                cancel_stop,
                output_limit,
                waits_for: WaitsFor::of(child),
                answer: Answer::watched(sender, watch, ExecutionMode::Isolated),
                log,
            }));
        }
        self.shared.queued.notify_one();
        Submitted::Queued(receiver)
    }

    /// The seats of the pool that take wake-ups: a handle that the tasks of
    /// the worker keep, to submit a wake-up again (a fresh confirmation).
    pub fn wake_up_seats(&self) -> IsolatedWakeUpSeats {
        IsolatedWakeUpSeats {
            shared: Arc::clone(&self.shared),
        }
    }

    /// The isolated slots that take a task at once: the slots whose child
    /// is ready and waits for a task, less the tasks that wait for a slot.
    /// 0 once the pools stop or failed (Python `SlotPool.free_slots`).
    pub fn free_slots(&self) -> u32 {
        self.shared.free_slots()
    }

    /// The tasks that wait in the pool with no idle slot for them: the
    /// tasks that the worker claimed ahead of its free slots.
    pub fn waiting_past_free_slots(&self) -> u32 {
        self.shared.waiting_past_idle()
    }

    /// The state of the child of the one slot of an on-demand pool.
    pub fn on_demand_child(&self) -> OnDemandChild {
        let index = self.shared.board.slots_of(ExecutionMode::Isolated).start;
        let phase = self.shared.board.phase(index);
        let queue = lock(&self.shared.queue);
        match (queue.runs.is_empty() && queue.busy.is_empty(), queue.idle) {
            (false, _) => OnDemandChild::Occupied,
            (true, 1..) => OnDemandChild::Idle,
            (true, 0) => match phase {
                SlotPhase::Down(_) => OnDemandChild::Down,
                SlotPhase::NoChildNeeded
                | SlotPhase::Booting
                | SlotPhase::Serving { .. }
                | SlotPhase::Closing { .. }
                | SlotPhase::Retiring => OnDemandChild::NotReady,
            },
        }
    }

    /// The service state of each isolated slot, for the claim budget.
    #[cfg(any(test, feature = "test-support"))]
    pub fn service(&self) -> Vec<SlotService> {
        self.slot_states().iter().map(SlotPhase::service).collect()
    }

    /// The state of each isolated slot, for the worker snapshot.
    #[cfg(any(test, feature = "test-support"))]
    pub fn slot_states(&self) -> Vec<SlotPhase> {
        self.shared.board.phases_of(ExecutionMode::Isolated)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn health(&self) -> PoolHealth {
        self.shared.board.health()
    }

    /// Stop: waiting tasks get `NotDispatched(PoolStopping)`, booting
    /// children are ended, idle children get the stop frame, busy children
    /// get until `drain_timeout`. Then the busy children are killed with
    /// their sessions (their tasks take the crash path), and the slots get one
    /// kill wait more (`CHILD_KILL_WAIT`, 5 s) before they are aborted. The stop
    /// and the drain deadline are those of the board, so every pool of the
    /// worker stops with them.
    /// The report names the tasks whose children the deadline killed.
    pub async fn stop(self, drain_timeout: Duration) -> PoolStopReport {
        self.shared.board.begin_stop();
        self.shared.answer_waiting(NotRunCause::PoolStopping);
        let mut slots = self.slots.lock().await;
        stop_slots(
            &mut slots,
            &self.shared.board,
            &self.shared.drain_kills,
            drain_timeout,
        )
        .await
    }
}

/// Wait for the slot tasks of a pool, and for the occupants of its lost
/// children with no exit seen, to end within the drain timeout; then pass the
/// drain deadline, wait [`AFTER_DRAIN_KILL_WAIT`] more, and abort what is
/// left. The report takes the tasks that the slots noted in `kills`.
pub(super) async fn stop_slots(
    slots: &mut JoinSet<()>,
    board: &PoolBoard,
    kills: &DrainKills,
    drain_timeout: Duration,
) -> PoolStopReport {
    let ended = match join_all(slots, board, drain_timeout).await {
        true => SlotsEnded::InDrain,
        false => {
            board.pass_drain_deadline();
            match join_all(slots, board, AFTER_DRAIN_KILL_WAIT).await {
                true => SlotsEnded::AfterKills,
                false => {
                    slots.abort_all();
                    let _ = join_all(slots, board, AFTER_DRAIN_KILL_WAIT).await;
                    SlotsEnded::Aborted
                }
            }
        }
    };
    PoolStopReport::of(ended, kills.take())
}

/// Wait up to `bound` for every slot task, then for the occupants of the
/// lost children of `board` whose exit is not seen. A panic of a slot task is
/// a defect and is raised here. Returns whether all of them ended.
async fn join_all(slots: &mut JoinSet<()>, board: &PoolBoard, bound: Duration) -> bool {
    let all = async {
        while let Some(joined) = slots.join_next().await {
            // A cancelled slot task is the abort after the drain; only a
            // panic is raised.
            if let Err(error) = joined {
                if let Ok(panic) = error.try_into_panic() {
                    std::panic::resume_unwind(panic);
                }
            }
        }
        board.no_unseen_exit_waits().await;
    };
    tokio::time::timeout(bound, all).await.is_ok()
}

#[cfg(test)]
mod lease_tests;

#[cfg(test)]
mod stop_bound_tests {
    use super::super::board::ChildLayout;
    use super::*;

    /// A slot task that runs past the drain timeout and the kill of its
    /// child holds the pool stop past `drain_timeout`: the stop waits one
    /// kill wait, aborts it, and ends within the drain timeout plus
    /// [`POOL_STOP_AFTER_DRAIN_DEADLINE`], the term of the lock release
    /// bound.
    #[tokio::test(start_paused = true)]
    async fn a_slot_past_the_drain_timeout_ends_the_pool_stop_within_its_bound() {
        let board = PoolBoard::new(ChildLayout {
            isolated: 1,
            shared_async: 0,
            shared_thread: 0,
        });
        let kills = DrainKills::default();
        let mut slots = JoinSet::new();
        let _abort = slots.spawn(std::future::pending::<()>());
        let drain_timeout = Duration::from_secs(10);
        let started = Instant::now();

        let report = stop_slots(&mut slots, &board, &kills, drain_timeout).await;

        let took = started.elapsed();
        assert_eq!(
            report,
            PoolStopReport::AbortedAfterDrain { killed: Vec::new() }
        );
        assert!(took >= drain_timeout + AFTER_DRAIN_KILL_WAIT, "{took:?}");
        assert!(
            took <= drain_timeout + POOL_STOP_AFTER_DRAIN_DEADLINE,
            "{took:?}"
        );
        assert_eq!(POOL_STOP_AFTER_DRAIN_DEADLINE, Duration::from_secs(10));
    }
}
