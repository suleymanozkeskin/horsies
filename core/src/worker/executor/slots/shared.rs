//! The pool of one kind of shared children, async or thread: the FIFO of
//! tasks and wake-ups (the seat occupants), the placement of each on a
//! seat, and the stop. A wake-up takes one seat, as a task does.
//!
//! Placement runs when a task is submitted, when a seat frees and when a
//! child opens: the open child with the fewest runs and a free seat takes
//! the next task, the lowest slot among equals. A slot takes a task from
//! the FIFO only when the rule picks it; otherwise it wakes the slot the
//! rule picks.

use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{oneshot, watch, Notify};
use tokio::task::JoinSet;
use uuid::Uuid;

use super::board::PoolBoard;
#[cfg(any(test, feature = "test-support"))]
use super::board::SlotPhase;
#[cfg(any(test, feature = "test-support"))]
use super::budgets::PoolTaken;
#[cfg(any(test, feature = "test-support"))]
use super::budgets::SharedSlotService;
use super::defects::run_slot_task;
use super::dispatch::{AttemptEnd, AttemptLog, ClaimedTask, NotRunCause};
use super::pool::{
    not_run_cause, stop_slots, Answer, DrainKills, PlacementWatch, PoolStopReport, Submitted,
    TaskLimit,
};
use super::seat_runs::{place_on_shared_child, OpenChildLoad, Placement, SharedChildKind};
use super::shared_slot::run_shared_slot;
use super::wake_up_end::{SubmittedWakeUp, WakeUpAnswer, WakeUpEnd};
use crate::worker::cancel_router::{LiveDispatches, LiveWakeUps};
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::protocol::{
    ChildKind, InitFrame, ProcessId, SharedRunFrame, SharedWork, TaskInputText, WakeUpFrame,
};
use crate::worker::executor::supervisor::{ChildSource, ExitState, SpawnerHandle};
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::OutputLimit;
use perennial_core_model::events::QueueName;

/// The fixed facts of a shared pool. The number of its slots is on the
/// board; the kind and the seats of its children are in `init`.
#[derive(Debug, Clone)]
pub struct SharedPoolConfig {
    /// The program of each child. The spawner appends the socket descriptor
    /// and the worker pid.
    pub command: ChildCommand,
    /// The first frame of each child; its kind is shared async or shared
    /// thread, with the seats of each child.
    pub init: InitFrame,
    pub worker_id: i32,
    /// Tasks that wait for a seat, at most.
    pub pending_limit: NonZeroUsize,
    /// A child closes when the tasks that ended on this child process reach
    /// this many.
    pub tasks_per_child: TaskLimit,
    pub memory_per_child: MemoryLimit,
    /// The CPUs of each child, set before its init frame.
    pub child_cpus: ChildCpus,
    /// The longest wait for the exit of a child after a `SIGKILL`:
    /// [`CHILD_KILL_WAIT`] in a worker.
    ///
    /// [`CHILD_KILL_WAIT`]: crate::worker::executor::supervisor::CHILD_KILL_WAIT
    pub kill_wait: Duration,
}

/// The kind of the shared children of an init frame. An isolated or a
/// handler init frame for a shared pool is a defect of the caller: it
/// crashes loud.
fn shared_kind_of(init: &InitFrame) -> (SharedChildKind, ExecutionMode, NonZeroUsize) {
    let (kind, class, seats) = match init.child_kind {
        ChildKind::SharedAsync(child) => (
            SharedChildKind::Async,
            ExecutionMode::SharedAsync,
            child.seats.get(),
        ),
        ChildKind::SharedThread(child) => (
            SharedChildKind::Thread,
            ExecutionMode::SharedThread,
            child.seats.get(),
        ),
        ChildKind::Isolated(_) => panic!("a shared pool was given an isolated init frame"),
        ChildKind::Handler => panic!("a shared pool was given a handler init frame"),
    };
    let seats = usize::try_from(seats)
        .ok()
        .and_then(NonZeroUsize::new)
        .expect("the seats of a shared child are 1 to 1000 by their type");
    (kind, class, seats)
}

/// The run frame of the begun `task` with `input` and `work`, with the run
/// number `dispatch`, for a seat of a shared child of the worker `worker_id`.
/// Pure.
pub(super) fn shared_run_frame_of(
    dispatch: DispatchNumber,
    task: &ClaimedTask,
    input: TaskInputText,
    work: SharedWork,
    worker_id: i32,
) -> SharedRunFrame {
    SharedRunFrame {
        dispatch,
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

/// One task that waits for a seat. Its run number is set at the submit.
pub(super) struct QueuedSeatRun {
    pub(super) frame: SharedRunFrame,
    /// The output limit of its task.
    pub(super) output_limit: OutputLimit,
    pub(super) answer: Answer,
    /// The log fields of the attempt.
    pub(super) log: AttemptLog,
}

/// One begun wake-up that waits for a seat. Its dispatch number is set at
/// the submit.
pub(super) struct QueuedSeatWakeUp {
    pub(super) dispatch: DispatchNumber,
    pub(super) frame: WakeUpFrame,
    pub(super) answer: WakeUpAnswer,
}

/// One seat occupant that waits for a seat: a task attempt or a wake-up.
pub(super) enum QueuedSeatOccupant {
    Attempt(QueuedSeatRun),
    WakeUp(QueuedSeatWakeUp),
}

impl QueuedSeatOccupant {
    /// Answers an occupant that never reached a child, for `cause`.
    fn answer_not_run(self, cause: NotRunCause) {
        match self {
            Self::Attempt(queued) => queued.answer.send(AttemptEnd::NotDispatched(cause)),
            Self::WakeUp(queued) => queued.answer.send(WakeUpEnd::NotDispatched(cause)),
        }
    }
}

/// The occupants of one child: the task runs of its attempts (which the
/// claim takes no row of) and the count of its wake-ups. Each takes a seat.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct SeatOccupants {
    pub(super) task_ids: Vec<Uuid>,
    pub(super) wake_ups: usize,
}

impl SeatOccupants {
    /// The seats that the occupants take. Pure.
    fn seats(&self) -> usize {
        self.task_ids.len().saturating_add(self.wake_ups)
    }

    fn is_empty(&self) -> bool {
        self.seats() == 0
    }
}

/// Whether a slot's child takes new tasks, as placement sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Accepting {
    Open,
    NotOpen,
}

/// The load of one slot as placement and the claim see it: whether its
/// child takes new occupants, and its occupants.
#[derive(Debug, Clone)]
struct SlotLoad {
    accepting: Accepting,
    occupants: SeatOccupants,
}

impl SlotLoad {
    /// A slot with no run: its child boots, retires or is gone.
    fn no_run() -> SlotLoad {
        SlotLoad {
            accepting: Accepting::NotOpen,
            occupants: SeatOccupants::default(),
        }
    }
}

/// The load of one closed child of a slot that drains beside the slot's
/// child: it takes no new occupant, and its occupants stay taken until its
/// exit.
#[derive(Debug, Clone)]
struct DrainingLoad {
    pid: ProcessId,
    occupants: SeatOccupants,
}

/// Which child of a slot a load belongs to: the child that the slot
/// serves, or the closed child `pid` that drains beside it in its own task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SlotRole {
    Serving,
    Draining(ProcessId),
}

/// What a slot got from the FIFO.
pub(super) enum Take {
    Run(Box<QueuedSeatOccupant>),
    /// The rule picks another slot: wake it.
    WakeOther(usize),
    Nothing,
}

/// The FIFO, the load of each slot, the runs of children whose exit is not
/// seen yet, and the run numbers, under one lock.
struct Placer {
    queue: VecDeque<QueuedSeatOccupant>,
    /// The load of the child that each slot serves.
    loads: Vec<SlotLoad>,
    /// The loads of the closed children that drain beside the child of each
    /// slot.
    draining: Vec<Vec<DrainingLoad>>,
    /// The occupants of a child that left its slot before its exit was
    /// seen, by the ticket of their [`LingeringRuns`]: the child may still
    /// run them.
    lingering: BTreeMap<u64, SeatOccupants>,
    /// The ticket of the next [`LingeringRuns`].
    next_lingering: u64,
    last_dispatch: u64,
}

impl Placer {
    fn open_loads(&self, seats: NonZeroUsize) -> Vec<OpenChildLoad> {
        self.loads
            .iter()
            .enumerate()
            .filter(|(_, load)| load.accepting == Accepting::Open)
            .map(|(slot, load)| OpenChildLoad {
                slot,
                runs: load.occupants.seats(),
                seats,
            })
            .collect()
    }

    fn choose(&self, seats: NonZeroUsize) -> Placement {
        match self.queue.is_empty() {
            true => Placement::NoSeatFree,
            false => place_on_shared_child(&self.open_loads(seats)),
        }
    }

    /// The seats that take a task at once: the free seats of the open
    /// children, less the tasks that wait for a seat. A run that a closed or a
    /// killed child can still execute keeps its seat, so the pool never executes
    /// more runs at once than its slots have seats.
    fn free_seats(&self, seats: NonZeroUsize) -> usize {
        self.places(seats).saturating_sub(self.queue.len())
    }

    /// The tasks that wait with no free seat for them.
    fn waiting_past_free(&self, seats: NonZeroUsize) -> usize {
        self.queue.len().saturating_sub(self.places(seats))
    }

    /// The free seats of the open children, and at most the seats of the pool
    /// that no run of any child holds.
    fn places(&self, seats: NonZeroUsize) -> usize {
        let held: usize = self.held().map(SeatOccupants::seats).sum();
        let of_the_pool = seats.get().saturating_mul(self.loads.len());
        self.open_free_seats(seats)
            .min(of_the_pool.saturating_sub(held))
    }

    /// The occupants of every child: the open, closing and draining children,
    /// and the children whose exit is not seen yet.
    fn held(&self) -> impl Iterator<Item = &SeatOccupants> {
        self.loads
            .iter()
            .map(|load| &load.occupants)
            .chain(
                self.draining
                    .iter()
                    .flat_map(|slot| slot.iter().map(|draining| &draining.occupants)),
            )
            .chain(self.lingering.values())
    }

    /// The free seats of the open children.
    fn open_free_seats(&self, seats: NonZeroUsize) -> usize {
        self.loads
            .iter()
            .filter(|load| load.accepting == Accepting::Open)
            .map(|load| seats.get().saturating_sub(load.occupants.seats()))
            .sum()
    }

    /// The seats that are taken now, and the tasks that a child of the pool
    /// runs or may still run: the runs of every child, open, closing or
    /// draining, the runs of children whose exit is not seen yet, and the
    /// tasks that wait for a seat.
    #[cfg(any(test, feature = "test-support"))]
    fn taken(&self) -> PoolTaken {
        let taken = self
            .held()
            .map(SeatOccupants::seats)
            .fold(self.queue.len(), usize::saturating_add);
        let live_task_ids = self
            .held()
            .flat_map(|occupants| occupants.task_ids.iter())
            .copied()
            .collect();
        PoolTaken {
            taken: u32::try_from(taken).unwrap_or(u32::MAX),
            live_task_ids,
        }
    }

    fn next_dispatch(&mut self) -> DispatchNumber {
        self.last_dispatch = self.last_dispatch.saturating_add(1);
        DispatchNumber::new(self.last_dispatch).expect("run numbers start at 1")
    }
}

/// The state that the pool and its slot tasks share.
pub(super) struct SharedPoolShared {
    pub(super) config: SharedPoolConfig,
    pub(super) kind: SharedChildKind,
    pub(super) class: ExecutionMode,
    pub(super) seats: NonZeroUsize,
    /// Where the children come from: the spawner in a worker.
    pub(super) source: Arc<dyn ChildSource>,
    pub(super) spawner: SpawnerHandle,
    pub(super) live: LiveDispatches,
    /// The registry of the wake-ups that the children of the pool hold:
    /// the beats renew their leases, a self-stop kills their children, and
    /// the worker routes their linger signals.
    pub(super) wake_ups: LiveWakeUps,
    pub(super) board: Arc<PoolBoard>,
    /// The board index of this pool's first slot.
    pub(super) first: usize,
    placer: Mutex<Placer>,
    /// One per slot of this pool: placement picked the slot.
    pub(super) wakes: Vec<Notify>,
    pub(super) drain_kills: DrainKills,
}

fn lock(placer: &Mutex<Placer>) -> MutexGuard<'_, Placer> {
    // A poisoned lock means a panic while it was held; the queue and the
    // loads are still valid values.
    placer.lock().unwrap_or_else(PoisonError::into_inner)
}

impl SharedPoolShared {
    /// The `max_drain_time` of the children of this pool, from its init
    /// frame.
    ///
    /// # Panics
    ///
    /// When the init frame is not of a shared child: a shared pool is
    /// built from a shared init frame ([`shared_kind_of`]).
    pub(super) fn max_drain_time(&self) -> Duration {
        match self.config.init.child_kind {
            ChildKind::SharedAsync(child) => Duration::from_micros(child.max_drain_time.get()),
            ChildKind::SharedThread(child) => Duration::from_micros(child.max_drain_time.get()),
            ChildKind::Isolated(_) | ChildKind::Handler => {
                panic!("a shared pool has the init frame of a shared child")
            }
        }
    }

    /// The state of a pool with no slot task: its slots are started by
    /// [`SharedPool`], or driven by a test.
    pub(super) fn build(
        config: SharedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        source: Arc<dyn ChildSource>,
        live: LiveDispatches,
    ) -> Arc<Self> {
        Self::build_with_wake_ups(config, board, spawner, source, live, LiveWakeUps::default())
    }

    /// As [`SharedPoolShared::build`], whose children hold the wake-ups that
    /// the worker submits in `wake_ups`.
    fn build_with_wake_ups(
        config: SharedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        source: Arc<dyn ChildSource>,
        live: LiveDispatches,
        wake_ups: LiveWakeUps,
    ) -> Arc<Self> {
        let (kind, class, seats) = shared_kind_of(&config.init);
        let indices = board.slots_of(class);
        let count = indices.len();
        Arc::new(Self {
            config,
            kind,
            class,
            seats,
            source,
            spawner,
            live,
            wake_ups,
            first: indices.start,
            board,
            placer: Mutex::new(Placer {
                queue: VecDeque::new(),
                loads: vec![SlotLoad::no_run(); count],
                draining: vec![Vec::new(); count],
                lingering: BTreeMap::new(),
                next_lingering: 1,
                last_dispatch: 0,
            }),
            wakes: (0..count).map(|_| Notify::new()).collect(),
            drain_kills: DrainKills::default(),
        })
    }

    /// Publish the load of slot `local`: whether its child takes new
    /// occupants, and its occupants. Wake the slot that placement picks for
    /// the next occupant.
    pub(super) fn publish_load(
        &self,
        local: usize,
        accepting: Accepting,
        occupants: SeatOccupants,
    ) {
        let chosen = {
            let mut placer = lock(&self.placer);
            placer.loads[local] = SlotLoad {
                accepting,
                occupants,
            };
            placer.choose(self.seats)
        };
        match chosen {
            Placement::OnSlot(slot) => self.wakes[slot].notify_one(),
            Placement::NoSeatFree => match accepting {
                Accepting::Open => self.board.note_place_open(),
                Accepting::NotOpen => {}
            },
        }
    }

    /// Take the next task for slot `local`, when placement picks it.
    pub(super) fn take_for(&self, local: usize) -> Take {
        let mut placer = lock(&self.placer);
        match placer.choose(self.seats) {
            Placement::NoSeatFree => Take::Nothing,
            Placement::OnSlot(slot) if slot != local => Take::WakeOther(slot),
            Placement::OnSlot(_) => match placer.queue.pop_front() {
                Some(queued) => {
                    let occupants = &mut placer.loads[local].occupants;
                    match &queued {
                        QueuedSeatOccupant::Attempt(run) => {
                            occupants.task_ids.push(run.frame.task_id);
                        }
                        QueuedSeatOccupant::WakeUp(_) => {
                            occupants.wake_ups = occupants.wake_ups.saturating_add(1);
                        }
                    }
                    Take::Run(Box::new(queued))
                }
                None => Take::Nothing,
            },
        }
    }

    /// Slot `local` hands the child `pid` that it served, with `occupants`,
    /// to its drain: under one lock the occupants move from the load of the
    /// slot to a draining load of that child, so the claim never counts them
    /// twice or not at all. The slot takes no occupant until its replacement
    /// opens. Any number of closed children may drain beside the slot's one
    /// open child.
    pub(super) fn hand_off_to_drain(&self, local: usize, pid: ProcessId, occupants: SeatOccupants) {
        let mut placer = lock(&self.placer);
        placer.loads[local] = SlotLoad::no_run();
        placer.draining[local].push(DrainingLoad { pid, occupants });
    }

    /// Publish the occupants of the draining child `pid` of slot `local`. A
    /// draining child takes no new occupant, so placement picks no slot for
    /// it.
    pub(super) fn publish_draining_load(
        &self,
        local: usize,
        pid: ProcessId,
        occupants: SeatOccupants,
    ) {
        let mut placer = lock(&self.placer);
        if let Some(entry) = placer.draining[local]
            .iter_mut()
            .find(|entry| entry.pid == pid)
        {
            entry.occupants = occupants;
        }
    }

    /// The task of the draining child `pid` of slot `local` ended: the slot
    /// drops its draining load. After the release of its occupants
    /// ([`Self::release_after_exit`]) this changes nothing; after a panic of
    /// the task, which dropped the child (its channel kills it), it drops
    /// the occupants, as the slot task does at its own panic.
    pub(super) fn clear_draining_load(&self, local: usize, pid: ProcessId) {
        lock(&self.placer).draining[local].retain(|entry| entry.pid != pid);
    }

    /// The child of slot `local` in `role` ends, and held `occupants` when
    /// it left: its load is empty now. The occupants stay taken (and the
    /// tasks live) until `exit` shows the child's exit, at the latest until
    /// the pool stops: a kill that was not delivered, or an exit that was
    /// not seen, leaves a child that may still run them. The wait does not
    /// hold the slot, which boots its next child meanwhile.
    pub(super) fn release_after_exit(
        self: &Arc<Self>,
        local: usize,
        role: SlotRole,
        occupants: SeatOccupants,
        exit: watch::Receiver<ExitState>,
    ) {
        let exited = *exit.borrow() != ExitState::Running;
        let lingering = {
            let mut placer = lock(&self.placer);
            match role {
                SlotRole::Serving => placer.loads[local] = SlotLoad::no_run(),
                SlotRole::Draining(pid) => {
                    placer.draining[local].retain(|entry| entry.pid != pid);
                }
            }
            match (exited, occupants.is_empty()) {
                (true, _) | (false, true) => None,
                (false, false) => {
                    let ticket = placer.next_lingering;
                    placer.next_lingering += 1;
                    let _first = placer.lingering.insert(ticket, occupants);
                    Some(LingeringRuns {
                        pool: Arc::clone(self),
                        ticket,
                    })
                }
            }
        };
        if let Some(lingering) = lingering {
            let stop = self.board.stop.clone();
            tokio::spawn(hold_runs_until_exit(lingering, exit, stop));
        }
    }

    /// Gives the work that waits for a child back, because no child of the pool
    /// could start for so long: a worker with a child takes it. Writes one line
    /// when work waited.
    pub(super) fn release_waiting(&self) {
        let waiting = lock(&self.placer).queue.len();
        if waiting > 0 {
            tracing::warn!(
                waiting,
                "no child of the shared pool could start for {}s: the {waiting} begun runs that wait \
                 for one go back to the queue",
                self.board.wait_without_child().get().as_secs(),
            );
            self.answer_waiting(NotRunCause::PoolFailed);
        }
    }

    fn answer_waiting(&self, cause: NotRunCause) {
        let waiting: Vec<QueuedSeatOccupant> = lock(&self.placer).queue.drain(..).collect();
        for queued in waiting {
            queued.answer_not_run(cause);
        }
    }

    /// Queues the begun wake-up `frame` for a seat, with the next dispatch
    /// number of the pool, and wakes the slot that placement picks.
    fn submit_wake_up(&self, frame: WakeUpFrame) -> SubmittedWakeUp {
        let (sender, receiver) = oneshot::channel();
        let chosen = {
            let mut placer = lock(&self.placer);
            // Read under the placer lock, as for a task.
            if let Some(cause) = not_run_cause(&self.board.health()) {
                return SubmittedWakeUp::NotDispatched(cause);
            }
            if placer.queue.len() >= self.config.pending_limit.get() {
                return SubmittedWakeUp::NotDispatched(NotRunCause::QueueFull);
            }
            let dispatch = placer.next_dispatch();
            placer
                .queue
                .push_back(QueuedSeatOccupant::WakeUp(QueuedSeatWakeUp {
                    dispatch,
                    frame,
                    answer: WakeUpAnswer::new(sender),
                }));
            placer.choose(self.seats)
        };
        if let Placement::OnSlot(slot) = chosen {
            self.wakes[slot].notify_one();
        }
        SubmittedWakeUp::Queued(receiver)
    }
}

/// The runs of a child that left its slot before its exit was seen: they
/// stay taken and live in the pool until this value drops.
pub(super) struct LingeringRuns {
    pool: Arc<SharedPoolShared>,
    ticket: u64,
}

impl Drop for LingeringRuns {
    fn drop(&mut self) {
        let _released = lock(&self.pool.placer).lingering.remove(&self.ticket);
    }
}

/// Hold `lingering` until `exit` shows the exit of its child, the spawner
/// ends (no exit can be seen any more), or the pool stops.
async fn hold_runs_until_exit(
    lingering: LingeringRuns,
    mut exit: watch::Receiver<ExitState>,
    stop: tokio_util::sync::CancellationToken,
) {
    tokio::select! {
        _seen = exit.wait_for(|state| *state != ExitState::Running) => {}
        () = stop.cancelled() => {}
    }
    drop(lingering);
}

/// Answer every waiting task with `PoolFailed` when the pools fail. Ends at
/// the stop, which answers the waiting tasks itself.
async fn answer_at_failure(shared: Arc<SharedPoolShared>) {
    tokio::select! {
        () = shared.board.failed.cancelled() => shared.answer_waiting(NotRunCause::PoolFailed),
        () = shared.board.stop.cancelled() => {}
    }
}

/// Whether `work` fits a child of `kind`; anything else would end the
/// child as a bad parent frame.
fn work_fits(kind: SharedChildKind, work: &SharedWork) -> bool {
    match (kind, work) {
        (SharedChildKind::Async, SharedWork::AsyncTask { .. })
        | (SharedChildKind::Thread, SharedWork::ThreadTask { .. })
        | (_, SharedWork::Refusal(_)) => true,
        (SharedChildKind::Async, SharedWork::ThreadTask { .. })
        | (SharedChildKind::Thread, SharedWork::AsyncTask { .. }) => false,
    }
}

/// The seats of a shared pool that take wake-ups. Cloned into each task
/// that settles a wake-up; a submit after the pool stopped is answered
/// `NotDispatched(PoolStopping)`.
#[derive(Clone)]
pub struct SharedWakeUpSeats {
    shared: Arc<SharedPoolShared>,
}

impl SharedWakeUpSeats {
    /// Queues the begun wake-up `frame` for a seat of the pool. Its end
    /// comes on the receiver of [`SubmittedWakeUp::Queued`], exactly once.
    pub fn submit(&self, frame: WakeUpFrame) -> SubmittedWakeUp {
        self.shared.submit_wake_up(frame)
    }
}

/// The shared children of one kind of a worker. Clones share the slots of
/// the pool; the worker stops it once every loop that dispatches through it
/// ended.
#[derive(Clone)]
pub struct SharedPool {
    shared: Arc<SharedPoolShared>,
    slots: Arc<tokio::sync::Mutex<JoinSet<()>>>,
}

impl SharedPool {
    /// Start one slot task per slot of the pool's class on `board`. Each
    /// boots its child at once.
    #[cfg(any(test, feature = "test-support"))]
    pub fn start(
        config: SharedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        live: LiveDispatches,
    ) -> Self {
        let source: Arc<dyn ChildSource> = Arc::new(spawner.clone());
        Self::start_with(config, board, spawner, source, live, LiveWakeUps::default())
    }

    /// As `SharedPool::start`, whose children run the wake-ups that the
    /// worker submits: each held wake-up registers in `wake_ups`, where the
    /// beats renew its lease, a self-stop kills its child, and the worker
    /// routes its linger signals.
    pub fn start_with_wake_ups(
        config: SharedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        live: LiveDispatches,
        wake_ups: LiveWakeUps,
    ) -> Self {
        let source: Arc<dyn ChildSource> = Arc::new(spawner.clone());
        Self::start_with(config, board, spawner, source, live, wake_ups)
    }

    /// Start the pool with its children from `source`, a source over
    /// `spawner` that a test builds.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn start_from_source(
        config: SharedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        source: Arc<dyn ChildSource>,
        live: LiveDispatches,
    ) -> Self {
        Self::start_with(config, board, spawner, source, live, LiveWakeUps::default())
    }

    fn start_with(
        config: SharedPoolConfig,
        board: Arc<PoolBoard>,
        spawner: SpawnerHandle,
        source: Arc<dyn ChildSource>,
        live: LiveDispatches,
        wake_ups: LiveWakeUps,
    ) -> Self {
        let shared =
            SharedPoolShared::build_with_wake_ups(config, board, spawner, source, live, wake_ups);
        let count = shared.wakes.len();
        let mut slots = JoinSet::new();
        for local in 0..count {
            let slot = run_shared_slot(Arc::clone(&shared), local);
            let index = shared.first + local;
            slots.spawn(run_slot_task(Arc::clone(&shared.board), index, slot));
        }
        slots.spawn(answer_at_failure(Arc::clone(&shared)));
        Self {
            shared,
            slots: Arc::new(tokio::sync::Mutex::new(slots)),
        }
    }

    /// Queue one task for a seat. Its run number is the next of the pool.
    /// The input is dropped once the frame is sent. Work that does not fit
    /// the pool's kind is a defect of the route: it crashes loud.
    #[cfg(any(test, feature = "test-support"))]
    pub fn submit(&self, task: &ClaimedTask, input: TaskInputText, work: SharedWork) -> Submitted {
        let (watch, _receipt) = super::pool::test_watched_placement();
        self.submit_watched(task, input, work, watch)
    }

    /// As `SharedPool::submit`; `watch` is told when a child takes the
    /// task, with the class of this pool as the kind of the child.
    pub fn submit_watched(
        &self,
        task: &ClaimedTask,
        input: TaskInputText,
        work: SharedWork,
        watch: PlacementWatch,
    ) -> Submitted {
        assert!(
            work_fits(self.shared.kind, &work),
            "task {} was routed to the {} pool with work of another kind",
            task.task_id,
            self.shared.class
        );
        let (sender, receiver) = oneshot::channel();
        let chosen = {
            let mut placer = lock(&self.shared.placer);
            // Read under the placer lock: a failure that fires after this
            // read finds the task in the queue and answers it.
            if let Some(cause) = not_run_cause(&self.shared.board.health()) {
                return Submitted::NotDispatched(cause);
            }
            if placer.queue.len() >= self.shared.config.pending_limit.get() {
                return Submitted::NotDispatched(NotRunCause::QueueFull);
            }
            let dispatch = placer.next_dispatch();
            placer
                .queue
                .push_back(QueuedSeatOccupant::Attempt(QueuedSeatRun {
                    frame: shared_run_frame_of(
                        dispatch,
                        task,
                        input,
                        work,
                        self.shared.config.worker_id,
                    ),
                    output_limit: task.options.output_limit(),
                    answer: Answer::watched(sender, watch, self.shared.class),
                    log: task.log(),
                }));
            placer.choose(self.shared.seats)
        };
        if let Placement::OnSlot(slot) = chosen {
            self.shared.wakes[slot].notify_one();
        }
        Submitted::Queued(receiver)
    }

    /// The seats that take a task at once: the free seats of the open
    /// children, less the runs of the closed and the killed children and the
    /// tasks that wait for a seat. 0 once the pools stop
    /// or failed (Python `SlotPool.free_shared_async_seats`,
    /// `free_shared_thread_seats`).
    pub fn free_seats(&self) -> u32 {
        let placer = lock(&self.shared.placer);
        match self.shared.board.not_serving() {
            true => 0,
            false => u32::try_from(placer.free_seats(self.shared.seats)).unwrap_or(u32::MAX),
        }
    }

    /// The seats of the pool that take wake-ups: a handle that the tasks of
    /// the worker keep.
    pub fn wake_up_seats(&self) -> SharedWakeUpSeats {
        SharedWakeUpSeats {
            shared: Arc::clone(&self.shared),
        }
    }

    /// The tasks that wait in the pool with no free seat for them: the
    /// tasks that the worker claimed ahead of its free seats.
    pub fn waiting_past_free_seats(&self) -> u32 {
        let placer = lock(&self.shared.placer);
        u32::try_from(placer.waiting_past_free(self.shared.seats)).unwrap_or(u32::MAX)
    }

    /// The seats that are taken now, and the tasks that a child of the pool
    /// runs or may still run, under one lock: each run of every child (a
    /// closing child's and a killed child's included), until its seat ended
    /// it or, when the child leaves, until the child's exit is seen; and
    /// each task that waits for a seat. The claim counts these seats as
    /// taken, whatever the database counts, and takes no row of these tasks.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn taken(&self) -> PoolTaken {
        lock(&self.shared.placer).taken()
    }

    /// The service of each slot with its seats and the seats of its
    /// draining child, for the claim budget.
    #[cfg(any(test, feature = "test-support"))]
    pub fn service(&self) -> Vec<SharedSlotService> {
        self.shared
            .board
            .slot_children_of(self.shared.class)
            .iter()
            .map(|children| SharedSlotService {
                service: children.phase.service(),
                seats: u32::try_from(self.shared.seats.get()).unwrap_or(u32::MAX),
                draining: children.draining_seats(),
            })
            .collect()
    }

    /// The state of each slot of the pool, for the worker snapshot.
    #[cfg(any(test, feature = "test-support"))]
    pub fn slot_states(&self) -> Vec<SlotPhase> {
        self.shared.board.phases_of(self.shared.class)
    }

    /// Stop: waiting tasks get `NotDispatched(PoolStopping)`; each open
    /// child closes, drains and gets the stop frame; at `drain_timeout` the
    /// children that still run tasks are killed, and each run gets its
    /// verdict; the slots get one kill wait more (`CHILD_KILL_WAIT`, 5 s), then
    /// are aborted. The report names the tasks of the children that the
    /// deadline killed.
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
