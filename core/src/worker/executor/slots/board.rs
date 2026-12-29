//! The board of every slot of a worker, of every kind: the one view the
//! restart rules read, the first generation and the baselines of its
//! children, the pool failure, and the stop.
//!
//! Slots are numbered across kinds, as in Python: the isolated slots first,
//! then the shared async slots, then the shared thread slots, then the slot of
//! the isolated child that starts on demand ([`super::on_demand`]). "Another
//! child serves" and "every other slot is down" look at all of them.
//!
//! Each slot has the phase of the child that it serves. A shared slot also
//! has the closed children that drain beside it ([`DrainingChild`]), each in
//! its own task: each child has its own entry, so an update of one never
//! changes the others. Any slot also has the killed children that left it
//! before their exit was seen ([`KilledChild`]).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use std::num::NonZeroU32;
use tokio::sync::{watch, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::budgets::{DrainingSeats, SlotService};
use super::dispatch::ExecutionMode;
use super::unseen_exit::{SeatLeaseBound, UnseenExits};
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::executor::protocol::{ProcessId, RssReading};
use crate::worker::executor::supervisor::boot::BootFailureDetail;
use crate::worker::executor::supervisor::notice_route::NoticeRoute;
use crate::worker::executor::supervisor::AttemptRoute;
use crate::worker::executor::supervisor::{
    BootFailure, BootFailureCause, ChildLost, ExitState, PoolAtFailure,
};
use crate::worker::liveness::WorkerLivenessTiming;

/// A slot that is down after a boot failure that can clear.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownState {
    pub cause: BootFailureCause,
    pub detail: String,
    pub down_since: DateTime<Utc>,
    pub failed_boots: NonZeroU32,
}

/// The state of one slot, as the board keeps it (Python executor design,
/// sections 8.2 and 8.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotPhase {
    /// The slot of the on-demand child has no process: no work waits for it.
    NoChildNeeded,
    Booting,
    /// A child serves with `runs` occupants: an isolated child idle (0) or
    /// busy (1), a shared child open.
    Serving {
        pid: ProcessId,
        runs: u32,
    },
    /// A shared child takes no new task; `runs` tasks are still on it.
    Closing {
        pid: ProcessId,
        runs: u32,
    },
    Retiring,
    Down(DownState),
}

impl SlotPhase {
    /// The service of the slot, for the claim budget.
    pub fn service(&self) -> SlotService {
        match self {
            Self::Booting => SlotService::Booting,
            Self::Serving { .. } => SlotService::InService,
            Self::Closing { runs, .. } => SlotService::Closing { runs: *runs },
            Self::Retiring => SlotService::Retiring,
            Self::Down(_) | Self::NoChildNeeded => SlotService::Down,
        }
    }
}

/// Why no replacement child can start. The worker stops with a non-zero
/// exit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolFailure {
    /// A start hook of a child failed or hung; `detail` is the cause.
    ChildHookFailed { detail: BootFailureDetail },
    /// The last counted boot attempt of a slot failed.
    BootAttemptsExhausted { attempts: u32, last: BootFailure },
    /// Slot `slot` (its board index) hit [`SLOT_DEFECT_LIMIT`] defects with
    /// no finished task between them; `detail` names the last one.
    ///
    /// [`SLOT_DEFECT_LIMIT`]: super::defects::SLOT_DEFECT_LIMIT
    SlotDefectsRepeated {
        slot: usize,
        detail: BootFailureDetail,
    },
    /// The task of slot `slot` (its board index) ended by a panic outside the
    /// code that serves a child: nothing boots a child for the slot any more.
    /// `detail` names the panic.
    SlotTaskPanicked {
        slot: usize,
        detail: BootFailureDetail,
    },
}

impl std::fmt::Display for PoolFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChildHookFailed { detail } => {
                write!(f, "the child_process_start hook failed: {detail}")
            }
            Self::BootAttemptsExhausted { attempts, last } => {
                write!(
                    f,
                    "{attempts} child boot attempts failed; the last one: {last}"
                )
            }
            Self::SlotDefectsRepeated { slot, detail } => write!(
                f,
                "slot {slot} hit {} defects in a row: {detail}",
                super::defects::SLOT_DEFECT_LIMIT
            ),
            Self::SlotTaskPanicked { slot, detail } => {
                write!(f, "slot {slot} is gone: {detail}")
            }
        }
    }
}

/// The health of the pools.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolHealth {
    Serving,
    Failed(PoolFailure),
    Stopping,
}

/// Whether a slot booted a child at least once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BootedOnce {
    No,
    Yes,
}

/// A child that sent its ready frame: its pid and the RSS of that frame.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReadyChild {
    pub pid: ProcessId,
    pub rss: RssReading,
}

/// The settled RSS of a ready child, for the memory baseline guard of its
/// kind (Python `ChildBaseline`). `slot` is its board index; `class` names
/// the kind of the child.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChildBaseline {
    pub slot: usize,
    pub class: ExecutionMode,
    pub pid: ProcessId,
    pub rss: RssReading,
}

/// Whether the first generation is in: every slot booted once or is down,
/// and at least one slot booted. It stays in once it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FirstGeneration {
    Pending,
    In,
}

/// Why the start of the pools ended with no first generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartEnd {
    /// No replacement child can start. The worker stops with a non-zero
    /// exit.
    Failed(PoolFailure),
    /// The stop came during the start. This is no failure.
    Stopped,
}

/// Whether the pools failed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Condition {
    Serving,
    Failed(PoolFailure),
}

struct BoardSlot {
    class: ExecutionMode,
    /// The phase of the child that the slot serves.
    phase: SlotPhase,
    booted: BootedOnce,
    /// The last reading of the child of `phase`.
    rss: LastRss,
    /// The closed children that drain beside the child of `phase`.
    draining: Vec<DrainingEntry>,
    /// The killed children that left the slot before their exit was seen, one
    /// per process that is still there.
    killed: Vec<KilledChild>,
}

/// The last RSS reading of a child, for the worker snapshot.
#[derive(Debug, Clone, Copy, PartialEq)]
enum LastRss {
    /// No reading is kept: the slot boots, retires or is down, or its child
    /// changed.
    NoChild,
    /// The last reading of the child `pid`: the RSS of its ready frame, then
    /// of each result frame.
    Read { pid: ProcessId, rss: RssReading },
}

/// The reading `rss` while it is a reading of the child `pid`, else none.
/// Pure.
fn reading_of(rss: LastRss, pid: ProcessId) -> LastRss {
    match rss {
        LastRss::Read { pid: read, rss } if read == pid => LastRss::Read { pid, rss },
        LastRss::Read { .. } | LastRss::NoChild => LastRss::NoChild,
    }
}

/// The child of a slot that drains beside the child of the slot's phase,
/// as the board keeps it.
#[derive(Debug, Clone, Copy, PartialEq)]
struct DrainingEntry {
    /// The child that drains.
    pid: ProcessId,
    /// Its occupants now.
    runs: u32,
    /// Its last reading, taken over from the slot at the hand-off.
    rss: LastRss,
    /// Its drain now.
    drain: ChildDrain,
}

/// The drain clock of a closed child that drains: it runs since
/// `started_at`, when an occupant of the child was first stuck, and the
/// worker kills the child at `kill_at` at the latest (the `max_drain_time`
/// of its pool after `started_at`). The clock never moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainClockRun {
    pub started_at: Instant,
    pub kill_at: Instant,
}

/// The drain of a closed child: its occupants are finishing with no drain
/// clock, or its drain clock runs, with its `stuck` occupants now (a stuck
/// occupant started the clock; it may have ended since).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildDrain {
    NoDrainClock,
    Running { stuck: u32, clock: DrainClockRun },
}

/// A closed child of a shared slot that drains beside the child of the
/// slot's phase, in its own task. It takes no new occupant and its
/// occupants go on to their own ends: a child with no stuck occupant is
/// `Closing` (no drain clock); once an occupant is stuck the child is
/// `Draining`, with its drain clock and its `max_drain_time` deadline, and
/// the worker kills it when only stuck occupants remain or at that deadline.
/// Its slot boots and serves a replacement meanwhile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainingChild {
    /// No child of the slot drains beside the child of its phase.
    NoChild,
    /// The child `pid` is closed and its `runs` occupants are finishing: no
    /// drain clock runs.
    Closing { pid: ProcessId, runs: u32 },
    /// The child `pid` is closed, has `runs` occupants and `stuck` stuck
    /// occupants: its drain clock `clock` runs to its `max_drain_time`
    /// deadline.
    Draining {
        pid: ProcessId,
        runs: u32,
        stuck: u32,
        clock: DrainClockRun,
    },
}

impl DrainingChild {
    /// The seats of the draining child, for the claim budget.
    pub fn seats(&self) -> DrainingSeats {
        match self {
            Self::NoChild => DrainingSeats::NoDrainingChild,
            Self::Closing { runs, .. } | Self::Draining { runs, .. } => {
                DrainingSeats::Draining { runs: *runs }
            }
        }
    }

    fn of(entry: &DrainingEntry) -> Self {
        match entry.drain {
            ChildDrain::NoDrainClock => Self::Closing {
                pid: entry.pid,
                runs: entry.runs,
            },
            ChildDrain::Running { stuck, clock } => Self::Draining {
                pid: entry.pid,
                runs: entry.runs,
                stuck,
                clock,
            },
        }
    }
}

/// A child that the worker killed and that left its slot before its exit
/// was seen: it may still run its occupants, so the board keeps it until its
/// exit is seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KilledChild {
    pub pid: ProcessId,
    /// The occupants that it held when it left its slot.
    pub runs: u32,
    /// The stuck ones of them.
    pub stuck: u32,
}

/// The children of one slot, read under one lock: the phase of the child
/// that it serves, the closed children that drain beside it, and the killed
/// children whose exit is not seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotChildren {
    pub phase: SlotPhase,
    pub draining: Vec<DrainingChild>,
    pub killed: Vec<KilledChild>,
}

impl SlotChildren {
    /// The seats that all closed children of the slot hold, for the claim
    /// budget: none when no child drains.
    pub fn draining_seats(&self) -> DrainingSeats {
        match self.draining.iter().fold(0_u32, |sum, child| match child {
            DrainingChild::NoChild => sum,
            DrainingChild::Closing { runs, .. } | DrainingChild::Draining { runs, .. } => {
                sum.saturating_add(*runs)
            }
        }) {
            0 => DrainingSeats::NoDrainingChild,
            runs => DrainingSeats::Draining { runs },
        }
    }
}

/// The process id of the child that a slot in `phase` serves: `Serving` and
/// `Closing` hold one. Pure.
fn child_of(phase: &SlotPhase) -> Option<ProcessId> {
    match phase {
        SlotPhase::Serving { pid, .. } | SlotPhase::Closing { pid, .. } => Some(*pid),
        SlotPhase::NoChildNeeded
        | SlotPhase::Booting
        | SlotPhase::Retiring
        | SlotPhase::Down(_) => None,
    }
}

/// The reading that a slot keeps when it enters `phase`: the reading of its
/// child while the phase holds the same child, else none. A replaced
/// child's reading leaves with it. Pure.
fn kept_rss(rss: LastRss, phase: &SlotPhase) -> LastRss {
    match (rss, child_of(phase)) {
        (LastRss::Read { pid, rss }, Some(child)) if pid == child => LastRss::Read { pid, rss },
        (LastRss::Read { .. } | LastRss::NoChild, _) => LastRss::NoChild,
    }
}

#[cfg(test)]
/// The last RSS reading of the child of one slot.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChildRss {
    /// The board index of the slot.
    pub slot: usize,
    /// The kind of the child.
    pub class: ExecutionMode,
    pub pid: ProcessId,
    pub rss: RssReading,
}

struct Slots {
    slots: Vec<BoardSlot>,
    condition: Condition,
    first_generation: FirstGeneration,
    /// One baseline per slot that booted in the first generation; a
    /// replacement child of a slot replaces the baseline of its slot.
    first_baselines: BTreeMap<usize, ChildBaseline>,
    /// The kinds whose baseline went to the guard: through the start for
    /// the first generation, through the new-kind queue after it.
    kinds_with_baseline: BTreeSet<ExecutionMode>,
    /// The baseline of the first ready child of each kind that had no
    /// ready child in the first generation; each kind at most once.
    new_kind_baselines: VecDeque<ChildBaseline>,
}

impl Slots {
    /// Mark the first generation in when every slot booted once or is
    /// down, and at least one slot booted. Returns whether this call did.
    fn check_first_generation(&mut self) -> bool {
        if self.first_generation == FirstGeneration::In {
            return false;
        }
        let any_booted = self.slots.iter().any(|slot| slot.booted == BootedOnce::Yes);
        let every_slot_booted_or_down = self.slots.iter().all(|slot| {
            matches!(slot.phase, SlotPhase::Down(_) | SlotPhase::NoChildNeeded)
                || slot.booted == BootedOnce::Yes
        });
        match any_booted && every_slot_booted_or_down {
            true => {
                self.first_generation = FirstGeneration::In;
                true
            }
            false => false,
        }
    }
}

/// Whether the board has the slot of an isolated child that starts on demand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnDemandSlot {
    NoSlot,
    LastSlot,
}

/// The children of each kind that a worker runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildLayout {
    pub isolated: usize,
    pub shared_async: usize,
    pub shared_thread: usize,
}

/// Every slot of a worker, the pool failure and the stop. Shared by the
/// isolated pool and the shared pools.
pub struct PoolBoard {
    slots: Mutex<Slots>,
    layout: ChildLayout,
    on_demand: OnDemandSlot,
    /// Cancelled at the stop: no new task, booting children are ended.
    pub(super) stop: CancellationToken,
    /// Cancelled when the pools fail: every slot stops taking tasks.
    pub(super) failed: CancellationToken,
    /// Cancelled at the drain deadline: children with tasks are killed.
    pub(super) drain_deadline: CancellationToken,
    /// Cancelled when the first generation is in.
    first_generation_in: CancellationToken,
    /// Woken when a new-kind baseline is queued.
    new_kind: Notify,
    /// Woken when a child becomes ready to take a task after a boot. Holds
    /// at most one wake while no one waits.
    child_ready: Notify,
    /// Woken when a child has a free place and no run of its pool waits for it.
    /// Holds at most one wake while no one waits.
    place_open: Notify,
    /// Where the boots of the slots are told: a child ready, a slot down, a
    /// slot back in service.
    telemetry: WorkerTelemetry,
    /// Where the `notice_events` frames of the children go.
    notices: NoticeRoute,
    /// Where the `attempt_call` frames of the children go.
    attempts: AttemptRoute,
    /// The occupants of the lost children whose exit is not seen.
    unseen_exits: UnseenExits,
    /// How long begun work waits in a pool with no serving child.
    wait_without_child: WaitWithoutChild,
}

/// How long the begun work of a pool waits for a child while no child of the pool
/// serves. After it, the work goes back to the queue, where a worker with a child
/// takes it: one death span, the time after which the work of a dead worker goes
/// back too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitWithoutChild(Duration);

impl WaitWithoutChild {
    /// The death span of `timing`. Pure.
    pub fn of(timing: &WorkerLivenessTiming) -> Self {
        Self(timing.death_span())
    }

    /// The wait `wait`, for a test that waits for it.
    #[cfg(test)]
    pub(super) const fn for_tests(wait: Duration) -> Self {
        Self(wait)
    }

    pub(super) const fn get(self) -> Duration {
        self.0
    }
}

impl PoolBoard {
    /// A board for these children; every slot boots.
    pub fn new(layout: ChildLayout) -> Self {
        let classes = std::iter::repeat_n(ExecutionMode::Isolated, layout.isolated)
            .chain(std::iter::repeat_n(
                ExecutionMode::SharedAsync,
                layout.shared_async,
            ))
            .chain(std::iter::repeat_n(
                ExecutionMode::SharedThread,
                layout.shared_thread,
            ));
        let slots = classes
            .map(|class| BoardSlot {
                class,
                phase: SlotPhase::Booting,
                booted: BootedOnce::No,
                rss: LastRss::NoChild,
                draining: Vec::new(),
                killed: Vec::new(),
            })
            .collect();
        Self {
            slots: Mutex::new(Slots {
                slots,
                condition: Condition::Serving,
                first_generation: FirstGeneration::Pending,
                first_baselines: BTreeMap::new(),
                kinds_with_baseline: BTreeSet::new(),
                new_kind_baselines: VecDeque::new(),
            }),
            layout,
            on_demand: OnDemandSlot::NoSlot,
            stop: CancellationToken::new(),
            failed: CancellationToken::new(),
            drain_deadline: CancellationToken::new(),
            first_generation_in: CancellationToken::new(),
            new_kind: Notify::new(),
            child_ready: Notify::new(),
            place_open: Notify::new(),
            telemetry: WorkerTelemetry::Off,
            notices: NoticeRoute::Dropped,
            attempts: AttemptRoute::NotServed,
            unseen_exits: UnseenExits::new(SeatLeaseBound::of(&WorkerLivenessTiming::default())),
            wait_without_child: WaitWithoutChild::of(&WorkerLivenessTiming::default()),
        }
    }

    /// This board with one slot more, the last one: the slot of the isolated
    /// child that starts on demand. It has no child yet, and the first
    /// generation does not wait for it.
    pub fn with_on_demand_slot(mut self) -> Self {
        self.on_demand = OnDemandSlot::LastSlot;
        self.lock().slots.push(BoardSlot {
            class: ExecutionMode::Isolated,
            phase: SlotPhase::NoChildNeeded,
            booted: BootedOnce::No,
            rss: LastRss::NoChild,
            draining: Vec::new(),
            killed: Vec::new(),
        });
        self
    }

    /// Whether the board has the slot of an on-demand child.
    pub fn on_demand_slot(&self) -> OnDemandSlot {
        self.on_demand
    }

    /// This board, whose lost children with no exit seen hold their
    /// occupants for at most `bound`.
    pub fn with_seat_lease_bound(self, bound: SeatLeaseBound) -> Self {
        Self {
            unseen_exits: UnseenExits::new(bound),
            ..self
        }
    }

    /// This board, whose begun work waits at most `wait` in a pool with no
    /// serving child.
    pub fn with_wait_without_child(self, wait: WaitWithoutChild) -> Self {
        Self {
            wait_without_child: wait,
            ..self
        }
    }

    pub(super) fn wait_without_child(&self) -> WaitWithoutChild {
        self.wait_without_child
    }

    /// Whether no slot of `class` has a child that serves.
    pub(super) fn no_child_serves(&self, class: ExecutionMode) -> bool {
        self.lock()
            .slots
            .iter()
            .filter(|slot| slot.class == class)
            .all(|slot| match slot.phase {
                SlotPhase::Serving { .. } => false,
                SlotPhase::NoChildNeeded
                | SlotPhase::Booting
                | SlotPhase::Down(_)
                | SlotPhase::Closing { .. }
                | SlotPhase::Retiring => true,
            })
    }

    /// This board, telling the boots of its slots to `telemetry`.
    pub fn with_telemetry(self, telemetry: WorkerTelemetry) -> Self {
        Self { telemetry, ..self }
    }

    /// This board, sending the `notice_events` frames of its children to
    /// `notices`.
    pub fn with_notice_route(self, notices: NoticeRoute) -> Self {
        Self { notices, ..self }
    }

    /// Where the `notice_events` frames of the children go.
    pub fn notice_route(&self) -> &NoticeRoute {
        &self.notices
    }

    /// This board, sending the `attempt_call` frames of its children to
    /// `attempts`.
    pub fn with_attempt_route(self, attempts: AttemptRoute) -> Self {
        Self { attempts, ..self }
    }

    /// Where the `attempt_call` frames of the children go.
    pub fn attempt_route(&self) -> &AttemptRoute {
        &self.attempts
    }

    /// Where the boots of the slots are told.
    pub fn telemetry(&self) -> &WorkerTelemetry {
        &self.telemetry
    }

    /// The kind of the children of slot `index`.
    pub fn class_of(&self, index: usize) -> ExecutionMode {
        self.lock().slots[index].class
    }

    fn lock(&self) -> MutexGuard<'_, Slots> {
        // A poisoned lock means a panic while the board was held; its slots
        // are still valid values.
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The board indices of the slots of `class`.
    pub fn slots_of(&self, class: ExecutionMode) -> Range<usize> {
        let ChildLayout {
            isolated,
            shared_async,
            shared_thread,
        } = self.layout;
        let declared = isolated + shared_async + shared_thread;
        match class {
            ExecutionMode::Isolated => match self.on_demand {
                OnDemandSlot::NoSlot => 0..isolated,
                OnDemandSlot::LastSlot => declared..declared + 1,
            },
            ExecutionMode::SharedAsync => isolated..isolated + shared_async,
            ExecutionMode::SharedThread => isolated + shared_async..declared,
        }
    }

    /// Set the phase of slot `index`. A serving child marks the slot as
    /// booted once. The slot keeps the RSS reading of its child only while
    /// `phase` holds the same child.
    pub fn set(&self, index: usize, phase: SlotPhase) {
        let first_generation_now = {
            let mut slots = self.lock();
            let slot = &mut slots.slots[index];
            if let SlotPhase::Serving { .. } = phase {
                slot.booted = BootedOnce::Yes;
            }
            slot.rss = kept_rss(slot.rss, &phase);
            slot.phase = phase;
            slots.check_first_generation()
        };
        if first_generation_now {
            self.first_generation_in.cancel();
        }
    }

    /// The child of slot `index` sent its ready frame: the slot serves it,
    /// its RSS is the last reading of the slot, and its baseline is noted
    /// for the memory guard (Python `_note_ready`). In the first generation
    /// the baseline goes to [`Self::first_generation`]; after it, the first
    /// ready child of a kind with no baseline yet goes to
    /// [`Self::wait_new_kind_baseline`], once per kind. Any other child adds
    /// nothing.
    pub fn ready(&self, index: usize, child: ReadyChild) {
        let (first_generation_now, new_kind) = {
            let mut slots = self.lock();
            let class = slots.slots[index].class;
            let slot = &mut slots.slots[index];
            slot.booted = BootedOnce::Yes;
            slot.phase = SlotPhase::Serving {
                pid: child.pid,
                runs: 0,
            };
            slot.rss = LastRss::Read {
                pid: child.pid,
                rss: child.rss,
            };
            let baseline = ChildBaseline {
                slot: index,
                class,
                pid: child.pid,
                rss: child.rss,
            };
            let new_kind = match slots.first_generation {
                FirstGeneration::Pending => {
                    let _replaced = slots.first_baselines.insert(index, baseline);
                    let _first = slots.kinds_with_baseline.insert(class);
                    false
                }
                FirstGeneration::In => match slots.kinds_with_baseline.insert(class) {
                    true => {
                        slots.new_kind_baselines.push_back(baseline);
                        true
                    }
                    false => false,
                },
            };
            (slots.check_first_generation(), new_kind)
        };
        if first_generation_now {
            self.first_generation_in.cancel();
        }
        if new_kind {
            self.new_kind.notify_one();
        }
    }

    /// Wait until the first generation is in, the pools fail, or the stop
    /// (Python `SlotPool.start`). `Ok` holds one baseline per slot that
    /// booted, in slot order; a pool with a slot down starts degraded and
    /// logs it, and that slot keeps booting. When every slot is down, failed
    /// boots count, so the pools fail after the boot attempts.
    pub async fn first_generation(&self) -> Result<Vec<ChildBaseline>, StartEnd> {
        tokio::select! {
            () = self.first_generation_in.cancelled() => {}
            () = self.failed.cancelled() => {}
            () = self.stop.cancelled() => {}
        }
        match self.health() {
            PoolHealth::Failed(failure) => return Err(StartEnd::Failed(failure)),
            PoolHealth::Stopping => return Err(StartEnd::Stopped),
            PoolHealth::Serving => {}
        }
        let baselines: Vec<ChildBaseline> = self.lock().first_baselines.values().copied().collect();
        self.log_degraded_start();
        Ok(baselines)
    }

    /// Wait for the baseline of the first ready child of a kind that had no
    /// ready child in the first generation. Each kind comes at most once; a
    /// kind of the first generation never comes.
    pub async fn wait_new_kind_baseline(&self) -> ChildBaseline {
        loop {
            let notified = self.new_kind.notified();
            let queued = self.lock().new_kind_baselines.pop_front();
            if let Some(baseline) = queued {
                return baseline;
            }
            notified.await;
        }
    }

    /// A child became ready to take a task after a boot: an isolated slot
    /// waits for its first task of a generation, or a shared child is open
    /// with a free seat for the first time in its generation. Wakes the
    /// claim loop once; wakes noted while no one waits are kept as one.
    pub(crate) fn note_child_ready(&self) {
        self.child_ready.notify_one();
    }

    /// Wait until a child becomes ready to take a task after a boot
    /// ([`Self::note_child_ready`]). A wake noted before the wait returns at
    /// once. Cancel-safe: a wait dropped before it returns loses no wake.
    pub async fn child_ready(&self) {
        self.child_ready.notified().await;
    }

    /// A child has a free place: its last run gave its end. The place counts in
    /// the free capacity of its pool already. Wakes the one waiter once; wakes
    /// noted while no one waits are kept as one.
    pub(super) fn note_place_open(&self) {
        self.place_open.notify_one();
    }

    /// Waits until a child has a free place. A wake noted before the wait returns
    /// at once. Cancel-safe.
    pub(crate) async fn place_open(&self) {
        self.place_open.notified().await;
    }

    /// Log a start with slots down: how many slots serve, and why each down
    /// slot is down (Python `_log_degraded_start`).
    fn log_degraded_start(&self) {
        let down = self.down_slots();
        if down.is_empty() {
            return;
        }
        let total = self.slot_count();
        let causes: Vec<String> = down
            .iter()
            .map(|(slot, state)| format!("slot {slot}: {}", state.cause))
            .collect();
        tracing::warn!(
            "the worker starts degraded: {} of {total} slots serve; down: {}",
            total - down.len(),
            causes.join("; "),
        );
    }

    pub fn phase(&self, index: usize) -> SlotPhase {
        self.lock().slots[index].phase.clone()
    }

    #[cfg(test)]
    /// The child that drains beside the child of slot `index`: the first one,
    /// when children drain beside it.
    pub fn draining_child(&self, index: usize) -> DrainingChild {
        self.lock().slots[index]
            .draining
            .first()
            .map_or(DrainingChild::NoChild, DrainingChild::of)
    }

    #[cfg(test)]
    /// Every closed child that drains beside the child of slot `index`, in
    /// hand-off order.
    pub fn draining_children(&self, index: usize) -> Vec<DrainingChild> {
        self.lock().slots[index]
            .draining
            .iter()
            .map(DrainingChild::of)
            .collect()
    }

    /// The child `pid`, which slot `index` serves with `runs` occupants and
    /// the drain `drain`, begins to drain beside the slot's next child: under
    /// one lock, it becomes a draining child of the slot with its last
    /// reading and the slot boots its replacement. A slot holds any number of
    /// draining children beside the one child it serves.
    pub fn hand_off_to_drain(&self, index: usize, pid: ProcessId, runs: u32, drain: ChildDrain) {
        let mut slots = self.lock();
        let slot = &mut slots.slots[index];
        let rss = reading_of(slot.rss, pid);
        slot.draining.push(DrainingEntry {
            pid,
            runs,
            rss,
            drain,
        });
        slot.phase = SlotPhase::Booting;
        slot.rss = LastRss::NoChild;
    }

    /// The draining child `pid` of slot `index` holds `runs` occupants and
    /// has the drain `drain` now. A slot whose draining child is not `pid`
    /// keeps its entries.
    pub fn set_draining_runs(&self, index: usize, pid: ProcessId, runs: u32, drain: ChildDrain) {
        let mut slots = self.lock();
        let slot = &mut slots.slots[index];
        if let Some(entry) = slot.draining.iter_mut().find(|entry| entry.pid == pid) {
            entry.runs = runs;
            entry.drain = drain;
        }
    }

    /// The draining child `pid` of slot `index` ended: the slot drops its
    /// entry. A slot whose draining child is not `pid` keeps its entries.
    pub fn end_drain(&self, index: usize, pid: ProcessId) {
        let mut slots = self.lock();
        let slot = &mut slots.slots[index];
        slot.draining.retain(|entry| entry.pid != pid);
    }

    /// The killed child `child` left slot `index`: while `exit` does not
    /// show its exit, it is one of the killed children of the slot. A
    /// draining child becomes a killed one under one lock, so a reader never
    /// counts it twice. A child whose exit was seen adds nothing.
    pub(crate) fn keep_killed_until_exit(
        self: &Arc<Self>,
        index: usize,
        child: KilledChild,
        mut exit: watch::Receiver<ExitState>,
    ) {
        if *exit.borrow() != ExitState::Running {
            return;
        }
        {
            let mut slots = self.lock();
            let slot = &mut slots.slots[index];
            slot.draining.retain(|entry| entry.pid != child.pid);
            slot.killed.push(child);
        }
        let board = Arc::downgrade(self);
        drop(tokio::spawn(async move {
            // The wait also ends when the spawner ended at the stop of the
            // worker: no exit can be seen any more.
            drop(exit.wait_for(|state| *state != ExitState::Running).await);
            if let Some(board) = board.upgrade() {
                board.lock().slots[index]
                    .killed
                    .retain(|killed| killed.pid != child.pid);
            }
        }));
    }

    /// Calls `settle` with the loss `lost` of a child once none of its code
    /// can still write: now when its exit was seen, else when `exit` shows
    /// it, at the latest at the seat lease bound of the board. At the drain
    /// deadline of the stop, `settle` is dropped and never called.
    ///
    /// The caller killed the child, waited one kill wait for its exit, and
    /// ended the leases of its occupants.
    pub(super) fn settle_loss<F>(
        &self,
        lost: ChildLost,
        exit: watch::Receiver<ExitState>,
        settle: F,
    ) where
        F: FnOnce(&ChildLost) + Send + 'static,
    {
        self.unseen_exits
            .settle(lost, exit, self.drain_deadline.clone(), settle);
    }

    /// Waits until no occupant of a lost child waits for an exit that was
    /// not seen.
    pub(super) async fn no_unseen_exit_waits(&self) {
        self.unseen_exits.none_waits().await;
    }

    /// The child `pid` of slot `index` reported `rss` in a result frame: it
    /// is the last reading of the child of the slot's phase, or of the
    /// slot's draining child, whichever `pid` is. A reading of a child that
    /// the slot no longer holds is dropped.
    pub fn note_rss(&self, index: usize, pid: ProcessId, rss: RssReading) {
        let mut slots = self.lock();
        let slot = &mut slots.slots[index];
        match child_of(&slot.phase) {
            Some(child) if child == pid => slot.rss = LastRss::Read { pid, rss },
            Some(_) | None => {}
        }
        if let Some(entry) = slot.draining.iter_mut().find(|entry| entry.pid == pid) {
            entry.rss = LastRss::Read { pid, rss };
        }
    }

    #[cfg(test)]
    /// The last RSS reading of each child of each slot that has one, in slot
    /// order, for the worker snapshot: the child of the slot's phase, then
    /// its draining child. A slot that boots, retires or is down has no
    /// reading of the child of its phase.
    pub fn child_rss(&self) -> Vec<ChildRss> {
        let read = |slot: usize, class: ExecutionMode, rss: LastRss| match rss {
            LastRss::Read { pid, rss } => Some(ChildRss {
                slot,
                class,
                pid,
                rss,
            }),
            LastRss::NoChild => None,
        };
        self.lock()
            .slots
            .iter()
            .enumerate()
            .flat_map(|(slot, entry)| {
                let draining = entry
                    .draining
                    .iter()
                    .filter_map(move |draining| read(slot, entry.class, draining.rss));
                read(slot, entry.class, entry.rss)
                    .into_iter()
                    .chain(draining)
            })
            .collect()
    }

    /// The number of slots of every kind that the profile declares: the slot
    /// of an on-demand child is not one of them.
    pub fn slot_count(&self) -> usize {
        let slots = self.lock().slots.len();
        match self.on_demand {
            OnDemandSlot::NoSlot => slots,
            OnDemandSlot::LastSlot => slots - 1,
        }
    }

    /// The phases of the slots of `class`, in slot order.
    pub fn phases_of(&self, class: ExecutionMode) -> Vec<SlotPhase> {
        self.lock()
            .slots
            .iter()
            .filter(|slot| slot.class == class)
            .map(|slot| slot.phase.clone())
            .collect()
    }

    /// The children of the slots of `class`, in slot order, read under one
    /// lock: a hand-off moves a child from the phase of its slot to its
    /// draining child at once, so a reader never counts it twice or not at
    /// all. A slot of the isolated class has no draining child.
    pub fn slot_children_of(&self, class: ExecutionMode) -> Vec<SlotChildren> {
        self.lock()
            .slots
            .iter()
            .filter(|slot| slot.class == class)
            .map(|slot| SlotChildren {
                phase: slot.phase.clone(),
                draining: slot.draining.iter().map(DrainingChild::of).collect(),
                killed: slot.killed.clone(),
            })
            .collect()
    }

    /// The slots whose child serves: an isolated child idle or busy, an
    /// open shared child. A booting, closing, retiring or down slot takes no
    /// new task. The readiness probe of the worker endpoint reads it.
    #[cfg(feature = "metrics-endpoint")]
    pub fn serving_slots(&self) -> usize {
        self.lock()
            .slots
            .iter()
            .filter(|slot| match slot.phase {
                SlotPhase::Serving { .. } => true,
                SlotPhase::NoChildNeeded
                | SlotPhase::Booting
                | SlotPhase::Closing { .. }
                | SlotPhase::Retiring
                | SlotPhase::Down(_) => false,
            })
            .count()
    }

    /// Every slot that is down, with its board index, for the worker
    /// snapshot.
    pub fn down_slots(&self) -> Vec<(usize, DownState)> {
        self.lock()
            .slots
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| match &slot.phase {
                SlotPhase::Down(down) => Some((index, down.clone())),
                SlotPhase::NoChildNeeded
                | SlotPhase::Booting
                | SlotPhase::Serving { .. }
                | SlotPhase::Closing { .. }
                | SlotPhase::Retiring => None,
            })
            .collect()
    }

    /// What every other slot looks like at a failed boot of `index`. The
    /// first generation is in when every slot booted once or is down, and
    /// at least one slot booted; it stays in once it is. A slot serves when
    /// it holds a ready child (idle, busy, open, closing or draining beside
    /// its next child). The slot of an on-demand child has no other child of its
    /// class: any child that serves runs the same code, so it stands for one of
    /// its class, and a boot of the on-demand child that failed for the moment
    /// does not stop a worker with healthy children. A closed child of the slot
    /// itself that still drains is a child of its class that serves: a boot that
    /// failed for the moment does not stop a worker of one slot whose closed
    /// children do healthy work.
    pub fn pool_at_failure(&self, index: usize) -> PoolAtFailure {
        let slots = self.lock();
        let class = slots.slots[index].class;
        let is_on_demand = match self.on_demand {
            OnDemandSlot::NoSlot => false,
            OnDemandSlot::LastSlot => index + 1 == slots.slots.len(),
        };
        let others = || {
            slots
                .slots
                .iter()
                .enumerate()
                .filter(move |(other, _)| *other != index)
                .map(|(_, slot)| slot)
        };
        let serves = |slot: &BoardSlot| {
            matches!(
                slot.phase,
                SlotPhase::Serving { .. } | SlotPhase::Closing { .. }
            ) || !slot.draining.is_empty()
        };
        // The closed children of this slot serve too: their runs go on beside
        // the boot of the next child.
        let own_child_drains = !slots.slots[index].draining.is_empty();
        PoolAtFailure {
            first_generation_in: slots.first_generation == FirstGeneration::In,
            another_child_serves: own_child_drains || others().any(serves),
            another_child_of_its_class_serves: own_child_drains
                || others()
                    .filter(|slot| slot.class == class || is_on_demand)
                    .any(serves),
            every_other_slot_down: !own_child_drains
                && others().all(|slot| {
                    matches!(slot.phase, SlotPhase::Down(_) | SlotPhase::NoChildNeeded)
                }),
        }
    }

    /// Fail the pools: the first failure wins. Every pool answers its
    /// waiting tasks when `failed` fires.
    pub fn fail(&self, failure: PoolFailure) {
        {
            let mut slots = self.lock();
            match slots.condition {
                Condition::Serving => {
                    tracing::error!(
                        failure = ?failure,
                        "Worker cannot start a child: {failure}",
                    );
                    slots.condition = Condition::Failed(failure);
                }
                Condition::Failed(_) => {}
            }
        }
        self.failed.cancel();
    }

    /// Wait until the pools fail, and return the failure that won (Python
    /// `SlotPool.wait_failed`). Waits forever on pools that never fail.
    pub async fn wait_failed(&self) -> PoolFailure {
        self.failed.cancelled().await;
        match &self.lock().condition {
            Condition::Failed(failure) => failure.clone(),
            // `fail` records the failure before it fires the token.
            Condition::Serving => unreachable!("the pools were failed with no failure recorded"),
        }
    }

    pub fn health(&self) -> PoolHealth {
        let condition = self.lock().condition.clone();
        match (condition, self.stop.is_cancelled()) {
            (Condition::Failed(failure), _) => PoolHealth::Failed(failure),
            (Condition::Serving, true) => PoolHealth::Stopping,
            (Condition::Serving, false) => PoolHealth::Serving,
        }
    }

    /// Stop every pool: no new task, booting children are ended.
    pub fn begin_stop(&self) {
        self.stop.cancel();
    }

    /// Kill the children that still run tasks at the drain deadline.
    pub fn pass_drain_deadline(&self) {
        self.drain_deadline.cancel();
    }

    /// Whether a slot may not take a task: the pools stop or failed.
    pub fn not_serving(&self) -> bool {
        self.stop.is_cancelled() || self.failed.is_cancelled()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A child hook failure on the board names the current start hook, never
    /// the removed `on_child_start` name, and the cause of the hook.
    #[test]
    fn the_board_child_hook_failure_names_the_child_process_start_hook_and_its_cause() {
        let displayed = PoolFailure::ChildHookFailed {
            detail: BootFailureDetail::cut("it panicked: no cache"),
        }
        .to_string();
        assert_eq!(
            displayed,
            "the child_process_start hook failed: it panicked: no cache"
        );
    }
}
